"""
Agent 3 – Log Analysis Agent

Responsibilities:
  - Retrieve recent log entries for a service associated with an open incident.
  - Seed realistic simulated log entries for each demo scenario so the agent
    has evidence to work with even without a real log pipeline.
  - Use Groq to analyse the log evidence and produce:
      • A list of key evidence strings (what the logs show)
      • A short preliminary root-cause hypothesis
  - Persist evidence and preliminary root-cause onto the RecoveryExecution
    record and advance its timeline step to "evidence" done.
  - Broadcast a `log_analysis_complete` WebSocket event.

What it does NOT do:
  - It does not confirm the root cause (Agent 4 does that).
  - It does not read real filesystem/OS logs — only the log_entries table.
  - It does not modify Incident severity or status (Agent 4 does that).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.core.groq_client import groq_chat
from app.models.log_entry import LogEntry
from app.models.sentinel import Incident, RecoveryExecution

logger = logging.getLogger(__name__)

# How far back to search for log evidence
LOOKBACK_MINUTES = 30
# Max log lines sent to Groq (keep prompt size reasonable)
MAX_LOG_LINES = 40


# ── Simulated log templates per demo scenario ─────────────────────────────────
# Each entry: (level, message_template, optional_trace)
_SCENARIO_LOGS: dict[str, list[tuple[str, str, str | None]]] = {
    "catalog-service": [
        ("ERROR",    "GET /api/products returned 503 Service Unavailable", None),
        ("ERROR",    "Upstream catalog DB connection refused on port 5432", "ConnectionRefusedError: [Errno 111] Connection refused\n  at catalog_db.connect()"),
        ("ERROR",    "Product listing query failed after 3 retries", None),
        ("WARNING",  "Circuit breaker OPEN for catalog-db pool", None),
        ("ERROR",    "Health check /health failed: dependency catalog-db unreachable", None),
        ("CRITICAL", "Service entering degraded mode — all catalog reads failing", None),
    ],
    "payment-gateway": [
        ("ERROR",    "Payment authorisation rejected: provider returned HTTP 402", None),
        ("ERROR",    "Stripe API call failed: authentication error (401)", "stripe.error.AuthenticationError: No API key provided"),
        ("ERROR",    "POST /api/payments/charge failed for order ord-8821", None),
        ("WARNING",  "Payment retry attempt 2/3 — still failing", None),
        ("ERROR",    "Payment retry attempt 3/3 — giving up, returning 500 to client", None),
        ("CRITICAL", "All payment transactions failing — revenue impact in progress", None),
    ],
    "api-gateway": [
        ("WARNING",  "Upstream response time exceeded 2000ms threshold", None),
        ("WARNING",  "P99 latency at 3200ms — above SLO of 500ms", None),
        ("ERROR",    "Request timeout after 5000ms for GET /api/products", None),
        ("WARNING",  "Rate limiting engaged — downstream services slow", None),
        ("ERROR",    "Circuit breaker HALF-OPEN: testing upstream recovery", None),
        ("WARNING",  "Client connection pool exhausted — queuing requests", None),
    ],
    "primary-database": [
        ("CRITICAL", "Connection pool exhausted: 0/50 connections available", None),
        ("ERROR",    "Query timeout after 30s: SELECT * FROM products WHERE ...", "TimeoutError: statement timeout\n  at pg.query()"),
        ("ERROR",    "Transaction rolled back due to deadlock detected", None),
        ("ERROR",    "WAL replication lag: 45 seconds behind primary", None),
        ("CRITICAL", "Database accepting no new connections — all slots occupied", None),
        ("ERROR",    "Order history query failed: could not obtain lock", None),
    ],
    "order-service": [
        ("ERROR",    "POST /api/orders failed with NullPointerException", "java.lang.NullPointerException\n  at OrderService.createOrder(OrderService.java:142)"),
        ("ERROR",    "Order creation failed for cart cart-5521: service crashed", None),
        ("WARNING",  "Order service restarting — 3 consecutive crashes in 10 min", None),
        ("ERROR",    "Failed to publish order.created event to message queue", None),
        ("CRITICAL", "Order service pod CrashLoopBackOff — no healthy instances", None),
    ],
    "cart-service": [
        ("ERROR",    "POST /api/cart/items returned 500 Internal Server Error", None),
        ("ERROR",    "Redis SETEX failed: connection reset by peer", "redis.exceptions.ConnectionError: Error 104 connecting to redis:6379"),
        ("ERROR",    "Cart write operation failed for user usr-3310", None),
        ("WARNING",  "Cart service cache miss rate: 94% (normal < 10%)", None),
        ("ERROR",    "Session store unavailable — cart persistence failing", None),
    ],
    "auth-service": [
        ("CRITICAL", "Token issuer endpoint unreachable: HTTP 503", None),
        ("ERROR",    "POST /api/auth/login failed: JWT signing service down", None),
        ("ERROR",    "OAuth2 token exchange failed for client app-web", None),
        ("WARNING",  "Auth service certificate expires in 2 hours", None),
        ("ERROR",    "All login attempts returning 503 — auth service down", None),
    ],
    "inventory-service": [
        ("ERROR",    "Warehouse sync job failed: upstream API returned 404", None),
        ("WARNING",  "Inventory sync delayed by 47 minutes — data stale", None),
        ("ERROR",    "Stock level update failed for SKU-8812: timeout", None),
        ("WARNING",  "All products showing 'out of stock' due to sync failure", None),
        ("ERROR",    "Scheduled sync cron missed 3 consecutive runs", None),
    ],
    "media-cdn": [
        ("ERROR",    "CDN origin returned 404 for /images/product/p-1021.webp", None),
        ("ERROR",    "Image proxy failed: origin bucket unreachable", None),
        ("WARNING",  "CDN cache invalidation failed for product category electronics", None),
        ("ERROR",    "Asset 404 rate: 89% of image requests failing", None),
        ("ERROR",    "S3 bucket policy change — public read access revoked", None),
    ],
    "notification-service": [
        ("ERROR",    "SMTP relay refused connection: port 587 blocked", None),
        ("ERROR",    "Order confirmation email failed for order ord-9910", None),
        ("WARNING",  "Email queue depth: 847 pending — processing stalled", None),
        ("ERROR",    "SendGrid API rate limit exceeded (429)", None),
        ("CRITICAL", "Notification service worker crashed — queue not draining", None),
    ],
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class LogAnalysisResult:
    incident_id: str
    service: str
    log_lines_found: int
    evidence: list[str] = field(default_factory=list)
    preliminary_root_cause: str | None = None
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class LogAnalysisAgent:
    """
    Stateless agent.  Call run(incident_id) to analyse logs for one incident,
    or run_all() to analyse all open incidents.
    """

    # ── Public entry points ──────────────────────────────────────────────────

    async def run(self, incident_id: str) -> LogAnalysisResult:
        """Analyse logs for a single incident."""
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return LogAnalysisResult(
                    incident_id=incident_id,
                    service="unknown",
                    log_lines_found=0,
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._analyse(db, incident)

    async def run_all(self) -> list[LogAnalysisResult]:
        """Analyse logs for every open incident that has not been investigated yet."""
        results: list[LogAnalysisResult] = []
        async with AsyncSessionLocal() as db:
            result = await db.execute(
                select(Incident).where(
                    Incident.status == "detected"
                )
            )
            incidents = list(result.scalars())
            for incident in incidents:
                r = await self._analyse(db, incident)
                results.append(r)
        return results

    # ── Core analysis ────────────────────────────────────────────────────────

    async def _analyse(self, db: AsyncSession, incident: Incident) -> LogAnalysisResult:
        result = LogAnalysisResult(
            incident_id=incident.id,
            service=incident.service,
            log_lines_found=0,
        )

        # 1. Seed demo logs if none exist for this service
        await self._seed_logs_if_needed(db, incident.service, incident.id)

        # 2. Fetch recent log lines for this service
        since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)
        log_result = await db.execute(
            select(LogEntry)
            .where(
                LogEntry.service == incident.service,
                LogEntry.logged_at >= since,
            )
            .order_by(LogEntry.logged_at.desc())
            .limit(MAX_LOG_LINES)
        )
        logs = list(log_result.scalars())
        result.log_lines_found = len(logs)

        if not logs:
            result.errors.append(f"No log entries found for service '{incident.service}' in the last {LOOKBACK_MINUTES} min.")
            return result

        # 3. Ask Groq to analyse the logs
        evidence, root_cause = await self._analyse_with_groq(incident, logs)
        result.evidence = evidence
        result.preliminary_root_cause = root_cause

        # 4. Persist onto the RecoveryExecution (create one if needed)
        await self._persist_evidence(db, incident, evidence, root_cause)

        # 5. Broadcast WebSocket event
        await self._broadcast(incident.id, incident.service, evidence)

        return result

    # ── Log seeding ──────────────────────────────────────────────────────────

    @staticmethod
    async def _seed_logs_if_needed(
        db: AsyncSession, service: str, incident_id: str
    ) -> None:
        """
        Insert simulated log entries for the service if the table has none
        for it in the last LOOKBACK_MINUTES window.
        """
        since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)
        existing = await db.scalar(
            select(LogEntry).where(
                LogEntry.service == service,
                LogEntry.logged_at >= since,
            ).limit(1)
        )
        if existing:
            return  # already have logs

        templates = _SCENARIO_LOGS.get(service, [])
        if not templates:
            # Generic fallback
            templates = [
                ("ERROR",   f"Service {service} returned unexpected error", None),
                ("WARNING", f"Health check failing on {service}", None),
                ("ERROR",   f"Dependency unreachable for {service}", None),
            ]

        base_time = datetime.now(timezone.utc) - timedelta(minutes=len(templates))
        for i, (level, message, trace) in enumerate(templates):
            db.add(LogEntry(
                service=service,
                level=level,
                message=message,
                trace=trace,
                incident_id=incident_id,
                logged_at=base_time + timedelta(minutes=i),
            ))
        await db.commit()
        logger.info("Seeded %d log entries for service '%s'", len(templates), service)

    # ── Groq log analysis ────────────────────────────────────────────────────

    @staticmethod
    async def _analyse_with_groq(
        incident: Incident,
        logs: list[LogEntry],
    ) -> tuple[list[str], str | None]:
        """
        Send log lines to Groq and ask for structured evidence extraction
        and a preliminary root-cause hypothesis.

        Returns (evidence_list, root_cause_string).
        Falls back to rule-based extraction on Groq failure.
        """
        # Format log lines for the prompt
        log_block = "\n".join(
            f"[{l.level}] {l.logged_at.strftime('%H:%M:%S')}  {l.message}"
            + (f"\n  TRACE: {l.trace[:200]}" if l.trace else "")
            for l in logs
        )

        prompt = f"""You are an SRE log analysis agent for an e-commerce platform.
An incident was detected on the '{incident.service}' service: "{incident.title}"

Recent log entries (newest first):
{log_block}

Analyse the logs and reply with EXACTLY this format — no extra text, no markdown:
EVIDENCE:
- <one key finding per line, max 5 lines>
ROOT_CAUSE:
<one sentence preliminary hypothesis, max 25 words>
"""
        try:
            reply = await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.1,
                max_tokens=300,
            )
            return LogAnalysisAgent._parse_groq_reply(reply, logs)
        except Exception as exc:
            logger.warning("Groq log analysis failed (%s) — using rule-based fallback.", exc)
            return LogAnalysisAgent._rule_based_extract(logs), None

    @staticmethod
    def _parse_groq_reply(
        reply: str, logs: list[LogEntry]
    ) -> tuple[list[str], str | None]:
        """Parse structured Groq reply into evidence list and root-cause string."""
        evidence: list[str] = []
        root_cause: str | None = None
        in_evidence = False
        in_root_cause = False

        for line in reply.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.upper().startswith("EVIDENCE"):
                in_evidence = True
                in_root_cause = False
                continue
            if stripped.upper().startswith("ROOT_CAUSE"):
                in_evidence = False
                in_root_cause = True
                continue
            if in_evidence and stripped.startswith("-"):
                evidence.append(stripped.lstrip("- ").strip())
            elif in_root_cause:
                root_cause = stripped
                in_root_cause = False  # only one line

        # Fallback if Groq didn't follow the format
        if not evidence:
            evidence = LogAnalysisAgent._rule_based_extract(logs)
        return evidence, root_cause

    @staticmethod
    def _rule_based_extract(logs: list[LogEntry]) -> list[str]:
        """Extract key evidence from logs without Groq."""
        critical = [l.message for l in logs if l.level == "CRITICAL"]
        errors = [l.message for l in logs if l.level == "ERROR"]
        warnings = [l.message for l in logs if l.level == "WARNING"]
        combined = (critical + errors + warnings)[:5]
        return combined if combined else ["No significant log entries found."]

    # ── Persistence ──────────────────────────────────────────────────────────

    @staticmethod
    async def _persist_evidence(
        db: AsyncSession,
        incident: Incident,
        evidence: list[str],
        root_cause: str | None,
    ) -> None:
        """
        Find or create a RecoveryExecution for the incident.
        Append log evidence and mark the 'evidence' timeline step as done.
        Update incident status to 'investigating'.
        """
        # Find existing execution or create one
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        _default_steps = [
            {"id": "detected",       "label": "Incident detected",                 "state": "done",    "at": incident.detected_at.isoformat()},
            {"id": "evidence",       "label": "Evidence collected",                "state": "pending"},
            {"id": "investigation",  "label": "Root cause investigation",          "state": "pending"},
            {"id": "agents",         "label": "Relevant agents selected",          "state": "pending"},
            {"id": "recommendation", "label": "Recovery recommendation generated", "state": "pending"},
            {"id": "approval",       "label": "Approval if required",              "state": "pending"},
            {"id": "action",         "label": "Recovery action executed",          "state": "pending"},
            {"id": "verification",   "label": "Service health verified",           "state": "pending"},
            {"id": "outcome",        "label": "Incident resolved or escalated",    "state": "pending"},
        ]

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident.id,
                selected_agents=["monitoring", "detection", "log-analysis"],
                evidence=evidence,
                root_cause=root_cause,
                steps=_default_steps,
            )
            db.add(execution)
        else:
            # Merge new evidence (avoid duplicates)
            existing_ev = list(execution.evidence or [])
            for e in evidence:
                if e not in existing_ev:
                    existing_ev.append(e)
            execution.evidence = existing_ev
            if root_cause and not execution.root_cause:
                execution.root_cause = root_cause

        # Mark 'evidence' step as done
        steps = list(execution.steps or _default_steps)
        now_iso = datetime.now(timezone.utc).isoformat()
        for step in steps:
            if step.get("id") == "evidence":
                step["state"] = "done"
                step["at"] = now_iso
                step["detail"] = f"Log analysis found {len(evidence)} evidence item(s)."
        execution.steps = steps

        # Advance incident status
        if incident.status == "detected":
            incident.status = "investigating"

        await db.commit()
        logger.info(
            "RecoveryExecution updated for incident %s — %d evidence items.",
            incident.id, len(evidence),
        )

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(incident_id: str, service: str, evidence: list[str]) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "log_analysis_complete",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "evidenceCount": len(evidence),
                    "preview": evidence[0] if evidence else "",
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
log_analysis_agent = LogAnalysisAgent()
