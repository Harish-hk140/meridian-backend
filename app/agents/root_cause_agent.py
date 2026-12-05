"""
Agent 4 – Root Cause Agent

Responsibilities:
  - Collect ALL available evidence for an incident:
      • Log entries (produced by Agent 3)
      • MonitoringCheck history (produced by Agent 1)
      • Preliminary hypothesis from RecoveryExecution (set by Agent 3)
      • Demo scenario context (service name, incident title)
  - Use Groq to perform deep root-cause analysis across all evidence streams
    and produce a confirmed root-cause statement.
  - Persist the confirmed root cause on:
      • Incident.root_cause
      • RecoveryExecution.root_cause
  - Mark the 'investigation' timeline step as done.
  - Advance Incident.status to 'recovering' (ready for Agent 5 onwards).
  - Broadcast a `root_cause_identified` WebSocket event.

What it does NOT do:
  - It does not propose solutions (Agent 6).
  - It does not execute recovery actions (Agent 7).
  - It does not modify log entries or monitoring checks.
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
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident, RecoveryExecution

logger = logging.getLogger(__name__)

LOOKBACK_MINUTES = 30
MAX_LOG_LINES = 30
MAX_CHECK_LINES = 10

# Known root-cause patterns per service — used as rule-based fallback
_ROOT_CAUSE_PATTERNS: dict[str, str] = {
    "catalog-service":    "Database connection pool exhausted, causing catalog-service to fail all read operations.",
    "payment-gateway":    "Payment provider API credentials invalid or provider endpoint unreachable.",
    "api-gateway":        "Upstream service response times exceeded SLO thresholds, causing gateway-level timeouts.",
    "primary-database":   "Database connection pool exhausted; all 50 slots occupied, new queries timing out.",
    "order-service":      "Order service process crash-looping due to unhandled NullPointerException in order creation flow.",
    "cart-service":       "Redis session store connection reset, making cart write operations fail with HTTP 500.",
    "auth-service":       "JWT token issuer endpoint unreachable, blocking all authentication and registration.",
    "inventory-service":  "Warehouse sync job failing; stock levels stale because upstream API returning 404.",
    "media-cdn":          "CDN origin S3 bucket public-read access revoked; all product images returning 404.",
    "notification-service": "SMTP relay port 587 blocked and SendGrid rate-limited; email queue not draining.",
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class RootCauseResult:
    incident_id: str
    service: str
    root_cause: str | None = None
    confidence: str = "low"          # low | medium | high
    evidence_used: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class RootCauseAgent:
    """
    Stateless agent.  Call run(incident_id) for one incident,
    or run_all() for all investigating incidents.
    """

    # ── Public entry points ──────────────────────────────────────────────────

    async def run(self, incident_id: str) -> RootCauseResult:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return RootCauseResult(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._analyse(db, incident)

    async def run_all(self) -> list[RootCauseResult]:
        """Process all incidents currently in 'investigating' status."""
        results: list[RootCauseResult] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(Incident.status == "investigating")
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._analyse(db, incident)
                results.append(r)
        return results

    # ── Core analysis ────────────────────────────────────────────────────────

    async def _analyse(self, db: AsyncSession, incident: Incident) -> RootCauseResult:
        result = RootCauseResult(incident_id=incident.id, service=incident.service)

        # 1. Gather all evidence streams
        log_evidence = await self._gather_logs(db, incident)
        check_evidence = await self._gather_checks(db, incident)
        preliminary = await self._get_preliminary_hypothesis(db, incident)

        all_evidence = log_evidence + check_evidence
        if preliminary:
            all_evidence.insert(0, f"Preliminary hypothesis (Agent 3): {preliminary}")

        result.evidence_used = all_evidence

        if not all_evidence:
            result.errors.append("No evidence available to perform root-cause analysis.")
            return result

        # 2. Ask Groq for confirmed root cause
        root_cause, confidence = await self._analyse_with_groq(incident, all_evidence)
        result.root_cause = root_cause
        result.confidence = confidence

        # 3. Persist and advance timeline
        await self._persist(db, incident, root_cause, all_evidence)

        # 4. Broadcast
        await self._broadcast(incident.id, incident.service, root_cause, confidence)

        return result

    # ── Evidence gathering ───────────────────────────────────────────────────

    @staticmethod
    async def _gather_logs(db: AsyncSession, incident: Incident) -> list[str]:
        since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)
        result = await db.execute(
            select(LogEntry)
            .where(
                LogEntry.service == incident.service,
                LogEntry.logged_at >= since,
                LogEntry.level.in_(["ERROR", "CRITICAL", "WARNING"]),
            )
            .order_by(LogEntry.logged_at.desc())
            .limit(MAX_LOG_LINES)
        )
        logs = list(result.scalars())
        return [
            f"[LOG:{l.level}] {l.message}" + (f" | trace: {l.trace[:100]}" if l.trace else "")
            for l in logs
        ]

    @staticmethod
    async def _gather_checks(db: AsyncSession, incident: Incident) -> list[str]:
        """Get the target for this service and return recent failing check summaries."""
        target_result = await db.execute(
            select(MonitoringTarget).where(MonitoringTarget.service == incident.service)
        )
        target = target_result.scalar_one_or_none()
        if not target:
            return []

        since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)
        checks_result = await db.execute(
            select(MonitoringCheck)
            .where(
                MonitoringCheck.target_id == target.id,
                MonitoringCheck.checked_at >= since,
            )
            .order_by(MonitoringCheck.checked_at.desc())
            .limit(MAX_CHECK_LINES)
        )
        checks = list(checks_result.scalars())
        lines = []
        for c in checks:
            detail = f"status={c.status} http={c.http_status} ms={c.response_ms}"
            if c.error_detail:
                detail += f" error='{c.error_detail}'"
            if c.consecutive_failures:
                detail += f" consecutive_failures={c.consecutive_failures}"
            lines.append(f"[CHECK] {detail}")
        return lines

    @staticmethod
    async def _get_preliminary_hypothesis(
        db: AsyncSession, incident: Incident
    ) -> str | None:
        """Read the preliminary root cause set by Agent 3."""
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()
        return execution.root_cause if execution else None

    # ── Groq analysis ────────────────────────────────────────────────────────

    @staticmethod
    async def _analyse_with_groq(
        incident: Incident,
        evidence: list[str],
    ) -> tuple[str, str]:
        """
        Ask Groq to synthesise all evidence into a confirmed root cause.
        Returns (root_cause_statement, confidence_level).
        Falls back to rule-based defaults on failure.
        """
        evidence_block = "\n".join(f"  {e}" for e in evidence[:40])

        prompt = f"""You are a senior SRE performing root-cause analysis for an e-commerce platform incident.

Incident: "{incident.title}"
Affected service: {incident.service}
Current severity: {incident.severity}

All available evidence:
{evidence_block}

Synthesise ALL evidence streams and reply with EXACTLY this format — no markdown, no extra text:
ROOT_CAUSE:
<One clear, specific sentence (max 30 words) stating the confirmed root cause>
CONFIDENCE:
<one word: low, medium, or high>
EXPLANATION:
<Two to three sentences explaining how the evidence supports this conclusion>
"""
        try:
            reply = await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.1,
                max_tokens=300,
            )
            return RootCauseAgent._parse_groq_reply(reply, incident.service)
        except Exception as exc:
            logger.warning("Groq root-cause analysis failed (%s) — using fallback.", exc)
            fallback = _ROOT_CAUSE_PATTERNS.get(
                incident.service,
                f"Undetermined root cause for {incident.service} — manual investigation required."
            )
            return fallback, "low"

    @staticmethod
    def _parse_groq_reply(reply: str, service: str) -> tuple[str, str]:
        root_cause: str | None = None
        confidence: str = "medium"
        in_rc = False

        for line in reply.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            upper = stripped.upper()
            if upper.startswith("ROOT_CAUSE"):
                in_rc = True
                continue
            if upper.startswith("CONFIDENCE"):
                in_rc = False
                # next non-empty line is the confidence word
                continue
            if upper.startswith("EXPLANATION"):
                in_rc = False
                continue
            if in_rc and root_cause is None:
                root_cause = stripped
            # Detect confidence value line
            if stripped.lower() in ("low", "medium", "high") and root_cause:
                confidence = stripped.lower()

        if not root_cause:
            root_cause = _ROOT_CAUSE_PATTERNS.get(
                service,
                f"Root cause undetermined for {service}."
            )
            confidence = "low"

        return root_cause, confidence

    # ── Persistence ──────────────────────────────────────────────────────────

    @staticmethod
    async def _persist(
        db: AsyncSession,
        incident: Incident,
        root_cause: str | None,
        evidence: list[str],
    ) -> None:
        """
        Write confirmed root cause to Incident and RecoveryExecution.
        Mark the 'investigation' timeline step done.
        Advance Incident.status to 'recovering'.
        """
        # Update incident
        incident.root_cause = root_cause
        if incident.status == "investigating":
            incident.status = "recovering"

        # Find or create RecoveryExecution
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        _default_steps = [
            {"id": "detected",       "label": "Incident detected",                 "state": "done"},
            {"id": "evidence",       "label": "Evidence collected",                "state": "done"},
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
                selected_agents=["monitoring", "detection", "log-analysis", "root-cause"],
                evidence=evidence,
                root_cause=root_cause,
                steps=_default_steps,
            )
            db.add(execution)
        else:
            execution.root_cause = root_cause
            # Merge evidence
            existing_ev = list(execution.evidence or [])
            for e in evidence:
                if e not in existing_ev:
                    existing_ev.append(e)
            execution.evidence = existing_ev
            # Add root-cause agent to selected list
            agents = list(execution.selected_agents or [])
            if "root-cause" not in agents:
                agents.append("root-cause")
            execution.selected_agents = agents

        # Mark investigation step done
        now_iso = datetime.now(timezone.utc).isoformat()
        steps = list(execution.steps or _default_steps)
        for step in steps:
            if step.get("id") == "investigation":
                step["state"] = "done"
                step["at"] = now_iso
                step["detail"] = root_cause or "Root cause confirmed."
            if step.get("id") == "agents":
                step["state"] = "done"
                step["at"] = now_iso
                step["detail"] = "Agents 1–4 completed."
        execution.steps = steps

        await db.commit()
        logger.info(
            "Root cause confirmed for incident %s: %s",
            incident.id, (root_cause or "")[:80],
        )

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(
        incident_id: str, service: str, root_cause: str | None, confidence: str
    ) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "root_cause_identified",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "rootCause": root_cause,
                    "confidence": confidence,
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
root_cause_agent = RootCauseAgent()
