"""
Agent 6 – Solution Recommendation Agent

Responsibilities:
  - Read the confirmed root cause, impact assessment, and evidence from
    the RecoveryExecution produced by Agents 3–5.
  - Use Groq to generate a ranked list of recovery actions (3 options max),
    each with:
      • A short action description
      • Risk level: low | medium | high
      • Estimated recovery time
      • Rationale
  - Persist the top recommendation onto RecoveryExecution.recommendation.
  - Mark the 'recommendation' timeline step as done and 'approval' as running.
  - Broadcast a `recommendation_ready` WebSocket event.

What it does NOT do:
  - It does not execute recovery actions (Agent 7).
  - It does not modify Incident severity or status.
  - It does not interact with real infrastructure.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.core.groq_client import groq_chat
from app.models.sentinel import Incident, RecoveryExecution

logger = logging.getLogger(__name__)


# ── Rule-based fallback recommendations per service ───────────────────────────
_FALLBACK_RECOMMENDATIONS: dict[str, list[dict]] = {
    "catalog-service": [
        {"action": "Restart catalog-service pods and flush connection pool", "risk": "low",    "eta": "2 min",  "rationale": "Connection pool exhaustion is resolved by recycling pods."},
        {"action": "Scale up catalog-service replicas to 3",                 "risk": "low",    "eta": "3 min",  "rationale": "More replicas distribute DB connections more efficiently."},
        {"action": "Enable read-replica failover for catalog DB",            "risk": "medium", "eta": "5 min",  "rationale": "Shifts read traffic away from the overloaded primary."},
    ],
    "payment-gateway": [
        {"action": "Rotate payment provider API credentials",                "risk": "medium", "eta": "5 min",  "rationale": "Auth errors indicate invalid or expired API key."},
        {"action": "Switch to backup payment provider endpoint",             "risk": "medium", "eta": "3 min",  "rationale": "Backup endpoint bypasses the failing primary gateway."},
        {"action": "Enable payment queue with retry on recovery",            "risk": "low",    "eta": "1 min",  "rationale": "Queues transactions to prevent revenue loss during outage."},
    ],
    "api-gateway": [
        {"action": "Increase upstream timeout to 10s and add circuit breaker","risk": "low",   "eta": "2 min",  "rationale": "Prevents gateway from propagating slow upstream responses."},
        {"action": "Enable request rate limiting on high-traffic endpoints", "risk": "low",    "eta": "1 min",  "rationale": "Reduces load on slow upstream services."},
        {"action": "Restart API gateway and flush route cache",              "risk": "medium", "eta": "3 min",  "rationale": "Stale routes can cause cascading latency."},
    ],
    "primary-database": [
        {"action": "Kill idle DB connections and reset connection pool",     "risk": "low",    "eta": "2 min",  "rationale": "Frees occupied slots without restarting the DB."},
        {"action": "Increase max_connections and restart DB service",        "risk": "medium", "eta": "5 min",  "rationale": "Permanent fix for pool exhaustion under high load."},
        {"action": "Failover to read replica for read-heavy services",       "risk": "medium", "eta": "4 min",  "rationale": "Reduces primary DB load while pool is being reset."},
    ],
    "order-service": [
        {"action": "Redeploy order-service with crash fix and health check", "risk": "medium", "eta": "4 min",  "rationale": "CrashLoopBackOff requires redeployment with the bug patched."},
        {"action": "Roll back order-service to last stable version",         "risk": "low",    "eta": "3 min",  "rationale": "Rollback is fastest safe path if bug was introduced recently."},
        {"action": "Enable order queue to buffer new orders during restart", "risk": "low",    "eta": "1 min",  "rationale": "Prevents data loss while service is redeployed."},
    ],
    "cart-service": [
        {"action": "Restart Redis session store and flush stale connections","risk": "low",    "eta": "2 min",  "rationale": "Redis connection reset is resolved by recycling the client pool."},
        {"action": "Redeploy cart-service with Redis retry logic",          "risk": "medium", "eta": "4 min",  "rationale": "Persistent fix ensures cart-service retries on Redis errors."},
        {"action": "Fall back to in-memory cart storage temporarily",       "risk": "high",   "eta": "1 min",  "rationale": "Maintains availability but cart data is not persisted."},
    ],
    "auth-service": [
        {"action": "Restart auth-service and re-establish token issuer connection","risk": "low","eta": "2 min","rationale": "Network glitch to token issuer is often resolved by restart."},
        {"action": "Rotate TLS certificates on auth-service",               "risk": "medium", "eta": "5 min",  "rationale": "Certificate expiry is a common cause of token issuer failures."},
        {"action": "Enable auth fallback with cached tokens (read-only mode)","risk": "high",  "eta": "1 min",  "rationale": "Maintains session continuity but no new logins."},
    ],
    "inventory-service": [
        {"action": "Restart inventory sync job and re-trigger warehouse API call","risk": "low","eta": "2 min","rationale": "Transient 404 from warehouse API is resolved by retry."},
        {"action": "Re-register inventory-service webhook with warehouse system","risk": "medium","eta": "5 min","rationale": "Webhook deregistration is a common cause of sync failure."},
        {"action": "Set stock levels to cached values until sync recovers",  "risk": "low",    "eta": "1 min",  "rationale": "Prevents false out-of-stock display during outage."},
    ],
    "media-cdn": [
        {"action": "Restore S3 bucket public-read policy",                  "risk": "low",    "eta": "2 min",  "rationale": "IAM policy change is the most common cause of CDN 404s."},
        {"action": "Invalidate CDN cache and re-point origin to backup bucket","risk": "medium","eta": "5 min", "rationale": "Backup bucket ensures images are served while primary is fixed."},
        {"action": "Serve placeholder images from CDN edge cache",          "risk": "low",    "eta": "1 min",  "rationale": "Prevents broken image icons while bucket policy is fixed."},
    ],
    "notification-service": [
        {"action": "Switch SMTP relay to backup provider on port 465",      "risk": "low",    "eta": "2 min",  "rationale": "Port 587 is blocked; port 465 (SMTPS) is typically allowed."},
        {"action": "Increase SendGrid rate limit tier or use backup API key","risk": "low",    "eta": "3 min",  "rationale": "Rate limit 429 is resolved by upgrading or rotating API key."},
        {"action": "Drain email queue with exponential backoff retry",      "risk": "low",    "eta": "5 min",  "rationale": "Prevents queue overflow while relay issue is resolved."},
    ],
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class RecoveryOption:
    action: str
    risk: str        # low | medium | high
    eta: str         # human-readable estimate
    rationale: str


@dataclass
class RecommendationResult:
    incident_id: str
    service: str
    top_recommendation: str | None = None
    options: list[RecoveryOption] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class SolutionRecommendationAgent:

    async def run(self, incident_id: str) -> RecommendationResult:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return RecommendationResult(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._recommend(db, incident)

    async def run_all(self) -> list[RecommendationResult]:
        results: list[RecommendationResult] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(Incident.status == "recovering")
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._recommend(db, incident)
                results.append(r)
        return results

    # ── Core ─────────────────────────────────────────────────────────────────

    async def _recommend(self, db: AsyncSession, incident: Incident) -> RecommendationResult:
        result = RecommendationResult(incident_id=incident.id, service=incident.service)

        # 1. Load context from RecoveryExecution
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()
        evidence = execution.evidence if execution else []
        root_cause = incident.root_cause or (execution.root_cause if execution else None)

        # 2. Ask Groq for ranked recommendations
        options = await self._generate_options_with_groq(incident, root_cause, evidence)
        result.options = options

        if not options:
            result.errors.append("No recommendation options generated.")
            return result

        # Top option is first (lowest risk, highest confidence)
        result.top_recommendation = options[0].action

        # 3. Persist
        await self._persist(db, incident, execution, result)

        # 4. Broadcast
        await self._broadcast(incident.id, incident.service, result.top_recommendation)

        return result

    # ── Groq generation ───────────────────────────────────────────────────────

    @staticmethod
    async def _generate_options_with_groq(
        incident: Incident,
        root_cause: str | None,
        evidence: list,
    ) -> list[RecoveryOption]:
        evidence_block = "\n".join(f"  - {e}" for e in (evidence or [])[:10])
        prompt = f"""You are an SRE recovery planner for a demo e-commerce platform.
Generate exactly 3 recovery options for this incident, ranked from safest to riskiest.

Incident: "{incident.title}"
Service: {incident.service}
Severity: {incident.severity}
Root cause: {root_cause or "under investigation"}
Evidence:
{evidence_block or "  - No evidence available"}

Reply with EXACTLY this format — no markdown, no extra text:
OPTION_1:
ACTION: <what to do, one sentence>
RISK: <low, medium, or high>
ETA: <estimated time e.g. "2 min">
RATIONALE: <one sentence explaining why>
OPTION_2:
ACTION: <what to do, one sentence>
RISK: <low, medium, or high>
ETA: <estimated time>
RATIONALE: <one sentence>
OPTION_3:
ACTION: <what to do, one sentence>
RISK: <low, medium, or high>
ETA: <estimated time>
RATIONALE: <one sentence>
"""
        try:
            reply = await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.2,
                max_tokens=500,
            )
            options = SolutionRecommendationAgent._parse_options(reply)
            if options:
                return options
        except Exception as exc:
            logger.warning("Groq recommendation failed (%s) — using fallback.", exc)

        # Rule-based fallback
        fallbacks = _FALLBACK_RECOMMENDATIONS.get(incident.service, [
            {"action": f"Restart {incident.service} service", "risk": "low", "eta": "2 min",
             "rationale": "Service restart resolves most transient failures."},
            {"action": f"Roll back {incident.service} to previous version", "risk": "medium", "eta": "5 min",
             "rationale": "Rollback recovers from bad deployments quickly."},
            {"action": f"Scale up {incident.service} replicas", "risk": "low", "eta": "3 min",
             "rationale": "Additional replicas absorb load during investigation."},
        ])
        return [
            RecoveryOption(
                action=f["action"], risk=f["risk"],
                eta=f["eta"], rationale=f["rationale"]
            )
            for f in fallbacks
        ]

    @staticmethod
    def _parse_options(reply: str) -> list[RecoveryOption]:
        options: list[RecoveryOption] = []
        current: dict[str, str] = {}

        for line in reply.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            upper = stripped.upper()

            if upper.startswith("OPTION_") and current:
                opt = SolutionRecommendationAgent._build_option(current)
                if opt:
                    options.append(opt)
                current = {}
            elif upper.startswith("OPTION_"):
                current = {}
            elif upper.startswith("ACTION:"):
                current["action"] = stripped[7:].strip()
            elif upper.startswith("RISK:"):
                current["risk"] = stripped[5:].strip().lower()
            elif upper.startswith("ETA:"):
                current["eta"] = stripped[4:].strip()
            elif upper.startswith("RATIONALE:"):
                current["rationale"] = stripped[10:].strip()

        # Flush last option
        if current:
            opt = SolutionRecommendationAgent._build_option(current)
            if opt:
                options.append(opt)

        return options[:3]

    @staticmethod
    def _build_option(d: dict) -> RecoveryOption | None:
        if not d.get("action"):
            return None
        return RecoveryOption(
            action=d.get("action", ""),
            risk=d.get("risk", "medium") if d.get("risk") in ("low", "medium", "high") else "medium",
            eta=d.get("eta", "unknown"),
            rationale=d.get("rationale", ""),
        )

    # ── Persistence ──────────────────────────────────────────────────────────

    @staticmethod
    async def _persist(
        db: AsyncSession,
        incident: Incident,
        execution: RecoveryExecution | None,
        result: RecommendationResult,
    ) -> None:
        # Format full recommendation text
        rec_text = result.top_recommendation or ""
        if result.options:
            lines = [f"Recommended action: {result.options[0].action}"]
            lines.append(f"Risk: {result.options[0].risk} | ETA: {result.options[0].eta}")
            lines.append(f"Rationale: {result.options[0].rationale}")
            if len(result.options) > 1:
                lines.append(f"Alternative 1: {result.options[1].action} (risk: {result.options[1].risk})")
            if len(result.options) > 2:
                lines.append(f"Alternative 2: {result.options[2].action} (risk: {result.options[2].risk})")
            rec_text = "\n".join(lines)

        _default_steps = [
            {"id": "detected",       "label": "Incident detected",                 "state": "done"},
            {"id": "evidence",       "label": "Evidence collected",                "state": "done"},
            {"id": "investigation",  "label": "Root cause investigation",          "state": "done"},
            {"id": "agents",         "label": "Relevant agents selected",          "state": "done"},
            {"id": "recommendation", "label": "Recovery recommendation generated", "state": "done"},
            {"id": "approval",       "label": "Approval if required",             "state": "running"},
            {"id": "action",         "label": "Recovery action executed",          "state": "pending"},
            {"id": "verification",   "label": "Service health verified",           "state": "pending"},
            {"id": "outcome",        "label": "Incident resolved or escalated",    "state": "pending"},
        ]

        now_iso = datetime.now(timezone.utc).isoformat()

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident.id,
                selected_agents=["monitoring", "detection", "log-analysis",
                                  "root-cause", "impact", "solution"],
                evidence=[],
                recommendation=rec_text,
                steps=_default_steps,
            )
            db.add(execution)
        else:
            execution.recommendation = rec_text
            agents = list(execution.selected_agents or [])
            if "solution" not in agents:
                agents.append("solution")
            execution.selected_agents = agents

        # Mark recommendation step done, approval step running
        now_iso = datetime.now(timezone.utc).isoformat()
        steps = list(execution.steps or _default_steps)
        new_steps = []
        for step in steps:
            s = dict(step)  # copy so SQLAlchemy detects mutation
            if s.get("id") == "recommendation":
                s["state"] = "done"
                s["at"] = now_iso
                s["detail"] = result.top_recommendation or "Recommendation generated."
            if s.get("id") == "approval":
                s["state"] = "running"
                s["at"] = now_iso
                s["detail"] = "Awaiting auto-approval for recovery action."
            new_steps.append(s)
        execution.steps = new_steps

        await db.commit()
        logger.info(
            "Recommendation persisted for incident %s: %s",
            incident.id, (result.top_recommendation or "")[:80],
        )

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(
        incident_id: str, service: str, top_recommendation: str | None
    ) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "recommendation_ready",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "recommendation": top_recommendation,
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
solution_recommendation_agent = SolutionRecommendationAgent()
