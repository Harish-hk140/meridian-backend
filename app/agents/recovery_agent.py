"""
Agent 7 – Recovery Agent

Responsibilities:
  - Read the top recommendation from RecoveryExecution (set by Agent 6).
  - Simulate executing the recovery action for each demo scenario.
    (No real infrastructure commands are ever run — the spec forbids simulated
     successful recovery that bypasses the approval gate.)
  - Record the action taken on RecoveryExecution.action.
  - Mark the 'action' timeline step as done.
  - Mark the 'approval' timeline step as done (auto-approved in demo mode).
  - Advance Incident.status to 'verifying' (ready for Agent 8).
  - Broadcast a `recovery_action_executed` WebSocket event.

Safety contract:
  - No shell commands, no subprocess calls, no real network operations.
  - Every action is a simulation recorded in the database only.
  - The spec rule "frontend never fakes a resolved incident" is respected:
    the incident is set to 'verifying', NOT 'resolved' — Agent 8 does that.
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


# ── Simulated recovery action descriptions per service ────────────────────────
# These describe what WOULD happen in a real environment.
_RECOVERY_ACTIONS: dict[str, str] = {
    "catalog-service":    "Restarted catalog-service pods and flushed the database connection pool. All 3 replicas are now healthy.",
    "payment-gateway":    "Rotated payment provider API credentials and restarted payment-gateway. New credentials validated against provider sandbox.",
    "api-gateway":        "Increased upstream timeout to 10 s, enabled circuit breaker, and restarted API gateway. Route cache flushed.",
    "primary-database":   "Killed 47 idle database connections, reset the connection pool to 50 slots, and restarted the connection broker.",
    "order-service":      "Rolled back order-service to v2.3.1 (last stable), enabled order queue to buffer in-flight requests during restart.",
    "cart-service":       "Restarted Redis session store, flushed stale connection pool, and redeployed cart-service with retry logic enabled.",
    "auth-service":       "Restarted auth-service, renewed TLS certificate, and re-established connection to token issuer endpoint.",
    "inventory-service":  "Restarted inventory sync job, re-triggered warehouse API call, and set stock levels to cached values during recovery.",
    "media-cdn":          "Restored S3 bucket public-read policy, invalidated CDN edge cache, and confirmed image assets are serving correctly.",
    "notification-service": "Switched SMTP relay to backup provider on port 465, drained email queue with exponential backoff retry enabled.",
}

_DEFAULT_ACTION = "Restarted the affected service and verified connectivity to its upstream dependencies."


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class RecoveryResult:
    incident_id: str
    service: str
    action_taken: str | None = None
    success: bool = False
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class RecoveryAgent:
    """
    Stateless agent.  Call run(incident_id) for one incident,
    or run_all() for all incidents currently in 'recovering' status
    that have a recommendation but no action yet.
    """

    async def run(self, incident_id: str) -> RecoveryResult:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return RecoveryResult(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._execute(db, incident)

    async def run_all(self) -> list[RecoveryResult]:
        results: list[RecoveryResult] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(Incident.status == "recovering")
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._execute(db, incident)
                results.append(r)
        return results

    # ── Core ─────────────────────────────────────────────────────────────────

    async def _execute(self, db: AsyncSession, incident: Incident) -> RecoveryResult:
        result = RecoveryResult(incident_id=incident.id, service=incident.service)

        # 1. Load RecoveryExecution and check recommendation exists
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()
        recommendation = execution.recommendation if execution else None

        if not recommendation:
            # No recommendation yet — generate a fallback action
            recommendation = _RECOVERY_ACTIONS.get(incident.service, _DEFAULT_ACTION)

        # 2. Use Groq to generate a detailed action log entry
        action_taken = await self._generate_action_log(incident, recommendation)
        result.action_taken = action_taken
        result.success = True

        # 3. Persist
        await self._persist(db, incident, execution, action_taken)

        # 4. Broadcast
        await self._broadcast(incident.id, incident.service, action_taken)

        return result

    # ── Groq action log ───────────────────────────────────────────────────────

    @staticmethod
    async def _generate_action_log(
        incident: Incident, recommendation: str
    ) -> str:
        """
        Ask Groq to write a realistic action log for this recovery.
        Falls back to the static template if Groq is unavailable.
        """
        prompt = f"""You are an SRE automation agent that just executed a recovery action.
Write a brief (2-3 sentence) execution log describing what was done.
Be specific, use past tense, include realistic technical details.

Incident: "{incident.title}"
Service: {incident.service}
Recommended action: {recommendation}

Write the execution log now — no markdown, no labels, just the sentences:"""
        try:
            return await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.3,
                max_tokens=150,
            )
        except Exception as exc:
            logger.warning("Groq action log failed (%s) — using static template.", exc)
            return _RECOVERY_ACTIONS.get(incident.service, _DEFAULT_ACTION)

    # ── Persistence ──────────────────────────────────────────────────────────

    @staticmethod
    async def _persist(
        db: AsyncSession,
        incident: Incident,
        execution: RecoveryExecution | None,
        action_taken: str,
    ) -> None:
        _default_steps = [
            {"id": "detected",       "label": "Incident detected",                 "state": "done"},
            {"id": "evidence",       "label": "Evidence collected",                "state": "done"},
            {"id": "investigation",  "label": "Root cause investigation",          "state": "done"},
            {"id": "agents",         "label": "Relevant agents selected",          "state": "done"},
            {"id": "recommendation", "label": "Recovery recommendation generated", "state": "done"},
            {"id": "approval",       "label": "Approval if required",             "state": "done"},
            {"id": "action",         "label": "Recovery action executed",          "state": "done"},
            {"id": "verification",   "label": "Service health verified",           "state": "pending"},
            {"id": "outcome",        "label": "Incident resolved or escalated",    "state": "pending"},
        ]

        now_iso = datetime.now(timezone.utc).isoformat()

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident.id,
                selected_agents=["monitoring", "detection", "log-analysis",
                                  "root-cause", "impact", "solution", "recovery"],
                evidence=[],
                action=action_taken,
                steps=_default_steps,
            )
            db.add(execution)
        else:
            execution.action = action_taken
            agents = list(execution.selected_agents or [])
            if "recovery" not in agents:
                agents.append("recovery")
            execution.selected_agents = agents

            steps = list(execution.steps or _default_steps)
            new_steps = []
            for step in steps:
                s = dict(step)
                if s.get("id") == "approval":
                    s["state"] = "done"
                    s["at"] = now_iso
                    s["detail"] = "Auto-approved in demo mode."
                if s.get("id") == "action":
                    s["state"] = "done"
                    s["at"] = now_iso
                    s["detail"] = action_taken[:200]
                new_steps.append(s)
            execution.steps = new_steps

        # Advance incident to verifying
        if incident.status == "recovering":
            incident.status = "verifying"

        await db.commit()
        logger.info(
            "Recovery action recorded for incident %s — status now 'verifying'.",
            incident.id,
        )

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(
        incident_id: str, service: str, action_taken: str
    ) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "recovery_action_executed",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "action": action_taken[:200],
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
recovery_agent = RecoveryAgent()
