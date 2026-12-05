"""
Agent 9 – Learning Agent

Responsibilities:
  - After an incident reaches 'resolved' or 'escalated', extract lessons
    from the full RecoveryExecution record.
  - Calculate time-to-detect and time-to-resolve metrics.
  - Use Groq to generate a concise insight: what worked, what failed,
    and what should be automated or improved next time.
  - Persist a LearningRecord for the incident (one per incident, idempotent).
  - Broadcast a `learning_recorded` WebSocket event.

What it does NOT do:
  - It does not modify the Incident or RecoveryExecution records.
  - It does not trigger further recovery.
  - It does not expose learning records to the public API without auth
    (the records are internal and read by Agent 10).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.core.groq_client import groq_chat
from app.models.learning_record import LearningRecord
from app.models.sentinel import Incident, RecoveryExecution

logger = logging.getLogger(__name__)


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class LearningResult:
    incident_id: str
    service: str
    outcome: str                        # resolved | escalated | skipped
    record_id: str | None = None
    groq_insight: str | None = None
    time_to_detect_min: float | None = None
    time_to_resolve_min: float | None = None
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class LearningAgent:
    """
    Stateless agent.  Call run(incident_id) for one incident,
    or run_all() for all resolved/escalated incidents without a learning record.
    """

    async def run(self, incident_id: str) -> LearningResult:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return LearningResult(
                    incident_id=incident_id,
                    service="unknown",
                    outcome="skipped",
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._learn(db, incident)

    async def run_all(self) -> list[LearningResult]:
        """Process all resolved/escalated incidents that have no learning record yet."""
        results: list[LearningResult] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(
                    Incident.status.in_(["resolved", "escalated"])
                )
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._learn(db, incident)
                results.append(r)
        return results

    # ── Core ─────────────────────────────────────────────────────────────────

    async def _learn(self, db: AsyncSession, incident: Incident) -> LearningResult:
        result = LearningResult(
            incident_id=incident.id,
            service=incident.service,
            outcome=incident.status,
        )

        if incident.status not in ("resolved", "escalated"):
            result.outcome = "skipped"
            result.errors.append(
                f"Incident {incident.id} is in '{incident.status}' status — only resolved/escalated incidents are processed."
            )
            return result

        # 1. Idempotency — skip if already recorded
        existing = await db.scalar(
            select(LearningRecord).where(LearningRecord.incident_id == incident.id)
        )
        if existing:
            result.record_id = existing.id
            result.outcome = "skipped"
            result.errors.append(f"Learning record already exists for incident {incident.id}.")
            return result

        # 2. Load RecoveryExecution for context
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        # 3. Calculate metrics
        ttd, ttr = self._calculate_metrics(incident, execution)
        result.time_to_detect_min = ttd
        result.time_to_resolve_min = ttr

        # 4. Ask Groq for insight
        insight = await self._generate_insight(incident, execution)
        result.groq_insight = insight

        # 5. Extract structured fields from execution
        action_worked = execution.action if execution and incident.status == "resolved" else None
        action_failed = execution.action if execution and incident.status == "escalated" else None
        verification_msg = None
        if execution and execution.verification:
            verification_msg = execution.verification.get("message")

        # 6. Persist
        record = LearningRecord(
            incident_id=incident.id,
            service=incident.service,
            incident_title=incident.title,
            severity=incident.severity,
            outcome=incident.status,
            root_cause_summary=incident.root_cause,
            action_that_worked=action_worked,
            action_that_failed=action_failed,
            recommendation_for_next_time=self._extract_recommendation(insight),
            groq_insight=insight,
            time_to_detect_min=ttd,
            time_to_resolve_min=ttr,
        )
        db.add(record)
        await db.commit()
        await db.refresh(record)
        result.record_id = record.id

        logger.info(
            "Learning record created for incident %s (%s) — outcome: %s, TTR: %.1f min",
            incident.id, incident.service, incident.status, ttr or 0,
        )

        # 7. Broadcast
        await self._broadcast(incident.id, incident.service, incident.status, insight)

        return result

    # ── Metrics ───────────────────────────────────────────────────────────────

    @staticmethod
    def _calculate_metrics(
        incident: Incident, execution: RecoveryExecution | None
    ) -> tuple[float | None, float | None]:
        """Return (time_to_detect_min, time_to_resolve_min)."""
        now = datetime.now(timezone.utc)
        detected_at = incident.detected_at
        # Ensure timezone-aware
        if detected_at.tzinfo is None:
            detected_at = detected_at.replace(tzinfo=timezone.utc)

        resolved_at = incident.resolved_at or now
        if resolved_at.tzinfo is None:
            resolved_at = resolved_at.replace(tzinfo=timezone.utc)

        # Time to detect: from detected_at to execution start (Agent 2 raised incident)
        ttd: float | None = None
        if execution:
            started = execution.started_at
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            ttd = round((started - detected_at).total_seconds() / 60, 2)

        # Time to resolve: from detected_at to resolved_at
        ttr = round((resolved_at - detected_at).total_seconds() / 60, 2)

        return ttd, ttr

    # ── Groq insight ─────────────────────────────────────────────────────────

    @staticmethod
    async def _generate_insight(
        incident: Incident, execution: RecoveryExecution | None
    ) -> str:
        evidence_lines = "\n".join(
            f"  - {e}" for e in (execution.evidence or [])[:8]
        ) if execution else "  - No evidence recorded"

        action = (execution.action or "No action recorded") if execution else "No action recorded"
        verification = "N/A"
        if execution and execution.verification:
            verification = execution.verification.get("message", "N/A")

        prompt = f"""You are a senior SRE writing a post-incident learning report.
Summarise what happened, what worked, what failed, and what should be improved.

Incident: "{incident.title}"
Service: {incident.service}
Severity: {incident.severity}
Outcome: {incident.status}
Root cause: {incident.root_cause or "not determined"}
Recovery action taken: {action}
Verification result: {verification}
Key evidence:
{evidence_lines}

Write exactly 3 short sentences:
1. What caused the incident.
2. What resolved it (or why it was escalated).
3. One concrete improvement to prevent recurrence.

No markdown, no labels, just the 3 sentences:"""
        try:
            return await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.3,
                max_tokens=200,
            )
        except Exception as exc:
            logger.warning("Groq learning insight failed (%s) — using fallback.", exc)
            outcome_text = (
                f"The recovery action '{action[:60]}' resolved the issue."
                if incident.status == "resolved"
                else "The recovery action did not resolve the issue and the incident was escalated."
            )
            return (
                f"The {incident.service} incident was caused by: {incident.root_cause or 'an undetermined fault'}. "
                f"{outcome_text} "
                f"Consider adding automated health checks and runbooks for {incident.service} to reduce future MTTR."
            )

    @staticmethod
    def _extract_recommendation(insight: str | None) -> str | None:
        """Extract the last sentence of the insight as the recommendation."""
        if not insight:
            return None
        sentences = [s.strip() for s in insight.split(".") if s.strip()]
        return sentences[-1] + "." if sentences else None

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(
        incident_id: str, service: str, outcome: str, insight: str | None
    ) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "learning_recorded",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "outcome": outcome,
                    "insight": (insight or "")[:200],
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
learning_agent = LearningAgent()
