"""
Agent 5 – Impact Analysis Agent

Responsibilities:
  - Estimate the blast radius of a confirmed incident:
      • Affected user count (estimated from service traffic model)
      • Affected dependent services (derived from service dependency map)
      • Business impact category: revenue | availability | data | operational
      • Estimated revenue impact (USD/min) for revenue-affecting services
      • Impact severity score 1–10
  - Use Groq to generate a human-readable impact summary.
  - Persist impact data onto RecoveryExecution.evidence (appended).
  - Mark the 'recommendation' timeline step as 'running' (signals Agent 6 is next).
  - Broadcast an `impact_assessed` WebSocket event.

What it does NOT do:
  - It does not access real analytics or billing systems.
  - It does not propose solutions (Agent 6).
  - It does not change Incident.status — that is Agent 6's job.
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


# ── Service metadata ──────────────────────────────────────────────────────────
# Estimated active users per minute hitting each service (demo values).
_SERVICE_USERS_PER_MIN: dict[str, int] = {
    "api-gateway":          1200,
    "catalog-service":      950,
    "cart-service":         420,
    "order-service":        180,
    "payment-gateway":      160,
    "auth-service":         310,
    "inventory-service":    80,
    "media-cdn":            880,
    "notification-service": 170,
    "primary-database":     1100,
}

# Average order value and revenue rate (USD/min) per service
_REVENUE_RATE_USD_PER_MIN: dict[str, float] = {
    "payment-gateway":  480.0,
    "order-service":    420.0,
    "cart-service":     210.0,
    "catalog-service":  120.0,
    "api-gateway":      390.0,
    "primary-database": 450.0,
    "auth-service":     150.0,
    "inventory-service":  30.0,
    "media-cdn":          60.0,
    "notification-service": 10.0,
}

# Downstream dependencies — if service X is down, these are also affected
_DEPENDENCY_MAP: dict[str, list[str]] = {
    "primary-database":   ["catalog-service", "order-service", "cart-service", "auth-service", "inventory-service"],
    "api-gateway":        ["catalog-service", "cart-service", "order-service", "payment-gateway", "auth-service"],
    "auth-service":       ["cart-service", "order-service", "payment-gateway"],
    "catalog-service":    ["cart-service"],
    "cart-service":       ["order-service"],
    "order-service":      ["payment-gateway", "notification-service"],
    "payment-gateway":    ["notification-service"],
    "inventory-service":  [],
    "media-cdn":          [],
    "notification-service": [],
}

# Business impact category per service
_IMPACT_CATEGORY: dict[str, str] = {
    "payment-gateway":    "revenue",
    "order-service":      "revenue",
    "cart-service":       "revenue",
    "primary-database":   "revenue",
    "api-gateway":        "availability",
    "catalog-service":    "availability",
    "auth-service":       "availability",
    "inventory-service":  "operational",
    "media-cdn":          "availability",
    "notification-service": "operational",
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class ImpactAssessment:
    service: str
    affected_users_per_min: int
    affected_dependent_services: list[str]
    impact_category: str          # revenue | availability | data | operational
    revenue_impact_usd_per_min: float
    impact_score: int             # 1–10
    summary: str                  # human-readable paragraph from Groq
    errors: list[str] = field(default_factory=list)


@dataclass
class ImpactAnalysisResult:
    incident_id: str
    service: str
    assessment: ImpactAssessment | None = None
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class ImpactAnalysisAgent:
    """
    Stateless agent.  Call run(incident_id) for one incident,
    or run_all() for all incidents currently in 'recovering' status.
    """

    async def run(self, incident_id: str) -> ImpactAnalysisResult:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return ImpactAnalysisResult(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                )
            return await self._analyse(db, incident)

    async def run_all(self) -> list[ImpactAnalysisResult]:
        results: list[ImpactAnalysisResult] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(Incident.status == "recovering")
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._analyse(db, incident)
                results.append(r)
        return results

    # ── Core ─────────────────────────────────────────────────────────────────

    async def _analyse(self, db: AsyncSession, incident: Incident) -> ImpactAnalysisResult:
        result = ImpactAnalysisResult(incident_id=incident.id, service=incident.service)

        # 1. Rule-based metrics
        assessment = self._compute_impact(incident)

        # 2. Groq summary
        assessment.summary = await self._summarise_with_groq(incident, assessment)

        result.assessment = assessment

        # 3. Persist onto RecoveryExecution
        await self._persist(db, incident, assessment)

        # 4. Broadcast
        await self._broadcast(incident.id, incident.service, assessment)

        return result

    # ── Rule-based computation ────────────────────────────────────────────────

    @staticmethod
    def _compute_impact(incident: Incident) -> ImpactAssessment:
        service = incident.service
        users = _SERVICE_USERS_PER_MIN.get(service, 100)
        deps = _DEPENDENCY_MAP.get(service, [])
        category = _IMPACT_CATEGORY.get(service, "operational")
        revenue = _REVENUE_RATE_USD_PER_MIN.get(service, 0.0)

        # Add users from dependent services
        total_users = users + sum(_SERVICE_USERS_PER_MIN.get(d, 0) for d in deps)
        # Add revenue from dependent services
        total_revenue = revenue + sum(_REVENUE_RATE_USD_PER_MIN.get(d, 0.0) for d in deps)

        # Score 1-10: based on user count, revenue impact, and severity
        severity_weight = {"low": 1, "medium": 2, "high": 3, "critical": 4}.get(incident.severity, 2)
        raw_score = (total_users / 200) + (total_revenue / 100) + severity_weight
        impact_score = min(10, max(1, round(raw_score)))

        return ImpactAssessment(
            service=service,
            affected_users_per_min=total_users,
            affected_dependent_services=deps,
            impact_category=category,
            revenue_impact_usd_per_min=total_revenue,
            impact_score=impact_score,
            summary="",   # filled by Groq
        )

    # ── Groq summary ─────────────────────────────────────────────────────────

    @staticmethod
    async def _summarise_with_groq(
        incident: Incident, assessment: ImpactAssessment
    ) -> str:
        dep_list = (
            ", ".join(assessment.affected_dependent_services)
            if assessment.affected_dependent_services
            else "none"
        )
        prompt = f"""You are an SRE impact analyst for a demo e-commerce platform.
Summarise the business impact of this incident in 2-3 sentences. Be specific and direct.

Incident: "{incident.title}"
Service: {incident.service}
Root cause: {incident.root_cause or "under investigation"}
Impact category: {assessment.impact_category}
Estimated affected users/min: {assessment.affected_users_per_min}
Dependent services also affected: {dep_list}
Estimated revenue impact: ${assessment.revenue_impact_usd_per_min:.0f}/min
Impact score: {assessment.impact_score}/10

Write the summary now — no markdown, no labels, just the sentences:"""
        try:
            return await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.3,
                max_tokens=150,
            )
        except Exception as exc:
            logger.warning("Groq impact summary failed (%s) — using fallback.", exc)
            return (
                f"The {incident.service} incident is affecting approximately "
                f"{assessment.affected_users_per_min} users per minute "
                f"with an estimated revenue impact of "
                f"${assessment.revenue_impact_usd_per_min:.0f}/min. "
                f"Impact score: {assessment.impact_score}/10 ({assessment.impact_category})."
            )

    # ── Persistence ──────────────────────────────────────────────────────────

    @staticmethod
    async def _persist(
        db: AsyncSession,
        incident: Incident,
        assessment: ImpactAssessment,
    ) -> None:
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        impact_evidence = [
            f"Impact: {assessment.affected_users_per_min} users/min affected",
            f"Revenue impact: ${assessment.revenue_impact_usd_per_min:.0f}/min",
            f"Impact score: {assessment.impact_score}/10 ({assessment.impact_category})",
            f"Dependent services: {', '.join(assessment.affected_dependent_services) or 'none'}",
            f"Impact summary: {assessment.summary[:200]}",
        ]

        _default_steps = [
            {"id": "detected",       "label": "Incident detected",                 "state": "done"},
            {"id": "evidence",       "label": "Evidence collected",                "state": "done"},
            {"id": "investigation",  "label": "Root cause investigation",          "state": "done"},
            {"id": "agents",         "label": "Relevant agents selected",          "state": "done"},
            {"id": "recommendation", "label": "Recovery recommendation generated", "state": "pending"},
            {"id": "approval",       "label": "Approval if required",             "state": "pending"},
            {"id": "action",         "label": "Recovery action executed",          "state": "pending"},
            {"id": "verification",   "label": "Service health verified",           "state": "pending"},
            {"id": "outcome",        "label": "Incident resolved or escalated",    "state": "pending"},
        ]

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident.id,
                selected_agents=["monitoring", "detection", "log-analysis", "root-cause", "impact"],
                evidence=impact_evidence,
                steps=_default_steps,
            )
            db.add(execution)
        else:
            # Merge evidence
            existing = list(execution.evidence or [])
            for e in impact_evidence:
                if e not in existing:
                    existing.append(e)
            execution.evidence = existing
            # Add agent to list
            agents = list(execution.selected_agents or [])
            if "impact" not in agents:
                agents.append("impact")
            execution.selected_agents = agents

        # Mark recommendation step as running (Agent 6 picks it up)
        now_iso = datetime.now(timezone.utc).isoformat()
        steps = list(execution.steps or _default_steps)
        for step in steps:
            if step.get("id") == "recommendation":
                step["state"] = "running"
                step["at"] = now_iso
                step["detail"] = "Impact assessed. Generating recovery recommendation."
        execution.steps = steps

        await db.commit()
        logger.info(
            "Impact assessment persisted for incident %s — score %d/10",
            incident.id, assessment.impact_score,
        )

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast(
        incident_id: str, service: str, assessment: ImpactAssessment
    ) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast(
                "impact_assessed",
                {
                    "incidentId": incident_id,
                    "service": service,
                    "impactScore": assessment.impact_score,
                    "affectedUsers": assessment.affected_users_per_min,
                    "revenueImpactPerMin": assessment.revenue_impact_usd_per_min,
                    "category": assessment.impact_category,
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
impact_analysis_agent = ImpactAnalysisAgent()
