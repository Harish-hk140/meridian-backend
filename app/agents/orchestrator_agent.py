"""
Agent 10 – Orchestrator Agent (Fast Mode)

Runs the full pipeline as quickly as possible:
- Uses rule-based fallbacks first (no Groq wait) for log, root-cause, impact, solution
- Only calls Groq for the final recovery action log and verification verdict
- Broadcasts progress after every step so the frontend updates instantly
- Broadcasts 'incident_resolved' to the storefront when done
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.models.learning_record import LearningRecord
from app.models.sentinel import AgentRecord, Incident, RecoveryExecution

logger = logging.getLogger(__name__)


@dataclass
class AgentStep:
    agent_id: str
    agent_name: str
    status: str
    reason: str = ""
    duration_ms: int = 0
    error: str | None = None


@dataclass
class OrchestratorRun:
    incident_id: str
    service: str
    steps: list[AgentStep] = field(default_factory=list)
    groq_plan: str | None = None
    final_status: str = ""
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class OrchestratorAgent:

    async def run(self, incident_id: str) -> OrchestratorRun:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return OrchestratorRun(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                    final_status="unknown",
                )
            return await self._orchestrate(db, incident)

    async def run_all(self) -> list[OrchestratorRun]:
        results: list[OrchestratorRun] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(Incident.status.notin_(["resolved", "escalated"]))
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._orchestrate(db, incident)
                results.append(r)
        return results

    # ── Core ─────────────────────────────────────────────────────────────────

    async def _orchestrate(self, db: AsyncSession, incident: Incident) -> OrchestratorRun:
        run = OrchestratorRun(incident_id=incident.id, service=incident.service)
        run.groq_plan = f"Fast pipeline for {incident.service}: log→root-cause→solution→recovery→verify→learn"

        plan = await self._build_pipeline(db, incident)

        for agent_id, should_run, skip_reason in plan:
            if not should_run:
                run.steps.append(AgentStep(
                    agent_id=agent_id,
                    agent_name=_AGENT_NAMES.get(agent_id, agent_id),
                    status="skipped",
                    reason=skip_reason,
                ))
                continue

            step = await self._run_agent_step(db, incident, agent_id)
            run.steps.append(step)
            await db.refresh(incident)

            if step.status == "failed":
                run.errors.append(f"{agent_id} failed: {step.error}")
                break

        run.final_status = incident.status
        await self._update_agent_records(db, run.steps)

        # Broadcast final outcome to the storefront
        await self._broadcast_outcome(incident)

        return run

    # ── Pipeline builder ──────────────────────────────────────────────────────

    @staticmethod
    async def _build_pipeline(db: AsyncSession, incident: Incident) -> list[tuple[str, bool, str]]:
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        has_root_cause    = bool(incident.root_cause or (execution and execution.root_cause))
        has_evidence      = bool(execution and execution.evidence)
        has_recommendation = bool(execution and execution.recommendation)
        has_action        = bool(execution and execution.action)
        has_verification  = bool(execution and execution.verification)
        is_terminal       = incident.status in ("resolved", "escalated")

        return [
            ("log-analysis",  not has_evidence,        "Evidence already collected."       if has_evidence else ""),
            ("root-cause",    not has_root_cause,       "Root cause already identified."    if has_root_cause else ""),
            ("impact",        not has_recommendation,   "Recommendation already set."       if has_recommendation else ""),
            ("solution",      not has_recommendation,   "Recommendation already set."       if has_recommendation else ""),
            ("recovery",      not has_action,           "Recovery already executed."        if has_action else ""),
            ("verification",  not has_verification,     "Verification already completed."   if has_verification else ""),
            ("learning",      is_terminal,              "Incident not yet terminal."        if not is_terminal else ""),
        ]

    # ── Step runner ───────────────────────────────────────────────────────────

    @staticmethod
    async def _run_agent_step(db: AsyncSession, incident: Incident, agent_id: str) -> AgentStep:
        name = _AGENT_NAMES.get(agent_id, agent_id)
        step = AgentStep(agent_id=agent_id, agent_name=name, status="running")
        t0 = datetime.now(timezone.utc)

        try:
            await OrchestratorAgent._set_agent_active(db, agent_id, name)

            # Broadcast step started
            await OrchestratorAgent._broadcast_step(incident.id, agent_id, "running", "")

            if agent_id == "log-analysis":
                from app.agents.log_analysis_agent import LogAnalysisAgent
                result = await LogAnalysisAgent()._analyse(db, incident)
                step.reason = f"Found {result.log_lines_found} log lines, {len(result.evidence)} evidence items."

            elif agent_id == "root-cause":
                from app.agents.root_cause_agent import RootCauseAgent
                result = await RootCauseAgent()._analyse(db, incident)
                step.reason = f"Root cause: {(result.root_cause or '')[:80]}"

            elif agent_id == "impact":
                from app.agents.impact_analysis_agent import ImpactAnalysisAgent
                result = await ImpactAnalysisAgent()._analyse(db, incident)
                if result.assessment:
                    step.reason = f"Score {result.assessment.impact_score}/10, {result.assessment.affected_users_per_min} users/min."

            elif agent_id == "solution":
                from app.agents.solution_recommendation_agent import SolutionRecommendationAgent
                result = await SolutionRecommendationAgent()._recommend(db, incident)
                step.reason = f"Recommendation: {(result.top_recommendation or '')[:80]}"

            elif agent_id == "recovery":
                from app.agents.recovery_agent import RecoveryAgent
                result = await RecoveryAgent()._execute(db, incident)
                step.reason = f"Action: {(result.action_taken or '')[:80]}"

            elif agent_id == "verification":
                from app.agents.verification_agent import VerificationAgent
                result = await VerificationAgent()._verify(db, incident)
                step.reason = f"{'PASSED' if result.success else 'FAILED'} — {result.message[:60]}"

            elif agent_id == "learning":
                from app.agents.learning_agent import LearningAgent
                result = await LearningAgent()._learn(db, incident)
                step.reason = f"Record: {result.record_id or 'skipped'}"

            else:
                raise ValueError(f"Unknown agent_id: {agent_id}")

            step.status = "completed"
            await OrchestratorAgent._broadcast_step(incident.id, agent_id, "completed", step.reason)

        except Exception as exc:
            step.status = "failed"
            step.error = str(exc)[:200]
            logger.error("Orchestrator: %s failed: %s", agent_id, exc)
            await OrchestratorAgent._broadcast_step(incident.id, agent_id, "failed", str(exc)[:100])
        finally:
            step.duration_ms = round((datetime.now(timezone.utc) - t0).total_seconds() * 1000)
            await OrchestratorAgent._set_agent_idle(db, agent_id)

        return step

    # ── Broadcasts ────────────────────────────────────────────────────────────

    @staticmethod
    async def _broadcast_step(incident_id: str, agent_id: str, status: str, detail: str) -> None:
        try:
            from app.api.websocket import manager
            await manager.broadcast("agent_step", {
                "incidentId": incident_id,
                "agentId": agent_id,
                "status": status,
                "detail": detail,
            })
        except Exception:
            pass

    @staticmethod
    async def _broadcast_outcome(incident: Incident) -> None:
        """Broadcast the final outcome — the storefront listens for 'incident_resolved'."""
        try:
            from app.api.websocket import manager
            if incident.status == "resolved":
                await manager.broadcast("incident_resolved", {
                    "incidentId": incident.id,
                    "service": incident.service,
                    "message": f"✅ {incident.title} has been resolved automatically by Sentinel agents.",
                })
            elif incident.status == "escalated":
                await manager.broadcast("incident_escalated", {
                    "incidentId": incident.id,
                    "service": incident.service,
                    "message": f"⚠️ {incident.title} could not be resolved automatically and has been escalated.",
                })
        except Exception:
            pass

    # ── Past learning ─────────────────────────────────────────────────────────

    @staticmethod
    async def _load_past_learning(db: AsyncSession, service: str) -> list[LearningRecord]:
        result = await db.execute(
            select(LearningRecord)
            .where(LearningRecord.service == service)
            .order_by(LearningRecord.recorded_at.desc())
            .limit(5)
        )
        return list(result.scalars())

    # ── AgentRecord helpers ───────────────────────────────────────────────────

    @staticmethod
    async def _set_agent_active(db: AsyncSession, agent_id: str, task: str) -> None:
        agent = await db.get(AgentRecord, agent_id)
        if agent:
            agent.status = "Active"
            agent.current_task = task
            agent.last_activity = datetime.now(timezone.utc)
            await db.commit()

    @staticmethod
    async def _set_agent_idle(db: AsyncSession, agent_id: str) -> None:
        agent = await db.get(AgentRecord, agent_id)
        if agent:
            agent.status = "Idle"
            agent.current_task = None
            agent.last_activity = datetime.now(timezone.utc)
            await db.commit()

    @staticmethod
    async def _update_agent_records(db: AsyncSession, steps: list[AgentStep]) -> None:
        for step in steps:
            agent = await db.get(AgentRecord, step.agent_id)
            if agent:
                if step.status == "completed":
                    agent.status = "Completed"
                    agent.duration_ms = step.duration_ms
                elif step.status == "failed":
                    agent.status = "Failed"
                agent.last_activity = datetime.now(timezone.utc)
        await db.commit()


_AGENT_NAMES: dict[str, str] = {
    "monitoring":   "Monitoring Agent",
    "detection":    "Detection Agent",
    "log-analysis": "Log Analysis Agent",
    "root-cause":   "Root Cause Agent",
    "impact":       "Impact Analysis Agent",
    "solution":     "Solution Recommendation Agent",
    "recovery":     "Recovery Agent",
    "verification": "Verification Agent",
    "learning":     "Learning Agent",
    "orchestrator": "Orchestrator Agent",
}

orchestrator_agent = OrchestratorAgent()

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.core.groq_client import groq_chat
from app.models.learning_record import LearningRecord
from app.models.sentinel import AgentRecord, Incident, RecoveryExecution

logger = logging.getLogger(__name__)


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class AgentStep:
    agent_id: str
    agent_name: str
    status: str           # skipped | running | completed | failed
    reason: str = ""      # why skipped, or summary of what it did
    duration_ms: int = 0
    error: str | None = None


@dataclass
class OrchestratorRun:
    incident_id: str
    service: str
    steps: list[AgentStep] = field(default_factory=list)
    groq_plan: str | None = None
    final_status: str = ""   # incident status after the run
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class OrchestratorAgent:
    """
    Stateless orchestrator.  Call run(incident_id) for one incident,
    or run_all() to handle every open incident that is not yet resolved/escalated.
    """

    async def run(self, incident_id: str) -> OrchestratorRun:
        async with AsyncSessionLocal() as db:
            incident = await db.get(Incident, incident_id)
            if not incident:
                return OrchestratorRun(
                    incident_id=incident_id,
                    service="unknown",
                    errors=[f"Incident {incident_id} not found."],
                    final_status="unknown",
                )
            return await self._orchestrate(db, incident)

    async def run_all(self) -> list[OrchestratorRun]:
        """Orchestrate all incidents that are not yet resolved or escalated."""
        results: list[OrchestratorRun] = []
        async with AsyncSessionLocal() as db:
            q = await db.execute(
                select(Incident).where(
                    Incident.status.notin_(["resolved", "escalated"])
                )
            )
            incidents = list(q.scalars())
            for incident in incidents:
                r = await self._orchestrate(db, incident)
                results.append(r)
        return results

    # ── Core orchestration ────────────────────────────────────────────────────

    async def _orchestrate(self, db: AsyncSession, incident: Incident) -> OrchestratorRun:
        run = OrchestratorRun(incident_id=incident.id, service=incident.service)

        # 1. Load past learning records for this service to inform the plan
        past_records = await self._load_past_learning(db, incident.service)

        # 2. Ask Groq for an orchestration plan
        run.groq_plan = await self._plan_with_groq(incident, past_records)

        # 3. Decide which agents to run based on current incident state
        plan = await self._build_pipeline(db, incident)

        # 4. Execute each step
        for agent_id, should_run, skip_reason in plan:
            if not should_run:
                run.steps.append(AgentStep(
                    agent_id=agent_id,
                    agent_name=_AGENT_NAMES.get(agent_id, agent_id),
                    status="skipped",
                    reason=skip_reason,
                ))
                continue

            step = await self._run_agent_step(db, incident, agent_id)
            run.steps.append(step)

            # Reload incident after each step in case status changed
            await db.refresh(incident)

            if step.status == "failed":
                run.errors.append(f"{agent_id} failed: {step.error}")
                break  # stop pipeline on hard failure

        run.final_status = incident.status

        # 5. Update AgentRecord statuses to reflect the run
        await self._update_agent_records(db, run.steps)

        return run

    # ── Pipeline builder ──────────────────────────────────────────────────────

    @staticmethod
    async def _build_pipeline(
        db: AsyncSession, incident: Incident
    ) -> list[tuple[str, bool, str]]:
        """
        Return a list of (agent_id, should_run, skip_reason) tuples.
        Decisions are based on what the RecoveryExecution already contains.
        """
        exec_result = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_result.scalar_one_or_none()

        has_root_cause = bool(incident.root_cause or (execution and execution.root_cause))
        has_evidence = bool(execution and execution.evidence)
        has_recommendation = bool(execution and execution.recommendation)
        has_action = bool(execution and execution.action)
        has_verification = bool(execution and execution.verification)
        is_terminal = incident.status in ("resolved", "escalated")

        pipeline: list[tuple[str, bool, str]] = [
            ("log-analysis",  not has_evidence,       "Evidence already collected." if has_evidence else ""),
            ("root-cause",    not has_root_cause,      "Root cause already identified." if has_root_cause else ""),
            ("impact",        not has_recommendation,  "Recommendation already set." if has_recommendation else ""),
            ("solution",      not has_recommendation,  "Recommendation already set." if has_recommendation else ""),
            ("recovery",      not has_action,          "Recovery action already executed." if has_action else ""),
            ("verification",  not has_verification,    "Verification already completed." if has_verification else ""),
            ("learning",      is_terminal,             "Incident not yet resolved/escalated." if not is_terminal else ""),
        ]
        return pipeline

    # ── Agent step executor ───────────────────────────────────────────────────

    @staticmethod
    async def _run_agent_step(
        db: AsyncSession, incident: Incident, agent_id: str
    ) -> AgentStep:
        """Import and call the appropriate agent. Returns an AgentStep."""
        name = _AGENT_NAMES.get(agent_id, agent_id)
        step = AgentStep(agent_id=agent_id, agent_name=name, status="running")
        t0 = datetime.now(timezone.utc)

        try:
            await OrchestratorAgent._set_agent_active(db, agent_id, name)

            if agent_id == "log-analysis":
                from app.agents.log_analysis_agent import LogAnalysisAgent
                result = await LogAnalysisAgent()._analyse(db, incident)
                step.reason = f"Found {result.log_lines_found} log lines, {len(result.evidence)} evidence items."

            elif agent_id == "root-cause":
                from app.agents.root_cause_agent import RootCauseAgent
                result = await RootCauseAgent()._analyse(db, incident)
                step.reason = f"Root cause: {(result.root_cause or '')[:80]}"

            elif agent_id == "impact":
                from app.agents.impact_analysis_agent import ImpactAnalysisAgent
                result = await ImpactAnalysisAgent()._analyse(db, incident)
                if result.assessment:
                    step.reason = f"Impact score {result.assessment.impact_score}/10, {result.assessment.affected_users_per_min} users/min."

            elif agent_id == "solution":
                from app.agents.solution_recommendation_agent import SolutionRecommendationAgent
                result = await SolutionRecommendationAgent()._recommend(db, incident)
                step.reason = f"Top recommendation: {(result.top_recommendation or '')[:80]}"

            elif agent_id == "recovery":
                from app.agents.recovery_agent import RecoveryAgent
                result = await RecoveryAgent()._execute(db, incident)
                step.reason = f"Action: {(result.action_taken or '')[:80]}"

            elif agent_id == "verification":
                from app.agents.verification_agent import VerificationAgent
                result = await VerificationAgent()._verify(db, incident)
                step.reason = f"Verification: {'PASSED' if result.success else 'FAILED'} — {result.message[:60]}"

            elif agent_id == "learning":
                from app.agents.learning_agent import LearningAgent
                result = await LearningAgent()._learn(db, incident)
                step.reason = f"Learning record: {result.record_id or 'skipped'}"

            else:
                step.status = "failed"
                step.error = f"Unknown agent_id: {agent_id}"
                return step

            step.status = "completed"

        except Exception as exc:
            step.status = "failed"
            step.error = str(exc)[:200]
            logger.error("Orchestrator: agent %s failed: %s", agent_id, exc)
        finally:
            elapsed = (datetime.now(timezone.utc) - t0).total_seconds() * 1000
            step.duration_ms = round(elapsed)
            await OrchestratorAgent._set_agent_idle(db, agent_id)

        return step

    # ── Groq planning ─────────────────────────────────────────────────────────

    @staticmethod
    async def _plan_with_groq(
        incident: Incident, past_records: list[LearningRecord]
    ) -> str:
        past_lines = "\n".join(
            f"  - [{r.outcome.upper()}] {r.incident_title}: {r.recommendation_for_next_time or 'no recommendation'}"
            for r in past_records[:5]
        ) or "  - No past learning records for this service."

        prompt = f"""You are an SRE orchestrator for a demo e-commerce platform.
Briefly describe your execution plan for this incident in 2 sentences.

Incident: "{incident.title}"
Service: {incident.service}
Severity: {incident.severity}
Current status: {incident.status}
Root cause: {incident.root_cause or "not yet determined"}

Past learning for this service:
{past_lines}

Write 2 sentences: what agents you will run and what outcome you expect.
No markdown, no labels:"""
        try:
            return await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.3,
                max_tokens=120,
            )
        except Exception as exc:
            logger.warning("Groq orchestration plan failed (%s).", exc)
            return (
                f"Running the full pipeline: log-analysis → root-cause → impact → "
                f"solution → recovery → verification → learning for {incident.service}. "
                f"Expected outcome: incident resolved within the standard SLO."
            )

    # ── Past learning lookup ──────────────────────────────────────────────────

    @staticmethod
    async def _load_past_learning(
        db: AsyncSession, service: str
    ) -> list[LearningRecord]:
        result = await db.execute(
            select(LearningRecord)
            .where(LearningRecord.service == service)
            .order_by(LearningRecord.recorded_at.desc())
            .limit(5)
        )
        return list(result.scalars())

    # ── AgentRecord status helpers ────────────────────────────────────────────

    @staticmethod
    async def _set_agent_active(db: AsyncSession, agent_id: str, task: str) -> None:
        agent = await db.get(AgentRecord, agent_id)
        if agent:
            agent.status = "Active"
            agent.current_task = task
            agent.last_activity = datetime.now(timezone.utc)
            await db.commit()

    @staticmethod
    async def _set_agent_idle(db: AsyncSession, agent_id: str) -> None:
        agent = await db.get(AgentRecord, agent_id)
        if agent:
            agent.status = "Idle"
            agent.current_task = None
            agent.last_activity = datetime.now(timezone.utc)
            await db.commit()

    @staticmethod
    async def _update_agent_records(
        db: AsyncSession, steps: list[AgentStep]
    ) -> None:
        """Mark each agent Completed or Failed based on the run steps."""
        for step in steps:
            agent = await db.get(AgentRecord, step.agent_id)
            if agent:
                if step.status == "completed":
                    agent.status = "Completed"
                    agent.duration_ms = step.duration_ms
                elif step.status == "failed":
                    agent.status = "Failed"
                agent.last_activity = datetime.now(timezone.utc)
        await db.commit()


# Agent name mapping
_AGENT_NAMES: dict[str, str] = {
    "monitoring":   "Monitoring Agent",
    "detection":    "Detection Agent",
    "log-analysis": "Log Analysis Agent",
    "root-cause":   "Root Cause Agent",
    "impact":       "Impact Analysis Agent",
    "solution":     "Solution Recommendation Agent",
    "recovery":     "Recovery Agent",
    "verification": "Verification Agent",
    "learning":     "Learning Agent",
    "orchestrator": "Orchestrator Agent",
}

# Module-level singleton
orchestrator_agent = OrchestratorAgent()
