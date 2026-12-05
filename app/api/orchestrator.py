"""
Orchestrator Agent API routes.
Prefix: /api/v1/orchestrate
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.orchestrator_agent import OrchestratorAgent

router = APIRouter(prefix="/api/v1/orchestrate", tags=["orchestrator"])


class AgentStepOut(BaseModel):
    agent_id: str
    agent_name: str
    status: str
    reason: str
    duration_ms: int
    error: str | None


class OrchestratorRunOut(BaseModel):
    incident_id: str
    service: str
    steps: list[AgentStepOut]
    groq_plan: str | None
    final_status: str
    errors: list[str]
    ran_at: datetime


class OrchestratorAllOut(BaseModel):
    runs: list[OrchestratorRunOut]
    total_incidents: int


def _map(r) -> OrchestratorRunOut:
    return OrchestratorRunOut(
        incident_id=r.incident_id,
        service=r.service,
        steps=[
            AgentStepOut(
                agent_id=s.agent_id,
                agent_name=s.agent_name,
                status=s.status,
                reason=s.reason,
                duration_ms=s.duration_ms,
                error=s.error,
            )
            for s in r.steps
        ],
        groq_plan=r.groq_plan,
        final_status=r.final_status,
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/run/{incident_id}", response_model=OrchestratorRunOut)
async def orchestrate_incident(incident_id: str):
    """Run the full agent pipeline for a single incident."""
    agent = OrchestratorAgent()
    result = await agent.run(incident_id)
    if result.errors and result.final_status == "unknown":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map(result)


@router.post("/run", response_model=OrchestratorAllOut)
async def orchestrate_all():
    """Run the agent pipeline for all open (non-resolved/non-escalated) incidents."""
    agent = OrchestratorAgent()
    results = await agent.run_all()
    return OrchestratorAllOut(
        runs=[_map(r) for r in results],
        total_incidents=len(results),
    )
