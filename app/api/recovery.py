"""
Recovery Agent API routes.
Prefix: /api/v1/recovery
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.recovery_agent import RecoveryAgent

router = APIRouter(prefix="/api/v1/recovery", tags=["recovery"])


class RecoveryRunOut(BaseModel):
    incident_id: str
    service: str
    action_taken: str | None
    success: bool
    errors: list[str]
    ran_at: datetime


class RecoveryAllOut(BaseModel):
    results: list[RecoveryRunOut]
    total_executed: int


def _map(r) -> RecoveryRunOut:
    return RecoveryRunOut(
        incident_id=r.incident_id,
        service=r.service,
        action_taken=r.action_taken,
        success=r.success,
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/execute/{incident_id}", response_model=RecoveryRunOut)
async def execute_recovery(incident_id: str):
    """Execute the recovery action for a single incident."""
    agent = RecoveryAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.success:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map(result)


@router.post("/execute", response_model=RecoveryAllOut)
async def execute_all_recoveries():
    """Execute recovery actions for all 'recovering' incidents."""
    agent = RecoveryAgent()
    results = await agent.run_all()
    return RecoveryAllOut(
        results=[_map(r) for r in results],
        total_executed=len(results),
    )
