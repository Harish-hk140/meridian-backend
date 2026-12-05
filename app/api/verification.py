"""
Verification Agent API routes.
Prefix: /api/v1/verification
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.verification_agent import VerificationAgent

router = APIRouter(prefix="/api/v1/verification", tags=["verification"])


class VerificationRunOut(BaseModel):
    incident_id: str
    service: str
    success: bool
    message: str
    checks_passed: int
    checks_total: int
    errors: list[str]
    ran_at: datetime


class VerificationAllOut(BaseModel):
    results: list[VerificationRunOut]
    total_verified: int


def _map(r) -> VerificationRunOut:
    return VerificationRunOut(
        incident_id=r.incident_id,
        service=r.service,
        success=r.success,
        message=r.message,
        checks_passed=r.checks_passed,
        checks_total=r.checks_total,
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/verify/{incident_id}", response_model=VerificationRunOut)
async def verify_incident(incident_id: str):
    """Verify service health after recovery for a single incident."""
    agent = VerificationAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.message:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map(result)


@router.post("/verify", response_model=VerificationAllOut)
async def verify_all():
    """Verify all incidents currently in 'verifying' status."""
    agent = VerificationAgent()
    results = await agent.run_all()
    return VerificationAllOut(
        results=[_map(r) for r in results],
        total_verified=len(results),
    )
