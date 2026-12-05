"""
Root Cause Agent API routes.
Prefix: /api/v1/root-cause
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.root_cause_agent import RootCauseAgent

router = APIRouter(prefix="/api/v1/root-cause", tags=["root-cause"])


class RootCauseRunOut(BaseModel):
    incident_id: str
    service: str
    root_cause: str | None
    confidence: Literal["low", "medium", "high"]
    evidence_used: list[str]
    errors: list[str]
    ran_at: datetime


class RootCauseAllOut(BaseModel):
    results: list[RootCauseRunOut]
    total_analysed: int


@router.post("/analyse/{incident_id}", response_model=RootCauseRunOut)
async def analyse_root_cause(incident_id: str):
    """Run the Root Cause Agent for a single incident."""
    agent = RootCauseAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.root_cause:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return RootCauseRunOut(
        incident_id=result.incident_id,
        service=result.service,
        root_cause=result.root_cause,
        confidence=result.confidence,  # type: ignore[arg-type]
        evidence_used=result.evidence_used,
        errors=result.errors,
        ran_at=result.ran_at,
    )


@router.post("/analyse", response_model=RootCauseAllOut)
async def analyse_all_root_causes():
    """Run the Root Cause Agent across all incidents in 'investigating' status."""
    agent = RootCauseAgent()
    results = await agent.run_all()
    return RootCauseAllOut(
        results=[
            RootCauseRunOut(
                incident_id=r.incident_id,
                service=r.service,
                root_cause=r.root_cause,
                confidence=r.confidence,  # type: ignore[arg-type]
                evidence_used=r.evidence_used,
                errors=r.errors,
                ran_at=r.ran_at,
            )
            for r in results
        ],
        total_analysed=len(results),
    )
