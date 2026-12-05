"""
Learning Agent API routes.
Prefix: /api/v1/learning
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.agents.learning_agent import LearningAgent
from app.core.database import get_db
from app.models.learning_record import LearningRecord

router = APIRouter(prefix="/api/v1/learning", tags=["learning"])


class LearningRecordOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    incident_id: str
    service: str
    incident_title: str
    severity: str
    outcome: str
    root_cause_summary: str | None
    action_that_worked: str | None
    action_that_failed: str | None
    recommendation_for_next_time: str | None
    groq_insight: str | None
    time_to_detect_min: float | None
    time_to_resolve_min: float | None
    recorded_at: datetime


class LearningRunOut(BaseModel):
    incident_id: str
    service: str
    outcome: str
    record_id: str | None
    groq_insight: str | None
    time_to_detect_min: float | None
    time_to_resolve_min: float | None
    errors: list[str]
    ran_at: datetime


class LearningAllOut(BaseModel):
    results: list[LearningRunOut]
    total_processed: int


def _map_run(r) -> LearningRunOut:
    return LearningRunOut(
        incident_id=r.incident_id,
        service=r.service,
        outcome=r.outcome,
        record_id=r.record_id,
        groq_insight=r.groq_insight,
        time_to_detect_min=r.time_to_detect_min,
        time_to_resolve_min=r.time_to_resolve_min,
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/record/{incident_id}", response_model=LearningRunOut)
async def record_learning(incident_id: str):
    """Run the Learning Agent for a single incident."""
    agent = LearningAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.record_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map_run(result)


@router.post("/record", response_model=LearningAllOut)
async def record_all():
    """Run the Learning Agent for all resolved/escalated incidents."""
    agent = LearningAgent()
    results = await agent.run_all()
    return LearningAllOut(
        results=[_map_run(r) for r in results],
        total_processed=len(results),
    )


@router.get("/records", response_model=list[LearningRecordOut])
async def list_records(
    service: str | None = Query(default=None),
    outcome: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
):
    """List all learning records, optionally filtered by service or outcome."""
    q = select(LearningRecord).order_by(LearningRecord.recorded_at.desc()).limit(limit)
    if service:
        q = q.where(LearningRecord.service == service)
    if outcome:
        q = q.where(LearningRecord.outcome == outcome)
    result = await db.execute(q)
    return list(result.scalars())


@router.get("/records/{incident_id}", response_model=LearningRecordOut)
async def get_record(incident_id: str, db: AsyncSession = Depends(get_db)):
    """Get the learning record for a specific incident."""
    record = await db.scalar(
        select(LearningRecord).where(LearningRecord.incident_id == incident_id)
    )
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Learning record not found.")
    return record
