"""
Log Analysis Agent API routes.
Prefix: /api/v1/logs
"""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.agents.log_analysis_agent import LogAnalysisAgent
from app.models.log_entry import LogEntry
from app.schemas.log_analysis import LogAnalysisAllOut, LogAnalysisRunOut, LogEntryOut

router = APIRouter(prefix="/api/v1/logs", tags=["log-analysis"])


@router.post(
    "/analyse/{incident_id}",
    response_model=LogAnalysisRunOut,
    summary="Analyse logs for one incident",
)
async def analyse_incident(incident_id: str):
    """
    Trigger the Log Analysis Agent for a specific incident.
    Seeds demo log entries if none exist, then uses Groq to extract evidence.
    """
    agent = LogAnalysisAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.evidence:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=result.errors[0],
        )
    return LogAnalysisRunOut(
        incident_id=result.incident_id,
        service=result.service,
        log_lines_found=result.log_lines_found,
        evidence=result.evidence,
        preliminary_root_cause=result.preliminary_root_cause,
        errors=result.errors,
        ran_at=result.ran_at,
    )


@router.post(
    "/analyse",
    response_model=LogAnalysisAllOut,
    summary="Analyse logs for all open incidents",
)
async def analyse_all():
    """
    Run the Log Analysis Agent across every open (detected) incident.
    """
    agent = LogAnalysisAgent()
    results = await agent.run_all()
    return LogAnalysisAllOut(
        results=[
            LogAnalysisRunOut(
                incident_id=r.incident_id,
                service=r.service,
                log_lines_found=r.log_lines_found,
                evidence=r.evidence,
                preliminary_root_cause=r.preliminary_root_cause,
                errors=r.errors,
                ran_at=r.ran_at,
            )
            for r in results
        ],
        total_incidents_analysed=len(results),
    )


@router.get(
    "/entries",
    response_model=list[LogEntryOut],
    summary="List raw log entries",
)
async def list_log_entries(
    service: str | None = Query(default=None, description="Filter by service name"),
    level: str | None = Query(default=None, description="Filter by log level (ERROR, WARNING, etc.)"),
    incident_id: str | None = Query(default=None, description="Filter by incident ID"),
    limit: int = Query(default=100, ge=1, le=500),
    db: AsyncSession = Depends(get_db),
):
    """Return raw log entries, optionally filtered."""
    q = select(LogEntry).order_by(LogEntry.logged_at.desc()).limit(limit)
    if service:
        q = q.where(LogEntry.service == service)
    if level:
        q = q.where(LogEntry.level == level.upper())
    if incident_id:
        q = q.where(LogEntry.incident_id == incident_id)
    result = await db.execute(q)
    return list(result.scalars())
