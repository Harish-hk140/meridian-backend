"""
Impact Analysis Agent API routes.
Prefix: /api/v1/impact
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.impact_analysis_agent import ImpactAnalysisAgent

router = APIRouter(prefix="/api/v1/impact", tags=["impact-analysis"])


class ImpactAssessmentOut(BaseModel):
    service: str
    affected_users_per_min: int
    affected_dependent_services: list[str]
    impact_category: str
    revenue_impact_usd_per_min: float
    impact_score: int
    summary: str


class ImpactAnalysisRunOut(BaseModel):
    incident_id: str
    service: str
    assessment: ImpactAssessmentOut | None
    errors: list[str]
    ran_at: datetime


class ImpactAnalysisAllOut(BaseModel):
    results: list[ImpactAnalysisRunOut]
    total_analysed: int


def _map(r) -> ImpactAnalysisRunOut:
    return ImpactAnalysisRunOut(
        incident_id=r.incident_id,
        service=r.service,
        assessment=ImpactAssessmentOut(
            service=r.assessment.service,
            affected_users_per_min=r.assessment.affected_users_per_min,
            affected_dependent_services=r.assessment.affected_dependent_services,
            impact_category=r.assessment.impact_category,
            revenue_impact_usd_per_min=r.assessment.revenue_impact_usd_per_min,
            impact_score=r.assessment.impact_score,
            summary=r.assessment.summary,
        ) if r.assessment else None,
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/analyse/{incident_id}", response_model=ImpactAnalysisRunOut)
async def analyse_impact(incident_id: str):
    """Run the Impact Analysis Agent for a single incident."""
    agent = ImpactAnalysisAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.assessment:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map(result)


@router.post("/analyse", response_model=ImpactAnalysisAllOut)
async def analyse_all_impacts():
    """Run the Impact Analysis Agent for all 'recovering' incidents."""
    agent = ImpactAnalysisAgent()
    results = await agent.run_all()
    return ImpactAnalysisAllOut(
        results=[_map(r) for r in results],
        total_analysed=len(results),
    )
