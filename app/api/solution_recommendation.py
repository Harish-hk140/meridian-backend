"""
Solution Recommendation Agent API routes.
Prefix: /api/v1/recommendations
"""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.agents.solution_recommendation_agent import SolutionRecommendationAgent

router = APIRouter(prefix="/api/v1/recommendations", tags=["solution-recommendation"])


class RecoveryOptionOut(BaseModel):
    action: str
    risk: str
    eta: str
    rationale: str


class RecommendationRunOut(BaseModel):
    incident_id: str
    service: str
    top_recommendation: str | None
    options: list[RecoveryOptionOut]
    errors: list[str]
    ran_at: datetime


class RecommendationAllOut(BaseModel):
    results: list[RecommendationRunOut]
    total_analysed: int


def _map(r) -> RecommendationRunOut:
    return RecommendationRunOut(
        incident_id=r.incident_id,
        service=r.service,
        top_recommendation=r.top_recommendation,
        options=[
            RecoveryOptionOut(
                action=o.action, risk=o.risk,
                eta=o.eta, rationale=o.rationale,
            )
            for o in r.options
        ],
        errors=r.errors,
        ran_at=r.ran_at,
    )


@router.post("/analyse/{incident_id}", response_model=RecommendationRunOut)
async def recommend_for_incident(incident_id: str):
    """Generate recovery recommendations for a single incident."""
    agent = SolutionRecommendationAgent()
    result = await agent.run(incident_id)
    if result.errors and not result.top_recommendation:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result.errors[0])
    return _map(result)


@router.post("/analyse", response_model=RecommendationAllOut)
async def recommend_all():
    """Generate recommendations for all 'recovering' incidents."""
    agent = SolutionRecommendationAgent()
    results = await agent.run_all()
    return RecommendationAllOut(
        results=[_map(r) for r in results],
        total_analysed=len(results),
    )
