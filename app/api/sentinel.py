"""
Sentinel frontend API routes.
These match the contract in src/lib/sentinel/services.ts exactly.
"""
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.schemas.sentinel import (
    AgentOut,
    ChatReply,
    ChatRequest,
    HealthSummary,
    IncidentOut,
    MetricPoint,
    RecoveryExecutionOut,
    ScenarioActionResponse,
)
from app.services.sentinel_service import SentinelService

router = APIRouter(tags=["sentinel"])


@router.get("/api/health/summary", response_model=HealthSummary)
async def health_summary(db: AsyncSession = Depends(get_db)):
    return await SentinelService.health_summary(db)


@router.get("/api/metrics/history", response_model=list[MetricPoint])
async def metrics_history(db: AsyncSession = Depends(get_db)):
    return await SentinelService.metrics_history(db)


@router.get("/api/incidents", response_model=list[IncidentOut])
async def list_incidents(db: AsyncSession = Depends(get_db)):
    return await SentinelService.list_incidents(db)


@router.get("/api/agents", response_model=list[AgentOut])
async def list_agents(db: AsyncSession = Depends(get_db)):
    return await SentinelService.list_agents(db)


@router.get("/api/recoveries", response_model=list[RecoveryExecutionOut])
async def list_recoveries(db: AsyncSession = Depends(get_db)):
    return await SentinelService.list_recoveries(db)


@router.get("/api/incidents/{incident_id}/execution", response_model=RecoveryExecutionOut)
async def get_execution(incident_id: str, db: AsyncSession = Depends(get_db)):
    execution = await SentinelService.get_execution(db, incident_id)
    if not execution:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Execution not found.")
    return execution


@router.post("/api/chat", response_model=ChatReply)
async def chat(payload: ChatRequest, db: AsyncSession = Depends(get_db)):
    return await SentinelService.chat(db, payload.message, payload.activeFaults)


@router.post("/api/demo/scenarios/{scenario_id}/inject", response_model=ScenarioActionResponse)
async def inject_scenario(scenario_id: str, db: AsyncSession = Depends(get_db)):
    return await SentinelService.inject_scenario(db, scenario_id)


@router.post("/api/demo/scenarios/{scenario_id}/reset", response_model=ScenarioActionResponse)
async def reset_scenario(scenario_id: str, db: AsyncSession = Depends(get_db)):
    return await SentinelService.reset_scenario(db, scenario_id)
