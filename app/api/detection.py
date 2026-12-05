"""
Detection Agent API routes.
Prefix: /api/v1/detection

Provides endpoints to trigger a manual detection run and query open incidents
as seen by the Detection Agent.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.agents.detection_agent import DetectionAgent, DetectionResult

router = APIRouter(prefix="/api/v1/detection", tags=["detection"])


class AnomalySignalOut(BaseModel):
    service: str
    target_name: str
    target_id: str
    reason: str
    anomaly_type: str
    consecutive_failures: int
    avg_latency_ms: float | None
    error_rate: float | None
    latest_http_status: int | None
    latest_error_detail: str | None


class DetectionRunOut(BaseModel):
    ran_at: datetime
    signals_found: list[AnomalySignalOut]
    incidents_opened: list[str]
    incidents_skipped: list[str]
    errors: list[str]


@router.post("/run", response_model=DetectionRunOut)
async def run_detection():
    """
    Trigger an immediate detection pass over all monitored targets.
    Opens new Incident records for any anomalies found.
    """
    agent = DetectionAgent()
    result: DetectionResult = await agent.run()
    return DetectionRunOut(
        ran_at=result.ran_at,
        signals_found=[
            AnomalySignalOut(
                service=s.service,
                target_name=s.target_name,
                target_id=s.target_id,
                reason=s.reason,
                anomaly_type=s.anomaly_type,
                consecutive_failures=s.consecutive_failures,
                avg_latency_ms=s.avg_latency_ms,
                error_rate=s.error_rate,
                latest_http_status=s.latest_http_status,
                latest_error_detail=s.latest_error_detail,
            )
            for s in result.signals_found
        ],
        incidents_opened=result.incidents_opened,
        incidents_skipped=result.incidents_skipped,
        errors=result.errors,
    )
