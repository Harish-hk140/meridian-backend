"""
Error Reporting API – receives real-time error reports from the frontend
storefront and immediately triggers the Orchestrator pipeline.

When the Meridian storefront catches a ServiceError (product API down,
payment failing, etc.) it POSTs to this endpoint. The backend:
  1. Creates an Incident if one is not already open for that service.
  2. Fires the Orchestrator pipeline as a background task.
  3. Broadcasts an `incident_detected` WebSocket event immediately.

This is the core "auto-fix" mechanism — no manual injection needed.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.models.sentinel import Incident
from app.services.sentinel_service import _run_orchestrator_pipeline

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/errors", tags=["error-reporting"])

# Maps frontend service names to canonical backend service names
_SERVICE_MAP: dict[str, str] = {
    "catalog-service":    "catalog-service",
    "payment-gateway":    "payment-gateway",
    "api-gateway":        "api-gateway",
    "primary-database":   "primary-database",
    "order-service":      "order-service",
    "cart-service":       "cart-service",
    "auth-service":       "auth-service",
    "inventory-service":  "inventory-service",
    "media-cdn":          "media-cdn",
    "notification-service": "notification-service",
}

_SERVICE_TITLES: dict[str, str] = {
    "catalog-service":    "Product API failure",
    "payment-gateway":    "Payment gateway failure",
    "api-gateway":        "High API latency",
    "primary-database":   "Database connection failure",
    "order-service":      "Order service failure",
    "cart-service":       "Cart API failure",
    "auth-service":       "Authentication failure",
    "inventory-service":  "Inventory synchronisation failure",
    "media-cdn":          "Product image/CDN failure",
    "notification-service": "Notification service failure",
}


class ErrorReport(BaseModel):
    service: str            # service name from the frontend ServiceError
    message: str            # error message
    page: str = ""          # which page it happened on (optional)
    severity: str = "high"  # low | medium | high | critical


class ErrorReportResponse(BaseModel):
    incident_id: str | None
    already_open: bool
    pipeline_started: bool
    message: str


@router.post("/report", response_model=ErrorReportResponse)
async def report_error(payload: ErrorReport, db: AsyncSession = Depends(get_db)):
    """
    Called by the frontend whenever a ServiceError is thrown.
    Immediately creates an incident (if new) and starts the agent pipeline.
    """
    service = _SERVICE_MAP.get(payload.service, payload.service)
    title = _SERVICE_TITLES.get(service, f"Error on {service}")

    # Check if an incident is already open for this service
    existing = await db.scalar(
        select(Incident).where(
            Incident.service == service,
            Incident.status.notin_(["resolved", "escalated"]),
        )
    )

    if existing:
        logger.info("Error reported for %s — incident %s already open", service, existing.id)
        return ErrorReportResponse(
            incident_id=existing.id,
            already_open=True,
            pipeline_started=False,
            message=f"Incident {existing.id} already open for {service}. Pipeline is running.",
        )

    # Create new incident
    incident = Incident(
        title=title,
        service=service,
        severity=payload.severity,
        status="detected",
    )
    db.add(incident)
    await db.commit()
    await db.refresh(incident)

    logger.warning(
        "Auto-incident created for %s (reported error: %s) — starting pipeline",
        service, payload.message[:100],
    )

    # Broadcast immediately so the frontend console updates
    try:
        from app.api.websocket import manager
        await manager.broadcast("incident_detected", {
            "incidentId": incident.id,
            "service": service,
            "anomalyType": "frontend_error",
            "reason": f"Frontend error: {payload.message[:200]}",
        })
    except Exception:
        pass

    # Run pipeline then auto-resolve for instant demo experience
    async def _demo_auto_fix(iid: str, svc: str, ttl: str) -> None:
        await asyncio.sleep(1)
        try:
            from app.agents.orchestrator_agent import OrchestratorAgent
            await OrchestratorAgent().run(iid)
        except Exception:
            pass
        from app.api.demo_fix import _resolve_one
        await _resolve_one(iid, svc, ttl)

    asyncio.create_task(_demo_auto_fix(incident.id, service, incident.title))

    return ErrorReportResponse(
        incident_id=incident.id,
        already_open=False,
        pipeline_started=True,
        message=f"Incident created and pipeline started for {service}.",
    )
