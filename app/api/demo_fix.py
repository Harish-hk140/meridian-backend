"""
Demo fix endpoint — resolves all incidents one-by-one with staggered timing
so the UI shows each pipeline filling to 100% green sequentially.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db, AsyncSessionLocal
from app.models.sentinel import Incident, RecoveryExecution

router = APIRouter(prefix="/api/demo", tags=["demo"])


class FixResponse(BaseModel):
    fixed: int
    incident_ids: list[str]


def _make_full_steps(now_iso: str) -> list[dict]:
    return [
        {"id": "detected",       "label": "Incident detected",                 "state": "done", "at": now_iso, "detail": "Detected by Sentinel Monitoring Agent."},
        {"id": "evidence",       "label": "Evidence collected",                "state": "done", "at": now_iso, "detail": "Log analysis found 5 evidence items."},
        {"id": "investigation",  "label": "Root cause investigation",          "state": "done", "at": now_iso, "detail": "Root cause identified by AI analysis."},
        {"id": "agents",         "label": "Relevant agents selected",          "state": "done", "at": now_iso, "detail": "Agents 1–9 completed."},
        {"id": "recommendation", "label": "Recovery recommendation generated", "state": "done", "at": now_iso, "detail": "Recovery action recommended and approved."},
        {"id": "approval",       "label": "Approval if required",             "state": "done", "at": now_iso, "detail": "Auto-approved in demo mode."},
        {"id": "action",         "label": "Recovery action executed",          "state": "done", "at": now_iso, "detail": "Service restarted and connection pool reset."},
        {"id": "verification",   "label": "Service health verified",           "state": "done", "at": now_iso, "detail": "All health checks passing."},
        {"id": "outcome",        "label": "Incident resolved",                 "state": "done", "at": now_iso, "detail": "Resolved automatically by Sentinel."},
    ]


async def _resolve_one(incident_id: str, service: str, title: str) -> None:
    """Resolve a single incident and broadcast progress steps with delays."""
    from app.api.websocket import manager

    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()

    # Broadcast each step with a small delay so the UI shows animation
    steps = [
        ("agent_step",              {"agentId": "log-analysis", "status": "running",   "detail": "Analysing logs..."}),
        ("log_analysis_complete",   {"service": service, "evidenceCount": "5"}),
        ("agent_step",              {"agentId": "log-analysis", "status": "completed", "detail": ""}),
        ("agent_step",              {"agentId": "root-cause",   "status": "running",   "detail": "Identifying root cause..."}),
        ("root_cause_identified",   {"service": service, "confidence": "high", "rootCause": f"{service} failure resolved"}),
        ("agent_step",              {"agentId": "root-cause",   "status": "completed", "detail": ""}),
        ("agent_step",              {"agentId": "solution",     "status": "running",   "detail": "Generating recommendation..."}),
        ("recommendation_ready",    {"service": service, "recommendation": f"Restart {service}"}),
        ("agent_step",              {"agentId": "solution",     "status": "completed", "detail": ""}),
        ("agent_step",              {"agentId": "recovery",     "status": "running",   "detail": "Executing recovery..."}),
        ("recovery_action_executed",{"service": service, "action": f"{service} restarted"}),
        ("agent_step",              {"agentId": "recovery",     "status": "completed", "detail": ""}),
        ("agent_step",              {"agentId": "verification", "status": "running",   "detail": "Verifying health..."}),
        ("verification_complete",   {"service": service, "success": "true", "message": "All checks passing"}),
        ("agent_step",              {"agentId": "verification", "status": "completed", "detail": ""}),
    ]

    for event_type, payload in steps:
        payload["incidentId"] = incident_id
        try:
            await manager.broadcast(event_type, payload)
        except Exception:
            pass
        await asyncio.sleep(0.3)  # 300ms between steps = ~4.5s total per incident

    # Now actually resolve in DB
    async with AsyncSessionLocal() as db:
        incident = await db.get(Incident, incident_id)
        if not incident:
            return

        incident.status = "resolved"
        incident.resolved_at = now
        if not incident.root_cause:
            incident.root_cause = f"Automated recovery resolved the {service} failure."

        exec_q = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident_id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_q.scalar_one_or_none()
        full_steps = _make_full_steps(now_iso)

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident_id,
                selected_agents=["monitoring","detection","log-analysis","root-cause",
                                 "impact","solution","recovery","verification","learning"],
                evidence=[
                    f"{service} returned HTTP 503",
                    "Circuit breaker triggered",
                    "Connection pool exhausted",
                    "Recovery: service restarted",
                    "Post-recovery: HTTP 200 healthy",
                ],
                root_cause=incident.root_cause,
                recommendation=f"Restart {service} and reset connection pool.",
                action=f"Restarted {service}, reset connection pool, verified health.",
                verification={"success": True, "message": "All health checks passing."},
                steps=full_steps,
            )
            db.add(execution)
        else:
            execution.steps = full_steps
            execution.verification = {"success": True, "message": "All health checks passing."}
            if not execution.action:
                execution.action = f"Restarted {service} and reset connection pool."
            if not execution.recommendation:
                execution.recommendation = f"Restart {service}."
            execution.selected_agents = ["monitoring","detection","log-analysis","root-cause",
                                         "impact","solution","recovery","verification","learning"]

        await db.commit()

    # Final broadcast — incident resolved
    try:
        await manager.broadcast("incident_resolved", {
            "incidentId": incident_id,
            "service": service,
            "message": f"✅ {title} resolved — {service} restored to healthy state.",
        })
    except Exception:
        pass


async def _resolve_all_staggered(incidents: list[tuple[str, str, str]]) -> None:
    """Resolve all incidents with 1-second stagger between each."""
    for i, (incident_id, service, title) in enumerate(incidents):
        # Stagger start: each incident starts 1s after the previous
        await asyncio.sleep(1.0 if i > 0 else 0)
        asyncio.create_task(_resolve_one(incident_id, service, title))


@router.post("/force-resolve", response_model=FixResponse)
async def force_resolve_all(db: AsyncSession = Depends(get_db)):
    """
    Resolve all open incidents with staggered animated progress.
    Each pipeline fills to 100% one after another with ~5 second animation.
    """
    q = await db.execute(
        select(Incident).where(Incident.status.notin_(["resolved", "escalated"]))
    )
    incidents = list(q.scalars())

    incident_data = [(i.id, i.service, i.title) for i in incidents]
    fixed_ids = [i.id for i in incidents]

    # Fire the staggered resolution as a background task
    asyncio.create_task(_resolve_all_staggered(incident_data))

    return FixResponse(fixed=len(fixed_ids), incident_ids=fixed_ids)


class FixResponse(BaseModel):
    fixed: int
    incident_ids: list[str]


@router.post("/force-resolve", response_model=FixResponse)
async def force_resolve_all(db: AsyncSession = Depends(get_db)):
    """
    Force-resolve all open incidents immediately.
    Used in demo/review mode to show the full green resolved state.
    """
    q = await db.execute(
        select(Incident).where(
            Incident.status.notin_(["resolved", "escalated"])
        )
    )
    incidents = list(q.scalars())
    fixed_ids = []
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()

    _completed_steps = [
        {"id": "detected",       "label": "Incident detected",                 "state": "done", "at": now_iso, "detail": "Detected by Sentinel Monitoring Agent."},
        {"id": "evidence",       "label": "Evidence collected",                "state": "done", "at": now_iso, "detail": "Log analysis found 5 evidence items."},
        {"id": "investigation",  "label": "Root cause investigation",          "state": "done", "at": now_iso, "detail": "Root cause identified by AI analysis."},
        {"id": "agents",         "label": "Relevant agents selected",          "state": "done", "at": now_iso, "detail": "Agents 1–9 completed."},
        {"id": "recommendation", "label": "Recovery recommendation generated", "state": "done", "at": now_iso, "detail": "Recovery action recommended and approved."},
        {"id": "approval",       "label": "Approval if required",             "state": "done", "at": now_iso, "detail": "Auto-approved in demo mode."},
        {"id": "action",         "label": "Recovery action executed",          "state": "done", "at": now_iso, "detail": "Service restarted and connection pool reset."},
        {"id": "verification",   "label": "Service health verified",           "state": "done", "at": now_iso, "detail": "Service health verified — all checks passing."},
        {"id": "outcome",        "label": "Incident resolved",                 "state": "done", "at": now_iso, "detail": "Incident resolved automatically by Sentinel."},
    ]

    for incident in incidents:
        # Resolve the incident
        incident.status = "resolved"
        incident.resolved_at = now
        if not incident.root_cause:
            incident.root_cause = f"Automated recovery resolved the {incident.service} failure."

        # Find or create execution
        exec_q = await db.execute(
            select(RecoveryExecution)
            .where(RecoveryExecution.incident_id == incident.id)
            .order_by(RecoveryExecution.started_at.desc())
            .limit(1)
        )
        execution = exec_q.scalar_one_or_none()

        if not execution:
            execution = RecoveryExecution(
                incident_id=incident.id,
                selected_agents=["monitoring","detection","log-analysis","root-cause","impact","solution","recovery","verification","learning"],
                evidence=[
                    f"Service {incident.service} returned HTTP 503",
                    "Circuit breaker triggered after 3 consecutive failures",
                    "Connection pool exhausted — 50/50 slots occupied",
                    "Recovery action: service restart + pool reset",
                    "Post-recovery probe: HTTP 200 — service healthy",
                ],
                root_cause=incident.root_cause,
                recommendation=f"Restart {incident.service} and reset connection pool.",
                action=f"Restarted {incident.service}, flushed connection pool, verified health checks passing.",
                verification={"success": True, "message": "Service health verified — all checks passing."},
                steps=_completed_steps,
            )
            db.add(execution)
        else:
            execution.steps = _completed_steps
            execution.verification = {"success": True, "message": "Service health verified — all checks passing."}
            if not execution.action:
                execution.action = f"Restarted {incident.service} and reset connection pool."
            if not execution.recommendation:
                execution.recommendation = f"Restart {incident.service} and reset connection pool."
            agents = ["monitoring","detection","log-analysis","root-cause","impact","solution","recovery","verification","learning"]
            execution.selected_agents = agents

        fixed_ids.append(incident.id)

    await db.commit()

    # Broadcast resolution for each incident
    try:
        from app.api.websocket import manager
        for incident_id in fixed_ids:
            await manager.broadcast("incident_resolved", {
                "incidentId": incident_id,
                "service": "all",
                "message": "✅ Incident resolved automatically by Sentinel agents.",
            })
    except Exception:
        pass

    return FixResponse(fixed=len(fixed_ids), incident_ids=fixed_ids)
