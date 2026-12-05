"""
Monitoring Agent API routes.
Prefix: /api/v1/monitoring
"""
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.schemas.monitoring import (
    CheckOut,
    MonitoringEngineHealth,
    TargetCreate,
    TargetOut,
    TargetUpdate,
    TargetWithLatestCheck,
)
from app.services.monitoring_service import MonitoringService, MonitoringServiceError

router = APIRouter(prefix="/api/v1/monitoring", tags=["monitoring"])


@router.post("/targets", response_model=TargetOut, status_code=status.HTTP_201_CREATED)
async def register_target(payload: TargetCreate, db: AsyncSession = Depends(get_db)):
    """Register a new monitoring target URL."""
    try:
        return await MonitoringService.create_target(db, payload)
    except MonitoringServiceError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))


@router.get("/targets", response_model=list[TargetWithLatestCheck])
async def list_targets(db: AsyncSession = Depends(get_db)):
    """List all registered monitoring targets with their most recent check."""
    targets = await MonitoringService.list_targets(db)
    result = []
    for t in targets:
        latest = await MonitoringService.get_latest_check(db, t.id)
        result.append(
            TargetWithLatestCheck(
                **TargetOut.model_validate(t).model_dump(),
                latest_check=CheckOut.model_validate(latest) if latest else None,
            )
        )
    return result


@router.get("/targets/{target_id}", response_model=TargetWithLatestCheck)
async def get_target(target_id: str, db: AsyncSession = Depends(get_db)):
    """Get a monitoring target by ID."""
    target = await MonitoringService.get_target(db, target_id)
    if not target:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Target not found.")
    latest = await MonitoringService.get_latest_check(db, target.id)
    return TargetWithLatestCheck(
        **TargetOut.model_validate(target).model_dump(),
        latest_check=CheckOut.model_validate(latest) if latest else None,
    )


@router.patch("/targets/{target_id}", response_model=TargetOut)
async def update_target(
    target_id: str, payload: TargetUpdate, db: AsyncSession = Depends(get_db)
):
    """Update target settings (name, enabled, interval, timeout, failure_threshold)."""
    target = await MonitoringService.update_target(db, target_id, payload)
    if not target:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Target not found.")
    return target


@router.delete("/targets/{target_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_target(target_id: str, db: AsyncSession = Depends(get_db)):
    """Delete a monitoring target and its check history."""
    deleted = await MonitoringService.delete_target(db, target_id)
    if not deleted:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Target not found.")


@router.get("/targets/{target_id}/history", response_model=list[CheckOut])
async def target_history(
    target_id: str,
    limit: int = 100,
    db: AsyncSession = Depends(get_db),
):
    """Return the check history for a target (most recent first)."""
    target = await MonitoringService.get_target(db, target_id)
    if not target:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Target not found.")
    return await MonitoringService.get_checks(db, target_id, limit=limit)


@router.post("/targets/{target_id}/probe", response_model=CheckOut)
async def probe_target_now(target_id: str, db: AsyncSession = Depends(get_db)):
    """Trigger an immediate probe of the target, outside the scheduled loop."""
    target = await MonitoringService.get_target(db, target_id)
    if not target:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Target not found.")
    return await MonitoringService.probe(db, target)


@router.get("/health", response_model=MonitoringEngineHealth)
async def engine_health(db: AsyncSession = Depends(get_db)):
    """Return monitoring engine operational statistics."""
    return await MonitoringService.engine_health(db)
