"""
MonitoringService – database CRUD and probe logic for the Monitoring Agent.

Responsibilities:
  - Register / list / update / delete monitoring targets.
  - Probe a target URL and persist the result as a MonitoringCheck.
  - Return health engine summary statistics.

It does NOT spawn background loops itself; that is done by the
MonitoringEngine (monitoring_engine.py) which runs as an asyncio task.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import settings
from app.core.url_validator import URLValidationError, validate_target_url
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.schemas.monitoring import TargetCreate, TargetUpdate


class MonitoringServiceError(Exception):
    pass


class MonitoringService:
    # ── Target CRUD ──────────────────────────────────────────────────────────

    @staticmethod
    async def create_target(db: AsyncSession, payload: TargetCreate) -> MonitoringTarget:
        url_str = str(payload.url)
        try:
            validate_target_url(url_str)
        except URLValidationError as exc:
            raise MonitoringServiceError(str(exc)) from exc

        # Duplicate check
        existing = await db.scalar(
            select(MonitoringTarget).where(MonitoringTarget.url == url_str)
        )
        if existing:
            raise MonitoringServiceError(f"A target with URL '{url_str}' is already registered.")

        target = MonitoringTarget(
            name=payload.name,
            url=url_str,
            service=payload.service,
            interval_seconds=payload.interval_seconds,
            timeout_seconds=payload.timeout_seconds,
            failure_threshold=payload.failure_threshold,
        )
        db.add(target)
        await db.commit()
        await db.refresh(target)
        return target

    @staticmethod
    async def list_targets(db: AsyncSession) -> list[MonitoringTarget]:
        result = await db.execute(
            select(MonitoringTarget).order_by(MonitoringTarget.created_at.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def get_target(db: AsyncSession, target_id: str) -> MonitoringTarget | None:
        return await db.get(MonitoringTarget, target_id)

    @staticmethod
    async def update_target(
        db: AsyncSession, target_id: str, payload: TargetUpdate
    ) -> MonitoringTarget | None:
        target = await db.get(MonitoringTarget, target_id)
        if not target:
            return None
        for field, value in payload.model_dump(exclude_none=True).items():
            setattr(target, field, value)
        target.updated_at = datetime.now(timezone.utc)
        await db.commit()
        await db.refresh(target)
        return target

    @staticmethod
    async def delete_target(db: AsyncSession, target_id: str) -> bool:
        target = await db.get(MonitoringTarget, target_id)
        if not target:
            return False
        await db.delete(target)
        await db.commit()
        return True

    # ── Check history ────────────────────────────────────────────────────────

    @staticmethod
    async def get_checks(
        db: AsyncSession,
        target_id: str,
        limit: int = 100,
    ) -> list[MonitoringCheck]:
        result = await db.execute(
            select(MonitoringCheck)
            .where(MonitoringCheck.target_id == target_id)
            .order_by(MonitoringCheck.checked_at.desc())
            .limit(limit)
        )
        return list(result.scalars().all())

    @staticmethod
    async def get_latest_check(
        db: AsyncSession, target_id: str
    ) -> MonitoringCheck | None:
        result = await db.execute(
            select(MonitoringCheck)
            .where(MonitoringCheck.target_id == target_id)
            .order_by(MonitoringCheck.checked_at.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    # ── Probe ────────────────────────────────────────────────────────────────

    @staticmethod
    async def probe(
        db: AsyncSession, target: MonitoringTarget
    ) -> MonitoringCheck:
        """
        Issue one HTTP GET to the target URL and persist the result.
        Returns the saved MonitoringCheck.
        """
        status: str
        http_status: int | None = None
        response_ms: float | None = None
        error_detail: str | None = None

        start = time.monotonic()
        try:
            async with httpx.AsyncClient(
                timeout=target.timeout_seconds,
                follow_redirects=True,
            ) as client:
                response = await client.get(target.url)

            response_ms = round((time.monotonic() - start) * 1000, 2)
            http_status = response.status_code

            if 200 <= response.status_code < 400:
                status = "up"
            else:
                status = "down"
                error_detail = f"HTTP {response.status_code}"

        except httpx.TimeoutException:
            response_ms = round((time.monotonic() - start) * 1000, 2)
            status = "timeout"
            error_detail = "Request timed out"

        except httpx.RequestError as exc:
            response_ms = round((time.monotonic() - start) * 1000, 2)
            status = "error"
            error_detail = str(exc)[:500]

        # Consecutive failure count
        previous = await MonitoringService.get_latest_check(db, target.id)
        if status == "up":
            consecutive_failures = 0
        else:
            prev_failures = previous.consecutive_failures if previous else 0
            consecutive_failures = prev_failures + 1

        check = MonitoringCheck(
            target_id=target.id,
            status=status,
            http_status=http_status,
            response_ms=response_ms,
            error_detail=error_detail,
            consecutive_failures=consecutive_failures,
        )
        db.add(check)
        await db.commit()
        await db.refresh(check)
        return check

    # ── Engine health summary ────────────────────────────────────────────────

    @staticmethod
    async def engine_health(db: AsyncSession) -> dict:
        from app.services.monitoring_engine import monitoring_engine  # local import to avoid circular

        total = await db.scalar(select(func.count()).select_from(MonitoringTarget))
        enabled = await db.scalar(
            select(func.count()).select_from(MonitoringTarget).where(MonitoringTarget.enabled == True)  # noqa: E712
        )
        since = datetime.now(timezone.utc) - timedelta(hours=1)
        checks_1h = await db.scalar(
            select(func.count())
            .select_from(MonitoringCheck)
            .where(MonitoringCheck.checked_at >= since)
        )
        failures_1h = await db.scalar(
            select(func.count())
            .select_from(MonitoringCheck)
            .where(
                MonitoringCheck.checked_at >= since,
                MonitoringCheck.status != "up",
            )
        )
        return {
            "running": monitoring_engine.running,
            "targets_total": total or 0,
            "targets_enabled": enabled or 0,
            "checks_last_hour": checks_1h or 0,
            "failures_last_hour": failures_1h or 0,
        }
