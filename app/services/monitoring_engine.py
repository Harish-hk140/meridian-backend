"""
MonitoringEngine – background asyncio task that polls all enabled targets
on their configured intervals, records metric snapshots, and seeds demo targets.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import func, select

from app.core.database import AsyncSessionLocal
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident, MetricSnapshot
from app.services.monitoring_service import MonitoringService

logger = logging.getLogger(__name__)

# Seed the 10 demo targets on first start
_DEMO_TARGETS_SEEDED = False


class MonitoringEngine:
    def __init__(self) -> None:
        self.running: bool = False
        self._task: asyncio.Task | None = None
        self._metric_task: asyncio.Task | None = None
        self._target_tasks: dict[str, asyncio.Task] = {}

    # ── Lifecycle ────────────────────────────────────────────────────────────

    async def start(self) -> None:
        if self.running:
            return
        self.running = True
        self._task = asyncio.create_task(self._scheduler_loop(), name="monitoring-scheduler")
        self._metric_task = asyncio.create_task(self._metric_snapshot_loop(), name="metric-snapshots")
        # Seed demo targets in background
        asyncio.create_task(self._seed_demo_targets(), name="seed-demo-targets")
        logger.info("MonitoringEngine started")

    async def stop(self) -> None:
        self.running = False
        for t in self._target_tasks.values():
            t.cancel()
        self._target_tasks.clear()
        for task in [self._task, self._metric_task]:
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        logger.info("MonitoringEngine stopped")

    # ── Demo target seeding ───────────────────────────────────────────────────

    @staticmethod
    async def _seed_demo_targets() -> None:
        global _DEMO_TARGETS_SEEDED
        if _DEMO_TARGETS_SEEDED:
            return
        try:
            from app.agents.monitoring_agent import monitoring_agent
            async with AsyncSessionLocal() as db:
                n = await monitoring_agent.seed_demo_targets(db)
                if n:
                    logger.info("Seeded %d demo monitoring targets", n)
            _DEMO_TARGETS_SEEDED = True
        except Exception:
            logger.exception("Failed to seed demo targets")

    # ── Metric snapshot loop ──────────────────────────────────────────────────

    async def _metric_snapshot_loop(self) -> None:
        """Record a MetricSnapshot every 2 minutes for the frontend graph."""
        while self.running:
            try:
                await asyncio.sleep(120)
                await self._record_metric_snapshot()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error recording metric snapshot")

    @staticmethod
    async def _record_metric_snapshot() -> None:
        async with AsyncSessionLocal() as db:
            # Count active incidents
            active_incidents = await db.scalar(
                select(func.count()).select_from(Incident)
                .where(Incident.status.notin_(["resolved", "escalated"]))
            ) or 0

            # Average response time from recent checks
            from datetime import timedelta
            since = datetime.now(timezone.utc) - timedelta(minutes=5)
            avg_ms_result = await db.scalar(
                select(func.avg(MonitoringCheck.response_ms))
                .where(
                    MonitoringCheck.checked_at >= since,
                    MonitoringCheck.response_ms.isnot(None),
                )
            )
            avg_ms = float(avg_ms_result or 201.0)

            # Error rate
            total = await db.scalar(
                select(func.count()).select_from(MonitoringCheck)
                .where(MonitoringCheck.checked_at >= since)
            ) or 1
            failed = await db.scalar(
                select(func.count()).select_from(MonitoringCheck)
                .where(
                    MonitoringCheck.checked_at >= since,
                    MonitoringCheck.status != "up",
                )
            ) or 0
            error_rate = round(failed / total * 100, 2)

            snapshot = MetricSnapshot(
                response_ms=round(avg_ms, 2),
                error_rate=error_rate,
                cpu=0.0,     # server CPU not accessible from URL monitoring
                memory=0.0,
                incidents=active_incidents,
            )
            db.add(snapshot)
            await db.commit()
            logger.debug("MetricSnapshot recorded: %s ms, %s%% error rate", avg_ms, error_rate)

    # ── Scheduler ────────────────────────────────────────────────────────────

    async def _scheduler_loop(self) -> None:
        while self.running:
            try:
                await self._sync_target_tasks()
            except Exception:
                logger.exception("Error in monitoring scheduler loop")
            await asyncio.sleep(10)

    async def _sync_target_tasks(self) -> None:
        async with AsyncSessionLocal() as db:
            result = await db.execute(
                select(MonitoringTarget).where(MonitoringTarget.enabled == True)  # noqa: E712
            )
            targets = {t.id: t for t in result.scalars().all()}

        for target_id, target in targets.items():
            if target_id not in self._target_tasks or self._target_tasks[target_id].done():
                task = asyncio.create_task(
                    self._poll_target(target_id, target.interval_seconds),
                    name=f"monitor-{target_id}",
                )
                self._target_tasks[target_id] = task

        stale = set(self._target_tasks) - set(targets)
        for target_id in stale:
            self._target_tasks[target_id].cancel()
            del self._target_tasks[target_id]

    async def _poll_target(self, target_id: str, interval: int) -> None:
        """Poll one target on its configured interval until cancelled."""
        while self.running:
            try:
                async with AsyncSessionLocal() as db:
                    target = await db.get(MonitoringTarget, target_id)
                    if not target or not target.enabled:
                        break
                    check = await MonitoringService.probe(db, target)
                    logger.debug("Probe %s → %s (%s ms)", target.url, check.status, check.response_ms)

            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unexpected error probing target %s", target_id)

            await asyncio.sleep(interval)


# Singleton used by the application and tests.
monitoring_engine = MonitoringEngine()
