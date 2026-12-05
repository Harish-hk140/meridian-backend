"""
Agent 1 – Monitoring Agent

Responsibilities:
  - Seed the 10 demo service URLs as monitoring targets on first startup.
  - Expose run() for direct invocation (used by the Orchestrator in future agents).
  - Log and broadcast probe results via the WebSocket manager.

What it does NOT do:
  - It does not access internal server metrics (CPU/RAM/disk) because URL probing
    cannot see those.  Server-side metrics require a server agent that runs on the
    target host; that is out of scope for Agent 1.
  - It does not trigger recovery actions; that is Agent 7.
  - It does not classify anomalies; that is Agent 2.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.models.monitoring import MonitoringTarget
from app.schemas.monitoring import TargetCreate
from app.services.monitoring_service import MonitoringService, MonitoringServiceError

logger = logging.getLogger(__name__)

# Demo targets matching the 10 Sentinel services.
# URLs point to localhost because this is a local demo environment.
_DEMO_TARGETS: list[dict] = [
    {"name": "API Gateway",            "url": "http://localhost:8000/api/health/summary", "service": "api-gateway"},
    {"name": "Catalog Service",        "url": "http://localhost:8000/api/health/summary", "service": "catalog-service"},
    {"name": "Cart Service",           "url": "http://localhost:8000/api/health/summary", "service": "cart-service"},
    {"name": "Order Service",          "url": "http://localhost:8000/api/health/summary", "service": "order-service"},
    {"name": "Payment Gateway",        "url": "http://localhost:8000/api/health/summary", "service": "payment-gateway"},
    {"name": "Auth Service",           "url": "http://localhost:8000/api/health/summary", "service": "auth-service"},
    {"name": "Inventory Service",      "url": "http://localhost:8000/api/health/summary", "service": "inventory-service"},
    {"name": "Media CDN",              "url": "http://localhost:8000/api/health/summary", "service": "media-cdn"},
    {"name": "Notification Service",   "url": "http://localhost:8000/api/health/summary", "service": "notification-service"},
    {"name": "Primary Database",       "url": "http://localhost:8000/api/health/summary", "service": "primary-database"},
]


@dataclass
class MonitoringResult:
    """Result returned by a single agent run."""
    targets_registered: int = 0
    targets_probed: int = 0
    failures_detected: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class MonitoringAgent:
    """
    Stateless agent class.  Instantiate and call run() each time the
    orchestrator needs a fresh monitoring pass.
    """

    async def seed_demo_targets(self, db: AsyncSession) -> int:
        """
        Register the demo service targets if they are not already present.
        Returns the number of newly registered targets.
        """
        registered = 0
        for spec in _DEMO_TARGETS:
            try:
                await MonitoringService.create_target(
                    db,
                    TargetCreate(
                        name=spec["name"],
                        url=spec["url"],   # type: ignore[arg-type]
                        service=spec["service"],
                        interval_seconds=30,
                        timeout_seconds=5,
                        failure_threshold=3,
                    ),
                )
                registered += 1
                logger.debug("Seeded demo target: %s", spec["name"])
            except MonitoringServiceError:
                # Already registered — that is fine
                pass
        return registered

    async def run(self) -> MonitoringResult:
        """
        Perform one monitoring pass:
          1. Ensure demo targets are seeded.
          2. Probe every enabled target.
          3. Return a MonitoringResult summary.
        """
        result = MonitoringResult()

        async with AsyncSessionLocal() as db:
            result.targets_registered = await self.seed_demo_targets(db)

            targets = await MonitoringService.list_targets(db)
            enabled = [t for t in targets if t.enabled]

            for target in enabled:
                try:
                    check = await MonitoringService.probe(db, target)
                    result.targets_probed += 1
                    if check.status != "up":
                        result.failures_detected.append(
                            f"{target.service}: {check.status} "
                            f"(HTTP {check.http_status}, consecutive={check.consecutive_failures})"
                        )
                        logger.warning(
                            "Target %s (%s) is %s — consecutive failures: %d",
                            target.name, target.url, check.status, check.consecutive_failures,
                        )
                    else:
                        logger.info("Target %s is UP (%.0f ms)", target.name, check.response_ms or 0)
                except Exception as exc:
                    msg = f"Probe error for {target.name}: {exc}"
                    result.errors.append(msg)
                    logger.error(msg)

        return result


# Module-level singleton for use by the orchestrator and tests
monitoring_agent = MonitoringAgent()
