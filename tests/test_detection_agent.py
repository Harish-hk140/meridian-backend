"""
Tests for Agent 2 – Detection Agent.

Test cases:
  1.  No anomaly when all checks pass
  2.  Consecutive failures trigger anomaly signal
  3.  Anomaly below threshold does NOT trigger
  4.  Latency spike triggers anomaly signal
  5.  High error rate triggers anomaly signal
  6.  Incident opened for a new anomaly
  7.  Duplicate incident NOT opened when one is already open
  8.  Groq classification called — returns valid severity & title
  9.  Groq failure falls back to rule-based defaults
  10. WebSocket broadcast fires on new incident
  11. /api/v1/detection/run endpoint returns correct shape
  12. Detection skips disabled targets
"""
from __future__ import annotations

import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from app.agents.detection_agent import (
    CONSECUTIVE_FAILURE_THRESHOLD,
    DetectionAgent,
    AnomalySignal,
)
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident
from app.schemas.monitoring import TargetCreate
from app.services.monitoring_service import MonitoringService


# ── Helpers ──────────────────────────────────────────────────────────────────

def _now() -> datetime:
    return datetime.now(timezone.utc)


async def _make_target(db, service="api-gateway", enabled=True) -> MonitoringTarget:
    return await MonitoringService.create_target(
        db,
        TargetCreate(
            name=f"Test {service}",
            url=f"http://localhost:9{abs(hash(service)) % 900 + 100}/health",
            service=service,
        ),
    )


async def _add_checks(db, target: MonitoringTarget, statuses: list[str]) -> None:
    """Insert MonitoringCheck rows with the given statuses (oldest first)."""
    base = _now() - timedelta(minutes=len(statuses))
    for i, status in enumerate(statuses):
        consecutive = 0
        if status != "up":
            consecutive = sum(1 for s in statuses[: i + 1] if s != "up")
        check = MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status=status,
            http_status=200 if status == "up" else 500,
            response_ms=100.0,
            consecutive_failures=consecutive,
        )
        db.add(check)
    await db.commit()


async def _add_latency_checks(db, target: MonitoringTarget, latencies_ms: list[float]) -> None:
    base = _now() - timedelta(minutes=len(latencies_ms))
    for i, ms in enumerate(latencies_ms):
        check = MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status="up",
            http_status=200,
            response_ms=ms,
            consecutive_failures=0,
        )
        db.add(check)
    await db.commit()


# ── Test 1: No anomaly when all checks pass ───────────────────────────────────

@pytest.mark.asyncio
async def test_no_anomaly_all_passing(db_session):
    target = await _make_target(db_session)
    await _add_checks(db_session, target, ["up", "up", "up", "up", "up"])
    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    assert signals == []


# ── Test 2: Consecutive failures trigger signal ───────────────────────────────

@pytest.mark.asyncio
async def test_consecutive_failures_trigger_signal(db_session):
    target = await _make_target(db_session, service="cart-service")
    # Build CONSECUTIVE_FAILURE_THRESHOLD failures with correct counter
    base = _now() - timedelta(minutes=5)
    for i in range(CONSECUTIVE_FAILURE_THRESHOLD):
        db_session.add(MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status="down",
            http_status=503,
            response_ms=50.0,
            consecutive_failures=i + 1,
        ))
    await db_session.commit()

    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    assert len(signals) == 1
    assert signals[0].anomaly_type == "consecutive_failure"
    assert signals[0].service == "cart-service"
    assert signals[0].consecutive_failures >= CONSECUTIVE_FAILURE_THRESHOLD


# ── Test 3: Below threshold does NOT trigger ──────────────────────────────────

@pytest.mark.asyncio
async def test_below_threshold_no_signal(db_session):
    target = await _make_target(db_session, service="auth-service")
    base = _now() - timedelta(minutes=5)
    # Only threshold-1 consecutive failures
    for i in range(CONSECUTIVE_FAILURE_THRESHOLD - 1):
        db_session.add(MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status="down",
            http_status=503,
            response_ms=50.0,
            consecutive_failures=i + 1,
        ))
    await db_session.commit()

    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    assert signals == []


# ── Test 4: Latency spike triggers signal ─────────────────────────────────────

@pytest.mark.asyncio
async def test_latency_spike_triggers_signal(db_session):
    target = await _make_target(db_session, service="api-gateway")
    # All "up" but very slow
    await _add_latency_checks(db_session, target, [3000.0, 3200.0, 2900.0, 3100.0])

    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    assert len(signals) == 1
    assert signals[0].anomaly_type == "latency"
    assert signals[0].avg_latency_ms is not None
    assert signals[0].avg_latency_ms > 2500


# ── Test 5: High error rate triggers signal ───────────────────────────────────

@pytest.mark.asyncio
async def test_high_error_rate_triggers_signal(db_session):
    target = await _make_target(db_session, service="order-service")
    # 4 out of 6 fail = 66 % — above 50 % threshold, but consecutive < threshold
    base = _now() - timedelta(minutes=6)
    statuses = ["up", "down", "down", "up", "down", "down"]
    for i, st in enumerate(statuses):
        db_session.add(MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status=st,
            http_status=200 if st == "up" else 500,
            response_ms=100.0,
            consecutive_failures=1 if st != "up" else 0,
        ))
    await db_session.commit()

    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    assert len(signals) == 1
    assert signals[0].anomaly_type == "error_rate"
    assert signals[0].error_rate is not None
    assert signals[0].error_rate >= 0.5


# ── Test 6: Incident opened for new anomaly ───────────────────────────────────

@pytest.mark.asyncio
async def test_incident_opened_for_new_anomaly(db_session):
    signal = AnomalySignal(
        service="payment-gateway",
        target_name="Payment Gateway",
        target_id="fake-id",
        reason="3 consecutive failures on payment-gateway.",
        anomaly_type="consecutive_failure",
        consecutive_failures=3,
    )

    agent = DetectionAgent()
    with patch(
        "app.agents.detection_agent.groq_chat",
        new_callable=AsyncMock,
        return_value="Payment gateway is down\nhigh",
    ):
        incident_id = await agent._open_incident_if_new(db_session, signal)

    assert incident_id is not None
    # Verify persisted in DB
    from sqlalchemy import select
    from app.models.sentinel import Incident
    result = await db_session.execute(select(Incident).where(Incident.id == incident_id))
    incident = result.scalar_one()
    assert incident.service == "payment-gateway"
    assert incident.severity == "high"
    assert incident.status == "detected"


# ── Test 7: Duplicate incident not opened ────────────────────────────────────

@pytest.mark.asyncio
async def test_duplicate_incident_not_opened(db_session):
    # Pre-create an open incident for the service
    db_session.add(Incident(
        title="Existing incident",
        service="catalog-service",
        severity="high",
        status="investigating",
    ))
    await db_session.commit()

    signal = AnomalySignal(
        service="catalog-service",
        target_name="Catalog Service",
        target_id="fake-id",
        reason="Consecutive failures.",
        anomaly_type="consecutive_failure",
        consecutive_failures=5,
    )

    agent = DetectionAgent()
    incident_id = await agent._open_incident_if_new(db_session, signal)
    assert incident_id is None


# ── Test 8: Groq returns valid severity and title ─────────────────────────────

@pytest.mark.asyncio
async def test_groq_classification_returns_valid_fields(db_session):
    signal = AnomalySignal(
        service="auth-service",
        target_name="Auth Service",
        target_id="x",
        reason="5 consecutive failures.",
        anomaly_type="consecutive_failure",
        consecutive_failures=5,
    )
    agent = DetectionAgent()
    with patch(
        "app.agents.detection_agent.groq_chat",
        new_callable=AsyncMock,
        return_value="Authentication service is completely down\ncritical",
    ):
        title, severity = await agent._classify_with_groq(signal)

    assert len(title) > 0
    assert len(title) <= 255
    assert severity in ("low", "medium", "high", "critical")


# ── Test 9: Groq failure falls back to rule-based defaults ───────────────────

@pytest.mark.asyncio
async def test_groq_failure_falls_back_to_defaults(db_session):
    signal = AnomalySignal(
        service="inventory-service",
        target_name="Inventory",
        target_id="x",
        reason="High latency.",
        anomaly_type="latency",
        avg_latency_ms=3000.0,
    )
    agent = DetectionAgent()
    with patch(
        "app.agents.detection_agent.groq_chat",
        new_callable=AsyncMock,
        side_effect=Exception("Groq API error"),
    ):
        title, severity = await agent._classify_with_groq(signal)

    assert "latency" in title.lower() or "inventory" in title.lower()
    assert severity in ("low", "medium", "high", "critical")


# ── Test 10: WebSocket broadcast fires on new incident ────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_on_new_incident(db_session):
    signal = AnomalySignal(
        service="notification-service",
        target_name="Notification",
        target_id="fake",
        reason="3 consecutive failures.",
        anomaly_type="consecutive_failure",
        consecutive_failures=3,
    )

    broadcast_calls = []

    async def fake_broadcast(event_type, payload):
        broadcast_calls.append((event_type, payload))

    with patch("app.agents.detection_agent.groq_chat", new_callable=AsyncMock,
               return_value="Notification service failure\nhigh"), \
         patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        agent = DetectionAgent()
        incident_id = await agent._open_incident_if_new(db_session, signal)
        await DetectionAgent._broadcast_incident(incident_id, signal)

    assert len(broadcast_calls) == 1
    event_type, payload = broadcast_calls[0]
    assert event_type == "incident_detected"
    assert payload["service"] == "notification-service"
    assert payload["incidentId"] == incident_id


# ── Test 11: /api/v1/detection/run endpoint shape ────────────────────────────

@pytest.mark.asyncio
async def test_detection_run_endpoint(client):
    with patch(
        "app.agents.detection_agent.DetectionAgent.run",
        new_callable=AsyncMock,
        return_value=MagicMock(
            ran_at=datetime.now(timezone.utc),
            signals_found=[],
            incidents_opened=[],
            incidents_skipped=[],
            errors=[],
        ),
    ):
        r = await client.post("/api/v1/detection/run")
    assert r.status_code == 200
    data = r.json()
    assert "signals_found" in data
    assert "incidents_opened" in data
    assert "incidents_skipped" in data
    assert "errors" in data
    assert "ran_at" in data


# ── Test 12: Disabled targets are skipped ────────────────────────────────────

@pytest.mark.asyncio
async def test_disabled_target_skipped(db_session):
    target = await _make_target(db_session, service="media-cdn")
    # Disable it
    from app.schemas.monitoring import TargetUpdate
    await MonitoringService.update_target(db_session, target.id, TargetUpdate(enabled=False))

    # Add failures
    base = _now() - timedelta(minutes=5)
    for i in range(5):
        db_session.add(MonitoringCheck(
            target_id=target.id,
            checked_at=base + timedelta(minutes=i),
            status="down",
            http_status=503,
            response_ms=50.0,
            consecutive_failures=i + 1,
        ))
    await db_session.commit()

    agent = DetectionAgent()
    signals = await agent._detect_anomalies(db_session)
    # Disabled target must not appear in signals
    assert all(s.service != "media-cdn" for s in signals)
