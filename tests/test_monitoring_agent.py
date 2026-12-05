"""
Tests for Agent 1 – Monitoring Agent.

Covers all 10 required test cases:
  1.  Healthy HTTP 200 endpoint
  2.  HTTP 500 endpoint
  3.  Unavailable endpoint (connection refused)
  4.  Request timeout
  5.  Response-time recording
  6.  Target registration (API)
  7.  Enable/disable monitoring (API)
  8.  Monitoring history (API)
  9.  Invalid URL rejection
  10. Unauthorized/private target restrictions (SSRF)
"""
from __future__ import annotations

import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timezone

import httpx

from app.core.config import settings
from app.core.url_validator import URLValidationError, validate_target_url
from app.models.monitoring import MonitoringTarget
from app.schemas.monitoring import TargetCreate, TargetUpdate
from app.services.monitoring_service import MonitoringService, MonitoringServiceError


# ── Helpers ──────────────────────────────────────────────────────────────────

def _target_payload(**kwargs) -> TargetCreate:
    defaults = {
        "name": "Test Target",
        "url": "http://localhost:8000/api/health/summary",
        "service": "api-gateway",
        "interval_seconds": 30,
        "timeout_seconds": 5,
        "failure_threshold": 3,
    }
    defaults.update(kwargs)
    return TargetCreate(**defaults)


async def _create_target(db, **kwargs) -> MonitoringTarget:
    return await MonitoringService.create_target(db, _target_payload(**kwargs))


# ── Test 1: Healthy HTTP 200 endpoint ────────────────────────────────────────

@pytest.mark.asyncio
async def test_probe_http_200(db_session):
    """A 200 response records status='up' and a positive response_ms."""
    target = await _create_target(db_session)

    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        check = await MonitoringService.probe(db_session, target)

    assert check.status == "up"
    assert check.http_status == 200
    assert check.response_ms is not None
    assert check.response_ms >= 0
    assert check.consecutive_failures == 0
    assert check.error_detail is None


# ── Test 2: HTTP 500 endpoint ─────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_probe_http_500(db_session):
    """A 500 response records status='down' with error_detail."""
    target = await _create_target(db_session)

    mock_response = MagicMock()
    mock_response.status_code = 500

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        check = await MonitoringService.probe(db_session, target)

    assert check.status == "down"
    assert check.http_status == 500
    assert check.consecutive_failures == 1
    assert "500" in (check.error_detail or "")


# ── Test 3: Unavailable endpoint ──────────────────────────────────────────────

@pytest.mark.asyncio
async def test_probe_connection_refused(db_session):
    """A connection error records status='error'."""
    target = await _create_target(db_session)

    with patch(
        "httpx.AsyncClient.get",
        new_callable=AsyncMock,
        side_effect=httpx.ConnectError("Connection refused"),
    ):
        check = await MonitoringService.probe(db_session, target)

    assert check.status == "error"
    assert check.http_status is None
    assert check.consecutive_failures == 1
    assert check.error_detail is not None


# ── Test 4: Request timeout ───────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_probe_timeout(db_session):
    """A timeout records status='timeout'."""
    target = await _create_target(db_session)

    with patch(
        "httpx.AsyncClient.get",
        new_callable=AsyncMock,
        side_effect=httpx.TimeoutException("timed out"),
    ):
        check = await MonitoringService.probe(db_session, target)

    assert check.status == "timeout"
    assert check.consecutive_failures == 1
    assert "timed out" in (check.error_detail or "").lower() or check.error_detail == "Request timed out"


# ── Test 5: Response-time recording ──────────────────────────────────────────

@pytest.mark.asyncio
async def test_response_time_recorded(db_session):
    """response_ms is recorded and is a non-negative float."""
    target = await _create_target(db_session)

    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        check = await MonitoringService.probe(db_session, target)

    assert isinstance(check.response_ms, float)
    assert check.response_ms >= 0.0


# ── Test 6: Target registration ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_register_target_api(client):
    """POST /api/v1/monitoring/targets creates a target."""
    response = await client.post(
        "/api/v1/monitoring/targets",
        json={
            "name": "My Service",
            "url": "http://localhost:9999/health",
            "service": "my-service",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "My Service"
    assert data["enabled"] is True
    assert "id" in data


@pytest.mark.asyncio
async def test_register_duplicate_target_rejected(client):
    """Registering the same URL twice returns 422."""
    payload = {
        "name": "Service A",
        "url": "http://localhost:9999/health",
        "service": "svc-a",
    }
    r1 = await client.post("/api/v1/monitoring/targets", json=payload)
    assert r1.status_code == 201
    r2 = await client.post("/api/v1/monitoring/targets", json=payload)
    assert r2.status_code == 422


# ── Test 7: Enable/disable monitoring ────────────────────────────────────────

@pytest.mark.asyncio
async def test_enable_disable_target(client):
    """PATCH enabled=false disables a target; PATCH enabled=true re-enables it."""
    create_resp = await client.post(
        "/api/v1/monitoring/targets",
        json={"name": "Toggle Me", "url": "http://localhost:9998/health", "service": "svc-b"},
    )
    assert create_resp.status_code == 201
    target_id = create_resp.json()["id"]

    # Disable
    r = await client.patch(f"/api/v1/monitoring/targets/{target_id}", json={"enabled": False})
    assert r.status_code == 200
    assert r.json()["enabled"] is False

    # Re-enable
    r2 = await client.patch(f"/api/v1/monitoring/targets/{target_id}", json={"enabled": True})
    assert r2.status_code == 200
    assert r2.json()["enabled"] is True


# ── Test 8: Monitoring history ────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_monitoring_history(client, db_session):
    """GET /history returns all checks for a target."""
    target = await _create_target(db_session)

    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        await MonitoringService.probe(db_session, target)
        await MonitoringService.probe(db_session, target)

    r = await client.get(f"/api/v1/monitoring/targets/{target.id}/history")
    assert r.status_code == 200
    checks = r.json()
    assert len(checks) == 2
    for c in checks:
        assert c["status"] == "up"
        assert c["response_ms"] is not None


# ── Test 9: Invalid URL ───────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_invalid_url_rejected(client):
    """POST with a non-HTTP URL is rejected."""
    r = await client.post(
        "/api/v1/monitoring/targets",
        json={"name": "Bad", "url": "ftp://files.example.com/data", "service": "svc"},
    )
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_malformed_url_rejected(client):
    """POST with a non-URL string is rejected by Pydantic."""
    r = await client.post(
        "/api/v1/monitoring/targets",
        json={"name": "Bad", "url": "not_a_url", "service": "svc"},
    )
    assert r.status_code == 422


# ── Test 10: SSRF / private target restrictions ───────────────────────────────

def test_cloud_metadata_blocked():
    """AWS/GCP/Azure metadata endpoint is always blocked."""
    with pytest.raises(URLValidationError, match="not allowed"):
        validate_target_url("http://169.254.169.254/latest/meta-data/")


def test_private_network_blocked():
    """Private network IPs are blocked (192.168.x.x)."""
    with pytest.raises(URLValidationError):
        validate_target_url("http://192.168.1.100/api")


def test_private_network_10_blocked():
    """Private network IPs are blocked (10.x.x.x)."""
    with pytest.raises(URLValidationError):
        validate_target_url("http://10.0.0.1/api")


def test_localhost_allowed_in_dev():
    """Localhost is allowed when ALLOW_LOCALHOST_TARGETS=true."""
    settings.allow_localhost_targets = True
    url = validate_target_url("http://localhost:8000/api/health")
    assert url == "http://localhost:8000/api/health"


def test_localhost_blocked_in_production():
    """Localhost is blocked when ALLOW_LOCALHOST_TARGETS=false."""
    settings.allow_localhost_targets = False
    with pytest.raises(URLValidationError, match="Localhost"):
        validate_target_url("http://localhost:8000/api/health")
    # Restore for other tests
    settings.allow_localhost_targets = True


# ── Consecutive failure tracking ─────────────────────────────────────────────

@pytest.mark.asyncio
async def test_consecutive_failures_increment(db_session):
    """consecutive_failures increments on each failed probe and resets on success."""
    target = await _create_target(db_session)

    with patch(
        "httpx.AsyncClient.get",
        new_callable=AsyncMock,
        side_effect=httpx.ConnectError("refused"),
    ):
        c1 = await MonitoringService.probe(db_session, target)
        c2 = await MonitoringService.probe(db_session, target)

    assert c1.consecutive_failures == 1
    assert c2.consecutive_failures == 2

    # Recovery
    mock_ok = MagicMock()
    mock_ok.status_code = 200
    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_ok):
        c3 = await MonitoringService.probe(db_session, target)

    assert c3.consecutive_failures == 0
    assert c3.status == "up"


# ── Engine health endpoint ────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_engine_health_endpoint(client):
    """GET /api/v1/monitoring/health returns the engine stats."""
    r = await client.get("/api/v1/monitoring/health")
    assert r.status_code == 200
    data = r.json()
    assert "running" in data
    assert "targets_total" in data
    assert "targets_enabled" in data
    assert "checks_last_hour" in data
    assert "failures_last_hour" in data
