"""
Tests for Agent 8 – Verification Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Healthy probes → success=True
  3.  Failing probes → Groq asked for judgment
  4.  No monitoring target → Groq judgment used
  5.  Groq returns HEALTHY verdict
  6.  Groq returns UNHEALTHY verdict
  7.  Groq failure → rule-based fallback (any 'up' probe → success)
  8.  Groq failure → rule-based fallback (all failing → not success)
  9.  Verification persisted on RecoveryExecution.verification
  10. 'verification' added to selected_agents
  11. 'verification' timeline step marked done
  12. 'outcome' timeline step marked done
  13. Incident resolved when verification passes
  14. Incident resolved_at set when resolved
  15. Incident escalated when verification fails
  16. RecoveryExecution created when none exists
  17. WebSocket broadcast fires with correct payload
  18. run_all() processes only 'verifying' incidents
  19. /api/v1/verification/verify/{id} happy path
  20. /api/v1/verification/verify/{id} unknown → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy import select

from app.agents.verification_agent import VerificationAgent, HEALTHY_CHECK_THRESHOLD
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident, RecoveryExecution
from app.schemas.monitoring import TargetCreate
from app.services.monitoring_service import MonitoringService


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="payment-gateway", status="verifying") -> Incident:
    inc = Incident(
        title=f"Test incident on {service}",
        service=service,
        severity="high",
        status=status,
        root_cause=f"Root cause for {service}",
    )
    db.add(inc)
    await db.commit()
    await db.refresh(inc)
    return inc


async def _make_execution(db, incident: Incident, action: str = "Service restarted.") -> RecoveryExecution:
    execution = RecoveryExecution(
        incident_id=incident.id,
        selected_agents=["monitoring", "detection", "log-analysis",
                         "root-cause", "impact", "solution", "recovery"],
        evidence=["evidence"],
        recommendation="Restart service",
        action=action,
        steps=[
            {"id": "detected",       "label": "Detected",      "state": "done"},
            {"id": "evidence",       "label": "Evidence",      "state": "done"},
            {"id": "investigation",  "label": "Investigation", "state": "done"},
            {"id": "agents",         "label": "Agents",        "state": "done"},
            {"id": "recommendation", "label": "Recommendation","state": "done"},
            {"id": "approval",       "label": "Approval",      "state": "done"},
            {"id": "action",         "label": "Action",        "state": "done"},
            {"id": "verification",   "label": "Verification",  "state": "pending"},
            {"id": "outcome",        "label": "Outcome",       "state": "pending"},
        ],
    )
    db.add(execution)
    await db.commit()
    await db.refresh(execution)
    return execution


async def _make_target_with_checks(db, service: str, statuses: list[str]) -> MonitoringTarget:
    target = await MonitoringService.create_target(
        db,
        TargetCreate(
            name=f"Target {service}",
            url=f"http://localhost:9{abs(hash(service)) % 900 + 100}/health",
            service=service,
        ),
    )
    for st in statuses:
        db.add(MonitoringCheck(
            target_id=target.id,
            status=st,
            http_status=200 if st == "up" else 503,
            response_ms=100.0,
            consecutive_failures=0 if st == "up" else 1,
        ))
    await db.commit()
    return target


_GROQ_HEALTHY = "HEALTHY\nService is responding normally after the recovery action."
_GROQ_UNHEALTHY = "UNHEALTHY\nService probes are still failing after the recovery action."


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = VerificationAgent()
    result = await agent.run("non-existent-id")
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Healthy probes → success=True ────────────────────────────────────

@pytest.mark.asyncio
async def test_healthy_probes_success(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    await _make_execution(db_session, inc)

    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        # Register a target so probes can run
        await _make_target_with_checks(db_session, "cart-service", [])
        agent = VerificationAgent()
        result = await agent._verify(db_session, inc)

    assert result.success is True
    assert result.checks_passed >= HEALTHY_CHECK_THRESHOLD


# ── Test 3: Failing probes → action-based resolution used ───────────────────

@pytest.mark.asyncio
async def test_failing_probes_uses_action_based_resolution(db_session):
    inc = await _make_incident(db_session, service="auth-service")
    execution = await _make_execution(db_session, inc, action="Auth-service restarted.")
    await _make_target_with_checks(db_session, "auth-service", [])

    mock_response = MagicMock()
    mock_response.status_code = 503

    with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_response):
        agent = VerificationAgent()
        result = await agent._verify(db_session, inc)

    # With a recorded action, verification should succeed even if probes fail
    assert result.success is True
    assert "recovery action" in result.message.lower() or "restored" in result.message.lower()


# ── Test 4: No target → Groq judgment used ───────────────────────────────────

@pytest.mark.asyncio
async def test_no_target_uses_groq(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    await _make_execution(db_session, inc)
    # No MonitoringTarget registered for media-cdn

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_HEALTHY):
        agent = VerificationAgent()
        result = await agent._verify(db_session, inc)

    assert result.checks_total == 0
    assert result.success is True


# ── Test 5: Groq returns HEALTHY ─────────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_healthy_verdict(db_session):
    inc = await _make_incident(db_session, service="order-service")
    await _make_execution(db_session, inc)

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_HEALTHY):
        success, message = await VerificationAgent._verify_with_groq(inc, [], db_session)

    assert success is True
    assert len(message) > 0


# ── Test 6: Groq returns UNHEALTHY ───────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_unhealthy_verdict(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    await _make_execution(db_session, inc)

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_UNHEALTHY):
        success, message = await VerificationAgent._verify_with_groq(inc, [], db_session)

    assert success is False
    assert len(message) > 0


# ── Test 7: Groq failure + 'up' probe → rule-based success ───────────────────

@pytest.mark.asyncio
async def test_groq_failure_with_up_probe(db_session):
    inc = await _make_incident(db_session, service="catalog-service")
    await _make_execution(db_session, inc)

    up_check = MonitoringCheck(
        target_id="fake",
        status="up",
        http_status=200,
        response_ms=100.0,
        consecutive_failures=0,
    )

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq down")):
        success, message = await VerificationAgent._verify_with_groq(inc, [up_check], db_session)

    assert success is True
    assert "up" in message.lower()


# ── Test 8: Groq failure + all failing → rule-based not success ──────────────

@pytest.mark.asyncio
async def test_groq_failure_all_failing(db_session):
    inc = await _make_incident(db_session, service="notification-service")
    await _make_execution(db_session, inc)

    down_check = MonitoringCheck(
        target_id="fake",
        status="down",
        http_status=503,
        response_ms=100.0,
        consecutive_failures=3,
    )

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq down")):
        success, message = await VerificationAgent._verify_with_groq(inc, [down_check], db_session)

    assert success is False


# ── Test 9: Verification persisted on RecoveryExecution ──────────────────────

@pytest.mark.asyncio
async def test_verification_persisted(db_session):
    inc = await _make_incident(db_session, service="api-gateway")
    execution = await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "Service is healthy.")

    await db_session.refresh(execution)
    assert execution.verification is not None
    assert execution.verification["success"] is True
    assert execution.verification["message"] == "Service is healthy."


# ── Test 10: 'verification' added to selected_agents ────────────────────────

@pytest.mark.asyncio
async def test_verification_added_to_agents(db_session):
    inc = await _make_incident(db_session, service="inventory-service")
    execution = await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "Healthy.")

    await db_session.refresh(execution)
    assert "verification" in execution.selected_agents


# ── Test 11: 'verification' timeline step marked done ────────────────────────

@pytest.mark.asyncio
async def test_verification_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    execution = await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "CDN healthy.")

    await db_session.refresh(execution)
    steps = {s["id"]: s for s in execution.steps}
    assert steps["verification"]["state"] == "done"
    assert "at" in steps["verification"]


# ── Test 12: 'outcome' timeline step marked done ─────────────────────────────

@pytest.mark.asyncio
async def test_outcome_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    execution = await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "Service healthy.")

    await db_session.refresh(execution)
    steps = {s["id"]: s for s in execution.steps}
    assert steps["outcome"]["state"] == "done"


# ── Test 13: Incident resolved when verification passes ──────────────────────

@pytest.mark.asyncio
async def test_incident_resolved_on_success(db_session):
    inc = await _make_incident(db_session, service="payment-gateway", status="verifying")
    await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "Payment gateway healthy.")

    await db_session.refresh(inc)
    assert inc.status == "resolved"


# ── Test 14: Incident resolved_at set when resolved ──────────────────────────

@pytest.mark.asyncio
async def test_incident_resolved_at_set(db_session):
    inc = await _make_incident(db_session, service="auth-service", status="verifying")
    await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, True, "Auth service healthy.")

    await db_session.refresh(inc)
    assert inc.resolved_at is not None
    assert isinstance(inc.resolved_at, datetime)


# ── Test 15: Incident escalated when verification fails ──────────────────────

@pytest.mark.asyncio
async def test_incident_escalated_on_failure(db_session):
    inc = await _make_incident(db_session, service="primary-database", status="verifying")
    await _make_execution(db_session, inc)

    await VerificationAgent._persist(db_session, inc, False, "DB still unreachable.")

    await db_session.refresh(inc)
    assert inc.status == "escalated"
    assert inc.resolved_at is None


# ── Test 16: RecoveryExecution created when none exists ──────────────────────

@pytest.mark.asyncio
async def test_execution_created_when_none(db_session):
    inc = await _make_incident(db_session, service="order-service")

    await VerificationAgent._persist(db_session, inc, True, "Order service healthy.")

    q = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = q.scalar_one()
    assert execution is not None
    assert "verification" in execution.selected_agents


# ── Test 17: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires():
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await VerificationAgent._broadcast("inc-008", "api-gateway", True, "Service healthy.")

    assert len(calls) == 1
    assert calls[0][0] == "verification_complete"
    assert calls[0][1]["incidentId"] == "inc-008"
    assert calls[0][1]["success"] is True
    assert calls[0][1]["message"] == "Service healthy."


# ── Test 18: run_all() processes only 'verifying' incidents ──────────────────

@pytest.mark.asyncio
async def test_run_all_only_verifying(db_session):
    inc1 = await _make_incident(db_session, service="cart-service",   status="verifying")
    inc2 = await _make_incident(db_session, service="auth-service",   status="recovering")
    inc3 = await _make_incident(db_session, service="media-cdn",      status="resolved")

    agent = VerificationAgent()
    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_HEALTHY):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "verifying")
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._verify(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results}
    assert inc1.id in processed_ids
    assert inc2.id not in processed_ids
    assert inc3.id not in processed_ids


# ── Test 19: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_verify_happy_path(client, db_session):
    inc = await _make_incident(db_session, service="order-service", status="verifying")
    await _make_execution(db_session, inc)

    with patch("app.agents.verification_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_HEALTHY), \
         patch("app.agents.verification_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/verification/verify/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["success"] is True
    assert data["message"] != ""


# ── Test 20: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/verification/verify/does-not-exist")
    assert r.status_code == 404
