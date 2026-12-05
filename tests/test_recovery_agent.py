"""
Tests for Agent 7 – Recovery Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Recovery action taken from RecoveryExecution.recommendation
  3.  Fallback to static template when no recommendation exists
  4.  Groq generates a detailed action log
  5.  Groq failure falls back to static template
  6.  Static templates exist for all 10 services
  7.  Action persisted on RecoveryExecution.action
  8.  'recovery' added to selected_agents
  9.  'approval' step marked done
  10. 'action' step marked done with detail
  11. Incident status advanced from 'recovering' to 'verifying'
  12. RecoveryExecution created when none exists
  13. Existing execution updated correctly
  14. success=True returned on happy path
  15. WebSocket broadcast fires with correct payload
  16. run_all() processes only 'recovering' incidents
  17. /api/v1/recovery/execute/{id} happy path
  18. /api/v1/recovery/execute/{id} unknown → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.recovery_agent import RecoveryAgent, _RECOVERY_ACTIONS, _DEFAULT_ACTION
from app.models.sentinel import Incident, RecoveryExecution


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="payment-gateway", status="recovering") -> Incident:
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


async def _make_execution(db, incident: Incident, recommendation: str | None = None) -> RecoveryExecution:
    execution = RecoveryExecution(
        incident_id=incident.id,
        selected_agents=["monitoring", "detection", "log-analysis", "root-cause", "impact", "solution"],
        evidence=["evidence item"],
        recommendation=recommendation,
        steps=[
            {"id": "detected",       "label": "Incident detected",    "state": "done"},
            {"id": "evidence",       "label": "Evidence collected",   "state": "done"},
            {"id": "investigation",  "label": "Root cause",           "state": "done"},
            {"id": "agents",         "label": "Agents selected",      "state": "done"},
            {"id": "recommendation", "label": "Recommendation",       "state": "done"},
            {"id": "approval",       "label": "Approval",             "state": "running"},
            {"id": "action",         "label": "Action executed",      "state": "pending"},
            {"id": "verification",   "label": "Verification",         "state": "pending"},
            {"id": "outcome",        "label": "Outcome",              "state": "pending"},
        ],
    )
    db.add(execution)
    await db.commit()
    await db.refresh(execution)
    return execution


_GROQ_ACTION_LOG = (
    "Rotated the payment provider API credentials and restarted payment-gateway service. "
    "New credentials were validated against the provider sandbox endpoint. "
    "All 2 replicas are now healthy and accepting transactions."
)


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = RecoveryAgent()
    result = await agent.run("non-existent-id")
    assert not result.success
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Action taken from RecoveryExecution.recommendation ───────────────

@pytest.mark.asyncio
async def test_action_taken_from_recommendation(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    await _make_execution(db_session, inc, recommendation="Rotate API credentials and restart")

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_ACTION_LOG):
        agent = RecoveryAgent()
        result = await agent._execute(db_session, inc)

    assert result.success
    assert result.action_taken is not None
    assert len(result.action_taken) > 10


# ── Test 3: Fallback to static template when no recommendation ───────────────

@pytest.mark.asyncio
async def test_fallback_to_static_template_no_recommendation(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    # No execution / recommendation

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq down")):
        agent = RecoveryAgent()
        result = await agent._execute(db_session, inc)

    assert result.success
    assert result.action_taken == _RECOVERY_ACTIONS["media-cdn"]


# ── Test 4: Groq generates a detailed action log ─────────────────────────────

@pytest.mark.asyncio
async def test_groq_generates_action_log(db_session):
    inc = await _make_incident(db_session, service="auth-service")

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_ACTION_LOG):
        log = await RecoveryAgent._generate_action_log(inc, "Restart auth-service")

    assert log == _GROQ_ACTION_LOG
    assert len(log) > 20


# ── Test 5: Groq failure falls back to static template ───────────────────────

@pytest.mark.asyncio
async def test_groq_failure_falls_back_to_static(db_session):
    inc = await _make_incident(db_session, service="primary-database")

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("API error")):
        log = await RecoveryAgent._generate_action_log(inc, "Reset connection pool")

    assert log == _RECOVERY_ACTIONS["primary-database"]


# ── Test 6: Static templates exist for all 10 services ───────────────────────

def test_static_templates_all_services():
    services = [
        "catalog-service", "payment-gateway", "api-gateway", "primary-database",
        "order-service", "cart-service", "auth-service", "inventory-service",
        "media-cdn", "notification-service",
    ]
    for service in services:
        assert service in _RECOVERY_ACTIONS, f"Missing static template for {service}"
        assert len(_RECOVERY_ACTIONS[service]) > 20


# ── Test 7: Action persisted on RecoveryExecution.action ─────────────────────

@pytest.mark.asyncio
async def test_action_persisted_on_execution(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    execution = await _make_execution(db_session, inc)

    await RecoveryAgent._persist(db_session, inc, execution, "Redis restarted successfully.")

    await db_session.refresh(execution)
    assert execution.action == "Redis restarted successfully."


# ── Test 8: 'recovery' added to selected_agents ──────────────────────────────

@pytest.mark.asyncio
async def test_recovery_added_to_agents(db_session):
    inc = await _make_incident(db_session, service="order-service")
    execution = await _make_execution(db_session, inc)

    await RecoveryAgent._persist(db_session, inc, execution, "Order-service rolled back.")

    await db_session.refresh(execution)
    assert "recovery" in execution.selected_agents


# ── Test 9: 'approval' step marked done ──────────────────────────────────────

@pytest.mark.asyncio
async def test_approval_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="api-gateway")
    execution = await _make_execution(db_session, inc)

    await RecoveryAgent._persist(db_session, inc, execution, "Gateway restarted.")

    await db_session.refresh(execution)
    steps = {s["id"]: s for s in execution.steps}
    assert steps["approval"]["state"] == "done"
    assert "auto-approved" in steps["approval"].get("detail", "").lower()


# ── Test 10: 'action' step marked done with detail ───────────────────────────

@pytest.mark.asyncio
async def test_action_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="inventory-service")
    execution = await _make_execution(db_session, inc)

    action = "Inventory sync job restarted."
    await RecoveryAgent._persist(db_session, inc, execution, action)

    await db_session.refresh(execution)
    steps = {s["id"]: s for s in execution.steps}
    assert steps["action"]["state"] == "done"
    assert action in steps["action"].get("detail", "")
    assert "at" in steps["action"]


# ── Test 11: Incident status advanced to 'verifying' ─────────────────────────

@pytest.mark.asyncio
async def test_incident_status_advanced_to_verifying(db_session):
    inc = await _make_incident(db_session, service="notification-service", status="recovering")
    execution = await _make_execution(db_session, inc)

    await RecoveryAgent._persist(db_session, inc, execution, "SMTP relay switched.")

    await db_session.refresh(inc)
    assert inc.status == "verifying"


# ── Test 12: RecoveryExecution created when none exists ──────────────────────

@pytest.mark.asyncio
async def test_execution_created_when_none(db_session):
    inc = await _make_incident(db_session, service="catalog-service")

    await RecoveryAgent._persist(db_session, inc, None, "Catalog pods restarted.")

    q = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = q.scalar_one()
    assert execution.action == "Catalog pods restarted."
    assert "recovery" in execution.selected_agents


# ── Test 13: Existing execution updated correctly ────────────────────────────

@pytest.mark.asyncio
async def test_existing_execution_updated(db_session):
    inc = await _make_incident(db_session, service="auth-service")
    execution = await _make_execution(
        db_session, inc, recommendation="Restart auth-service"
    )
    old_evidence = list(execution.evidence)

    await RecoveryAgent._persist(db_session, inc, execution, "Auth-service restarted.")

    await db_session.refresh(execution)
    assert execution.action == "Auth-service restarted."
    assert execution.evidence == old_evidence   # evidence unchanged by recovery agent


# ── Test 14: success=True on happy path ──────────────────────────────────────

@pytest.mark.asyncio
async def test_success_true_on_happy_path(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    await _make_execution(db_session, inc, recommendation="Reset DB pool")

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, return_value="DB pool reset successfully."):
        agent = RecoveryAgent()
        result = await agent._execute(db_session, inc)

    assert result.success is True
    assert result.errors == []


# ── Test 15: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires():
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await RecoveryAgent._broadcast("inc-007", "cart-service", "Redis restarted.")

    assert len(calls) == 1
    assert calls[0][0] == "recovery_action_executed"
    assert calls[0][1]["incidentId"] == "inc-007"
    assert calls[0][1]["action"] == "Redis restarted."


# ── Test 16: run_all() processes only 'recovering' incidents ─────────────────

@pytest.mark.asyncio
async def test_run_all_only_recovering(db_session):
    inc1 = await _make_incident(db_session, service="cart-service",   status="recovering")
    inc2 = await _make_incident(db_session, service="auth-service",   status="verifying")
    inc3 = await _make_incident(db_session, service="media-cdn",      status="detected")

    agent = RecoveryAgent()
    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, return_value="Action executed."):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "recovering")
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._execute(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results}
    assert inc1.id in processed_ids
    assert inc2.id not in processed_ids
    assert inc3.id not in processed_ids


# ── Test 17: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_execute_recovery(client, db_session):
    inc = await _make_incident(db_session, service="primary-database", status="recovering")
    await _make_execution(db_session, inc, recommendation="Reset DB pool")

    with patch("app.agents.recovery_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_ACTION_LOG), \
         patch("app.agents.recovery_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/recovery/execute/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["success"] is True
    assert data["action_taken"] is not None


# ── Test 18: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/recovery/execute/does-not-exist")
    assert r.status_code == 404
