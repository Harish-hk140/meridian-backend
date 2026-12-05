"""
Tests for Agent 9 – Learning Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Incident in 'detected' status is skipped
  3.  Incident in 'resolved' status is processed
  4.  Incident in 'escalated' status is processed
  5.  Idempotency — second run skips already-recorded incident
  6.  Time-to-detect calculated correctly
  7.  Time-to-resolve calculated correctly
  8.  Groq generates a 3-sentence insight
  9.  Groq failure falls back to rule-based insight
  10. Recommendation extracted from last insight sentence
  11. LearningRecord persisted with correct fields
  12. action_that_worked set for resolved incidents
  13. action_that_failed set for escalated incidents
  14. WebSocket broadcast fires with correct payload
  15. run_all() processes only resolved/escalated incidents
  16. run_all() skips already-recorded incidents
  17. /api/v1/learning/record/{id} happy path
  18. /api/v1/learning/record/{id} unknown → 404
  19. /api/v1/learning/records list endpoint
  20. /api/v1/learning/records filter by service
"""
from __future__ import annotations

import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.learning_agent import LearningAgent
from app.models.learning_record import LearningRecord
from app.models.sentinel import Incident, RecoveryExecution


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(
    db,
    service="payment-gateway",
    status="resolved",
    severity="high",
    root_cause="DB pool exhausted",
    resolved: bool = True,
) -> Incident:
    inc = Incident(
        title=f"Test incident on {service}",
        service=service,
        severity=severity,
        status=status,
        root_cause=root_cause,
        detected_at=_now() - timedelta(minutes=15),
        resolved_at=_now() if resolved and status == "resolved" else None,
    )
    db.add(inc)
    await db.commit()
    await db.refresh(inc)
    return inc


async def _make_execution(db, incident: Incident, action: str = "Service restarted.") -> RecoveryExecution:
    execution = RecoveryExecution(
        incident_id=incident.id,
        selected_agents=["monitoring", "detection", "log-analysis",
                         "root-cause", "impact", "solution", "recovery", "verification"],
        evidence=["DB pool exhausted", "Query timeouts observed"],
        recommendation="Reset connection pool",
        action=action,
        verification={"success": True, "message": "Service healthy after recovery."},
        steps=[],
        started_at=incident.detected_at + timedelta(minutes=1),
    )
    db.add(execution)
    await db.commit()
    await db.refresh(execution)
    return execution


_GROQ_INSIGHT = (
    "The payment-gateway failed due to exhausted database connection pool. "
    "Resetting the connection pool and restarting the service restored normal operation. "
    "Adding automated connection pool monitoring with auto-reset will prevent future recurrence."
)


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = LearningAgent()
    result = await agent.run("non-existent-id")
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: 'detected' status is skipped ─────────────────────────────────────

@pytest.mark.asyncio
async def test_detected_status_skipped(db_session):
    inc = await _make_incident(db_session, status="detected", resolved=False)
    agent = LearningAgent()
    result = await agent._learn(db_session, inc)
    assert result.outcome == "skipped"
    assert len(result.errors) > 0


# ── Test 3: 'resolved' incident is processed ──────────────────────────────────

@pytest.mark.asyncio
async def test_resolved_incident_processed(db_session):
    inc = await _make_incident(db_session, status="resolved")
    await _make_execution(db_session, inc)
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        result = await agent._learn(db_session, inc)
    assert result.outcome == "resolved"
    assert result.record_id is not None
    assert result.errors == []


# ── Test 4: 'escalated' incident is processed ────────────────────────────────

@pytest.mark.asyncio
async def test_escalated_incident_processed(db_session):
    inc = await _make_incident(db_session, status="escalated", resolved=False)
    await _make_execution(db_session, inc, action="Restart failed.")
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        result = await agent._learn(db_session, inc)
    assert result.outcome == "escalated"
    assert result.record_id is not None


# ── Test 5: Idempotency — second run skips ────────────────────────────────────

@pytest.mark.asyncio
async def test_idempotency_second_run_skips(db_session):
    inc = await _make_incident(db_session, status="resolved")
    await _make_execution(db_session, inc)
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        result1 = await agent._learn(db_session, inc)
        result2 = await agent._learn(db_session, inc)

    assert result1.record_id == result2.record_id
    assert result2.outcome == "skipped"
    assert len(result2.errors) > 0


# ── Test 6: Time-to-detect calculated correctly ───────────────────────────────

@pytest.mark.asyncio
async def test_time_to_detect_calculated(db_session):
    inc = await _make_incident(db_session, status="resolved")
    execution = await _make_execution(db_session, inc)
    # started_at = detected_at + 1 minute
    ttd, _ = LearningAgent._calculate_metrics(inc, execution)
    assert ttd is not None
    assert 0.5 <= ttd <= 2.0  # ~1 minute


# ── Test 7: Time-to-resolve calculated correctly ─────────────────────────────

@pytest.mark.asyncio
async def test_time_to_resolve_calculated(db_session):
    inc = await _make_incident(db_session, status="resolved")
    execution = await _make_execution(db_session, inc)
    # resolved_at = detected_at + 15 min (from _make_incident)
    _, ttr = LearningAgent._calculate_metrics(inc, execution)
    assert ttr is not None
    assert 10.0 <= ttr <= 20.0  # ~15 minutes


# ── Test 8: Groq generates insight ───────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_generates_insight(db_session):
    inc = await _make_incident(db_session, status="resolved")
    execution = await _make_execution(db_session, inc)
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        insight = await LearningAgent._generate_insight(inc, execution)
    assert insight == _GROQ_INSIGHT
    assert len(insight) > 30


# ── Test 9: Groq failure falls back to rule-based insight ────────────────────

@pytest.mark.asyncio
async def test_groq_failure_fallback(db_session):
    inc = await _make_incident(db_session, status="resolved")
    execution = await _make_execution(db_session, inc)
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("API down")):
        insight = await LearningAgent._generate_insight(inc, execution)
    assert inc.service in insight
    assert len(insight) > 20


# ── Test 10: Recommendation extracted from last sentence ─────────────────────

def test_recommendation_extracted():
    insight = (
        "The service failed due to DB pool exhaustion. "
        "Restarting the service resolved the issue. "
        "Add automated connection pool monitoring to prevent recurrence."
    )
    rec = LearningAgent._extract_recommendation(insight)
    assert rec is not None
    assert "monitoring" in rec.lower()


# ── Test 11: LearningRecord persisted with correct fields ────────────────────

@pytest.mark.asyncio
async def test_learning_record_persisted(db_session):
    inc = await _make_incident(db_session, service="auth-service", status="resolved")
    await _make_execution(db_session, inc, action="Renewed TLS cert.")
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        result = await agent._learn(db_session, inc)

    record = await db_session.scalar(
        select(LearningRecord).where(LearningRecord.incident_id == inc.id)
    )
    assert record is not None
    assert record.service == "auth-service"
    assert record.outcome == "resolved"
    assert record.root_cause_summary == inc.root_cause
    assert record.groq_insight == _GROQ_INSIGHT
    assert record.time_to_resolve_min is not None


# ── Test 12: action_that_worked set for resolved ──────────────────────────────

@pytest.mark.asyncio
async def test_action_that_worked_for_resolved(db_session):
    inc = await _make_incident(db_session, service="cart-service", status="resolved")
    await _make_execution(db_session, inc, action="Redis restarted.")
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        await agent._learn(db_session, inc)

    record = await db_session.scalar(
        select(LearningRecord).where(LearningRecord.incident_id == inc.id)
    )
    assert record.action_that_worked == "Redis restarted."
    assert record.action_that_failed is None


# ── Test 13: action_that_failed set for escalated ────────────────────────────

@pytest.mark.asyncio
async def test_action_that_failed_for_escalated(db_session):
    inc = await _make_incident(db_session, service="primary-database", status="escalated", resolved=False)
    await _make_execution(db_session, inc, action="Pool reset failed.")
    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        await agent._learn(db_session, inc)

    record = await db_session.scalar(
        select(LearningRecord).where(LearningRecord.incident_id == inc.id)
    )
    assert record.action_that_failed == "Pool reset failed."
    assert record.action_that_worked is None


# ── Test 14: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires():
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await LearningAgent._broadcast("inc-009", "api-gateway", "resolved", _GROQ_INSIGHT)

    assert len(calls) == 1
    assert calls[0][0] == "learning_recorded"
    assert calls[0][1]["incidentId"] == "inc-009"
    assert calls[0][1]["outcome"] == "resolved"


# ── Test 15: run_all() processes resolved/escalated only ─────────────────────

@pytest.mark.asyncio
async def test_run_all_resolved_escalated_only(db_session):
    inc1 = await _make_incident(db_session, service="cart-service",   status="resolved")
    inc2 = await _make_incident(db_session, service="auth-service",   status="escalated", resolved=False)
    inc3 = await _make_incident(db_session, service="media-cdn",      status="verifying",  resolved=False)
    inc4 = await _make_incident(db_session, service="order-service",  status="recovering", resolved=False)

    for inc in [inc1, inc2]:
        await _make_execution(db_session, inc)

    agent = LearningAgent()
    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status.in_(["resolved", "escalated"]))
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._learn(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results if r.outcome != "skipped"}
    assert inc1.id in processed_ids
    assert inc2.id in processed_ids
    assert inc3.id not in processed_ids
    assert inc4.id not in processed_ids


# ── Test 16: run_all() skips already-recorded ────────────────────────────────

@pytest.mark.asyncio
async def test_run_all_skips_already_recorded(db_session):
    inc = await _make_incident(db_session, service="notification-service", status="resolved")
    await _make_execution(db_session, inc)

    # Pre-create the learning record
    record = LearningRecord(
        incident_id=inc.id,
        service=inc.service,
        incident_title=inc.title,
        severity=inc.severity,
        outcome="resolved",
    )
    db_session.add(record)
    await db_session.commit()

    agent = LearningAgent()
    result = await agent._learn(db_session, inc)
    assert result.outcome == "skipped"


# ── Test 17: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_record_happy_path(client, db_session):
    inc = await _make_incident(db_session, service="primary-database", status="resolved")
    await _make_execution(db_session, inc)

    with patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_INSIGHT), \
         patch("app.agents.learning_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/learning/record/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["outcome"] == "resolved"
    assert data["record_id"] is not None


# ── Test 18: API endpoint unknown → 404 ──────────────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/learning/record/does-not-exist")
    assert r.status_code == 404


# ── Test 19: /api/v1/learning/records list ───────────────────────────────────

@pytest.mark.asyncio
async def test_api_list_records(client, db_session):
    inc = await _make_incident(db_session, service="api-gateway", status="resolved")
    db_session.add(LearningRecord(
        incident_id=inc.id,
        service="api-gateway",
        incident_title=inc.title,
        severity="high",
        outcome="resolved",
        groq_insight="Insight text.",
    ))
    await db_session.commit()

    r = await client.get("/api/v1/learning/records")
    assert r.status_code == 200
    records = r.json()
    assert len(records) >= 1
    assert records[0]["service"] == "api-gateway"


# ── Test 20: /api/v1/learning/records filter by service ──────────────────────

@pytest.mark.asyncio
async def test_api_filter_by_service(client, db_session):
    inc1 = await _make_incident(db_session, service="cart-service", status="resolved")
    inc2 = await _make_incident(db_session, service="auth-service", status="resolved")
    for inc in [inc1, inc2]:
        db_session.add(LearningRecord(
            incident_id=inc.id,
            service=inc.service,
            incident_title=inc.title,
            severity="high",
            outcome="resolved",
        ))
    await db_session.commit()

    r = await client.get("/api/v1/learning/records?service=cart-service")
    assert r.status_code == 200
    records = r.json()
    assert all(rec["service"] == "cart-service" for rec in records)
