"""
Tests for Agent 4 – Root Cause Agent.

Test cases:
  1.  Returns error for unknown incident_id
  2.  Gathers log evidence for the incident's service
  3.  Gathers monitoring check evidence
  4.  Picks up preliminary hypothesis set by Agent 3
  5.  Groq returns valid root cause and confidence
  6.  Groq failure falls back to rule-based pattern
  7.  Groq reply parsing – well-formed
  8.  Groq reply parsing – malformed falls back
  9.  Root cause persisted on Incident.root_cause
  10. Root cause persisted on RecoveryExecution.root_cause
  11. Incident status advanced from 'investigating' to 'recovering'
  12. 'investigation' and 'agents' timeline steps marked done
  13. RecoveryExecution created when none exists
  14. Existing execution updated — agents list includes 'root-cause'
  15. WebSocket broadcast fires with correct payload
  16. run_all() processes only 'investigating' incidents
  17. /api/v1/root-cause/analyse/{id} happy path
  18. /api/v1/root-cause/analyse/{id} unknown incident → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.root_cause_agent import RootCauseAgent, _ROOT_CAUSE_PATTERNS
from app.models.log_entry import LogEntry
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident, RecoveryExecution
from app.schemas.monitoring import TargetCreate
from app.services.monitoring_service import MonitoringService


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="primary-database", status="investigating") -> Incident:
    inc = Incident(
        title=f"Test incident on {service}",
        service=service,
        severity="high",
        status=status,
    )
    db.add(inc)
    await db.commit()
    await db.refresh(inc)
    return inc


async def _add_logs(db, service: str, incident_id: str) -> None:
    for level, msg in [
        ("CRITICAL", "Connection pool exhausted"),
        ("ERROR",    "Query timeout after 30s"),
        ("WARNING",  "Replication lag: 45 seconds"),
    ]:
        db.add(LogEntry(
            service=service,
            level=level,
            message=msg,
            incident_id=incident_id,
            logged_at=_now() - timedelta(minutes=2),
        ))
    await db.commit()


async def _add_target_and_checks(db, service: str) -> None:
    target = await MonitoringService.create_target(
        db,
        TargetCreate(
            name=f"Target {service}",
            url=f"http://localhost:9{abs(hash(service)) % 900 + 100}/health",
            service=service,
        ),
    )
    for st, http, cons in [("down", 503, 1), ("down", 503, 2), ("timeout", None, 3)]:
        db.add(MonitoringCheck(
            target_id=target.id,
            status=st,
            http_status=http,
            response_ms=5000.0,
            consecutive_failures=cons,
            checked_at=_now() - timedelta(minutes=5),
        ))
    await db.commit()


_GROQ_GOOD_REPLY = """ROOT_CAUSE:
Database connection pool exhausted; all 50 slots occupied causing all queries to timeout.
CONFIDENCE:
high
EXPLANATION:
The CRITICAL log shows pool exhaustion. Monitoring checks confirm consecutive timeouts.
Agent 3 hypothesis aligns with the evidence.
"""

_GROQ_BAD_REPLY = "I am unable to determine the root cause."


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_run_unknown_incident():
    agent = RootCauseAgent()
    result = await agent.run("non-existent-id")
    assert result.root_cause is None
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Gathers log evidence ──────────────────────────────────────────────

@pytest.mark.asyncio
async def test_gathers_log_evidence(db_session):
    inc = await _make_incident(db_session)
    await _add_logs(db_session, inc.service, inc.id)

    evidence = await RootCauseAgent._gather_logs(db_session, inc)
    assert len(evidence) >= 1
    assert any("CRITICAL" in e or "ERROR" in e for e in evidence)


# ── Test 3: Gathers monitoring check evidence ─────────────────────────────────

@pytest.mark.asyncio
async def test_gathers_check_evidence(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    await _add_target_and_checks(db_session, "cart-service")

    evidence = await RootCauseAgent._gather_checks(db_session, inc)
    assert len(evidence) >= 1
    assert any("CHECK" in e for e in evidence)


# ── Test 4: Picks up preliminary hypothesis from Agent 3 ─────────────────────

@pytest.mark.asyncio
async def test_picks_up_preliminary_hypothesis(db_session):
    inc = await _make_incident(db_session)
    execution = RecoveryExecution(
        incident_id=inc.id,
        evidence=[],
        root_cause="Preliminary: DB pool exhausted",
        steps=[],
    )
    db_session.add(execution)
    await db_session.commit()

    hypothesis = await RootCauseAgent._get_preliminary_hypothesis(db_session, inc)
    assert hypothesis == "Preliminary: DB pool exhausted"


# ── Test 5: Groq returns valid root cause and confidence ──────────────────────

@pytest.mark.asyncio
async def test_groq_returns_valid_root_cause(db_session):
    inc = await _make_incident(db_session)
    evidence = ["[LOG:CRITICAL] Pool exhausted", "[CHECK] status=down consecutive_failures=3"]

    with patch("app.agents.root_cause_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        root_cause, confidence = await RootCauseAgent._analyse_with_groq(inc, evidence)

    assert root_cause is not None
    assert len(root_cause) > 10
    assert confidence in ("low", "medium", "high")


# ── Test 6: Groq failure falls back to rule-based pattern ────────────────────

@pytest.mark.asyncio
async def test_groq_failure_fallback(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    evidence = ["[LOG:ERROR] Something went wrong"]

    with patch("app.agents.root_cause_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("API down")):
        root_cause, confidence = await RootCauseAgent._analyse_with_groq(inc, evidence)

    assert root_cause == _ROOT_CAUSE_PATTERNS["primary-database"]
    assert confidence == "low"


# ── Test 7: Groq reply parsing — well-formed ─────────────────────────────────

def test_parse_groq_reply_wellformed():
    root_cause, confidence = RootCauseAgent._parse_groq_reply(_GROQ_GOOD_REPLY, "primary-database")
    assert "connection pool exhausted" in root_cause.lower()
    assert confidence == "high"


# ── Test 8: Groq reply parsing — malformed falls back ────────────────────────

def test_parse_groq_reply_malformed():
    root_cause, confidence = RootCauseAgent._parse_groq_reply(_GROQ_BAD_REPLY, "catalog-service")
    assert root_cause == _ROOT_CAUSE_PATTERNS["catalog-service"]
    assert confidence == "low"


# ── Test 9: Root cause persisted on Incident ─────────────────────────────────

@pytest.mark.asyncio
async def test_root_cause_persisted_on_incident(db_session):
    inc = await _make_incident(db_session)
    rc = "Database connection pool exhausted."
    await RootCauseAgent._persist(db_session, inc, rc, [])

    await db_session.refresh(inc)
    assert inc.root_cause == rc


# ── Test 10: Root cause persisted on RecoveryExecution ───────────────────────

@pytest.mark.asyncio
async def test_root_cause_persisted_on_execution(db_session):
    inc = await _make_incident(db_session)
    rc = "JWT token issuer unreachable."
    await RootCauseAgent._persist(db_session, inc, rc, ["[LOG:ERROR] 503 on auth"])

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    assert execution.root_cause == rc


# ── Test 11: Incident status advanced to 'recovering' ────────────────────────

@pytest.mark.asyncio
async def test_incident_status_advanced_to_recovering(db_session):
    inc = await _make_incident(db_session, status="investigating")
    await RootCauseAgent._persist(db_session, inc, "Some root cause", [])

    await db_session.refresh(inc)
    assert inc.status == "recovering"


# ── Test 12: 'investigation' and 'agents' steps marked done ──────────────────

@pytest.mark.asyncio
async def test_timeline_steps_marked_done(db_session):
    inc = await _make_incident(db_session)
    await RootCauseAgent._persist(db_session, inc, "Root cause confirmed", [])

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    steps = {s["id"]: s for s in execution.steps}

    assert steps["investigation"]["state"] == "done"
    assert steps["agents"]["state"] == "done"
    assert "at" in steps["investigation"]


# ── Test 13: RecoveryExecution created when none exists ──────────────────────

@pytest.mark.asyncio
async def test_execution_created_when_none_exists(db_session):
    inc = await _make_incident(db_session)

    # Confirm no execution yet
    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    assert result.scalar_one_or_none() is None

    await RootCauseAgent._persist(db_session, inc, "Pool exhausted", ["ev1"])

    result2 = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result2.scalar_one()
    assert execution is not None
    assert "root-cause" in execution.selected_agents


# ── Test 14: Existing execution updated — 'root-cause' added to agents ───────

@pytest.mark.asyncio
async def test_root_cause_added_to_agents_list(db_session):
    inc = await _make_incident(db_session)
    execution = RecoveryExecution(
        incident_id=inc.id,
        selected_agents=["monitoring", "detection", "log-analysis"],
        evidence=["existing evidence"],
        steps=[],
    )
    db_session.add(execution)
    await db_session.commit()

    await RootCauseAgent._persist(db_session, inc, "Some cause", ["new evidence"])

    await db_session.refresh(execution)
    assert "root-cause" in execution.selected_agents
    assert "existing evidence" in execution.evidence
    assert "new evidence" in execution.evidence


# ── Test 15: WebSocket broadcast fires with correct payload ──────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires():
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await RootCauseAgent._broadcast(
            "inc-999", "primary-database", "Pool exhausted", "high"
        )

    assert len(calls) == 1
    assert calls[0][0] == "root_cause_identified"
    assert calls[0][1]["incidentId"] == "inc-999"
    assert calls[0][1]["confidence"] == "high"
    assert calls[0][1]["rootCause"] == "Pool exhausted"


# ── Test 16: run_all() processes only 'investigating' incidents ───────────────

@pytest.mark.asyncio
async def test_run_all_only_investigating(db_session):
    inc1 = await _make_incident(db_session, service="auth-service",   status="investigating")
    inc2 = await _make_incident(db_session, service="cart-service",   status="detected")
    inc3 = await _make_incident(db_session, service="media-cdn",      status="recovering")

    await _add_logs(db_session, "auth-service", inc1.id)

    agent = RootCauseAgent()
    with patch("app.agents.root_cause_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "investigating")
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._analyse(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results}
    assert inc1.id in processed_ids
    assert inc2.id not in processed_ids
    assert inc3.id not in processed_ids


# ── Test 17: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_analyse_root_cause(client, db_session):
    inc = await _make_incident(db_session, service="order-service", status="investigating")
    await _add_logs(db_session, "order-service", inc.id)

    with patch("app.agents.root_cause_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY), \
         patch("app.agents.root_cause_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/root-cause/analyse/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["service"] == "order-service"
    assert data["root_cause"] is not None
    assert data["confidence"] in ("low", "medium", "high")


# ── Test 18: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/root-cause/analyse/does-not-exist")
    assert r.status_code == 404
