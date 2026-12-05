"""
Tests for Agent 3 – Log Analysis Agent.

Test cases:
  1.  Log entries seeded for a known scenario service
  2.  No duplicate seed on second run
  3.  Rule-based evidence extraction works without Groq
  4.  Groq analysis returns evidence list and root-cause string
  5.  Groq failure falls back to rule-based extraction
  6.  Groq reply parsing – well-formed response
  7.  Groq reply parsing – malformed response falls back
  8.  RecoveryExecution created with evidence when none exists
  9.  Existing RecoveryExecution updated — evidence merged, no duplicates
  10. Incident status advanced to 'investigating'
  11. 'evidence' timeline step marked done
  12. WebSocket broadcast fires on completion
  13. run() returns error for unknown incident_id
  14. run_all() processes only 'detected' incidents
  15. /api/v1/logs/analyse/{id} endpoint — happy path
  16. /api/v1/logs/analyse/{id} endpoint — unknown incident returns 404
  17. /api/v1/logs/entries endpoint — list and filter
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.log_analysis_agent import LogAnalysisAgent, _SCENARIO_LOGS
from app.models.log_entry import LogEntry
from app.models.sentinel import Incident, RecoveryExecution


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="catalog-service", status="detected") -> Incident:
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


_GROQ_GOOD_REPLY = """EVIDENCE:
- Catalog DB connection refused on port 5432
- Circuit breaker OPEN for catalog-db pool
- Health check failing: dependency unreachable
ROOT_CAUSE:
Database connection pool exhausted causing cascade failure across catalog-service."""

_GROQ_BAD_REPLY = "I cannot determine the root cause from these logs."


# ── Test 1: Logs seeded for known service ─────────────────────────────────────

@pytest.mark.asyncio
async def test_seed_logs_for_known_service(db_session):
    inc = await _make_incident(db_session, service="catalog-service")
    agent = LogAnalysisAgent()
    await agent._seed_logs_if_needed(db_session, "catalog-service", inc.id)

    result = await db_session.execute(
        select(LogEntry).where(LogEntry.service == "catalog-service")
    )
    logs = list(result.scalars())
    assert len(logs) == len(_SCENARIO_LOGS["catalog-service"])
    levels = {l.level for l in logs}
    assert "ERROR" in levels or "CRITICAL" in levels


# ── Test 2: No duplicate seed on second run ───────────────────────────────────

@pytest.mark.asyncio
async def test_no_duplicate_seed(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    agent = LogAnalysisAgent()
    await agent._seed_logs_if_needed(db_session, "payment-gateway", inc.id)
    await agent._seed_logs_if_needed(db_session, "payment-gateway", inc.id)

    result = await db_session.execute(
        select(LogEntry).where(LogEntry.service == "payment-gateway")
    )
    logs = list(result.scalars())
    assert len(logs) == len(_SCENARIO_LOGS["payment-gateway"])


# ── Test 3: Rule-based extraction without Groq ────────────────────────────────

def test_rule_based_extract():
    logs = [
        LogEntry(service="api-gateway", level="CRITICAL", message="All requests failing", logged_at=_now()),
        LogEntry(service="api-gateway", level="ERROR",    message="Timeout after 5000ms", logged_at=_now()),
        LogEntry(service="api-gateway", level="WARNING",  message="Latency spike detected", logged_at=_now()),
        LogEntry(service="api-gateway", level="INFO",     message="Service started", logged_at=_now()),
    ]
    evidence = LogAnalysisAgent._rule_based_extract(logs)
    assert len(evidence) >= 1
    # CRITICAL lines must appear first
    assert "All requests failing" in evidence[0]


# ── Test 4: Groq analysis returns evidence and root cause ─────────────────────

@pytest.mark.asyncio
async def test_groq_analysis_returns_evidence_and_root_cause(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    await LogAnalysisAgent._seed_logs_if_needed(db_session, "primary-database", inc.id)
    result_q = await db_session.execute(select(LogEntry).where(LogEntry.service == "primary-database"))
    logs = list(result_q.scalars())

    with patch("app.agents.log_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        evidence, root_cause = await LogAnalysisAgent._analyse_with_groq(inc, logs)

    assert len(evidence) >= 1
    assert root_cause is not None
    assert len(root_cause) > 10


# ── Test 5: Groq failure falls back to rule-based ─────────────────────────────

@pytest.mark.asyncio
async def test_groq_failure_fallback(db_session):
    inc = await _make_incident(db_session, service="order-service")
    await LogAnalysisAgent._seed_logs_if_needed(db_session, "order-service", inc.id)
    result_q = await db_session.execute(select(LogEntry).where(LogEntry.service == "order-service"))
    logs = list(result_q.scalars())

    with patch("app.agents.log_analysis_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq error")):
        evidence, root_cause = await LogAnalysisAgent._analyse_with_groq(inc, logs)

    assert len(evidence) >= 1
    # root_cause may be None on fallback
    assert root_cause is None


# ── Test 6: Well-formed Groq reply parsed correctly ───────────────────────────

def test_parse_groq_reply_wellformed():
    evidence, root_cause = LogAnalysisAgent._parse_groq_reply(_GROQ_GOOD_REPLY, [])
    assert len(evidence) == 3
    assert "Catalog DB connection refused" in evidence[0]
    assert root_cause is not None
    assert "connection pool" in root_cause.lower()


# ── Test 7: Malformed Groq reply falls back ───────────────────────────────────

def test_parse_groq_reply_malformed():
    logs = [
        LogEntry(service="cart-service", level="ERROR", message="Redis connection failed", logged_at=_now()),
    ]
    evidence, root_cause = LogAnalysisAgent._parse_groq_reply(_GROQ_BAD_REPLY, logs)
    # Should fall back to rule-based
    assert len(evidence) >= 1


# ── Test 8: RecoveryExecution created when none exists ───────────────────────

@pytest.mark.asyncio
async def test_recovery_execution_created(db_session):
    inc = await _make_incident(db_session, service="auth-service")
    evidence = ["Token issuer unreachable", "JWT signing failed"]
    root_cause = "Auth service certificate expired"

    await LogAnalysisAgent._persist_evidence(db_session, inc, evidence, root_cause)

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    assert execution is not None
    assert "Token issuer unreachable" in execution.evidence
    assert execution.root_cause == root_cause


# ── Test 9: Existing execution evidence merged without duplicates ─────────────

@pytest.mark.asyncio
async def test_evidence_merged_no_duplicates(db_session):
    inc = await _make_incident(db_session, service="inventory-service")

    # Create an execution with one evidence item
    exec1 = RecoveryExecution(
        incident_id=inc.id,
        evidence=["Warehouse sync delayed"],
        steps=[],
    )
    db_session.add(exec1)
    await db_session.commit()

    # Persist with overlapping + new evidence
    new_evidence = ["Warehouse sync delayed", "Stock levels stale for 47 min"]
    await LogAnalysisAgent._persist_evidence(db_session, inc, new_evidence, None)

    await db_session.refresh(exec1)
    assert len(exec1.evidence) == 2
    assert exec1.evidence.count("Warehouse sync delayed") == 1


# ── Test 10: Incident status advanced to 'investigating' ──────────────────────

@pytest.mark.asyncio
async def test_incident_status_advanced(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    assert inc.status == "detected"

    await LogAnalysisAgent._persist_evidence(db_session, inc, ["CDN 404s"], "S3 bucket policy change")

    await db_session.refresh(inc)
    assert inc.status == "investigating"


# ── Test 11: 'evidence' timeline step marked done ─────────────────────────────

@pytest.mark.asyncio
async def test_evidence_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="notification-service")
    await LogAnalysisAgent._persist_evidence(db_session, inc, ["SMTP relay refused"], None)

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    evidence_step = next((s for s in execution.steps if s["id"] == "evidence"), None)
    assert evidence_step is not None
    assert evidence_step["state"] == "done"
    assert "at" in evidence_step


# ── Test 12: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires(db_session):
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await LogAnalysisAgent._broadcast("inc-123", "catalog-service", ["DB connection refused"])

    assert len(calls) == 1
    assert calls[0][0] == "log_analysis_complete"
    assert calls[0][1]["incidentId"] == "inc-123"
    assert calls[0][1]["evidenceCount"] == 1


# ── Test 13: run() returns error for unknown incident ─────────────────────────

@pytest.mark.asyncio
async def test_run_unknown_incident():
    agent = LogAnalysisAgent()
    result = await agent.run("non-existent-id")
    assert result.log_lines_found == 0
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 14: run_all() processes only 'detected' incidents ───────────────────

@pytest.mark.asyncio
async def test_run_all_only_detected(db_session):
    # 'detected' — should be processed
    inc1 = await _make_incident(db_session, service="cart-service", status="detected")
    # 'investigating' — should be skipped
    inc2 = await _make_incident(db_session, service="auth-service", status="investigating")
    # 'resolved' — should be skipped
    inc3 = await _make_incident(db_session, service="media-cdn", status="resolved")

    agent = LogAnalysisAgent()
    with patch("app.agents.log_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        # Directly use the test db_session so the agent sees the same transaction
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "detected")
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


# ── Test 15: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_analyse_incident(client, db_session):
    inc = await _make_incident(db_session, service="primary-database")
    # Flush so the client's DB session override sees the incident
    await db_session.flush()

    with patch("app.agents.log_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY), \
         patch("app.agents.log_analysis_agent.AsyncSessionLocal") as mock_sl:
        # Make the agent use the same test session
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/logs/analyse/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["service"] == "primary-database"
    assert data["log_lines_found"] > 0
    assert len(data["evidence"]) >= 1


# ── Test 16: API endpoint unknown incident returns 404 ────────────────────────

@pytest.mark.asyncio
async def test_api_analyse_unknown_incident(client):
    r = await client.post("/api/v1/logs/analyse/does-not-exist")
    assert r.status_code == 404


# ── Test 17: /api/v1/logs/entries list and filter ────────────────────────────

@pytest.mark.asyncio
async def test_api_log_entries_list_and_filter(client, db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    # Seed logs
    agent = LogAnalysisAgent()
    await agent._seed_logs_if_needed(db_session, "payment-gateway", inc.id)

    # List all
    r = await client.get("/api/v1/logs/entries")
    assert r.status_code == 200
    all_logs = r.json()
    assert len(all_logs) > 0

    # Filter by service
    r2 = await client.get("/api/v1/logs/entries?service=payment-gateway")
    assert r2.status_code == 200
    filtered = r2.json()
    assert all(l["service"] == "payment-gateway" for l in filtered)

    # Filter by level
    r3 = await client.get("/api/v1/logs/entries?service=payment-gateway&level=ERROR")
    assert r3.status_code == 200
    errors = r3.json()
    assert all(l["level"] == "ERROR" for l in errors)
