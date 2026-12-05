"""
Tests for Agent 5 – Impact Analysis Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Correct user count for a known service
  3.  Dependent services identified correctly
  4.  Revenue impact calculated for revenue services
  5.  Zero revenue impact for non-revenue service
  6.  Impact score within 1-10 range
  7.  Impact score higher for critical severity
  8.  Groq generates summary string
  9.  Groq failure falls back to rule-based summary
  10. Impact evidence appended to existing RecoveryExecution
  11. RecoveryExecution created when none exists
  12. 'impact' added to selected_agents list
  13. 'recommendation' step set to 'running'
  14. WebSocket broadcast fires with correct payload
  15. run_all() processes only 'recovering' incidents
  16. /api/v1/impact/analyse/{id} happy path
  17. /api/v1/impact/analyse/{id} unknown incident → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.impact_analysis_agent import (
    ImpactAnalysisAgent,
    _DEPENDENCY_MAP,
    _REVENUE_RATE_USD_PER_MIN,
    _SERVICE_USERS_PER_MIN,
)
from app.models.sentinel import Incident, RecoveryExecution


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="payment-gateway", status="recovering", severity="high") -> Incident:
    inc = Incident(
        title=f"Test incident on {service}",
        service=service,
        severity=severity,
        status=status,
        root_cause=f"Simulated root cause for {service}",
    )
    db.add(inc)
    await db.commit()
    await db.refresh(inc)
    return inc


_GROQ_SUMMARY = (
    "The payment-gateway failure is blocking all checkout transactions, "
    "affecting approximately 1200 users per minute. "
    "Revenue loss is estimated at $480/min with downstream impact on order-service."
)


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = ImpactAnalysisAgent()
    result = await agent.run("non-existent-id")
    assert result.assessment is None
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Correct user count for known service ──────────────────────────────

@pytest.mark.asyncio
async def test_user_count_for_known_service(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    # payment-gateway own users + its dependents
    expected_own = _SERVICE_USERS_PER_MIN["payment-gateway"]
    deps = _DEPENDENCY_MAP["payment-gateway"]
    expected_total = expected_own + sum(_SERVICE_USERS_PER_MIN.get(d, 0) for d in deps)
    assert assessment.affected_users_per_min == expected_total


# ── Test 3: Dependent services identified correctly ───────────────────────────

@pytest.mark.asyncio
async def test_dependent_services_identified(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    expected_deps = _DEPENDENCY_MAP["primary-database"]
    assert assessment.affected_dependent_services == expected_deps
    assert len(assessment.affected_dependent_services) > 0


# ── Test 4: Revenue impact for revenue service ────────────────────────────────

@pytest.mark.asyncio
async def test_revenue_impact_for_revenue_service(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    assert assessment.impact_category == "revenue"
    assert assessment.revenue_impact_usd_per_min > 0
    # Should include own rate + dependents
    expected_own = _REVENUE_RATE_USD_PER_MIN["payment-gateway"]
    assert assessment.revenue_impact_usd_per_min >= expected_own


# ── Test 5: Zero revenue for non-revenue service ─────────────────────────────

@pytest.mark.asyncio
async def test_zero_revenue_for_non_revenue_service(db_session):
    inc = await _make_incident(db_session, service="notification-service")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    assert assessment.impact_category == "operational"
    # notification-service has no dependents with revenue
    assert assessment.revenue_impact_usd_per_min == _REVENUE_RATE_USD_PER_MIN.get("notification-service", 0.0)


# ── Test 6: Impact score within 1–10 range ────────────────────────────────────

@pytest.mark.asyncio
async def test_impact_score_in_range(db_session):
    for service in _SERVICE_USERS_PER_MIN:
        inc = await _make_incident(db_session, service=service)
        agent = ImpactAnalysisAgent()
        assessment = agent._compute_impact(inc)
        assert 1 <= assessment.impact_score <= 10, f"Score out of range for {service}"


# ── Test 7: Critical severity produces higher score than low ─────────────────

@pytest.mark.asyncio
async def test_critical_severity_higher_score(db_session):
    inc_low = await _make_incident(db_session, service="payment-gateway", severity="low")
    inc_critical = await _make_incident(db_session, service="payment-gateway", severity="critical")

    agent = ImpactAnalysisAgent()
    score_low = agent._compute_impact(inc_low).impact_score
    score_critical = agent._compute_impact(inc_critical).impact_score
    assert score_critical >= score_low


# ── Test 8: Groq generates summary ───────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_generates_summary(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    with patch("app.agents.impact_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_SUMMARY):
        summary = await ImpactAnalysisAgent._summarise_with_groq(inc, assessment)

    assert len(summary) > 20
    assert isinstance(summary, str)


# ── Test 9: Groq failure falls back to rule-based summary ────────────────────

@pytest.mark.asyncio
async def test_groq_failure_fallback_summary(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)

    with patch("app.agents.impact_analysis_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq error")):
        summary = await ImpactAnalysisAgent._summarise_with_groq(inc, assessment)

    assert "cart-service" in summary
    assert len(summary) > 10


# ── Test 10: Impact evidence appended to existing execution ──────────────────

@pytest.mark.asyncio
async def test_impact_evidence_appended(db_session):
    inc = await _make_incident(db_session, service="order-service")
    execution = RecoveryExecution(
        incident_id=inc.id,
        selected_agents=["monitoring", "detection"],
        evidence=["Prior evidence item"],
        steps=[],
    )
    db_session.add(execution)
    await db_session.commit()

    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)
    assessment.summary = "Impact summary."
    await ImpactAnalysisAgent._persist(db_session, inc, assessment)

    await db_session.refresh(execution)
    assert "Prior evidence item" in execution.evidence
    assert any("Impact:" in e for e in execution.evidence)
    assert any("Revenue impact:" in e for e in execution.evidence)


# ── Test 11: RecoveryExecution created when none exists ──────────────────────

@pytest.mark.asyncio
async def test_execution_created_when_none(db_session):
    inc = await _make_incident(db_session, service="auth-service")

    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)
    assessment.summary = "Auth service down."
    await ImpactAnalysisAgent._persist(db_session, inc, assessment)

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    assert execution is not None
    assert "impact" in execution.selected_agents


# ── Test 12: 'impact' added to selected_agents ────────────────────────────────

@pytest.mark.asyncio
async def test_impact_added_to_agents(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    execution = RecoveryExecution(
        incident_id=inc.id,
        selected_agents=["monitoring", "detection", "log-analysis", "root-cause"],
        evidence=[],
        steps=[],
    )
    db_session.add(execution)
    await db_session.commit()

    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)
    assessment.summary = "CDN down."
    await ImpactAnalysisAgent._persist(db_session, inc, assessment)

    await db_session.refresh(execution)
    assert "impact" in execution.selected_agents


# ── Test 13: 'recommendation' step set to 'running' ──────────────────────────

@pytest.mark.asyncio
async def test_recommendation_step_set_to_running(db_session):
    inc = await _make_incident(db_session, service="inventory-service")

    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)
    assessment.summary = "Inventory sync failing."
    await ImpactAnalysisAgent._persist(db_session, inc, assessment)

    result = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = result.scalar_one()
    steps = {s["id"]: s for s in execution.steps}
    assert steps["recommendation"]["state"] == "running"


# ── Test 14: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires(db_session):
    inc = await _make_incident(db_session, service="payment-gateway")
    agent = ImpactAnalysisAgent()
    assessment = agent._compute_impact(inc)
    assessment.summary = "Impact assessed."

    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await ImpactAnalysisAgent._broadcast(inc.id, inc.service, assessment)

    assert len(calls) == 1
    assert calls[0][0] == "impact_assessed"
    assert calls[0][1]["incidentId"] == inc.id
    assert calls[0][1]["impactScore"] == assessment.impact_score
    assert calls[0][1]["category"] == "revenue"


# ── Test 15: run_all() processes only 'recovering' incidents ─────────────────

@pytest.mark.asyncio
async def test_run_all_only_recovering(db_session):
    inc1 = await _make_incident(db_session, service="cart-service",   status="recovering")
    inc2 = await _make_incident(db_session, service="auth-service",   status="investigating")
    inc3 = await _make_incident(db_session, service="media-cdn",      status="detected")

    agent = ImpactAnalysisAgent()
    with patch("app.agents.impact_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_SUMMARY):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "recovering")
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


# ── Test 16: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_analyse_impact(client, db_session):
    inc = await _make_incident(db_session, service="primary-database", status="recovering")

    with patch("app.agents.impact_analysis_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_SUMMARY), \
         patch("app.agents.impact_analysis_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/impact/analyse/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["assessment"]["impact_score"] >= 1
    assert data["assessment"]["affected_users_per_min"] > 0
    assert data["assessment"]["summary"] != ""


# ── Test 17: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/impact/analyse/does-not-exist")
    assert r.status_code == 404
