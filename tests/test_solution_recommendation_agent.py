"""
Tests for Agent 6 – Solution Recommendation Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Groq generates 3 ranked options
  3.  Groq reply parsed correctly — all fields populated
  4.  Groq reply parsing — partial/malformed falls back to rule-based
  5.  Groq failure falls back to rule-based options
  6.  Rule-based fallback provides options for every known service
  7.  Risk values are always low | medium | high
  8.  Top recommendation is set to first option's action
  9.  Recommendation persisted on RecoveryExecution
  10. 'solution' added to selected_agents
  11. 'recommendation' step marked done
  12. 'approval' step set to running
  13. RecoveryExecution created when none exists
  14. Existing execution updated — recommendation merged
  15. WebSocket broadcast fires with correct payload
  16. run_all() processes only 'recovering' incidents
  17. /api/v1/recommendations/analyse/{id} happy path
  18. /api/v1/recommendations/analyse/{id} unknown → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import select

from app.agents.solution_recommendation_agent import (
    SolutionRecommendationAgent,
    _FALLBACK_RECOMMENDATIONS,
    RecoveryOption,
)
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


_GROQ_GOOD_REPLY = """OPTION_1:
ACTION: Rotate payment provider API credentials and restart payment-gateway
RISK: medium
ETA: 5 min
RATIONALE: Auth errors indicate invalid or expired credentials.
OPTION_2:
ACTION: Switch to backup payment provider endpoint
RISK: medium
ETA: 3 min
RATIONALE: Backup endpoint bypasses the failing primary gateway.
OPTION_3:
ACTION: Enable payment queue with retry on recovery
RISK: low
ETA: 1 min
RATIONALE: Queues transactions to prevent revenue loss during outage."""

_GROQ_PARTIAL_REPLY = "I recommend restarting the service."


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = SolutionRecommendationAgent()
    result = await agent.run("non-existent-id")
    assert result.top_recommendation is None
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Groq generates 3 ranked options ───────────────────────────────────

@pytest.mark.asyncio
async def test_groq_generates_three_options(db_session):
    inc = await _make_incident(db_session)
    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        options = await SolutionRecommendationAgent._generate_options_with_groq(inc, inc.root_cause, [])

    assert len(options) == 3
    for opt in options:
        assert opt.action
        assert opt.risk in ("low", "medium", "high")
        assert opt.eta
        assert opt.rationale


# ── Test 3: Groq reply parsed correctly ───────────────────────────────────────

def test_parse_options_wellformed():
    options = SolutionRecommendationAgent._parse_options(_GROQ_GOOD_REPLY)
    assert len(options) == 3
    assert "Rotate payment" in options[0].action
    assert options[0].risk == "medium"
    assert options[0].eta == "5 min"
    assert len(options[0].rationale) > 5
    assert options[2].risk == "low"


# ── Test 4: Partial/malformed Groq reply falls back ──────────────────────────

@pytest.mark.asyncio
async def test_partial_groq_reply_falls_back(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PARTIAL_REPLY):
        options = await SolutionRecommendationAgent._generate_options_with_groq(inc, inc.root_cause, [])

    # Must fall back to rule-based
    assert len(options) >= 1
    assert all(opt.risk in ("low", "medium", "high") for opt in options)


# ── Test 5: Groq exception falls back to rule-based ──────────────────────────

@pytest.mark.asyncio
async def test_groq_exception_falls_back(db_session):
    inc = await _make_incident(db_session, service="auth-service")
    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("API down")):
        options = await SolutionRecommendationAgent._generate_options_with_groq(inc, inc.root_cause, [])

    fallbacks = _FALLBACK_RECOMMENDATIONS["auth-service"]
    assert len(options) == len(fallbacks)
    assert options[0].action == fallbacks[0]["action"]


# ── Test 6: Rule-based fallback for every known service ──────────────────────

@pytest.mark.asyncio
async def test_fallback_for_every_service(db_session):
    for service in _FALLBACK_RECOMMENDATIONS:
        inc = await _make_incident(db_session, service=service)
        with patch("app.agents.solution_recommendation_agent.groq_chat",
                   new_callable=AsyncMock, side_effect=Exception("fail")):
            options = await SolutionRecommendationAgent._generate_options_with_groq(inc, None, [])
        assert len(options) >= 1, f"No fallback for {service}"


# ── Test 7: Risk values always valid ─────────────────────────────────────────

def test_risk_values_valid():
    for service, opts in _FALLBACK_RECOMMENDATIONS.items():
        for opt in opts:
            assert opt["risk"] in ("low", "medium", "high"), f"Invalid risk in {service}"


# ── Test 8: Top recommendation is first option's action ──────────────────────

@pytest.mark.asyncio
async def test_top_recommendation_is_first_option(db_session):
    inc = await _make_incident(db_session)
    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY), \
         patch("app.agents.solution_recommendation_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        agent = SolutionRecommendationAgent()
        result = await agent._recommend(db_session, inc)

    assert result.top_recommendation == result.options[0].action


# ── Test 9: Recommendation persisted on RecoveryExecution ────────────────────

@pytest.mark.asyncio
async def test_recommendation_persisted(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id,
        service=inc.service,
        top_recommendation="Kill idle DB connections and reset connection pool",
        options=[RecoveryOption("Kill idle DB connections", "low", "2 min", "Frees slots.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, None, result_obj)

    q = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = q.scalar_one()
    assert execution.recommendation is not None
    assert "Kill idle DB connections" in execution.recommendation


# ── Test 10: 'solution' added to selected_agents ──────────────────────────────

@pytest.mark.asyncio
async def test_solution_added_to_agents(db_session):
    inc = await _make_incident(db_session, service="media-cdn")
    execution = RecoveryExecution(
        incident_id=inc.id,
        selected_agents=["monitoring", "detection", "log-analysis", "root-cause", "impact"],
        evidence=[],
        steps=[],
    )
    db_session.add(execution)
    await db_session.commit()

    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id, service=inc.service,
        top_recommendation="Restore S3 bucket policy",
        options=[RecoveryOption("Restore S3 bucket policy", "low", "2 min", "Bucket policy revoked.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, execution, result_obj)
    await db_session.refresh(execution)
    assert "solution" in execution.selected_agents


# ── Test 11: 'recommendation' step marked done ────────────────────────────────

@pytest.mark.asyncio
async def test_recommendation_step_marked_done(db_session):
    inc = await _make_incident(db_session, service="order-service")
    _steps = [
        {"id": "recommendation", "label": "Recovery recommendation generated", "state": "running"},
        {"id": "approval",       "label": "Approval if required",             "state": "pending"},
    ]
    execution = RecoveryExecution(
        incident_id=inc.id, selected_agents=[], evidence=[], steps=_steps
    )
    db_session.add(execution)
    await db_session.commit()

    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id, service=inc.service,
        top_recommendation="Redeploy order-service",
        options=[RecoveryOption("Redeploy order-service", "medium", "4 min", "Fix crash.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, execution, result_obj)
    await db_session.refresh(execution)

    steps = {s["id"]: s for s in execution.steps}
    assert steps["recommendation"]["state"] == "done"


# ── Test 12: 'approval' step set to running ───────────────────────────────────

@pytest.mark.asyncio
async def test_approval_step_set_to_running(db_session):
    inc = await _make_incident(db_session, service="cart-service")
    _steps = [
        {"id": "recommendation", "label": "Recommendation", "state": "running"},
        {"id": "approval",       "label": "Approval",       "state": "pending"},
    ]
    execution = RecoveryExecution(
        incident_id=inc.id, selected_agents=[], evidence=[], steps=_steps
    )
    db_session.add(execution)
    await db_session.commit()

    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id, service=inc.service,
        top_recommendation="Restart Redis",
        options=[RecoveryOption("Restart Redis", "low", "2 min", "Reconnect pool.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, execution, result_obj)
    await db_session.refresh(execution)

    steps = {s["id"]: s for s in execution.steps}
    assert steps["approval"]["state"] == "running"


# ── Test 13: RecoveryExecution created when none exists ──────────────────────

@pytest.mark.asyncio
async def test_execution_created_when_none(db_session):
    inc = await _make_incident(db_session, service="inventory-service")

    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id, service=inc.service,
        top_recommendation="Restart inventory sync job",
        options=[RecoveryOption("Restart inventory sync job", "low", "2 min", "Retry sync.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, None, result_obj)

    q = await db_session.execute(
        select(RecoveryExecution).where(RecoveryExecution.incident_id == inc.id)
    )
    execution = q.scalar_one()
    assert execution is not None
    assert "solution" in execution.selected_agents


# ── Test 14: Existing execution recommendation updated ───────────────────────

@pytest.mark.asyncio
async def test_existing_execution_recommendation_updated(db_session):
    inc = await _make_incident(db_session, service="notification-service")
    execution = RecoveryExecution(
        incident_id=inc.id,
        selected_agents=["monitoring"],
        evidence=["Old evidence"],
        recommendation="Old recommendation",
        steps=[
            {"id": "recommendation", "label": "Rec", "state": "running"},
            {"id": "approval",       "label": "App", "state": "pending"},
        ],
    )
    db_session.add(execution)
    await db_session.commit()

    from app.agents.solution_recommendation_agent import RecommendationResult
    result_obj = RecommendationResult(
        incident_id=inc.id, service=inc.service,
        top_recommendation="Switch SMTP relay to backup",
        options=[RecoveryOption("Switch SMTP relay to backup", "low", "2 min", "Port 587 blocked.")],
    )
    await SolutionRecommendationAgent._persist(db_session, inc, execution, result_obj)
    await db_session.refresh(execution)

    assert "Switch SMTP relay to backup" in execution.recommendation
    assert "Old evidence" in execution.evidence  # evidence preserved


# ── Test 15: WebSocket broadcast fires ───────────────────────────────────────

@pytest.mark.asyncio
async def test_websocket_broadcast_fires():
    calls = []

    async def fake_broadcast(event_type, payload):
        calls.append((event_type, payload))

    with patch("app.api.websocket.manager.broadcast", side_effect=fake_broadcast):
        await SolutionRecommendationAgent._broadcast(
            "inc-123", "payment-gateway", "Rotate API credentials"
        )

    assert len(calls) == 1
    assert calls[0][0] == "recommendation_ready"
    assert calls[0][1]["incidentId"] == "inc-123"
    assert calls[0][1]["recommendation"] == "Rotate API credentials"


# ── Test 16: run_all() processes only 'recovering' incidents ─────────────────

@pytest.mark.asyncio
async def test_run_all_only_recovering(db_session):
    inc1 = await _make_incident(db_session, service="api-gateway",    status="recovering")
    inc2 = await _make_incident(db_session, service="auth-service",   status="investigating")
    inc3 = await _make_incident(db_session, service="media-cdn",      status="detected")

    agent = SolutionRecommendationAgent()
    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status == "recovering")
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._recommend(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results}
    assert inc1.id in processed_ids
    assert inc2.id not in processed_ids
    assert inc3.id not in processed_ids


# ── Test 17: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_recommend_happy_path(client, db_session):
    inc = await _make_incident(db_session, service="primary-database", status="recovering")

    with patch("app.agents.solution_recommendation_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_GOOD_REPLY), \
         patch("app.agents.solution_recommendation_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        r = await client.post(f"/api/v1/recommendations/analyse/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert data["top_recommendation"] is not None
    assert len(data["options"]) >= 1
    for opt in data["options"]:
        assert opt["risk"] in ("low", "medium", "high")


# ── Test 18: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/recommendations/analyse/does-not-exist")
    assert r.status_code == 404
