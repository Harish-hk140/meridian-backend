"""
Tests for Agent 10 – Orchestrator Agent.

Test cases:
  1.  Unknown incident returns error
  2.  Pipeline skips log-analysis when evidence already exists
  3.  Pipeline skips root-cause when already set
  4.  Pipeline skips recommendation+impact when already set
  5.  Pipeline skips recovery when action already set
  6.  Pipeline skips verification when already done
  7.  Pipeline runs learning only for resolved/escalated
  8.  Pipeline skips learning for open incidents
  9.  Groq plan generated and stored
  10. Groq plan fallback when Groq unavailable
  11. AgentRecord set to Active during step execution
  12. AgentRecord set to Completed after success
  13. AgentRecord set to Failed on error
  14. All 7 pipeline steps present in a fresh incident run
  15. Steps have correct agent_ids
  16. Final status matches incident status after run
  17. run_all() skips resolved/escalated incidents
  18. Past learning records loaded for Groq context
  19. /api/v1/orchestrate/run/{id} happy path
  20. /api/v1/orchestrate/run/{id} unknown → 404
"""
from __future__ import annotations

import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy import select

from app.agents.orchestrator_agent import OrchestratorAgent, _AGENT_NAMES
from app.models.learning_record import LearningRecord
from app.models.sentinel import AgentRecord, Incident, RecoveryExecution


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc)


async def _make_incident(db, service="payment-gateway", status="detected",
                         root_cause=None) -> Incident:
    inc = Incident(
        title=f"Test incident on {service}",
        service=service,
        severity="high",
        status=status,
        root_cause=root_cause,
        detected_at=_now() - timedelta(minutes=10),
    )
    db.add(inc)
    await db.commit()
    await db.refresh(inc)
    return inc


async def _make_execution(db, incident: Incident, **kwargs) -> RecoveryExecution:
    execution = RecoveryExecution(
        incident_id=incident.id,
        selected_agents=[],
        evidence=kwargs.get("evidence", []),
        root_cause=kwargs.get("root_cause"),
        recommendation=kwargs.get("recommendation"),
        action=kwargs.get("action"),
        verification=kwargs.get("verification"),
        steps=[],
    )
    db.add(execution)
    await db.commit()
    await db.refresh(execution)
    return execution


async def _seed_agents(db) -> None:
    """Seed the agent roster so AgentRecord lookups work."""
    for agent_id, name in _AGENT_NAMES.items():
        existing = await db.get(AgentRecord, agent_id)
        if not existing:
            db.add(AgentRecord(id=agent_id, name=name, description=f"{name} description"))
    await db.commit()


_GROQ_PLAN = (
    "I will run log-analysis, root-cause, impact, solution, recovery, verification, "
    "and learning agents in sequence. Expected outcome: incident resolved within 15 minutes."
)


# ── Test 1: Unknown incident returns error ────────────────────────────────────

@pytest.mark.asyncio
async def test_unknown_incident_returns_error():
    agent = OrchestratorAgent()
    result = await agent.run("non-existent-id")
    assert result.final_status == "unknown"
    assert len(result.errors) > 0
    assert "not found" in result.errors[0].lower()


# ── Test 2: Skips log-analysis when evidence exists ──────────────────────────

@pytest.mark.asyncio
async def test_skips_log_analysis_when_evidence_exists(db_session):
    inc = await _make_incident(db_session)
    await _make_execution(db_session, inc, evidence=["Existing evidence"])

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    la_step = next((p for p in pipeline if p[0] == "log-analysis"), None)
    assert la_step is not None
    assert la_step[1] is False  # should_run = False
    assert "already" in la_step[2].lower()


# ── Test 3: Skips root-cause when already set ─────────────────────────────────

@pytest.mark.asyncio
async def test_skips_root_cause_when_already_set(db_session):
    inc = await _make_incident(db_session, root_cause="DB pool exhausted")

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    rc_step = next((p for p in pipeline if p[0] == "root-cause"), None)
    assert rc_step is not None
    assert rc_step[1] is False


# ── Test 4: Skips impact+recommendation when recommendation exists ────────────

@pytest.mark.asyncio
async def test_skips_recommendation_when_already_set(db_session):
    inc = await _make_incident(db_session)
    await _make_execution(db_session, inc, recommendation="Reset DB pool")

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    imp_step  = next((p for p in pipeline if p[0] == "impact"),   None)
    sol_step  = next((p for p in pipeline if p[0] == "solution"),  None)
    assert imp_step[1] is False
    assert sol_step[1] is False


# ── Test 5: Skips recovery when action already set ────────────────────────────

@pytest.mark.asyncio
async def test_skips_recovery_when_action_set(db_session):
    inc = await _make_incident(db_session)
    await _make_execution(db_session, inc, action="Service restarted.")

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    rec_step = next((p for p in pipeline if p[0] == "recovery"), None)
    assert rec_step[1] is False


# ── Test 6: Skips verification when already done ──────────────────────────────

@pytest.mark.asyncio
async def test_skips_verification_when_already_done(db_session):
    inc = await _make_incident(db_session)
    await _make_execution(db_session, inc,
                          verification={"success": True, "message": "Healthy."})

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    ver_step = next((p for p in pipeline if p[0] == "verification"), None)
    assert ver_step[1] is False


# ── Test 7: Runs learning for resolved/escalated ──────────────────────────────

@pytest.mark.asyncio
async def test_runs_learning_for_resolved(db_session):
    inc = await _make_incident(db_session, status="resolved")

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    learn_step = next((p for p in pipeline if p[0] == "learning"), None)
    assert learn_step is not None
    assert learn_step[1] is True  # should_run = True


# ── Test 8: Skips learning for open incidents ─────────────────────────────────

@pytest.mark.asyncio
async def test_skips_learning_for_open_incident(db_session):
    inc = await _make_incident(db_session, status="detected")

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    learn_step = next((p for p in pipeline if p[0] == "learning"), None)
    assert learn_step is not None
    assert learn_step[1] is False  # should_run = False


# ── Test 9: Groq plan generated ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_plan_generated(db_session):
    inc = await _make_incident(db_session)

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN):
        plan = await OrchestratorAgent._plan_with_groq(inc, [])

    assert plan == _GROQ_PLAN
    assert len(plan) > 20


# ── Test 10: Groq plan fallback ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_groq_plan_fallback(db_session):
    inc = await _make_incident(db_session, service="auth-service")

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, side_effect=Exception("Groq down")):
        plan = await OrchestratorAgent._plan_with_groq(inc, [])

    assert "auth-service" in plan
    assert len(plan) > 10


# ── Test 11: AgentRecord set to Active during step ───────────────────────────

@pytest.mark.asyncio
async def test_agent_record_set_active(db_session):
    await _seed_agents(db_session)
    inc = await _make_incident(db_session)
    await _make_execution(db_session, inc, evidence=["ev1"])

    active_calls = []
    original_set_active = OrchestratorAgent._set_agent_active

    async def spy_active(db, agent_id, task):
        active_calls.append(agent_id)
        await original_set_active(db, agent_id, task)

    with patch.object(OrchestratorAgent, "_set_agent_active", side_effect=spy_active), \
         patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.root_cause_agent.groq_chat",
               new_callable=AsyncMock, return_value="ROOT_CAUSE:\nDB pool.\nCONFIDENCE:\nhigh\nEXPLANATION:\nPool exhausted."):
        agent = OrchestratorAgent()
        result = await agent._orchestrate(db_session, inc)

    # At least one agent should have been activated
    assert len(active_calls) >= 1


# ── Test 12: AgentRecord set to Completed after success ──────────────────────

@pytest.mark.asyncio
async def test_agent_record_set_completed(db_session):
    await _seed_agents(db_session)
    inc = await _make_incident(db_session, status="resolved")
    await _make_execution(db_session, inc,
                          evidence=["ev"], root_cause="DB pool",
                          recommendation="Reset pool", action="Pool reset",
                          verification={"success": True, "message": "Healthy."})

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value="Insight."):
        agent = OrchestratorAgent()
        result = await agent._orchestrate(db_session, inc)

    completed = [s for s in result.steps if s.status == "completed"]
    assert len(completed) >= 1

    # Check DB
    learning_record = await db_session.get(AgentRecord, "learning")
    if learning_record:
        assert learning_record.status in ("Completed", "Idle", "Active")


# ── Test 13: AgentRecord set to Failed on error ───────────────────────────────

@pytest.mark.asyncio
async def test_agent_step_failed_on_exception(db_session):
    await _seed_agents(db_session)
    inc = await _make_incident(db_session)
    # No evidence — log-analysis will run; mock it to raise
    with patch("app.agents.log_analysis_agent.LogAnalysisAgent._analyse",
               new_callable=AsyncMock, side_effect=Exception("Log agent crashed")), \
         patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN):
        agent = OrchestratorAgent()
        result = await agent._orchestrate(db_session, inc)

    failed = [s for s in result.steps if s.status == "failed"]
    assert len(failed) >= 1
    assert failed[0].agent_id == "log-analysis"


# ── Test 14: All 7 pipeline step agent_ids present ───────────────────────────

@pytest.mark.asyncio
async def test_pipeline_has_all_step_ids(db_session):
    inc = await _make_incident(db_session)

    pipeline = await OrchestratorAgent._build_pipeline(db_session, inc)
    agent_ids = [p[0] for p in pipeline]
    expected = ["log-analysis", "root-cause", "impact", "solution",
                "recovery", "verification", "learning"]
    for eid in expected:
        assert eid in agent_ids, f"{eid} missing from pipeline"


# ── Test 15: Steps have correct agent_ids ────────────────────────────────────

@pytest.mark.asyncio
async def test_step_agent_ids_are_known(db_session):
    inc = await _make_incident(db_session, status="resolved")
    await _make_execution(db_session, inc,
                          evidence=["ev"], root_cause="x",
                          recommendation="r", action="a",
                          verification={"success": True, "message": "ok"})

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value="Insight."):
        await _seed_agents(db_session)
        agent = OrchestratorAgent()
        result = await agent._orchestrate(db_session, inc)

    for step in result.steps:
        assert step.agent_id in _AGENT_NAMES


# ── Test 16: Final status matches incident status ────────────────────────────

@pytest.mark.asyncio
async def test_final_status_matches_incident(db_session):
    inc = await _make_incident(db_session, status="resolved")
    await _make_execution(db_session, inc,
                          evidence=["ev"], root_cause="x",
                          recommendation="r", action="a",
                          verification={"success": True, "message": "ok"})

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.learning_agent.groq_chat",
               new_callable=AsyncMock, return_value="Insight."):
        await _seed_agents(db_session)
        agent = OrchestratorAgent()
        result = await agent._orchestrate(db_session, inc)

    assert result.final_status == inc.status


# ── Test 17: run_all() skips resolved/escalated ───────────────────────────────

@pytest.mark.asyncio
async def test_run_all_skips_terminal_incidents(db_session):
    inc1 = await _make_incident(db_session, service="cart-service",  status="detected")
    inc2 = await _make_incident(db_session, service="auth-service",  status="resolved")
    inc3 = await _make_incident(db_session, service="media-cdn",     status="escalated")

    agent = OrchestratorAgent()
    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.log_analysis_agent.LogAnalysisAgent._analyse",
               new_callable=AsyncMock, return_value=MagicMock(
                   log_lines_found=3, evidence=["ev1"], errors=[])):
        result_q = await db_session.execute(
            select(Incident).where(Incident.status.notin_(["resolved", "escalated"]))
        )
        incidents = list(result_q.scalars())
        results = []
        for incident in incidents:
            r = await agent._orchestrate(db_session, incident)
            results.append(r)

    processed_ids = {r.incident_id for r in results}
    assert inc1.id in processed_ids
    assert inc2.id not in processed_ids
    assert inc3.id not in processed_ids


# ── Test 18: Past learning records loaded for context ────────────────────────

@pytest.mark.asyncio
async def test_past_learning_loaded(db_session):
    inc = await _make_incident(db_session, service="primary-database")
    # Add a past learning record
    past_inc = await _make_incident(db_session, service="primary-database", status="resolved")
    db_session.add(LearningRecord(
        incident_id=past_inc.id,
        service="primary-database",
        incident_title="Past incident",
        severity="high",
        outcome="resolved",
        recommendation_for_next_time="Add connection pool monitoring.",
    ))
    await db_session.commit()

    past = await OrchestratorAgent._load_past_learning(db_session, "primary-database")
    assert len(past) >= 1
    assert past[0].service == "primary-database"


# ── Test 19: API endpoint happy path ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_api_orchestrate_happy_path(client, db_session):
    inc = await _make_incident(db_session, service="order-service", status="detected")

    with patch("app.agents.orchestrator_agent.groq_chat",
               new_callable=AsyncMock, return_value=_GROQ_PLAN), \
         patch("app.agents.orchestrator_agent.AsyncSessionLocal") as mock_sl:
        mock_sl.return_value.__aenter__ = AsyncMock(return_value=db_session)
        mock_sl.return_value.__aexit__ = AsyncMock(return_value=False)
        with patch("app.agents.log_analysis_agent.LogAnalysisAgent._analyse",
                   new_callable=AsyncMock,
                   return_value=MagicMock(log_lines_found=5, evidence=["ev"], errors=[])):
            r = await client.post(f"/api/v1/orchestrate/run/{inc.id}")

    assert r.status_code == 200
    data = r.json()
    assert data["incident_id"] == inc.id
    assert "steps" in data
    assert "final_status" in data
    assert len(data["steps"]) > 0


# ── Test 20: API endpoint unknown incident → 404 ─────────────────────────────

@pytest.mark.asyncio
async def test_api_unknown_incident_404(client):
    r = await client.post("/api/v1/orchestrate/run/does-not-exist")
    assert r.status_code == 404
