"""
Pydantic schemas matching the TypeScript types in src/lib/sentinel/types.ts.
Field names use camelCase to match the frontend contract.
"""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


HealthState = Literal["healthy", "degraded", "down", "unknown"]
AgentStatus = Literal["Idle", "Active", "Completed", "Failed"]
IncidentStatus = Literal["detected", "investigating", "recovering", "verifying", "resolved", "escalated"]
IncidentSeverity = Literal["low", "medium", "high", "critical"]


class ServiceHealth(BaseModel):
    name: str
    status: HealthState
    latencyMs: float | None
    uptimePct: float | None


class HealthSummary(BaseModel):
    status: HealthState
    apiAvailabilityPct: float
    avgResponseMs: float
    errorRatePct: float
    cpuPct: float
    memoryPct: float
    activeIncidents: int
    services: list[ServiceHealth]


class MetricPoint(BaseModel):
    time: str
    responseMs: float
    errorRate: float
    cpu: float
    memory: float
    incidents: int


class IncidentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    title: str
    service: str
    severity: IncidentSeverity
    status: IncidentStatus
    detectedAt: datetime
    resolvedAt: datetime | None = None
    rootCause: str | None = None


class AgentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    description: str
    status: AgentStatus
    currentTask: str | None = None
    durationMs: int | None = None
    lastActivity: datetime | None = None


TimelineStepId = Literal[
    "detected", "evidence", "investigation", "agents",
    "recommendation", "approval", "action", "verification", "outcome"
]
TimelineStepState = Literal["pending", "running", "done", "failed", "skipped"]


class TimelineStep(BaseModel):
    id: TimelineStepId
    label: str
    state: TimelineStepState
    at: datetime | None = None
    detail: str | None = None


class VerificationResult(BaseModel):
    success: bool
    message: str


class RecoveryExecutionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    incidentId: str
    selectedAgents: list[str]
    evidence: list[str]
    rootCause: str | None
    recommendation: str | None
    action: str | None
    verification: VerificationResult | None
    steps: list[TimelineStep]
    startedAt: datetime


class ChatRequest(BaseModel):
    message: str
    # Optional list of active demo fault IDs from the frontend localStorage.
    # Allows the backend to give context-aware answers even when the scenario
    # has only been injected locally and not via /api/demo/scenarios/{id}/inject.
    activeFaults: list[str] = []


class ChatReply(BaseModel):
    message: str
    incidentId: str | None = None


class ScenarioActionResponse(BaseModel):
    scenario_id: str
    injected: bool
    message: str
