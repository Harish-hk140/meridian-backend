"""Pydantic schemas for the Log Analysis Agent API."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class LogEntryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    service: str
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    message: str
    trace: str | None
    incident_id: str | None
    logged_at: datetime


class LogAnalysisRunOut(BaseModel):
    incident_id: str
    service: str
    log_lines_found: int
    evidence: list[str]
    preliminary_root_cause: str | None
    errors: list[str]
    ran_at: datetime


class LogAnalysisAllOut(BaseModel):
    results: list[LogAnalysisRunOut]
    total_incidents_analysed: int
