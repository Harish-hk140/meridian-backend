"""Pydantic schemas for the Monitoring Agent API."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator


# ── Request schemas ──────────────────────────────────────────────────────────

class TargetCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    url: HttpUrl
    service: str = Field(default="unknown", max_length=100)
    interval_seconds: int = Field(default=30, ge=10, le=3600)
    timeout_seconds: int = Field(default=10, ge=1, le=60)
    failure_threshold: int = Field(default=3, ge=1, le=10)

    @field_validator("url", mode="before")
    @classmethod
    def url_must_be_http_or_https(cls, v: object) -> object:
        url_str = str(v)
        if not url_str.startswith(("http://", "https://")):
            raise ValueError("URL must use http or https scheme")
        return v


class TargetUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    enabled: bool | None = None
    interval_seconds: int | None = Field(default=None, ge=10, le=3600)
    timeout_seconds: int | None = Field(default=None, ge=1, le=60)
    failure_threshold: int | None = Field(default=None, ge=1, le=10)


# ── Response schemas ─────────────────────────────────────────────────────────

class CheckOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    target_id: str
    checked_at: datetime
    status: Literal["up", "down", "timeout", "error"]
    http_status: int | None
    response_ms: float | None
    error_detail: str | None
    consecutive_failures: int


class TargetOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    url: str
    service: str
    enabled: bool
    interval_seconds: int
    timeout_seconds: int
    failure_threshold: int
    created_at: datetime
    updated_at: datetime


class TargetWithLatestCheck(TargetOut):
    latest_check: CheckOut | None = None


class MonitoringEngineHealth(BaseModel):
    running: bool
    targets_total: int
    targets_enabled: int
    checks_last_hour: int
    failures_last_hour: int
