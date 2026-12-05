"""
ORM model for simulated service log entries.

In a real deployment these would come from a log aggregator (Loki, CloudWatch,
Splunk, etc.).  For this demo, log entries are:
  - Seeded automatically from injected demo scenarios.
  - Stored in the same SQLite database.
  - Read by Agent 3 (Log Analysis Agent).

The schema intentionally mirrors what a structured logging pipeline produces.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, Enum, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.core.database import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _uuid() -> str:
    return str(uuid.uuid4())


class LogEntry(Base):
    __tablename__ = "log_entries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    # Which service produced this log line
    service: Mapped[str] = mapped_column(String(100), nullable=False, index=True)

    # Structured log level
    level: Mapped[str] = mapped_column(
        Enum("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL", name="log_level"),
        nullable=False,
        default="INFO",
    )

    # The log message text
    message: Mapped[str] = mapped_column(Text, nullable=False)

    # Optional stack trace or extended context
    trace: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Incident this log was linked to during analysis (set by Agent 3)
    incident_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("incidents.id"), nullable=True, index=True
    )

    logged_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, index=True
    )
