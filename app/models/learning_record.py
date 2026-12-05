"""
ORM model for incident learning records produced by Agent 9.

Each resolved or escalated incident produces one LearningRecord that captures
what worked, what failed, and what should be done differently next time.
These records feed back into future agent decisions (Agent 10 reads them).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _uuid() -> str:
    return str(uuid.uuid4())


class LearningRecord(Base):
    __tablename__ = "learning_records"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)

    # Source incident
    incident_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("incidents.id"), nullable=False, unique=True, index=True
    )
    service: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    incident_title: Mapped[str] = mapped_column(String(255), nullable=False)
    severity: Mapped[str] = mapped_column(String(20), nullable=False)
    outcome: Mapped[str] = mapped_column(String(20), nullable=False)  # resolved | escalated

    # What was learned
    root_cause_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    action_that_worked: Mapped[str | None] = mapped_column(Text, nullable=True)
    action_that_failed: Mapped[str | None] = mapped_column(Text, nullable=True)
    recommendation_for_next_time: Mapped[str | None] = mapped_column(Text, nullable=True)
    groq_insight: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Metrics
    time_to_detect_min: Mapped[float | None] = mapped_column(Float, nullable=True)
    time_to_resolve_min: Mapped[float | None] = mapped_column(Float, nullable=True)

    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, index=True
    )
