"""
ORM models for the Monitoring Agent.

MonitoringTarget  – a registered URL that the agent polls.
MonitoringCheck   – one recorded probe result for a target.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, Enum, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.core.database import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _uuid() -> str:
    return str(uuid.uuid4())


class MonitoringTarget(Base):
    __tablename__ = "monitoring_targets"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    url: Mapped[str] = mapped_column(String(2048), nullable=False, unique=True)
    # service name used by the Sentinel frontend (matches ScenarioId service field)
    service: Mapped[str] = mapped_column(String(100), nullable=False, default="unknown")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    interval_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=30)
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=10)
    # consecutive failures before raising an incident
    failure_threshold: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, onupdate=_now)

    checks: Mapped[list["MonitoringCheck"]] = relationship(
        "MonitoringCheck", back_populates="target",
        cascade="all, delete-orphan",
        order_by="MonitoringCheck.checked_at.desc()",
    )


class MonitoringCheck(Base):
    __tablename__ = "monitoring_checks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    target_id: Mapped[str] = mapped_column(String(36), ForeignKey("monitoring_targets.id"), nullable=False, index=True)
    checked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, index=True)

    # Result
    status: Mapped[str] = mapped_column(
        Enum("up", "down", "timeout", "error", name="check_status"),
        nullable=False,
    )
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    response_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    target: Mapped["MonitoringTarget"] = relationship("MonitoringTarget", back_populates="checks")
