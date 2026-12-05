"""
Agent 2 – Detection Agent

Responsibilities:
  - Read recent MonitoringCheck results produced by Agent 1.
  - Apply rule-based anomaly detection (consecutive failures, latency spikes,
    HTTP error rates) to decide whether an incident should be opened.
  - Use Groq to classify severity and generate a human-readable incident title.
  - Persist new Incident records (never duplicates an open incident for the
    same service).
  - Broadcast an `incident_detected` WebSocket event so the frontend updates
    in real time.

What it does NOT do:
  - It does not investigate root cause (Agent 4).
  - It does not execute recovery (Agent 7).
  - It does not modify MonitoringCheck rows — read-only on Agent 1's data.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal
from app.core.groq_client import groq_chat
from app.models.monitoring import MonitoringCheck, MonitoringTarget
from app.models.sentinel import Incident

logger = logging.getLogger(__name__)

# ── Anomaly thresholds ────────────────────────────────────────────────────────

# Open an incident after this many consecutive non-"up" checks on one target
CONSECUTIVE_FAILURE_THRESHOLD = 3

# Open a latency incident when avg response_ms in the last window exceeds this
LATENCY_THRESHOLD_MS = 2500.0

# Look-back window for latency and error-rate calculations
LOOKBACK_MINUTES = 10

# Error rate: open incident if more than this fraction of recent checks failed
ERROR_RATE_THRESHOLD = 0.5   # 50 %


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class AnomalySignal:
    """Evidence of a detected anomaly on one service."""
    service: str
    target_name: str
    target_id: str
    reason: str                       # human-readable description
    anomaly_type: str                 # "consecutive_failure" | "latency" | "error_rate"
    consecutive_failures: int = 0
    avg_latency_ms: float | None = None
    error_rate: float | None = None
    latest_http_status: int | None = None
    latest_error_detail: str | None = None


@dataclass
class DetectionResult:
    """Summary returned by one Detection Agent run."""
    signals_found: list[AnomalySignal] = field(default_factory=list)
    incidents_opened: list[str] = field(default_factory=list)   # incident IDs
    incidents_skipped: list[str] = field(default_factory=list)  # service names already open
    errors: list[str] = field(default_factory=list)
    ran_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ── Agent ─────────────────────────────────────────────────────────────────────

class DetectionAgent:
    """
    Stateless agent.  Call run() for a full detection pass over all enabled
    monitoring targets.
    """

    # ── Public entry point ───────────────────────────────────────────────────

    async def run(self) -> DetectionResult:
        result = DetectionResult()
        async with AsyncSessionLocal() as db:
            signals = await self._detect_anomalies(db)
            result.signals_found = signals

            for signal in signals:
                try:
                    incident_id = await self._open_incident_if_new(db, signal)
                    if incident_id:
                        result.incidents_opened.append(incident_id)
                        await self._broadcast_incident(incident_id, signal)
                    else:
                        result.incidents_skipped.append(signal.service)
                except Exception as exc:
                    msg = f"Error opening incident for {signal.service}: {exc}"
                    logger.error(msg)
                    result.errors.append(msg)

        return result

    # ── Anomaly detection ────────────────────────────────────────────────────

    async def _detect_anomalies(self, db: AsyncSession) -> list[AnomalySignal]:
        """Scan all enabled targets for anomaly signals."""
        targets_result = await db.execute(
            select(MonitoringTarget).where(MonitoringTarget.enabled == True)  # noqa: E712
        )
        targets = list(targets_result.scalars())

        signals: list[AnomalySignal] = []
        for target in targets:
            signal = await self._analyse_target(db, target)
            if signal:
                signals.append(signal)
        return signals

    async def _analyse_target(
        self, db: AsyncSession, target: MonitoringTarget
    ) -> AnomalySignal | None:
        """Return an AnomalySignal if the target is behaving anomalously, else None."""
        since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)

        result = await db.execute(
            select(MonitoringCheck)
            .where(
                MonitoringCheck.target_id == target.id,
                MonitoringCheck.checked_at >= since,
            )
            .order_by(MonitoringCheck.checked_at.desc())
        )
        recent_checks = list(result.scalars())

        if not recent_checks:
            return None

        latest = recent_checks[0]

        # 1. Consecutive failure rule
        if latest.consecutive_failures >= CONSECUTIVE_FAILURE_THRESHOLD:
            return AnomalySignal(
                service=target.service,
                target_name=target.name,
                target_id=target.id,
                reason=(
                    f"{latest.consecutive_failures} consecutive failures on {target.name}. "
                    f"Last status: {latest.status} "
                    f"(HTTP {latest.http_status}). "
                    f"Error: {latest.error_detail or 'none'}."
                ),
                anomaly_type="consecutive_failure",
                consecutive_failures=latest.consecutive_failures,
                latest_http_status=latest.http_status,
                latest_error_detail=latest.error_detail,
            )

        # 2. Latency spike rule (only on successful responses)
        latency_checks = [c for c in recent_checks if c.response_ms is not None and c.status == "up"]
        if len(latency_checks) >= 3:
            avg_ms = sum(c.response_ms for c in latency_checks) / len(latency_checks)  # type: ignore[misc]
            if avg_ms > LATENCY_THRESHOLD_MS:
                return AnomalySignal(
                    service=target.service,
                    target_name=target.name,
                    target_id=target.id,
                    reason=(
                        f"High latency on {target.name}: "
                        f"avg {avg_ms:.0f} ms over last {len(latency_checks)} checks "
                        f"(threshold {LATENCY_THRESHOLD_MS:.0f} ms)."
                    ),
                    anomaly_type="latency",
                    avg_latency_ms=avg_ms,
                )

        # 3. Error-rate rule
        if len(recent_checks) >= 4:
            failed = sum(1 for c in recent_checks if c.status != "up")
            rate = failed / len(recent_checks)
            if rate >= ERROR_RATE_THRESHOLD:
                return AnomalySignal(
                    service=target.service,
                    target_name=target.name,
                    target_id=target.id,
                    reason=(
                        f"High error rate on {target.name}: "
                        f"{failed}/{len(recent_checks)} checks failed "
                        f"({rate * 100:.0f}%) in the last {LOOKBACK_MINUTES} min."
                    ),
                    anomaly_type="error_rate",
                    error_rate=rate,
                    latest_http_status=latest.http_status,
                    latest_error_detail=latest.error_detail,
                )

        return None

    # ── Incident creation ────────────────────────────────────────────────────

    async def _open_incident_if_new(
        self, db: AsyncSession, signal: AnomalySignal
    ) -> str | None:
        """
        Open a new Incident for signal.service if no open incident already
        exists for that service.  Returns the new incident ID, or None.
        """
        # Check for an already-open incident on this service
        existing = await db.scalar(
            select(Incident).where(
                Incident.service == signal.service,
                Incident.status.notin_(["resolved", "escalated"]),
            )
        )
        if existing:
            logger.debug(
                "Incident already open for %s (%s) — skipping.", signal.service, existing.id
            )
            return None

        # Ask Groq to classify severity and produce a title
        title, severity = await self._classify_with_groq(signal)

        incident = Incident(
            title=title,
            service=signal.service,
            severity=severity,
            status="detected",
        )
        db.add(incident)
        await db.commit()
        await db.refresh(incident)

        logger.warning(
            "Incident opened: [%s] %s — %s (service=%s)",
            severity.upper(), title, incident.id, signal.service,
        )
        return incident.id

    # ── Groq classification ──────────────────────────────────────────────────

    async def _classify_with_groq(
        self, signal: AnomalySignal
    ) -> tuple[str, str]:
        """
        Ask Groq to produce:
          - A concise incident title (≤ 10 words)
          - A severity level: low | medium | high | critical

        Falls back to rule-based defaults if Groq is unavailable.
        """
        prompt = f"""You are an SRE incident classifier for an e-commerce platform.
An anomaly was detected on the '{signal.service}' service.

Anomaly details:
{signal.reason}

Reply with EXACTLY two lines — no extra text, no markdown:
Line 1: A concise incident title (10 words max)
Line 2: Severity — one of: low, medium, high, critical

Rules for severity:
- critical: service completely down, payment or database affected
- high: repeated failures, majority of checks failing
- medium: elevated error rate or latency spike
- low: single transient failure, quickly recovered
"""
        try:
            reply = await groq_chat(
                [{"role": "user", "content": prompt}],
                temperature=0.1,
                max_tokens=60,
            )
            lines = [l.strip() for l in reply.strip().splitlines() if l.strip()]
            title = lines[0] if lines else self._default_title(signal)
            raw_sev = lines[1].lower() if len(lines) > 1 else ""
            severity = raw_sev if raw_sev in ("low", "medium", "high", "critical") else self._default_severity(signal)
            # Sanitise title length
            if len(title) > 255:
                title = title[:252] + "..."
            return title, severity
        except Exception as exc:
            logger.warning("Groq classification failed (%s) — using defaults.", exc)
            return self._default_title(signal), self._default_severity(signal)

    @staticmethod
    def _default_title(signal: AnomalySignal) -> str:
        type_labels = {
            "consecutive_failure": "Service failure",
            "latency": "High latency detected",
            "error_rate": "Elevated error rate",
        }
        label = type_labels.get(signal.anomaly_type, "Anomaly detected")
        return f"{label} on {signal.service}"

    @staticmethod
    def _default_severity(signal: AnomalySignal) -> str:
        if signal.anomaly_type == "consecutive_failure":
            return "high" if signal.consecutive_failures >= 5 else "medium"
        if signal.anomaly_type == "latency":
            return "medium"
        return "medium"

    # ── WebSocket broadcast ──────────────────────────────────────────────────

    @staticmethod
    async def _broadcast_incident(incident_id: str, signal: AnomalySignal) -> None:
        try:
            from app.api.websocket import manager  # local import avoids circular
            await manager.broadcast(
                "incident_detected",
                {
                    "incidentId": incident_id,
                    "service": signal.service,
                    "anomalyType": signal.anomaly_type,
                    "reason": signal.reason,
                },
            )
        except Exception as exc:
            logger.debug("WebSocket broadcast skipped: %s", exc)


# Module-level singleton
detection_agent = DetectionAgent()
