"""Alerts: always recorded in the warehouse's ``ops.alerts``; optionally pushed to a webhook.

Keeping alert history in a table puts it next to the data it is about, so the BI tool can
show it. The webhook (Slack-compatible ``{"text": ...}``) is for humans. Sending an alert
never raises: a broken alert channel must not hide the original error.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, field
from typing import Any

import requests

from rackwatch.config import Settings, get_settings

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    """Raised when a blocking data quality check fails. Alerts were already sent."""


@dataclass
class Alert:
    """One alert event."""

    severity: str  # "warning" | "critical"
    source: str  # e.g. "dq:drive_day" or "airflow:rackwatch_daily.load_warehouse"
    title: str
    details: dict[str, Any] = field(default_factory=dict)
    alert_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def as_text(self) -> str:
        """Human-readable one-liner for chat webhooks."""
        return f"[{self.severity.upper()}] {self.source}: {self.title}"


def send_alert(alert: Alert, settings: Settings | None = None) -> None:
    """Record and deliver an alert. Errors are logged, never raised."""
    s = settings or get_settings()
    log.warning("ALERT %s %s", alert.as_text(), alert.details)
    try:
        import psycopg

        with psycopg.connect(s.wh_dsn) as conn:
            conn.execute(
                "INSERT INTO ops.alerts (alert_id, severity, source, title, details) "
                "VALUES (%s, %s, %s, %s, %s)",
                (
                    alert.alert_id,
                    alert.severity,
                    alert.source,
                    alert.title,
                    json.dumps(alert.details, default=str),
                ),
            )
    except Exception:  # noqa: BLE001 - alerting must not mask the original failure
        log.exception("could not write alert %s to ops.alerts", alert.alert_id)
    if s.alert_webhook_url:
        try:
            requests.post(
                s.alert_webhook_url, json={"text": alert.as_text()}, timeout=10
            ).raise_for_status()
        except Exception:  # noqa: BLE001
            log.exception("could not post alert %s to webhook", alert.alert_id)


def airflow_failure_callback(context: dict[str, Any]) -> None:
    """Airflow ``on_failure_callback``: alert when a task fails.

    Data quality failures already raised their own, more specific alert, so they are
    skipped here to avoid paging twice for one problem.
    """
    exc = context.get("exception")
    if isinstance(exc, DataQualityError):
        return
    ti = context.get("ti") or context.get("task_instance")
    send_alert(
        Alert(
            severity="critical",
            source=f"airflow:{getattr(ti, 'dag_id', '?')}.{getattr(ti, 'task_id', '?')}",
            title=f"task failed: {type(exc).__name__ if exc else 'unknown error'}",
            details={
                "run_id": getattr(ti, "run_id", None),
                "try_number": getattr(ti, "try_number", None),
                "error": str(exc)[:2000] if exc else None,
            },
        )
    )
