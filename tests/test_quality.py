from rackwatch import alerting
from rackwatch.quality.checks import (
    ERROR,
    FAIL,
    PASS,
    SKIPPED,
    WARN,
    at_least,
    at_most,
    within_sigma,
)
from rackwatch.quality.gate import zero_checks

HISTORY = [
    14 / 355_000,
    17 / 355_000,
    9 / 355_000,
    20 / 355_000,
    12 / 355_000,
    15 / 355_000,
    16 / 355_000,
]


def test_thresholds():
    assert at_least("row_count", "t", 100, 100).status == PASS
    assert at_least("row_count", "t", 99, 100).status == FAIL
    assert at_most("orphans", "t", 0, 0).status == PASS
    assert at_most("orphans", "t", 3, 0).blocking


def test_warn_failures_do_not_block():
    r = at_most("quarantine_rate", "t", 0.5, 0.1, WARN)
    assert r.status == FAIL and not r.blocking


def test_failure_rate_inside_band_passes():
    assert within_sigma("fr", "t", 18 / 355_000, HISTORY, 3, 7).status == PASS


def test_failure_spike_fails_and_blocks():
    r = within_sigma("fr", "t", 200 / 355_000, HISTORY, 3, 7)
    assert r.status == FAIL and r.severity == ERROR and r.blocking
    assert "z=" in r.message


def test_short_history_is_skipped_not_failed():
    r = within_sigma("fr", "t", 1.0, HISTORY[:3], 3, 7)
    assert r.status == SKIPPED and not r.blocking


def test_zero_checks_cover_every_source_relationship():
    names = {(name, table) for name, table, _ in zero_checks()}
    assert ("orphan_drives", "work_orders") in names
    assert {t for n, t in names if n == "orphan_racks"} == {
        "drive_day", "work_orders", "maintenance", "safety_incidents",
    }  # fmt: skip
    assert all("dt = {dt}" in sql for _, _, sql in zero_checks())


def test_failure_callback_skips_dq_errors(monkeypatch):
    sent = []
    monkeypatch.setattr(alerting, "send_alert", lambda alert, settings=None: sent.append(alert))
    alerting.airflow_failure_callback({"exception": alerting.DataQualityError("x")})
    assert sent == []
    alerting.airflow_failure_callback({"exception": ValueError("boom")})
    assert sent[0].severity == "critical" and "ValueError" in sent[0].title
