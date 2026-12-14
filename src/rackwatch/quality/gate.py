"""Pre-load data quality gate: checks the day's curated lake data through Trino.

Every result is written to ``ops.dq_results``. Failed checks raise an alert; if any failed
check has severity ``error`` the gate raises :class:`DataQualityError`, which stops the
warehouse load for that day.
"""

from __future__ import annotations

import argparse
import logging
import uuid
from datetime import date, timedelta

import psycopg

from rackwatch.alerting import Alert, DataQualityError, send_alert
from rackwatch.config import Settings, get_settings, load_pipeline_config
from rackwatch.quality.checks import FAIL, WARN, CheckResult, at_least, at_most, within_sigma
from rackwatch.schemas import DRIVE_DAY, MAINTENANCE, SAFETY_INCIDENTS, WORK_ORDERS
from rackwatch.trino_client import query

log = logging.getLogger(__name__)

C = "lake.curated"


def _one(sql: str, dt: str, s: Settings) -> float:
    value = query(sql.replace("{dt}", "?"), [dt] * sql.count("{dt}"), s)[0][0]
    return float(value or 0)


def _null_rows(table: str, columns: tuple[str, ...]) -> str:
    cond = " OR ".join(f"{c} IS NULL" for c in columns)
    return f"SELECT count_if({cond}) FROM {C}.{table} WHERE dt = {{dt}}"


def _dupes(table: str, key: str) -> str:
    return f"SELECT count(*) - count(DISTINCT {key}) FROM {C}.{table} WHERE dt = {{dt}}"


def _orphans(child: str, column: str, parent: str, parent_col: str) -> str:
    return (
        f"SELECT count(*) FROM {C}.{child} c WHERE c.dt = {{dt}} AND c.{column} IS NOT NULL "
        f"AND NOT EXISTS (SELECT 1 FROM {C}.{parent} p "
        f"WHERE p.dt = {{dt}} AND p.{parent_col} = c.{column})"
    )


def zero_checks() -> list[tuple[str, str, str]]:
    """(check, table, SQL returning a count that must be zero) for one day."""
    checks = [
        ("duplicate_keys", "drive_day", _dupes("drive_day", "serial_number")),
        ("duplicate_keys", "work_orders", _dupes("work_orders", "work_order_id")),
    ]
    for contract in (WORK_ORDERS, MAINTENANCE, SAFETY_INCIDENTS):
        checks.append(("null_rows", contract.name, _null_rows(contract.name, contract.not_null)))
    # Referential integrity across sources (the warehouse does not enforce FKs on facts).
    for child, column, parent, parent_col in [
        ("drive_day", "rack_id", "racks", "rack_id"),
        ("work_orders", "serial_number", "drive_day", "serial_number"),
        ("work_orders", "rack_id", "racks", "rack_id"),
        ("maintenance", "rack_id", "racks", "rack_id"),
        ("safety_incidents", "rack_id", "racks", "rack_id"),
    ]:
        name = "orphan_drives" if column == "serial_number" else "orphan_racks"
        checks.append((name, child, _orphans(child, column, parent, parent_col)))
    return checks


def run_checks(dt: str, settings: Settings | None = None) -> list[CheckResult]:
    """Evaluate every check for ``dt`` (nothing is written)."""
    s = settings or get_settings()
    q = load_pipeline_config()["quality"]
    rows = _one(f"SELECT count(*) FROM {C}.drive_day WHERE dt = {{dt}}", dt, s)
    # Freshness: the newest telemetry in the lake must be for the day being loaded.
    lag = _one(
        f"SELECT date_diff('day', max(obs_date), CAST({{dt}} AS date)) "
        f"FROM {C}.drive_day WHERE dt <= {{dt}}",
        dt,
        s,
    )
    nulls = _one(_null_rows("drive_day", DRIVE_DAY.not_null), dt, s)
    results = [
        at_least("row_count", "drive_day", rows, q["min_drive_rows"]),
        at_most("freshness_lag_days", "drive_day", lag, 0),
        at_most("null_rate", "drive_day", nulls / max(rows, 1), q["max_null_rate"]),
    ]
    results += [at_most(name, table, _one(sql, dt, s), 0) for name, table, sql in zero_checks()]
    results += [quarantine_rate(dt, s), failure_rate(date.fromisoformat(dt), q, s)]
    return results


def quarantine_rate(dt: str, s: Settings) -> CheckResult:
    """Share of safety-log incident lines that could not be parsed (warn only)."""
    bad = _one("SELECT count(*) FROM lake.quarantine.safety_quarantine WHERE dt = {dt}", dt, s)
    good = _one(f"SELECT count(*) FROM {C}.safety_incidents WHERE dt = {{dt}}", dt, s)
    return at_most("quarantine_rate", "safety_incidents", bad / max(bad + good, 1), 0.10, WARN)


def failure_rate(day: date, q: dict, s: Settings) -> CheckResult:
    """Today's drive failure rate against the trailing window's mean +/- k sigma."""
    window = int(q["failure_rate_window_days"])
    rows = query(
        f"SELECT dt, CAST(sum(failure) AS double) / count(*) FROM {C}.drive_day "
        "WHERE dt BETWEEN ? AND ? GROUP BY dt",
        [(day - timedelta(days=window)).isoformat(), day.isoformat()],
        s,
    )
    rates = {r[0]: r[1] for r in rows}
    today = rates.pop(day.isoformat(), 0.0)
    return within_sigma(
        "failure_rate_3sigma", "drive_day", today, list(rates.values()),
        float(q["failure_rate_sigma"]), int(q["min_history_days"]),
    )  # fmt: skip


def record(results: list[CheckResult], dt: str, run_id: str, s: Settings) -> None:
    """Persist results to ``ops.dq_results`` (replacing earlier results for the run)."""
    with psycopg.connect(s.wh_dsn) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM ops.dq_results WHERE run_id = %s", (run_id,))
        cur.executemany(
            "INSERT INTO ops.dq_results (run_id, dt, check_name, table_name, severity, status, "
            "observed, threshold, message) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (run_id, dt, r.check_name, r.table_name, r.severity, r.status,
                 r.observed, r.threshold, r.message)
                for r in results
            ],  # fmt: skip
        )


def enforce(dt: str, run_id: str | None = None, settings: Settings | None = None) -> list:
    """Run, record and act on the gate for ``dt``. Raises if a blocking check failed."""
    s = settings or get_settings()
    run_id = run_id or f"manual-{dt}-{uuid.uuid4().hex[:8]}"
    results = run_checks(dt, s)
    record(results, dt, run_id, s)
    failed = [r for r in results if r.status == FAIL]
    for r in results:
        log.info("dq %-22s %-18s %-7s %s", r.check_name, r.table_name, r.status, r.message)
    blocking = [r for r in failed if r.blocking]
    if failed:
        send_alert(
            Alert(
                severity="critical" if blocking else "warning",
                source="dq:pre_load_gate",
                title=f"{len(failed)} data quality check(s) failed for {dt}"
                + ("; warehouse load blocked" if blocking else ""),
                details={
                    "dt": dt,
                    "run_id": run_id,
                    "failed": [f"{r.table_name}.{r.check_name}: {r.message}" for r in failed],
                },
            ),
            s,
        )
    if blocking:
        raise DataQualityError(
            f"{len(blocking)} blocking check(s) failed for {dt}: "
            + "; ".join(f"{r.table_name}.{r.check_name}" for r in blocking)
        )
    return results


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.quality.gate --dt YYYY-MM-DD [--run-id ID]``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    parser.add_argument("--run-id")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    enforce(args.dt, args.run_id)


if __name__ == "__main__":
    main()
