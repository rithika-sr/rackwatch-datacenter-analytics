"""Dashboard definitions: every card is a SQL question on the marts (read-only BI role).

Layout uses Metabase's 24-column grid: (row, col, width, height).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

LATEST = "(SELECT max(full_date) FROM mart.capacity_by_site_daily)"


@dataclass(frozen=True)
class Card:
    name: str
    sql: str
    display: str
    layout: tuple[int, int, int, int]
    settings: dict[str, Any] = field(default_factory=dict)
    description: str = ""


def _line(x: str, *ys: str, **extra) -> dict[str, Any]:
    return {"graph.dimensions": [x], "graph.metrics": list(ys), **extra}


EQUIPMENT_HEALTH = [
    Card(
        "Drives monitored",
        "SELECT sum(drives_total) AS drives FROM mart.capacity_by_site_daily "
        f"WHERE full_date = {LATEST}",
        "scalar", (0, 0, 6, 3),
    ),
    Card(
        "Failures, last 30 days",
        f"SELECT sum(failed_drives) AS failures FROM mart.capacity_by_site_daily "
        f"WHERE full_date > {LATEST} - 30",
        "scalar", (0, 6, 6, 3),
    ),
    Card(
        "Fleet annualized failure rate, last 30 days (%)",
        "SELECT round(100.0 * 365 * sum(failures) / sum(drive_count), 2) AS afr_pct "
        f"FROM mart.equipment_health_daily WHERE full_date > {LATEST} - 30",
        "scalar", (0, 12, 6, 3),
    ),
    Card(
        "Drives with SMART sector warnings",
        "SELECT sum(drives_reallocated) AS drives FROM mart.equipment_health_daily "
        f"WHERE full_date = {LATEST}",
        "scalar", (0, 18, 6, 3),
        description="Drives reporting reallocated sectors (SMART 5 > 0) on the latest day.",
    ),
    Card(
        "Daily drive failures by site",
        "SELECT full_date, site_code, sum(failures) AS failures FROM mart.equipment_health_daily "
        "GROUP BY 1, 2 ORDER BY 1",
        "bar", (3, 0, 14, 7),
        _line("full_date", "failures", **{"graph.dimensions": ["full_date", "site_code"],
                                           "stackable.stack_type": "stacked"}),
    ),
    Card(
        "Annualized failure rate by manufacturer, last 30 days (%)",
        "SELECT manufacturer, round(100.0 * 365 * sum(failures) / sum(drive_count), 2) AS afr_pct, "
        "round(sum(drive_count)::numeric / count(DISTINCT full_date)) AS avg_drives "
        f"FROM mart.equipment_health_daily WHERE full_date > {LATEST} - 30 GROUP BY 1 "
        "HAVING sum(drive_count) / count(DISTINCT full_date) > 500 ORDER BY 2 DESC",
        "row", (3, 14, 10, 7),
        _line("manufacturer", "afr_pct"),
    ),
    Card(
        "Models with the highest failure rate (30 days, >= 1,000 drives)",
        "WITH m AS (SELECT model, manufacturer, sum(failures) AS failures, "
        "sum(drive_count) AS drive_days, "
        "round(sum(drive_count)::numeric / count(DISTINCT full_date)) AS drives, "
        "round(avg(avg_temperature_c), 1) AS avg_temp_c, "
        "round(avg(avg_power_on_years), 1) AS age_years "
        f"FROM mart.equipment_health_daily WHERE full_date > {LATEST} - 30 GROUP BY 1, 2) "
        "SELECT model, manufacturer, drives, failures, "
        "round(100.0 * 365 * failures / drive_days, 2) AS afr_pct, avg_temp_c, age_years "
        "FROM m WHERE drives >= 1000 ORDER BY afr_pct DESC LIMIT 12",
        "table", (10, 0, 14, 8),
    ),
    Card(
        "Firmware campaign rollout (drives per version)",
        "SELECT full_date, split_part(model, ' ', 1) || ' ' || firmware_version AS version, drives "
        "FROM mart.firmware_mix_daily WHERE model IN "
        "(SELECT model FROM mart.firmware_mix_daily GROUP BY model "
        "HAVING count(DISTINCT firmware_version) > 1) ORDER BY 1",
        "line", (10, 14, 10, 8),
        _line("full_date", "drives", **{"graph.dimensions": ["full_date", "version"]}),
        description="Each drive's firmware comes from the SCD2 drive dimension as of that day.",
    ),
    Card(
        "Racks to inspect first",
        "SELECT rack_id, site_code, drives, drives_with_warnings, failures_30d, "
        "last_maintenance, risk_score FROM mart.rack_risk ORDER BY risk_score DESC LIMIT 15",
        "table", (18, 0, 24, 7),
        description="Score = 10 x failures in the last 30 days + drives with sector warnings.",
    ),
]  # fmt: skip

CAPACITY_OPERATIONS = [
    Card(
        "Raw capacity by site (PB)",
        f"SELECT site_code, raw_capacity_pb FROM mart.capacity_by_site_daily "
        f"WHERE full_date = {LATEST} ORDER BY 2 DESC",
        "bar", (0, 0, 12, 7), _line("site_code", "raw_capacity_pb"),
    ),
    Card(
        "Drive slot utilization by site (%)",
        f"SELECT site_code, racks, drive_slots, drives_in_slots, slot_utilization_pct "
        f"FROM mart.capacity_by_site_daily WHERE full_date = {LATEST} "
        "ORDER BY slot_utilization_pct",
        "table", (0, 12, 12, 7),
    ),
    Card(
        "Work orders opened per day by type",
        "SELECT d.full_date, w.wo_type, count(*) AS work_orders FROM dw.fact_work_order w "
        "JOIN dw.dim_date d USING (date_key) GROUP BY 1, 2 ORDER BY 1",
        "bar", (7, 0, 16, 7),
        _line("full_date", "work_orders", **{"graph.dimensions": ["full_date", "wo_type"],
                                              "stackable.stack_type": "stacked"}),
    ),
    Card(
        "Work orders completed same day (%)",
        "SELECT round(100.0 * sum(work_orders_opened * work_orders_same_day_pct / 100) "
        "/ sum(work_orders_opened), 1) AS pct FROM mart.capacity_by_site_daily",
        "scalar", (7, 16, 8, 3),
    ),
    Card(
        "Median hours to replace a failed drive",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_to_complete) AS hours "
        "FROM dw.fact_work_order WHERE wo_type = 'drive_replacement' AND status = 'completed'",
        "scalar", (10, 16, 8, 4),
    ),
    Card(
        "Maintenance by site (all days)",
        "SELECT site_code, sum(maintenance_windows) AS windows, "
        "sum(maintenance_deferred) AS deferred, "
        "round(100.0 * sum(maintenance_deferred) / nullif(sum(maintenance_windows), 0), 1) "
        "AS deferred_pct, "
        "round(sum(maintenance_downtime_min) / 60.0, 1) AS downtime_hours "
        "FROM mart.capacity_by_site_daily GROUP BY 1 ORDER BY 2 DESC",
        "table", (14, 0, 12, 7),
    ),
    Card(
        "Safety incidents by category and severity",
        "SELECT category, severity, count(*) AS incidents FROM dw.fact_safety_incident "
        "GROUP BY 1, 2 ORDER BY 1",
        "bar", (14, 12, 12, 7),
        _line("category", "incidents", **{"graph.dimensions": ["category", "severity"],
                                           "stackable.stack_type": "stacked"}),
    ),
]  # fmt: skip

PIPELINE_HEALTH = [
    Card(
        "Daily loads",
        "SELECT dt, drive_rows, work_orders, maintenance, safety_incidents, "
        "new_drive_versions, duration_s FROM ops.load_audit ORDER BY dt DESC",
        "table", (0, 0, 14, 8),
    ),
    Card(
        "Quality checks per day",
        "SELECT dt, status, count(*) AS checks FROM ops.dq_results GROUP BY 1, 2 ORDER BY 1",
        "bar", (0, 14, 10, 8),
        _line("dt", "checks", **{"graph.dimensions": ["dt", "status"],
                                  "stackable.stack_type": "stacked"}),
    ),
    Card(
        "Failed or skipped checks",
        "SELECT dt, table_name, check_name, severity, status, message FROM ops.dq_results "
        "WHERE status <> 'pass' ORDER BY checked_at DESC LIMIT 50",
        "table", (8, 0, 24, 6),
    ),
    Card(
        "Recent alerts",
        "SELECT alert_ts, severity, source, title FROM ops.alerts ORDER BY alert_ts DESC LIMIT 20",
        "table", (14, 0, 24, 6),
    ),
]  # fmt: skip

DASHBOARDS = {
    "Equipment Health": (
        "Drive reliability across the fleet: failures, SMART warnings, firmware and rack risk.",
        EQUIPMENT_HEALTH,
    ),
    "Capacity & Operations": (
        "Capacity, slot utilization, work orders, maintenance and safety by site.",
        CAPACITY_OPERATIONS,
    ),
    "Pipeline Health": (
        "Daily loads, data quality results and alerts from the RackWatch pipeline.",
        PIPELINE_HEALTH,
    ),
}
