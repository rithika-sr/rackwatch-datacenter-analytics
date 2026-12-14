"""Curated table contracts, shared by the Spark jobs (writing) and Trino DDL (reading).

Keeping one definition means the lake catalog can never drift from what the jobs write.
Every curated table is partitioned by ``dt`` (the business date, ``YYYY-MM-DD``).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# (column, Spark SQL type, Trino type)
Column = tuple[str, str, str]

SMART_ATTRIBUTES = {
    5: "reallocated_sectors",
    9: "power_on_hours",
    187: "reported_uncorrectable",
    188: "command_timeouts",
    194: "temperature_c",
    197: "pending_sectors",
    198: "offline_uncorrectable",
}


@dataclass(frozen=True)
class TableContract:
    """Columns of a curated table, in order, excluding the ``dt`` partition column."""

    name: str
    columns: tuple[Column, ...]
    not_null: tuple[str, ...] = ()
    unique_key: tuple[str, ...] = ()

    @property
    def column_names(self) -> list[str]:
        return [c[0] for c in self.columns]

    def conform(self, df: DataFrame) -> DataFrame:
        """Select and cast ``df`` to the contract (extra columns dropped, order fixed)."""
        return df.select(*[F.col(n).cast(t).alias(n) for n, t, _ in self.columns])


DRIVE_DAY = TableContract(
    name="drive_day",
    columns=(
        ("obs_date", "date", "date"),
        ("serial_number", "string", "varchar"),
        ("model", "string", "varchar"),
        ("manufacturer", "string", "varchar"),
        ("capacity_bytes", "bigint", "bigint"),
        ("failure", "int", "integer"),
        ("site_code", "string", "varchar"),
        ("cluster_id", "string", "varchar"),
        ("vault_id", "string", "varchar"),
        ("pod_id", "string", "varchar"),
        ("pod_slot", "int", "integer"),
        ("rack_id", "string", "varchar"),
        *[(f"smart_{n}_{name}", "bigint", "bigint") for n, name in SMART_ATTRIBUTES.items()],
        ("source_file", "string", "varchar"),
        ("landed_at", "timestamp", "timestamp(3)"),
    ),
    not_null=("obs_date", "serial_number", "model", "capacity_bytes", "rack_id", "site_code"),
    unique_key=("serial_number",),
)

WORK_ORDERS = TableContract(
    name="work_orders",
    columns=(
        ("work_order_id", "string", "varchar"),
        ("wo_type", "string", "varchar"),
        ("status", "string", "varchar"),
        ("priority", "string", "varchar"),
        ("site_code", "string", "varchar"),
        ("rack_id", "string", "varchar"),
        ("serial_number", "string", "varchar"),
        ("technician_id", "string", "varchar"),
        ("opened_at", "timestamp", "timestamp(3)"),
        ("completed_at", "timestamp", "timestamp(3)"),
        ("from_firmware", "string", "varchar"),
        ("to_firmware", "string", "varchar"),
        ("replacement_serial", "string", "varchar"),
        ("finding", "string", "varchar"),
    ),
    not_null=("work_order_id", "wo_type", "rack_id", "opened_at"),
    unique_key=("work_order_id",),
)

MAINTENANCE = TableContract(
    name="maintenance",
    columns=(
        ("maintenance_id", "string", "varchar"),
        ("rack_id", "string", "varchar"),
        ("site_code", "string", "varchar"),
        ("maintenance_type", "string", "varchar"),
        ("scheduled_start", "timestamp", "timestamp(3)"),
        ("actual_start", "timestamp", "timestamp(3)"),
        ("actual_end", "timestamp", "timestamp(3)"),
        ("technician_id", "string", "varchar"),
        ("outcome", "string", "varchar"),
        ("downtime_minutes", "int", "integer"),
    ),
    not_null=("maintenance_id", "rack_id", "scheduled_start"),
    unique_key=("maintenance_id",),
)

SAFETY_INCIDENTS = TableContract(
    name="safety_incidents",
    columns=(
        ("incident_id", "string", "varchar"),
        ("reported_at", "timestamp", "timestamp(3)"),
        ("site_code", "string", "varchar"),
        ("rack_id", "string", "varchar"),
        ("severity", "string", "varchar"),
        ("category", "string", "varchar"),
        ("reported_by", "string", "varchar"),
        ("description", "string", "varchar"),
    ),
    not_null=("incident_id", "reported_at", "site_code", "severity", "category"),
    unique_key=("incident_id",),
)

SAFETY_QUARANTINE = TableContract(
    name="safety_quarantine",
    columns=(
        ("line_number", "int", "integer"),
        ("raw_line", "string", "varchar"),
        ("reason", "string", "varchar"),
    ),
)

RACKS = TableContract(
    name="racks",
    columns=(
        ("rack_id", "string", "varchar"),
        ("site_code", "string", "varchar"),
        ("cluster_id", "string", "varchar"),
        ("vault_id", "string", "varchar"),
        ("pod_id", "string", "varchar"),
        ("row_label", "string", "varchar"),
        ("drive_slots", "int", "integer"),
        ("power_budget_kw", "double", "double"),
        ("commissioned_on", "date", "date"),
    ),
    not_null=("rack_id", "site_code", "drive_slots"),
    unique_key=("rack_id",),
)

FIRMWARE_BASELINE = TableContract(
    name="firmware_baseline",
    columns=(
        ("model", "string", "varchar"),
        ("baseline_firmware", "string", "varchar"),
    ),
    not_null=("model", "baseline_firmware"),
    unique_key=("model",),
)

CURATED_TABLES: dict[str, TableContract] = {
    t.name: t
    for t in (
        DRIVE_DAY,
        WORK_ORDERS,
        MAINTENANCE,
        SAFETY_INCIDENTS,
        SAFETY_QUARANTINE,
        RACKS,
        FIRMWARE_BASELINE,
    )
}
