"""Load one curated day from the lake into the warehouse.

1. ``stage``: Spark reads the day's curated Parquet and writes ``staging.*`` over JDBC.
2. ``load``: one Postgres transaction updates dimensions (SCD1 racks, SCD2 drives) and
   replaces the day's fact rows.
3. ``marts``: refreshes the dashboard tables for the day.

Days must be loaded in order, because SCD2 versions are derived from the previous day's
state. Re-running the most recent day is safe: its drive versions are rolled back first.
"""

from __future__ import annotations

import argparse
import logging
import re
import time
from datetime import date, timedelta
from importlib import resources

import psycopg

from rackwatch import lake
from rackwatch.config import Settings, get_settings
from rackwatch.schemas import (
    DRIVE_DAY,
    FIRMWARE_BASELINE,
    MAINTENANCE,
    RACKS,
    SAFETY_INCIDENTS,
    WORK_ORDERS,
)

log = logging.getLogger(__name__)

# curated table -> staging table
STAGING = {
    DRIVE_DAY: "staging.stg_drive_day",
    WORK_ORDERS: "staging.stg_work_order",
    MAINTENANCE: "staging.stg_maintenance",
    SAFETY_INCIDENTS: "staging.stg_safety_incident",
    RACKS: "staging.stg_rack",
    FIRMWARE_BASELINE: "staging.stg_firmware_baseline",
}
# Columns that exist in the lake for lineage but are not loaded to the warehouse.
LAKE_ONLY = {"source_file", "landed_at"}


class LoadOrderError(RuntimeError):
    """Raised when a day would be loaded out of order."""


def read_sql(name: str) -> str:
    return resources.files("rackwatch.warehouse").joinpath(f"sql/{name}").read_text("utf-8")


def split_steps(sql: str) -> list[tuple[str, str]]:
    """Split a file on ``-- step: name`` markers into ``(name, sql)`` pairs."""
    parts = re.split(r"^-- step: (\w+)\s*$", sql, flags=re.MULTILINE)
    return [(parts[i], parts[i + 1].strip()) for i in range(1, len(parts), 2)]


def connect(settings: Settings | None = None) -> psycopg.Connection:
    return psycopg.connect((settings or get_settings()).wh_dsn)


def ensure_schema(settings: Settings | None = None) -> None:
    """Create or upgrade warehouse objects (idempotent DDL)."""
    with connect(settings) as conn:
        conn.execute(read_sql("schema.sql"))
    log.info("warehouse schema is up to date")


def last_loaded_day(conn: psycopg.Connection) -> date | None:
    row = conn.execute("SELECT max(dt) FROM ops.load_audit").fetchone()
    return row[0] if row else None


def check_load_order(last: date | None, dt: date) -> None:
    """Allow the first load, a re-run of the latest day, or the next day; nothing else."""
    if last is None or dt in (last, last + timedelta(days=1)):
        return
    raise LoadOrderError(
        f"cannot load {dt}: the warehouse is at {last}; load days in order "
        f"(next is {last + timedelta(days=1)}) or rebuild from scratch"
    )


def stage(spark, dt: str, settings: Settings | None = None) -> dict[str, int]:
    """Copy the day's curated partitions into the staging tables (truncate + insert)."""
    s = settings or get_settings()
    counts = {}
    for contract, target in STAGING.items():
        df = spark.read.parquet(lake.partition(lake.CURATED, contract.name, dt, s))
        df = df.select(*[c for c in contract.column_names if c not in LAKE_ONLY])
        rows = df.count()
        (
            df.repartition(4 if rows > 50_000 else 1)
            .write.format("jdbc")
            .option("url", s.wh_jdbc_url)
            .option("dbtable", target)
            .option("user", s.wh_user)
            .option("password", s.wh_password)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")  # keep the table definition, replace the rows
            .option("batchsize", 10_000)
            .mode("overwrite")
            .save()
        )
        counts[target] = rows
    log.info("staged dt=%s %s", dt, counts)
    return counts


def run_steps(conn: psycopg.Connection, sql_file: str, dt: str) -> None:
    for name, sql in split_steps(read_sql(sql_file)):
        t0 = time.perf_counter()
        for statement in [p for p in sql.split(";\n") if p.strip()]:
            conn.execute(statement, {"dt": dt})
        log.debug("%s: %s took %.2fs", sql_file, name, time.perf_counter() - t0)


def load(dt: str, settings: Settings | None = None) -> dict[str, int]:
    """Apply staging to dimensions and facts for ``dt`` in one transaction."""
    t0 = time.perf_counter()
    day = date.fromisoformat(dt)
    with connect(settings) as conn, conn.transaction():
        conn.execute("LOCK TABLE ops.load_audit IN EXCLUSIVE MODE")  # one loader at a time
        check_load_order(last_loaded_day(conn), day)
        staged_dates = conn.execute(
            "SELECT array_agg(DISTINCT obs_date) FROM staging.stg_drive_day"
        ).fetchone()[0]
        if staged_dates != [day]:
            raise RuntimeError(f"staging holds {staged_dates}, expected [{day}]; run stage first")
        run_steps(conn, "load_day.sql", dt)
        key = int(dt.replace("-", ""))
        stats = {
            "drive_rows": _count(conn, "dw.fact_drive_day", key),
            "work_orders": _count(conn, "dw.fact_work_order", key),
            "maintenance": _count(conn, "dw.fact_maintenance", key),
            "safety_incidents": _count(conn, "dw.fact_safety_incident", key),
            "new_drive_versions": conn.execute(
                "SELECT count(*) FROM dw.dim_drive WHERE valid_from = %s", (day,)
            ).fetchone()[0],
        }
        conn.execute(
            """
            INSERT INTO ops.load_audit (dt, drive_rows, work_orders, maintenance,
                                        safety_incidents, new_drive_versions, duration_s)
            VALUES (%(dt)s, %(drive_rows)s, %(work_orders)s, %(maintenance)s,
                    %(safety_incidents)s, %(new_drive_versions)s, %(duration)s)
            ON CONFLICT (dt) DO UPDATE SET loaded_at = now(), drive_rows = EXCLUDED.drive_rows,
                work_orders = EXCLUDED.work_orders, maintenance = EXCLUDED.maintenance,
                safety_incidents = EXCLUDED.safety_incidents,
                new_drive_versions = EXCLUDED.new_drive_versions, duration_s = EXCLUDED.duration_s
            """,
            {**stats, "dt": day, "duration": round(time.perf_counter() - t0, 2)},
        )
    log.info("loaded dt=%s %s in %.1fs", dt, stats, time.perf_counter() - t0)
    return stats


def _count(conn: psycopg.Connection, table: str, date_key: int) -> int:
    return conn.execute(
        f"SELECT count(*) FROM {table} WHERE date_key = %s", (date_key,)
    ).fetchone()[0]


def refresh_marts(dt: str, settings: Settings | None = None) -> None:
    """Rebuild the marts for ``dt`` in one transaction."""
    t0 = time.perf_counter()
    with connect(settings) as conn, conn.transaction():
        run_steps(conn, "marts.sql", dt)
    log.info("refreshed marts for dt=%s in %.1fs", dt, time.perf_counter() - t0)


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.warehouse.load {schema,stage,load,marts,all} [--dt D]``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["schema", "stage", "load", "marts", "all"])
    parser.add_argument("--dt")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.action == "schema":
        ensure_schema()
        return
    if not args.dt:
        parser.error("--dt is required")
    if args.action in ("stage", "all"):
        from rackwatch.spark import build_spark

        stage(build_spark("rackwatch-stage"), args.dt)
    if args.action in ("load", "all"):
        load(args.dt)
    if args.action in ("marts", "all"):
        refresh_marts(args.dt)


if __name__ == "__main__":
    main()
