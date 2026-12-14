"""Light jobs: small ops exports (JSON, CSV, text logs) to curated Parquet.

These sources are a few hundred rows a day, the kind of work a serverless PySpark job
(a Glue job in a cloud deployment) handles. Each function reads one raw partition, applies
the source's parsing rules and writes one curated partition. Rows that cannot be parsed are
written to ``quarantine`` instead of being dropped silently.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from rackwatch import lake
from rackwatch.config import Settings, get_settings
from rackwatch.schemas import (
    FIRMWARE_BASELINE,
    MAINTENANCE,
    RACKS,
    SAFETY_INCIDENTS,
    SAFETY_QUARANTINE,
    WORK_ORDERS,
    TableContract,
)
from rackwatch.spark import build_spark

log = logging.getLogger(__name__)

ISO_TS = "yyyy-MM-dd'T'HH:mm:ss'Z'"

WORK_ORDER_SCHEMA = T.StructType(
    [
        T.StructField("work_order_id", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("priority", T.StringType()),
        T.StructField(
            "asset",
            T.StructType(
                [
                    T.StructField("serial_number", T.StringType()),
                    T.StructField("rack_id", T.StringType()),
                    T.StructField("site", T.StringType()),
                ]
            ),
        ),
        T.StructField(
            "timeline",
            T.StructType(
                [
                    T.StructField("opened_at", T.StringType()),
                    T.StructField("completed_at", T.StringType()),
                ]
            ),
        ),
        T.StructField("assigned_to", T.StringType()),
        T.StructField("details", T.MapType(T.StringType(), T.StringType())),
    ]
)

SAFETY_PATTERN = (
    r"^(\S+) INCIDENT site=(\S+) rack=(\S+) severity=(near_miss|minor|moderate|serious) "
    r'category=(\w+) reported_by=(\S+) msg="(.*)"$'
)


def flatten_work_orders(raw: DataFrame) -> DataFrame:
    """Flatten nested work-order JSON into one row per work order."""
    return WORK_ORDERS.conform(
        raw.select(
            "work_order_id",
            F.col("type").alias("wo_type"),
            "status",
            "priority",
            F.col("asset.site").alias("site_code"),
            F.col("asset.rack_id").alias("rack_id"),
            F.col("asset.serial_number").alias("serial_number"),
            F.col("assigned_to").alias("technician_id"),
            F.to_timestamp("timeline.opened_at", ISO_TS).alias("opened_at"),
            F.to_timestamp("timeline.completed_at", ISO_TS).alias("completed_at"),
            F.col("details")["from_firmware"].alias("from_firmware"),
            F.col("details")["to_firmware"].alias("to_firmware"),
            F.col("details")["replacement_serial"].alias("replacement_serial"),
            F.col("details")["finding"].alias("finding"),
        )
    )


def parse_maintenance(raw: DataFrame) -> DataFrame:
    """Type the maintenance CSV (empty strings become nulls)."""
    nullif = lambda c: F.when(F.col(c) == "", None).otherwise(F.col(c))  # noqa: E731
    return MAINTENANCE.conform(
        raw.select(
            "maintenance_id",
            "rack_id",
            F.col("site").alias("site_code"),
            "maintenance_type",
            F.to_timestamp(nullif("scheduled_start"), ISO_TS).alias("scheduled_start"),
            F.to_timestamp(nullif("actual_start"), ISO_TS).alias("actual_start"),
            F.to_timestamp(nullif("actual_end"), ISO_TS).alias("actual_end"),
            F.col("technician").alias("technician_id"),
            "outcome",
            F.col("downtime_minutes").cast("int").alias("downtime_minutes"),
        )
    )


def parse_safety_log(lines: DataFrame, dt: str) -> tuple[DataFrame, DataFrame]:
    """Split log lines into parsed incidents and quarantined incident lines.

    ``lines`` has columns ``line_number`` and ``value``. Only ``INCIDENT`` lines matter;
    shift notes are ignored. An INCIDENT line that does not match the expected format is
    quarantined with a reason rather than guessed at.
    """
    incidents = lines.where(F.col("value").contains(" INCIDENT "))
    g = lambda i: F.regexp_extract("value", SAFETY_PATTERN, i)  # noqa: E731
    parsed = incidents.withColumn("ok", F.col("value").rlike(SAFETY_PATTERN))
    good = parsed.where("ok").select(
        F.format_string("SI-%s-%04d", F.lit(dt.replace("-", "")), F.col("line_number")).alias(
            "incident_id"
        ),
        F.to_timestamp(g(1), ISO_TS).alias("reported_at"),
        g(2).alias("site_code"),
        F.when(g(3) == "-", None).otherwise(g(3)).alias("rack_id"),
        g(4).alias("severity"),
        g(5).alias("category"),
        g(6).alias("reported_by"),
        g(7).alias("description"),
    )
    reason = (
        F.when(~F.col("value").contains("severity="), "missing severity")
        .when(
            ~F.col("value").rlike(r"severity=(near_miss|minor|moderate|serious) "), "bad severity"
        )
        .otherwise("unparseable line")
    )
    bad = parsed.where(~F.col("ok")).select(
        "line_number", F.col("value").alias("raw_line"), reason.alias("reason")
    )
    return SAFETY_INCIDENTS.conform(good), SAFETY_QUARANTINE.conform(bad)


def _write(df: DataFrame, zone: str, contract: TableContract, dt: str, s: Settings) -> int:
    df = df.cache()
    rows = df.count()
    df.coalesce(1).write.mode("overwrite").parquet(lake.partition(zone, contract.name, dt, s))
    df.unpersist()
    log.info("%s/%s dt=%s rows=%d", zone, contract.name, dt, rows)
    return rows


def _raw(source: str, dt: str, s: Settings, file: str = "") -> str:
    path = lake.partition(lake.RAW, source, dt, s)
    return f"{path}/{file}" if file else path


def run(spark: SparkSession, dt: str, settings: Settings | None = None) -> dict[str, int]:
    """Curate every ops source for ``dt``; returns row counts per output table."""
    s = settings or get_settings()
    counts: dict[str, int] = {}

    wo = flatten_work_orders(spark.read.schema(WORK_ORDER_SCHEMA).json(_raw("work_orders", dt, s)))
    counts["work_orders"] = _write(wo, lake.CURATED, WORK_ORDERS, dt, s)

    mx_raw = spark.read.option("header", True).csv(_raw("maintenance", dt, s))
    counts["maintenance"] = _write(parse_maintenance(mx_raw), lake.CURATED, MAINTENANCE, dt, s)

    text = spark.read.text(_raw("safety_logs", dt, s))
    lines = (
        text.rdd.zipWithIndex()
        .map(lambda p: (p[1] + 1, p[0].value))
        .toDF("line_number long, value string")
    )
    incidents, quarantined = parse_safety_log(lines, dt)
    counts["safety_incidents"] = _write(incidents, lake.CURATED, SAFETY_INCIDENTS, dt, s)
    counts["safety_quarantine"] = _write(quarantined, lake.QUARANTINE, SAFETY_QUARANTINE, dt, s)

    reader = spark.read.option("header", True)
    racks = reader.csv(_raw("asset_registry", dt, s, "racks.csv")).withColumnRenamed(
        "site", "site_code"
    )
    counts["racks"] = _write(RACKS.conform(racks), lake.CURATED, RACKS, dt, s)
    fw = reader.csv(_raw("asset_registry", dt, s, "firmware_baseline.csv"))
    counts["firmware_baseline"] = _write(
        FIRMWARE_BASELINE.conform(fw), lake.CURATED, FIRMWARE_BASELINE, dt, s
    )
    return counts


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.etl.ops_sources --dt YYYY-MM-DD``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    run(build_spark("rackwatch-ops-sources", settings), args.dt, settings)


if __name__ == "__main__":
    main()
