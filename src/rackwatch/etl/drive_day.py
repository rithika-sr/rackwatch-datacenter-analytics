"""Heavy job: Backblaze daily CSV (~355K drives, ~190 columns) to ``curated/drive_day``.

This is the large, wide source, so it runs as a full Spark job (the role an EMR step plays
in a cloud deployment). It reads only the columns it needs, types them and derives the
rack and manufacturer.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from rackwatch import lake
from rackwatch.config import Settings, get_settings
from rackwatch.schemas import DRIVE_DAY, SMART_ATTRIBUTES
from rackwatch.spark import build_spark

log = logging.getLogger(__name__)

# Model strings either start with a vendor name ("TOSHIBA MG07ACA14TA") or a part-number
# prefix that identifies the vendor ("ST12000NM0008" is Seagate).
_VENDOR_PREFIXES = [
    ("TOSHIBA", "Toshiba"),
    ("WDC", "Western Digital"),
    ("WD", "Western Digital"),
    ("WUH", "Western Digital"),
    ("HGST", "HGST"),
    ("SEAGATE", "Seagate"),
    ("ST", "Seagate"),
    ("CT", "Crucial"),
    ("MICRON", "Micron"),
    ("DELLBOSS", "Dell"),
]


def manufacturer_expr(model: F.Column) -> F.Column:
    """Map a drive model string to its manufacturer."""
    upper = F.upper(F.trim(model))
    expr = F.lit("Other")
    for prefix, vendor in reversed(_VENDOR_PREFIXES):
        expr = F.when(upper.startswith(prefix), F.lit(vendor)).otherwise(expr)
    return expr


def blank_to_null(name: str) -> F.Column:
    """Trimmed string column, with empty strings as null (Backblaze leaves unset fields blank)."""
    col = F.trim(F.col(name))
    return F.when(col == "", None).otherwise(col)


def transform(raw: DataFrame, dt: str) -> DataFrame:
    """Type and enrich one day of raw Backblaze rows (all columns read as strings)."""
    df = raw.select(
        F.to_date(F.col("date")).alias("obs_date"),
        blank_to_null("serial_number").alias("serial_number"),
        blank_to_null("model").alias("model"),
        blank_to_null("capacity_bytes").cast("bigint").alias("capacity_bytes"),
        F.col("failure").cast("int").alias("failure"),
        blank_to_null("datacenter").alias("site_code"),
        blank_to_null("cluster_id").alias("cluster_id"),
        blank_to_null("vault_id").alias("vault_id"),
        blank_to_null("pod_id").alias("pod_id"),
        blank_to_null("pod_slot_num").cast("int").alias("pod_slot"),
        *[
            blank_to_null(f"smart_{n}_raw").cast("bigint").alias(f"smart_{n}_{name}")
            for n, name in SMART_ATTRIBUTES.items()
        ],
        F.input_file_name().alias("source_file"),
    )
    # A pod (storage chassis) is the unit we treat as a rack: site + vault + pod.
    rack_id = F.when(
        F.col("site_code").isNotNull()
        & F.col("vault_id").isNotNull()
        & F.col("pod_id").isNotNull(),
        F.concat_ws("-", "site_code", "vault_id", "pod_id"),
    )
    df = (
        df.withColumn("manufacturer", manufacturer_expr(F.col("model")))
        .withColumn("rack_id", rack_id)
        .withColumn("landed_at", F.current_timestamp())
        .where(F.col("obs_date") == F.lit(dt).cast("date"))
    )
    return DRIVE_DAY.conform(df)


def read_raw(spark: SparkSession, dt: str, settings: Settings | None = None) -> DataFrame:
    """Read the raw CSV for ``dt`` with every column as a string (no schema inference)."""
    return spark.read.option("header", True).csv(
        lake.partition(lake.RAW, "backblaze", dt, settings)
    )


def run(spark: SparkSession, dt: str, settings: Settings | None = None) -> int:
    """Build ``curated/drive_day/dt=<dt>`` and return its row count."""
    out = transform(read_raw(spark, dt, settings), dt).cache()
    rows = out.count()
    out.coalesce(2).write.mode("overwrite").parquet(
        lake.partition(lake.CURATED, DRIVE_DAY.name, dt, settings)
    )
    out.unpersist()
    log.info("curated drive_day dt=%s rows=%d", dt, rows)
    return rows


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.etl.drive_day --dt YYYY-MM-DD``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    run(build_spark("rackwatch-drive-day", settings), args.dt, settings)


if __name__ == "__main__":
    main()
