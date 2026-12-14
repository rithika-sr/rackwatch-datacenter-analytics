"""Corrupt one day of curated lake data on purpose, to prove the quality gate catches it.

Kinds:

* ``failure_spike``: 400 extra drives reported as failed (a bad telemetry export).
* ``duplicates``: 1,000 drive rows written twice (a double-delivered file).
* ``orphan_work_orders``: work orders pointing at a rack the registry does not know.

Restore the day by re-running it through the DAG (``make day DT=...``), which rebuilds the
curated partitions from the untouched raw zone.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from rackwatch import lake
from rackwatch.config import Settings, get_settings
from rackwatch.spark import build_spark

log = logging.getLogger(__name__)

KINDS = ("failure_spike", "duplicates", "orphan_work_orders")


def failure_spike(drives: DataFrame, n: int = 400) -> DataFrame:
    """Mark ``n`` healthy drives (picked by hash, so repeatable) as failed."""
    ranked = drives.withColumn("_h", F.xxhash64("serial_number"))
    cutoff = ranked.where("failure = 0").orderBy("_h").limit(n).agg(F.max("_h")).first()[0]
    flip = (F.col("failure") == 0) & (F.col("_h") <= F.lit(cutoff))
    return ranked.withColumn("failure", F.when(flip, 1).otherwise(F.col("failure"))).drop("_h")


def duplicates(drives: DataFrame, n: int = 1000) -> DataFrame:
    """Append ``n`` existing rows a second time."""
    return drives.unionByName(drives.orderBy("serial_number").limit(n))


def orphan_work_orders(orders: DataFrame, n: int = 5) -> DataFrame:
    """Re-point ``n`` work orders at a rack that does not exist."""
    bad = orders.orderBy("work_order_id").limit(n).withColumn("rack_id", F.lit("zzz9-9999-99"))
    bad = bad.withColumn("work_order_id", F.concat(F.col("work_order_id"), F.lit("-X")))
    return orders.unionByName(bad)


def _rewrite(spark: SparkSession, table: str, dt: str, fn, s: Settings) -> None:
    target = lake.partition(lake.CURATED, table, dt, s)
    scratch = f"{s.lake_root}/_scratch/fault/{table}/dt={dt}"
    fn(spark.read.parquet(target)).write.mode("overwrite").parquet(scratch)
    spark.read.parquet(scratch).write.mode("overwrite").parquet(target)
    lake.delete_prefix(f"_scratch/fault/{table}/", s)


def inject(spark: SparkSession, dt: str, kind: str, settings: Settings | None = None) -> None:
    s = settings or get_settings()
    if kind == "failure_spike":
        _rewrite(spark, "drive_day", dt, failure_spike, s)
    elif kind == "duplicates":
        _rewrite(spark, "drive_day", dt, duplicates, s)
    elif kind == "orphan_work_orders":
        _rewrite(spark, "work_orders", dt, orphan_work_orders, s)
    else:
        raise ValueError(f"unknown fault {kind!r}; choose from {KINDS}")
    log.warning("injected fault %s into dt=%s", kind, dt)


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.ops.inject_fault --dt D --kind KIND``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    parser.add_argument("--kind", choices=KINDS, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    inject(build_spark("rackwatch-fault", settings), args.dt, args.kind, settings)


if __name__ == "__main__":
    main()
