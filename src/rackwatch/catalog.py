"""Register curated Parquet in Trino's lake catalog so it is queryable with SQL.

Tables are external: Trino reads the files the Spark jobs wrote and never owns them, which
is how a Glue Data Catalog + Athena setup treats an S3 lake. After each daily run the new
``dt`` partitions are picked up with ``system.sync_partition_metadata``.
"""

from __future__ import annotations

import argparse
import logging

from rackwatch import lake
from rackwatch.config import Settings, get_settings
from rackwatch.schemas import CURATED_TABLES, SAFETY_QUARANTINE, TableContract
from rackwatch.trino_client import query

log = logging.getLogger(__name__)


def _schema_for(contract: TableContract) -> str:
    return lake.QUARANTINE if contract is SAFETY_QUARANTINE else lake.CURATED


def create_table_sql(contract: TableContract, bucket: str) -> str:
    """``CREATE TABLE`` for an external, ``dt``-partitioned Parquet table."""
    schema = _schema_for(contract)
    cols = ",\n  ".join(f"{name} {trino_type}" for name, _, trino_type in contract.columns)
    return (
        f"CREATE TABLE IF NOT EXISTS lake.{schema}.{contract.name} (\n  {cols},\n  dt varchar\n)"
        f" WITH (format = 'PARQUET', partitioned_by = ARRAY['dt'],"
        f" external_location = 's3://{bucket}/{schema}/{contract.name}')"
    )


def ensure_tables(settings: Settings | None = None) -> None:
    """Create the lake schemas and every curated table if they do not exist."""
    s = settings or get_settings()
    for schema in (lake.CURATED, lake.QUARANTINE):
        query(
            f"CREATE SCHEMA IF NOT EXISTS lake.{schema} "
            f"WITH (location = 's3://{s.lake_bucket}/{schema}/')",
            settings=s,
        )
    for contract in CURATED_TABLES.values():
        query(create_table_sql(contract, s.lake_bucket), settings=s)
    log.info("lake catalog has %d tables", len(CURATED_TABLES))


def sync_partitions(settings: Settings | None = None) -> None:
    """Make Trino's partition list match the folders in the lake (adds and drops)."""
    s = settings or get_settings()
    for contract in CURATED_TABLES.values():
        query(
            f"CALL lake.system.sync_partition_metadata("
            f"'{_schema_for(contract)}', '{contract.name}', 'FULL')",
            settings=s,
        )
    log.info("synced partitions for %d tables", len(CURATED_TABLES))


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.catalog`` (idempotent)."""
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_tables()
    sync_partitions()


if __name__ == "__main__":
    main()
