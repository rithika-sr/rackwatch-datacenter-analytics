"""Data lake layout and object-store access.

Layout (one bucket)::

    raw/<source>/dt=YYYY-MM-DD/<file>        files exactly as the source system exported them
    curated/<table>/dt=YYYY-MM-DD/*.parquet  typed, validated, partitioned by business date
    quarantine/<table>/dt=YYYY-MM-DD/        records that failed parsing, kept for triage
    _catalog/                                Trino's Hive file metastore (table definitions)

``raw`` is immutable and replayable: every curated table can be rebuilt from it.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

from rackwatch.config import Settings, get_settings

log = logging.getLogger(__name__)

RAW = "raw"
CURATED = "curated"
QUARANTINE = "quarantine"


def partition(zone: str, name: str, dt: str, settings: Settings | None = None) -> str:
    """URI of one daily partition, readable by Spark (``s3a://`` or a local path)."""
    return f"{table_root(zone, name, settings)}/dt={dt}"


def table_root(zone: str, name: str, settings: Settings | None = None) -> str:
    """URI of a table or source folder in the lake."""
    s = settings or get_settings()
    return f"{s.lake_root}/{zone}/{name}"


def _s3_client(s: Settings):
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=s.s3_endpoint,
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key,
        region_name="us-east-1",
    )


def put_file(local: Path, key: str, settings: Settings | None = None) -> str:
    """Upload a local file to ``key`` in the lake and return its URI."""
    s = settings or get_settings()
    if s.lake_root_override:
        dest = Path(s.lake_root) / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local, dest)
        return str(dest)
    _s3_client(s).upload_file(str(local), s.lake_bucket, key)
    return f"s3a://{s.lake_bucket}/{key}"


def put_bytes(data: bytes, key: str, settings: Settings | None = None) -> str:
    """Write ``data`` to ``key`` in the lake and return its URI."""
    s = settings or get_settings()
    if s.lake_root_override:
        dest = Path(s.lake_root) / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        return str(dest)
    _s3_client(s).put_object(Bucket=s.lake_bucket, Key=key, Body=data)
    return f"s3a://{s.lake_bucket}/{key}"


def exists(prefix: str, settings: Settings | None = None) -> bool:
    """True if at least one object exists under ``prefix``."""
    s = settings or get_settings()
    if s.lake_root_override:
        p = Path(s.lake_root) / prefix
        return p.exists() and any(p.iterdir()) if p.is_dir() else p.exists()
    resp = _s3_client(s).list_objects_v2(Bucket=s.lake_bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def delete_prefix(prefix: str, settings: Settings | None = None) -> int:
    """Delete every object under ``prefix``; returns the number of objects removed."""
    s = settings or get_settings()
    if s.lake_root_override:
        p = Path(s.lake_root) / prefix
        if not p.exists():
            return 0
        n = sum(1 for f in p.rglob("*") if f.is_file())
        shutil.rmtree(p)
        return n
    client = _s3_client(s)
    removed = 0
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=s.lake_bucket, Prefix=prefix
    ):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            client.delete_objects(Bucket=s.lake_bucket, Delete={"Objects": keys})
            removed += len(keys)
    return removed
