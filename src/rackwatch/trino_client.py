"""Thin Trino client for the lake catalog (DDL, partition sync and data quality queries)."""

from __future__ import annotations

from typing import Any

import trino

from rackwatch.config import Settings, get_settings


def query(sql: str, params: list[Any] | None = None, settings: Settings | None = None) -> list:
    """Run one statement against Trino and return all rows."""
    s = settings or get_settings()
    conn = trino.dbapi.connect(
        host=s.trino_host, port=s.trino_port, user="rackwatch", catalog="lake", request_timeout=120
    )
    try:
        cur = conn.cursor()
        cur.execute(sql, params) if params else cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()
