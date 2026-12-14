"""Integration tests for the warehouse SQL (SCD2, idempotent reloads, marts).

Needs a Postgres the ``rackwatch`` user can create databases in: the Compose stack
(``WAREHOUSE_PORT=5433 pytest -m warehouse``) or the CI service container.
"""

import dataclasses
import os
import uuid

import psycopg
import pytest

from rackwatch.config import Settings
from rackwatch.warehouse import load as wh

pytestmark = pytest.mark.warehouse

DRIVE_COLS = (
    "obs_date, serial_number, model, manufacturer, capacity_bytes, failure, site_code, "
    "cluster_id, vault_id, pod_id, pod_slot, rack_id, smart_5_reallocated_sectors, "
    "smart_9_power_on_hours, smart_187_reported_uncorrectable, smart_188_command_timeouts, "
    "smart_194_temperature_c, smart_197_pending_sectors, smart_198_offline_uncorrectable"
)


@pytest.fixture(scope="module")
def settings():
    base = Settings(
        wh_host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        wh_port=int(os.environ.get("WAREHOUSE_PORT", "5433")),
    )
    name = f"wh_test_{uuid.uuid4().hex[:8]}"
    admin = psycopg.connect(base.wh_dsn, autocommit=True)
    admin.execute(f"CREATE DATABASE {name}")
    s = dataclasses.replace(base, wh_db=name)
    wh.ensure_schema(s)
    yield s
    admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    admin.close()


def drive(dt, serial, rack="s1-100-01", model="M1", failure=0, slot=1, temp=30):
    vault, pod = rack.split("-")[1:]
    return (dt, serial, model, "Seagate", 12_000_000_000_000, failure, "sac0", "000",
            vault, pod, slot, rack, 0, 1000, None, None, temp, 0, 0)  # fmt: skip


def stage(settings, dt, drives, work_orders=()):
    """Write staging rows directly (the Spark stage step is covered by the e2e run)."""
    with wh.connect(settings) as conn:
        for t in ("stg_drive_day", "stg_work_order", "stg_maintenance", "stg_safety_incident",
                  "stg_rack", "stg_firmware_baseline"):  # fmt: skip
            conn.execute(f"TRUNCATE staging.{t}")
        with conn.cursor() as cur:
            cur.executemany(
                f"INSERT INTO staging.stg_drive_day ({DRIVE_COLS}) VALUES ({', '.join(['%s'] * 19)})",
                drives,
            )
            cur.executemany(
                "INSERT INTO staging.stg_rack VALUES (%s, 'sac0', '000', %s, %s, 'R01', 60, 10.0, '2020-01-01')",
                [(r, r.split("-")[1], r.split("-")[2]) for r in {d[11] for d in drives}],
            )
            cur.executemany(
                "INSERT INTO staging.stg_firmware_baseline VALUES (%s, %s)",
                [("M1", "FW0001"), ("M2", "FW0002")],
            )
            cur.executemany(
                "INSERT INTO staging.stg_work_order (work_order_id, wo_type, status, site_code, "
                "rack_id, serial_number, opened_at, completed_at, from_firmware, to_firmware) "
                "VALUES (%s, %s, 'completed', 'sac0', %s, %s, %s::date + time '10:00', "
                "%s::date + time '11:00', %s, %s)",
                work_orders,
            )


def versions(settings, serial):
    with wh.connect(settings) as conn:
        return conn.execute(
            "SELECT firmware_version, rack_id, valid_from::text, valid_to::text, is_current, "
            "change_reason FROM dw.dim_drive WHERE serial_number = %s ORDER BY valid_from",
            (serial,),
        ).fetchall()


def test_first_day_creates_one_version_per_drive(settings):
    stage(settings, "2026-07-01", [drive("2026-07-01", "A"), drive("2026-07-01", "B")])
    stats = wh.load("2026-07-01", settings)
    assert stats["drive_rows"] == 2 and stats["new_drive_versions"] == 2
    assert versions(settings, "A") == [
        ("FW0001", "s1-100-01", "2026-07-01", "9999-12-31", True, "new")
    ]


def test_firmware_update_and_rack_move_open_new_versions(settings):
    stage(
        settings,
        "2026-07-02",
        [drive("2026-07-02", "A"), drive("2026-07-02", "B", rack="s1-100-02")],
        work_orders=[
            (
                "WO-1",
                "firmware_update",
                "s1-100-01",
                "A",
                "2026-07-02",
                "2026-07-02",
                "FW0001",
                "FW0001.1",
            )
        ],
    )
    stats = wh.load("2026-07-02", settings)
    assert stats["new_drive_versions"] == 2
    assert versions(settings, "A") == [
        ("FW0001", "s1-100-01", "2026-07-01", "2026-07-02", False, "new"),
        ("FW0001.1", "s1-100-01", "2026-07-02", "9999-12-31", True, "firmware"),
    ]
    assert [v[5] for v in versions(settings, "B")] == ["new", "rack_move"]


def test_facts_join_the_version_valid_on_their_day(settings):
    with wh.connect(settings) as conn:
        rows = conn.execute(
            "SELECT f.date_key, d.firmware_version FROM dw.fact_drive_day f "
            "JOIN dw.dim_drive d USING (drive_key) WHERE d.serial_number = 'A' ORDER BY 1"
        ).fetchall()
    assert rows == [(20260701, "FW0001"), (20260702, "FW0001.1")]


def test_rerunning_latest_day_is_idempotent(settings):
    before = versions(settings, "A"), versions(settings, "B")
    wh.load("2026-07-02", settings)
    assert (versions(settings, "A"), versions(settings, "B")) == before
    with wh.connect(settings) as conn:
        n = conn.execute("SELECT count(*) FROM dw.fact_drive_day").fetchone()[0]
        wo = conn.execute("SELECT drive_key IS NOT NULL FROM dw.fact_work_order").fetchall()
    assert n == 4 and wo == [(True,)]


def test_out_of_order_day_is_refused(settings):
    stage(settings, "2026-07-05", [drive("2026-07-05", "A")])
    with pytest.raises(wh.LoadOrderError):
        wh.load("2026-07-05", settings)


def test_staging_for_another_day_is_refused(settings):
    stage(settings, "2026-07-02", [drive("2026-07-02", "A")])
    with pytest.raises(RuntimeError, match="staging holds"):
        wh.load("2026-07-03", settings)


def test_marts_aggregate_the_day(settings):
    stage(
        settings,
        "2026-07-03",
        [
            drive("2026-07-03", "A", failure=1, temp=40),
            drive("2026-07-03", "B", rack="s1-100-02", temp=30),
        ],
    )
    wh.load("2026-07-03", settings)
    wh.refresh_marts("2026-07-03", settings)
    with wh.connect(settings) as conn:
        health = conn.execute(
            "SELECT drive_count, failures, annualized_failure_pct, avg_temperature_c "
            "FROM mart.equipment_health_daily WHERE full_date = '2026-07-03'"
        ).fetchone()
        cap = conn.execute(
            "SELECT racks, drive_slots, drives_in_slots FROM mart.capacity_by_site_daily"
        ).fetchone()
        risk = conn.execute(
            "SELECT rack_id, failures_30d, risk_score FROM mart.rack_risk ORDER BY 3 DESC"
        ).fetchall()
        fw = conn.execute(
            "SELECT firmware_version, drives FROM mart.firmware_mix_daily ORDER BY 1"
        ).fetchall()
    assert health[:3] == (2, 1, 18250) and float(health[3]) == 35.0
    assert cap == (2, 120, 2)
    assert risk[0][:2] == ("s1-100-01", 1)
    assert fw == [("FW0001", 1), ("FW0001.1", 1)]


def test_split_steps():
    steps = wh.split_steps("-- step: a\nSELECT 1;\n-- step: b\nSELECT 2;")
    assert steps == [("a", "SELECT 1;"), ("b", "SELECT 2;")]


def test_check_load_order():
    from datetime import date

    wh.check_load_order(None, date(2026, 7, 9))
    wh.check_load_order(date(2026, 7, 1), date(2026, 7, 2))
    wh.check_load_order(date(2026, 7, 1), date(2026, 7, 1))
    with pytest.raises(wh.LoadOrderError):
        wh.check_load_order(date(2026, 7, 2), date(2026, 7, 1))
