import json

import pytest

from rackwatch.etl.ops_sources import (
    WORK_ORDER_SCHEMA,
    flatten_work_orders,
    parse_maintenance,
    parse_safety_log,
)
from rackwatch.schemas import MAINTENANCE, SAFETY_INCIDENTS, WORK_ORDERS

pytestmark = pytest.mark.spark


def test_flatten_work_orders(spark):
    doc = {
        "work_order_id": "WO-1",
        "type": "firmware_update",
        "status": "completed",
        "priority": "medium",
        "asset": {"serial_number": "S1", "rack_id": "s1-100-01", "site": "s1"},
        "timeline": {"opened_at": "2026-07-01T10:00:00Z", "completed_at": "2026-07-01T11:30:00Z"},
        "assigned_to": "T-S1-01",
        "details": {"from_firmware": "FW0001", "to_firmware": "FW0001.1"},
    }
    raw = spark.read.schema(WORK_ORDER_SCHEMA).json(
        spark.sparkContext.parallelize([json.dumps(doc)])
    )
    row = flatten_work_orders(raw).collect()[0]
    assert flatten_work_orders(raw).columns == WORK_ORDERS.column_names
    assert (row.wo_type, row.rack_id, row.serial_number) == ("firmware_update", "s1-100-01", "S1")
    assert (row.from_firmware, row.to_firmware, row.finding) == ("FW0001", "FW0001.1", None)
    assert (row.completed_at - row.opened_at).total_seconds() == 5400


def test_parse_maintenance_handles_deferred_rows(spark):
    header = "maintenance_id,rack_id,site,maintenance_type,scheduled_start,actual_start,actual_end,technician,outcome,downtime_minutes"
    rows = [
        "MX-1,s1-100-01,s1,pdu_check,2026-07-01T01:00:00Z,2026-07-01T01:05:00Z,2026-07-01T02:00:00Z,T-1,completed,20",
        "MX-2,s1-100-02,s1,pdu_check,2026-07-01T02:00:00Z,,,T-2,deferred,0",
    ]
    raw = spark.read.option("header", True).csv(spark.sparkContext.parallelize([header, *rows]))
    out = {r.maintenance_id: r for r in parse_maintenance(raw).collect()}
    assert parse_maintenance(raw).columns == MAINTENANCE.column_names
    assert out["MX-1"].downtime_minutes == 20 and out["MX-1"].actual_end is not None
    assert out["MX-2"].actual_start is None and out["MX-2"].outcome == "deferred"


def test_safety_log_parsing_and_quarantine(spark):
    lines = [
        '2026-07-01T07:00:00Z SHIFT site=s1 lead=T-1 msg="Shift handover"',
        '2026-07-01T08:00:00Z INCIDENT site=s1 rack=s1-100-01 severity=minor category=heat reported_by=T-2 msg="Hot aisle"',
        '2026-07-01T09:00:00Z INCIDENT site=s1 rack=- severity=serious category=lifting reported_by=T-3 msg="Strain"',
        '2026-07-01T10:00:00Z INCIDENT site=s1 rack=s1-100-01 category=heat reported_by=T-2 msg="x"',
        '2026-07-01T11:00:00Z INCIDENT site=s1 rack=s1-100-01 severity=??minor category=heat reported_by=T-2 msg="x"',
        "2026-07-01T12:00:00Z INCIDENT site=s1 rack=s1-",
    ]
    df = spark.createDataFrame(list(enumerate(lines, start=1)), "line_number long, value string")
    good, bad = parse_safety_log(df, "2026-07-01")
    assert good.columns == SAFETY_INCIDENTS.column_names
    incidents = {r.incident_id: r for r in good.collect()}
    assert set(incidents) == {"SI-20260701-0002", "SI-20260701-0003"}
    assert incidents["SI-20260701-0003"].rack_id is None
    assert incidents["SI-20260701-0002"].description == "Hot aisle"
    reasons = {r.line_number: r.reason for r in bad.collect()}
    assert reasons == {4: "missing severity", 5: "bad severity", 6: "missing severity"}
