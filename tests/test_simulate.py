import json
import re

from rackwatch.etl.ops_sources import SAFETY_PATTERN
from rackwatch.simulate.ops_sources import (
    DaySnapshot,
    DriveRef,
    RackRef,
    active_rollouts,
    baseline_firmware,
    campaign_target,
    maintenance,
    render_day,
    safety_log,
)

CFG = {
    "seed": 7,
    "firmware_campaigns": [
        {"start_day": 2, "model": "M1", "rollout_days": 2},
        {"start_day": 6, "model": "M1", "rollout_days": 1},
    ],
    "safety_incidents_per_site_day": 3.0,
    "malformed_log_rate": 0.0,
    "scheduled_maintenance_every_days": 30,
}
RACKS = [RackRef(f"s1-100-{i:02d}", "s1", "000", "100", f"{i:02d}", 59) for i in range(60)]


def snapshot(dt="2026-07-03", **kw):
    snap = DaySnapshot(dt=dt, racks=RACKS, models=["M1", "M2"])
    for k, v in kw.items():
        setattr(snap, k, v)
    return snap


def test_render_is_deterministic():
    snap = snapshot(failures=[DriveRef("S1", "M1", "s1-100-01", "s1")])
    assert render_day(snap, CFG, "2026-07-01") == render_day(snap, CFG, "2026-07-01")


def test_each_failure_gets_a_replacement_work_order_for_the_same_drive():
    failed = [DriveRef("S1", "M1", "s1-100-01", "s1"), DriveRef("S2", "M2", "s1-100-02", "s1")]
    files = render_day(snapshot(failures=failed), CFG, "2026-07-01")
    key = next(k for k in files if k.startswith("raw/work_orders/"))
    orders = [json.loads(line) for line in files[key].decode().splitlines()]
    replacements = [o for o in orders if o["type"] == "drive_replacement"]
    assert [(o["asset"]["serial_number"], o["asset"]["rack_id"]) for o in replacements] == [
        ("S1", "s1-100-01"),
        ("S2", "s1-100-02"),
    ]
    for o in replacements:
        assert (o["status"] == "completed") == (o["timeline"]["completed_at"] is not None)


def test_firmware_chain_and_campaign_targets():
    base = baseline_firmware("M1")
    assert campaign_target(CFG["firmware_campaigns"], 0) == (base, f"{base}.1")
    assert campaign_target(CFG["firmware_campaigns"], 1) == (f"{base}.1", f"{base}.2")


def test_active_rollouts():
    campaigns = CFG["firmware_campaigns"]
    assert active_rollouts(campaigns, 1) == {}
    assert active_rollouts(campaigns, 2) == {0: (0, 2)}
    assert active_rollouts(campaigns, 3) == {0: (1, 2)}
    assert active_rollouts(campaigns, 6) == {1: (0, 1)}


def test_every_rack_is_maintained_once_per_cycle():
    seen = []
    for day in range(30):
        seen += [r["rack_id"] for r in maintenance(snapshot(), day, 30, seed=7)]
    assert sorted(seen) == sorted(r.rack_id for r in RACKS)


def test_safety_log_has_incidents_and_shift_notes():
    lines = safety_log(snapshot(), per_site_day=3.0, malformed_rate=0.0, seed=7)
    assert sum(" SHIFT " in line for line in lines) == 2
    assert any(" INCIDENT " in line for line in lines)
    assert lines == sorted(lines)  # chronological


def test_malformed_lines_never_match_the_incident_format():
    lines = safety_log(snapshot(), per_site_day=20.0, malformed_rate=1.0, seed=7)
    incidents = [line for line in lines if "SHIFT" not in line]
    assert incidents
    assert not any(re.match(SAFETY_PATTERN, line) for line in incidents)


def test_empty_maintenance_day_still_has_a_header():
    files = render_day(snapshot(racks=RACKS[:1]), CFG, "2026-07-01")
    body = next(v for k, v in files.items() if k.startswith("raw/maintenance/")).decode()
    assert body.startswith("maintenance_id,rack_id,site,")
