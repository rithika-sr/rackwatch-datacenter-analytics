"""Generate one day of SYNTHETIC ops exports and land them in the raw zone.

Outputs, per day ``dt`` (formats chosen to mirror what such systems typically export):

==============================  ==========================  ==============================
raw path                        format                      simulated system
==============================  ==========================  ==============================
work_orders/dt=/                newline-delimited JSON      CMMS / ticketing
maintenance/dt=/                CSV                         maintenance scheduler
safety_logs/dt=/                free-text log lines         site safety log
asset_registry/dt=/racks.csv    CSV                         asset management (racks)
asset_registry/dt=/firmware...  CSV                         asset management (firmware)
==============================  ==========================  ==============================
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import math
import random
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from rackwatch import lake
from rackwatch.config import Settings, get_settings, load_pipeline_config

log = logging.getLogger(__name__)

MAINTENANCE_TYPES = ["power_inspection", "cooling_filter", "chassis_fans", "pdu_check"]
SAFETY_CATEGORIES = {
    "slip_trip": ["Cable tray cover loose in aisle", "Floor tile lifted near cold aisle"],
    "electrical": ["PDU breaker tripped during maintenance", "Exposed conductor on spare PSU"],
    "lifting": ["Strain reported lifting a full chassis", "Lift table used past rated load"],
    "heat": ["Hot aisle above 40C during cooling work", "Technician heat exhaustion symptoms"],
    "laceration": ["Cut on chassis rail edge", "Cut while opening drive carton"],
}
SEVERITIES = ["near_miss", "minor", "moderate", "serious"]
SEVERITY_WEIGHTS = [0.45, 0.4, 0.13, 0.02]


@dataclass
class DriveRef:
    """A drive the simulator needs to reference."""

    serial_number: str
    model: str
    rack_id: str
    site_code: str


@dataclass
class RackRef:
    """A rack (storage pod) present in the day's telemetry."""

    rack_id: str
    site_code: str
    cluster_id: str
    vault_id: str
    pod_id: str
    max_slot: int


@dataclass
class DaySnapshot:
    """What the simulator needs from the real telemetry for one day."""

    dt: str
    racks: list[RackRef]
    models: list[str]
    failures: list[DriveRef] = field(default_factory=list)
    inspections: list[DriveRef] = field(default_factory=list)
    # campaign index -> drives updated today
    firmware_updates: dict[int, list[DriveRef]] = field(default_factory=dict)


# ---------------------------------------------------------------------------- helpers
def stable_int(*parts: Any) -> int:
    """Deterministic non-negative int from ``parts`` (Python's hash() is salted per process)."""
    digest = hashlib.md5("|".join(map(str, parts)).encode(), usedforsecurity=False)
    return int(digest.hexdigest()[:12], 16)


def baseline_firmware(model: str) -> str:
    """Firmware a drive of ``model`` ships with (synthetic, stable per model)."""
    return f"FW{stable_int('fw', model) % 0xFFFF:04X}"


def firmware_versions(campaigns: list[dict[str, Any]], model: str) -> list[str]:
    """Firmware chain for ``model``: baseline, then one version per campaign targeting it."""
    versions = [baseline_firmware(model)]
    for c in campaigns:
        if c["model"] == model:
            versions.append(f"{versions[0]}.{len(versions)}")
    return versions


def campaign_target(campaigns: list[dict[str, Any]], index: int) -> tuple[str, str]:
    """(from_version, to_version) for campaign ``index``."""
    model = campaigns[index]["model"]
    prior = sum(1 for c in campaigns[:index] if c["model"] == model)
    chain = firmware_versions(campaigns, model)
    return chain[prior], chain[prior + 1]


def active_rollouts(campaigns: list[dict[str, Any]], day_index: int) -> dict[int, tuple[int, int]]:
    """Campaigns rolling out on ``day_index``: {campaign index: (rollout day, rollout days)}."""
    active = {}
    for i, c in enumerate(campaigns):
        k = day_index - int(c["start_day"])
        if 0 <= k < int(c["rollout_days"]):
            active[i] = (k, int(c["rollout_days"]))
    return active


def technician(site: str, rng: random.Random) -> str:
    return f"T-{site.upper()}-{rng.randint(1, 18):02d}"


def _ts(d: datetime) -> str:
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


def _day_start(dt: str) -> datetime:
    return datetime.combine(date.fromisoformat(dt), datetime.min.time(), tzinfo=UTC)


def _poisson(lam: float, rng: random.Random) -> int:
    """Knuth's Poisson sampler (fine for the small rates used here)."""
    threshold, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= threshold:
            return k
        k += 1


# ---------------------------------------------------------------------------- generators
def work_orders(snap: DaySnapshot, campaigns: list[dict[str, Any]], seed: int) -> list[dict]:
    """Nested JSON work orders: drive replacements, inspections and firmware updates."""
    rng = random.Random(stable_int(seed, "wo", snap.dt))
    start, end_of_day = _day_start(snap.dt), _day_start(snap.dt) + timedelta(days=1)
    out: list[dict] = []

    def make(kind: str, drive: DriveRef, priority: str, hours: tuple[float, float], details):
        opened = start + timedelta(seconds=rng.randint(0, 86_399))
        done = opened + timedelta(hours=rng.uniform(*hours))
        completed = done if done < end_of_day else None
        out.append(
            {
                "work_order_id": f"WO-{snap.dt.replace('-', '')}-{len(out) + 1:05d}",
                "type": kind,
                "status": "completed" if completed else "in_progress",
                "priority": priority,
                "asset": {
                    "serial_number": drive.serial_number,
                    "rack_id": drive.rack_id,
                    "site": drive.site_code,
                },
                "timeline": {
                    "opened_at": _ts(opened),
                    "completed_at": _ts(completed) if completed else None,
                },
                "assigned_to": technician(drive.site_code, rng),
                "details": details,
            }
        )

    for d in snap.failures:
        replacement = f"{d.serial_number[:4]}R{stable_int('rep', d.serial_number) % 10**7:07d}"
        make("drive_replacement", d, "high", (1, 30), {"replacement_serial": replacement})
    for d in snap.inspections:
        finding = rng.choices(["ok", "reseated", "flagged_for_replacement"], [0.9, 0.08, 0.02])[0]
        make("preventive_inspection", d, "low", (0.2, 3), {"finding": finding})
    for idx, drives in sorted(snap.firmware_updates.items()):
        from_v, to_v = campaign_target(campaigns, idx)
        for d in drives:
            make(
                "firmware_update",
                d,
                "medium",
                (0.1, 2),
                {"from_firmware": from_v, "to_firmware": to_v},
            )
    return out


def maintenance(snap: DaySnapshot, day_index: int, every_days: int, seed: int) -> list[dict]:
    """Scheduled rack maintenance: each rack comes up once every ``every_days`` days."""
    rng = random.Random(stable_int(seed, "mx", snap.dt))
    start = _day_start(snap.dt)
    rows = []
    for rack in sorted(snap.racks, key=lambda r: r.rack_id):
        if stable_int("mx-slot", rack.rack_id) % every_days != day_index % every_days:
            continue
        scheduled = start + timedelta(hours=rng.choice([1, 2, 3, 9, 13, 14]))
        deferred = rng.random() < 0.03
        actual_start = None if deferred else scheduled + timedelta(minutes=rng.randint(-10, 50))
        downtime = 0 if deferred else rng.randint(0, 90)
        actual_end = (
            None if deferred else actual_start + timedelta(minutes=downtime + rng.randint(15, 60))
        )
        rows.append(
            {
                "maintenance_id": f"MX-{snap.dt.replace('-', '')}-{len(rows) + 1:05d}",
                "rack_id": rack.rack_id,
                "site": rack.site_code,
                "maintenance_type": rng.choice(MAINTENANCE_TYPES),
                "scheduled_start": _ts(scheduled),
                "actual_start": _ts(actual_start) if actual_start else "",
                "actual_end": _ts(actual_end) if actual_end else "",
                "technician": technician(rack.site_code, rng),
                "outcome": "deferred" if deferred else "completed",
                "downtime_minutes": downtime,
            }
        )
    return rows


def safety_log(
    snap: DaySnapshot, per_site_day: float, malformed_rate: float, seed: int
) -> list[str]:
    """Free-text safety log: incident lines mixed with shift notes, some lines malformed."""
    rng = random.Random(stable_int(seed, "safety", snap.dt))
    start = _day_start(snap.dt)
    racks_by_site: dict[str, list[str]] = {}
    for r in snap.racks:
        racks_by_site.setdefault(r.site_code, []).append(r.rack_id)
    events: list[tuple[datetime, str]] = []
    for site in sorted(racks_by_site):
        for hour in (7, 19):
            events.append(
                (
                    start + timedelta(hours=hour),
                    f'SHIFT site={site} lead={technician(site, rng)} msg="Shift handover"',
                )
            )
        for _ in range(_poisson(per_site_day, rng)):
            category = rng.choice(sorted(SAFETY_CATEGORIES))
            rack = rng.choice(sorted(racks_by_site[site])) if rng.random() < 0.7 else "-"
            msg = rng.choice(SAFETY_CATEGORIES[category])
            line = (
                f"INCIDENT site={site} rack={rack} "
                f"severity={rng.choices(SEVERITIES, SEVERITY_WEIGHTS)[0]} category={category} "
                f'reported_by={technician(site, rng)} msg="{msg}"'
            )
            if rng.random() < malformed_rate:
                line = _corrupt(line, rng)
            events.append((start + timedelta(seconds=rng.randint(0, 86_399)), line))
    events.sort(key=lambda e: e[0])
    return [f"{_ts(ts)} {text}" for ts, text in events]


def _corrupt(line: str, rng: random.Random) -> str:
    """Break a log line the way hand-typed or truncated logs break."""
    kind = rng.choice(["drop_severity", "bad_severity", "truncate"])
    if kind == "drop_severity":
        return " ".join(p for p in line.split(" ") if not p.startswith("severity="))
    if kind == "bad_severity":
        return line.replace("severity=", "severity=??", 1)
    return line[: max(20, len(line) // 3)]


def racks_csv_rows(snap: DaySnapshot) -> list[dict]:
    """Rack registry rows. Attributes not in the telemetry are synthetic but stable per rack."""
    rows = []
    for r in sorted(snap.racks, key=lambda r: r.rack_id):
        h = stable_int("rack", r.rack_id)
        rows.append(
            {
                "rack_id": r.rack_id,
                "site": r.site_code,
                "cluster_id": r.cluster_id,
                "vault_id": r.vault_id,
                "pod_id": r.pod_id,
                "row_label": f"R{h % 40 + 1:02d}",
                "drive_slots": max(60, r.max_slot + 1),
                "power_budget_kw": [7.5, 10.0, 12.5][h % 3],
                "commissioned_on": (date(2016, 1, 1) + timedelta(days=h % 3000)).isoformat(),
            }
        )
    return rows


MAINTENANCE_COLUMNS = [
    "maintenance_id", "rack_id", "site", "maintenance_type", "scheduled_start", "actual_start",
    "actual_end", "technician", "outcome", "downtime_minutes",
]  # fmt: skip


def _csv_bytes(rows: list[dict], columns: list[str] | None = None) -> bytes:
    """CSV with a header row, even when there are no rows (an empty day is still a file)."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns or list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode()


def render_day(snap: DaySnapshot, cfg: dict[str, Any], start_date: str) -> dict[str, bytes]:
    """All raw files for one day, keyed by lake key (relative to the bucket)."""
    day_index = (date.fromisoformat(snap.dt) - date.fromisoformat(start_date)).days
    seed = int(cfg["seed"])
    campaigns = cfg["firmware_campaigns"]
    dt, compact = snap.dt, snap.dt.replace("-", "")
    wos = work_orders(snap, campaigns, seed)
    files = {
        f"raw/work_orders/dt={dt}/work_orders_{compact}.jsonl": "\n".join(
            json.dumps(w, separators=(",", ":")) for w in wos
        ).encode(),
        f"raw/maintenance/dt={dt}/maintenance_{compact}.csv": _csv_bytes(
            maintenance(snap, day_index, int(cfg["scheduled_maintenance_every_days"]), seed),
            MAINTENANCE_COLUMNS,
        ),
        f"raw/safety_logs/dt={dt}/safety_{compact}.log": "\n".join(
            safety_log(
                snap,
                float(cfg["safety_incidents_per_site_day"]),
                float(cfg["malformed_log_rate"]),
                seed,
            )
        ).encode(),
        f"raw/asset_registry/dt={dt}/racks.csv": _csv_bytes(racks_csv_rows(snap)),
        f"raw/asset_registry/dt={dt}/firmware_baseline.csv": _csv_bytes(
            [{"model": m, "baseline_firmware": baseline_firmware(m)} for m in sorted(snap.models)]
        ),
    }
    return files


# ---------------------------------------------------------------------------- spark side
def snapshot_from_lake(spark, dt: str, cfg: dict[str, Any], start_date: str, settings: Settings):
    """Collect the small slices of the day's real telemetry the simulator needs."""
    from pyspark.sql import functions as F

    day_index = (date.fromisoformat(dt) - date.fromisoformat(start_date)).days
    drives = spark.read.parquet(lake.partition(lake.CURATED, "drive_day", dt, settings)).where(
        F.col("rack_id").isNotNull()
    )
    to_ref = lambda rows: [  # noqa: E731
        DriveRef(r.serial_number, r.model, r.rack_id, r.site_code) for r in rows
    ]
    cols = ["serial_number", "model", "rack_id", "site_code"]

    racks = [
        RackRef(r.rack_id, r.site_code, r.cluster_id, r.vault_id, r.pod_id, r.max_slot or 0)
        for r in drives.groupBy("rack_id", "site_code", "cluster_id", "vault_id", "pod_id")
        .agg(F.max("pod_slot").alias("max_slot"))
        .collect()
    ]
    models = [r.model for r in drives.select("model").distinct().collect()]
    failures = to_ref(drives.where("failure = 1").select(*cols).collect())
    rate_ppm = int(float(cfg["preventive_inspection_rate"]) * 1_000_000)
    inspections = to_ref(
        drives.where(
            (F.col("failure") == 0)
            & (
                F.pmod(F.xxhash64("serial_number", F.lit(dt), F.lit(cfg["seed"])), F.lit(1_000_000))
                < rate_ppm
            )
        )
        .select(*cols)
        .collect()
    )
    updates = {}
    for idx, (k, n) in active_rollouts(cfg["firmware_campaigns"], day_index).items():
        model = cfg["firmware_campaigns"][idx]["model"]
        updates[idx] = to_ref(
            drives.where(
                (F.col("model") == model)
                & (F.pmod(F.xxhash64("serial_number", F.lit(idx)), F.lit(n)) == k)
            )
            .select(*cols)
            .collect()
        )
    return DaySnapshot(dt, racks, models, failures, inspections, updates)


def run(spark, dt: str, settings: Settings | None = None) -> dict[str, int]:
    """Generate and land the day's synthetic exports; returns bytes written per file."""
    s = settings or get_settings()
    cfg = load_pipeline_config()
    start_date = str(cfg["backblaze"]["start_date"])
    snap = snapshot_from_lake(spark, dt, cfg["simulate"], start_date, s)
    written = {}
    for source in ("work_orders", "maintenance", "safety_logs", "asset_registry"):
        lake.delete_prefix(f"raw/{source}/dt={dt}/", s)
    for key, payload in render_day(snap, cfg["simulate"], start_date).items():
        lake.put_bytes(payload, key, s)
        written[key] = len(payload)
    log.info(
        "simulated dt=%s failures=%d inspections=%d firmware_updates=%d racks=%d",
        dt,
        len(snap.failures),
        len(snap.inspections),
        sum(len(v) for v in snap.firmware_updates.values()),
        len(snap.racks),
    )
    return written


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.simulate.ops_sources --dt YYYY-MM-DD``."""
    from rackwatch.spark import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    run(build_spark("rackwatch-simulate", settings), args.dt, settings)


if __name__ == "__main__":
    main()
