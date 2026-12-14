"""End-to-end smoke test of the lake path on a tiny SYNTHETIC Backblaze-shaped file.

land -> curate_drive_day -> simulate ops sources -> curate ops sources, against a local
LAKE_ROOT instead of S3. Trino and Postgres are covered by the warehouse tests and the
Compose stack.
"""

import csv
import json
from pathlib import Path

import pytest

from rackwatch.config import Settings
from rackwatch.etl import drive_day, ops_sources
from rackwatch.ingest.land import land_backblaze
from rackwatch.simulate import ops_sources as simulator

pytestmark = pytest.mark.spark

DT = "2026-07-01"
HEADER = [
    "date", "serial_number", "model", "capacity_bytes", "failure", "datacenter", "cluster_id",
    "vault_id", "pod_id", "pod_slot_num", "is_legacy_format",
    *[f"smart_{n}_{k}" for n in (1, 5, 9, 187, 188, 194, 197, 198) for k in ("normalized", "raw")],
]  # fmt: skip


def write_fixture(path: Path) -> None:
    """3 racks x 60 drives; 2 failures. Values are made up, the shape matches Backblaze."""
    path.parent.mkdir(parents=True)
    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(HEADER)
        for pod in range(3):
            for slot in range(60):
                serial = f"SYN{pod}{slot:03d}"
                failure = 1 if (pod, slot) in {(0, 5), (2, 40)} else 0
                smart = ["100", "0"] * 8
                smart[5] = str(20_000 + slot)  # smart_9_raw (power-on hours)
                smart[11] = str(28 + slot % 10)  # smart_194_raw (temperature)
                w.writerow([DT, serial, "ST12000NM0008", "12000138625024", failure, "sac0",
                            "000", "1000", f"{pod:02d}", slot, "false", *smart])  # fmt: skip


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DOWNLOADS_DIR", str(tmp_path / "downloads"))
    write_fixture(tmp_path / "downloads" / "backblaze" / f"{DT}.csv")
    return Settings()


def test_lake_pipeline_end_to_end(spark, settings):
    land_backblaze(DT, settings)
    assert drive_day.run(spark, DT, settings) == 180

    written = simulator.run(spark, DT, settings)
    wo_key = next(k for k in written if k.startswith("raw/work_orders/"))
    orders = [json.loads(x) for x in (Path(settings.lake_root) / wo_key).read_text().splitlines()]
    assert {o["asset"]["serial_number"] for o in orders if o["type"] == "drive_replacement"} == {
        "SYN0005",
        "SYN2040",
    }

    counts = ops_sources.run(spark, DT, settings)
    assert counts["racks"] == 3
    assert counts["work_orders"] == len(orders)
    assert counts["firmware_baseline"] == 1

    curated = spark.read.parquet(f"{settings.lake_root}/curated/drive_day/dt={DT}")
    assert curated.where("failure = 1").count() == 2
    assert curated.select("rack_id").distinct().count() == 3

    # Re-running the day replaces its partitions instead of appending to them.
    drive_day.run(spark, DT, settings)
    assert spark.read.parquet(f"{settings.lake_root}/curated/drive_day/dt={DT}").count() == 180
