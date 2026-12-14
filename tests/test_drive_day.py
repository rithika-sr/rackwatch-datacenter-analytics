import pytest

from rackwatch.etl.drive_day import transform
from rackwatch.schemas import DRIVE_DAY

pytestmark = pytest.mark.spark

COLUMNS = [
    "date", "serial_number", "model", "capacity_bytes", "failure", "datacenter",
    "cluster_id", "vault_id", "pod_id", "pod_slot_num",
    "smart_5_raw", "smart_9_raw", "smart_187_raw", "smart_188_raw",
    "smart_194_raw", "smart_197_raw", "smart_198_raw",
]  # fmt: skip


def _row(serial, model="ST12000NM0008", date="2026-07-01", vault="1160", **kw):
    base = dict(
        date=date, serial_number=serial, model=model, capacity_bytes="12000138625024",
        failure="0", datacenter="sac2", cluster_id="000", vault_id=vault, pod_id="10",
        pod_slot_num="7", smart_5_raw="0", smart_9_raw="40000", smart_187_raw="",
        smart_188_raw="", smart_194_raw="31", smart_197_raw="0", smart_198_raw="0",
    )  # fmt: skip
    base.update(kw)
    return tuple(base[c] for c in COLUMNS)


@pytest.fixture
def curated(spark):
    raw = spark.createDataFrame(
        [
            _row("A1"),
            _row("A2", model="TOSHIBA MG07ACA14TA", failure="1"),
            _row("A3", model="WDC WUH721816ALE6L0", vault=""),
            _row("A4", date="2026-07-02"),
        ],
        COLUMNS,
    )
    return {r.serial_number: r for r in transform(raw, "2026-07-01").collect()}


def test_output_matches_contract(spark):
    raw = spark.createDataFrame([_row("A1")], COLUMNS)
    assert transform(raw, "2026-07-01").columns == DRIVE_DAY.column_names


def test_rows_from_other_days_are_dropped(curated):
    assert set(curated) == {"A1", "A2", "A3"}


def test_manufacturer_from_model_prefix(curated):
    assert curated["A1"].manufacturer == "Seagate"
    assert curated["A2"].manufacturer == "Toshiba"
    assert curated["A3"].manufacturer == "Western Digital"


def test_rack_is_site_vault_pod_and_null_when_incomplete(curated):
    assert curated["A1"].rack_id == "sac2-1160-10"
    assert curated["A3"].rack_id is None


def test_types_and_blank_smart_values(curated):
    r = curated["A2"]
    assert r.failure == 1 and r.capacity_bytes == 12000138625024 and r.pod_slot == 7
    assert r.smart_194_temperature_c == 31
    assert r.smart_187_reported_uncorrectable is None
