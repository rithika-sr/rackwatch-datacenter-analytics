import pytest

from rackwatch.ops.inject_fault import duplicates, failure_spike, orphan_work_orders

pytestmark = pytest.mark.spark


@pytest.fixture
def drives(spark):
    return spark.createDataFrame(
        [(f"S{i:03d}", 1 if i == 0 else 0) for i in range(50)], "serial_number string, failure int"
    )


def test_failure_spike_flips_exactly_n_healthy_drives(drives):
    out = failure_spike(drives, n=10)
    assert out.count() == 50
    assert out.where("failure = 1").count() == 11


def test_duplicates_append_rows(drives):
    out = duplicates(drives, n=5)
    assert out.count() == 55
    assert out.select("serial_number").distinct().count() == 50


def test_orphan_work_orders_point_at_unknown_rack(spark):
    orders = spark.createDataFrame(
        [("WO-1", "s1-1-1"), ("WO-2", "s1-1-2")], "work_order_id string, rack_id string"
    )
    out = orphan_work_orders(orders, n=1)
    assert out.count() == 3
    assert out.where("rack_id = 'zzz9-9999-99'").count() == 1
