"""DAG integrity tests. Run inside the Airflow image (`make test-dags`) and in CI."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"rackwatch_daily"}


def test_quality_gate_sits_between_lake_and_warehouse(dagbag):
    dag = dagbag.get_dag("rackwatch_daily")
    order = [
        "ensure_warehouse_schema", "land_backblaze", "curate_drive_day", "simulate_ops_sources",
        "curate_ops_sources", "inject_fault", "sync_lake_catalog", "dq_gate", "stage_warehouse",
        "load_warehouse", "refresh_marts",
    ]  # fmt: skip
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_runs_are_serialised_for_scd2(dagbag):
    assert dagbag.get_dag("rackwatch_daily").max_active_runs == 1


def test_every_task_alerts_on_failure(dagbag):
    for t in dagbag.get_dag("rackwatch_daily").tasks:
        assert t.on_failure_callback, f"{t.task_id} has no failure callback"


def test_quality_gate_does_not_retry(dagbag):
    assert dagbag.get_dag("rackwatch_daily").get_task("dq_gate").retries == 0


def test_fault_injection_is_off_by_default(dagbag):
    dag = dagbag.get_dag("rackwatch_daily")
    assert dag.params["fault"] is None
    assert "params.fault" in dag.get_task("inject_fault").bash_command
