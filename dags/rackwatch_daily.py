"""Daily pipeline: land the day's sources, curate them, gate on quality, load the warehouse.

One run processes one business day (``dt``) end to end::

    land_backblaze -> curate_drive_day (heavy Spark job) --+
    simulate_ops_sources -> curate_ops_sources (light) ----+-> [inject_fault] -> sync_lake_catalog
        -> dq_gate -> stage_warehouse -> load_warehouse -> refresh_marts

The quality gate is the only way into the warehouse: if a blocking check fails, the load
tasks never run and an alert is raised. Runs are serialised (``max_active_runs=1``)
because the drive dimension keeps history and must be built day by day.

The schedule covers the replayed Backblaze window. Backfill it with
``airflow backfill create --dag-id rackwatch_daily --from-date ... --to-date ...`` or run
one day from the UI with the ``dt`` parameter.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, task

from rackwatch.alerting import airflow_failure_callback

# The business day: the `dt` param if given, else the run's logical date. Manual runs in
# Airflow 3 have no logical date, so fall back to run_after.
DT = "{{ params.dt or (dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d') }}"

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": airflow_failure_callback,
}

with DAG(
    dag_id="rackwatch_daily",
    description="Drive telemetry + ops sources -> S3 lake -> quality gate -> star schema",
    schedule="@daily",
    start_date=datetime(2026, 7, 1),
    end_date=datetime(2026, 8, 4),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "dt": Param(None, type=["null", "string"], description="Business day YYYY-MM-DD"),
        # Game-day testing: corrupt the curated day on purpose to prove the gate blocks it.
        "fault": Param(
            None,
            type=["null", "string"],
            enum=[None, "failure_spike", "duplicates", "orphan_work_orders"],
            description="Inject a data fault before the quality gate (testing only)",
        ),
    },
    tags=["rackwatch", "batch"],
    doc_md=__doc__,
) as dag:

    ensure_schema = BashOperator(
        task_id="ensure_warehouse_schema",
        bash_command="python -m rackwatch.warehouse.load schema",
    )
    land = BashOperator(
        task_id="land_backblaze",
        bash_command=f"python -m rackwatch.ingest.land --dt {DT}",
    )
    curate_drives = BashOperator(
        task_id="curate_drive_day",
        bash_command=f"python -m rackwatch.etl.drive_day --dt {DT}",
    )
    simulate = BashOperator(
        task_id="simulate_ops_sources",
        bash_command=f"python -m rackwatch.simulate.ops_sources --dt {DT}",
    )
    curate_ops = BashOperator(
        task_id="curate_ops_sources",
        bash_command=f"python -m rackwatch.etl.ops_sources --dt {DT}",
    )
    inject_fault = BashOperator(
        task_id="inject_fault",
        bash_command=(
            "{% if params.fault %}"
            f"python -m rackwatch.ops.inject_fault --dt {DT} --kind {{{{ params.fault }}}}"
            "{% else %}echo 'no fault requested'{% endif %}"
        ),
        retries=0,
    )
    sync_catalog = BashOperator(
        task_id="sync_lake_catalog",
        bash_command="python -m rackwatch.catalog",
    )

    # Quality gates never retry: a data problem does not fix itself on a second look.
    @task(retries=0)
    def dq_gate(dt: str, dag_run_id: str) -> int:
        """Block the load when a data quality check with severity 'error' fails."""
        from rackwatch.quality.gate import enforce

        return len(enforce(dt, dag_run_id))

    stage = BashOperator(
        task_id="stage_warehouse",
        bash_command=f"python -m rackwatch.warehouse.load stage --dt {DT}",
    )
    load = BashOperator(
        task_id="load_warehouse",
        bash_command=f"python -m rackwatch.warehouse.load load --dt {DT}",
    )
    marts = BashOperator(
        task_id="refresh_marts",
        bash_command=f"python -m rackwatch.warehouse.load marts --dt {DT}",
    )

    gate = dq_gate(DT, "{{ run_id }}")
    ensure_schema >> land >> curate_drives >> simulate >> curate_ops >> inject_fault >> sync_catalog
    sync_catalog >> gate >> stage >> load >> marts
