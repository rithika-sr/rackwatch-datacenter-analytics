# RackWatch

**Data center operations analytics: real telemetry from ~355,000 hard drives plus work orders, maintenance and safety logs, unified by PySpark ETL into an S3 data lake and a star-schema warehouse, with Airflow-scheduled data quality gates, alerting and self-service dashboards.**

[![CI](https://github.com/rithika-sr/rackwatch-datacenter-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/rithika-sr/rackwatch-datacenter-analytics/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![License](https://img.shields.io/badge/license-MIT-green)

> **Data.** Drive telemetry is **real** ([Backblaze Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data)). Work orders, maintenance, safety logs and the rack registry are **synthetic**, generated around the real drives (see [Data](#data)).
>
> **Runs locally.** Every AWS-shaped piece has a local stand-in, so the whole platform runs on a laptop for free: MinIO for S3, local Spark for the EMR and Glue jobs, a Hive file metastore and Trino for the Glue Data Catalog and Athena, Postgres for Redshift, and Metabase for the BI layer. See [Local stand-ins](#local-stand-ins-for-cloud-services).

---

## Contents

- [Why this exists](#why-this-exists)
- [Architecture](#architecture)
- [Data model](#data-model)
- [Tech stack](#tech-stack)
- [Quickstart](#quickstart)
- [Results](#results)
- [Design decisions and tradeoffs](#design-decisions-and-tradeoffs)
- [Data](#data)
- [Local stand-ins for cloud services](#local-stand-ins-for-cloud-services)
- [Limitations and next steps](#limitations-and-next-steps)
- [Project structure](#project-structure)

---

## Why this exists

Data center operations data is fragmented. Drive health lives in telemetry exports, repairs in a ticketing system, scheduled work in a maintenance planner, safety events in free-text logs, and rack locations in an asset registry. Each system has its own format and its own idea of an ID. Questions that sound simple, like *which racks should we inspect first?*, *is this drive model failing more than it should?* or *how full is each site?*, need all of it joined together and trusted.

RackWatch is a small but complete version of that platform. Each day it lands every source in a data lake, curates it into typed, partitioned tables, checks it with a quality gate, and loads the result into a star schema. Dashboards on that schema answer equipment health and capacity questions without anyone writing SQL.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        BB["Backblaze Drive Stats<br/>daily CSV, ~355K drives<br/>(real)"]
        SIM["Ops source simulator<br/>work orders · maintenance<br/>safety logs · rack registry<br/>(synthetic)"]
    end

    subgraph Lake["S3 data lake (MinIO locally)"]
        RAW[("raw/<br/>files as exported<br/>CSV · JSON · text")]
        CUR[("curated/<br/>typed Parquet<br/>partitioned by dt")]
        QUA[("quarantine/<br/>unparseable lines")]
    end

    subgraph Compute["PySpark"]
        HEAVY["Heavy job<br/>drive telemetry<br/>(EMR-style)"]
        LIGHT["Light jobs<br/>JSON · CSV · log parsing<br/>(Glue-style)"]
    end

    CAT["Hive metastore + Trino<br/>lake catalog and SQL<br/>(Glue Catalog + Athena role)"]
    DQ{"Quality gate<br/>15 checks"}

    subgraph WH["Warehouse (Postgres · Redshift role)"]
        STG[("staging")]
        STAR[("dw: star schema<br/>SCD2 dim_drive")]
        MART[("mart: health ·<br/>capacity · risk")]
        OPS[("ops: dq_results ·<br/>alerts · load_audit")]
    end

    BI["Metabase<br/>self-service dashboards"]
    AF["Airflow<br/>rackwatch_daily"]
    HOOK["Webhook<br/>(optional)"]

    BB --> RAW
    SIM --> RAW
    RAW --> HEAVY --> CUR
    RAW --> LIGHT --> CUR
    LIGHT --> QUA
    CUR --- CAT
    CAT --> DQ
    DQ -- pass --> STG --> STAR --> MART
    DQ -. results .-> OPS
    DQ -. fail: block load .-> HOOK
    MART --> BI
    OPS --> BI
    AF -. schedules .-> Compute
    AF -. schedules .-> DQ
```

### The daily run

One Airflow DAG run processes one business day (`dt`) end to end:

![rackwatch_daily DAG](docs/airflow-dag.png)

| Task | What it does | Code |
|---|---|---|
| `ensure_warehouse_schema` | Idempotent DDL for staging, dimensions, facts, marts and ops tables. | `warehouse/sql/schema.sql` |
| `land_backblaze` | Uploads the day's Backblaze CSV to `raw/backblaze/dt=…/`, byte for byte. Raw is immutable, so every curated table can be rebuilt from it. | `ingest/land.py` |
| `curate_drive_day` | **Heavy Spark job.** Reads the ~190-column CSV as strings, keeps the 7 SMART attributes that matter, types everything, derives rack and manufacturer, and writes `curated/drive_day/dt=…/`. | `etl/drive_day.py` |
| `simulate_ops_sources` | Generates the day's synthetic exports from the real telemetry: a replacement work order for every drive that really failed, inspections, firmware campaigns, maintenance windows, safety logs and the rack registry. | `simulate/ops_sources.py` |
| `curate_ops_sources` | **Light Spark jobs**, one per source: flattens nested JSON work orders, types the maintenance CSV, regex-parses the safety log, and quarantines lines that don't parse. | `etl/ops_sources.py` |
| `sync_lake_catalog` | Registers new `dt` partitions with Trino's Hive catalog so the lake is queryable with SQL. | `catalog.py` |
| `dq_gate` | Runs 15 checks on the day through Trino. Writes every result to `ops.dq_results`. On failure it raises an alert, and if a check is blocking it **stops the load**. Never retries. | `quality/gate.py` |
| `stage_warehouse` | Spark copies the day's curated tables into `staging.*` over JDBC. | `warehouse/load.py` |
| `load_warehouse` | One transaction: SCD1 racks, SCD2 drives, then replaces the day's fact rows. Refuses out-of-order days. | `warehouse/sql/load_day.sql` |
| `refresh_marts` | Recomputes the day's mart rows and rebuilds the rack-risk ranking. | `warehouse/sql/marts.sql` |

Every task has an `on_failure_callback` that writes to `ops.alerts` and posts to an optional Slack-compatible webhook. Runs are serialised (`max_active_runs=1`) because the drive dimension keeps history and has to be built day by day.

### Quality gate

| Check | Table(s) | Severity |
|---|---|---|
| Row count ≥ 100,000 | drive_day | error |
| Freshness: newest telemetry in the lake is for the day being loaded | drive_day | error |
| Null rate of required columns = 0 | drive_day | error |
| Duplicate keys = 0 | drive_day, work_orders | error |
| Null required fields = 0 | work_orders, maintenance, safety_incidents | error |
| Referential integrity: every rack and drive referenced exists that day | drive_day, work_orders, maintenance, safety_incidents | error |
| Daily failure rate within mean ± 3σ of the trailing 30 days (skipped until 7 days of history) | drive_day | error |
| Safety-log quarantine rate ≤ 10% | safety_incidents | warn |

`error` failures block the warehouse load. `warn` failures only alert. The warehouse does not enforce foreign keys on the large facts (Redshift doesn't either), so these referential checks are what keep the star schema consistent.

---

## Data model

A Kimball star schema. Details, load mechanics and the Redshift distribution and sort keys are in [docs/warehouse.md](docs/warehouse.md).

```mermaid
erDiagram
    dim_date ||--o{ fact_drive_day : ""
    dim_drive ||--o{ fact_drive_day : ""
    dim_rack ||--o{ fact_drive_day : ""
    dim_site ||--o{ dim_rack : ""
    dim_rack ||--o{ fact_work_order : ""
    dim_drive ||--o{ fact_work_order : ""
    dim_rack ||--o{ fact_maintenance : ""
    dim_site ||--o{ fact_safety_incident : ""
```

| Table | Grain | Notes |
|---|---|---|
| `fact_drive_day` | one drive, one day | failure flag + SMART attributes; Redshift `DISTKEY(drive_key) SORTKEY(date_key)` |
| `fact_work_order` | one work order | type, priority, hours to complete, firmware from → to |
| `fact_maintenance` | one maintenance window | start delay, downtime, deferred or completed |
| `fact_safety_incident` | one incident | severity, category, optional rack |
| `dim_drive` | one version of a drive | **SCD type 2**: a new version opens when firmware, rack or model/capacity changes |
| `dim_rack` | one storage pod | SCD type 1: site, row, slots, power budget |
| `mart.equipment_health_daily` | day × site × model | drives, failures, annualized failure rate, temperature, SMART warnings |
| `mart.capacity_by_site_daily` | day × site | racks, slots, utilization, raw PB, maintenance, work orders, incidents |
| `mart.firmware_mix_daily` | day × model × firmware | firmware campaign progress |
| `mart.rack_risk` | rack (latest day) | 10 × failures in 30 days + drives with sector warnings |

**Annualized failure rate** follows Backblaze's definition: `failures / drive_days × 365 × 100`.

---

## Tech stack

| Layer | Tools |
|---|---|
| ETL | PySpark 3.5 (local mode; s3a connector) |
| Data lake | S3 API on MinIO, Parquet (zstd), `dt` partitions |
| Lake catalog and SQL | Trino 484 with the Hive connector and a file metastore stored in the bucket |
| Warehouse | PostgreSQL 17 (star schema, SCD2) |
| Orchestration | Apache Airflow 3.4 (LocalExecutor) |
| BI | Metabase 0.65, provisioned through its REST API |
| Quality and alerting | Custom gate (Trino SQL) → `ops.dq_results`, `ops.alerts`, webhook |
| Tooling | Docker Compose, uv, ruff, black, pytest, pre-commit, GitHub Actions |

---

## Quickstart

Needs Docker with about 8 GB of memory, ~10 GB of free disk, and `make`. For the tests on the host you also need [uv](https://docs.astral.sh/uv/) and Java 17.

```bash
git clone https://github.com/rithika-sr/rackwatch-datacenter-analytics.git
cd rackwatch-datacenter-analytics
cp .env.example .env
make up      # build the image, start MinIO, Trino, Postgres, Airflow and Metabase
make data    # download Backblaze Q3 2026 (1.8 GB) and extract 35 days
make run     # backfill all 35 days through Airflow (~25 min), then build the dashboards
```

Then open:

| | URL | Login |
|---|---|---|
| Airflow | http://localhost:8088 | none (local admin) |
| Metabase | http://localhost:3000 | `MB_ADMIN_EMAIL` / `MB_ADMIN_PASSWORD` from `.env` |
| MinIO console | http://localhost:9001 | `rackwatch` / `rackwatch-secret-key` |
| Trino | `make trino` | |
| Warehouse | `make psql` | |

Other useful targets:

```bash
make report                                # load audit, SCD2 versions, quality results, alerts
make faults DT=2026-08-04 FAULT=duplicates # corrupt a day and watch the gate block it
make day DT=2026-08-04                     # re-run one day through the DAG (restores it)
make help                                  # everything else
```

### Tests

```bash
make setup     # uv sync + pre-commit hooks
make test      # unit tests + lake smoke test on a synthetic fixture (Spark, Java 17)
make test-wh   # warehouse SQL integration tests (SCD2, reloads, marts) against Compose Postgres
make test-dags # DAG integrity tests inside the Airflow image
```

CI runs lint, the unit and smoke tests, the warehouse tests against a Postgres service container, and the DAG tests on every push.

---

## Results

All numbers below were measured on the local stack: a MacBook, with Docker given 6 CPUs and 10 GB of memory. The run covers the full window, 35 days of real Backblaze data from 2026-07-01 to 2026-08-04, processed through Airflow.

### Pipeline

| What | Result |
|---|---|
| Drive-day rows loaded into `fact_drive_day` | **12,513,846** (354,202 – 359,904 per day) |
| Distinct drives / SCD2 versions in `dim_drive` | 361,949 drives / 369,296 versions (7,346 opened by firmware updates, 1 by a rack move) |
| Ops facts | 14,353 work orders · 7,236 maintenance windows · 83 safety incidents · 6,266 racks |
| Lake size, raw → curated | 4.7 GB of CSV → 193 MB of Parquet (19 of ~190 columns kept, zstd) |
| Warehouse size (Postgres, with indexes) | 2.2 GB |
| Full 35-day backfill through Airflow | **25 min** wall clock, runs serialised |
| One day, end to end (DAG run) | **41.9 s** on average over 34 runs |

Time per task, over the backfill runs:

| Task | p50 | max |
|---|---|---|
| `stage_warehouse` (Spark → JDBC, ~362K rows) | 7.3 s | 11.1 s |
| `curate_drive_day` (heavy Spark job, ~355K × 190 cols) | 6.7 s | 9.3 s |
| `curate_ops_sources` (light Spark jobs, 6 outputs) | 6.4 s | 10.5 s |
| `simulate_ops_sources` | 5.1 s | 8.7 s |
| `refresh_marts` | 3.0 s | 5.6 s |
| `load_warehouse` (SCD2 + facts, one transaction) | 2.8 s | 4.1 s |
| `dq_gate` (15 checks through Trino) | 1.9 s | 3.9 s |

Most of each Spark task is JVM and session start-up; the data work itself is a few seconds.

![rackwatch_daily run](docs/airflow-dag.png)

### Quality gate

Over the 34 successful backfill runs, the gate recorded 510 results: **502 pass, 6 skipped, 2 warn**.

- **Skipped:** the failure-rate check on Jul 2–7, before it had 7 days of history.
- **Warn:** the safety-log quarantine rate on Jul 15 and Jul 22, where 1 of 3 incident lines was malformed.

The first day's run failed for a code reason, not a data one (see the note under [Limitations](#limitations-and-next-steps)). Its failure callback raised a critical alert.

To show the gate actually blocks, I ran Aug 4 through the DAG three more times with `make faults`, each time corrupting the curated data just before the gate:

| Fault injected | Check that caught it | Observed vs threshold | Load |
|---|---|---|---|
| 400 healthy drives marked failed | `drive_day.failure_rate_3sigma` | 0.113% vs ≤ 0.0077% (z = 88.3) | **blocked**, critical alert |
| 1,000 drive rows delivered twice | `drive_day.duplicate_keys` | 1,000 vs 0 | **blocked**, critical alert |
| 5 work orders on an unknown rack | `work_orders.orphan_racks` | 5 vs 0 | **blocked**, critical alert |

Each fault tripped exactly the check aimed at it and nothing else. A clean re-run (`make day`) rebuilt the day from the raw zone and loaded it.

![The gate fails and the three load tasks never run](docs/airflow-gate-blocks-load.png)

### What the real telemetry shows

| Measure (Jul 1 – Aug 4, real Backblaze data) | Value |
|---|---|
| Drive failures / drive-days | 497 / 12,513,846 |
| Fleet annualized failure rate | **1.45%** |
| Daily failures | 7 – 22 |
| Highest AFR among models with ≥ 1,000 drives (last 30 days) | ST24000NM002H 6.68% (52 failures), HGST HUH721212ALN604 5.82% (45) |
| Drives that failed and had reallocated sectors (SMART 5 > 0) at some point in the window | **63.8%** (vs 5.6% of drives that did not fail) |
| Average temperature, failed vs not failed | 35.3 °C vs 34.8 °C |

Reallocated sectors separate failing drives far better than temperature does, which matches what Backblaze has reported for years. One month is a short window, though: a model with 50 failures has a wide confidence interval on its AFR. These are descriptive numbers, not a reliability ranking.

### Dashboards

**Equipment Health:** fleet KPIs, failures by site, AFR by manufacturer and model, the firmware campaigns rolling out (read from the SCD2 dimension), and racks ranked for inspection.

![Equipment Health dashboard](docs/dashboard-equipment-health.png)

**Capacity & Operations:** raw petabytes and slot utilization per site, work orders by type, replacement time, maintenance deferrals and safety incidents. Every number on this dashboard except capacity and utilization comes from the synthetic sources.

![Capacity & Operations dashboard](docs/dashboard-capacity-operations.png)

**Pipeline Health:** daily loads, quality results, and alerts, including the three blocked fault runs.

![Pipeline Health dashboard](docs/dashboard-pipeline-health.png)

---

## Design decisions and tradeoffs

- **Two job sizes, two shapes.** The Backblaze file is ~140 MB and ~190 columns a day, so it gets a proper Spark job (on AWS, an EMR step on a cluster sized for it). The ops exports are a few hundred rows each, which is what serverless Glue jobs are good at: no cluster to keep warm for tiny inputs. Both are plain PySpark here, so the code would move to either service with configuration changes, not rewrites.
- **Raw is immutable; curated is rebuildable.** Sources land byte for byte in `raw/`, and every curated partition is written with a partition overwrite. Re-running a day replaces it instead of appending to it, and `make day` can repair any corrupted partition from raw.
- **The gate sits on the lake, not the warehouse.** Checks run in Trino against curated data *before* anything is staged, so a bad day never touches the star schema. Results and alerts are stored as tables, so the BI tool can show pipeline health next to the business metrics.
- **SCD2 for drives, SCD1 for racks.** Firmware and rack moves change what a failure means (a failure right after a firmware push is a different story), so drive history matters. Rack attributes like row and power budget are corrections, so only the current value is kept. The cost of SCD2 is ordering: days must load in sequence, and the loader enforces that instead of trusting the scheduler.
- **Rack = storage pod.** Backblaze reports `datacenter / vault / pod / slot`. A pod is one chassis of up to 60 drives, which is the physical unit a technician services, so it plays the role of a rack.
- **Dashboards as code.** Metabase questions and layouts live in `bi/dashboards.py` and are created through the API, connected with a read-only role. Rebuilding them is one command, and they are reviewed like any other change.

---

## Data

| Source | Real or synthetic | Format | Volume per day | License |
|---|---|---|---|---|
| [Backblaze Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data), Q3 2026, Jul 1 – Aug 4 | **Real** | CSV | ~355,000 rows | Free to use with attribution to Backblaze; not for sale |
| Work orders | Synthetic | newline-delimited JSON (nested) | ~190 + firmware campaigns | generated |
| Maintenance windows | Synthetic | CSV | ~200 | generated |
| Safety log | Synthetic | free-text log lines (~3% of incident lines malformed) | ~15 lines | generated |
| Rack registry and firmware baselines | Synthetic attributes on real pod IDs | CSV | ~6,200 racks, ~80 models | generated |

The simulator is deterministic for a given seed and date, and it is anchored to the real telemetry:

- every drive that really failed that day gets a `drive_replacement` work order;
- inspections sample real healthy drives;
- two firmware campaigns roll out to every drive of two real models over 3 days each;
- racks are the real pods.

Site codes are Backblaze's own; the city and region in `dim_site` come from Backblaze's public data center list. The data is not committed to the repo; `make data` downloads it from Backblaze.

---

## Local stand-ins for cloud services

The pipeline is written against interfaces the AWS services share with these tools, so moving it is mostly configuration:

| AWS service | Here | What changes on AWS |
|---|---|---|
| S3 | MinIO (S3 API) | endpoint and credentials in `.env` |
| EMR | Spark local mode in the Airflow worker | submit `etl/drive_day.py` as an EMR step (EmrAddStepsOperator) |
| Glue jobs | Spark local mode | run `etl/ops_sources.py` as Glue PySpark jobs |
| Glue Data Catalog + Athena | Hive file metastore + Trino | `hive.metastore=glue`, or query the same tables from Athena |
| Redshift | PostgreSQL | load with `COPY` from S3 instead of JDBC; apply the dist/sort keys in [docs/warehouse.md](docs/warehouse.md) |
| QuickSight / Tableau | Metabase | point the BI tool at the same `mart` schema |

None of this was run on AWS. The numbers below are from the local stack.

---

## Limitations and next steps

- **Only the drive telemetry is real.** Ops metrics (work-order SLAs, maintenance deferrals, safety incidents) describe the simulator, not a real facility. They show the modeling and the pipeline, not operational findings.
- **Single-node everything.** Spark runs in local mode, and the Airflow LocalExecutor runs tasks one at a time. The per-day runtime is dominated by JVM start-up, not data volume.
- **Postgres is not Redshift.** Distribution and sort keys are documented, not exercised, and the warehouse is loaded over JDBC rather than with `COPY`.
- **Plain Hive tables have no transactions.** Re-running a day rewrites its Parquet files in place, so a Trino query reading that partition at the same moment can fail (I hit this once during the fault tests). A table format such as Iceberg or Delta would give readers snapshot isolation.
- **Small-denominator checks are noisy.** The safety-log quarantine rate is computed over about 3 incident lines a day, so one bad line is 33% and trips the 10% warning. It needs a minimum line count before it is evaluated.
- **The first run failed on a code bug.** `run_id` is a reserved argument name for Airflow 3 tasks. The gate task used it, and the first backfill day failed before checking any data. The failure alert fired, and the fix shipped before the next run.
- **A sleeping laptop stalls the backfill.** On my fresh-clone test the Mac went to sleep partway through. The VM froze mid-query, Trino abandoned the query, and day 24 failed. The load-order guard then refused days 25 to 35 rather than load them on top of a gap, which is the intended behavior. `make backfill` now runs `caffeinate` on macOS, and running it again picks up from the failed day.
- **Daily batch only.** Telemetry arrives as daily files, so freshness is measured in days. Intraday drive alerts would need a streaming path.
- **Next:** an optional `terraform/` for S3, EMR Serverless, Glue and Redshift Serverless behind a flag; a failure-prediction model on SMART trends feeding `rack_risk`; dbt for the warehouse SQL; and late-arriving work orders updating earlier days.

---

## Project structure

```
├── dags/rackwatch_daily.py          # the daily DAG
├── docker/                          # runtime image, Postgres init, Trino catalogs
├── docs/                            # warehouse design notes, screenshots
├── sql/lake/                        # example ad hoc queries on the lake (Trino)
├── src/rackwatch/
│   ├── ingest/                      # download Backblaze, land files in raw/
│   ├── simulate/                    # synthetic ops source exports
│   ├── etl/                         # drive_day (heavy) and ops_sources (light) Spark jobs
│   ├── catalog.py                   # Trino external tables + partition sync
│   ├── quality/                     # check rules and the pre-load gate
│   ├── warehouse/                   # loader + SQL: schema, daily load, marts
│   ├── bi/                          # Metabase dashboards as code
│   ├── ops/inject_fault.py          # break a day on purpose
│   ├── alerting.py · lake.py · schemas.py · spark.py · config/
├── tests/                           # unit, smoke, warehouse integration, DAG tests
├── docker-compose.yml · Makefile · pyproject.toml
```

---

Drive data © Backblaze, used under the terms of the Backblaze Drive Stats dataset.
