.DEFAULT_GOAL := help
SHELL := /bin/bash

UV ?= uv
COMPOSE ?= docker compose
# One-off Python commands run in the runtime image with the stack's network and env.
RUN_PY := $(COMPOSE) run --rm --no-deps airflow-scheduler python -m
AIRFLOW := $(COMPOSE) exec -T airflow-apiserver airflow
PSQL := $(COMPOSE) exec -T postgres psql -U rackwatch -d warehouse

# Replay window (must match backblaze.start_date / days in the pipeline config).
START ?= 2026-07-01
END ?= 2026-08-04
DT ?= $(END)
FAULT ?= failure_spike

.PHONY: help setup lint fmt test test-wh test-dags test-all up down reset data run backfill \
	day faults dashboards trino psql report logs ps

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

## ---------------------------------------------------------------- development
setup: ## Create the virtualenv and install git hooks
	$(UV) sync
	$(UV) run pre-commit install

lint: ## Ruff + Black check
	$(UV) run ruff check .
	$(UV) run black --check .

fmt: ## Auto-format
	$(UV) run ruff check --fix .
	$(UV) run black .

test: ## Unit tests and the lake smoke test (Spark tests need Java 17)
	$(UV) run pytest

test-wh: ## Warehouse SQL integration tests against the Compose Postgres
	WAREHOUSE_PORT=5433 $(UV) run pytest -m warehouse

test-dags: ## DAG integrity tests, inside the Airflow image
	$(COMPOSE) run --rm --no-deps -v $(CURDIR)/tests:/opt/rackwatch/tests -v $(CURDIR)/dags:/opt/rackwatch/dags \
		-e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow-test.db airflow-scheduler \
		bash -c "pip install -q pytest==9.2.0 && airflow db migrate >/dev/null && python -m pytest -p no:cacheprovider -m airflow tests/test_dags.py"

test-all: test test-wh test-dags ## Every test suite

## ---------------------------------------------------------------- local stack
up: ## Build the image and start MinIO, Trino, Postgres, Airflow and Metabase
	$(COMPOSE) up -d --build
	@# `up --wait` fails when one-shot init containers exit, so wait on health explicitly.
	@echo "waiting for trino, airflow and metabase to report healthy..."
	@until [ "$$($(COMPOSE) ps --format '{{.Health}}' trino airflow-apiserver metabase | grep -c '^healthy')" = 3 ]; do sleep 5; done
	$(RUN_PY) rackwatch.warehouse.load schema
	@echo "stack is up: Airflow http://localhost:8088  Metabase http://localhost:3000  MinIO http://localhost:9001"

down: ## Stop the stack (data volumes are kept)
	$(COMPOSE) down

reset: ## Stop the stack and delete all its data volumes (asks first)
	@read -p "Delete the lake, warehouse and Airflow history? [y/N] " ok && [ "$$ok" = y ]
	$(COMPOSE) down --volumes

data: ## Download Backblaze Drive Stats (1.8 GB) and extract the replay window
	$(RUN_PY) rackwatch.ingest.download

## ---------------------------------------------------------------- pipeline
run: backfill ## Process the whole replay window through Airflow, then build the dashboards
	$(MAKE) dashboards

backfill: ## Backfill rackwatch_daily for START..END (days run in order) and wait
	$(AIRFLOW) dags unpause rackwatch_daily
	$(AIRFLOW) backfill create --dag-id rackwatch_daily --from-date $(START) --to-date $(END) \
		--max-active-runs 1 --reprocess-behavior failed
	@echo "waiting for the backfill (progress: Airflow UI, Dag runs)..."
	@# on macOS, keep the host awake while waiting: a sleeping laptop freezes the
	@# VM mid-query, Trino abandons the query and the load-order guard holds later days
	@(command -v caffeinate >/dev/null && caffeinate -is -w $$$$ &); \
	until [ -z "$$($(AIRFLOW) dags list-runs rackwatch_daily -o plain 2>/dev/null | grep -E 'queued|running')" ]; do sleep 20; done
	@$(AIRFLOW) dags list-runs rackwatch_daily -o plain 2>/dev/null | awk 'NR>1 {print $$3}' | sort | uniq -c

day: ## Re-run one day through the DAG: make day DT=YYYY-MM-DD
	$(AIRFLOW) dags trigger rackwatch_daily --run-id manual_$(DT)_$$(date +%s) -c '{"dt": "$(DT)"}'

faults: ## Run DT through the DAG with a fault (FAULT=failure_spike|duplicates|orphan_work_orders)
	$(AIRFLOW) dags trigger rackwatch_daily --run-id fault_$(FAULT)_$(DT)_$$(date +%s) \
		-c '{"dt": "$(DT)", "fault": "$(FAULT)"}'
	@echo "the dq_gate task should fail and block the load; restore with: make day DT=$(DT)"

dashboards: ## Create the Metabase admin, connect the warehouse and build the dashboards
	$(RUN_PY) rackwatch.bi.metabase

## ---------------------------------------------------------------- inspection
trino: ## Trino CLI on the lake catalog
	$(COMPOSE) exec trino trino --catalog lake --schema curated

psql: ## psql on the warehouse
	$(COMPOSE) exec postgres psql -U rackwatch -d warehouse

report: ## Row counts, load audit and latest quality results
	@$(PSQL) -c "SELECT dt, drive_rows, work_orders, maintenance, safety_incidents, new_drive_versions, duration_s FROM ops.load_audit ORDER BY dt DESC LIMIT 10"
	@$(PSQL) -c "SELECT change_reason, count(*) FROM dw.dim_drive GROUP BY 1 ORDER BY 2 DESC"
	@$(PSQL) -c "SELECT dt, status, count(*) FROM ops.dq_results GROUP BY 1, 2 ORDER BY 1 DESC, 2 LIMIT 12"
	@$(PSQL) -c "SELECT alert_ts, severity, source, title FROM ops.alerts ORDER BY alert_ts DESC LIMIT 5"

logs: ## Follow scheduler logs
	$(COMPOSE) logs -f airflow-scheduler

ps: ## Service status
	$(COMPOSE) ps
