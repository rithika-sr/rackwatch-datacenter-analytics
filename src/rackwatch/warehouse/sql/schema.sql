-- RackWatch warehouse: a star schema for data center operations.
--
--   staging.*  one day of curated lake data, loaded by Spark (truncated every run)
--   dw.*       conformed dimensions and facts (Kimball star)
--   mart.*     aggregated, dashboard-ready tables
--   ops.*      pipeline metadata: data quality results, alerts, load audit
--
-- Postgres stands in for Redshift locally. Each fact notes the distribution and sort keys
-- it would use on Redshift; see docs/warehouse.md. As on Redshift, foreign keys on the large
-- facts are not enforced by the database: referential integrity is checked by the data
-- quality gate before every load.
-- Idempotent: safe to run on every deploy.

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ------------------------------------------------------------------ staging
CREATE TABLE IF NOT EXISTS staging.stg_drive_day (
    obs_date date, serial_number text, model text, manufacturer text, capacity_bytes bigint,
    failure int, site_code text, cluster_id text, vault_id text, pod_id text, pod_slot int,
    rack_id text, smart_5_reallocated_sectors bigint, smart_9_power_on_hours bigint,
    smart_187_reported_uncorrectable bigint, smart_188_command_timeouts bigint,
    smart_194_temperature_c bigint, smart_197_pending_sectors bigint,
    smart_198_offline_uncorrectable bigint
);
CREATE TABLE IF NOT EXISTS staging.stg_work_order (
    work_order_id text, wo_type text, status text, priority text, site_code text, rack_id text,
    serial_number text, technician_id text, opened_at timestamp, completed_at timestamp,
    from_firmware text, to_firmware text, replacement_serial text, finding text
);
CREATE TABLE IF NOT EXISTS staging.stg_maintenance (
    maintenance_id text, rack_id text, site_code text, maintenance_type text,
    scheduled_start timestamp, actual_start timestamp, actual_end timestamp,
    technician_id text, outcome text, downtime_minutes int
);
CREATE TABLE IF NOT EXISTS staging.stg_safety_incident (
    incident_id text, reported_at timestamp, site_code text, rack_id text, severity text,
    category text, reported_by text, description text
);
CREATE TABLE IF NOT EXISTS staging.stg_rack (
    rack_id text, site_code text, cluster_id text, vault_id text, pod_id text, row_label text,
    drive_slots int, power_budget_kw double precision, commissioned_on date
);
CREATE TABLE IF NOT EXISTS staging.stg_firmware_baseline (model text, baseline_firmware text);

-- ------------------------------------------------------------------ dimensions
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     int PRIMARY KEY,          -- yyyymmdd
    full_date    date NOT NULL UNIQUE,
    year         smallint NOT NULL,
    quarter      smallint NOT NULL,
    month        smallint NOT NULL,
    month_name   text NOT NULL,
    day_of_month smallint NOT NULL,
    day_of_week  smallint NOT NULL,        -- ISO: 1 = Monday
    iso_week     smallint NOT NULL,
    is_weekend   boolean NOT NULL
);
INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d, extract(year FROM d), extract(quarter FROM d),
       extract(month FROM d), trim(to_char(d, 'Month')), extract(day FROM d),
       extract(isodow FROM d), extract(week FROM d), extract(isodow FROM d) IN (6, 7)
FROM generate_series(date '2020-01-01', date '2030-12-31', interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_site (
    site_key  serial PRIMARY KEY,
    site_code text NOT NULL UNIQUE,
    city      text,
    region    text,
    country   text
);
-- Backblaze's publicly listed data center regions. Codes are the dataset's own.
INSERT INTO dw.dim_site (site_code, city, region, country) VALUES
    ('sac0', 'Sacramento', 'US West', 'US'),
    ('sac2', 'Sacramento', 'US West', 'US'),
    ('phx1', 'Phoenix', 'US West', 'US'),
    ('iad1', 'Reston', 'US East', 'US'),
    ('yyz1', 'Toronto', 'Canada', 'CA'),
    ('ams5', 'Amsterdam', 'EU Central', 'NL')
ON CONFLICT (site_code) DO NOTHING;

-- Racks change in place (type 1): only the current registry attributes matter.
CREATE TABLE IF NOT EXISTS dw.dim_rack (
    rack_key        serial PRIMARY KEY,
    rack_id         text NOT NULL UNIQUE,
    site_key        int NOT NULL REFERENCES dw.dim_site (site_key),
    cluster_id      text,
    vault_id        text,
    pod_id          text,
    row_label       text,
    drive_slots     int NOT NULL,
    power_budget_kw double precision,
    commissioned_on date,
    first_seen      date NOT NULL,
    last_seen       date NOT NULL
);

-- Drives keep history (type 2): a new version starts whenever firmware, rack or the
-- reported model/capacity changes, so facts join to the drive as it was on that day.
CREATE TABLE IF NOT EXISTS dw.dim_drive (
    drive_key        bigserial PRIMARY KEY,
    serial_number    text NOT NULL,
    model            text NOT NULL,
    manufacturer     text NOT NULL,
    capacity_bytes   bigint NOT NULL,
    capacity_tb      numeric(8, 2) NOT NULL,
    rack_id          text NOT NULL,
    firmware_version text NOT NULL,
    valid_from       date NOT NULL,
    valid_to         date NOT NULL DEFAULT date '9999-12-31',  -- exclusive
    is_current       boolean NOT NULL DEFAULT true,
    change_reason    text NOT NULL,                             -- new | firmware | rack_move | attributes
    UNIQUE (serial_number, valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS dim_drive_one_current
    ON dw.dim_drive (serial_number) WHERE is_current;
CREATE INDEX IF NOT EXISTS dim_drive_valid_to ON dw.dim_drive (valid_to);

-- ------------------------------------------------------------------ facts
-- Grain: one drive on one day. Redshift: DISTKEY(drive_key), SORTKEY(date_key).
CREATE TABLE IF NOT EXISTS dw.fact_drive_day (
    date_key                 int NOT NULL,
    drive_key                bigint NOT NULL,
    rack_key                 int NOT NULL,
    site_key                 int NOT NULL,
    failure                  smallint NOT NULL,
    pod_slot                 smallint,
    reallocated_sectors      bigint,
    power_on_hours           bigint,
    reported_uncorrectable   bigint,
    command_timeouts         bigint,
    temperature_c            smallint,
    pending_sectors          bigint,
    offline_uncorrectable    bigint,
    PRIMARY KEY (date_key, drive_key)
);
CREATE INDEX IF NOT EXISTS fact_drive_day_rack ON dw.fact_drive_day (rack_key, date_key);

-- Grain: one work order (dated by when it was opened). Redshift: DISTSTYLE ALL is too big
-- long-term, so DISTKEY(rack_key), SORTKEY(date_key).
CREATE TABLE IF NOT EXISTS dw.fact_work_order (
    work_order_id      text PRIMARY KEY,
    date_key           int NOT NULL,
    wo_type            text NOT NULL,
    status             text NOT NULL,
    priority           text,
    rack_key           int NOT NULL,
    site_key           int NOT NULL,
    drive_key          bigint,
    technician_id      text,
    opened_at          timestamp NOT NULL,
    completed_at       timestamp,
    hours_to_complete  numeric(8, 2),
    from_firmware      text,
    to_firmware        text,
    replacement_serial text,
    finding            text
);
CREATE INDEX IF NOT EXISTS fact_work_order_date ON dw.fact_work_order (date_key);

-- Grain: one scheduled maintenance window. Redshift: DISTKEY(rack_key), SORTKEY(date_key).
CREATE TABLE IF NOT EXISTS dw.fact_maintenance (
    maintenance_id      text PRIMARY KEY,
    date_key            int NOT NULL,
    rack_key            int NOT NULL,
    site_key            int NOT NULL,
    maintenance_type    text NOT NULL,
    scheduled_start     timestamp NOT NULL,
    actual_start        timestamp,
    actual_end          timestamp,
    start_delay_minutes int,
    downtime_minutes    int,
    outcome             text NOT NULL,
    technician_id       text
);
CREATE INDEX IF NOT EXISTS fact_maintenance_date ON dw.fact_maintenance (date_key);

-- Grain: one safety incident. Small: Redshift DISTSTYLE ALL, SORTKEY(date_key).
CREATE TABLE IF NOT EXISTS dw.fact_safety_incident (
    incident_id text PRIMARY KEY,
    date_key    int NOT NULL,
    site_key    int NOT NULL,
    rack_key    int,
    reported_at timestamp NOT NULL,
    severity    text NOT NULL,
    category    text NOT NULL,
    reported_by text,
    description text
);
CREATE INDEX IF NOT EXISTS fact_safety_incident_date ON dw.fact_safety_incident (date_key);

-- ------------------------------------------------------------------ marts
CREATE TABLE IF NOT EXISTS mart.equipment_health_daily (
    full_date              date NOT NULL,
    site_code              text NOT NULL,
    manufacturer           text NOT NULL,
    model                  text NOT NULL,
    drive_count            int NOT NULL,
    failures               int NOT NULL,
    annualized_failure_pct numeric(8, 3) NOT NULL,
    avg_temperature_c      numeric(5, 1),
    max_temperature_c      int,
    drives_reallocated     int NOT NULL,      -- SMART 5 > 0
    drives_pending_sectors int NOT NULL,      -- SMART 197 > 0
    avg_power_on_years     numeric(5, 2),
    replacement_orders     int NOT NULL,
    PRIMARY KEY (full_date, site_code, model)
);

CREATE TABLE IF NOT EXISTS mart.capacity_by_site_daily (
    full_date                 date NOT NULL,
    site_code                 text NOT NULL,
    racks                     int NOT NULL,
    drive_slots               int NOT NULL,
    drives_total              int NOT NULL,
    drives_in_slots           int NOT NULL,      -- excludes boot drives, which have no pod slot
    slot_utilization_pct      numeric(5, 2) NOT NULL,
    raw_capacity_pb           numeric(10, 3) NOT NULL,
    failed_drives             int NOT NULL,
    maintenance_windows       int NOT NULL,
    maintenance_deferred      int NOT NULL,
    maintenance_downtime_min  int NOT NULL,
    work_orders_opened        int NOT NULL,
    work_orders_same_day_pct  numeric(5, 2),
    safety_incidents          int NOT NULL,
    PRIMARY KEY (full_date, site_code)
);

CREATE TABLE IF NOT EXISTS mart.firmware_mix_daily (
    full_date        date NOT NULL,
    model            text NOT NULL,
    firmware_version text NOT NULL,
    drives           int NOT NULL,
    PRIMARY KEY (full_date, model, firmware_version)
);

-- Rebuilt in full on each load: racks ranked by recent failures and SMART warnings.
CREATE TABLE IF NOT EXISTS mart.rack_risk (
    as_of_date          date NOT NULL,
    rack_id             text PRIMARY KEY,
    site_code           text NOT NULL,
    drives              int NOT NULL,
    drives_with_warnings int NOT NULL,
    failures_30d        int NOT NULL,
    last_maintenance    date,
    risk_score          numeric(8, 2) NOT NULL
);

-- ------------------------------------------------------------------ ops
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id     text NOT NULL,
    dt         date NOT NULL,
    check_name text NOT NULL,
    table_name text NOT NULL,
    severity   text NOT NULL,            -- error blocks the load, warn only alerts
    status     text NOT NULL,            -- pass | fail | skipped
    observed   double precision,
    threshold  double precision,
    message    text,
    checked_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dq_results_dt ON ops.dq_results (dt);

CREATE TABLE IF NOT EXISTS ops.alerts (
    alert_id text PRIMARY KEY,
    alert_ts timestamptz NOT NULL DEFAULT now(),
    severity text NOT NULL,
    source   text NOT NULL,
    title    text NOT NULL,
    details  jsonb
);

CREATE TABLE IF NOT EXISTS ops.load_audit (
    dt                date PRIMARY KEY,
    loaded_at         timestamptz NOT NULL DEFAULT now(),
    drive_rows        int NOT NULL,
    work_orders       int NOT NULL,
    maintenance       int NOT NULL,
    safety_incidents  int NOT NULL,
    new_drive_versions int NOT NULL,
    duration_s        numeric(8, 2) NOT NULL
);

-- ------------------------------------------------------------------ BI access
GRANT USAGE ON SCHEMA dw, mart, ops TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dw, mart, ops TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw, mart, ops GRANT SELECT ON TABLES TO bi_reader;
