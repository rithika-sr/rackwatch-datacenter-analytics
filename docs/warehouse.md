# Warehouse design

The warehouse is a Kimball star schema in Postgres, which stands in for Amazon Redshift in the
local stack. This page covers the model, how each day is loaded, and how the tables would be
laid out on Redshift.

## Model

```mermaid
erDiagram
    dim_date ||--o{ fact_drive_day : date_key
    dim_drive ||--o{ fact_drive_day : drive_key
    dim_rack ||--o{ fact_drive_day : rack_key
    dim_site ||--o{ dim_rack : site_key
    dim_rack ||--o{ fact_work_order : rack_key
    dim_drive ||--o{ fact_work_order : drive_key
    dim_rack ||--o{ fact_maintenance : rack_key
    dim_site ||--o{ fact_safety_incident : site_key
    dim_drive {
        bigint drive_key PK
        text serial_number
        text model
        text rack_id
        text firmware_version
        date valid_from
        date valid_to
        bool is_current
        text change_reason
    }
    fact_drive_day {
        int date_key PK
        bigint drive_key PK
        int rack_key
        smallint failure
        bigint reallocated_sectors
        smallint temperature_c
    }
```

| Table | Grain | Type |
|---|---|---|
| `dw.fact_drive_day` | one drive on one day | transaction (snapshot) fact |
| `dw.fact_work_order` | one work order | transaction fact |
| `dw.fact_maintenance` | one maintenance window | transaction fact |
| `dw.fact_safety_incident` | one safety incident | transaction fact |
| `dw.dim_drive` | one version of a drive | SCD type 2 (firmware, rack, model/capacity) |
| `dw.dim_rack` | one storage pod | SCD type 1 |
| `dw.dim_site`, `dw.dim_date` | site, calendar day | static |
| `mart.*` | day x site (x model) | aggregates for dashboards |

## Daily load

1. **Stage.** Spark reads the day's curated Parquet and writes `staging.*` over JDBC
   (truncate + insert). This is the step a Redshift deployment would replace with `COPY` from
   S3.
2. **Load.** One transaction:
   - upserts racks (type 1);
   - computes each drive's attributes for the day: a completed firmware work order wins, then
     the current version, then the model's baseline firmware;
   - closes changed versions (`valid_to = dt`) and opens new ones;
   - replaces the day's fact rows (delete by `date_key`, then insert).
3. **Marts.** Recomputes the day's rows in the daily marts and rebuilds `mart.rack_risk`.

Days load strictly in order, because a drive's version on day N depends on day N-1. The loader
refuses to skip ahead or go back. Re-running the latest day is safe: it deletes the versions
that day opened and reopens the ones it closed before running again. The integration tests in
`tests/test_warehouse.py` cover this.

## On Redshift

| Table | Distribution | Sort key | Why |
|---|---|---|---|
| `fact_drive_day` | `DISTKEY(drive_key)` | `date_key` | largest table; co-located with `dim_drive` for the most common join; date filters prune blocks |
| `dim_drive` | `DISTKEY(drive_key)` | `serial_number, valid_from` | matches the fact's distribution; SCD2 lookups by serial |
| `fact_work_order`, `fact_maintenance` | `DISTKEY(rack_key)` | `date_key` | joined to racks; modest size |
| `fact_safety_incident`, `dim_rack`, `dim_site`, `dim_date` | `DISTSTYLE ALL` | natural key | small; replicate to every node to avoid redistribution |
| `mart.*` | `DISTSTYLE AUTO` | `full_date` | dashboard reads filter by date |

Redshift does not enforce foreign keys, so this schema does not rely on them for the large facts
in Postgres either. Referential integrity is checked by the quality gate before every load.
