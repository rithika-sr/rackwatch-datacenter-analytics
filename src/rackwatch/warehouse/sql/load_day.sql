-- Load one day from staging into the star schema. Runs in one transaction; every step is
-- parameterised by %(dt)s and safe to re-run for the latest loaded day.
-- Steps are separated by "-- step:" markers and executed in order.

-- step: undo_scd2_for_day
-- Re-running a day first rolls back the drive versions that day created.
DELETE FROM dw.dim_drive WHERE valid_from = %(dt)s::date;

-- step: reopen_versions_closed_on_day
UPDATE dw.dim_drive SET valid_to = date '9999-12-31', is_current = true
WHERE valid_to = %(dt)s::date
  AND NOT EXISTS (
      SELECT 1 FROM dw.dim_drive n
      WHERE n.serial_number = dw.dim_drive.serial_number AND n.is_current
  );

-- step: upsert_sites
INSERT INTO dw.dim_site (site_code)
SELECT DISTINCT site_code FROM staging.stg_rack WHERE site_code IS NOT NULL
ON CONFLICT (site_code) DO NOTHING;

-- step: upsert_racks
INSERT INTO dw.dim_rack AS r (rack_id, site_key, cluster_id, vault_id, pod_id, row_label,
                              drive_slots, power_budget_kw, commissioned_on, first_seen, last_seen)
SELECT s.rack_id, ds.site_key, s.cluster_id, s.vault_id, s.pod_id, s.row_label,
       s.drive_slots, s.power_budget_kw, s.commissioned_on, %(dt)s::date, %(dt)s::date
FROM staging.stg_rack s
JOIN dw.dim_site ds USING (site_code)
ON CONFLICT (rack_id) DO UPDATE SET
    site_key = EXCLUDED.site_key, cluster_id = EXCLUDED.cluster_id,
    row_label = EXCLUDED.row_label, drive_slots = EXCLUDED.drive_slots,
    power_budget_kw = EXCLUDED.power_budget_kw, commissioned_on = EXCLUDED.commissioned_on,
    first_seen = LEAST(r.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(r.last_seen, EXCLUDED.last_seen);

-- step: stage_drive_attributes
-- Today's attributes per drive. Firmware: a firmware update completed today wins, then the
-- drive's current version, then the model's baseline from the asset registry.
DROP TABLE IF EXISTS pg_temp.drive_attrs;
CREATE TEMP TABLE drive_attrs AS
SELECT d.serial_number, d.model, d.manufacturer, d.capacity_bytes, d.rack_id,
       COALESCE(fw.to_firmware, cur.firmware_version, fb.baseline_firmware, 'unknown')
           AS firmware_version,
       cur.drive_key AS current_key,
       CASE
           WHEN cur.drive_key IS NULL THEN 'new'
           WHEN fw.to_firmware IS NOT NULL AND fw.to_firmware <> cur.firmware_version
               THEN 'firmware'
           WHEN d.rack_id <> cur.rack_id THEN 'rack_move'
           WHEN d.model <> cur.model OR d.capacity_bytes <> cur.capacity_bytes THEN 'attributes'
       END AS change_reason
FROM staging.stg_drive_day d
LEFT JOIN dw.dim_drive cur ON cur.serial_number = d.serial_number AND cur.is_current
LEFT JOIN (
    SELECT DISTINCT ON (serial_number) serial_number, to_firmware
    FROM staging.stg_work_order
    WHERE wo_type = 'firmware_update' AND status = 'completed'
    ORDER BY serial_number, completed_at DESC
) fw ON fw.serial_number = d.serial_number
LEFT JOIN staging.stg_firmware_baseline fb ON fb.model = d.model;

-- step: expire_changed_versions
UPDATE dw.dim_drive d SET valid_to = %(dt)s::date, is_current = false
FROM drive_attrs a
WHERE d.drive_key = a.current_key AND a.change_reason IS NOT NULL AND a.change_reason <> 'new';

-- step: insert_new_versions
INSERT INTO dw.dim_drive (serial_number, model, manufacturer, capacity_bytes, capacity_tb,
                          rack_id, firmware_version, valid_from, change_reason)
SELECT serial_number, model, manufacturer, capacity_bytes,
       round(capacity_bytes / 1e12, 2), rack_id, firmware_version, %(dt)s::date, change_reason
FROM drive_attrs
WHERE change_reason IS NOT NULL;

-- step: load_fact_drive_day
DELETE FROM dw.fact_drive_day WHERE date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int;
INSERT INTO dw.fact_drive_day
SELECT to_char(s.obs_date, 'YYYYMMDD')::int, d.drive_key, r.rack_key, r.site_key,
       s.failure, s.pod_slot, s.smart_5_reallocated_sectors, s.smart_9_power_on_hours,
       s.smart_187_reported_uncorrectable, s.smart_188_command_timeouts,
       s.smart_194_temperature_c, s.smart_197_pending_sectors, s.smart_198_offline_uncorrectable
FROM staging.stg_drive_day s
JOIN dw.dim_drive d ON d.serial_number = s.serial_number AND d.is_current
JOIN dw.dim_rack r ON r.rack_id = s.rack_id;

-- step: load_fact_work_order
DELETE FROM dw.fact_work_order WHERE date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int;
INSERT INTO dw.fact_work_order
SELECT w.work_order_id, to_char(w.opened_at::date, 'YYYYMMDD')::int, w.wo_type, w.status,
       w.priority, r.rack_key, r.site_key, d.drive_key, w.technician_id, w.opened_at,
       w.completed_at, round(extract(epoch FROM w.completed_at - w.opened_at) / 3600.0, 2),
       w.from_firmware, w.to_firmware, w.replacement_serial, w.finding
FROM staging.stg_work_order w
JOIN dw.dim_rack r ON r.rack_id = w.rack_id
LEFT JOIN dw.dim_drive d
       ON d.serial_number = w.serial_number
      AND %(dt)s::date >= d.valid_from AND %(dt)s::date < d.valid_to;

-- step: load_fact_maintenance
DELETE FROM dw.fact_maintenance WHERE date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int;
INSERT INTO dw.fact_maintenance
SELECT m.maintenance_id, to_char(m.scheduled_start::date, 'YYYYMMDD')::int, r.rack_key,
       r.site_key, m.maintenance_type, m.scheduled_start, m.actual_start, m.actual_end,
       (extract(epoch FROM m.actual_start - m.scheduled_start) / 60)::int,
       m.downtime_minutes, m.outcome, m.technician_id
FROM staging.stg_maintenance m
JOIN dw.dim_rack r ON r.rack_id = m.rack_id;

-- step: load_fact_safety_incident
DELETE FROM dw.fact_safety_incident WHERE date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int;
INSERT INTO dw.fact_safety_incident
SELECT i.incident_id, to_char(i.reported_at::date, 'YYYYMMDD')::int, s.site_key, r.rack_key,
       i.reported_at, i.severity, i.category, i.reported_by, i.description
FROM staging.stg_safety_incident i
JOIN dw.dim_site s USING (site_code)
LEFT JOIN dw.dim_rack r ON r.rack_id = i.rack_id;
