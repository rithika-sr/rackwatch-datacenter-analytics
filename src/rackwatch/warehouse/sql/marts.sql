-- Refresh the marts for one day (%(dt)s). Daily marts are replaced for that date only;
-- rack_risk is a current snapshot and is rebuilt in full.

-- step: equipment_health_daily
DELETE FROM mart.equipment_health_daily WHERE full_date = %(dt)s::date;
INSERT INTO mart.equipment_health_daily
SELECT dd.full_date, s.site_code, d.manufacturer, d.model,
       count(*), sum(f.failure),
       round(100.0 * 365 * sum(f.failure) / count(*), 3),
       round(avg(f.temperature_c), 1), max(f.temperature_c),
       count(*) FILTER (WHERE f.reallocated_sectors > 0),
       count(*) FILTER (WHERE f.pending_sectors > 0),
       round(avg(f.power_on_hours) / 8766.0, 2),
       coalesce(max(wo.replacements), 0)
FROM dw.fact_drive_day f
JOIN dw.dim_date dd ON dd.date_key = f.date_key
JOIN dw.dim_drive d ON d.drive_key = f.drive_key
JOIN dw.dim_site s ON s.site_key = f.site_key
LEFT JOIN (
    SELECT w.site_key, d2.model, count(*) AS replacements
    FROM dw.fact_work_order w JOIN dw.dim_drive d2 ON d2.drive_key = w.drive_key
    WHERE w.date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int AND w.wo_type = 'drive_replacement'
    GROUP BY 1, 2
) wo ON wo.site_key = f.site_key AND wo.model = d.model
WHERE f.date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int
GROUP BY dd.full_date, s.site_code, d.manufacturer, d.model;

-- step: capacity_by_site_daily
DELETE FROM mart.capacity_by_site_daily WHERE full_date = %(dt)s::date;
WITH k AS (SELECT to_char(%(dt)s::date, 'YYYYMMDD')::int AS date_key),
drives AS (
    SELECT f.site_key, count(*) AS drives, count(DISTINCT f.rack_key) AS racks,
           count(f.pod_slot) AS slotted,
           sum(d.capacity_bytes) AS bytes, sum(f.failure) AS failed
    FROM dw.fact_drive_day f JOIN dw.dim_drive d USING (drive_key), k
    WHERE f.date_key = k.date_key GROUP BY 1
),
slots AS (
    SELECT r.site_key, sum(r.drive_slots) AS slots
    FROM dw.dim_rack r
    WHERE r.rack_key IN (SELECT DISTINCT rack_key FROM dw.fact_drive_day f, k WHERE f.date_key = k.date_key)
    GROUP BY 1
),
mx AS (
    SELECT site_key, count(*) AS windows,
           count(*) FILTER (WHERE outcome = 'deferred') AS deferred,
           coalesce(sum(downtime_minutes), 0) AS downtime
    FROM dw.fact_maintenance m, k WHERE m.date_key = k.date_key GROUP BY 1
),
wo AS (
    SELECT site_key, count(*) AS opened,
           round(100.0 * count(*) FILTER (WHERE status = 'completed') / count(*), 2) AS same_day
    FROM dw.fact_work_order w, k WHERE w.date_key = k.date_key GROUP BY 1
),
si AS (
    SELECT site_key, count(*) AS incidents
    FROM dw.fact_safety_incident i, k WHERE i.date_key = k.date_key GROUP BY 1
)
INSERT INTO mart.capacity_by_site_daily
SELECT %(dt)s::date, s.site_code, drives.racks, slots.slots, drives.drives, drives.slotted,
       round(100.0 * drives.slotted / nullif(slots.slots, 0), 2),
       round(drives.bytes / 1e15, 3), drives.failed,
       coalesce(mx.windows, 0), coalesce(mx.deferred, 0), coalesce(mx.downtime, 0),
       coalesce(wo.opened, 0), wo.same_day, coalesce(si.incidents, 0)
FROM drives
JOIN dw.dim_site s USING (site_key)
JOIN slots USING (site_key)
LEFT JOIN mx USING (site_key)
LEFT JOIN wo USING (site_key)
LEFT JOIN si USING (site_key);

-- step: firmware_mix_daily
DELETE FROM mart.firmware_mix_daily WHERE full_date = %(dt)s::date;
INSERT INTO mart.firmware_mix_daily
SELECT %(dt)s::date, d.model, d.firmware_version, count(*)
FROM dw.fact_drive_day f JOIN dw.dim_drive d USING (drive_key)
WHERE f.date_key = to_char(%(dt)s::date, 'YYYYMMDD')::int
GROUP BY d.model, d.firmware_version;

-- step: rack_risk
-- Score = 10 per failure in the last 30 days + 1 per drive currently reporting reallocated,
-- pending or uncorrectable sectors. Simple and explainable on purpose.
TRUNCATE mart.rack_risk;
WITH k AS (SELECT to_char(%(dt)s::date, 'YYYYMMDD')::int AS today,
                  to_char(%(dt)s::date - 29, 'YYYYMMDD')::int AS since),
today AS (
    SELECT f.rack_key, count(*) AS drives,
           count(*) FILTER (WHERE f.reallocated_sectors > 0 OR f.pending_sectors > 0
                                  OR f.offline_uncorrectable > 0) AS warnings
    FROM dw.fact_drive_day f, k WHERE f.date_key = k.today GROUP BY 1
),
fails AS (
    SELECT f.rack_key, sum(f.failure) AS failures
    FROM dw.fact_drive_day f, k
    WHERE f.date_key BETWEEN k.since AND k.today AND f.failure = 1 GROUP BY 1
),
mx AS (
    SELECT rack_key, max(scheduled_start)::date AS last_mx
    FROM dw.fact_maintenance WHERE outcome = 'completed' GROUP BY 1
)
INSERT INTO mart.rack_risk
SELECT %(dt)s::date, r.rack_id, s.site_code, t.drives, t.warnings,
       coalesce(fl.failures, 0), mx.last_mx,
       10 * coalesce(fl.failures, 0) + t.warnings
FROM today t
JOIN dw.dim_rack r USING (rack_key)
JOIN dw.dim_site s ON s.site_key = r.site_key
LEFT JOIN fails fl USING (rack_key)
LEFT JOIN mx USING (rack_key);
