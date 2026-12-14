-- Do drives that fail run hotter? Average temperature over the window, failed vs healthy.
WITH per_drive AS (
    SELECT serial_number,
           max(failure)                 AS failed,
           avg(smart_194_temperature_c) AS avg_temp_c,
           max(smart_5_reallocated_sectors) > 0 AS had_reallocations
    FROM lake.curated.drive_day
    WHERE dt BETWEEN '2026-07-01' AND '2026-08-04'
    GROUP BY serial_number
)
SELECT failed,
       count(*)                                         AS drives,
       round(avg(avg_temp_c), 1)                        AS avg_temp_c,
       round(100.0 * count_if(had_reallocations) / count(*), 1) AS pct_with_reallocated_sectors
FROM per_drive
GROUP BY failed;
