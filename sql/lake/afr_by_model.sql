-- Annualized failure rate by drive model, straight from the curated lake (no warehouse).
-- Run: make trino, then paste. Partition pruning on dt keeps the scan to the chosen window.
SELECT
    model,
    manufacturer,
    count(DISTINCT serial_number)                              AS drives,
    sum(failure)                                               AS failures,
    round(100.0 * 365 * sum(failure) / count(*), 2)            AS afr_pct
FROM lake.curated.drive_day
WHERE dt BETWEEN '2026-07-06' AND '2026-08-04'
GROUP BY model, manufacturer
HAVING count(DISTINCT serial_number) >= 1000
ORDER BY afr_pct DESC
LIMIT 15;
