-- Safety-log lines the parser rejected, with the reason, for the ops team to fix at source.
SELECT dt, line_number, reason, raw_line
FROM lake.quarantine.safety_quarantine
ORDER BY dt DESC, line_number;
