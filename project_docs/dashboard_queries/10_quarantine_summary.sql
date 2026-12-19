-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
-- Returns a zero count even if there are no quarantined rows.
SELECT COUNT(*) AS quarantined_rows, COUNT(DISTINCT source) AS affected_sources
FROM main.car_company_control.quarantine;
