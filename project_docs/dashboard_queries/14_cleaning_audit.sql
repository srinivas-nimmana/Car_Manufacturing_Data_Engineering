-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT run_id,batch_id,source,attempt_ts,raw_records,normalized_records,normalized_fields
FROM main.car_company_control.cleaning_audit
ORDER BY attempt_ts DESC,source;
