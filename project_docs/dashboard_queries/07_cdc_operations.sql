-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT batch_id,source,load_date,received,inserted,updated,deleted_cancelled,
       quarantined,skipped,accounted,status
FROM main.car_company_control.cdc_reconciliation
ORDER BY batch_id,source,load_date;
