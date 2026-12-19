-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT batch_id,fact_table,field,status,COUNT(*) AS backfill_events
FROM main.car_company_control.dimension_backfills
GROUP BY batch_id,fact_table,field,status
ORDER BY batch_id,fact_table,field,status;
