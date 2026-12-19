-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
WITH last_check AS (
 SELECT run_id FROM main.car_company_control.reconciliation_runs
 ORDER BY checked_at DESC,run_id DESC LIMIT 1
)
SELECT p.requested_batch,p.state_as_of,p.checked_at,
       p.source_orders,p.silver_orders,p.gold_orders,
       p.source_vins,p.silver_vins,p.gold_vins,
       p.source_units,p.silver_units,p.gold_units,
       p.source_hours,p.silver_hours,p.gold_hours,p.status
FROM main.car_company_control.production_reconciliation p
JOIN last_check r ON p.run_id=r.run_id;
