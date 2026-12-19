-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
WITH last_check AS (
 SELECT run_id FROM main.car_company_control.reconciliation_runs
 ORDER BY checked_at DESC,run_id DESC LIMIT 1
)
SELECT s.requested_batch,s.state_as_of,s.checked_at,s.invoice_date,s.currency,
       s.source_lines,s.silver_lines,s.gold_lines,
       s.source_gross,s.silver_gross,s.gold_gross,
       s.source_discount,s.silver_discount,s.gold_discount,
       s.source_net,s.silver_net,s.gold_net,s.status
FROM main.car_company_control.sales_reconciliation s
JOIN last_check r ON s.run_id=r.run_id
ORDER BY s.invoice_date,s.currency;
