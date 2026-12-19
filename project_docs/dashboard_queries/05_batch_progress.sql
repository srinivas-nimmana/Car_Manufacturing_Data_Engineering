-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
-- Use historical evidence, not the latest Gold facts or source_batch_id.
-- Exclude Day 2 replay after Day 3 by matching the exact canonical state.
WITH eligible AS (
 SELECT r.run_id, r.requested_batch, r.state_as_of, r.checked_at,
        ROW_NUMBER() OVER (PARTITION BY r.requested_batch ORDER BY r.checked_at,r.run_id) AS rn
 FROM main.car_company_control.reconciliation_runs r
 JOIN main.car_company_control.production_reconciliation p ON r.run_id=p.run_id
 WHERE r.status='PASS' AND p.status='PASS' AND
 ((r.requested_batch='day1' AND r.state_as_of='day1') OR
  (r.requested_batch='day2' AND r.state_as_of='day1,day2') OR
  (r.requested_batch='day3' AND r.state_as_of='day1,day2,day3'))
), sales AS (
 SELECT run_id,currency,SUM(gold_lines) AS active_sales_lines,SUM(gold_net) AS net_revenue
 FROM main.car_company_control.sales_reconciliation
 WHERE status='PASS'
 GROUP BY run_id,currency
)
SELECT e.requested_batch AS batch_id, e.checked_at, e.state_as_of,
       p.gold_orders AS completed_orders,p.gold_units AS production_units,
       s.currency,s.active_sales_lines,s.net_revenue
FROM eligible e
JOIN main.car_company_control.production_reconciliation p ON p.run_id=e.run_id
LEFT JOIN sales s ON s.run_id=e.run_id
WHERE e.rn=1
ORDER BY e.requested_batch,s.currency;
