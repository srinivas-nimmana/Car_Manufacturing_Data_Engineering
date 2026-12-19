-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
-- Latest Silver attempt; the actual Databricks job status is the final acceptance gate.
WITH latest_attempt AS (
 SELECT DISTINCT run_id,batch_id,run_ts
 FROM main.car_company_control.audit
 ORDER BY run_ts DESC,run_id DESC LIMIT 1
)
SELECT a.run_id,a.batch_id,a.run_ts,
       COALESCE(r.status,'NOT_RECONCILED') AS reconciliation_status,
       r.details,r.state_as_of,r.checked_at,
       CASE WHEN b.last_run_id=a.run_id AND b.status='SUCCESS' THEN 'SUCCESS'
            ELSE 'NO_SUCCESS_CHECKPOINT_FOR_ATTEMPT' END AS checkpoint_status
FROM latest_attempt a
LEFT JOIN main.car_company_control.reconciliation_runs r ON r.run_id=a.run_id
LEFT JOIN main.car_company_control.successful_batches b ON b.batch_id=a.batch_id;
