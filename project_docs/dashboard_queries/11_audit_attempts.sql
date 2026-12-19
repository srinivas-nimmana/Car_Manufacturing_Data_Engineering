-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT a.run_id,a.run_ts,a.batch_id,a.source,a.load_date,
       a.received,a.inserted,a.updated,a.deleted_cancelled,a.quarantined,a.skipped,
       COALESCE(r.status,'NOT_RECONCILED') AS reconciliation_status
FROM main.car_company_control.audit a
LEFT JOIN main.car_company_control.reconciliation_runs r ON r.run_id=a.run_id
ORDER BY a.run_ts DESC,a.source;
