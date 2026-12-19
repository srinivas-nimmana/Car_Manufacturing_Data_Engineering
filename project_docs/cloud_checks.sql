-- Replace main with the catalog assigned to you.
USE CATALOG main;

-- Exactly seven business tables; control tables live outside Gold.
SHOW TABLES IN car_company_gold;
SELECT * FROM car_company_control.cleaning_audit ORDER BY attempt_ts, source;
SELECT * FROM car_company_control.cdc_reconciliation ORDER BY load_date, batch_id, source;
SELECT * FROM car_company_control.audit ORDER BY run_ts, source;
SELECT * FROM car_company_control.production_reconciliation ORDER BY checked_at;
SELECT * FROM car_company_control.sales_reconciliation ORDER BY checked_at, invoice_date, currency;
SELECT * FROM car_company_control.reconciliation_runs ORDER BY checked_at;
SELECT * FROM car_company_control.quarantine;
SELECT * FROM car_company_control.unresolved_fact_refs;
SELECT * FROM car_company_control.dimension_backfills;
SELECT * FROM car_company_control.watermarks;
SELECT * FROM car_company_control.successful_batches;

SELECT COUNT(*) AS production_rows, SUM(units_produced) AS production_units,
       COUNT(DISTINCT vin) AS completed_vins
FROM car_company_gold.Fact_Production;
SELECT invoice_date, currency, COUNT(*) AS sales_lines, SUM(units_sold) AS units,
       SUM(gross_amount) AS gross, SUM(discount_amount) AS discount, SUM(net_sales_amount) AS net
FROM car_company_gold.Fact_Sales
GROUP BY invoice_date,currency ORDER BY invoice_date,currency;
SELECT COUNT(*) AS duplicate_production_keys FROM (
  SELECT production_order_id,vin FROM car_company_gold.Fact_Production
  GROUP BY production_order_id,vin HAVING COUNT(*)>1
);
SELECT COUNT(*) AS duplicate_invoice_line_keys FROM (
  SELECT invoice_id,invoice_line_no FROM car_company_gold.Fact_Sales
  GROUP BY invoice_id,invoice_line_no HAVING COUNT(*)>1
);
-- Before and after a replay, compare hashes and timestamps on the same rows.
SELECT production_order_id,vin,record_hash,created_at,updated_at,last_processed_batch_id
FROM car_company_gold.Fact_Production ORDER BY production_order_id,vin;
SELECT invoice_id,invoice_line_no,record_hash,created_at,updated_at,last_processed_batch_id
FROM car_company_gold.Fact_Sales ORDER BY invoice_id,invoice_line_no;
-- Trace a fact to its immutable source event.
SELECT f.production_order_id,f.vin,b.source,b.input_file,b.row_number,b.ingested_at
FROM car_company_gold.Fact_Production f JOIN car_company_bronze.raw_events b
ON f.source_raw_id=b.raw_id;
