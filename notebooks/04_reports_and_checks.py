# Databricks notebook source
# Member 4: reconcile source -> Silver -> Gold, then publish results.
from pyspark.sql import functions as F
from logic import GOLD,ENTITY,apply_batch,metric_summary,utcnow,batch_order
from reconciliation import canonical_cdc,evidence,CDC_SCHEMA,PRODUCTION_SCHEMA,SALES_SCHEMA,RUN_SCHEMA
from runtime import config,state,read_rows,merge
catalog,batch,folder=config(spark,dbutils)
g=f"{catalog}.car_company_gold";c=f"{catalog}.car_company_control";bronze=f"{catalog}.car_company_bronze.raw_events"
current=state(spark,catalog)
gold={t:read_rows(spark,f"{g}.{t}") for t in GOLD}
attempts=read_rows(spark,f"{c}.audit",F.col("batch_id")==batch)
assert attempts,"Run Silver first"
last=max(attempts,key=lambda r:(r["run_ts"],r["run_id"]))
run_id=last["run_id"];now=utcnow()
previous_success=read_rows(spark,f"{c}.successful_batches")
completed={r["batch_id"] for r in previous_success}|{batch}
ordered=batch_order(completed)
as_of=",".join(ordered)
expected={s:[] for s in ENTITY};cdc=[]
for b in ordered:
    raw=read_rows(spark,bronze,F.col("batch_id")==b)
    assert raw,f"No Bronze rows for {b}"
    expected,_,_,counts=apply_batch(raw,expected,applied_at=now)
    cdc.extend(canonical_cdc(raw,counts,now))
# Persist canonical source classifications by original load date.
# Attempt audit remains separate: replays intentionally report skipped rows.
merge(spark,f"{c}.cdc_reconciliation",cdc,CDC_SCHEMA,["batch_id","source","load_date"])
p,s,problems=evidence(expected,current,gold,run_id,batch,as_of,now)
raw_counts={r["source"]:r["count"] for r in spark.table(bronze).where(F.col("batch_id")==batch).groupBy("source").count().collect()}
latest={r["source"]:r for r in attempts if r["run_id"]==run_id}
if not raw_counts or set(raw_counts)!=set(latest):problems.append("Batch audit/source mismatch")
for source,count in raw_counts.items():
    a=latest.get(source)
    if a is None or count!=a["received"] or count!=sum(a[k] for k in ("inserted","updated","deleted_cancelled","invalid","duplicate","skipped")):problems.append("Attempt count mismatch: "+source)
if any(r["status"]!="PASS" for r in cdc):problems.append("Canonical CDC count mismatch")
# Evidence survives failed reconciliation and is readable in the control schema.
merge(spark,f"{c}.production_reconciliation",[p],PRODUCTION_SCHEMA,["run_id"])
merge(spark,f"{c}.sales_reconciliation",s,SALES_SCHEMA,["run_id","invoice_date","currency"])
merge(spark,f"{c}.reconciliation_runs",[dict(run_id=run_id,requested_batch=batch,state_as_of=as_of,checked_at=now,
      status="FAIL" if problems else "PASS",details="; ".join(problems) or "All checks passed")],RUN_SCHEMA,["run_id"])
display(spark.table(f"{c}.production_reconciliation").where(F.col("run_id")==run_id))
display(spark.table(f"{c}.sales_reconciliation").where(F.col("run_id")==run_id))
display(spark.table(f"{c}.cdc_reconciliation").orderBy("load_date","batch_id","source"))
assert not problems,"; ".join(problems)
print("Reconciliation passed.",metric_summary(gold))
display(spark.sql(f"""
SELECT COUNT(*) AS completed_order_rows, SUM(units_produced) AS production_volume,
 SUM(actual_hours) AS actual_hours, TRY_DIVIDE(SUM(actual_hours),SUM(units_produced)) AS avg_hours,
 SUM(inspected_flag) AS inspected_vins,
 100*TRY_DIVIDE(SUM(inspected_flag),COUNT(*)) AS quality_coverage_pct,
 100*TRY_DIVIDE(SUM(first_pass_flag),SUM(inspected_flag)) AS first_pass_yield_pct_known,
 SUM(defect_count) AS known_defects, SUM(rework_hours) AS known_rework_hours,
 CASE WHEN SUM(inspected_flag)=COUNT(*) THEN 100*TRY_DIVIDE(SUM(defect_count),SUM(units_produced)) END AS defects_per_100_all,
 CASE WHEN SUM(inspected_flag)=COUNT(*) THEN TRY_DIVIDE(SUM(rework_hours),SUM(units_produced)) END AS rework_per_vehicle_all,
 100*TRY_DIVIDE(SUM(defect_count),SUM(CASE WHEN inspected_flag=1 THEN units_produced ELSE 0 END)) AS defects_per_100_inspected,
 TRY_DIVIDE(SUM(rework_hours),SUM(CASE WHEN inspected_flag=1 THEN units_produced ELSE 0 END)) AS rework_per_inspected_vehicle,
 AVG(cycle_hours) AS avg_cycle_hours_known, COUNT(cycle_hours) AS cycle_hours_coverage_count
FROM {g}.Fact_Production
"""))
display(spark.sql(f"""
SELECT d.full_date, p.plant_name, v.model_name,
 SUM(f.units_produced) AS production_volume,
 TRY_DIVIDE(SUM(f.actual_hours),SUM(f.units_produced)) AS avg_hours,
 100*TRY_DIVIDE(SUM(f.first_pass_flag),SUM(f.inspected_flag)) AS first_pass_yield_pct_known,
 100*TRY_DIVIDE(SUM(f.inspected_flag),COUNT(*)) AS quality_coverage_pct,
 SUM(f.defect_count) AS known_defects, SUM(f.rework_hours) AS known_rework_hours,
 CASE WHEN SUM(f.inspected_flag)=COUNT(*) THEN 100*TRY_DIVIDE(SUM(f.defect_count),SUM(f.units_produced)) END AS defects_per_100_all,
 CASE WHEN SUM(f.inspected_flag)=COUNT(*) THEN TRY_DIVIDE(SUM(f.rework_hours),SUM(f.units_produced)) END AS rework_per_vehicle_all,
 AVG(f.cycle_hours) AS avg_cycle_hours_known,COUNT(f.cycle_hours) AS cycle_hours_coverage_count
FROM {g}.Fact_Production f JOIN {g}.Dim_Date d USING(date_key)
 JOIN {g}.Dim_Plant p USING(plant_key) JOIN {g}.Dim_Vehicle v USING(vehicle_key)
GROUP BY d.full_date,p.plant_name,v.model_name
ORDER BY d.full_date,p.plant_name,v.model_name
"""))
display(spark.sql(f"""
SELECT currency,COUNT(*) AS sales_rows,SUM(units_sold) AS units_sold,
 SUM(gross_amount) AS gross_revenue,SUM(discount_amount) AS discount,SUM(net_sales_amount) AS net_revenue,
 TRY_DIVIDE(SUM(CASE WHEN units_sold>0 THEN net_sales_amount ELSE 0 END),SUM(CASE WHEN units_sold>0 THEN units_sold ELSE 0 END)) AS avg_selling_price,
 100*TRY_DIVIDE(SUM(discount_amount),SUM(gross_amount)) AS discount_rate_pct,
 TRY_DIVIDE(SUM(net_sales_amount),SUM(gross_amount)) AS sales_realization
FROM {g}.Fact_Sales GROUP BY currency
"""))
display(spark.sql(f"""
SELECT d.year,d.month,v.model_name,dd.dealer_name,dd.region,f.currency,
 SUM(f.units_sold) AS vehicles_sold,SUM(f.net_sales_amount) AS net_revenue,
 TRY_DIVIDE(SUM(CASE WHEN f.units_sold>0 THEN f.net_sales_amount ELSE 0 END),SUM(CASE WHEN f.units_sold>0 THEN f.units_sold ELSE 0 END)) AS avg_selling_price,
 100*TRY_DIVIDE(SUM(f.discount_amount),SUM(f.gross_amount)) AS discount_pct,
 TRY_DIVIDE(SUM(f.net_sales_amount),SUM(f.gross_amount)) AS sales_realization
FROM {g}.Fact_Sales f JOIN {g}.Dim_Date d USING(date_key)
 JOIN {g}.Dim_Dealer dd USING(dealer_key) JOIN {g}.Dim_Vehicle v USING(vehicle_key)
GROUP BY d.year,d.month,v.model_name,dd.dealer_name,dd.region,f.currency
ORDER BY d.year,d.month,v.model_name,dd.dealer_name
"""))
# Full completion dates (not assumed timestamps) are available for all completed facts.
# Earliest positive posted invoice per VIN; exclude VINs with returns, and unmatched/negative dates.
display(spark.sql(f"""
WITH sales AS (
 SELECT vin,MIN(invoice_date) AS first_sale_date FROM {g}.Fact_Sales
 GROUP BY vin HAVING SUM(CASE WHEN units_sold<0 THEN 1 ELSE 0 END)=0
),
completed AS (
 SELECT s.vin,s.first_sale_date,MAX(p.completion_date) AS completion_date
 FROM sales s JOIN {g}.Fact_Production p ON s.vin=p.vin AND p.completion_date<=s.first_sale_date
 GROUP BY s.vin,s.first_sale_date
)
SELECT vin,first_sale_date,completion_date,DATEDIFF(first_sale_date,completion_date) AS lead_days
FROM completed
"""))
# As-of date is latest transaction date, not last calendar date or processing day.
display(spark.sql(f"""
WITH event_dates AS (SELECT completion_date AS event_date FROM {g}.Fact_Production UNION ALL SELECT invoice_date FROM {g}.Fact_Sales),
asof AS (SELECT MAX(event_date) AS as_of_date FROM event_dates),
completed AS (SELECT vin,MAX(completion_date) AS completion_date FROM {g}.Fact_Production GROUP BY vin),
sold AS (SELECT vin,SUM(units_sold) sold_units FROM {g}.Fact_Sales GROUP BY vin)
SELECT c.vin,c.completion_date,a.as_of_date,DATEDIFF(a.as_of_date,c.completion_date) AS unsold_age_proxy_days
FROM completed c CROSS JOIN asof a LEFT JOIN sold s USING(vin)
WHERE COALESCE(s.sold_units,0)<=0 AND c.completion_date<=a.as_of_date
"""))
display(spark.sql(f"SELECT * FROM {c}.audit WHERE batch_id='{batch}' ORDER BY source,run_ts"))
display(spark.sql(f"SELECT * FROM {c}.quarantine"))
# Advance per-source high-watermarks only after all reconciliation/KPI checks pass.
# The per-business-key sequence and tombstones are the actual replay guards;
# a source-wide maximum must never reject a valid late change for another key.
old_watermarks={r["source"]:r for r in read_rows(spark,f"{c}.watermarks")}
marks=[]
finished=utcnow()
for source in ENTITY:
    maximum=max((r["source_seq"] for r in current[source]),default=0)
    old=old_watermarks.get(source)
    if old:assert maximum>=old["last_observed_seq"],"Source watermark regressed"
    last_versions=sorted((r["batch_id"] for r in current[source] if r["source_seq"]==maximum))
    marks.append(dict(source=source,last_observed_seq=maximum,last_source_batch_id=last_versions[-1] if last_versions else None,
                      last_checked_batch=batch,last_run_id=run_id,checked_at=finished))
merge(spark,f"{c}.watermarks",marks,
      "source STRING, last_observed_seq LONG, last_source_batch_id STRING, last_checked_batch STRING, last_run_id STRING, checked_at TIMESTAMP",["source"])
old_batch=next((r for r in previous_success if r["batch_id"]==batch),None)
merge(spark,f"{c}.successful_batches",[dict(batch_id=batch,first_completed_at=old_batch["first_completed_at"] if old_batch else finished,
      last_verified_at=finished,last_run_id=run_id,status="SUCCESS")],
      "batch_id STRING, first_completed_at TIMESTAMP, last_verified_at TIMESTAMP, last_run_id STRING, status STRING",["batch_id"])
