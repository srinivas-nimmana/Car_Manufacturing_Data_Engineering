# Databricks notebook source
# Member 3. For this small teaching dataset, build the desired current snapshot
# from Silver and MERGE it into the seven Gold tables (not append).
from logic import make_gold, GOLD
from runtime import config,state,merge,read_rows
from audit import gold_with_audit,GOLD_AUDIT_SCHEMA
from backfill import BACKFILL_SCHEMA,UNKNOWN_SCHEMA,backfill_plan,resolve_backfills,unresolved_references
from pyspark.sql import functions as F
catalog,batch,folder=config(spark,dbutils)
current=state(spark,catalog)
assert current["vehicle"], "Run Silver first"
previous={t:read_rows(spark,f"{catalog}.car_company_gold.{t}") for t in GOLD}
gold=gold_with_audit(make_gold(current),previous,current,batch)
c=f"{catalog}.car_company_control"
# Save planned changes first so a retry can finish an interrupted backfill.
merge(spark,f"{c}.dimension_backfills",backfill_plan(previous,gold,batch),BACKFILL_SCHEMA,["event_id"],update=False)
for table,(keys,schema) in GOLD.items():
    merge(spark,f"{catalog}.car_company_gold.{table}",gold[table],schema+", "+GOLD_AUDIT_SCHEMA,keys,snapshot=True,guard="record_hash")
print({table:len(rows) for table,rows in gold.items()})

actual={t:read_rows(spark,f"{catalog}.car_company_gold.{t}") for t in GOLD}
pending=read_rows(spark,f"{c}.dimension_backfills",(F.col("batch_id")==batch)&(F.col("status")=="PLANNED"))
resolved=resolve_backfills(pending,actual)
merge(spark,f"{c}.dimension_backfills",resolved,BACKFILL_SCHEMA,["event_id"])
assert len(resolved)==len(pending),"A planned backfill did not resolve"
merge(spark,f"{c}.unresolved_fact_refs",unresolved_references(actual,current),UNKNOWN_SCHEMA,["issue_id"],snapshot=True)
display(spark.table(f"{c}.unresolved_fact_refs"))
display(spark.table(f"{c}.dimension_backfills").where(F.col("batch_id")==batch))
