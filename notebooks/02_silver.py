# Databricks notebook source
# Member 2
from uuid import uuid4
from datetime import datetime
from pyspark.sql import functions as F
from logic import apply_batch, ENTITY, META, ERROR_SCHEMA, AUDIT_SCHEMA
from runtime import config, read_rows, merge, state

catalog,batch,folder=config(spark,dbutils)
raw=read_rows(spark,f"{catalog}.car_company_bronze.raw_events",F.col("batch_id")==batch)
assert raw, "Run Bronze first"
if batch in ("day2","day3"):
    prerequisite={"day2":"day1","day3":"day2"}[batch]
    done={r["batch_id"] for r in read_rows(spark,f"{catalog}.car_company_control.successful_batches")}
    assert prerequisite in done, f"Complete {prerequisite} before {batch}"
previous=state(spark,catalog)
current,changed,errors,audit=apply_batch(raw,previous)
for source,rows in changed.items():
    _,keys,schema=ENTITY[source]
    merge(spark,f"{catalog}.car_company_silver.{source}",rows,schema+", "+META,keys)
merge(spark,f"{catalog}.car_company_control.quarantine",errors,ERROR_SCHEMA,["raw_id"])
run_id=uuid4().hex
run_ts=datetime.utcnow()
logs=[dict(run_id=run_id,run_ts=run_ts,batch_id=batch,source=s,**counts) for s,counts in audit.items()]
for r in logs:
    assert r["received"]==sum(r[k] for k in ("inserted","updated","deleted_cancelled","invalid","duplicate","skipped"))
merge(spark,f"{catalog}.car_company_control.audit",logs,AUDIT_SCHEMA,["run_id","source"])
display(spark.createDataFrame(logs,schema=AUDIT_SCHEMA))
display(spark.table(f"{catalog}.car_company_control.quarantine"))
