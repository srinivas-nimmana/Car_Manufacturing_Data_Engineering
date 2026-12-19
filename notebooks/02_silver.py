# Databricks notebook source
# Member 2
from uuid import uuid4
from audit import audit_rows
from cloud_clean import normalize_in_spark,cleaning_summary,CLEANING_SCHEMA
from logic import utcnow,is_reference_batch
from pyspark.sql import functions as F
from logic import apply_batch, ENTITY, META, ERROR_SCHEMA, AUDIT_SCHEMA
from runtime import config, read_rows, merge, state

catalog,batch,folder=config(spark,dbutils)
run_id=uuid4().hex
run_ts=utcnow()
raw_df=spark.table(f"{catalog}.car_company_bronze.raw_events").where(F.col("batch_id")==batch)
raw=[r.asDict(recursive=True) for r in normalize_in_spark(raw_df,batch).collect()]
assert raw, "Run Bronze first"
if batch in ("day2","day3") or is_reference_batch(batch):
    prerequisite={"day2":"day1","day3":"day2"}.get(batch,"day1")
    done={r["batch_id"] for r in read_rows(spark,f"{catalog}.car_company_control.successful_batches")}
    assert prerequisite in done, f"Complete {prerequisite} before {batch}"
previous=state(spark,catalog)
current,changed,errors,audit=apply_batch(raw,previous,applied_at=run_ts)
for source,rows in changed.items():
    _,keys,schema=ENTITY[source]
    merge(spark,f"{catalog}.car_company_silver.{source}",rows,schema+", "+META,keys,guard="fingerprint")
merge(spark,f"{catalog}.car_company_control.quarantine",errors,ERROR_SCHEMA,["raw_id"],update=False)
logs=audit_rows(raw,audit,run_id,run_ts)
merge(spark,f"{catalog}.car_company_control.audit",logs,AUDIT_SCHEMA,["run_id","source"])
cleanup=cleaning_summary(raw,run_id,batch,run_ts)
merge(spark,f"{catalog}.car_company_control.cleaning_audit",cleanup,CLEANING_SCHEMA,["run_id","source"])
display(spark.createDataFrame(cleanup,schema=CLEANING_SCHEMA))
display(spark.createDataFrame(logs,schema=AUDIT_SCHEMA))
display(spark.table(f"{catalog}.car_company_control.quarantine"))
