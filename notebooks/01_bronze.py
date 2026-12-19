# Databricks notebook source
# Member 1
import json
from logic import load_raw, RAW_SCHEMA, file_contract
from runtime import config, merge, read_rows
from pyspark.sql import functions as F

catalog,batch,folder=config(spark,dbutils)
raw=load_raw(folder,batch)
table=f"{catalog}.car_company_bronze.raw_events"
prior={r["raw_id"]:r["raw_payload"] for r in read_rows(spark,table,F.col("batch_id")==batch)}
if prior and set(prior)!={r["raw_id"] for r in raw}:
    raise ValueError("Batch contents changed. Use a new batch ID.")
for row in raw:
    if row["raw_id"] in prior and prior[row["raw_id"]]!=row["raw_payload"]:
        raise ValueError("An already landed source file changed. Use a new batch ID.")
merge(spark,table,raw,RAW_SCHEMA,["raw_id"],update=False)
display(spark.table(table).where(F.col("batch_id")==batch).groupBy("source").count())

# Schema additions are retained in the untouched input and raw payload.
# Log them without automatically changing the curated warehouse schema.
notices=[]
for row in raw:
    known=file_contract(batch)[row["source"]][1]
    extra=sorted(set(json.loads(row["raw_payload"]))-known-{"_invalid_json"})
    if extra:
        notices.append(dict(raw_id=row["raw_id"],batch_id=batch,source=row["source"],
                            extra_columns=", ".join(extra)))
merge(spark,f"{catalog}.car_company_control.schema_notices",notices,
      "raw_id STRING, batch_id STRING, source STRING, extra_columns STRING",["raw_id"])
