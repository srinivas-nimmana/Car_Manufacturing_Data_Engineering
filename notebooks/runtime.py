"""Databricks-only table operations; logic.py can be tested locally."""
import re, uuid
from pyspark.sql import functions as F
from logic import ENTITY, META, RAW_SCHEMA, ERROR_SCHEMA, AUDIT_SCHEMA, GOLD

def config(spark,dbutils):
    dbutils.widgets.text("catalog","main")
    dbutils.widgets.text("batch","day1")
    catalog=dbutils.widgets.get("catalog").strip();batch=dbutils.widgets.get("batch").strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog): raise ValueError("Use an existing simple catalog name")
    if batch not in ("day1","day2","day3"): raise ValueError("Select day1, day2 or day3")
    spark.conf.set("spark.sql.session.timeZone","UTC")
    for schema in ("car_company_bronze","car_company_silver","car_company_gold","car_company_control"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.car_company_bronze.inputs")
    return catalog,batch,f"/Volumes/{catalog}/car_company_bronze/inputs/{batch}"

def read_rows(spark,table,where=None):
    if not spark.catalog.tableExists(table):return []
    df=spark.table(table)
    if where is not None:df=df.where(where)
    return [r.asDict(recursive=True) for r in df.collect()]

def merge(spark,table,rows,schema,keys,snapshot=False,update=True):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({schema}) USING DELTA")
    if not rows and not snapshot:return
    df=spark.createDataFrame(rows,schema=schema)
    view="tmp_"+uuid.uuid4().hex
    df.createOrReplaceTempView(view)
    on=" AND ".join(f"t.{k}=s.{k}" for k in keys)
    clause="WHEN MATCHED THEN UPDATE SET *" if update else ""
    remove="WHEN NOT MATCHED BY SOURCE THEN DELETE" if snapshot else ""
    spark.sql(f"MERGE INTO {table} t USING {view} s ON {on} {clause} WHEN NOT MATCHED THEN INSERT * {remove}")
    spark.catalog.dropTempView(view)

def state(spark,catalog):
    return {source:read_rows(spark,f"{catalog}.car_company_silver.{source}") for source in ENTITY}
