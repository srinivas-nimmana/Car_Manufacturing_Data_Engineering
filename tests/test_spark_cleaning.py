"""Run in an environment with PySpark + Java (or in Databricks), not required locally."""
import sys,json
from pathlib import Path
try:
    from pyspark.sql import SparkSession
except ImportError:
    print("SKIP: Spark smoke test requires PySpark/Databricks.")
    raise SystemExit(0)
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import RAW_SCHEMA,load_raw,normalize,serial,digest
from cloud_clean import normalize_in_spark
root=Path(__file__).resolve().parents[1]/"data"
spark=SparkSession.builder.getOrCreate()
r=next(r for r in load_raw(root/"day1","day1") if r["source"]=="vehicle")
obj=json.loads(r["raw_payload"]);obj["vin"]=" "+obj["vin"].lower()+" ";r["raw_payload"]=serial(obj);r["payload_hash"]=digest(r["raw_payload"])
cleaned=normalize_in_spark(spark.createDataFrame([r],schema=RAW_SCHEMA),"day1").collect()[0].asDict()
assert cleaned["cleaned_field_count"]>0 and cleaned["raw_payload"]==r["raw_payload"]
assert normalize(cleaned)["fingerprint"]==normalize(r)["fingerprint"]
print("PASS: Spark normalized whitespace and case while preserving raw payload and fingerprint.")
