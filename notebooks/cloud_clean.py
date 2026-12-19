"""Databricks PySpark pre-cleaning. Raw Bronze rows stay immutable."""
from pyspark.sql import functions as F,types as T
from logic import file_contract

CLEANING_SCHEMA="run_id STRING, batch_id STRING, source STRING, attempt_ts TIMESTAMP, raw_records LONG, normalized_records LONG, normalized_fields LONG"

def normalize_in_spark(raw_df,batch):
    """Use Spark expressions, not a row UDF, for trim/case/blank normalization.

    Keep raw_payload for lineage and quarantine. The typed/business validation and
    small per-key CDC state machine run immediately afterwards in logic.py.
    """
    output=None
    for source,(_,names) in sorted(file_contract(batch).items()):
        names=sorted(names)
        schema=T.StructType([T.StructField(n,T.StringType(),True) for n in names])
        df=(raw_df.where(F.col("source")==source)
            .withColumn("_parsed",F.from_json(F.col("raw_payload"),schema)))
        fields=[];changes=F.lit(0)
        for name in names:
            original=F.col("_parsed").getField(name)
            clean=F.regexp_replace(original,r"^\s+|\s+$","")
            clean=F.when(F.length(clean)==0,F.lit(None).cast("string")).otherwise(clean)
            if name.endswith("_code") or name in ("vin","currency","status","operation","invoice_id","production_order_id"):
                clean=F.upper(clean)
            fields.append(clean.alias(name))
            changes=changes+(~original.eqNullSafe(clean)).cast("int")
        # Preserve structural CSV errors for the same exception handling path.
        bad=F.col("_parsed").isNull()|F.get_json_object(F.col("raw_payload"),"$._extra_unmapped_values").isNotNull()
        df=(df.withColumn("clean_payload",F.when(bad,F.col("raw_payload")).otherwise(F.to_json(F.struct(*fields),options={"ignoreNullFields":"false"})))
            .withColumn("cleaned_field_count",F.when(bad,F.lit(0)).otherwise(changes))
            .drop("_parsed"))
        output=df if output is None else output.unionByName(df)
    return output

def cleaning_summary(rows,run_id,batch,now):
    grouped={}
    for r in rows:
        a=grouped.setdefault(r["source"],[0,0,0])
        a[0]+=1;a[1]+=int(r["cleaned_field_count"]>0);a[2]+=r["cleaned_field_count"]
    return [dict(run_id=run_id,batch_id=batch,source=s,attempt_ts=now,raw_records=a[0],normalized_records=a[1],normalized_fields=a[2]) for s,a in grouped.items()]
