"""Auditable timestamps and deterministic content hashes; tested without Spark."""
from logic import GOLD, ENTITY, active, digest, serial, key, utcnow

GOLD_AUDIT_SCHEMA = "source_refs STRING, record_hash STRING, created_at TIMESTAMP, updated_at TIMESTAMP, last_processed_batch_id STRING"
def gold_with_audit(desired, previous, silver, batch, now=None):
    now=now or utcnow()
    refs={
        "Dim_Vehicle":("vehicle","vin"),
        "Dim_Plant":("plant","plant_code"),
        "Dim_Dealer":("dealer","dealer_code"),
        "Dim_Date":("calendar","date_key")
    }
    source_indexes={t:{r[natural]:r["raw_id"] for r in active(silver[src])}
                    for t,(src,natural) in refs.items()}
    models={r["model_code"]:r["raw_id"] for r in active(silver["model"])}
    out={}
    for table,rows in desired.items():
        keys=GOLD[table][0]
        prior={tuple(r[k] for k in keys):r for r in previous.get(table,[])}
        out[table]=[]
        for r in rows:
            source=[]
            if table in refs:
                _,natural=refs[table]
                direct=source_indexes[table].get(r[natural])
                if direct:source.append(direct)
                if table=="Dim_Vehicle" and r.get("model_code") in models:source.append(models[r["model_code"]])
            elif table.startswith("Fact_"):
                source.append(r["source_raw_id"])
            # Defect members/extra calendar dates are derived reference rows, documented as such.
            row=dict(r,source_refs=serial(sorted(source)))
            content_hash=digest(serial(row))
            old=prior.get(tuple(r[k] for k in keys))
            same=old is not None and old["record_hash"]==content_hash
            row.update(record_hash=content_hash,created_at=old["created_at"] if old else now,
                       updated_at=old["updated_at"] if same else now,
                       last_processed_batch_id=old["last_processed_batch_id"] if same else batch)
            out[table].append(row)
    return out

def audit_rows(raws,counts,run_id,run_ts):
    """One source/file/batch/first landing date row per attempt."""
    locations={}
    for r in raws:
        loc=(r["input_file"],r["ingested_at"].date())
        if r["source"] in locations:assert locations[r["source"]]==loc,"Mixed file/load dates per source"
        locations[r["source"]]=loc
    rows=[]
    for source,a in sorted(counts.items()):
        source_file,load_date=locations[source]
        assert a["received"]==sum(a[k] for k in ("inserted","updated","deleted_cancelled","invalid","duplicate","skipped"))
        rows.append(dict(run_id=run_id,run_ts=run_ts,batch_id=raws[0]["batch_id"],source=source,
                         source_file=source_file,load_date=load_date,attempt_date=run_ts.date(),
                         quarantined=a["invalid"]+a["duplicate"],**a))
    return rows
