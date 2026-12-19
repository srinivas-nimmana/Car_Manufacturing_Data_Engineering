from pathlib import Path
import sys
from datetime import datetime
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import load_raw,apply_batch,make_gold,ENTITY,key
from audit import gold_with_audit,audit_rows
root=Path(__file__).resolve().parents[1]/"data"
t1=datetime(2026,12,15,9);t2=datetime(2026,12,16,9);t3=datetime(2026,12,17,9)
raw=load_raw(root/"day1","day1",t1)
s1,_,_,a1=apply_batch(raw,{e:[] for e in ENTITY},t1)
g1=gold_with_audit(make_gold(s1),{},s1,"day1",t1)
raw2=load_raw(root/"day2","day2",t2)
s2,_,_,a2=apply_batch(raw2,s1,t2)
g2=gold_with_audit(make_gold(s2),g1,s2,"day2",t2)
p1=next(r for r in s1["production"] if r["production_order_id"]=="PO00006")
p2=next(r for r in s2["production"] if r["production_order_id"]=="PO00006")
assert p2["created_at"]==p1["created_at"]==t1 and p2["updated_at"]==t2
assert p2["source_ingested_at"]==t2 and p2["source_file"]=="fact_production_day2_incremental.csv"
f1=next(r for r in g1["Fact_Production"] if r["production_order_id"]=="PO00006")
f2=next(r for r in g2["Fact_Production"] if r["production_order_id"]=="PO00006")
assert f2["created_at"]==f1["created_at"]==t1 and f2["updated_at"]==t2 and f1["record_hash"]!=f2["record_hash"]
s3,changes,_,attempt=apply_batch(raw2,s2,t3)
assert not any(changes.values())
g3=gold_with_audit(make_gold(s3),g2,s3,"day2",t3)
assert g3==g2,"Gold replay must preserve audit columns"
logs=audit_rows(raw2,attempt,"replay-test",t3)
assert all(r["load_date"]==t2.date() and r["attempt_date"]==t3.date() and r["skipped"]==r["received"] and r["quarantined"]==0 for r in logs)
print("PASS: raw lineage, created/updated timestamps, stable hashes and replay audit.")
