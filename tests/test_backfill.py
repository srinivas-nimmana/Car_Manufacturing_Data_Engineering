from pathlib import Path
import sys,tempfile,csv,json
from datetime import datetime
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import ENTITY,load_raw,apply_batch,make_gold,metric_summary,batch_order,assert_reconciled
from audit import gold_with_audit
from backfill import backfill_plan,resolve_backfills,unresolved_references
root=Path(__file__).resolve().parents[1]/"data"
t1=datetime(2026,12,15,9);t2=datetime(2026,12,18,9);t3=datetime(2026,12,19,9)
baseline=load_raw(root/"day1","day1",t1)
# Remove one reference ONLY in memory to simulate an actual delayed file.
dealer=next(r for r in baseline if r["source"]=="dealer" and json.loads(r["raw_payload"])["dealer_code"]=="DL02")
baseline=[r for r in baseline if r["raw_id"]!=dealer["raw_id"]]
s1,_,_,_=apply_batch(baseline,{s:[] for s in ENTITY},t1)
g1=gold_with_audit(make_gold(s1),{},s1,"day1",t1);m1=metric_summary(g1)
pending=unresolved_references(g1,s1,t1)
assert any(r["natural_key"]=="DL02" and r["reason"]=="REFERENCE_NOT_FOUND" for r in pending)
batch="ref_20261218090000"
with tempfile.TemporaryDirectory() as tmp:
    record=json.loads(dealer["raw_payload"])
    with open(Path(tmp)/"dealer_master.csv","w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(record));w.writeheader();w.writerow(record)
    raw=load_raw(tmp,batch,t2)
    s2,_,errors,counts=apply_batch(raw,s1,t2)
    assert not errors and counts["dealer"]["inserted"]==1
    g2=gold_with_audit(make_gold(s2),g1,s2,batch,t2)
    plan=backfill_plan(g1,g2,batch,t2)
    assert plan and all(r["field"]=="dealer_key" for r in plan)
    assert len(resolve_backfills(plan,g2,t2))==len(plan)
    assert not any(r["natural_key"]=="DL02" for r in unresolved_references(g2,s2,t2))
    assert metric_summary(g2)==m1,"Backfill must not alter totals"
    s3,changed,err,_=apply_batch(raw,s2,t3)
    assert not err and not any(changed.values()) and gold_with_audit(make_gold(s3),g2,s3,batch,t3)==g2
    assert_reconciled(s3,g2)
    assert batch_order({batch,"day1","day2","day3"})==["day1","day2","day3",batch]
print("PASS: actual reference-file upsert, unknown-key tracking, controlled backfill, preserved totals and idempotent replay.")
