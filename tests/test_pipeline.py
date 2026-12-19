import sys,json
from pathlib import Path
from decimal import Decimal
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import load_raw,apply_batch,make_gold,assert_reconciled,metric_summary,ENTITY
root=Path(__file__).resolve().parents[1]/"data"
state={s:[] for s in ENTITY}
expected=[(18,13,Decimal("18478500.00"),0),(20,14,Decimal("20376000.00"),3),(19,15,Decimal("22059000.00"),4)]
expected_cdc={"day2":{"production":(2,1,0),"sales":(2,1,1)},"day3":{"production":(0,2,1),"sales":(2,1,1)}}
for batch,(pr,sr,net,known) in zip(("day1","day2","day3"),expected):
    state,changed,errors,audit=apply_batch(load_raw(root/batch,batch),state)
    assert not errors,errors
    gold=make_gold(state);assert_reconciled(state,gold);m=metric_summary(gold)
    assert (m["production_rows"],m["sales_rows"],m["net"],m["inspected"])==(pr,sr,net,known),m
    assert len(gold)==7 and len(gold["Dim_Date"])==75
    assert all(v["received"]==sum(v[k] for k in v if k!="received") for v in audit.values())
    if batch in expected_cdc:
        for entity,counts in expected_cdc[batch].items():assert tuple(audit[entity][k] for k in ("inserted","updated","deleted_cancelled"))==counts
    print(batch,json.dumps(m,default=str), "audit",audit)
before=make_gold(state)
for batch in ("day2","day3","day1"):
    state,changed,errors,audit=apply_batch(load_raw(root/batch,batch),state)
    assert not any(changed.values()),"Replay changed state"
    assert not errors
    assert make_gold(state)==before
assert_reconciled(state,before)
# Independent error path using temporary test records; original company files remain untouched.
from copy import deepcopy
raw=load_raw(root/"day1","day1");r=next(x for x in raw if x["source"]=="vehicle")
bad=deepcopy(r);bad["raw_id"]="test-invalid";payload=json.loads(bad["raw_payload"]);payload["vin"]="BAD";bad["raw_payload"]=json.dumps(payload)
dupe=deepcopy(r);dupe["raw_id"]="test-duplicate";dupe["row_number"]=9999
_,_,errs,au=apply_batch([r,bad,dupe],{s:[] for s in ENTITY})
assert len(errs)==2 and au["vehicle"]["invalid"]==1 and au["vehicle"]["duplicate"]==1
print("PASS: actual Day 1/2/3 data, README CDC operation counts, 15 Day 3 sales rows, all replay and validation checks.")

# Test late reference handling separately; company Day 2/3 need no new dimensions.
from copy import deepcopy
missing=deepcopy(state);missing["dealer"]=[r for r in missing["dealer"] if r["dealer_code"]!="DL02"]
assert any(r["dealer_key"]=="UNKNOWN" for r in make_gold(missing)["Fact_Sales"])
assert all(r["dealer_key"]!="UNKNOWN" for r in make_gold(state)["Fact_Sales"])
# Missing quality is NOT assumed defect-free; source NONE is distinct from UNKNOWN.
assert any(r["defect_key"]=="UNKNOWN" and r["defect_count"] is None for r in before["Fact_Production"])
assert any(r["defect_key"]=="NO_DEFECT" and r["defect_count"]==0 for r in before["Fact_Production"])
print("PASS: unknown/backfill and quality distinction.")
