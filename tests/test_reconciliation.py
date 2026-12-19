import sys
from pathlib import Path
from datetime import datetime
from decimal import Decimal
from copy import deepcopy
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import ENTITY,load_raw,apply_batch,make_gold
from reconciliation import evidence,canonical_cdc
root=Path(__file__).resolve().parents[1]/"data"
state={s:[] for s in ENTITY}
for i,b in enumerate(("day1","day2","day3"),1):
    t=datetime(2026,12,14+i,9)
    raw=load_raw(root/b,b,t);state,_,_,counts=apply_batch(raw,state,t)
    cdc=canonical_cdc(raw,counts,t)
    assert all(r["status"]=="PASS" for r in cdc)
    gold=make_gold(state)
    p,s,problems=evidence(state,state,gold,"test",b,b,t)
    assert not problems and p["status"]=="PASS" and all(r["status"]=="PASS" for r in s)
    expected_net=[Decimal("18478500.00"),Decimal("20376000.00"),Decimal("22059000.00")][i-1]
    assert sum(r["source_net"] for r in s)==sum(r["silver_net"] for r in s)==sum(r["gold_net"] for r in s)==expected_net
# Negative tests: persistable FAIL rows and blocking messages.
broken=deepcopy(gold);broken["Fact_Sales"][0]["net_sales_amount"]+=Decimal("1.00")
p,s,problems=evidence(state,state,broken,"test","day3","day3",t)
assert any(r["status"]=="FAIL" for r in s) and problems
broken=deepcopy(gold);broken["Fact_Production"].pop()
p,s,problems=evidence(state,state,broken,"test","day3","day3",t)
assert p["status"]=="FAIL" and problems
broken=deepcopy(state);broken["sales"][0]["net_sales_amount"]+=Decimal("1")
_,_,problems=evidence(state,broken,gold,"test","day3","day3",t)
assert "Source/Silver state differs" in problems
print("PASS: three-layer reconciliation evidence; corrupt source, sales amount and production count detected.")
