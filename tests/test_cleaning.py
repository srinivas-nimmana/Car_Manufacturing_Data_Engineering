"""Local tests of canonical cleanup and validation; Spark integration tested separately."""
from pathlib import Path
import sys,json
from copy import deepcopy
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"notebooks"))
from logic import ENTITY,load_raw,apply_batch,serial,standardize_payload
root=Path(__file__).resolve().parents[1]/"data"
raw=load_raw(root/"day1","day1")
v=next(r for r in raw if r["source"]=="vehicle")
s=next(r for r in raw if r["source"]=="sales")
original=json.loads(v["raw_payload"]);m=deepcopy(v);dirty=dict(original,vin=" "+original["vin"].lower()+" ",model_code=" "+original["model_code"].lower()+" ")
m["raw_payload"]=serial(dirty)
blank=deepcopy(v);blank["raw_id"]="bad";blank["row_number"]=999;blank["raw_payload"]=serial(dict(original,vin=" "))
dupe=deepcopy(v);dupe["raw_id"]="duplicate";dupe["row_number"]=998
bad_amount=deepcopy(s);bad_amount["raw_payload"]=serial(dict(json.loads(s["raw_payload"]),net_sales_amount="1.00"))
clean=deepcopy(m);clean["clean_payload"]=serial(standardize_payload(dirty))
state,_,errors,counts=apply_batch([m,blank,dupe,bad_amount],{e:[] for e in ENTITY})
assert state["vehicle"][0]["vin"]==original["vin"]
assert counts["vehicle"]["inserted"]==1 and counts["vehicle"]["duplicate"]==1 and counts["vehicle"]["invalid"]==1
assert counts["sales"]["invalid"]==1 and len(errors)==3
assert any(r["raw_payload"]==blank["raw_payload"] for r in errors)
# Simulate the Spark-normalized payload; core rules and fingerprint stay identical.
other,_,_,_=apply_batch([clean],{e:[] for e in ENTITY})
assert other["vehicle"][0]["fingerprint"]==state["vehicle"][0]["fingerprint"]
print("PASS: whitespace, case, blank VIN, normalized duplicates, invalid amount and raw exception lineage.")
