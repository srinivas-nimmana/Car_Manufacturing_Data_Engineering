"""Source/Silver/Gold evidence builders. Return PASS/FAIL rows instead of hiding differences."""
from decimal import Decimal
from logic import ENTITY,GOLD,fields,key,active,make_gold,assert_reconciled
CDC_SCHEMA="batch_id STRING, source STRING, source_file STRING, load_date DATE, received LONG, inserted LONG, updated LONG, deleted_cancelled LONG, invalid LONG, duplicate LONG, quarantined LONG, skipped LONG, accounted LONG, status STRING, reconciled_at TIMESTAMP"
PRODUCTION_SCHEMA="run_id STRING, requested_batch STRING, state_as_of STRING, checked_at TIMESTAMP, source_orders LONG, silver_orders LONG, gold_orders LONG, source_vins LONG, silver_vins LONG, gold_vins LONG, source_units LONG, silver_units LONG, gold_units LONG, source_hours DOUBLE, silver_hours DOUBLE, gold_hours DOUBLE, status STRING"
SALES_SCHEMA="run_id STRING, requested_batch STRING, state_as_of STRING, checked_at TIMESTAMP, invoice_date DATE, currency STRING, source_lines LONG, silver_lines LONG, gold_lines LONG, source_units LONG, silver_units LONG, gold_units LONG, source_gross DECIMAL(18,2), silver_gross DECIMAL(18,2), gold_gross DECIMAL(18,2), source_discount DECIMAL(18,2), silver_discount DECIMAL(18,2), gold_discount DECIMAL(18,2), source_net DECIMAL(18,2), silver_net DECIMAL(18,2), gold_net DECIMAL(18,2), status STRING"
RUN_SCHEMA="run_id STRING, requested_batch STRING, state_as_of STRING, checked_at TIMESTAMP, status STRING, details STRING"

def canonical_cdc(raws,counts,now):
    rows=[]
    for s,a in sorted(counts.items()):
        source_rows=[r for r in raws if r["source"]==s]
        loc={(r["input_file"],r["ingested_at"].date()) for r in source_rows}
        assert len(loc)==1,"Expected one first-landed file per source"
        filename,load_date=loc.pop()
        accounted=sum(a[k] for k in ("inserted","updated","deleted_cancelled","invalid","duplicate","skipped"))
        rows.append(dict(batch_id=raws[0]["batch_id"],source=s,source_file=filename,load_date=load_date,**a,
                         quarantined=a["invalid"]+a["duplicate"],accounted=accounted,
                         status="PASS" if len(source_rows)==a["received"]==accounted else "FAIL",reconciled_at=now))
    return rows

def signatures(state):
    out={}
    for src,rows in state.items():
        names=[n for n,_ in fields(ENTITY[src][2])]+["source_seq","is_deleted","raw_id","fingerprint"]
        out[src]={key(src,r):tuple(r[n] for n in names) for r in rows}
    return out

def gold_business(g):
    out={}
    for table,rows in g.items():
        names=[n for n,_ in fields(GOLD[table][1])]
        keys=GOLD[table][0]
        out[table]={tuple(r[k] for k in keys):tuple(r[n] for n in names) for r in rows}
    return out

def evidence(expected,silver,gold,run_id,batch,as_of,now):
    common=dict(run_id=run_id,requested_batch=batch,state_as_of=as_of,checked_at=now)
    p=[r for r in active(expected["production"]) if r["status"]=="COMPLETED"]
    q=[r for r in active(silver["production"]) if r["status"]=="COMPLETED"]
    g=gold["Fact_Production"]
    production=dict(common)
    for layer,rows in (("source",p),("silver",q),("gold",g)):
        production.update({f"{layer}_orders":len(rows),f"{layer}_vins":len({r["vin"] for r in rows}),f"{layer}_units":sum(r["units_produced"] for r in rows),f"{layer}_hours":round(sum(r["actual_hours"] for r in rows),8)})
    production["status"]="PASS" if all(production[f"source_{n}"]==production[f"silver_{n}"]==production[f"gold_{n}"] for n in ("orders","vins","units","hours")) else "FAIL"
    def group(rows):
        o={}
        for r in rows:
            a=o.setdefault((r["invoice_date"],r["currency"]),[0,0,Decimal("0.00"),Decimal("0.00"),Decimal("0.00")])
            a[0]+=1;a[1]+=r["units_sold"]
            for i,k in enumerate(("gross_amount","discount_amount","net_sales_amount"),2):a[i]+=r[k]
        return o
    groups=[group(active(expected["sales"])),group(active(silver["sales"])),group(gold["Fact_Sales"])]
    sales=[]
    for d,c in sorted(set().union(*groups)):
        row=dict(common,invoice_date=d,currency=c)
        for layer,grouped in zip(("source","silver","gold"),groups):
            a=grouped.get((d,c),[0,0,Decimal("0.00"),Decimal("0.00"),Decimal("0.00")])
            row.update({f"{layer}_{n}":v for n,v in zip(("lines","units","gross","discount","net"),a)})
        row["status"]="PASS" if all(row[f"source_{n}"]==row[f"silver_{n}"]==row[f"gold_{n}"] for n in ("lines","units","gross","discount","net")) else "FAIL"
        sales.append(row)
    problems=[]
    if signatures(expected)!=signatures(silver):problems.append("Source/Silver state differs")
    if production["status"]=="FAIL":problems.append("Production row/VIN/unit/hour reconciliation failed")
    if any(r["status"]=="FAIL" for r in sales):problems.append("Sales invoice date/currency amount reconciliation failed")
    try:
        assert_reconciled(expected,gold)
    except AssertionError as exc:problems.append("Gold grain, aggregate or FK check failed: "+str(exc))
    if gold_business(make_gold(expected))!=gold_business(gold):problems.append("Gold row-level values differ from derived source state")
    return production,sales,problems
