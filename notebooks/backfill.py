"""Explicit unknown-key evidence and controlled backfill events."""
from logic import GOLD,active,serial,digest,utcnow
BACKFILL_SCHEMA="event_id STRING, batch_id STRING, fact_table STRING, business_key STRING, field STRING, old_key STRING, new_key STRING, planned_at TIMESTAMP, resolved_at TIMESTAMP, status STRING"
UNKNOWN_SCHEMA="issue_id STRING, fact_table STRING, business_key STRING, field STRING, natural_key STRING, reason STRING, last_checked_at TIMESTAMP"
REF_FIELDS={"Fact_Production":("vehicle_key","plant_key","defect_key"),"Fact_Sales":("vehicle_key","dealer_key")}
def facts_index(gold,table):
    keys=GOLD[table][0]
    return {serial([r[k] for k in keys]):r for r in gold.get(table,[])}
def backfill_plan(previous,desired,batch,now=None):
    now=now or utcnow();out=[]
    for table,fields in REF_FIELDS.items():
        old=facts_index(previous,table)
        for k,row in facts_index(desired,table).items():
            for f in fields:
                if k in old and old[k][f]=="UNKNOWN" and row[f]!="UNKNOWN":
                    out.append(dict(event_id=digest(batch,table,k,f,old[k][f],row[f]),batch_id=batch,fact_table=table,
                      business_key=k,field=f,old_key="UNKNOWN",new_key=row[f],planned_at=now,resolved_at=None,status="PLANNED"))
    return out
def resolve_backfills(planned,actual,now=None):
    now=now or utcnow();out=[]
    for event in planned:
        row=facts_index(actual,event["fact_table"]).get(event["business_key"])
        if row and row[event["field"]]==event["new_key"]:
            out.append(dict(event,status="RESOLVED",resolved_at=now))
    return out
def unresolved_references(gold,silver,now=None):
    now=now or utcnow();out=[]
    for fact,source,fields in (("Fact_Production","production",REF_FIELDS["Fact_Production"]),("Fact_Sales","sales",REF_FIELDS["Fact_Sales"])):
        keys=GOLD[fact][0]
        source_rows={serial([r[k] for k in keys]):r for r in active(silver[source])}
        for k,row in facts_index(gold,fact).items():
            for f in fields:
                if row[f]!="UNKNOWN":continue
                natural={"vehicle_key":"vin","plant_key":"plant_code","dealer_key":"dealer_code","defect_key":"primary_defect_code"}[f]
                value=source_rows[k].get(natural)
                reason="QUALITY_NOT_SUPPLIED" if f=="defect_key" and not row.get("inspected_flag") else "REFERENCE_NOT_FOUND"
                out.append(dict(issue_id=digest(fact,k,f),fact_table=fact,business_key=k,field=f,natural_key=value,reason=reason,last_checked_at=now))
    return out
