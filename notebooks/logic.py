"""Company-provided Day 1 baseline and Day 2/3 fact CDC; small, locally testable logic."""
import csv, json, hashlib, re
from pathlib import Path
from datetime import date, datetime, timezone
from decimal import Decimal

# Logical Silver entities. Day 2/3 fact after-images map to the same state.
ENTITY = {
 "vehicle": ("vehicle_master.csv", ["vin"], "vin STRING, model_code STRING, variant STRING, engine_type STRING, fuel_type STRING, model_year INT"),
 "model": ("model_catalog.csv", ["model_code"], "model_code STRING, model_name STRING, body_type STRING, engine_type STRING, fuel_type STRING"),
 "plant": ("plant_master.csv", ["plant_code"], "plant_code STRING, plant_name STRING, city STRING, state STRING, country STRING, capacity INT"),
 "dealer": ("dealer_master.csv", ["dealer_code"], "dealer_code STRING, dealer_name STRING, region STRING, city STRING, state STRING"),
 "calendar": ("calendar.csv", ["date_key"], "date_key INT, full_date DATE, day INT, month INT, quarter INT, year INT, week INT, day_name STRING"),
 "production": ("production_orders_cdc.csv", ["production_order_id","vin"], "production_order_id STRING, vin STRING, plant_code STRING, planned_start TIMESTAMP, planned_completion TIMESTAMP, actual_start TIMESTAMP, actual_completion TIMESTAMP, completion_date DATE, status STRING, units_produced INT, standard_hours DOUBLE, actual_hours DOUBLE, rework_hours DOUBLE, defect_count INT, primary_defect_code STRING, first_pass_flag INT"),
 "sales": ("dealer_sales.csv", ["invoice_id","invoice_line_no"], "invoice_id STRING, invoice_line_no INT, vin STRING, dealer_code STRING, invoice_date DATE, units_sold INT, gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2), net_sales_amount DECIMAL(18,2), currency STRING"),
}
COLUMNS_DAY1 = {
 "vehicle":"vin model_code variant engine_type fuel_type model_year",
 "model":"model_code model_name body_type engine_type fuel_type",
 "plant":"plant_code plant_name city state country daily_capacity_units",
 "dealer":"dealer_code dealer_name region city state",
 "calendar":"date_key full_date day month quarter year week day_name",
 "production":"production_order_id vin plant_code planned_start planned_completion actual_start actual_completion status units_produced standard_hours actual_hours",
 "sales":"invoice_id invoice_line_no vin dealer_code invoice_date quantity gross_sales_amount discount_amount net_sales_amount currency"
}
COLUMNS_CDC = {
 "production":"batch_id change_timestamp operation production_order_id vin plant_code completion_date units_produced actual_hours rework_hours defect_count primary_defect_code first_pass_flag",
 "sales":"batch_id change_timestamp operation invoice_id invoice_line_no vin dealer_code invoice_date units_sold gross_amount discount_amount net_sales_amount currency"
}
META = "source_seq LONG, change_timestamp TIMESTAMP, op STRING, is_deleted BOOLEAN, raw_id STRING, batch_id STRING, fingerprint STRING, source_file STRING, source_row_number LONG, source_ingested_at TIMESTAMP, source_payload_hash STRING, created_at TIMESTAMP, updated_at TIMESTAMP"
RAW_SCHEMA = "raw_id STRING, source STRING, batch_id STRING, input_file STRING, row_number LONG, raw_payload STRING, payload_hash STRING, ingested_at TIMESTAMP"
ERROR_SCHEMA = "raw_id STRING, source STRING, batch_id STRING, raw_payload STRING, reason STRING, input_file STRING, row_number LONG, payload_hash STRING, ingested_at TIMESTAMP, quarantined_at TIMESTAMP"
AUDIT_SCHEMA = "run_id STRING, run_ts TIMESTAMP, batch_id STRING, source STRING, source_file STRING, load_date DATE, attempt_date DATE, quarantined LONG, received LONG, inserted LONG, updated LONG, deleted_cancelled LONG, invalid LONG, duplicate LONG, skipped LONG"
GOLD = {
 "Dim_Date": (["date_key"], "date_key INT, full_date DATE, day INT, month INT, quarter INT, year INT, week INT, day_name STRING"),
 "Dim_Vehicle": (["vehicle_key"], "vehicle_key STRING, vin STRING, model_code STRING, model_name STRING, variant STRING, fuel_type STRING, model_year INT"),
 "Dim_Plant": (["plant_key"], "plant_key STRING, plant_code STRING, plant_name STRING, city STRING, state STRING, country STRING, capacity INT"),
 "Dim_Dealer": (["dealer_key"], "dealer_key STRING, dealer_code STRING, dealer_name STRING, region STRING, city STRING, state STRING"),
 "Dim_Defect": (["defect_key"], "defect_key STRING, defect_code STRING, defect_category STRING, severity INT, defect_description STRING"),
 "Fact_Production": (["production_order_id","vin"], "production_order_id STRING, vin STRING, date_key INT, vehicle_key STRING, plant_key STRING, defect_key STRING, units_produced INT, actual_hours DOUBLE, rework_hours DOUBLE, defect_count INT, first_pass_flag INT, inspected_flag INT, completion_date DATE, actual_completion TIMESTAMP, cycle_hours DOUBLE, source_batch_id STRING, source_raw_id STRING"),
 "Fact_Sales": (["invoice_id","invoice_line_no"], "invoice_id STRING, invoice_line_no INT, vin STRING, date_key INT, vehicle_key STRING, dealer_key STRING, units_sold INT, gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2), net_sales_amount DECIMAL(18,2), invoice_date DATE, currency STRING, source_batch_id STRING, source_raw_id STRING"),
}
def fields(schema):
    return [(x.split(" ",1)[0].strip(),x.split(" ",1)[1].strip()) for x in re.split(r",\s*(?![^()]*\))",schema)]
def digest(*parts):
    return hashlib.sha256(json.dumps(parts,default=str,ensure_ascii=False).encode()).hexdigest()
def serial(obj): return json.dumps(obj,sort_keys=True,default=str,ensure_ascii=False)
def is_reference_batch(batch):
    if not re.fullmatch(r"ref_[0-9]{14}",batch):return False
    try:datetime.strptime(batch[4:],"%Y%m%d%H%M%S")
    except ValueError:return False
    return True
def batch_order(batches):
    known=set(batches)
    base=[b for b in ("day1","day2","day3") if b in known]
    refs=sorted(b for b in known if is_reference_batch(b))
    if set(base+refs)!=known:raise ValueError("Unsupported batch")
    # References are independently versioned; fact validation never rejects missing references.
    return base+refs
def file_contract(batch):
    if batch=="day1":return {s:(v[0],set(COLUMNS_DAY1[s].split())) for s,v in ENTITY.items()}
    if batch in ("day2","day3"):return {s:(f"fact_{s}_{batch}_incremental.csv",set(COLUMNS_CDC[s].split())) for s in ("production","sales")}
    if is_reference_batch(batch):return {s:(ENTITY[s][0],set(COLUMNS_DAY1[s].split())) for s in ("vehicle","model","plant","dealer","calendar")}
    raise ValueError("Select day1, day2, day3 or ref_YYYYMMDDHHMMSS")
def utcnow():return datetime.now(timezone.utc).replace(tzinfo=None)
def load_raw(folder,batch,ingested_at=None):
    folder=Path(folder);rows=[];ingested_at=ingested_at or utcnow()
    contract=file_contract(batch)
    if is_reference_batch(batch):
        unexpected={p.name for p in folder.glob("*.csv")}-{name for name,_ in contract.values()}
        if unexpected:raise ValueError("Reference load contains non-reference files: "+str(unexpected))
    for source,(filename,required) in contract.items():
        path=folder/filename
        if is_reference_batch(batch) and not path.exists():continue
        with path.open(encoding="utf-8-sig",newline="") as f:
            reader=csv.DictReader(f)
            if not required.issubset(reader.fieldnames or []):
                raise ValueError(f"{filename} missing required columns: {required-set(reader.fieldnames or [])}")
            for i,record in enumerate(reader,1):
                if None in record:record["_extra_unmapped_values"]=record.pop(None)
                payload=serial(record)
                rows.append(dict(raw_id=digest(batch,source,filename,i),source=source,batch_id=batch,input_file=filename,row_number=i,raw_payload=payload,payload_hash=digest(payload),ingested_at=ingested_at))
    if not rows:raise ValueError("No source records")
    return rows
def standardize_payload(obj):
    """Same simple text cleanup that cloud_clean.py performs in Spark."""
    result={}
    for name,val in obj.items():
        if isinstance(val,str):
            val=val.strip() or None
            if val is not None and (name.endswith("_code") or name in ("vin","currency","status","operation","invoice_id","production_order_id")):val=val.upper()
        result[name]=val
    return result
def parse_value(name,typ,value):
    if value is None or str(value).strip()=="":return None
    if typ.startswith("DECIMAL"):
        d=Decimal(str(value))
        if not d.is_finite() or d!=d.quantize(Decimal(".01")):raise ValueError("Invalid amount "+name)
        return d.quantize(Decimal(".01"))
    if typ=="INT":return int(str(value))
    if typ=="DOUBLE":
        v=float(value)
        if not(float("-inf")<v<float("inf")):raise ValueError("Invalid number "+name)
        return v
    if typ=="DATE":return date.fromisoformat(str(value))
    if typ=="TIMESTAMP":
        dt=datetime.fromisoformat(str(value).replace("Z","+00:00"))
        return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt
    txt=str(value).strip()
    if name=="vin" or name.endswith("_code") or name in ("currency","status"):
        txt=txt.upper()
    if name=="status":txt=txt.replace(" ","_")
    return txt
def normalize(raw):
    s=raw["source"];batch=raw["batch_id"];obj=standardize_payload(json.loads(raw.get("clean_payload") or raw["raw_payload"]))
    _,keys,schema=ENTITY[s]
    if "_extra_unmapped_values" in obj:raise ValueError("Extra CSV values without header")
    data=dict(obj)
    if batch=="day1" or is_reference_batch(batch):
        if is_reference_batch(batch):
            if s not in ("vehicle","model","plant","dealer","calendar"):raise ValueError("Reference-only batch")
            ts=datetime.strptime(batch[4:],"%Y%m%d%H%M%S");seq=int((ts-datetime(1970,1,1)).total_seconds()*1000000);op="UPSERT"
        else:op="INSERT";seq=0;ts=None
        if s=="plant": data["capacity"]=obj["daily_capacity_units"]
        if s=="sales":
            data["units_sold"]=obj["quantity"];data["gross_amount"]=obj["gross_sales_amount"]
        # Day 1 doesn't include quality information. Do NOT impute zero.
        if s=="production":
            data["completion_date"]=obj["actual_completion"][:10] if obj["actual_completion"] else None
            for n in ("rework_hours","defect_count","primary_defect_code","first_pass_flag"):data[n]=None
    else:
        if str(obj.get("batch_id","")).lower()!=batch:raise ValueError("Source batch id mismatch")
        op=str(obj.get("operation","")).strip().upper()
        if op not in ("INSERT","UPDATE","DELETE"):raise ValueError("Bad CDC operation")
        ts=parse_value("change_timestamp","TIMESTAMP",obj.get("change_timestamp"))
        if ts is None:raise ValueError("Missing CDC timestamp")
        seq=int((ts-datetime(1970,1,1)).total_seconds()*1000000)
        if seq<=0:raise ValueError("Bad CDC timestamp")
        if s=="production":data["status"]="COMPLETED"
    row={n:parse_value(n,t,data.get(n)) for n,t in fields(schema)}
    if any(row[k] is None for k in keys):raise ValueError("Missing business key")
    if "vin" in row and (not row["vin"] or not re.fullmatch(r"[A-HJ-NPR-Z0-9]{17}",row["vin"])):
        raise ValueError("Invalid 17-character VIN")
    if op!="DELETE":
        required={
         "vehicle":["model_code","model_year"],"model":["model_name"],"plant":["plant_name","capacity"],
         "dealer":["dealer_name","region"],"calendar":["full_date","day","month","quarter","year","week"],
         "production":["plant_code","status","units_produced"],
         "sales":["vin","dealer_code","invoice_date","units_sold","gross_amount","discount_amount","net_sales_amount","currency"]
        }[s]
        if any(row[n] is None for n in required):raise ValueError("Missing required value")
        for n in ("capacity","units_produced","standard_hours","actual_hours","rework_hours","defect_count"):
            if row.get(n) is not None and row[n]<0:raise ValueError("Negative "+n)
        if s=="calendar":
            if row["date_key"]!=datekey(row["full_date"]):raise ValueError("Calendar date key mismatch")
        if s=="production":
            if row["status"] not in ("COMPLETED","IN_PROGRESS","CANCELLED"):raise ValueError("Bad production status")
            if row["status"]=="COMPLETED" and (row["units_produced"]<=0 or row["completion_date"] is None or row["actual_hours"] is None):
                raise ValueError("Completed production needs units, completion date and hours")
            if row["actual_start"] and row["actual_completion"] and row["actual_completion"]<row["actual_start"]:raise ValueError("Completion before start")
            if batch!="day1":
                if any(row[n] is None for n in ("defect_count","rework_hours","first_pass_flag","primary_defect_code")):raise ValueError("Missing CDC quality measure")
                if row["first_pass_flag"] not in (0,1):raise ValueError("Bad first pass flag")
                if row["first_pass_flag"]==1 and (row["defect_count"]>0 or row["rework_hours"]>0):raise ValueError("First pass conflicts with defects/rework")
                if (row["defect_count"]==0)!=(row["primary_defect_code"]=="NONE"):raise ValueError("Defect count/code mismatch")
        if s=="sales":
            if row["currency"]!="INR":raise ValueError("No FX rate supplied for non-INR currency")
            if row["invoice_line_no"]<=0 or row["units_sold"]==0:raise ValueError("Bad invoice line or units")
            if row["gross_amount"]-row["discount_amount"]!=row["net_sales_amount"]:raise ValueError("Net sales mismatch")
            sign=1 if row["units_sold"]>0 else -1
            if any(sign*row[k]<0 for k in ("gross_amount","discount_amount","net_sales_amount")):raise ValueError("Sales/return sign mismatch")
    fp=digest(serial(row),op,seq)
    return dict(row,source_seq=seq,change_timestamp=ts,op=op,is_deleted=(op=="DELETE"),raw_id=raw["raw_id"],batch_id=batch,fingerprint=fp)
def key(source,row):return tuple(row[k] for k in ENTITY[source][1])
def apply_batch(raws,previous,applied_at=None):
    applied_at=applied_at or utcnow()
    state={s:{key(s,r):dict(r) for r in previous.get(s,[])} for s in ENTITY}
    dirty={s:{} for s in ENTITY};errors=[];audits={};groups={}
    def reject(raw,reason):
        errors.append({**{k:raw.get(k) for k in ("raw_id","source","batch_id","raw_payload","input_file","row_number","payload_hash","ingested_at")},"reason":reason,"quarantined_at":applied_at})
    for raw in raws:
        s=raw["source"]
        a=audits.setdefault(s,dict(received=0,inserted=0,updated=0,deleted_cancelled=0,invalid=0,duplicate=0,skipped=0))
        a["received"]+=1
        try:
            r=normalize(raw);groups.setdefault((s,key(s,r),r["source_seq"]),[]).append((raw,r))
        except (ValueError,KeyError,TypeError,ArithmeticError) as exc:a["invalid"]+=1;reject(raw,str(exc))
    for (s,k,seq),items in sorted(groups.items(),key=lambda x:(x[0][0],str(x[0][1]),x[0][2])):
        a=audits[s]
        if len({r["fingerprint"] for _,r in items})>1:
            for raw,_ in items:a["invalid"]+=1;reject(raw,"Conflicting same-timestamp change")
            continue
        items.sort(key=lambda x:x[0]["row_number"]);raw,r=items[0]
        for extra,_ in items[1:]:a["duplicate"]+=1;reject(extra,"Duplicate change")
        old=state[s].get(k)
        if old and seq<old["source_seq"]:a["skipped"]+=1;continue
        if old and seq==old["source_seq"]:
            if r["fingerprint"]!=old["fingerprint"]:a["invalid"]+=1;reject(raw,"Conflicting change with same timestamp")
            elif r["raw_id"]!=old["raw_id"]:a["duplicate"]+=1;reject(raw,"Already applied duplicate change")
            else:a["skipped"]+=1
            continue
        if r["op"] in ("UPDATE","DELETE") and (old is None or old["is_deleted"]):
            a["invalid"]+=1;reject(raw,"Update/delete without active prior record");continue
        if r["op"]=="INSERT" and old and not old["is_deleted"]:
            # The supplied PO19 and PO20 are known in Silver as IN_PROGRESS,
            # but INSERTs into the completed-only Gold fact.
            if not(s=="production" and old["status"]=="IN_PROGRESS" and r["status"]=="COMPLETED"):
                a["invalid"]+=1;reject(raw,"Unexpected INSERT for existing active key");continue
        if s=="production" and old and r["batch_id"]!="day1":
            # The CDC is a fact after-image; retain additional Day 1 detail only where known.
            for n in ("planned_start","planned_completion","actual_start","standard_hours"):
                r[n]=old[n]
            if old.get("actual_completion") and old["actual_completion"].date()==r["completion_date"]:
                r["actual_completion"]=old["actual_completion"]
        # Audit operation exactly as company README specifies, not Silver row physical action.
        if r["op"]=="DELETE" or r.get("status")=="CANCELLED":a["deleted_cancelled"]+=1
        elif r["op"]=="UPDATE" or (r["op"]=="UPSERT" and old and not old["is_deleted"]):a["updated"]+=1
        else:a["inserted"]+=1
        r.update(source_file=raw["input_file"],source_row_number=raw["row_number"],source_ingested_at=raw.get("ingested_at"),source_payload_hash=digest(raw["raw_payload"]),created_at=old["created_at"] if old else applied_at,updated_at=applied_at)
        state[s][k]=r;dirty[s][k]=r
    return ({s:list(v.values()) for s,v in state.items()},
            {s:list(v.values()) for s,v in dirty.items()},errors,audits)
def active(rows):return [r for r in rows if not r["is_deleted"]]
def datekey(d):return d.year*10000+d.month*100+d.day
def make_gold(state):
    g={name:[] for name in GOLD};s={source:active(state.get(source,[])) for source in ENTITY}
    models={r["model_code"]:r for r in s["model"]};maps={}
    for source,table,natural,skey in [
      ("vehicle","Dim_Vehicle","vin","vehicle_key"),("plant","Dim_Plant","plant_code","plant_key"),
      ("dealer","Dim_Dealer","dealer_code","dealer_key")]:
        cols=[n for n,t in fields(GOLD[table][1])];d={}
        u=dict.fromkeys(cols);u[skey]="UNKNOWN";u[natural]="UNKNOWN"
        for n in ("model_name","plant_name","dealer_name"):
            if n in u:u[n]="Unknown"
        g[table].append(u)
        for r in s[source]:
            if r[natural]=="UNKNOWN":continue
            sk=digest(source,r[natural])[:20];row={c:r.get(c) for c in cols};row[skey]=sk
            if source=="vehicle":row["model_name"]=models.get(r["model_code"],{}).get("model_name","Unknown")
            g[table].append(row);d[r[natural]]=sk
        maps[source]=d
    # Company provides NONE and PAINT, but no separate defect master or severity.
    # Use only known codes, keep severity NULL; unknown inspection is not NONE.
    codes={"NONE","PAINT"}|{r["primary_defect_code"] for r in s["production"] if r.get("primary_defect_code")}
    dmap={"NONE":"NO_DEFECT"}
    g["Dim_Defect"]=[dict(defect_key="UNKNOWN",defect_code="UNKNOWN",defect_category="Unknown",severity=None,defect_description="Quality data not supplied")]
    for c in sorted(codes):
        sk="NO_DEFECT" if c=="NONE" else digest("defect",c)[:20];dmap[c]=sk
        g["Dim_Defect"].append(dict(defect_key=sk,defect_code=c,defect_category={"NONE":"No Defect","PAINT":"Paint"}.get(c,c),severity=None,defect_description={"NONE":"No defect","PAINT":"Paint defect (code from company)"}.get(c,"Source defect code")))
    calendar={r["date_key"]:{n:r[n] for n,t in fields(GOLD["Dim_Date"][1])} for r in s["calendar"]}
    def ensure_date(d):
        k=datekey(d)
        if k not in calendar:calendar[k]=dict(date_key=k,full_date=d,day=d.day,month=d.month,quarter=(d.month-1)//3+1,year=d.year,week=d.isocalendar().week,day_name=d.strftime("%A"))
        return k
    for r in s["production"]:
        if r["status"]!="COMPLETED":continue
        known=all(r.get(n) is not None for n in ("defect_count","first_pass_flag","rework_hours"))
        cycle=(r["actual_completion"]-r["actual_start"]).total_seconds()/3600 if r["actual_completion"] and r["actual_start"] and r["actual_completion"]>=r["actual_start"] else None
        g["Fact_Production"].append(dict(production_order_id=r["production_order_id"],vin=r["vin"],date_key=ensure_date(r["completion_date"]),vehicle_key=maps["vehicle"].get(r["vin"],"UNKNOWN"),plant_key=maps["plant"].get(r["plant_code"],"UNKNOWN"),defect_key=dmap.get(r["primary_defect_code"],"UNKNOWN") if known else "UNKNOWN",units_produced=r["units_produced"],actual_hours=r["actual_hours"],rework_hours=r["rework_hours"],defect_count=r["defect_count"],first_pass_flag=r["first_pass_flag"],inspected_flag=int(known),completion_date=r["completion_date"],actual_completion=r["actual_completion"],cycle_hours=cycle,source_batch_id=r["batch_id"],source_raw_id=r["raw_id"]))
    for r in s["sales"]:
        g["Fact_Sales"].append(dict(invoice_id=r["invoice_id"],invoice_line_no=r["invoice_line_no"],vin=r["vin"],date_key=ensure_date(r["invoice_date"]),vehicle_key=maps["vehicle"].get(r["vin"],"UNKNOWN"),dealer_key=maps["dealer"].get(r["dealer_code"],"UNKNOWN"),units_sold=r["units_sold"],gross_amount=r["gross_amount"],discount_amount=r["discount_amount"],net_sales_amount=r["net_sales_amount"],invoice_date=r["invoice_date"],currency=r["currency"],source_batch_id=r["batch_id"],source_raw_id=r["raw_id"]))
    g["Dim_Date"]=list(calendar.values())
    return g
def assert_reconciled(state,g):
    p=[r for r in active(state["production"]) if r["status"]=="COMPLETED"];s=active(state["sales"])
    gp=g["Fact_Production"];gs=g["Fact_Sales"]
    assert len(p)==len(gp) and {key("production",r) for r in p}=={key("production",r) for r in gp}
    assert len(s)==len(gs) and {key("sales",r) for r in s}=={key("sales",r) for r in gs}
    assert sum(r["units_produced"] for r in p)==sum(r["units_produced"] for r in gp)
    assert abs(sum(r["actual_hours"] for r in p)-sum(r["actual_hours"] for r in gp))<1e-7
    def amounts(rows):
        groups={}
        for r in rows:
            k=(r["invoice_date"],r["currency"]);a=groups.setdefault(k,[0,0,Decimal(0),Decimal(0),Decimal(0)]);a[0]+=1;a[1]+=r["units_sold"]
            for i,c in enumerate(("gross_amount","discount_amount","net_sales_amount"),2):a[i]+=r[c]
        return groups
    assert amounts(s)==amounts(gs)
    for tab,(keys,_) in GOLD.items():
        rr=g[tab];assert len({tuple(r[k] for k in keys) for r in rr})==len(rr),"Duplicate Gold key "+tab
    for fact,dim,field in [("Fact_Production","Dim_Date","date_key"),("Fact_Production","Dim_Vehicle","vehicle_key"),("Fact_Production","Dim_Plant","plant_key"),("Fact_Production","Dim_Defect","defect_key"),("Fact_Sales","Dim_Date","date_key"),("Fact_Sales","Dim_Vehicle","vehicle_key"),("Fact_Sales","Dim_Dealer","dealer_key")]:
        assert {r[field] for r in g[fact]}<={r[field] for r in g[dim]},"Broken FK"
def metric_summary(g):
    p=g["Fact_Production"];s=g["Fact_Sales"]
    units=sum(r["units_produced"] for r in p);su=sum(r["units_sold"] for r in s)
    total_hours=round(sum(r["actual_hours"] for r in p),10);known=[r for r in p if r["inspected_flag"]]
    inspected=len(known);passes=sum(r["first_pass_flag"] for r in known);defects=sum(r["defect_count"] for r in known) if known else None
    rework=sum(r["rework_hours"] for r in known) if known else None
    gross=sum(r["gross_amount"] for r in s);disc=sum(r["discount_amount"] for r in s);net=sum(r["net_sales_amount"] for r in s)
    return dict(production_rows=len(p),production_units=units,actual_hours=total_hours,
       avg_hours=round(total_hours/units,4) if units else None,sales_rows=len(s),sales_units=su,gross=gross,discount=disc,net=net,
       inspected=inspected,first_pass_count=passes,first_pass_pct=round(100*passes/inspected,4) if inspected else None,
       inspection_coverage_pct=round(100*inspected/len(p),4) if p else None,known_defects=defects,known_rework_hours=rework,
       defects_per_100=round(100*defects/units,4) if known and inspected==len(p) else None,
       rework_per_vehicle=round(rework/units,4) if known and inspected==len(p) else None)
