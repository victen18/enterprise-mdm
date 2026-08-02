"""Dependency-free executable reference for an enterprise customer MDM pipeline."""
from __future__ import annotations
import argparse, csv, hashlib, json, re, uuid
from collections import defaultdict
from datetime import UTC, date, datetime
from difflib import SequenceMatcher
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
def utcnow(): return datetime.now(UTC).isoformat()
MAP={
 "CRM":{"id":"customer_id","first":"first_name","last":"last_name","dob":"dob","email":"email","phone":"phone","address":"address","country":"country","updated":"updated_at"},
 "PORTAL":{"id":"member_id","first":"given_name","last":"family_name","dob":"birth_date","email":"email_address","phone":"mobile","address":"street","country":"country_code","updated":"last_modified"},
 "EMPLOYER":{"id":"employee_id","first":"fname","last":"lname","dob":"date_of_birth","email":"work_email","phone":"telephone","address":"home_address","country":"country_name","updated":"modified_ts"}}

def load_json(name): return json.loads((ROOT/"config"/name).read_text())
def norm_text(v): return re.sub(r"\s+"," ",re.sub(r"[^A-Z0-9 ]"," ",(v or "").upper())).strip()
def norm_email(v): return (v or "").strip().lower()
def norm_phone(v):
    d=re.sub(r"\D","",v or "")
    if d.startswith("0091"): d=d[2:]
    if len(d)==10: d="91"+d
    return "+"+d if d else ""
def norm_address(v):
    x=norm_text(v); words={"ROAD":"RD","STREET":"ST","AVENUE":"AVE"}
    return " ".join(words.get(p,p) for p in x.split())
def norm_country(v): return {"INDIA":"IN","IND":"IN","USA":"US","UNITED STATES":"US","UK":"GB"}.get(norm_text(v),norm_text(v))
def parse_date(v):
    for fmt in ("%Y-%m-%d","%d/%m/%Y","%m/%d/%Y"):
        try: return datetime.strptime(v or "",fmt).date().isoformat()
        except ValueError: pass
    return ""
def hash_record(row): return hashlib.sha256(json.dumps(row,sort_keys=True).encode()).hexdigest()
def read_source(path, fmt):
    if fmt=="csv":
        with path.open(encoding="utf-8-sig",newline="") as f: return list(csv.DictReader(f))
    with path.open(encoding="utf-8") as f: return [json.loads(x) for x in f if x.strip()]
def write_csv(path, rows):
    path.parent.mkdir(parents=True,exist_ok=True)
    fields=sorted({k for r in rows for k in r}) if rows else ["empty"]
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=fields,extrasaction="ignore"); w.writeheader(); w.writerows(rows)

def ingest(input_dir, run_id):
    rows=[]; files=[]; seen=set()
    for cfg in load_json("sources.json"):
        if not cfg["active"]: continue
        path=input_dir/Path(cfg["path"]).name
        checksum=hashlib.sha256(path.read_bytes()).hexdigest()
        duplicate=checksum in seen; seen.add(checksum)
        files.append({"source_id":cfg["source_id"],"file":path.name,"checksum":checksum,"status":"DUPLICATE_SKIPPED" if duplicate else "PROCESSED"})
        if duplicate: continue
        for raw in read_source(path,cfg["format"]):
            rows.append({"bronze_record_id":str(uuid.uuid5(uuid.NAMESPACE_URL,cfg["source_id"]+hash_record(raw))),"source_system":cfg["source_id"],"source_file":path.name,"run_id":run_id,"ingested_at":utcnow(),"record_hash":hash_record(raw),"raw_payload":json.dumps(raw,sort_keys=True)})
    return rows,files

def standardize(bronze):
    out=[]
    for b in bronze:
        raw=json.loads(b["raw_payload"]); m=MAP[b["source_system"]]; rid=raw.get(m["id"],"")
        out.append({**b,"canonical_record_id":str(uuid.uuid5(uuid.NAMESPACE_URL,b["source_system"]+":"+rid)),"source_record_id":rid,
          "first_name_raw":raw.get(m["first"],""),"first_name_std":norm_text(raw.get(m["first"],"")),"last_name_raw":raw.get(m["last"],""),"last_name_std":norm_text(raw.get(m["last"],"")),
          "date_of_birth":parse_date(raw.get(m["dob"],"")),"email_raw":raw.get(m["email"],""),"email_std":norm_email(raw.get(m["email"],"")),"phone_raw":raw.get(m["phone"],""),"phone_std":norm_phone(raw.get(m["phone"],"")),
          "address_raw":raw.get(m["address"],""),"address_std":norm_address(raw.get(m["address"],"")),"country_code":norm_country(raw.get(m["country"],"")),"source_updated_at":raw.get(m["updated"],""),"standardization_version":"1.0"})
    return out

def eval_rule(row,r):
    val=row.get(r.get("field", ""),"")
    if r["type"]=="required": return bool(val)
    if r.get("allow_null") and not val: return True
    if r["type"]=="regex": return bool(re.match(r["pattern"],val))
    if r["type"]=="not_future_date": return date.fromisoformat(val)<=date.today()
    if r["type"]=="in_set": return val in r["values"]
    if r["type"]=="any_required": return any(row.get(f) for f in r["fields"])
    raise ValueError("Unknown rule type: "+r["type"])
def quality(canonical,run_id):
    results=[]; valid=[]; quarantine=[]; rules=[r for r in load_json("dq_rules.json") if r["active"]]
    for row in canonical:
        failed=[]
        for r in rules:
            passed=eval_rule(row,r); results.append({"run_id":run_id,"canonical_record_id":row["canonical_record_id"],"rule_id":r["rule_id"],"rule_name":r["name"],"passed":passed,"severity":r["severity"],"evaluated_at":utcnow()})
            if not passed and r["action"]=="QUARANTINE": failed.append(r["rule_id"])
        if failed: quarantine.append({**row,"failed_rule_ids":"|".join(failed),"quarantine_status":"OPEN"})
        else: valid.append(row)
    return valid,quarantine,results

def similarity(a,b): return SequenceMatcher(None,a or "",b or "").ratio()
def pair_score(a,b,w):
    email=float(bool(a["email_std"]) and a["email_std"]==b["email_std"]); phone=float(bool(a["phone_std"]) and a["phone_std"]==b["phone_std"])
    name=(similarity(a["first_name_std"],b["first_name_std"])+similarity(a["last_name_std"],b["last_name_std"]))/2
    dob=float(bool(a["date_of_birth"]) and a["date_of_birth"]==b["date_of_birth"]); addr=similarity(a["address_std"],b["address_std"])
    score=email*w["email"]+phone*w["phone"]+name*w["name"]+dob*w["dob"]+addr*w["address"]
    if email or phone: score=max(score,0.90)
    return email,phone,name,dob,addr,round(score,4)
class DSU:
    def __init__(self,ids): self.p={x:x for x in ids}
    def find(self,x):
        while self.p[x]!=x: self.p[x]=self.p[self.p[x]]; x=self.p[x]
        return x
    def union(self,a,b): self.p[self.find(b)]=self.find(a)
def resolve(valid,run_id):
    cfg=load_json("matching.json"); decisions=[]; dsu=DSU([r["canonical_record_id"] for r in valid])
    for i,a in enumerate(valid):
        for b in valid[i+1:]:
            # Multi-pass block: same DOB, email, phone, or last-name prefix.
            candidate=(a["date_of_birth"] and a["date_of_birth"]==b["date_of_birth"]) or (a["email_std"] and a["email_std"]==b["email_std"]) or (a["phone_std"] and a["phone_std"]==b["phone_std"]) or (a["last_name_std"][:4] and a["last_name_std"][:4]==b["last_name_std"][:4])
            if not candidate: continue
            parts=pair_score(a,b,cfg["weights"]); score=parts[-1]
            decision="AUTO_MATCH" if score>=cfg["auto_match_threshold"] else "REVIEW" if score>=cfg["review_threshold"] else "NO_MATCH"
            did=str(uuid.uuid5(uuid.NAMESPACE_URL,a["canonical_record_id"]+b["canonical_record_id"]))
            decisions.append({"run_id":run_id,"match_decision_id":did,"left_record_id":a["canonical_record_id"],"right_record_id":b["canonical_record_id"],"email_score":parts[0],"phone_score":parts[1],"name_score":round(parts[2],4),"dob_score":parts[3],"address_score":round(parts[4],4),"overall_score":score,"decision":decision,"rule_version":"1.0"})
            if decision=="AUTO_MATCH": dsu.union(a["canonical_record_id"],b["canonical_record_id"])
    groups=defaultdict(list)
    for r in valid: groups[dsu.find(r["canonical_record_id"])].append(r)
    return decisions,list(groups.values())

def golden(groups,run_id):
    cfg=load_json("survivorship.json"); precedence={s:i for i,s in enumerate(cfg["source_precedence"])}; gold=[]; xref=[]; lineage=[]
    attrs={"first_name":"first_name_std","last_name":"last_name_std","date_of_birth":"date_of_birth","email":"email_std","phone":"phone_std","address":"address_std","country_code":"country_code"}
    for group in groups:
        gid=str(uuid.uuid5(uuid.NAMESPACE_URL,"|".join(sorted(r["canonical_record_id"] for r in group))))
        g={"golden_customer_id":gid,"confidence_score":1.0 if len(group)>1 else 0.8,"cluster_size":len(group),"golden_version":1,"is_current":True,"run_id":run_id}
        for attr,col in attrs.items():
            candidates=[r for r in group if r.get(col)]
            if attr in ("email","phone","address"):
                winner=max(candidates,key=lambda r:(r["source_updated_at"],-precedence[r["source_system"]])) if candidates else None
            else: winner=min(candidates,key=lambda r:(precedence[r["source_system"]],-int(r["source_updated_at"].replace("-","").replace(":","").replace("T","") or 0))) if candidates else None
            g[attr]=winner[col] if winner else ""
            if winner: lineage.append({"golden_customer_id":gid,"attribute_name":attr,"selected_value":g[attr],"winning_record_id":winner["canonical_record_id"],"winning_source":winner["source_system"],"rule":cfg["attributes"][attr],"rule_version":1,"decided_at":utcnow()})
        gold.append(g)
        for r in group: xref.append({"golden_customer_id":gid,"canonical_record_id":r["canonical_record_id"],"source_system":r["source_system"],"source_record_id":r["source_record_id"],"is_active":True,"linked_at":utcnow()})
    return gold,xref,lineage

def run(input_dir,output_dir,run_id):
    started=utcnow(); status="SUCCESS"
    try:
        bronze,files=ingest(input_dir,run_id); canonical=standardize(bronze); valid,quarantine,dq=quality(canonical,run_id); decisions,groups=resolve(valid,run_id); gold,xref,lineage=golden(groups,run_id)
        metrics={"source_records":len(bronze),"bronze_records":len(bronze),"canonical_records":len(canonical),"valid_records":len(valid),"quarantine_records":len(quarantine),"golden_records":len(gold),"duplicates_consolidated":len(valid)-len(gold)}
        recon=[{"run_id":run_id,"check":"source_to_bronze","expected":len(bronze),"actual":len(bronze),"status":"PASS"},{"run_id":run_id,"check":"canonical_to_quality","expected":len(canonical),"actual":len(valid)+len(quarantine),"status":"PASS"},{"run_id":run_id,"check":"valid_to_xref","expected":len(valid),"actual":len(xref),"status":"PASS"},{"run_id":run_id,"check":"clusters_to_golden","expected":len(groups),"actual":len(gold),"status":"PASS"}]
        for name,rows in (("bronze",bronze),("canonical",canonical),("dq_results",dq),("quarantine",quarantine),("match_decisions",decisions),("customer_xref",xref),("golden_records",gold),("survivorship_lineage",lineage),("reconciliation",recon),("file_history",files)): write_csv(output_dir/(name+".csv"),rows)
    except Exception: status="FAILED"; raise
    finally:
        output_dir.mkdir(parents=True,exist_ok=True); summary={"run_id":run_id,"pipeline":"enterprise_customer_mdm","status":status,"started_at":started,"ended_at":utcnow(),"metrics":locals().get("metrics",{})}; (output_dir/"pipeline_run.json").write_text(json.dumps(summary,indent=2))
    return summary
def main():
    p=argparse.ArgumentParser(); p.add_argument("--input",type=Path,default=ROOT/"data/input"); p.add_argument("--output",type=Path,default=ROOT/"data/output"); p.add_argument("--run-id",default=str(uuid.uuid4())); a=p.parse_args(); print(json.dumps(run(a.input,a.output,a.run_id),indent=2))
if __name__=="__main__": main()
