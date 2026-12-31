"""Research-only FDA snapshot inventory; never infer historical publication."""
import csv, io, json, hashlib, zipfile, urllib.request, pathlib, datetime, sys
URL="https://www.fda.gov/media/89850/download"
def inventory(raw):
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        def table(name):
            matches=[n for n in z.namelist() if n.rsplit("/",1)[-1].lower()==name.lower()]
            if len(matches)!=1: raise ValueError("missing or duplicate "+name)
            return list(csv.DictReader(io.StringIO(z.read(matches[0]).decode("utf-8-sig",errors="strict")),delimiter="\t"))
        rows=table("Submissions.txt")
        required={"ApplNo","SubmissionType","SubmissionNo","SubmissionStatusDate","SubmissionStatus"}
        if not rows or not required.issubset(rows[0]): raise ValueError("invalid submissions schema")
        keys=[tuple(r[k].strip() for k in ("ApplNo","SubmissionType","SubmissionNo")) for r in rows]
        return {"rows":len(rows),"duplicate_keys":len(keys)-len(set(keys)),"missing_decision_date":sum(not r["SubmissionStatusDate"].strip() for r in rows),"verified_publication":0,"verified_historical_issuer":0,"investment_eligible":0,"sha256":hashlib.sha256(raw).hexdigest(),"classification":"CURRENT_SNAPSHOT_NOT_POINT_IN_TIME"}
def test():
    b=io.BytesIO()
    with zipfile.ZipFile(b,"w") as z:
        z.writestr("Submissions.txt","ApplNo\tSubmissionType\tSubmissionNo\tSubmissionStatusDate\tSubmissionStatus\n000001\tORIG\t1\t2020-01-01\tAP\n000001\tORIG\t1\t\tAP\n")
    r=inventory(b.getvalue())
    assert (r["rows"],r["duplicate_keys"],r["missing_decision_date"],r["investment_eligible"])==(2,1,1,0)
    print(json.dumps({"fixture":r,"classification":"SYNTHETIC_NOT_MARKET_EVIDENCE"}))
if __name__=="__main__":
    test()
    if "--live" in sys.argv:
        out=pathlib.Path("event_fda_inventory");out.mkdir(exist_ok=True)
        try:
            with urllib.request.urlopen(URL,timeout=90) as response:
                raw=response.read(100_000_001)
            if len(raw)>100_000_000: raise ValueError("size limit")
            (out/"source.zip").write_bytes(raw)
            result=inventory(raw)
            result.update(source=URL,retrieved_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
            (out/"inventory.json").write_text(json.dumps(result,indent=2))
            print(json.dumps(result))
        except Exception as e:
            (out/"error.txt").write_text(repr(e))
            raise
