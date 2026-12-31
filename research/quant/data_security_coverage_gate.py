"""Offline engineering gate: dated security mapping and adjusted total-return coverage.
Input CSVs are supplied by a provider, not inferred from current tickers.
No investment eligibility is granted by this module.
"""
import csv, json, argparse, math
from pathlib import Path
from datetime import date

def day(s):
    return date.fromisoformat(s)

def resolve(rows, cik, asof):
    matches = [r for r in rows if r["cik"] == cik and
               day(r["valid_from"]) <= asof <= day(r["valid_to"]) and
               day(r["known_from"]) <= asof and r["source"] and r["security_id"]]
    if len(matches) != 1:
        return None
    return matches[0]["security_id"]

def coverage(mapping, prices, requests):
    index = {}
    for p in prices:
        index.setdefault((p["security_id"], p["date"]), []).append(p)
    results = []
    for q in requests:
        sid = resolve(mapping, q["cik"], day(q["entry"]))
        reason = "OK"
        ret = None
        if sid is None:
            reason = "MISSING_OR_AMBIGUOUS_MAPPING"
        else:
            a = index.get((sid, q["entry"]), [])
            b = index.get((sid, q["exit"]), [])
            if len(a) != 1 or len(b) != 1:
                reason = "MISSING_OR_DUPLICATE_PRICE_OR_DELISTING"
            else:
                try:
                    x, y = a[0], b[0]
                    if any(p["basis"] != "total_return" or not p["source"] for p in (x,y)):
                        raise ValueError()
                    v, w = float(x["value"]), float(y["value"])
                    if not (math.isfinite(v) and math.isfinite(w) and v > 0 and w >= 0):
                        raise ValueError()
                    ret = w/v-1
                except (ValueError, KeyError):
                    reason = "INVALID_TOTAL_RETURN_INPUT"
        results.append(dict(q, security_id=sid, status=reason, gross_return=ret))
    return results

def fixture():
    m=[dict(cik="1",security_id="A",valid_from="2010-01-01",valid_to="2020-12-31",known_from="2010-01-01",source="synthetic"),
       dict(cik="1",security_id="B",valid_from="2021-01-01",valid_to="2030-12-31",known_from="2021-01-01",source="synthetic")]
    p=[dict(security_id="A",date=d,value=v,basis="total_return",source="synthetic") for d,v in [("2020-01-01",100),("2020-02-01",110)]]
    q=[dict(cik=c,entry="2020-01-01",exit=e) for c,e in [("1","2020-02-01"),("1","2020-03-01"),("2","2020-02-01")]]
    out=coverage(m,p,q)
    assert abs(out[0]["gross_return"]-.1)<1e-10
    assert out[1]["gross_return"] is None and out[2]["gross_return"] is None
    assert resolve(m,"1",day("2021-01-01"))=="B"
    assert resolve(m+[dict(m[0],security_id="C")],"1",day("2020-01-01")) is None
    assert resolve([dict(m[0],known_from="2022-01-01")],"1",day("2020-01-01")) is None
    return m,p,q

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--out",default="quant_data_coverage")
    ap.add_argument("--mapping");ap.add_argument("--prices");ap.add_argument("--requests")
    a=ap.parse_args()
    fixture()
    supplied=[a.mapping,a.prices,a.requests]
    if any(supplied) and not all(supplied): ap.error("all three inputs required")
    def read(p):
        with open(p,newline="") as f: return list(csv.DictReader(f))
    m,p,q=map(read,supplied) if all(supplied) else fixture()
    out=coverage(m,p,q)
    folder=Path(a.out);folder.mkdir(parents=True,exist_ok=True)
    for name, data in [("mapping",m),("prices",p),("requests",q),("results",out)]:
        (folder/(name+".json")).write_text(json.dumps(data,indent=2))
    report={"evidence":"EXPLORATORY_PROVIDER_INPUT" if all(supplied) else "SYNTHETIC_ONLY",
            "investment_eligible":False,"requested":len(q),"covered":sum(x["status"]=="OK" for x in out),
            "missingness":{s:sum(x["status"]==s for x in out) for s in sorted({x["status"] for x in out})},
            "limitations":["No provider acquired","No verified delisting terminal values","No universe or SPY coverage proof","No execution or costs modeled"]}
    (folder/"report.json").write_text(json.dumps(report,indent=2));print(json.dumps(report))
    if all(supplied) and (not q or report["covered"]!=len(q)): raise SystemExit(1)
if __name__=="__main__": main()
