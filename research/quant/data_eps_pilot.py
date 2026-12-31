"""SEC original-accession quarterly EPS pilot; not a survivorship-free universe."""
import argparse, json, time
from pathlib import Path
import pandas as pd
import requests

# Fixed engineering fixture, NOT historical investment universe.
CIKS = [320193,789019,1018724,1652044,1045810,1318605,1326801,19617,60667,34088,731766,200406,1551152,354950,92380,909832,21344,80424,97476,100885]
def extract(doc,cik):
    rows=[]
    for tag in ("EarningsPerShareDiluted","EarningsPerShareBasic"):
        for x in doc.get("facts",{}).get("us-gaap",{}).get(tag,{}).get("units",{}).get("USD/shares",[]):
            if x.get("form") not in ("10-Q","10-K") or not all(k in x for k in ("start","end","filed","accn","val")): continue
            days=(pd.Timestamp(x["end"])-pd.Timestamp(x["start"])).days
            if not 75<=days<=105 or x["filed"]<x["end"]: continue
            rows.append(dict(cik=cik,tag=tag,start=x["start"],end=x["end"],filed=x["filed"],accession=x["accn"],eps=x["val"],form=x["form"]))
    return rows

def signals(raw):
    # First observed filing for each period/tag; ambiguous same-day values excluded.
    keys=["cik","tag","start","end"]
    d=raw.sort_values("filed").copy()
    d=d[d.filed==d.groupby(keys).filed.transform("min")]
    d=d[d.groupby(keys).eps.transform("nunique")==1].drop_duplicates(keys)
    out=[]
    for (cik,tag),g in d.groupby(["cik","tag"]):
        g=g.sort_values("end")
        for x in g.itertuples():
            # Use only values already public at current filing date.
            prior=g[(g.filed<=x.filed)&(g.end<x.end)]
            def lag(years):
                delta=(pd.Timestamp(x.end)-pd.to_datetime(prior.end)).dt.days
                p=prior[(delta-years*365).abs()<=15]
                return p.iloc[0] if len(p)==1 else None
            a,b=lag(1),lag(2)
            if a is None or b is None: continue
            # Dollar EPS second difference, no unstable negative earnings denominator.
            out.append(dict(cik=cik,tag=tag,period_end=x.end,available_date=x.filed,eps=x.eps,eps_y1=a.eps,eps_y2=b.eps,earnings_accel=x.eps-2*a.eps+b.eps,accession=x.accession,prior_accession=a.accession,older_accession=b.accession))
    return pd.DataFrame(out)

def test():
    rows=[dict(cik=1,tag="EarningsPerShareDiluted",start=f"{y}-01-01",end=f"{y}-03-31",filed=f"{y}-05-01",accession=str(y),eps=v,form="10-Q") for y,v in [(2020,1),(2021,2),(2022,4)]]
    rows.append(dict(rows[0],filed="2023-01-01",eps=99,accession="restated"))
    assert signals(pd.DataFrame(rows)).iloc[0].earnings_accel==1
    rows[1]["filed"]="2023-01-01"
    assert signals(pd.DataFrame(rows)).empty

def main():
    p=argparse.ArgumentParser();p.add_argument("--user-agent",required=True);p.add_argument("--out",default="quant_data_eps");a=p.parse_args()
    test()
    path=Path(a.out);path.mkdir(exist_ok=True)
    rows=[];errors={}
    s=requests.Session();s.headers["User-Agent"]=a.user_agent
    for cik in CIKS:
        try:
            url=f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
            r=s.get(url,timeout=45);r.raise_for_status();doc=r.json()
            (path/f"{cik}.json").write_text(r.text)
            rows.extend(extract(doc,cik))
        except (requests.RequestException,ValueError) as e: errors[str(cik)]=str(e)
        time.sleep(.25)
    raw=pd.DataFrame(rows);raw.to_csv(path/"eps_raw.csv",index=False)
    sig=signals(raw) if len(raw) else pd.DataFrame()
    sig.to_csv(path/"eps_signals.csv",index=False)
    report=dict(evidence="ENGINEERING_PILOT_NOT_INVESTMENT_ELIGIBLE",requested=len(CIKS),errors=errors,raw_rows=len(raw),signal_rows=len(sig),covered_ciks=int(sig.cik.nunique()) if len(sig) else 0,limitations=["fixed contemporary CIK sample","companyfacts retrospective extraction; original filing verification outstanding","filing date only; execute no earlier than next trading day","split comparability unverified","no historical ticker mapping or delisting returns","EPS second difference is exploratory, not preregistered portfolio signal"])
    (path/"report.json").write_text(json.dumps(report,indent=2));print(json.dumps(report,indent=2))
    if errors or sig.empty: raise SystemExit("Incomplete pilot; fail closed")
if __name__=="__main__": main()
