"""SEC 13F quarterly bulk-data feasibility audit, not a return backtest."""
import io, json, os, zipfile, urllib.request, csv
from datetime import datetime
from collections import Counter
def main():
    url="https://www.sec.gov/files/structureddata/data/form-13f-data-sets/01sep2023-30nov2023_form13f.zip"
    req=urllib.request.Request(url,headers={"User-Agent":os.environ["SEC_USER_AGENT"]})
    with urllib.request.urlopen(req,timeout=90) as response:
        raw=response.read(150_000_001)
    if len(raw)>150_000_000: raise ValueError("Archive exceeds research budget")
    z=zipfile.ZipFile(io.BytesIO(raw))
    def rows(name):
        matches=[n for n in z.namelist() if n.upper().split("/")[-1]==name]
        if len(matches)!=1: raise ValueError((name,z.namelist()))
        return csv.DictReader(io.TextIOWrapper(z.open(matches[0]),encoding="utf-8-sig"),delimiter="\t")
    submissions={}
    forms=Counter()
    for r in rows("SUBMISSION.TSV"):
        forms[r["SUBMISSIONTYPE"]]+=1
        if r["SUBMISSIONTYPE"]!="13F-HR": continue
        filing=datetime.strptime(r["FILING_DATE"],"%d-%b-%Y").date()
        period=datetime.strptime(r["PERIODOFREPORT"],"%d-%b-%Y").date()
        if filing<period: raise ValueError("Filing predates period")
        submissions[r["ACCESSION_NUMBER"]]=(filing,period)
    if not submissions: raise ValueError("No original holdings filings")
    counts=Counter()
    cusips=set()
    for r in rows("INFOTABLE.TSV"):
        if r["ACCESSION_NUMBER"] not in submissions: continue
        counts["matched_rows"]+=1
        if r.get("PUTCALL","").strip(): continue
        if r.get("SSHPRNAMTTYPE","")!="SH": continue
        c=r.get("CUSIP","").strip()
        if len(c)!=9: continue
        cusips.add(c)
        counts["eligible_share_rows"]+=1
    if not counts["eligible_share_rows"]: raise ValueError("No eligible holdings")
    delays=sorted((f-p).days for f,p in submissions.values())
    result=dict(source=url,forms=dict(forms),original_filings=len(submissions),counts=dict(counts),distinct_cusips=len(cusips),filing_delay_days=dict(min=delays[0],median=delays[len(delays)//2],max=delays[-1]),investment_eligible=False,blockers=["Historical CUSIP-security mapping","Amendment reconciliation","Prior quarter holdings and split adjustments","Publication timestamp and delisting-aware returns"])
    print(json.dumps(result,indent=2))
    with open("quant_13f_audit.json","w") as f: json.dump(result,f,indent=2)
if __name__=="__main__": main()
