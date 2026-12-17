"""Exploratory fixed-rule monthly fundamental portfolio engine.
Input: monthly candidate rows with signal_date, entry, exit, security_id,
available_date (latest publication date of ALL financial inputs),
earnings_accel, filing_surprise, quality, momentum, forward_return, spy_return.
Universe must be supplied independently as of signal date. No claim of PIT
integrity from schema alone. Synthetic fixture is NOT investment evidence.
"""
import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd
import statsmodels.api as sm

SIGNALS = ("earnings_accel", "filing_surprise", "quality_momentum")
COSTS = (10, 25, 50)
SPLIT = pd.Timestamp("2018-01-01")

def run(frame):
    d = frame.copy()
    for c in ("signal_date", "entry", "exit", "available_date"):
        d[c] = pd.to_datetime(d[c], errors="raise")
    cols = ["earnings_accel","filing_surprise","quality","momentum","forward_return","spy_return"]
    if d.empty or d[cols].isna().any().any() or not np.isfinite(d[cols].to_numpy()).all():
        raise ValueError("missing or nonfinite candidate inputs")
    if d[["signal_date","entry","exit","available_date","security_id"]].isna().any().any():
        raise ValueError("missing identifiers or dates")
    if d.duplicated(["signal_date","security_id"]).any():
        raise ValueError("duplicate security")
    if not ((d.available_date <= d.signal_date)&(d.signal_date < d.entry)&(d.entry < d.exit)).all():
        raise ValueError("publication or execution leakage")
    if (d[["forward_return","spy_return"]] < -1).any().any():
        raise ValueError("invalid total return")
    groups = list(d.groupby("signal_date",sort=True))
    last_exit = None
    for _, g in groups:
        if len(g)<20 or any(g[c].nunique()!=1 for c in ("entry","exit","spy_return")):
            raise ValueError("insufficient candidates or inconsistent period")
        if last_exit is not None and g.entry.iloc[0] < last_exit:
            raise ValueError("overlapping periods")
        last_exit = g.exit.iloc[0]
    rows=[]
    for signal in SIGNALS:
        for bp in COSTS:
            for period in ("development","holdout"):
                for date,g in groups:
                    entry,exit = g.entry.iloc[0],g.exit.iloc[0]
                    if period=="development" and exit>=SPLIT: continue
                    if period=="holdout" and entry<SPLIT: continue
                    g=g.sort_values("security_id").copy()
                    score=g[signal] if signal!="quality_momentum" else (g.quality.rank(pct=True)+g.momentum.rank(pct=True))/2
                    picks=g.loc[score.sort_values(ascending=False,kind="stable").head(len(g)//5).index]
                    gross=picks.forward_return.mean()
                    # Full liquidation/re-entry every period, conservative cost.
                    net=(1-bp/10000)*(1+gross)*(1-bp/10000)-1
                    rows.append(dict(signal=signal,bp=bp,period=period,entry=entry,exit=exit,
                        net=net,spy=g.spy_return.iloc[0],universe=len(g),selected=len(picks),
                        picks=" ".join(map(str,picks.security_id))))
    out=pd.DataFrame(rows)
    results=[]
    for (signal,bp,period),g in out.groupby(["signal","bp","period"]):
        if len(g)<24: raise ValueError("fewer than 24 nonoverlapping periods")
        excess=g.net-g.spy
        fit=sm.OLS(excess,np.ones(len(g))).fit(cov_type="HAC",cov_kwds={"maxlags":3})
        years=(g.exit.max()-g.entry.min()).days/365.25
        results.append(dict(signal=signal,bp=int(bp),period=period,periods=len(g),
            net_cagr=float(np.prod(1+g.net)**(1/years)-1),
            spy_cagr=float(np.prod(1+g.spy)**(1/years)-1),
            mean_excess=float(excess.mean()),hac_p=float(fit.pvalues.iloc[0]),
            conservative_bonferroni_p=min(1.,float(fit.pvalues.iloc[0])*18)))
    return out,results

def fixture():
    rng=np.random.default_rng(42)
    rows=[]
    for entry in pd.date_range("2010-01-01","2025-12-01",freq="MS"):
        spy=rng.normal(.007,.035)
        for i in range(40):
            a,b,q,m=rng.normal(size=4)
            rows.append(dict(signal_date=entry-pd.Timedelta(days=1),entry=entry,
                exit=entry+pd.offsets.MonthBegin(),security_id=f"S{i:03}",
                available_date=entry-pd.Timedelta(days=5),earnings_accel=a,
                filing_surprise=b,quality=q,momentum=m,
                forward_return=spy+.015*a+rng.normal(0,.04),spy_return=spy))
    return pd.DataFrame(rows)

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input")
    p.add_argument("--out",default="fundamental_output")
    args=p.parse_args()
    d=pd.read_csv(args.input) if args.input else fixture()
    rows,results=run(d)
    if not args.input:
        bad=d.copy()
        bad.loc[0,"available_date"]=bad.loc[0,"entry"]
        try: run(bad)
        except ValueError: pass
        else: raise AssertionError("future filing accepted")
        bad=d.copy()
        bad.loc[0,"forward_return"]=np.nan
        try: run(bad)
        except ValueError: pass
        else: raise AssertionError("missing return accepted")
        a=[x for x in results if x["signal"]=="earnings_accel" and x["bp"]==10 and x["period"]=="holdout"][0]
        assert a["net_cagr"]>a["spy_cagr"], "planted synthetic effect not recovered"
    path=Path(args.out);path.mkdir(parents=True,exist_ok=True)
    d.to_csv(path/"inputs.csv",index=False)
    rows.to_csv(path/"monthly.csv",index=False)
    payload=dict(evidence="EXPLORATORY_UNVERIFIED_INPUT" if args.input else "SYNTHETIC_NOT_MARKET_EVIDENCE",results=results)
    (path/"results.json").write_text(json.dumps(payload,indent=2))
    print(json.dumps(payload,indent=2))

if __name__=="__main__": main()
