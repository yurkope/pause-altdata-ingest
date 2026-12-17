"""Fixed-sector ETF momentum control, not stock-level alpha validation.
Nine original Select Sector SPDRs, fixed before sample; SPY total-return proxy.
Signal at month-end close, execute next trading close. No tuning on holdout.
"""
import json
import numpy as np
import pandas as pd
import yfinance as yf
from scipy.stats import t
import statsmodels.api as sm

SECTORS="XLB XLE XLF XLI XLK XLP XLU XLV XLY".split()
TICKERS=SECTORS+["SPY"]
# Serialize requests to avoid concurrent SQLite cache writes; retry incomplete panels.
import time
for attempt in range(3):
    p=yf.download(TICKERS,start="2003-01-01",end="2026-01-01",auto_adjust=True,progress=False,threads=False)["Close"].sort_index().reindex(columns=TICKERS)
    if not p.empty and not p.isna().any().any():
        break
    print(f"Incomplete price panel on attempt {attempt+1}", flush=True)
    if attempt < 2:
        time.sleep(5 * (attempt+1))
p=p.reindex(columns=TICKERS)
if p.empty or p.isna().any().any(): raise ValueError("Incomplete price panel; fail closed")
p.to_csv("sector_prices.csv")
ends=p.groupby(p.index.to_period("M")).tail(1)
scores=ends.shift(1)/ends.shift(12)-1
rows=[]
prev=None
for i in range(12,len(ends)-1):
    d=ends.index[i]; nxt=ends.index[i+1]
    a=p.index.searchsorted(d,side="right"); b=p.index.searchsorted(nxt,side="right")
    if b>=len(p): break
    if d.year<2005: continue
    picks=scores.loc[d,SECTORS].sort_values(ascending=False,kind="stable").head(3).index
    w=pd.Series(0.,index=SECTORS); w.loc[picks]=1/3
    ret=p.iloc[b]/p.iloc[a]-1
    turnover=float(w.abs().sum()) if prev is None else float((w-prev).abs().sum())
    gross=float(w@ret[SECTORS])
    rows.append(dict(signal=str(d.date()),entry=str(p.index[a].date()),exit=str(p.index[b].date()),picks=" ".join(picks),gross=gross,spy=float(ret.SPY),turnover=turnover,equal_sector=float(ret[SECTORS].mean())))
    prev=w*(1+ret[SECTORS])/(1+gross)
df=pd.DataFrame(rows)
df.to_csv("sector_monthly.csv",index=False)
out=[]
for name,sub in [("development",df[df.entry<"2015-01-01"]),("holdout",df[df.entry>="2015-01-01"]),("full",df)]:
    for bp in [10,25,50]:
        r=(1+sub.gross)*(1-sub.turnover*bp/10000)-1
        s=sub.spy; n=len(r)
        if n<24: raise ValueError("Insufficient months")
        excess=r-s
        fit=sm.OLS(r,sm.add_constant(s)).fit(cov_type="HAC",cov_kwds={"maxlags":3})
        meanfit=sm.OLS(excess,np.ones(n)).fit(cov_type="HAC",cov_kwds={"maxlags":3})
        wealth=np.r_[1.,(1+r).cumprod()]
        cagr=lambda x: float(np.prod(1+x)**(12/n)-1)
        out.append(dict(period=name,cost_bp=bp,months=n,strategy_cagr=cagr(r),spy_cagr=cagr(s),equal_sector_cagr=cagr(sub.equal_sector),annualized_mean_excess=float(excess.mean()*12),excess_hac_p=float(meanfit.pvalues.iloc[0] if hasattr(meanfit.pvalues,"iloc") else meanfit.pvalues[0]),beta=float(fit.params.iloc[1]),annualized_intercept=float(fit.params.iloc[0]*12),intercept_hac_p=float(fit.pvalues.iloc[0]),max_drawdown=float(np.min(wealth/np.maximum.accumulate(wealth)-1)),annualized_vol=float(r.std()*np.sqrt(12)),annualized_traded_notional=float(sub.turnover.mean()*12)))
print(json.dumps(out,indent=2))
with open("sector_results.json","w") as f: json.dump(out,f,indent=2)
