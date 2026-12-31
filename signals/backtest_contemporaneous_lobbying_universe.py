#!/usr/bin/env python3
import argparse,json,re
import numpy as np,pandas as pd,yfinance as yf
from scipy.stats import ttest_1samp
SUF={"inc","incorporated","corp","corporation","co","company","llc","lp","ltd","limited","plc","holdings","holding","group","the"}
def norm(s):
 w=re.findall(r"[a-z0-9]+",str(s).lower())
 while w and w[-1] in SUF:w.pop()
 if w and w[0]=="the":w=w[1:]
 return "".join(w)
def main():
 ap=argparse.ArgumentParser();ap.add_argument("--exposure",action="append",required=True);ap.add_argument("--scores",action="append",required=True);ap.add_argument("--sec",required=True);ap.add_argument("--out",required=True);ap.add_argument("--coverage-out",help="Write every selected ticker-quarter including missing prices and execution dates");ap.add_argument("--prices",help="Read frozen shared adjusted-close panel CSV, no network calls");ap.add_argument("--prices-out",help="Write downloaded price panel for reuse");ap.add_argument("--policy-map",help="Freeze policy-ranking scope to primary policies in map");ap.add_argument("--universe",choices=["evidence","curated"],default="evidence");a=ap.parse_args()
 ex=pd.concat([pd.read_csv(x) for x in a.exposure]); ex=ex.rename(columns={"reconstruction_year":"year"}); sc=pd.concat([pd.read_csv(x) for x in a.scores])
 sec=json.load(open(a.sec)); vals=sec.values() if isinstance(sec,dict) else sec
 names={}
 for x in vals:
  n=norm(x.get("title",""));t=x.get("ticker")
  if n and t:names.setdefault(n,set()).add(t)
 ex["n"]=ex.name.map(norm);ex["ticker"]=ex.n.map(lambda n:next(iter(names[n])) if n in names and len(names[n])==1 else None)
 ex=ex[ex.n.str.len().ge(5)]
 ex=ex[ex.ticker.fillna("").str.match(r"^[A-Z]{1,5}([.-][A-Z])?$")]
 ex=ex[ex.ticker.notna()].copy()
 sc=sc.sort_values(["policy_code","year","quarter_num"]) if "year" in sc else sc
 if "year" not in sc.columns: raise SystemExit("score files must include year")
 m=None
 if a.policy_map:
  m=pd.read_csv(a.policy_map)
  m=m[m.include_primary.astype(str).str.lower().eq("true")]
  sc=sc[sc.policy_code.isin(set(m.policy_code))].copy()
 if a.universe=="curated" and m is None:raise SystemExit("--universe curated requires --policy-map")
 sc["delta"]=sc.groupby(["policy_code","year"]).economic_pressure_score.diff();sc=sc[sc.delta.notna()]
 sc["pct"]=sc.groupby(["year","quarter_num"]).delta.rank(pct=True,method="average")
 top=sc[sc.pct>.75][["year","quarter_num","policy_code","delta"]]
 if a.universe=="curated":
  u=top.merge(m[["policy_code","ticker"]],on="policy_code")
  u["name"]=u.ticker
 else:
  u=top.merge(ex,on=["year","quarter_num","policy_code"])
 # one ticker once per quarter even if multiple client records/policies
 u=u.sort_values(["year","quarter_num","ticker","policy_code"]).drop_duplicates(["year","quarter_num","ticker"])
 tick=sorted(set(u.ticker)|{"SPY"})
 if a.prices:
  px=pd.read_csv(a.prices,index_col=0,parse_dates=True)
  missing=set(tick)-set(px.columns)
  if missing:raise SystemExit(f"Frozen price panel missing {len(missing)} tickers: {sorted(missing)[:20]}")
 else:
  px=yf.download(tick,start="2023-04-15",end="2025-08-01",auto_adjust=True,progress=False,group_by="column",threads=True)["Close"]
  if a.prices_out:px.to_csv(a.prices_out)

 def p(t,d):
  z=px[t].dropna();z=z[z.index>=pd.Timestamp(d)]
  if z.empty:return (np.nan,None)
  return (float(z.iloc[0]),z.index[0])
 rec=[];coverage=[]
 for _,r in u.iterrows():
  st=pd.Timestamp(int(r.year),int(r.quarter_num)*3,1)+pd.offsets.MonthEnd(0)+pd.Timedelta(days=20);en=st+pd.Timedelta(days=90)
  vals=[p(r.ticker,st),p(r.ticker,en),p("SPY",st),p("SPY",en)]
  v=[x[0] for x in vals];dates=[x[1] for x in vals]
  valid=bool(np.all(np.isfinite(v)))
  stale=any(dt is not None and (dt-target).days>7 for dt,target in zip(dates,[st,en,st,en]))
  coverage.append(dict(year=int(r.year),quarter=int(r.quarter_num),ticker=r.ticker,policy=r.policy_code,has_all_prices=valid,late_price_over_7d=stale,entry_target=str(st.date()),exit_target=str(en.date()),entry_date=str(dates[0].date()) if dates[0] is not None else "",exit_date=str(dates[1].date()) if dates[1] is not None else "",entry_price=v[0],exit_price=v[1]))
  if valid:rec.append([r.year,r.quarter_num,r.policy_code,r.ticker,r["name"],v[1]/v[0]-1,v[3]/v[2]-1,v[1]/v[0]-v[3]/v[2]])
 if a.coverage_out:pd.DataFrame(coverage).to_csv(a.coverage_out,index=False)
 print({"selected_before_price_filter":len(coverage),"missing_price_observations":sum(not x["has_all_prices"] for x in coverage),"late_price_over_7d":sum(x["late_price_over_7d"] for x in coverage)})
 d=pd.DataFrame(rec,columns=["year","quarter","policy","ticker","client_name","return","spy_return","excess"]);d.to_csv(a.out,index=False)
 q=d.groupby(["year","quarter"]).excess.mean();t=ttest_1samp(q,0)
 print({"universe":a.universe,"frozen_policy_scope":bool(a.policy_map),"matched_client_policy_rows":len(ex),"matched_tickers":ex.ticker.nunique(),"selected_security_observations":len(d),"signal_quarters":len(q),"mean_90d_excess":float(q.mean()),"t_pvalue":float(t.pvalue)})
 print(q.to_string())
if __name__=="__main__":main()
