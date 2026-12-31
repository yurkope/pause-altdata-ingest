#!/usr/bin/env python3
"""One shared adjusted-close price panel for all portfolio comparisons.
This panel is a reproducibility control, not proof of historical security eligibility.
"""
import argparse,json
import pandas as pd,yfinance as yf
from backtest_contemporaneous_lobbying_universe import norm
def main():
 ap=argparse.ArgumentParser()
 ap.add_argument("--map",required=True);ap.add_argument("--sec",required=True)
 ap.add_argument("--exposure",action="append",required=True);ap.add_argument("--out",required=True)
 a=ap.parse_args()
 m=pd.read_csv(a.map);m=m[m.include_primary.astype(str).str.lower().eq("true")]
 tick=set(m.ticker.dropna().astype(str))|{"SPY"}
 sec=json.load(open(a.sec));vals=sec.values() if isinstance(sec,dict) else sec
 names={}
 for x in vals:
  n=norm(x.get("title",""));t=x.get("ticker")
  if n and t:names.setdefault(n,set()).add(t)
 for path in a.exposure:
  ex=pd.read_csv(path)
  for name in ex.name.dropna().unique():
   n=norm(name)
   if len(n)>=5 and n in names and len(names[n])==1:
    t=next(iter(names[n]))
    if pd.Series([t]).str.match(r"^[A-Z]{1,5}([.-][A-Z])?$").iloc[0]:tick.add(t)
 tick=sorted(tick)
 px=yf.download(tick,start="2023-04-15",end="2025-08-01",auto_adjust=True,progress=False,group_by="column",threads=True)["Close"]
 if isinstance(px,pd.Series):px=px.to_frame()
 for t in tick:
  if t not in px: px[t]=float("nan")
 px=px.reindex(columns=tick)
 if "SPY" not in px or px["SPY"].dropna().empty:raise SystemExit("Missing SPY prices")
 px.to_csv(a.out)
 print({"requested_tickers":len(tick),"priced_tickers":int(px.notna().any().sum()),"price_rows":len(px),"out":a.out})
if __name__=="__main__":main()
