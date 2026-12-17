#!/usr/bin/env python3
"""Outcome-blind policy-scope and security-membership decomposition. Never infer missing returns."""
import argparse,json,re
import pandas as pd
SUF={"inc","incorporated","corp","corporation","co","company","llc","lp","ltd","limited","plc","holdings","holding","group","the"}
def norm(s):
 w=re.findall(r"[a-z0-9]+",str(s).lower())
 while w and w[-1] in SUF:w.pop()
 if w and w[0]=="the":w=w[1:]
 return "".join(w)
def main():
 p=argparse.ArgumentParser()
 for k in ("map","sec","result","out"):p.add_argument("--"+k,required=True)
 p.add_argument("--exposure",action="append",required=True);p.add_argument("--scores",action="append",required=True)
 a=p.parse_args()
 m=pd.read_csv(a.map);m=m[m.include_primary.astype(str).str.lower().eq("true")]
 mapped=set(m.policy_code)
 sc=pd.concat([pd.read_csv(x) for x in a.scores],ignore_index=True)
 ex=pd.concat([pd.read_csv(x) for x in a.exposure],ignore_index=True).rename(columns={"reconstruction_year":"year"})
 sec=json.load(open(a.sec));sec=sec.values() if isinstance(sec,dict) else sec
 names={}
 for x in sec:
  n=norm(x.get("title",""));t=x.get("ticker")
  if n and t:names.setdefault(n,set()).add(t)
 ex["n"]=ex.name.map(norm);ex["ticker"]=ex.n.map(lambda n:next(iter(names[n])) if n in names and len(names[n])==1 else None)
 ex=ex[ex.n.str.len().ge(5)&ex.ticker.fillna("").str.match(r"^[A-Z]{1,5}([.-][A-Z])?$")]
 sc=sc.sort_values(["policy_code","year","quarter_num"])
 sc["delta"]=sc.groupby(["policy_code","year"]).economic_pressure_score.diff()
 sc=sc[sc.delta.notna()]
 observed=pd.read_csv(a.result)
 out=[]
 for (y,q),g in sc.groupby(["year","quarter_num"]):
  alltop=set(g[g.delta.rank(pct=True,method="average")>.75].policy_code)
  mappedg=g[g.policy_code.isin(mapped)]
  map_top=set(mappedg[mappedg.delta.rank(pct=True,method="average")>.75].policy_code)
  exp=ex[(ex.year==y)&(ex.quarter_num==q)]
  curated=set(m[m.policy_code.isin(map_top)].ticker)
  strict_all=set(exp[exp.policy_code.isin(alltop)].ticker)
  strict_fixed=set(exp[exp.policy_code.isin(map_top)].ticker)
  observed_tickers=set(observed[(observed.year==y)&(observed.quarter==q)].ticker)
  out.append(dict(year=int(y),quarter=int(q),policies_all_ranked=len(g),policies_curated_ranked=len(mappedg),selected_all=len(alltop),selected_curated=len(map_top),selected_policy_overlap=len(alltop&map_top),curated_primary_tickers=len(curated),strict_all_evidence_tickers=len(strict_all),strict_fixed_policy_evidence_tickers=len(strict_fixed),curated_and_strict_fixed_overlap=len(curated&strict_fixed),curated_only=len(curated-strict_fixed),strict_fixed_only=len(strict_fixed-curated),strict_all_with_usable_prices=len(observed_tickers),curated_in_strict_all_with_prices=len(curated&observed_tickers)))
 d=pd.DataFrame(out);d.to_csv(a.out,index=False)
 print(d.to_string(index=False));print("NOTE: membership comparison only; no matched-return attribution or PIT eligibility inferred.")
if __name__=="__main__":main()
