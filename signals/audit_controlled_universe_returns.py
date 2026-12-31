#!/usr/bin/env python3
"""Outcome-blind membership/return attribution for fixed-policy portfolios.
This is descriptive, not a new hypothesis test. No model selection or tuning.
"""
import argparse
import pandas as pd

def read(path):
 d=pd.read_csv(path)
 required={"year","quarter","ticker","excess"}
 if not required.issubset(d.columns):raise ValueError(f"{path}: missing {required-set(d.columns)}")
 if d.duplicated(["year","quarter","ticker"]).any():raise ValueError(f"{path}: duplicate ticker-quarter")
 return d

def main():
 ap=argparse.ArgumentParser()
 for x in ["curated","evidence","asof","out"]:ap.add_argument("--"+x,required=True)
 a=ap.parse_args()
 c,e,p=read(a.curated),read(a.evidence),read(a.asof)
 qkeys=sorted(set(map(tuple,c[["year","quarter"]].values))&set(map(tuple,e[["year","quarter"]].values))&set(map(tuple,p[["year","quarter"]].values)))
 if len(qkeys)!=6:raise ValueError(f"Expected six shared quarters, got {len(qkeys)}")
 rows=[]
 for y,q in qkeys:
  cs=c[(c.year==y)&(c.quarter==q)].set_index("ticker")
  es=e[(e.year==y)&(e.quarter==q)].set_index("ticker")
  ps=p[(p.year==y)&(p.quarter==q)].set_index("ticker")
  overlap=set(cs.index)&set(es.index)
  asof_overlap=set(es.index)&set(ps.index)
  if not set(ps.index).issubset(set(es.index)):raise ValueError(f"PIT exposure ticker not present in baseline {y}Q{q}")
  for t in overlap:
   if abs(float(cs.loc[t,"excess"])-float(es.loc[t,"excess"]))>1e-8:raise ValueError(f"Price/return mismatch for shared {t} {y}Q{q}")
  for t in asof_overlap:
   if abs(float(es.loc[t,"excess"])-float(ps.loc[t,"excess"]))>1e-8:raise ValueError(f"PIT price/return mismatch for shared {t} {y}Q{q}")
  rows.append(dict(year=int(y),quarter=int(q),curated_n=len(cs),evidence_n=len(es),asof_n=len(ps),curated_evidence_overlap_n=len(overlap),curated_only_n=len(set(cs.index)-set(es.index)),evidence_only_n=len(set(es.index)-set(cs.index)),evidence_asof_overlap_n=len(asof_overlap),curated_excess=cs.excess.mean(),evidence_excess=es.excess.mean(),asof_excess=ps.excess.mean(),overlap_excess=cs.loc[sorted(overlap),"excess"].mean() if overlap else float("nan"),curated_only_excess=cs.loc[sorted(set(cs.index)-set(es.index)),"excess"].mean() if set(cs.index)-set(es.index) else float("nan"),evidence_only_excess=es.loc[sorted(set(es.index)-set(cs.index)),"excess"].mean() if set(es.index)-set(cs.index) else float("nan")))
 out=pd.DataFrame(rows);out.to_csv(a.out,index=False)
 print(out.to_string(index=False))
 print("Quarter-equal-weight means:",out[["curated_excess","evidence_excess","asof_excess"]].mean().to_dict())
 print("Descriptive attribution only: 6 quarters, selected ticker membership, no PIT score or historical delisting validation.")
if __name__=="__main__":main()
