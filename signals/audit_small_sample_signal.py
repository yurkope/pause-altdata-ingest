#!/usr/bin/env python3
"""Predefined six-quarter robustness audit. Diagnostic, not new alpha discovery."""
import argparse,itertools
import numpy as np,pandas as pd
def main():
 ap=argparse.ArgumentParser()
 ap.add_argument("--portfolio",action="append",required=True,help="label=csv")
 ap.add_argument("--out",required=True)
 a=ap.parse_args();out=[]
 for item in a.portfolio:
  label,path=item.split("=",1);d=pd.read_csv(path)
  if d.duplicated(["year","quarter","ticker"]).any():raise ValueError(f"{label}: duplicate ticker quarter")
  q=d.groupby(["year","quarter"]).excess.mean().sort_index()
  x=q.to_numpy(dtype=float);n=len(x)
  if n!=6:raise ValueError(f"{label}: expected 6 quarters; got {n}")
  mean=float(x.mean())
  # Exact two-sided sign-flip test of quarter-level mean under symmetric zero-null.
  null=np.array([np.mean(x*np.array(sign)) for sign in itertools.product([-1,1],repeat=n)])
  p=float(np.mean(np.abs(null)>=abs(mean)-1e-12))
  loo=np.array([np.delete(x,i).mean() for i in range(n)])
  out.append(dict(portfolio=label,quarters=n,observations=len(d),mean_excess=mean,exact_signflip_p=p,positive_quarters=int((x>0).sum()),leave_one_out_min=float(loo.min()),leave_one_out_max=float(loo.max()),passes_robustness=bool(p<.05 and (loo>0).all())))
 result=pd.DataFrame(out);result.to_csv(a.out,index=False)
 print(result.to_string(index=False))
 print("CAVEAT: sign-flip assumes symmetric quarter-level errors; overlapping holding periods, look-ahead scores, survivorship and multiple testing remain unresolved.")
 print("No investment authorization is implied by passes_robustness.")
if __name__=="__main__":main()
