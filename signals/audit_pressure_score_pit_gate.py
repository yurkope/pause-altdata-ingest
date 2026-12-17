#!/usr/bin/env python3
"""Outcome-blind gate: verify historical score availability before investment use.

Aggregate filing counts cannot establish score lineage. This script intentionally
fails closed unless row-level source timestamps and identifiers are provided.
"""
import argparse
import json
from pathlib import Path
import pandas as pd

def main():
 p=argparse.ArgumentParser()
 p.add_argument("--scores",action="append",required=True)
 p.add_argument("--filing-audit",action="append",required=True)
 p.add_argument("--out",required=True)
 a=p.parse_args()
 scores=pd.concat([pd.read_csv(x) for x in a.scores],ignore_index=True)
 filings=pd.concat([pd.read_csv(x) for x in a.filing_audit],ignore_index=True)
 required={"year","quarter_num","policy_code","economic_pressure_score"}
 if not required.issubset(scores.columns):raise SystemExit(f"missing score columns: {sorted(required-set(scores.columns))}")
 keys=scores[["year","quarter_num","policy_code"]].drop_duplicates().rename(columns={"quarter_num":"quarter"})
 records=keys.merge(filings,on=["year","quarter"],how="left",validate="many_to_one")
 # A filing-level aggregate is not proof that a given score was computed only
 # from the eligible subset. Even zero late filings cannot establish lineage.
 records["source_row_lineage_verified"]=False
 records["score_point_in_time_verified"]=False
 records["investment_eligible"]=False
 records["reason"]="SCORE_INPUT_FILINGS_NOT_LINKED_TO_POSTED_TIMESTAMPS"
 records.loc[records.total_filings.isna(),"reason"]="MISSING_QUARTER_FILING_AUDIT"
 records.to_csv(a.out,index=False)
 summary={"score_policy_quarters":len(records),"verified_point_in_time":0,"investment_eligible":0,
          "quarters_with_late_or_unknown_filings":int((filings.late_or_unknown_fraction>0).sum()),
          "max_late_or_unknown_fraction":float(filings.late_or_unknown_fraction.max()),
          "decision":"FAIL_CLOSED_UNTIL_SCORE_SOURCE_LINEAGE_RECONSTRUCTED"}
 print(json.dumps(summary,indent=2))
if __name__=="__main__":main()
