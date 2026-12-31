#!/usr/bin/env python3
"""Outcome-blind historical filing availability audit; no return inputs."""
import argparse,csv,json,os
from datetime import date,timedelta
import psycopg2
def main():
 p=argparse.ArgumentParser();p.add_argument("--year",type=int,required=True);p.add_argument("--output",required=True);a=p.parse_args()
 with psycopg2.connect(os.environ["DATABASE_URL"]) as conn,conn.cursor() as cur:
  cur.execute("""SELECT filing_type, dt_posted::text, count(*) FROM lda.filing
    WHERE filing_year=%s AND filing_type IN ('Q1','Q2','Q3','Q4')
    GROUP BY filing_type,dt_posted ORDER BY filing_type,dt_posted""",(a.year,))
  rows=cur.fetchall()
 from datetime import datetime,timezone
 results=[]
 for q in range(1,5):
  from calendar import monthrange
  m=q*3;cutoff=date(a.year,m,monthrange(a.year,m)[1])+timedelta(days=20)
  subset=[(dt,int(n)) for typ,dt,n in rows if typ==f"Q{q}"]
  before=sum(n for dt,n in subset if dt and datetime.fromisoformat(dt).date()<=cutoff)
  after=sum(n for dt,n in subset if dt and datetime.fromisoformat(dt).date()>cutoff)
  missing=sum(n for dt,n in subset if not dt)
  results.append(dict(year=a.year,quarter=q,entry_cutoff=str(cutoff),filings_before_or_on_cutoff=before,filings_after_cutoff=after,filings_missing_posted_timestamp=missing,total_filings=before+after+missing,late_or_unknown_fraction=(after+missing)/(before+after+missing) if before+after+missing else None))
 with open(a.output,"w",newline="") as f:
  w=csv.DictWriter(f,fieldnames=list(results[0]));w.writeheader();w.writerows(results)
 print(json.dumps(results,indent=2))
if __name__=="__main__":main()
