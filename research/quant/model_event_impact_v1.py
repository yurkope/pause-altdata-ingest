"""Preregistered event score v1; synthetic checks are not market evidence.
Freeze before observing returns. FDA: incremental expected annual sales vs prior
expectation; contracts: incremental funded annual revenue vs prior expectation,
not ceiling value. Multiply by contemporaneous incremental operating margin,
divide by issuer trailing revenue. No imputation. AI estimates require archived
source excerpts and model/version; compare against sign-only event baseline.
Development 2010-2017; holdout 2018-2025. No tuning. Entry next session close
after verified public timestamp; exit 20 sessions later. 25 bp per side.
"""
import datetime as dt, math, json

def score(row):
    required=("public_at","financial_available_at","estimate_available_at",
              "source","financial_source","estimate_source","issuer_id",
              "mapping_verified","event_type","incremental_annual_revenue",
              "margin","trailing_revenue","baseline_sign")
    if any(k not in row or row[k] is None for k in required):
        raise ValueError("missing provenance or inputs")
    def stamp(k):
        x=dt.datetime.fromisoformat(row[k])
        if x.tzinfo is None: raise ValueError("timezone required")
        return x
    public=stamp("public_at")
    if any(stamp(k)>public for k in ("financial_available_at","estimate_available_at")):
        raise ValueError("future information")
    if row["mapping_verified"] is not True or not all(row[k] for k in ("source","financial_source","estimate_source","issuer_id")):
        raise ValueError("unverified identity or source")
    if row["event_type"] not in ("FDA","CONTRACT"): raise ValueError("event type")
    a,m,r=(float(row[k]) for k in ("incremental_annual_revenue","margin","trailing_revenue"))
    if not all(map(math.isfinite,(a,m,r))) or r<=0 or not -1<=m<=1:
        raise ValueError("invalid economics")
    if row["baseline_sign"] not in (-1,0,1): raise ValueError("baseline")
    return a*m/r

def selftest():
    row=dict(public_at="2020-01-02T15:00:00+00:00",financial_available_at="2019-12-01T00:00:00+00:00",estimate_available_at="2020-01-02T15:00:00+00:00",source="fixture",financial_source="fixture",estimate_source="fixture",issuer_id="fictional",mapping_verified=True,event_type="FDA",incremental_annual_revenue=100,margin=.2,trailing_revenue=1000,baseline_sign=1)
    assert math.isclose(score(row),.02)
    assert math.isclose(score(dict(row,event_type="CONTRACT",incremental_annual_revenue=-50)),-.01)
    rejected=0
    for change in (dict(financial_available_at="2021-01-01T00:00:00+00:00"),dict(estimate_available_at="2021-01-01T00:00:00+00:00"),dict(mapping_verified=False),dict(trailing_revenue=0),dict(source=""),dict(margin=float("nan")),dict(public_at="2020-01-02")):
        try: score(dict(row,**change))
        except ValueError: rejected+=1
        else: raise AssertionError(change)
    return dict(label="SYNTHETIC_NOT_MARKET_EVIDENCE",accepted=2,rejected=rejected,market_rows=0,investment_eligible=False)
if __name__=="__main__": print(json.dumps(selftest(),sort_keys=True))
