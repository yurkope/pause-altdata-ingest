"""Strict structural gate around frozen v1. No claim of source authenticity."""
import json, math, hashlib
from model_event_impact_v1 import score
def guarded(row):
    for k in ("source","financial_source","estimate_source","issuer_id","ai_model_version","source_excerpt"):
        if not isinstance(row.get(k),str) or not row[k].strip():
            raise ValueError("missing "+k)
    for k in ("incremental_annual_revenue","margin","trailing_revenue","baseline_sign"):
        if type(row.get(k)) not in (int,float) or not math.isfinite(row[k]):
            raise ValueError("invalid "+k)
    excerpt=row["source_excerpt"].encode()
    if row.get("excerpt_sha256") != hashlib.sha256(excerpt).hexdigest():
        raise ValueError("excerpt digest mismatch")
    return score(row)
def selftest():
    row=dict(public_at="2020-01-02T15:00:00+00:00",financial_available_at="2019-12-01T00:00:00+00:00",estimate_available_at="2020-01-02T15:00:00+00:00",source="fixture",financial_source="fixture",estimate_source="fixture",issuer_id="fictional",mapping_verified=True,event_type="FDA",incremental_annual_revenue=100,margin=.2,trailing_revenue=1000,baseline_sign=1,ai_model_version="fixture-v1",source_excerpt="synthetic excerpt")
    row["excerpt_sha256"]=hashlib.sha256(row["source_excerpt"].encode()).hexdigest()
    assert math.isclose(guarded(row),.02)
    assert math.isclose(guarded(dict(row,event_type="CONTRACT",incremental_annual_revenue=-50)),-.01)
    cases=dict(model_version=dict(ai_model_version=None),excerpt=dict(source_excerpt=None),boolean=dict(trailing_revenue=True),whitespace=dict(source=" "),digest=dict(excerpt_sha256="wrong"),future=dict(financial_available_at="2021-01-01T00:00:00+00:00"),mapping=dict(mapping_verified=False))
    for name,change in cases.items():
        try: guarded(dict(row,**change))
        except ValueError: pass
        else: raise AssertionError(name)
    return dict(label="SYNTHETIC_NOT_MARKET_EVIDENCE",accepted=2,rejected=len(cases),market_rows=0,investment_eligible=False)
if __name__=="__main__": print(json.dumps(selftest(),sort_keys=True))
