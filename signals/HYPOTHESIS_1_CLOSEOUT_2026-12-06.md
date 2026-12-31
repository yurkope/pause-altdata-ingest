# Hypothesis 1 closeout — 2026-12-06

Decision: reject for investment use; recommend retiring standalone lobbying-pressure acceleration. Not a scientific proof of zero or negative population alpha.

Evidence: workflow 47410125966, job 145311085590, artifact 15884579674 (listed unexpired on December 6). All steps succeeded, but 17 market-data downloads failed. No newer backtest was observed. Matched 14-policy six-quarter means: curated +7.427986%, historical -0.805379%, filing-restricted exposure +0.169107%, filing-cutoff scores and exposure -1.763385% (465 of 471 selected observations; six missing, six delayed >7 days). Before trading costs.

Independent arithmetic from printed quarter means (rounded to six decimals): [-.024660,.030453,-.060686,.006811,-.011986,-.045735]. Mean -.0176338333; enumerate all 64 sign assignments and compare absolute mean to observed absolute mean: 18/64 = .28125 (two-sided, conditional on sign symmetry). Leave-one-quarter-out means range -.0272512 to -.0090234; all six negative. This is an independent summary-level check, not a security-level replay. The workflow's existing exact audit excludes the reconstructed-score portfolio; this calculation supplements it.

Code review: score_historical_quant.py applies filing date cutoffs in filing allocation and breadth, but frozen bill evidence lacks demonstrated as-of lineage, date-only cutoff does not establish pre-close availability, and historical amendments remain unresolved. Current SEC ticker mapping is not a historical security master. Missing prices and delisting coverage remain unresolved. Six repeatedly examined quarters are not independent holdout data.

Preserve original preregistration, artifacts, and infrastructure. No further tuning or capital deployment. A new hypothesis requires separate preregistration and untouched evaluation data. No new workflow triggered for this closeout; no paid resources or production raw-data changes authorized. Archive artifacts before expiration if future research requires them.
