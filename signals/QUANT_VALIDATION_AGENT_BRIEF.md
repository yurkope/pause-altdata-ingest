# Quant investment thesis: independent validation brief

## Objective and authority
Validate or falsify an equities signal based on quarter-over-quarter acceleration in US federal lobbying/policy pressure. The investment hypothesis is that rising policy pressure predicts subsequent equity excess returns for exposed public companies. **Do not optimize for a positive backtest**. Do not alter preregistered signals, thresholds, horizons, mappings, or raw historical snapshots after seeing returns. No capital deployment or live trading.

Repository: yurkope/pause-altdata-ingest, branch vibe-lda-ingestion.
Canonical preregistration: signals/investment_backtest_preregistration_2026-11-17.md.

## Frozen primary design
Rank mapped substantive policies by quarterly change in economic_pressure_score; select top quartile; map to companies; form equal-weight ticker portfolios; enter at first trading close on/after quarter-end plus 20 calendar days; compare 90-calendar-day forward adjusted-close return to SPY. Primary horizon 90 days. Secondary horizons and sector controls are exploratory.

## Findings, not claims of validation
Original curated 14-policy/primary-ticker portfolio showed positive excess return, but mapping is a hindsight-risk candidate. Controlled six-quarter 2023–24 comparison (run 46713650499): curated +7.43% quarter-equal-weight excess (p=.033), historically evidenced companies -0.81% (p=.664), evidence filtered by posting date +0.17% (p=.922). Broader 50-policy evidence universe approximately flat. Six quarterly observations do not establish robust significance. SEC current company_tickers.json is not a historical security master; delistings and ticker history remain unaddressed. Pressure scores themselves are not proven point-in-time.

## Active defect and remediation
Return-attribution workflow 46754861082 failed because CI 2023Q2 returned different excess values in two portfolios despite same nominal dates. Root cause not yet independently proven; independent yfinance downloads may differ across batches. Remediation commits ee7cd16, 8a2f598, d34b54a introduce a single shared adjusted-close price panel. The audit must fail on any mismatch. A successful workflow is not evidence of alpha.

## Independent review roles (assign only when actual agents are available)
1. **Data provenance reviewer:** validate filing publication timestamps, quarter cutoffs, retroactive amendments, and pressure-score PIT inputs. Do not use later information.
2. **Security-master reviewer:** historical tickers, delistings, mergers, survivorship, pricing/adjustment conventions, and missingness.
3. **Statistical skeptic:** preregistration compliance, multiple testing, six-quarter sample size, clustering, permutation tests, sector exposures, and placebo leakage.
4. **Reproducibility engineer:** shared immutable prices, deterministic inputs, assert identical ticker-quarter returns, archive checksums and workflow artifacts.

The lead reviewer owns the integrated conclusion and checks each role against this brief. Do not claim additional agents were started unless there is evidence of actual agent execution.

## Decision gate
Status: NOT VALIDATED. Advance only on reproducible, out-of-sample, historically investable, robust excess returns; otherwise reject or redesign as a new preregistered hypothesis, clearly separated from original.
