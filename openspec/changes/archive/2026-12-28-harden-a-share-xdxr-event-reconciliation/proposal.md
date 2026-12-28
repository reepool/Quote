## Why

The current A-share XDXR completeness audit compares TDX corporate-action dates with BaoStock/AkShare factor dates by exact calendar date, so provider-specific effective-date conventions can create false `reference_only_events` and `tdx_only_events`. BaoStock also exposes cumulative adjustment factors while the local provider contract defines `factor` as a single-event factor, which makes value comparisons unreliable until the source is normalized.

## What Changes

- Normalize BaoStock adjustment-factor history so `cumulative_factor` remains the source cumulative factor and `factor` is derived from adjacent cumulative-factor ratios over full history.
- Treat independent source rows as reference factor-change evidence, not as cash-dividend or corporate-action records.
- Reconcile TDX events and reference factor changes one-to-one using exact-date matching first, then a bounded trading-session window and factor tolerance.
- Report exact matches, shifted-date matches, factor conflicts, unexplained reference factor changes, and unexplained TDX events separately.
- Update completeness status and Telegram diagnostics so explained date shifts do not make the task partial, while unresolved reference evidence, factor conflicts, lifecycle degradation, provider failures, or pending factors still do.
- Preserve existing database schemas, public task parameters, daily jobs, and TDX/production-factor source isolation.

## Capabilities

### New Capabilities
- `a-share-corporate-action-reconciliation`: Defines BaoStock factor normalization, trading-session-aware event matching, evidence classification, and completeness semantics.

### Modified Capabilities
- `scheduler`: Refines the manual A-share historical backfill counters, diagnostics, and partial-status gates for corporate-action reconciliation.

## Impact

- Affected code: `data_sources/baostock_source.py`, `data_manager.py`, A-share historical backfill orchestration/reporting, and focused unit tests.
- Data impact: no schema migration and no automatic production database rewrite; future BaoStock upserts use corrected single-event factor semantics while preserving cumulative factors.
- Runtime impact: daily jobs remain unchanged; the additional matching work runs only in the manual historical backfill completeness stage and uses the existing local trading calendar.
- Compatibility: legacy reconciliation counters may remain as aliases during transition, but operator-facing reports use the more precise evidence names.
