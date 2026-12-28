## Context

`adjustment_factors` is currently both the ingestion destination and the production read dataset. Its unique key is `(instrument_id, ex_date)`, so a later source overwrites the same-date row while source-only dates remain mixed in one cumulative path. The database currently contains 60,560 BaoStock rows and 30,770 AkShare rows; 417 instruments are mixed-source. At 416 BaoStock-to-AkShare transitions, 114 transition ratios differ from the AkShare event factor by more than 5%, proving that raw cumulative bases cannot be concatenated.

Historical BaoStock rows also commonly store `factor == cumulative_factor`, while the current provider contract defines `factor` as an adjacent event ratio. BaoStock cumulative paths include unexplained non-event resets such as `000001.SZ` on 2020-12-31. AkShare's A-share factor path is obtained through AkShare's Sina adapter (`stock_zh_a_daily(adjust="hfq-factor")`); it is a different upstream and basis, and the source itself warns against bulk requests. TDX XDXR provides event semantics and a locally derived ratio path but is an audit source rather than an automatically authoritative replacement.

## Goals / Non-Goals

**Goals:**
- Preserve every provider observation without mixing source cumulative bases.
- Define one source-independent canonical cumulative convention based on event-ratio products from a unit baseline.
- Stop new AkShare rows from creating raw cumulative jumps in the legacy table while existing consumers remain on it.
- Support resumable AkShare full-history acquisition and deterministic canonical rebuilds.
- Quantify coverage, internal consistency, event agreement, cumulative agreement, and adjusted-price impact before promotion.
- Allow explicit, reversible selection between legacy and canonical read datasets.

**Non-Goals:**
- Declaring AkShare/Sina, BaoStock, or TDX universally correct without reconciliation.
- Deleting or rewriting historical BaoStock rows during initial deployment.
- Automatically promoting canonical data after a single backfill run.
- Running a full-market Sina factor scan concurrently or as an automatic daily cron job.

## Decisions

1. Add `adjustment_factor_observations` keyed by `(instrument_id, ex_date, source, source_profile)`. It stores provider event factor, provider cumulative factor, normalized event factor, normalization version, quality status, ingestion run, and timestamps. This is preferred over one table per vendor because comparison and future providers remain structurally uniform.

2. Add `adjustment_factors_canonical` keyed by `(instrument_id, ex_date, series_version)`. Canonical `factor` is a normalized adjacent event ratio and canonical `cumulative_factor` is the ordered product beginning at 1 before the first event. Provider cumulative values are evidence only and never copied across source boundaries.

3. Use source-complete paths for rebuild. AkShare is the preferred candidate only when a full requested history is present and internally valid. TDX XDXR validates event dates and ratios and can identify missing events. BaoStock remains reference/fallback evidence but cannot win promotion solely because it is present in the legacy table.

4. Add immediate containment to normal A-share writes. Every fetched row is first persisted as an observation. Legacy writes rebase the incoming event ratio onto the previous legacy cumulative factor instead of copying a new provider's raw cumulative value. This preserves current API compatibility while preventing additional basis jumps. The raw provider cumulative remains available in observations.

5. Add a pure normalization and validation service. It handles positive/finite checks, duplicates, source-internal ratio consistency, source transitions, normalized cumulative construction, year-end/latest anchors, and bounded discrepancy samples. The service has no network or database side effects.

6. Add a manual-only `a_share_adjustment_factor_rebuild` task. It supports `dry_run`, `write`, `resume`, checkpoint id, exchanges, instrument ids, date range, chunk size, request interval, and source selection. Network acquisition is sequential by default, checkpointed after each instrument, and never registered as cron.

7. Promotion is configuration controlled. `data_config.adjustment_factor_governance.read_dataset` defaults to `legacy`; accepted values are `legacy` and `canonical`. Canonical reads require a configured `series_version` with a passing quality report. Missing canonical instruments fall back to legacy only when explicitly enabled and the response reports the fallback.

8. Quote responses disclose factor provenance in metadata rather than changing every quote row. Read-only factor endpoints expose observation and canonical datasets with source/version filters for auditability.

9. Every write rebuild targets an immutable staging series derived from the parameter hash. Per-instrument coverage states distinguish complete event paths, confirmed no-event histories, and incomplete histories. Only a full-market staging series that passes all gates is copied to the configured production version together with its coverage states and promotion status in one database transaction.

## Risks / Trade-offs

- [Sina bulk access may block the IP] -> Sequential requests, configurable delay, checkpoint/resume, bounded chunks, and manual-only execution.
- [AkShare history can be incomplete for old/delisted instruments] -> Keep per-instrument coverage states and do not promote incomplete paths automatically.
- [Legacy BaoStock errors remain visible before promotion] -> Contain new writes immediately, expose risk diagnostics, and switch only after canonical coverage gates pass.
- [Event-date differences create false conflicts] -> Reuse trading-session shifted matching and report exact versus shifted agreement separately.
- [A final cumulative match can hide offsetting event errors] -> Require both event-level and cumulative-level gates.
- [Canonical scale changes historical hfq absolute levels] -> Treat qfq continuity and return equivalence as primary compatibility checks; report hfq basis differences explicitly.

## Migration Plan

1. Deploy additive tables, observation writes, legacy rebasing, config defaults, and inspection APIs. Keep reads on `legacy`.
2. Run targeted dry-run/write rebuilds for representative SSE/SZSE/BSE instruments, including known conflicts and long histories.
3. Run checkpointed full-market AkShare observation backfill without changing production reads.
4. Build canonical series version `a_share_event_product_v1` and execute event, cumulative, and adjusted-price quality gates.
5. Enable canonical reads for a small allowlist, then market-wide after coverage and error thresholds pass.
6. Retain legacy and BaoStock observations for rollback. Rollback changes `read_dataset` back to `legacy`; no data deletion is required.

## Open Questions

- An official structured factor source is not yet available. Official announcements validate event semantics but do not directly provide a complete cumulative series.
- BaoStock evidence can be archived or removed only after canonical production stability and retention requirements are agreed.
