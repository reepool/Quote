## 1. Audit And Policy Shape

- [x] 1.1 Inventory all historical repair/backfill paths that resolve instruments through `get_active_instruments()` or `detect_data_gaps()`, including `find_gap_and_repair`, monthly integrity checks, `fill_data_gaps()`, and `daily_data_backfill_range`.
- [x] 1.2 Define repair-universe modes for current-style repair, historical backfill, dry-run, and explicit lifecycle-filter override.
- [x] 1.3 Map local lifecycle fields and index governance states into normalized skip reasons and lifecycle boundaries.

## 2. Shared Repair Universe Filtering

- [x] 2.1 Implement a shared DataManager-level repair universe filter that returns eligible instruments plus structured skip diagnostics.
- [x] 2.2 Add lifecycle date clipping for `listed_date`, `delisted_date`, and index lifecycle end/effective dates.
- [x] 2.3 Add validation for lifecycle-filter override so broad unbounded override runs fail before source requests.
- [x] 2.4 Re-check lifecycle eligibility in `_fill_single_gap()` so stale gap records cannot bypass the filter.

## 3. Gap Detection And Repair Integration

- [x] 3.1 Update `detect_data_gaps()` to use the shared repair universe filter and expose diagnostics to callers.
- [x] 3.2 Update `find_gap_and_repair` to remove lifecycle-ineligible gaps before source repair and report lifecycle skips separately from skip-list skips.
- [x] 3.3 Update monthly data integrity checks to use lifecycle-aware gap detection and avoid counting post-lifecycle dates as ordinary quote gaps.
- [x] 3.4 Update `fill_data_gaps()` and related script entry points to honor the same filter, dry-run diagnostics, and override validation.

## 4. Range Backfill Integration

- [x] 4.1 Update `update_daily_data_range()` to filter and clip instruments before per-instrument source fetches.
- [x] 4.2 Preserve historical-backfill isolation so range backfill does not force upstream current master refresh by default.
- [x] 4.3 Add explicit current-master refresh parameters for operator-directed repair runs and surface that decision in results.

## 5. Reporting And Configuration

- [x] 5.1 Add structured result fields for skipped instrument count, skipped gap segment count, reason distribution, and bounded samples.
- [x] 5.2 Update scheduler and Telegram report rendering so lifecycle skips are visible but concise.
- [x] 5.3 Add scheduler/data configuration for repair universe filtering, dry-run behavior, sample limits, and override policy.
- [x] 5.4 Update config templates and operator documentation for historical repair universe governance.

## 6. Tests And Validation

- [x] 6.1 Add unit tests for repair universe filtering, lifecycle date clipping, and override validation.
- [x] 6.2 Add regression tests proving stopped index samples are skipped before `source_factory.get_daily_data()` is called.
- [x] 6.3 Add scheduler tests for `find_gap_and_repair`, monthly integrity, and range backfill diagnostics.
- [x] 6.4 Add tests proving active lifecycle-eligible instruments still flow through normal source routing.
- [x] 6.5 Run focused pytest suites for DataManager gap/backfill behavior, scheduler reporting, and master governance orchestration.
- [x] 6.6 Run `openspec validate --changes` and reconcile any spec or task issues before implementation closeout.
