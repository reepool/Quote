## Context

The restored `quotes.db` now has broad active-stock history, but local evidence shows A-share stocks with `delisted_date` from 1999 through 2024 still have no `daily_quotes` rows. The existing historical repair-universe implementation can include inactive and delisted instruments and clip windows to lifecycle dates, but the operator-facing `/backfill` path is broad and does not expose `instrument_ids`, delisted-year filters, or a delisted-only target report.

The fix should use the existing quote source routing and `daily_quotes` upsert path. It should not invent lifecycle dates, mutate instrument status, or make normal daily update scan historical delisted stocks.

## Goals / Non-Goals

**Goals:**
- Provide a dedicated, bounded workflow for delisted A-share stock historical quote backfill.
- Select only local A-share stock rows with reliable `listed_date` and `delisted_date` boundaries.
- Clip every fetch to `listed_date..delisted_date`.
- Support dry-run and batch controls before network/source calls.
- Report coverage before and after execution so operators can prove whether 1999-2024 delisted stocks were repaired.
- Reuse existing quote source routing and `save_daily_quotes()` semantics.

**Non-Goals:**
- Do not change normal daily quote update target selection.
- Do not refresh current A-share master data by default during the delisted backfill.
- Do not fabricate missing lifecycle boundaries from quote availability.
- Do not delete or rewrite existing quote rows.
- Do not promise that every upstream source can return every old delisted instrument; source-empty and failures must remain visible.

## Decisions

### Add a delisted-only discovery helper

Add a database/data-manager helper that selects target instruments from local `instruments` with:
- `type='stock'`
- exchange in `SSE`, `SZSE`, or `BSE`
- non-null `listed_date` and `delisted_date`
- `delisted_date` inside optional operator-specified year/date filters
- missing or incomplete local daily quote coverage according to local `daily_quotes`

Alternative considered: use the existing all-instrument range backfill with `repair_universe_limit`. Rejected because it is order-dependent, still scans active instruments, and does not provide a delisted coverage report.

### Execute through a bounded backfill service

Add a service/task that loops over selected targets and fetches each instrument from `listed_date` through `delisted_date`, with optional `limit`, `instrument_ids`, per-instrument timeout, and progress logging. Returned rows are saved through the existing `db_ops.save_daily_quotes()` upsert.

Alternative considered: run one large `daily_data_backfill_range(1990, 2024)` job. Rejected because it would expand into the whole A-share universe and put unnecessary pressure on free data sources.

### Treat coverage reporting as part of done

The workflow should compute target counts, quote row counts, first/last quote dates, fully covered instruments, source-empty instruments, failures, and remaining uncovered samples. It should support a dry-run that only reports the selected target set and local coverage.

Alternative considered: rely on raw task logs. Rejected because this incident requires precise before/after proof by delisted year and instrument sample.

### Keep source limitations explicit

The implementation should distinguish:
- saved rows
- already-covered instruments
- source returned empty
- source failed or timed out
- skipped due to missing lifecycle boundary

This avoids presenting upstream source gaps as successful repair.

## Risks / Trade-offs

- Very old delisted symbols may be unavailable from the configured daily quote sources -> report source-empty and failure counts instead of hiding them.
- Free sources may rate-limit long runs -> provide `limit`, exchange/year filters, timeouts, and resumable idempotent upserts.
- Calendar coverage for very old dates may differ by exchange -> fetch by listed/delisted calendar range and rely on returned quote rows; do not synthesize missing quote dates.
- Some delisting dates may not equal final trading dates -> use the official/local lifecycle boundary as an upper bound and verify actual last quote date separately in the report.

## Migration Plan

1. Add local target discovery and coverage summary helpers.
2. Add the delisted backfill service/task with dry-run and bounded execution controls.
3. Add operator-facing report formatting or a script entry point.
4. Add tests for target selection, window clipping, dry-run reporting, and source-empty/failure accounting.
5. Run a dry-run on the live database and record the 1999-2024 target count before any live fetch.
6. Execute live backfill in bounded batches and re-run coverage validation until remaining uncovered instruments are explained.

Rollback is data-safe because the workflow only upserts daily quote rows. If a batch is interrupted, rerun the same filters; duplicate rows should be ignored or updated by the existing quote primary key.
