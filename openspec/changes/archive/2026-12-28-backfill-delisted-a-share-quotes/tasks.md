## 1. Discovery And Coverage Audit

- [x] 1.1 Add a database/data-manager helper that lists delisted A-share stock quote backfill candidates with exchange, instrument id, symbol, name, listed date, delisted date, local quote count, first quote date, and last quote date.
- [x] 1.2 Add filters for exchange, delisted year/date range, instrument ids, already-covered inclusion, and per-run limit.
- [x] 1.3 Add a coverage summary grouped by delisted year with total, covered, uncovered, first quote date, and last quote date.
- [x] 1.4 Add tests for target discovery, lifecycle-boundary exclusions, already-covered classification, and grouped coverage reporting.

## 2. Backfill Execution

- [x] 2.1 Add a delisted A-share quote backfill service that fetches each selected instrument from `listed_date` through `delisted_date`.
- [x] 2.2 Persist returned rows through the existing `save_daily_quotes()` path and keep reruns idempotent.
- [x] 2.3 Track already-covered, saved rows, source-empty, failed, timeout, and skipped-lifecycle counters per run.
- [x] 2.4 Add per-instrument timeout, optional fail-fast, progress logging, and bounded sample reporting.
- [x] 2.5 Add tests for lifecycle-clipped fetch windows, source-empty reporting, failure continuation, timeout handling, and idempotent save behavior.

## 3. Operator Task Surface

- [x] 3.1 Add an operator-triggered scheduler task for delisted A-share quote backfill with dry-run default support and no recurring cron registration.
- [x] 3.2 Add a CLI or task-manager command surface that accepts dry-run, exchange, delisted-year/date filters, instrument ids, limit, and timeout parameters.
- [x] 3.3 Add concise report formatting for dry-run and live runs, including remaining uncovered samples.
- [x] 3.4 Update operator documentation with the recommended dry-run-first and bounded-batch workflow.

## 4. Live Validation And Rollout

- [x] 4.1 Run a live dry-run against `data/quotes.db` and record the 1999-2024 uncovered target count.
- [x] 4.2 Run a small live sample batch against known missing delisted stocks and verify rows are saved only within lifecycle windows.
- [x] 4.3 Re-run coverage validation after the sample batch and document any source-empty or failed examples.
- [x] 4.4 Run focused unit tests, `py_compile`, and `openspec validate --change backfill-delisted-a-share-quotes`.

Live rollout note, 2026-07-13: executed the full 1999-2024 delisted A-share backfill against `data/quotes.db`; processed 288 instruments, saved 1,017,298 rows, with 0 failures, 0 timeouts, and 3 source-empty instruments (`000508.SZ`, `000022.SZ`, `000043.SZ`). Independent SQL validation showed 285/288 instruments now have `daily_quotes` rows.

Follow-up note, 2026-07-13: probed the Tencent historical endpoint through AkShare `stock_zh_a_hist_tx` and filled the remaining three source-empty instruments. Upserted 12,726 rows: `000508.SZ` 952 rows from 1993-04-30 through 1997-02-28, `000022.SZ` 5,872 rows from 1993-05-05 through 2018-12-20, and `000043.SZ` 5,902 rows from 1994-09-28 through 2019-12-13. A follow-up SQL validation found no 1999-2024 delisted A-share instruments with zero `daily_quotes` rows.
