## Why

After restoring the main quote history, active and recently delisted stocks recovered normal depth, but A-share stocks delisted from 1999 through 2024 still have zero local `daily_quotes` coverage. This leaves backtests with survivorship bias whenever historical universes include delisted stocks.

## What Changes

- Add a dedicated delisted A-share quote backfill workflow that targets locally known delisted stocks with missing quote history, rather than using broad all-market `/backfill`.
- Select targets from `instruments` using official/local lifecycle fields (`listed_date`, `delisted_date`, exchange, type, status) and local quote coverage evidence.
- For each target, backfill only the valid historical window from `listed_date` through `delisted_date`, using the existing daily quote source routing and upsert path.
- Provide dry-run and bounded execution controls: exchange filters, delisted-year filters, instrument-id filters, per-run limits, per-instrument timeouts, and progress reporting.
- Produce an operator-facing coverage report before and after execution, including rows added, instruments fully covered, still-missing instruments, source-empty counts, failures, and representative samples.
- Add tests that prove historical delisted stocks are selected and clipped correctly without expanding into active-stock or post-delisting windows.

## Capabilities

### New Capabilities

- `delisted-a-share-quote-backfill`: Covers targeted discovery, execution, and validation of historical quote backfills for delisted A-share stocks.

### Modified Capabilities

- `scheduler`: Adds an operator-triggered delisted A-share historical backfill task surface and structured result contract.

## Impact

- Affected code:
  - `data_manager.py`
  - `database/operations.py`
  - `scheduler/tasks.py`
  - optional script or task-manager command for operator execution
  - tests for target selection, lifecycle clipping, and reporting
- Affected storage:
  - writes only to existing `daily_quotes` through the existing upsert path
  - does not modify lifecycle fields, delete data, or create a new quote table
- Affected operations:
  - new dry-run-first workflow for the 1999-2024 delisted-stock gap
  - long-running live backfill should be run in bounded batches because free sources can be slow, empty, or rate-limited
