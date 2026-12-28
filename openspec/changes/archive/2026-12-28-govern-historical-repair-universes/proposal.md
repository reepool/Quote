## Why

Historical repair and backfill jobs still build target universes from local `active` instruments without applying the lifecycle boundaries produced by stock, index, or market-specific master governance. The 2026-06-14 `find_gap_and_repair` run showed this wastes source calls on stopped A-share indexes, can dominate runtime, and can leave the task unfinished after service restart.

## What Changes

- Add a shared historical/repair universe governance capability that filters local repair targets using existing master state without forcing current upstream master refresh by default.
- Apply the filter before gap detection, gap repair, monthly integrity checks, and range quote backfills resolve or iterate instruments.
- Treat lifecycle-ineligible instruments as structured skips rather than source failures:
  - inactive or non-tradable instruments
  - confirmed delisted stocks
  - A-share indexes marked `calculation_terminated`, `inactive`, or stale-no-quote under index governance policy
  - instruments whose lifecycle date places the requested repair window outside valid history
- Preserve valid historical research behavior:
  - do not delete historical quotes
  - do not forward-fill stopped indexes
  - do not run current master refresh for historical backfill unless explicitly requested
  - allow operator overrides for bounded forensic repair
- Add reporting counters and samples for governance-skipped repair targets so operators can distinguish lifecycle skips from source outages.
- Audit other history/repair paths that use `get_active_instruments()` or `detect_data_gaps()` and migrate them to the shared filter.

## Capabilities

### New Capabilities

- `historical-repair-universe-governance`: Covers local master-state filtering, lifecycle date clipping, structured skip diagnostics, and operator override policy for historical backfill, data-gap detection, and repair workflows.

### Modified Capabilities

- `scheduler`: Requires composite gap repair, monthly data integrity, and range backfill tasks to apply the shared historical/repair universe filter and report lifecycle skips.
- `master-governance-orchestration`: Clarifies that historical jobs skip upstream current-master refresh by default but still use existing local governance state to constrain repair universes.

## Impact

- Affected code:
  - `data_manager.py`
  - `scheduler/tasks.py`
  - `database/operations.py`
  - `utils/report/engine.py`
  - Telegram task/report formatters
  - scripts that call data-gap or range-backfill services
- Affected configuration:
  - `config/03_data.json`
  - `config/05_scheduler.json`
  - config templates and operator docs for repair universe policy and override flags
- Affected storage:
  - no destructive migration
  - may add or reuse local metadata/report fields for skipped lifecycle targets
- Affected validation:
  - unit tests for local governance filtering, index lifecycle skip behavior, date clipping, and override policy
  - scheduler tests for `find_gap_and_repair`, monthly integrity, and range backfill reports
  - regression test using stopped index samples such as `005061.SZ`, `005062.SZ`, `005074.SZ`, `005075.SZ`, `005082.SZ`, and `005084.SZ`
