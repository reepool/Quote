## Why

A-share historical repair is currently split across legacy full-download, range backfill, gap repair, production-factor backfill, and TDX/XDXR audit paths, so operators cannot run or resume one governed end-to-end workflow. The current split also excludes inactive stocks in some paths, allows quote repair to continue after calendar failures, and can discard historical cash-dividend events when a prior close is unavailable.

## What Changes

- Add one Scheduler-managed, `manual_only` A-share historical backfill task that can orchestrate master readiness, trading-calendar readiness, daily quotes, TDX/XDXR corporate actions, and adjustment-factor validation by explicit scope.
- Default the new task to `dry_run=true`; preserve all existing daily-update, legacy `/backfill`, gap-repair, and factor-production task behavior.
- Resolve the historical repair universe from local master data including inactive and delisted stocks, then clip each instrument to its listed/delisted lifecycle before provider calls.
- Treat trading-calendar range readiness as a hard gate for quote backfill while reporting master, calendar, quote, dividend, and factor stages separately.
- Add parameter-bound checkpoints and resumable per-stage/per-instrument progress so a long historical run does not restart the full market after interruption.
- Backfill raw TDX XDXR events non-destructively into `adjustment_factors_tdx`, including events whose prior close is unavailable; mark such rows pending instead of dropping the dividend event.
- Derive or validate TDX factors only when required quote evidence exists, without writing TDX audit data into the production `adjustment_factors` table.
- Normalize Scheduler runtime date/list/boolean parameters and task result status for the new manual workflow.
- Add structured coverage, skip, empty-source, timeout, failure, and pending-factor reporting with bounded samples.

## Capabilities

### New Capabilities

- `a-share-historical-backfill`: Defines the governed, scoped, dry-run-first, resumable A-share history workflow across master data, trading calendars, quotes, corporate actions, and factors.
- `a-share-corporate-action-history`: Defines non-destructive historical TDX/XDXR event persistence and deferred factor derivation when prior-close evidence is unavailable.

### Modified Capabilities

- `scheduler`: Adds the manual A-share historical backfill task contract, typed runtime parameters, standardized task-result semantics, and operator-visible stage reporting.

## Impact

- Affected code:
  - `scheduler/tasks.py`
  - `scheduler/scheduler.py` and task-manager runtime parameter handling where needed
  - `data_manager.py`
  - `database/operations.py`
  - `data_sources/tdx_source.py` and/or `data_sources/tdx_factor_engine.py`
  - Scheduler and Telegram report formatters
- Affected configuration:
  - `config/05_scheduler.json`
  - scheduler configuration templates/examples
- Affected storage:
  - reuse the existing `adjustment_factors_tdx` unique key and raw XDXR fields
  - no destructive schema migration and no writes from TDX audit data into `adjustment_factors`
  - add parameter-bound checkpoint artifacts under the existing data/runtime area
- Compatibility:
  - existing scheduled jobs and commands keep their current entry points and defaults
  - the new task is not registered with a cron trigger
  - production writes require an explicit non-dry-run invocation
- Validation:
  - unit tests for parameter normalization, stage gates, lifecycle universe selection, checkpoints, raw-event persistence, and deferred factors
  - regression tests for existing daily update, range backfill, factor backfill, and dependency execution
