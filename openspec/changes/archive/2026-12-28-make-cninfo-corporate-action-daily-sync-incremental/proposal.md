## Why

The scheduled CNInfo corporate-action job currently scans every active stock and rebuilds and reconciles every historical factor path each day. This makes a successful source refresh take hours and permanently reports `partial` because historical governance backlog and unsupported BSE CNInfo coverage are mixed into the daily operational result.

## What Changes

- Keep `a_share_cninfo_corporate_action_daily_sync` as the compatible scheduler entry point, but make it announcement- and change-driven.
- Discover CNInfo refresh candidates from the shared announcement cursor, recent or upcoming stored event dates, latest failed source attempts, explicit operator targets, and a bounded rotating safety sample.
- Continue the fast full-active-universe TDX XDXR refresh, while reporting the instruments with events in the rolling window as affected candidates.
- Rebuild independent factor paths and reconciliation only for instruments affected by the current run; skip factor work when nothing changed.
- Separate daily operational status from historical data-readiness status and report the real nested source, change, factor, and reconciliation counts.
- Treat BSE as intentionally unsupported by CNInfo and do not fail CNInfo endpoint-completeness gates for BSE instruments.
- Keep full-history backfill, full-market factor rebuild, historical reconciliation, and production promotion as explicit manual operations.

## Capabilities

### New Capabilities
- `a-share-corporate-action-incremental-maintenance`: Candidate discovery, changed-instrument propagation, targeted factor rebuilding, status separation, and bounded safety recovery for the daily company-action workflow.

### Modified Capabilities
- `scheduler`: The existing automatic CNInfo corporate-action task changes from full-universe historical recomputation to bounded incremental maintenance while preserving its task name and production isolation.

## Impact

- `data_manager.py`: candidate discovery, affected-instrument propagation, targeted rebuild orchestration, CNInfo-supported-exchange completeness, and structured result fields.
- `scheduler/tasks.py`: daily report formatting and runtime parameters.
- `config/05_scheduler.json`: incremental discovery and safety-sweep defaults; no production-factor promotion.
- Unit tests for candidate selection, no-change skips, targeted rebuilds, BSE handling, status separation, and reporting.
- Existing manual historical commands and production factor reads remain unchanged.
