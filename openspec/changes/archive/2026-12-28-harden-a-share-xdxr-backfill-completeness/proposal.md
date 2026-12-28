## Why

The first full-market XDXR backfill completed every provider chunk but still reported `success` while seven inactive stocks were excluded by missing lifecycle boundaries and 273 events could not derive factors because historical prior-close evidence was absent. The workflow needs an explicit completeness contract so operational completion cannot be confused with complete historical coverage.

## What Changes

- Admit inactive/delisted A-share stocks with a missing `delisted_date` when a bounded local last-quote date is available, and report that lifecycle boundary as degraded evidence instead of silently excluding the stock.
- Add an opt-in pending-factor quote repair pass that reuses the existing delisted A-share historical quote backfill and then re-derives TDX factors.
- Reconcile persisted TDX XDXR event dates against independent BaoStock/AkShare production factor dates and report reference-only and TDX-only events with bounded samples.
- Add a completeness stage and quality gates: pending factors, unresolved lifecycle exclusions, degraded lifecycle fallbacks, provider errors/timeouts, and reference-only events prevent the task from reporting full success.
- Expand checkpoint and Telegram results with lifecycle, pending-factor, provider-empty, repair, and reconciliation diagnostics while preserving existing daily jobs and production factor routing.

## Capabilities

### New Capabilities
- `a-share-corporate-action-completeness`: Defines XDXR coverage, pending-factor repair, independent reference reconciliation, and completeness status semantics.

### Modified Capabilities
- `instrument-master-governance`: Allows a clearly marked local last-quote fallback for inactive A-share stocks whose terminal master boundary is missing.
- `scheduler`: Requires the manual A-share historical backfill to expose completeness diagnostics and return `partial` when business coverage is incomplete.

## Impact

- Affected code: `data_manager.py`, `scheduler/tasks.py`, `utils/a_share_historical_backfill.py`, repair-universe configuration, and focused unit tests.
- Data impact: no schema migration and no writes to production factors from TDX; optional quote repair only uses existing idempotent `daily_quotes` upserts.
- Runtime impact: existing behavior is unchanged unless the manual historical backfill is invoked; the additional reconciliation is local database work, and network quote repair remains opt-in.
