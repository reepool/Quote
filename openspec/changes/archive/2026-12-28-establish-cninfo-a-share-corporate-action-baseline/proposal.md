## Why

The current A-share adjustment-factor workflow lacks a source-neutral official corporate-action baseline, so TDX, BaoStock, Sina, and Eastmoney disagreements cannot be resolved at the underlying dividend, bonus-share, capitalization, and rights-issue event level. CNInfo provides viable official structured dividend and allotment endpoints plus announcement metadata, but its incomplete early-history and BSE responses must be governed explicitly rather than treated as confirmed no-event histories.

## What Changes

- Add an isolated CNInfo corporate-action observation store for normalized dividend and allotment records, raw payloads, source event keys, and ingestion lineage.
- Add per-instrument coverage states that distinguish complete structured responses, confirmed empty responses, degraded/indeterminate responses, and histories requiring announcement recovery.
- Add a rate-limited CNInfo adapter using the existing AkShare CNInfo wrappers as transport adapters while preserving `cninfo` as the upstream source identity.
- Add a checkpointed, manual-only scheduler task with dry-run, targeted-instrument, resume, and write modes.
- Add a read-only API for inspecting official observations and coverage without changing the production `adjustment_factors` read path.
- Keep TDX XDXR, legacy BaoStock factors, and canonical factor promotion isolated from this ingestion phase.

## Capabilities

### New Capabilities
- `a-share-official-corporate-actions`: Official-first CNInfo dividend and allotment ingestion, coverage governance, inspection, and safe manual backfill.

### Modified Capabilities

None.

## Impact

- Adds additive SQLite tables and indexes in `data/quotes.db`; existing factor tables and APIs remain compatible.
- Adds a CNInfo corporate-action provider module, database operations, DataManager orchestration, scheduler configuration/task/reporting, and a read-only API route.
- Uses the existing AkShare dependency only as a CNInfo HTTP adapter and introduces no new package dependency.
- Full-market execution remains manual and rate-limited; no automatic production factor promotion is introduced.
