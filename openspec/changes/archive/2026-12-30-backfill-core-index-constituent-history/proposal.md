## Why

The backtest API already has point-in-time index composition storage and reads, but production contains no historical constituent snapshots. Strategies using current constituents would therefore have survivorship bias, while ungoverned BaoStock bulk calls would also compete with existing daily jobs for a newly limited request quota.

## What Changes

- Add a governed, resumable historical constituent backfill for `000300.SH`, `000905.SH`, and `000016.SH` using BaoStock's date-specific constituent queries.
- Extend the existing `a_share_daily_data_historical_backfill` workflow with a bounded `index_composition` stage instead of creating a competing scheduler or BaoStock session.
- Reuse the project BaoStock quota counter and session lock, reserve daily capacity for existing jobs, and report request estimates before any network access.
- Normalize BaoStock member codes, store immutable membership-only snapshots, derive non-overlapping validity intervals, and make repeated executions idempotent.
- Preserve honest point-in-time semantics: the source observation date is historical, while `available_at` records the actual backfill acquisition time unless source publication evidence exists.
- Expose membership completeness separately from weight completeness. Historical weights remain explicitly `deferred`; current weights or synthetic equal weights are never written as historical facts.
- Probe Zhongzheng 1000 source capability separately and leave it unavailable unless a date-specific, reproducible historical source is proven.
- Add dry-run, temporary-database, API, point-in-time, quota, checkpoint, and production rollout verification.

## Capabilities

### New Capabilities

- `core-index-constituent-history-backfill`: Governed acquisition, normalization, persistence, validity derivation, readiness, and operational rollout of core A-share index membership history.

### Modified Capabilities


## Impact

- Affected code: BaoStock source adapter, quote-domain backtest storage/maintenance, A-share historical backfill scheduler stage, reports, configuration, and tests.
- Affected data: additive writes to `index_composition_snapshots`, `index_composition_members`, and `index_composition_validity_revisions` in `quotes.db`; no rewrite of existing quote or index-master tables.
- Affected API: existing `/api/v1/indices/{instrument_id}/constituents` response gains honest membership/weight readiness metadata without removing current fields.
- Operations: production writes require a database backup, quota headroom, bounded chunks, and resumable checkpoints. Historical weight coverage and unproven index families remain unavailable.
