## Why

TDX XDXR factor derivation currently treats a suspended ex-date as missing quote evidence because TDX daily bars omit suspension placeholders, even when the local daily quote table contains a valid `pre_close`. This leaves computable audit rows pending and there is no supported read-only API for operators to inspect the raw event, derivation evidence, or validation state.

## What Changes

- Resolve XDXR prior-close evidence from local daily quotes first, including suspended ex-date placeholders, then from the last valid local trading close, and finally from TDX bars.
- Make the TDX fallback map resolve the latest bar before each XDXR event date instead of requiring a bar on the event date.
- Re-derive pending TDX audit factors without writing to the production `adjustment_factors` table.
- Add a paginated, filterable, read-only API for `adjustment_factors_tdx` rows with an explicit audit-only marker.
- Add focused regression tests for suspended ex-dates, fallback behavior, API filtering, and production-table isolation.

## Capabilities

### New Capabilities

- `tdx-xdxr-audit-access`: Defines prior-close evidence resolution for TDX XDXR audit factors and read-only access to persisted XDXR audit events.

### Modified Capabilities

- None.

## Impact

- Affected code: `data_sources/tdx_factor_engine.py`, historical backfill/factor orchestration, `database/operations.py`, API routes and response models.
- Affected storage: reuse `adjustment_factors_tdx`; no schema migration and no new table.
- Compatibility: existing factor-engine callers remain valid; production `adjustment_factors` writes and current Scheduler behavior are unchanged.
- Validation: unit/API tests plus a targeted `000001.SZ` re-derivation confirming the 2007-06-18 event uses `pre_close=28.69` and derives a factor near `1.1`.
