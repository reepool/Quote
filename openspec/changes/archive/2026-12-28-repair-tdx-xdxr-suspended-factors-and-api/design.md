## Context

`TdxFactorEngine` currently builds prior-close keys only for dates present in TDX daily bars. TDX omits suspended sessions, so an XDXR event that occurs during suspension is persisted as pending even when `daily_quotes` contains a suspension placeholder with a valid prior close. Local quote semantics also require care: on a normally traded ex-date, `daily_quotes.pre_close` can be the ex-right reference price rather than the preceding raw close.

The historical backfill already fetches raw XDXR events before its optional factor pass and isolates all writes in `adjustment_factors_tdx`. The API has no supported read surface for this audit table.

## Goals / Non-Goals

**Goals:**

- Derive XDXR audit factors for suspended ex-dates using valid local quote evidence.
- Keep existing TDX callers compatible and retain TDX bars as a fallback.
- Expose filterable, paginated XDXR audit rows through a read-only API.
- Reuse the existing audit table and preserve production-factor isolation.

**Non-Goals:**

- Changing production adjustment-factor calculation or `/quotes/daily` adjustment semantics.
- Adding a normalized corporate-action table or broadening TDX category coverage.
- Automatically launching a full-market backfill during deployment.
- Treating normal ex-date `pre_close` as the preceding raw close.

## Decisions

### Resolve local evidence in the database layer

Add one database operation that accepts an instrument and XDXR event dates and returns a date-to-price override map. For each event it uses the same-date `pre_close` only when the local row is a suspension placeholder (`tradestatus != 1`); otherwise it resolves the latest earlier row with `tradestatus=1` and `close>0`.

This keeps quote-field semantics near storage access and lets the backfill load only the evidence it needs. An unconditional same-date lookup was rejected because normal ex-dates can contain an adjusted reference price.

### Make factor-engine overrides optional and dominant

Extend `TdxFactorEngine.compute_factors()` and the TDX source adapter with an optional `pre_close_overrides` mapping. Existing callers need no changes. A valid local override wins; otherwise the engine uses its TDX map.

The TDX map is built for the actual XDXR event dates and uses the latest bar strictly before each date. It no longer creates keys only for dates that happen to have a TDX bar.

### Keep repair inside the existing factor scope

The historical XDXR backfill resolves local overrides after raw-event filtering and passes them only to the optional factor derivation call. Re-running `scopes=dividends,factors` therefore repairs pending rows through existing idempotent audit upserts. No production factor API is called.

### Add a dedicated audit endpoint

Add `GET /api/v1/corporate-actions/xdxr` with optional `instrument_id`, `start_date`, `end_date`, and `validation_result` filters plus bounded `limit` and `offset`. The response includes `audit_only=true`, the dataset name, total count, stable pagination metadata, and all persisted audit fields.

Empty queries return an empty page. Instrument IDs are normalized using the existing API utility. The route performs only a database read.

## Risks / Trade-offs

- [Local quote history is incomplete] -> Fall back to TDX bars and retain the explicit pending state when neither source supplies evidence.
- [Normal ex-date pre-close is misinterpreted] -> Use same-date pre-close only for suspended placeholders; otherwise use the last prior trading close.
- [Large unfiltered API scans] -> Cap page size and use indexed filters/stable ordering.
- [Repair changes audit cumulative factors] -> Limit writes to `adjustment_factors_tdx`, test isolation, and validate the known `000001.SZ` event before broader operation.

## Migration Plan

1. Add focused tests and compatible factor-engine/source parameters.
2. Add local evidence resolution to the existing historical factor stage.
3. Add the audit-table query operation, response models, and route.
4. Run unit/regression tests and OpenSpec strict validation.
5. Re-run the two-instrument historical task, then verify the known pending row and production-table non-interference.

Rollback is code-only: remove the optional override path and endpoint. No schema or data migration is introduced.

## Open Questions

- A future normalized corporate-action API may need announcement, record, payment, and category fields that are not present in the current TDX audit table.
