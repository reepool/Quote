## Why

The full-market CNInfo corporate-action backfill incorrectly classifies meaningful
share-reform and restructuring rows as having no temporal anchor when `ex_date`
is Pandas `NaT`, even though an announcement date and economic terms are present.
CNInfo also does not provide sufficiently complete BSE structured dates for a
reliable daily source, while the combined CNInfo/TDX maintenance currently uses
one exchange list for both providers.

## What Changes

- Fix temporal-anchor evaluation so `NaT` does not hide a valid announcement date.
- Preserve meaningful share-reform and restructuring observations as partial
  CNInfo evidence instead of leaving the instrument indeterminate.
- Classify economically empty placeholder rows explicitly so they do not block
  source coverage while remaining auditable.
- Treat BSE as unsupported by the scheduled CNInfo refresh without deleting
  historical CNInfo observations or copying TDX data into CNInfo rows.
- Split scheduled source routing so CNInfo refreshes SSE/SZSE while TDX can still
  refresh SSE/SZSE/BSE.
- Add a source-neutral effective-date evidence contract for special actions;
  official announcement evidence may resolve the derived effective date without
  overwriting the raw CNInfo `ex_date`.
- Keep canonical factor promotion and production factor reads unchanged.

## Capabilities

### New Capabilities

- `cninfo-corporate-action-coverage-governance`: CNInfo market support, placeholder handling, source isolation, and provider-specific daily routing.
- `cninfo-special-action-effective-date-resolution`: Evidence-driven resolution of effective dates for share reform, restructuring capitalization, and other non-standard actions.

### Modified Capabilities


## Impact

- Affects CNInfo normalization and provider coverage semantics, the combined
  CNInfo/TDX daily maintenance orchestration, scheduler configuration/reporting,
  database models/storage for derived date evidence, and focused unit tests.
- Existing CNInfo and TDX raw tables remain source-isolated and existing BSE
  observations remain available for audit.
- No change to the production `adjustment_factors` read path or automatic
  canonical source selection.
