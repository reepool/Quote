## Why

Historical gap repair currently relies on a conservative 7-day heuristic to infer that a delisted A-share index has no quote on or after its terminal lifecycle date. This solved noisy reports, but the decision belongs in formal index lifecycle metadata so gap detection and repair can remain source-driven instead of heuristic-driven.

## What Changes

- Add governed `last_quote_date` lifecycle evidence for A-share indexes and make repair/backfill lifecycle filtering consume it before applying any local stale/no-quote fallback.
- Extend A-share index master governance so it can derive, persist, report, and validate terminal quote boundaries from official index metadata and local quote evidence.
- Replace the current 7-day delisted-index heuristic in gap repair with a metadata-first rule, keeping a degraded fallback only when explicit metadata is unavailable and clearly reporting that fallback.
- Add diagnostics and tests proving that delisted-index terminal no-trade days are skipped because of lifecycle metadata, not because of hard-coded instrument IDs or ad hoc source failures.
- No breaking API changes are expected; existing historical quote data remains preserved.

## Capabilities

### New Capabilities

### Modified Capabilities
- `instrument-master-governance`: formalize A-share index terminal quote lifecycle metadata and require gap repair to use it for lifecycle-window decisions.

## Impact

- Affected code: A-share index governance policy, index lifecycle evidence storage/read paths, `DataManager.filter_repair_universe()`, `_is_gap_lifecycle_eligible()`, `_resolve_repair_window_for_instrument()`, and gap repair reporting.
- Affected data: local index lifecycle evidence gains an explicit governed `last_quote_date` or equivalent terminal quote boundary field; historical quote rows are not deleted or rewritten.
- Affected operations: weekly `find_gap_and_repair` should report metadata-backed lifecycle skips for delisted indexes, and fallback heuristic usage should be visible as degraded governance.
- Tests/docs: add focused unit tests for metadata-backed terminal quote filtering and update development/operator docs for index lifecycle governance semantics.
