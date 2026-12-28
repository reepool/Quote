## Why

Commodity futures historical prices and cycle diagnostics are now available locally, but cyclical DCF still depends on a company-level exposure mapping before it can consume those inputs. This leaves resource and commodity-cycle companies with usable futures data but no automatic DCF linkage.

## What Changes

- Add local-first commodity exposure resolution for cyclical DCF: instrument mappings remain highest priority, with industry mappings as a governed fallback.
- Feed selected futures cycle diagnostics into `cyclical_fcff_midcycle.v1` assumptions and diagnostics, including price, percentile, mid-cycle candidate, direction, confidence, and source policy.
- Use futures cycle state to refine mid-cycle operating margin normalization when no explicit mid-cycle margin is supplied.
- Return structured warnings/input gaps when mappings, diagnostics, or spread data are unavailable; do not fetch remote commodity data during valuation.
- Add unit coverage for the mapping fallback and financial meaning of cycle-aware margin normalization.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `professional-dcf-engine`: Cyclical DCF must consume local commodity futures diagnostics through governed exposure mappings and expose commodity-cycle diagnostics.
- `futures-market-data`: Futures exposure mappings must support instrument and industry scopes suitable for DCF consumption.

## Impact

- Affected code: `data_manager.py`, `research/professional_dcf.py`, unit tests.
- Affected data: reads existing `data/futures.db` tables; no production data rewrite is required for this change.
- API impact: existing DCF response fields remain compatible; `cyclical_model_diagnostics` gains additional commodity-cycle diagnostics and warnings.
