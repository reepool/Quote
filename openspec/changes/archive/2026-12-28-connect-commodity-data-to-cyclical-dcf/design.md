## Overview

The implementation connects the already-local futures market-data layer to cyclical DCF without introducing remote calls in valuation code. DCF resolves commodity exposure from `futures_exposure_mappings`, loads local `futures_cycle_diagnostics`, selects an auditable diagnostic row, and passes the compact context to the professional DCF engine.

## Decisions

- Mapping priority is deterministic: `instrument` scope first, then industry scopes derived from the local industry membership (`sw_l3`, `sw_l2`, `sw_l1`, and normalized industry names).
- DCF will not create or guess mappings at runtime. If no mapping is available, the response remains calculable only from financial facts and reports commodity-cycle input gaps.
- The first implementation uses revenue-side and cost-side series diagnostics; spread values are surfaced when configured but absence of spreads is not a hard blocker.
- Cycle-aware margin normalization only applies when an explicit `midcycle_operating_margin` is not supplied. Explicit analyst assumptions retain priority.
- The cycle context is advisory and auditable: it may adjust a reported margin toward the mid-cycle band, but it must expose the selected series, diagnostic window, cycle state, price percentile, and warnings.

## Data Flow

1. `get_research_dcf_valuation()` loads financial inputs and instrument metadata as before.
2. `_get_dcf_futures_cycle_context()` requests local mappings for the instrument.
3. If instrument mappings are absent, it queries local industry membership and tries industry mapping keys.
4. For mapped series, local `futures_cycle_diagnostics` rows are loaded; no provider or remote fetch is invoked.
5. The selected diagnostic contributes `commodity_price_assumption`, `cycle_index_level`, and `futures_cycle_context`.
6. `cyclical_fcff_midcycle.v1` records the context and applies cycle-aware margin normalization when appropriate.

## Risks

- Industry mappings are a governed approximation; company-specific byproduct, procurement, hedging, and integrated operations can materially change exposure.
- Commodity price cycles do not map one-to-one to corporate margins. The first version applies conservative adjustments and records warnings rather than using black-box price-to-margin regression.
- Local `futures_exposure_mappings` is currently empty in the observed database, so production usefulness depends on a separate governed mapping rollout.

## Validation

- Unit tests cover industry fallback mapping and no-remote local data behavior.
- Unit tests cover high-cycle and low-cycle margin normalization semantics.
- OpenSpec validation must pass for the new change.
