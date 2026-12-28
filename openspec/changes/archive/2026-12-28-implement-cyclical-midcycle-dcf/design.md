# Design

## Boundary

This change implements only `cyclical_fcff_midcycle.v1`. It does not implement real-estate NAV, insurance embedded value, asset-light SaaS normalization, or holding-company SOTP.

## Model

The model reuses the existing FCFF projection mechanics but replaces the latest operating margin with a normalized mid-cycle margin:

```text
reported_margin = operating_profit / revenue
normalized_margin = clamp(configured_midcycle_margin or reported_margin adjusted toward cap/floor)
midcycle_fcff = revenue * normalized_margin * (1 - tax_rate)
               + depreciation
               - capital_expenditure
               - change_in_working_capital
```

The first implementation is intentionally conservative:

- If `midcycle_operating_margin` is provided by API override or configuration, use it directly.
- Otherwise clamp reported margin between configured floor and cap.
- If a `commodity_price_assumption` or `cycle_index_level` is available, preserve it in diagnostics but do not attempt a black-box regression.
- If cycle inputs are missing, return a warning rather than pretending full production confidence.

## Inputs

Required:

- `revenue`
- `operating_profit`
- `capital_expenditure`

Optional:

- `commodity_price_assumption`
- `cycle_index_level`
- `midcycle_operating_margin`
- `depreciation_and_amortization`
- `change_in_working_capital`
- `shares_outstanding`
- net debt bridge fields

## Outputs

The response keeps non-financial FCFF output shape and adds `cyclical_model_diagnostics`:

- `reported_operating_margin`
- `normalized_operating_margin`
- `normalization_source`
- `midcycle_margin_floor`
- `midcycle_margin_cap`
- `cycle_inputs`
- `missing_cycle_inputs`

## Guardrails

- Missing required fields fail closed in production mode.
- Normalized margin must not silently exceed the configured cap.
- Commodity/cycle data gaps are warnings, not fabricated assumptions.
- Financial sector hard constraints continue to override cyclical industry text.
