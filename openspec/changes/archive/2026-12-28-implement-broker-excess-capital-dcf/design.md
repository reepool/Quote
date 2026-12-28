# Design

## Model Boundary

This change implements only `broker_excess_capital.v1`. It does not implement insurance embedded value or bank-specific extensions.

## Formula

The model values broker equity directly:

```text
normalized_roe = min(reported_or_derived_roe, broker_normalized_roe_cap)
normalized_net_income = equity * normalized_roe
residual_income = normalized_net_income - cost_of_equity * equity
equity_value = equity + PV(residual income) + PV(terminal residual income) + excess_capital
```

Excess capital is a bounded adjustment:

```text
required_net_capital = equity * target_net_capital_to_equity
excess_capital = max(net_capital - required_net_capital, 0)
```

## Inputs

Required production inputs:

- `net_income`
- `equity`
- `net_capital`
- `shares_outstanding`

Optional inputs:

- `roe`
- `brokerage_revenue`
- `investment_income`
- `market_turnover`
- `index_level`
- `leverage_ratio`

## Guardrails

- Missing required inputs fail closed.
- ROE may be derived from `net_income / equity`.
- Reported ROE above the configured cap is normalized downward with a warning.
- Missing market-cycle inputs produce warnings because broker earnings are highly cyclical.
- `enterprise_value` remains null because the model values financial-sector equity directly.
