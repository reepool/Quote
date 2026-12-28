# Implement Broker Excess Capital DCF

## Why

Securities companies are financial institutions and must not be valued through generic non-financial FCFF. The current DCF engine maps them to `broker_excess_capital.v1`, but that profile is still a guardrail. The requirements call for normalized earnings, residual income, and excess-capital logic with explicit capital-market-cycle sensitivity.

## What Changes

- Implement `broker_excess_capital.v1` as a financial-sector equity valuation model.
- Use normalized earnings/residual income to value the operating franchise.
- Add excess-capital adjustment when net capital is above a configured target capital ratio.
- Return implied P/B, normalized ROE, market-cycle diagnostics, and sensitivity to normalized ROE/cost of equity.
- Keep insurance and other financial profiles fail-closed.

## Impact

Broker DCF requests with sufficient local facts will become calculable. Missing net income, equity, shares outstanding, or net capital will still fail closed. The model will flag missing capital-market-cycle inputs rather than silently extrapolating peak-cycle earnings.
