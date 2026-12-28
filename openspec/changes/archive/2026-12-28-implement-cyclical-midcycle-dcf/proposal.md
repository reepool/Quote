# Implement Cyclical Mid-Cycle DCF

## Why

The professional DCF requirements state that cyclical industries must not extrapolate peak-cycle profits through the generic non-financial FCFF model. The current engine detects cyclical profiles but leaves `cyclical_fcff_midcycle.v1` as a guardrail, so resource, commodity, coal, steel, chemicals, and similar companies fail closed even when local financial facts are sufficient for a conservative normalized model.

## What Changes

- Implement `cyclical_fcff_midcycle.v1` as a non-financial enterprise-value model.
- Normalize operating margin to a mid-cycle margin instead of using the latest margin directly.
- Record cycle diagnostics, including reported margin, normalized margin, commodity or cycle input availability, and whether configured defaults were used.
- Keep the model fail-closed when core FCFF fields are missing.
- Preserve existing FCFE/FCFF adapter behavior for ordinary non-financial companies.

## Impact

Cyclical companies with revenue, operating profit, capital expenditure, and standard DCF assumptions can return a structured mid-cycle valuation. The result will remain lower-confidence when commodity price or cycle index inputs are unavailable, but it will no longer silently run generic peak-cycle FCFF.
