## Why

Financial disclosure incremental maintenance currently routes some local-core gap candidates for periods before an instrument's listing date into CNInfo data20 and Sina/THS repair. This wastes source capacity, inflates `pending_recheck`, and makes reports look like CNInfo failures when the correct outcome is an accepted pre-listing disclosure gap.

## What Changes

- Ensure financial disclosure incremental and reconciliation candidate construction uses instrument lifecycle fields, including `listed_date` and `delisted_date`, before source repair.
- Classify report periods before listing as `accepted_disclosure_gap / pre_listing_period` and exclude them from CNInfo/Sina/THS repair attempts.
- Preserve existing accepted disclosure behavior for delayed, suspended, delisting-risk, and post-delisting/no-disclosure cases.
- Improve tests and documentation so report operators can distinguish true source failures from lifecycle-explained gaps.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `research-data-engine`: Financial disclosure maintenance candidate lifecycle filtering must prevent pre-listing local-core gaps from reaching source repair.

## Impact

- Affected code: `research/financial_disclosure_incremental_sync.py`, financial disclosure maintenance tests, and financial data documentation.
- Affected storage: no schema change; existing `financial_disclosure_event_state` rows continue to store status/classification/metadata.
- Affected operations: future `financial_disclosure_incremental_sync` and `financial_disclosure_reconciliation_sync` reports should show more accepted lifecycle gaps and fewer CNInfo/Sina/THS attempts for impossible pre-listing periods.
