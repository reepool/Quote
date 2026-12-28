## Why

CNInfo and TDX can describe the same corporate action with small numeric differences caused by TDX's float32 field representation and retained decimal precision. The current single tolerance classifies these benign differences as economic conflicts, reducing the usefulness of full-market reconciliation reports and unnecessarily blocking otherwise compatible events.

## What Changes

- Preserve `exact_match` for events whose normalized economic fields pass the existing exact tolerance.
- Add a source-precision-aware `rounded_match` category for same-date events whose differences fit the stable observed TDX decimal precision and whose event-factor relative error is within an explicit gate.
- Keep shifted-date events on the existing shifted-match/conflict path; do not treat date differences as rounding.
- Preserve raw normalized field differences, source factors, factor error, and precision-rule version in reconciliation details and reports.
- Make candidate quality gates accept rounded matches while continuing to block genuine conflicts and unmatched events.

## Capabilities

### New Capabilities

- `cninfo-tdx-event-reconciliation-precision`: Field-specific TDX precision matching and auditable reconciliation classifications.

### Modified Capabilities

None.

## Impact

Affected code includes the CNInfo/TDX factor governance reconciler, CNInfo primary factor rebuild quality gates, scheduler reports, and focused unit tests. No database schema or production factor read path changes are required.
