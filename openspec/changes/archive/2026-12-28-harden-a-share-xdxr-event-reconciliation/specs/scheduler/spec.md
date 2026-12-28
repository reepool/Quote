## ADDED Requirements

### Requirement: Manual A-share backfill reports reconciled corporate-action evidence
The scheduler SHALL expose trading-session-aware XDXR reconciliation results in the manual A-share historical backfill result and operator report.

#### Scenario: Reconciliation completes
- **WHEN** the manual backfill includes corporate-action completeness evaluation
- **THEN** the result SHALL report exact factor matches, shifted factor matches, factor conflicts, reference-only factor changes, and TDX-only events
- **AND** bounded samples SHALL identify source dates, factor comparison, and trading-session distance where applicable

#### Scenario: Legacy consumers read prior counters
- **WHEN** compatibility aliases are retained for `reference_only_events` or `tdx_only_events`
- **THEN** they SHALL map only to the corresponding unresolved new classifications
- **AND** operator-facing labels SHALL use the precise new evidence terminology

#### Scenario: Explained date shifts are present
- **WHEN** shifted factor matches exist but pending factors, lifecycle issues, provider failures, factor conflicts, unavailable evidence, and unmatched reference changes do not
- **THEN** the scheduler SHALL allow the completeness stage and top-level task to report `success`
