## ADDED Requirements

### Requirement: XDXR completeness is evaluated from persisted state
The system SHALL evaluate A-share XDXR completeness after provider execution using persisted audit events, pending-factor states, and independent production factor evidence for the requested instruments and date range.

#### Scenario: Provider chunks complete with pending factors
- **WHEN** every XDXR provider chunk completes but one or more persisted events remain `pending_factor_missing_pre_close`
- **THEN** the completeness result SHALL be `partial`
- **AND** it SHALL report pending rows, affected instruments, cash-event counts, and bounded samples

#### Scenario: Persisted state is complete
- **WHEN** no pending factors, lifecycle omissions, provider failures, or independent reference-only events remain
- **THEN** the completeness result SHALL be `success`

### Requirement: Pending factor quote repair is explicit and bounded
The manual A-share historical backfill SHALL support an opt-in pending-factor quote repair pass that reuses the existing lifecycle-clipped delisted A-share quote backfill.

#### Scenario: Operator enables pending quote repair
- **WHEN** write mode includes `factors` and `repair_pending_factor_quotes=true`
- **THEN** the system SHALL identify pending instruments in the requested range
- **AND** it SHALL backfill historical quotes only for those eligible instruments
- **AND** it SHALL re-derive TDX factors and report the remaining persisted pending count

#### Scenario: Repair is not requested
- **WHEN** `repair_pending_factor_quotes` is false or omitted
- **THEN** the system SHALL NOT start additional quote-provider requests for pending factors
- **AND** it SHALL still report the pending instruments as incomplete

#### Scenario: Repair is requested in read-only mode
- **WHEN** pending quote repair is requested with plan-only dry-run or source-scan mode
- **THEN** parameter validation SHALL reject the incompatible request before network or database writes

### Requirement: XDXR events are reconciled with independent production factors
The system SHALL compare persisted TDX event dates with non-unit production factor dates from independent configured sources such as BaoStock and AkShare.

#### Scenario: Reference event is absent from TDX
- **WHEN** an independent production factor has a non-unit event date with no matching TDX XDXR event for the same instrument
- **THEN** reconciliation SHALL count a reference-only event
- **AND** completeness SHALL be `partial`
- **AND** the report SHALL include source provenance and bounded instrument/date samples

#### Scenario: TDX event is absent from reference data
- **WHEN** a TDX XDXR event has no matching independent production factor date
- **THEN** reconciliation SHALL count and report a TDX-only event
- **AND** the system SHALL NOT discard the raw TDX event

#### Scenario: Reference data is unavailable
- **WHEN** no independent production factor rows are available for the requested scope
- **THEN** reconciliation SHALL return `unavailable` with an explicit warning
- **AND** it SHALL NOT claim that zero omissions were proven

### Requirement: Raw dividend evidence survives factor incompleteness
The completeness workflow SHALL preserve raw cash-dividend, bonus-share, rights-share, and rights-price fields even when factor derivation remains pending.

#### Scenario: Prior close remains unavailable after repair
- **WHEN** an XDXR event still lacks valid prior-close evidence after any requested quote repair
- **THEN** its raw event fields SHALL remain queryable in `adjustment_factors_tdx`
- **AND** its validation result SHALL remain `pending_factor_missing_pre_close`
