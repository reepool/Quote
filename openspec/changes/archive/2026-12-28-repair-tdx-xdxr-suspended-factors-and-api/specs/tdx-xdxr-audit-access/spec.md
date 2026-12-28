## ADDED Requirements

### Requirement: Suspended XDXR events use governed prior-close evidence
The system SHALL resolve prior-close evidence for every eligible XDXR event without requiring a TDX daily bar on the ex-date.

#### Scenario: Suspended ex-date has a local placeholder
- **WHEN** the local daily quote on the ex-date has `tradestatus != 1` and a positive `pre_close`
- **THEN** factor derivation SHALL use that local `pre_close`

#### Scenario: Ex-date is normally traded
- **WHEN** the ex-date local row is normally traded or its same-date `pre_close` is unavailable
- **THEN** factor derivation SHALL use the latest earlier local row with `tradestatus=1` and a positive close
- **AND** it SHALL NOT treat the normally traded ex-date reference price as the preceding raw close

#### Scenario: Local evidence is unavailable
- **WHEN** no valid local prior-close evidence exists
- **THEN** factor derivation SHALL fall back to the latest TDX daily bar strictly before the event date

#### Scenario: All evidence is unavailable
- **WHEN** neither local quotes nor TDX bars provide a valid prior close
- **THEN** the raw event SHALL remain persisted with a pending-factor validation state

### Requirement: TDX fallback is keyed by XDXR event dates
The TDX factor engine SHALL build fallback prior-close values for the requested XDXR event dates rather than only for dates present in the TDX bar series.

#### Scenario: Event occurs during a TDX bar gap
- **WHEN** an XDXR event date is absent from TDX daily bars but an earlier valid bar exists
- **THEN** the engine SHALL map the event date to the latest earlier bar close

### Requirement: Audit factor repair remains isolated from production factors
Re-deriving a pending XDXR factor SHALL update only the TDX audit dataset.

#### Scenario: Pending event becomes computable
- **WHEN** a historical factor pass obtains valid prior-close evidence for a pending event
- **THEN** it SHALL update `adjustment_factors_tdx` with the derived values
- **AND** it SHALL NOT write to `adjustment_factors`

### Requirement: XDXR audit events are queryable through a read-only API
The system SHALL expose persisted `adjustment_factors_tdx` rows through a paginated read-only endpoint that explicitly identifies the data as audit-only.

#### Scenario: Caller filters one instrument and date range
- **WHEN** a caller supplies an instrument ID and inclusive start/end dates
- **THEN** the endpoint SHALL normalize the instrument ID and return only matching audit rows in stable order

#### Scenario: Caller filters validation state
- **WHEN** a caller supplies a validation result
- **THEN** the endpoint SHALL return only rows with that validation result

#### Scenario: Query has no matches
- **WHEN** no persisted audit rows match the filters
- **THEN** the endpoint SHALL return an empty page with total zero

#### Scenario: Caller pages through results
- **WHEN** matching rows exceed the requested limit
- **THEN** the response SHALL report total, limit, offset, returned count, and whether more rows remain

#### Scenario: Caller inspects response semantics
- **WHEN** the endpoint returns any page
- **THEN** the response SHALL include `audit_only=true` and the `adjustment_factors_tdx` dataset name
- **AND** each item SHALL expose raw XDXR, derived factor, validation, reference, source, and timestamp fields available in the table
