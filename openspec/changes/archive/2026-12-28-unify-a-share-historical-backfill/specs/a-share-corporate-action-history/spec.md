## ADDED Requirements

### Requirement: Raw TDX XDXR events are persisted independently of factor computability
The system SHALL persist category-1 TDX XDXR event date and raw cash-dividend, bonus-share, rights-share, and rights-price fields even when a valid prior close is unavailable.

#### Scenario: Prior close is available
- **WHEN** an XDXR event has valid prior-close evidence
- **THEN** the system SHALL persist the raw event and MAY persist its derived factor and validation result

#### Scenario: Prior close is unavailable
- **WHEN** an XDXR event lacks valid prior-close evidence
- **THEN** the system SHALL persist the raw event with a pending-factor state instead of dropping the event

### Requirement: Raw XDXR history uses non-destructive upsert semantics
Raw XDXR history SHALL be upserted by instrument and ex-date without deleting exchange history or overwriting valid computed audit fields with neutral pending values.

#### Scenario: Raw event is new
- **WHEN** no audit row exists for the instrument and ex-date
- **THEN** the system SHALL insert the raw event using neutral factor values and an explicit pending state when necessary

#### Scenario: Computed audit row already exists
- **WHEN** a row already contains a computed factor or validation result
- **THEN** a raw-event refresh SHALL update raw XDXR fields while preserving the computed fields

#### Scenario: Full history mode runs
- **WHEN** an operator requests full XDXR history
- **THEN** the system SHALL use idempotent upsert and SHALL NOT delete existing exchange rows before fetching replacements

### Requirement: Corporate-action universe follows historical master governance
The XDXR history workflow SHALL include inactive and delisted A-share stocks whose lifecycle overlaps the requested range.

#### Scenario: Inactive stock has historical XDXR events
- **WHEN** an inactive stock overlaps the requested range
- **THEN** its XDXR history SHALL be eligible for backfill

#### Scenario: Event falls outside lifecycle
- **WHEN** an XDXR event falls before listing or after confirmed delisting
- **THEN** the event SHALL be excluded and reported as a lifecycle-filtered event

### Requirement: Factor derivation is deferred and isolated
TDX factor derivation SHALL occur only when prior-close evidence is available and SHALL remain isolated from the production adjustment-factor table.

#### Scenario: Pending event becomes computable
- **WHEN** quote evidence becomes available for a previously pending XDXR event
- **THEN** a later factor stage SHALL update the audit row with computed values

#### Scenario: TDX audit data is saved
- **WHEN** raw or derived TDX rows are persisted
- **THEN** the system SHALL write only to `adjustment_factors_tdx` and SHALL NOT write those rows to `adjustment_factors`

### Requirement: Corporate-action backfill reports completeness
The XDXR history stage SHALL report scanned instruments, saved events, existing events refreshed, empty provider responses, pending factors, lifecycle-filtered events, timeouts, and errors.

#### Scenario: Provider returns no events
- **WHEN** TDX returns an empty event list for an eligible instrument
- **THEN** the result SHALL distinguish the empty response from a request failure

#### Scenario: Stale TDX connection returns an empty response
- **WHEN** XDXR and same-instrument bar probes both return empty on the current connection
- **THEN** the source SHALL reconnect once and retry XDXR before classifying the instrument as an empty provider response

#### Scenario: Healthy TDX connection has no corporate actions
- **WHEN** XDXR returns empty but the same-instrument bar probe succeeds
- **THEN** the source SHALL classify the instrument as provider-empty without reconnecting repeatedly

#### Scenario: Instrument request fails
- **WHEN** an XDXR request raises or times out
- **THEN** the result SHALL record the instrument failure and keep it eligible for checkpoint resume
