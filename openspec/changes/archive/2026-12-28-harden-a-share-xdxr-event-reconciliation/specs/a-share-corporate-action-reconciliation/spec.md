## ADDED Requirements

### Requirement: BaoStock factors conform to the provider adjustment contract
The system SHALL normalize BaoStock sparse adjustment-factor history so `factor` represents a single adjustment event and `cumulative_factor` represents the cumulative adjustment sequence.

#### Scenario: Full-history sequence contains multiple events
- **WHEN** BaoStock returns ordered cumulative factors for two or more adjustment dates
- **THEN** the system SHALL derive each emitted single-event factor from adjacent valid cumulative factors
- **AND** it SHALL preserve the source cumulative factor as `cumulative_factor`

#### Scenario: Caller requests a bounded date window
- **WHEN** the requested start date follows one or more earlier BaoStock factor events
- **THEN** the system SHALL obtain or retain enough earlier history to derive the first in-window single-event factor
- **AND** it SHALL filter rows to the requested window only after normalization

#### Scenario: Source returns a unit baseline
- **WHEN** a BaoStock row represents only the unit cumulative-factor baseline
- **THEN** the system SHALL use it as an internal anchor when needed
- **AND** it SHALL NOT emit it as a corporate-action event

### Requirement: Independent factors are treated as factor-change evidence
The reconciliation system SHALL describe BaoStock or AkShare production rows as reference factor-change evidence and SHALL NOT infer cash-dividend, bonus-share, or rights-issue details from those rows alone.

#### Scenario: Reference factor change has no raw action fields
- **WHEN** an unmatched independent factor row contains only date and factor evidence
- **THEN** the result SHALL classify it as `reference_factor_change_only`
- **AND** the report SHALL NOT label it as a missing dividend or a confirmed corporate action

### Requirement: XDXR reconciliation is one-to-one and trading-session aware
The system SHALL reconcile TDX XDXR events with independent factor changes by instrument using deterministic one-to-one matching, factor similarity, and governed trading-session distance.

#### Scenario: Dates and factors agree exactly
- **WHEN** a TDX event and a reference factor change have the same date and satisfy the factor tolerance
- **THEN** the system SHALL consume both rows once and count an `exact_factor_matches` result

#### Scenario: Provider dates differ within the allowed session window
- **WHEN** an unmatched TDX event and reference factor change satisfy the factor tolerance within the configured trading-session distance
- **THEN** the system SHALL consume both rows once and count a `shifted_factor_matches` result
- **AND** it SHALL retain both provider dates and the signed session distance in bounded diagnostics

#### Scenario: Nearby factor values conflict
- **WHEN** same-instrument rows occur on the same date or within the allowed session window but fail the factor tolerance
- **THEN** the system SHALL count a `factor_conflicts` result
- **AND** it SHALL NOT force the rows into an exact or shifted match

#### Scenario: Evidence remains unmatched
- **WHEN** candidate matching is complete and a reference row or TDX row remains unconsumed
- **THEN** the system SHALL classify it as `reference_factor_change_only` or `tdx_event_only` respectively

### Requirement: Reconciliation remains compatible with legacy factor rows
The system SHALL derive comparable reference single-event factors from ordered cumulative factors when available so persisted rows with legacy `factor` semantics do not corrupt reconciliation.

#### Scenario: Stored factor repeats cumulative semantics
- **WHEN** a persisted reference row has a usable cumulative factor sequence but its stored `factor` is not a valid single-event multiplier
- **THEN** reconciliation SHALL use the adjacent cumulative-factor ratio for factor comparison

#### Scenario: Cumulative evidence is unavailable
- **WHEN** a reference row has no usable cumulative-factor predecessor
- **THEN** reconciliation MAY use a valid stored single-event factor
- **AND** it SHALL leave the row unresolved when no comparable factor can be established

### Requirement: Completeness distinguishes explained shifts from unresolved evidence
The system SHALL base XDXR completeness on unresolved business evidence rather than exact provider date equality.

#### Scenario: All date differences are explained matches
- **WHEN** all independent factor changes are exact or shifted matches and no other completeness gate fails
- **THEN** shifted provider dates SHALL NOT make the completeness result `partial`

#### Scenario: Unresolved reference evidence or factor conflicts remain
- **WHEN** one or more `reference_factor_change_only` or `factor_conflicts` results remain
- **THEN** the completeness result SHALL be `partial`

#### Scenario: Reference evidence is unavailable
- **WHEN** independent reference factors or required trading-calendar evidence cannot be evaluated
- **THEN** the reconciliation status SHALL be `unavailable` or unresolved
- **AND** the task SHALL NOT claim complete XDXR coverage
