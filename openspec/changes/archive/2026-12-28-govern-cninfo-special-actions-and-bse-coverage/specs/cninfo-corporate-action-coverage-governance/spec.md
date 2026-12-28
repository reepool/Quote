## ADDED Requirements

### Requirement: Independent temporal anchors
The system SHALL evaluate CNInfo temporal fields independently and SHALL preserve
a meaningful row when an announcement date, record date, share-arrival date, ex
date, or year-bearing fiscal period is present.

#### Scenario: NaT ex date with announcement date
- **WHEN** a CNInfo row has `ex_date=NaT` and a valid announcement date
- **THEN** the row is normalized as partial evidence instead of being rejected as having no temporal anchor

### Requirement: Placeholder rows do not block coverage
The system SHALL distinguish economically empty placeholder rows from meaningful
partial corporate actions and SHALL retain placeholder diagnostics without
creating a factor-bearing event.

#### Scenario: Empty placeholder
- **WHEN** a row has no positive economic values, no meaningful description or type, and no supported temporal field
- **THEN** it is counted as an ignored placeholder and does not make the endpoint indeterminate

#### Scenario: Meaningful special action
- **WHEN** a row contains share-reform or restructuring economic terms but lacks an ex date
- **THEN** it is persisted with a partial missing-effective-date status and remains blocked from factor derivation

### Requirement: Provider-specific market coverage
Scheduled maintenance MUST refresh CNInfo only for SSE and SZSE while allowing
TDX and source-neutral benchmarking to continue for SSE, SZSE, and BSE.

#### Scenario: Scheduled BSE maintenance
- **WHEN** the combined daily task includes BSE
- **THEN** BSE instruments are excluded from CNInfo requests with reason `source_not_supported` and remain included in TDX maintenance

### Requirement: Source provenance remains isolated
The system MUST NOT copy TDX dates or economic values into CNInfo observations.

#### Scenario: CNInfo BSE fields are missing
- **WHEN** existing CNInfo BSE observations lack dates
- **THEN** they remain CNInfo audit evidence and no TDX value is written into those rows

