## ADDED Requirements

### Requirement: A-share stock sync source priority

The A-share stock master sync SHALL use official exchange sources as the primary source, BaoStock as the first fallback, and AkShare as the second fallback.

#### Scenario: Official source writes active stock state

- **GIVEN** an official exchange source returns a stock as currently listed or tradable/suspended
- **WHEN** stock master sync writes the local `instruments` row
- **THEN** it SHALL write the row as an A-share stock for the corresponding exchange
- **AND** it SHALL record official source provenance and authority.

#### Scenario: Fallback-only sync completes

- **GIVEN** the official exchange source is unavailable
- **AND** BaoStock or AkShare provides fallback rows
- **WHEN** stock master sync writes or audits the result
- **THEN** the sync report SHALL warn that lifecycle authority is non-official
- **AND** the report SHALL include the fallback source and row count.

### Requirement: A-share lifecycle writes preserve terminal official evidence

The A-share stock master sync SHALL NOT allow fallback sources to override official terminal lifecycle evidence.

#### Scenario: Officially delisted stock appears in fallback current list

- **GIVEN** a local A-share stock has official terminal evidence and is marked `delisted`
- **AND** BaoStock or AkShare returns the code in a current list
- **WHEN** stock master sync reconciles sources
- **THEN** it SHALL preserve the official delisted state
- **AND** it SHALL record a fallback conflict diagnostic.

#### Scenario: Active local stock is missing from official current list

- **GIVEN** a local stock is active
- **AND** it is missing from the official current list
- **AND** no official terminal evidence is present
- **WHEN** stock master sync reconciles sources
- **THEN** it SHALL NOT mark the stock delisted
- **AND** it SHALL record a candidate discrepancy for review or later official evidence.

### Requirement: Master sync report separates stock and index diagnostics

The stock master sync report SHALL expose A-share stock source diagnostics without being overwritten by index governance diagnostics.

#### Scenario: Stock and index governance both run in one daily update

- **GIVEN** a daily update runs both A-share stock and A-share index governance
- **WHEN** the report is rendered
- **THEN** the securities master sync section SHALL show stock governance exchange details
- **AND** the index governance section SHALL show index-specific source and lifecycle diagnostics separately.
