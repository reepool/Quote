# a-share-official-stock-master-sources Specification

## Purpose
TBD - created by archiving change prioritize-a-share-official-stock-master-sources. Update Purpose after archive.
## Requirements
### Requirement: Official exchange stock master sources

The system SHALL provide A-share stock master source adapters for SSE, SZSE, and BSE official exchange channels.

#### Scenario: SSE official current list is normalized

- **GIVEN** an official SSE stock list response containing listed stocks
- **WHEN** the SSE official source adapter parses the response
- **THEN** it SHALL emit normalized stock instruments with `exchange=SSE`, `instrument_type=stock`, six-digit `symbol`, and canonical `instrument_id`
- **AND** it SHALL include available official fields such as name, listed date, board/category, trading status, and source provenance.

#### Scenario: SZSE official current list is normalized

- **GIVEN** an official SZSE stock list response containing listed stocks
- **WHEN** the SZSE official source adapter parses the response
- **THEN** it SHALL emit normalized stock instruments with `exchange=SZSE`, `instrument_type=stock`, six-digit `symbol`, and canonical `instrument_id`
- **AND** it SHALL include available official fields such as name, listed date, board/category, trading status, and source provenance.

#### Scenario: BSE official current list is normalized

- **GIVEN** an official BSE stock list response containing listed stocks
- **WHEN** the BSE official source adapter parses the response
- **THEN** it SHALL emit normalized stock instruments with `exchange=BSE`, `instrument_type=stock`, six-digit `symbol`, and canonical `instrument_id`
- **AND** it SHALL include available official fields such as name, listed date, trading status, suspension flag when available, and source provenance.

### Requirement: Official source authority

The system SHALL treat exchange-official stock master data as the highest A-share stock lifecycle authority when the official source is available and parseable.

#### Scenario: Official source and fallback source conflict

- **GIVEN** an official exchange source and BaoStock or AkShare return conflicting lifecycle fields for the same stock
- **WHEN** A-share stock master governance resolves the instrument
- **THEN** the official lifecycle evidence SHALL take precedence
- **AND** the fallback conflict SHALL be recorded as a discrepancy.

#### Scenario: Official source has incomplete non-terminal fields

- **GIVEN** an official exchange source confirms the stock lifecycle state but omits a non-terminal field
- **WHEN** BaoStock or AkShare provides that missing field
- **THEN** the system MAY supplement the field from the fallback source
- **AND** the resulting source authority SHALL be reported as `official_with_fallback_fields`.

### Requirement: Evidence-gated delisting

The system SHALL require official terminal evidence before writing A-share stock delisting lifecycle state.

#### Scenario: Stock is missing from current list without terminal evidence

- **GIVEN** a local active A-share stock is absent from the official current list
- **AND** no official delisting, termination, or delisting-board evidence is available
- **WHEN** governance evaluates lifecycle state
- **THEN** it SHALL NOT write `status=delisted`
- **AND** it SHALL record the stock as a discrepancy or review candidate.

#### Scenario: Official terminal evidence exists

- **GIVEN** official exchange evidence confirms an A-share stock is delisted or terminated
- **WHEN** governance evaluates lifecycle state
- **THEN** it SHALL write `status=delisted`, `is_active=0`, `trading_status=0`, and the official `delisted_date` when available
- **AND** it SHALL retain the official source provenance.

### Requirement: Fallback source roles

The system SHALL use BaoStock as the first fallback source and AkShare as the second fallback source for A-share stock master data.

#### Scenario: Official source fails and BaoStock succeeds

- **GIVEN** an official exchange stock master source is unavailable or unparseable
- **AND** BaoStock returns usable stock master rows
- **WHEN** A-share stock master governance continues under fail-open configuration
- **THEN** it SHALL use BaoStock fallback rows
- **AND** it SHALL report `source_authority=baostock_fallback` with a warning.

#### Scenario: Official source and BaoStock fail but AkShare succeeds

- **GIVEN** an official exchange stock master source and BaoStock are unavailable or unparseable
- **AND** AkShare returns usable stock master rows
- **WHEN** A-share stock master governance continues under fail-open configuration
- **THEN** it SHALL use AkShare fallback rows
- **AND** it SHALL report `source_authority=akshare_fallback` with a warning.

### Requirement: Source provenance and diagnostics

The system SHALL retain source provenance and diagnostics for official and fallback A-share stock master source runs.

#### Scenario: Official snapshot is ingested

- **GIVEN** an official exchange stock master snapshot is fetched
- **WHEN** governance records the source result
- **THEN** it SHALL retain source name, source URL or artifact identifier, snapshot time, parser version, raw snapshot hash, row count, and source authority.

#### Scenario: All sources are degraded

- **GIVEN** official, BaoStock, and AkShare stock master sources all fail or return unusable rows
- **WHEN** governance builds the result
- **THEN** it SHALL mark the source authority as `degraded`
- **AND** it SHALL expose errors and warnings sufficient for operator diagnosis.
