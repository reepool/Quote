## ADDED Requirements

### Requirement: Delisted A-share backfill target discovery
The system SHALL provide a delisted A-share quote backfill target discovery capability that selects local stock instruments with lifecycle boundaries suitable for historical quote repair.

#### Scenario: Target discovery selects delisted A-share stocks
- **WHEN** the operator requests delisted A-share backfill targets
- **THEN** the system SHALL select `stock` instruments on `SSE`, `SZSE`, or `BSE` with non-null `listed_date` and `delisted_date`
- **AND** it SHALL support optional exchange, delisted-year/date, and instrument-id filters

#### Scenario: Target discovery excludes unsuitable rows
- **WHEN** a local instrument lacks `listed_date` or `delisted_date`
- **THEN** the system SHALL exclude it from live backfill targets
- **AND** it SHALL count the exclusion reason in the discovery report

#### Scenario: Target discovery uses local quote coverage
- **WHEN** a delisted stock already has local quote rows covering the requested lifecycle window
- **THEN** the system SHALL mark it as already covered rather than fetching it again by default

### Requirement: Delisted A-share backfill execution
The system SHALL backfill selected delisted A-share stocks only across their valid historical lifecycle windows.

#### Scenario: Fetch window is clipped to lifecycle
- **WHEN** the system fetches quotes for a selected delisted stock
- **THEN** the request window SHALL start no earlier than the instrument `listed_date`
- **AND** it SHALL end no later than the instrument `delisted_date`

#### Scenario: Returned rows are saved through existing quote storage
- **WHEN** a source returns daily quote rows for a selected delisted stock
- **THEN** the system SHALL persist them through the existing `daily_quotes` upsert path
- **AND** duplicate `(time, instrument_id)` rows SHALL remain idempotent

#### Scenario: Source empty result is reported
- **WHEN** all configured quote sources return no rows for a selected delisted stock
- **THEN** the system SHALL report the instrument as source-empty
- **AND** it SHALL NOT mark the instrument as fully covered

#### Scenario: Source failure is reported
- **WHEN** fetching a selected delisted stock raises an exception or exceeds the configured timeout
- **THEN** the system SHALL report the instrument as failed with the error summary
- **AND** it SHALL continue with later instruments unless the operator configured fail-fast behavior

### Requirement: Delisted A-share backfill dry-run and batching
The system SHALL support dry-run and bounded execution controls for the delisted A-share backfill workflow.

#### Scenario: Dry-run does not fetch sources
- **WHEN** the operator runs the workflow in dry-run mode
- **THEN** the system SHALL report selected targets and current local coverage
- **AND** it SHALL NOT call quote data sources
- **AND** it SHALL NOT write `daily_quotes`

#### Scenario: Bounded batch limits execution
- **WHEN** the operator provides a per-run target limit
- **THEN** the system SHALL process no more than that number of selected instruments
- **AND** the report SHALL include enough target identity data to resume a later batch

### Requirement: Delisted A-share coverage validation
The system SHALL provide before/after validation for delisted A-share quote coverage.

#### Scenario: Coverage report groups by delisted year
- **WHEN** the operator requests a coverage report
- **THEN** the system SHALL report instrument count, covered count, uncovered count, first quote date, and last quote date by delisted year

#### Scenario: Remaining gaps are visible
- **WHEN** coverage remains incomplete after a backfill run
- **THEN** the report SHALL include bounded samples of uncovered, source-empty, and failed instruments
- **AND** the report SHALL distinguish missing local history from source unavailability
