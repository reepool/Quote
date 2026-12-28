## ADDED Requirements

### Requirement: A-share historical backfill is a scoped manual workflow
The system SHALL provide one manual A-share historical backfill workflow that accepts explicit dates, exchanges, and stage scopes for master data, trading calendars, quotes, dividends, and factors.

#### Scenario: Operator performs a dry run
- **WHEN** the workflow is invoked without explicitly enabling writes
- **THEN** it SHALL validate and report the normalized plan without changing quote, calendar, master, or factor data

#### Scenario: Operator performs a source scan
- **WHEN** the workflow is invoked with `dry_run=true` and `scan_sources=true`
- **THEN** it SHALL request selected TDX corporate-action sources and report observed counts without changing business data, checkpoints, or completed-chunk state

#### Scenario: Operator combines source scan with writes
- **WHEN** `scan_sources=true` is supplied with write mode
- **THEN** the workflow SHALL reject the conflicting parameters before provider calls or writes

#### Scenario: Operator selects a subset of stages
- **WHEN** the operator selects only calendar and dividend scopes
- **THEN** the workflow SHALL run or plan only those scopes and their required readiness checks

### Requirement: Historical universe includes governed inactive instruments
The workflow SHALL resolve its stock universe from local historical repair master data without filtering to current active instruments and SHALL apply listed and delisted lifecycle boundaries before provider calls.

#### Scenario: Delisted stock overlaps requested range
- **WHEN** an inactive or delisted stock has a lifecycle that overlaps the requested range
- **THEN** the workflow SHALL include the stock and clip its effective range to the valid lifecycle

#### Scenario: Instrument lifecycle does not overlap
- **WHEN** an instrument lifecycle does not overlap the requested range
- **THEN** the workflow SHALL record a lifecycle skip and SHALL NOT call a provider for that instrument

### Requirement: Quote stage requires governed calendar coverage
The workflow SHALL verify complete local trading-calendar date coverage for each target exchange before starting historical quote provider requests for that exchange.

#### Scenario: Calendar coverage is complete
- **WHEN** the governed local calendar covers the required exchange date range
- **THEN** the quote stage MAY start for that exchange

#### Scenario: Calendar coverage is incomplete
- **WHEN** required calendar dates are missing after the configured calendar stage
- **THEN** the quote stage SHALL be blocked for that exchange and SHALL report the missing coverage without starting quote provider requests

#### Scenario: Requested date predates market inception
- **WHEN** the requested range begins before an exchange's configured inception date
- **THEN** calendar readiness SHALL start at the inception date rather than requiring synthetic pre-inception history

### Requirement: Historical workflow is resumable with parameter-bound checkpoints
The workflow SHALL persist resumable progress under a checkpoint identity bound to normalized execution parameters and the frozen historical universe.

#### Scenario: Matching run resumes
- **WHEN** `resume=true` and a checkpoint exactly matches the normalized parameters
- **THEN** completed stage chunks SHALL be skipped and unfinished chunks SHALL continue

#### Scenario: Parameters change
- **WHEN** dates, exchanges, scopes, filters, or lifecycle policy differ from a stored checkpoint
- **THEN** the workflow SHALL NOT silently reuse incompatible completion state

#### Scenario: Dry run completes
- **WHEN** a dry run finishes
- **THEN** it SHALL NOT mark production write chunks complete

### Requirement: Historical workflow reports stage outcomes
The workflow SHALL return a structured top-level status and per-stage counters, blockers, warnings, errors, pending work, and bounded samples.

#### Scenario: All requested stages succeed
- **WHEN** all requested write stages complete without blockers or instrument failures
- **THEN** the workflow SHALL return `status=success`

#### Scenario: Some instruments fail
- **WHEN** requested stages complete but one or more instruments fail or time out
- **THEN** the workflow SHALL return `status=partial` and preserve resumable failure details

#### Scenario: Readiness gate fails
- **WHEN** master or calendar readiness prevents a requested stage from starting
- **THEN** the workflow SHALL return `status=blocked` with explicit blocker codes

### Requirement: Existing A-share workflows remain compatible
The new workflow SHALL NOT change existing daily update, legacy range backfill, gap repair, or factor production defaults.

#### Scenario: Existing daily update runs
- **WHEN** `daily_data_update` executes after this capability is deployed
- **THEN** it SHALL retain its existing schedule, parameters, and data path

#### Scenario: Existing range backfill runs
- **WHEN** an existing caller invokes `daily_data_backfill_range`
- **THEN** optional filters added for the new workflow SHALL retain legacy defaults when omitted
