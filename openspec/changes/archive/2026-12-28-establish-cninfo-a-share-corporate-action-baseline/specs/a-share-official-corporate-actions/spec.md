## ADDED Requirements

### Requirement: Source-neutral official observations
The system SHALL store CNInfo dividend and allotment records in a source-neutral corporate-action observation dataset without writing them into TDX audit or production factor tables.

#### Scenario: Persist a structured dividend
- **WHEN** CNInfo returns an implemented dividend record for an A-share instrument
- **THEN** the system stores normalized per-share values, event dates, source lineage, a deterministic source event key, and the raw payload

#### Scenario: Preserve missing values
- **WHEN** a CNInfo record omits an ex-date or economic field
- **THEN** the system stores the field as missing and does not coerce it to zero or fabricate a trading date

### Requirement: Dividend and allotment normalization
The system SHALL normalize cash dividends, bonus shares, capitalization shares, rights shares, and rights prices while retaining the provider's original units and description in raw evidence.

#### Scenario: Normalize per-ten-share dividend values
- **WHEN** CNInfo reports a cash dividend or share distribution per ten shares
- **THEN** the stored normalized economic values are expressed per share

#### Scenario: Description fallback
- **WHEN** structured numeric fields are missing but a standard CNInfo implementation description contains parsable distribution values
- **THEN** the system records the parsed values with a quality status that identifies description-derived evidence

### Requirement: Explicit source coverage governance
The system SHALL persist endpoint-level coverage status for every attempted instrument and SHALL distinguish confirmed empty histories from partial or indeterminate responses.

#### Scenario: Confirmed no-event response
- **WHEN** a CNInfo endpoint succeeds with a valid empty response
- **THEN** the corresponding instrument and source profile is marked `complete_no_events`

#### Scenario: Malformed or failed response
- **WHEN** the adapter raises an exception or returns an unrecognized payload
- **THEN** coverage is marked `indeterminate` and the workflow reports the error rather than treating the history as empty

#### Scenario: Missing required event dates
- **WHEN** CNInfo returns observations but one or more rows lack an ex-date
- **THEN** coverage is marked `partial_missing_fields` and the observations remain available for announcement recovery

### Requirement: Safe manual historical backfill
The system SHALL expose a manual-only CNInfo corporate-action backfill with dry-run, targeted-instrument, resume, checkpoint, request-interval, and write controls.

#### Scenario: Dry-run planning
- **WHEN** the task runs with `dry_run=true`
- **THEN** it reports the selected historical universe and pending instruments without requesting CNInfo or writing the database

#### Scenario: Resumable write
- **WHEN** write mode completes an instrument and the task later resumes from the same checkpoint
- **THEN** the completed instrument is skipped and no duplicate source observations are created

#### Scenario: Source failure containment
- **WHEN** one instrument request fails
- **THEN** the task records the instrument error, checkpoints progress, continues with later instruments, and returns a partial result

### Requirement: Production isolation
The system SHALL keep official observation ingestion isolated from production adjustment-factor reads and canonical promotion.

#### Scenario: Targeted official write
- **WHEN** a CNInfo backfill successfully writes official observations
- **THEN** `adjustment_factors`, `adjustment_factors_tdx`, and production canonical factor versions remain unchanged

### Requirement: Read-only official inspection
The system SHALL provide a paginated read-only API for official corporate-action observations and their coverage states.

#### Scenario: Query one instrument
- **WHEN** a caller filters by instrument, action type, source profile, date range, or quality status
- **THEN** the API returns matching official observations and identifies the dataset as non-production evidence
