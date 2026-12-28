# quote-daily-coverage-api Specification

## Purpose
TBD - created by archiving change add-quote-api-data-capability-improvements. Update Purpose after archive.
## Requirements
### Requirement: Daily Coverage Endpoint Reports Listed vs Quoted Counts
The system SHALL provide a read-only endpoint `GET /api/v1/quotes/coverage` that, for a given date or date range, reports how many instruments were listed versus how many have stored quote rows, so consumers can quantify survivorship-bias residue.

#### Scenario: Coverage for a historical trading day
- **WHEN** a caller requests `/api/v1/quotes/coverage` for a historical trading date
- **THEN** the API SHALL return the count of instruments listed (and not yet delisted) on that date and the count of those with a stored quote row on that date

#### Scenario: Coverage over a date range
- **WHEN** a caller requests coverage for a date range
- **THEN** the API SHALL return per-date listed and quoted counts across the range

#### Scenario: Read-only aggregation
- **WHEN** the endpoint is called
- **THEN** it SHALL compute results by reading existing instrument and quote data without writing or mutating any data
