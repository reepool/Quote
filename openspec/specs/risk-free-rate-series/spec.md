# risk-free-rate-series Specification

## Purpose
TBD - created by archiving change add-quote-api-data-capability-improvements. Update Purpose after archive.
## Requirements
### Requirement: Risk-Free Rate Series Is Queryable By Date
The system SHALL ingest and expose a read-only risk-free interest rate time series (e.g. government bond yield or SHIBOR) queryable by date, following the existing FX series/observations pattern.

#### Scenario: Query observations in a date range
- **WHEN** a caller requests `GET /api/v1/research/risk-free-rate` with a series identifier and a start/end date
- **THEN** the API SHALL return the rate observations within that range, each with an observation date and value

#### Scenario: Series carries defining metadata
- **WHEN** a caller inspects a risk-free rate series
- **THEN** the series SHALL expose its `rate_type`, `frequency`, `timezone`, and `source_profile`
- **AND** each observation SHALL carry `source` and a data-as-of timestamp for lineage

#### Scenario: No data returns empty, not error
- **WHEN** a caller requests a range for which no observations exist yet
- **THEN** the API SHALL return an empty series rather than failing

### Requirement: Risk-Free Rate Ingestion Is Scheduled And Read-Only To Consumers
The risk-free rate series SHALL be populated by a scheduled sync task, and consumer access SHALL be read-only.

#### Scenario: Scheduled ingestion populates observations
- **WHEN** the risk-free rate sync task runs successfully
- **THEN** new rate observations SHALL be persisted with their source and ingestion lineage

#### Scenario: Consumer endpoint does not mutate
- **WHEN** a consumer calls the risk-free-rate endpoint
- **THEN** the call SHALL NOT trigger ingestion, download, or any write
