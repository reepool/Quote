## ADDED Requirements

### Requirement: Instrument Status Filtering Does Not Crash On Real Status Values
The `/api/v1/instruments` endpoint SHALL successfully return instruments regardless of which real `status` value they carry, including non-active lifecycle states.

#### Scenario: Querying inactive instruments succeeds
- **WHEN** a caller requests `/api/v1/instruments?is_active=false`
- **THEN** the API SHALL return `200` with the matching instruments, including those whose `status` is `delisted`, `excluded`, `auto_deactivated_no_data`, `auto_deactivated_zombie`, or `calculation_terminated`
- **AND** it SHALL NOT return `500`

#### Scenario: Querying by delisted status succeeds
- **WHEN** a caller requests `/api/v1/instruments?status=delisted`
- **THEN** the API SHALL return `200` with all delisted instruments

#### Scenario: Type filter is case-insensitive
- **WHEN** a caller requests `/api/v1/instruments?type=STOCK`
- **THEN** the API SHALL match instruments stored with type `stock` (case-insensitive comparison)
- **AND** it SHALL NOT silently return zero rows due to case mismatch

### Requirement: Statistics Endpoint Reflects Real Database Counts
The `/api/v1/stats` endpoint SHALL return the same underlying counts as `/api/v1/system/status` for the fields they share, both sourced from the same aggregation.

#### Scenario: Non-empty database yields non-zero stats
- **WHEN** the database contains instruments and daily quotes
- **THEN** `/api/v1/stats` SHALL report `instruments_count` and `quotes_count` matching the actual row counts
- **AND** `quotes_date_range` and `instruments_by_exchange`/`instruments_by_type` SHALL be populated, not empty objects

### Requirement: Coverage Ratio Uses A Consistent Denominator And Numerator Population
The `/api/v1/quotes/coverage` endpoint SHALL compute `quoted_count` over the same eligibility population as `listed_count` (instruments with a known `listed_date`), so `coverage_ratio` does not exceed `1.0` due to population mismatch.

#### Scenario: Cross-market query no longer inflates the ratio
- **WHEN** a caller requests coverage without an `exchange` filter, and quoted instruments include some with a `NULL` `listed_date`
- **THEN** `quoted_count` SHALL exclude instruments with unknown `listed_date` from the main ratio calculation
- **AND** the response SHALL additionally report `unknown_listed_date_quoted_count` so that excluded volume remains visible rather than silently dropped

#### Scenario: Single-market query behavior preserved
- **WHEN** a caller requests coverage with an `exchange` filter where `listed_date` is well-populated (e.g. `SSE`)
- **THEN** the reported `coverage_ratio` SHALL be numerically consistent with the pre-fix behavior for that market (no observable regression)
