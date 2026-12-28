## ADDED Requirements

### Requirement: Industry Membership Supports As-Of Date Query
The research API SHALL provide a dedicated read-only endpoint to query an instrument's industry membership as of a historical date, returning the classification effective at that date together with its interval, while leaving the existing current-state membership endpoint unchanged.

#### Scenario: As-of query returns historical classification
- **WHEN** a caller requests the industry as-of endpoint for an instrument with `as_of_date` set to a date after a reclassification took effect but before the next one
- **THEN** the API SHALL return the industry that was effective on that date based on stored classification history
- **AND** the response SHALL include the `effective_date` and `expiry_date` of that classification interval (`expiry_date` null when it is the latest)

#### Scenario: No classification known as of the date
- **WHEN** a caller requests the as-of endpoint with a date earlier than any stored classification for the instrument
- **THEN** the API SHALL return 404 rather than a current-state fallback

#### Scenario: Current-state endpoint unchanged
- **WHEN** a caller uses the existing current-state industry membership endpoint
- **THEN** its behavior SHALL be exactly as before this change

### Requirement: Financial Disclosure Point-In-Time Semantics Are Documented
The research API documentation SHALL state the point-in-time semantics of financial statement history so consumers can grade the data correctly.

#### Scenario: Disclosure scope is stated
- **WHEN** a maintainer reads the financial statements history documentation
- **THEN** it SHALL state that stored facts are single-version (latest revision per report period, restatements overwrite) and that `data_available_date` records when a value first became available
- **AND** it SHALL define whether `publish_date` is the first-disclosure or latest-revision date and report the proportion of records with an empty `publish_date`

### Requirement: Valuation History Point-In-Time Computation Is Documented
The research API documentation SHALL state that valuation history is computed point-in-time with respect to fundamental availability, including its restatement caveat.

#### Scenario: PIT computation is stated
- **WHEN** a maintainer reads the valuation history documentation
- **THEN** it SHALL state that each `as_of_date` point uses only financial facts whose `data_available_date` is on or before that date
- **AND** it SHALL note the caveat that, because only the latest revision per period is retained, point-in-time correctness holds for disclosure timing but not for restatements

#### Scenario: Percentile as-of semantics stated
- **WHEN** a maintainer reads the valuation percentile documentation
- **THEN** it SHALL state whether the percentile `as_of` value is computed point-in-time
