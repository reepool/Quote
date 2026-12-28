## ADDED Requirements

### Requirement: Bounded transient response recovery
The system SHALL retry CNInfo corporate-action loader failures that indicate a
transient network, JSON, or response-shape problem without increasing request
concurrency.

#### Scenario: Missing records key recovers
- **WHEN** an initial CNInfo response causes a missing `records` loader failure and a later bounded attempt succeeds
- **THEN** the successful table is normalized and no indeterminate result is persisted

#### Scenario: Retry attempts are exhausted
- **WHEN** every bounded attempt fails with a transient loader error
- **THEN** the endpoint remains indeterminate and the task continues with its checkpoint intact

### Requirement: Confirmed empty semantics remain stable
The system MUST preserve successful empty CNInfo responses as
`complete_no_events` and MUST NOT fabricate observations.

#### Scenario: Confirmed empty payload
- **WHEN** CNInfo returns a successful result with an empty `records` array
- **THEN** the endpoint is returned as `complete_no_events` without fallback data

### Requirement: Source-specific provenance remains isolated
The system MUST NOT insert TDX or other provider data into CNInfo corporate-action observations as part of retry recovery.

#### Scenario: CNInfo business fields remain missing
- **WHEN** CNInfo successfully returns rows whose ex-dates or economic fields are missing
- **THEN** those rows retain their CNInfo partial status and no other source is copied into them

### Requirement: Exhausted errors are diagnosable
The system SHALL report bounded non-sensitive response metadata when CNInfo loader retries are exhausted.

#### Scenario: Final malformed response
- **WHEN** the last retry still returns malformed JSON or an unsupported response shape
- **THEN** the endpoint error identifies the exception type and available result code, message, and payload keys
