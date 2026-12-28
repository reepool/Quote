## MODIFIED Requirements

### Requirement: Announcement titles are classified semantically
The system SHALL classify bounded announcement-title chunks through the common LLM
gateway with configurable bounded concurrency, exact response identity validation, and
deterministic merge behavior.

#### Scenario: Multiple independent chunks are available
- **WHEN** a discovery batch produces more than one bounded title-classification chunk
- **THEN** up to the configured concurrency may execute simultaneously
- **AND** results are validated and merged according to original chunk identity rather
  than response completion order

#### Scenario: One concurrent request fails
- **WHEN** one chunk fails transport, timeout, schema, or identity validation
- **THEN** only events represented by that chunk receive retryable errors
- **AND** successful chunks remain eligible to produce candidate or rejected evidence

#### Scenario: Full-document extraction runs concurrently elsewhere
- **WHEN** title classification uses its dedicated concurrent profile
- **THEN** full-document semantic extraction retains its existing independent profile
  and concurrency limit
