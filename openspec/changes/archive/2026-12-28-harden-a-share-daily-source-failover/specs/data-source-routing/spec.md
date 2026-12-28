## MODIFIED Requirements

### Requirement: Config-driven daily source circuit breakers

The system SHALL resolve daily source skip and half-open probe behavior from `routing.daily_behavior` rather than hard-coded per-source loops.

#### Scenario: Open stale breaker skips the source until a probe is due

- **WHEN** an index source has an open stale-coverage breaker for the expected trading day
- **THEN** later daily requests for that exchange and instrument type SHALL skip the source unless a configured skip-count probe is due

#### Scenario: Open transport-error breaker skips the source until a probe is due

- **WHEN** an index source has an open HTTP 403/429 breaker for the expected trading day
- **THEN** later daily requests for that exchange and instrument type SHALL skip the source unless a configured skip-count probe is due
- **AND** the skip SHALL NOT insert a request-level sleep into the daily update loop

#### Scenario: Disabled thresholds leave the chain unchanged

- **WHEN** `stale_source_circuit_breaker_threshold` or `transport_error_circuit_breaker_threshold` is `0`
- **THEN** the corresponding breaker SHALL NOT open
- **AND** the configured daily source chain SHALL be attempted in order
