## ADDED Requirements

### Requirement: Retryable gateway outcomes SHALL feed the shared adaptive controller exactly once
For each provider attempt, the common gateway SHALL report a retryable provider outcome to the shared coordinator at most once. The gateway SHALL provide the error class, status code when known, and Retry-After delay when available, while business adapters MUST NOT implement independent provider concurrency control.

#### Scenario: One timeout produces one controller outcome
- **WHEN** one transport attempt times out and the exception crosses nested gateway handlers
- **THEN** the provider coordinator receives exactly one retryable failure report for that attempt

#### Scenario: Schema repair does not report provider congestion
- **WHEN** a 200 response contains invalid JSON or fails the business response schema
- **THEN** the gateway may perform bounded repair but does not report a provider congestion failure

#### Scenario: Business pipelines share the controller
- **WHEN** different business workflows use profiles mapped to the same provider/account resource
- **THEN** all gateway attempts use the same adaptive controller without importing business-specific logic into `utils.llm`
