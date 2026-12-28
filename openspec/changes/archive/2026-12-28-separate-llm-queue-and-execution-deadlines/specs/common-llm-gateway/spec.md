## MODIFIED Requirements

### Requirement: Retries and profile-level limits SHALL be bounded and classified
The gateway SHALL retry only transient transport/DNS/timeout failures, HTTP 408/429, explicitly retryable 5xx, and bounded response parse/schema failures. It SHALL NOT retry configuration, 400, 401, 403, or 404 failures. Concurrency and requests-per-minute limits SHALL be shared by profile. Initial profile, business-rate, and provider admission waits SHALL honor a separately configurable finite positive queue timeout and cancellation, and SHALL NOT consume the provider execution deadline. The execution deadline SHALL start only after the first attempt has acquired all required admission leases and is ready to send provider traffic. Provider I/O, parsing, backoff, and later retry admission SHALL remain bounded by the execution deadline.

#### Scenario: Rate limit retries with backoff
- **WHEN** the provider returns 429 and retry budget and execution deadline remain
- **THEN** the gateway waits a bounded Retry-After/exponential backoff and retries, recording attempt count and rate-limit classification

#### Scenario: Authentication is not retried
- **WHEN** the provider returns 401 or 403
- **THEN** the gateway raises `authentication_error` without another provider request

#### Scenario: Shared concurrency cap
- **WHEN** more calls for one profile are submitted than its `max_concurrency`
- **THEN** excess calls wait on the shared profile limiter and no more than the configured number is in flight

#### Scenario: Initial queue wait does not consume execution time
- **WHEN** a request waits for profile, RPM, or provider admission but is admitted before `queue_timeout_seconds`
- **THEN** its full `timeout_seconds` execution budget is available when the first provider attempt is ready to send

#### Scenario: Queue timeout remains fail-closed
- **WHEN** a request cannot acquire all required initial admission leases before `queue_timeout_seconds`
- **THEN** the gateway raises `deadline_exceeded`, withdraws the waiter, releases any partial leases, and sends no provider request

#### Scenario: Cancellation and execution deadline are fail-closed
- **WHEN** a caller cancels while waiting, backing off, or performing I/O, or the queue or execution deadline expires
- **THEN** the gateway stops further attempts and raises `cancelled` or `deadline_exceeded` without returning partial data
