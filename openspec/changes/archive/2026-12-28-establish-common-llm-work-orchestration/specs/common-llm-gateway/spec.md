## MODIFIED Requirements

### Requirement: Retries and profile-level limits SHALL be bounded and classified
The gateway SHALL retry only transient transport/DNS/timeout failures, HTTP 408/429, explicitly retryable 5xx, and bounded response parse/schema failures. It SHALL NOT retry configuration, 400, 401, 403, or 404 failures. Concurrency and requests-per-minute limits SHALL be shared by profile, every profile SHALL also acquire the shared provider/account coordinator, and the combined provider/account ceiling MUST NOT exceed 60. Backoff SHALL include bounded jitter, and Retry-After or repeated throttling MAY activate a provider/account cooldown shared across profiles. All queue waits, limiter waits, cooldowns, and transport attempts SHALL honor the request deadline and cancellation.

#### Scenario: Rate limit retries with jittered backoff
- **WHEN** the provider returns 429 and retry budget and deadline remain
- **THEN** the gateway waits a bounded Retry-After or jittered exponential backoff, applies any shared provider cooldown, retries, and records attempt count and rate-limit classification

#### Scenario: Authentication is not retried
- **WHEN** the provider returns 401 or 403
- **THEN** the gateway raises `authentication_error` without another provider request

#### Scenario: Shared profile and provider concurrency caps
- **WHEN** requests from one or more profiles exceed either a profile limit or their common provider/account limit
- **THEN** excess calls wait on the corresponding shared limiter and neither configured cap is exceeded

#### Scenario: Cancellation and deadline are fail-closed
- **WHEN** a caller cancels while queued, waiting on a limiter, cooling down, backing off, or performing I/O, or the overall deadline expires
- **THEN** the gateway stops further attempts, releases any acquired leases, and raises `cancelled` or `deadline_exceeded` without returning partial data

## ADDED Requirements

### Requirement: HTTP transport ownership SHALL be explicit and pool capacity SHALL be validated
Every `LlmClient` SHALL use either an application-owned transport closed at application shutdown or a task-owned transport closed through async context management or explicit `close()`. Connection-pool limits SHALL be configured consistently with provider concurrency and bounded headroom. Creating repeated clients MUST NOT silently create unclosed pools.

#### Scenario: Task-owned client closes its pool
- **WHEN** a task exits its async client context after success, failure, or cancellation
- **THEN** the owned HTTP transport is closed after in-flight work is settled and no worker retains the client

#### Scenario: Pool smaller than configured concurrency fails early
- **WHEN** HTTP active-connection capacity is configured below the provider concurrency needed by that client without an explicit lower client cap
- **THEN** configuration validation fails before the bulk job starts

### Requirement: Gateway calls SHALL preserve orchestration lineage
The gateway SHALL accept caller-provided workload, business item, stage, run, and idempotency metadata without sending that metadata to the model. Responses and classified failures SHALL return the local request identity and request hash needed to correlate out-of-order outcomes, while business payload semantics remain caller-owned.

#### Scenario: Concurrent outcomes remain correlatable
- **WHEN** many orchestrated requests complete out of order
- **THEN** every response or error can be correlated to its workload, run, stage, and business item without inspecting prompt text
