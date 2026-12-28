## MODIFIED Requirements

### Requirement: Retries and profile-level limits SHALL be bounded and classified
The gateway SHALL retry only transient transport/DNS/timeout failures, HTTP 408/429, explicitly retryable 5xx, and bounded response parse/schema failures. It SHALL NOT retry configuration, 400, 401, 403, or 404 failures. Concurrency and requests-per-minute limits SHALL be enforced independently. Every provider resource SHALL default to a shared rolling limit of 58 requests per minute across all mapped profiles, workloads, and HTTP attempts. Profiles and business requests MAY define lower limits but MUST NOT raise or disable an inherited provider-resource limit. All limiter waits and transport attempts SHALL honor the request deadline and cancellation.

#### Scenario: Aggregate provider RPM is shared across profiles
- **WHEN** multiple profiles and workloads mapped to one provider resource collectively submit more than 58 HTTP attempts inside a rolling minute
- **THEN** the provider coordinator admits at most 58 attempts and queues the remainder until capacity expires from the rolling window

#### Scenario: Retry consumes provider RPM budget
- **WHEN** a provider attempt fails with a retryable error and the gateway schedules another attempt
- **THEN** the retry obtains a new provider-resource RPM admission and cannot bypass the shared quota

#### Scenario: Profile and business overrides may tighten only
- **WHEN** a profile or business request configures an RPM lower than its inherited parent limit
- **THEN** the lower business-scoped limit is enforced in addition to the provider-resource limit, and requests from multiple stages using the same `rate_limit_scope` share that business quota bucket

#### Scenario: Child override cannot exceed parent
- **WHEN** a profile or business request attempts to configure an RPM above its provider-resource or effective profile limit
- **THEN** the gateway rejects the configuration or request before network I/O

#### Scenario: Rate limit retries with backoff
- **WHEN** the provider returns 429 and retry budget and deadline remain
- **THEN** the gateway waits a bounded Retry-After/exponential backoff, passes through the shared RPM admission again, and retries while recording attempt count and rate-limit classification

#### Scenario: Authentication is not retried
- **WHEN** the provider returns 401 or 403
- **THEN** the gateway raises `authentication_error` without another provider request

#### Scenario: Shared concurrency cap
- **WHEN** more calls for one profile are submitted than its `max_concurrency`
- **THEN** excess calls wait on the shared profile limiter and no more than the configured number is in flight

#### Scenario: Cancellation and deadline are fail-closed
- **WHEN** a caller cancels while waiting for concurrency or RPM admission, backing off, or performing I/O, or the overall deadline expires
- **THEN** the gateway stops further attempts and raises `cancelled` or `deadline_exceeded` without returning partial data

### Requirement: Profile configuration is non-secret and fail-closed
The gateway SHALL load named profiles and provider-resource quota buckets from the project configuration, keep provider/base URL/model/capability settings configurable, default every profile to disabled, and reject a call before network I/O when the profile is disabled or required configuration is invalid. Provider resources SHALL default to 58 requests per minute, while profile RPM zero SHALL mean inheritance without an additional profile-local cap. API keys MUST be resolved only from the environment variable named by `api_key_env`; the gateway MUST reject missing keys and MUST NOT support anonymous fallback.

#### Scenario: Disabled profile makes no request
- **WHEN** a caller invokes `complete` for a profile with `enabled=false`
- **THEN** the gateway raises a classified configuration/disabled error before calling the transport

#### Scenario: Missing key fails closed
- **WHEN** an enabled profile names `QUOTE_LLM_API_KEY` but that environment variable is absent or empty
- **THEN** the gateway raises `authentication_error` before calling the transport

#### Scenario: Profile inherits provider RPM
- **WHEN** a profile sets `requests_per_minute=0` and its provider resource uses the default configuration
- **THEN** calls through the profile remain governed by the provider resource's shared 58 RPM ceiling

#### Scenario: URL normalization avoids duplicate version paths
- **WHEN** a profile base URL includes or omits a trailing `/v1` and its endpoint is `/v1/chat/completions`
- **THEN** the resolved URL contains exactly one `/v1` and only `http` or `https` schemes are accepted

## ADDED Requirements

### Requirement: RPM configuration and pressure SHALL be observable
The gateway SHALL expose safe diagnostics for configured provider, profile, and business RPM limits, the current provider rolling-window count, RPM-blocked waiters, and cumulative RPM admission wait without exposing credentials or prompt content.

#### Scenario: Provider snapshot reports RPM pressure
- **WHEN** requests are waiting because a provider-resource rolling-minute budget is exhausted
- **THEN** the coordinator snapshot reports the configured RPM, current window usage, blocked state or waiters, and cumulative wait duration

#### Scenario: Effective request limits are logged safely
- **WHEN** the gateway prepares a request with inherited or overridden RPM limits
- **THEN** the preparation log records numeric effective limits and workload identity but no API key, Authorization header, or prompt body
