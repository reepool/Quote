## ADDED Requirements

### Requirement: Correlated provider failures SHALL form one congestion episode
The shared provider coordinator SHALL coalesce retryable failures occurring within a configured congestion window. Every raw failure SHALL remain observable, but at most one concurrency decrease SHALL be applied per provider/account key during one episode.

#### Scenario: Three simultaneous transport failures decrease once
- **WHEN** three transport failures are reported for the same provider/account key within the coalescing window
- **THEN** the coordinator records three raw failures, one congestion episode, two coalesced failures, and only one concurrency decrease

#### Scenario: A later incident can decrease again
- **WHEN** another qualifying failure occurs after the congestion window expires
- **THEN** the coordinator opens a new congestion episode and may apply one additional decrease

### Requirement: Throttles and transient transport failures SHALL use classified decrease policies
The coordinator SHALL treat HTTP 429 or `rate_limit_error` as a hard congestion signal and SHALL treat retryable 408, 5xx, timeout, DNS, and transport failures as soft signals. Hard signals SHALL decrease immediately. Soft signals SHALL decrease only when both a configured minimum count and failure-rate threshold are reached in the bounded outcome window. Parse and schema validation errors MUST NOT change provider concurrency.

#### Scenario: One isolated transport failure does not collapse concurrency
- **WHEN** one soft transport failure occurs among otherwise successful requests and the soft threshold is not met
- **THEN** the request remains retryable and observable but the effective bulk concurrency is unchanged

#### Scenario: Repeated soft failures trigger one gentle decrease
- **WHEN** the bounded outcome window reaches the configured soft-failure count and rate threshold
- **THEN** the coordinator applies the soft decrease ratio once and opens a congestion episode

#### Scenario: A 429 is handled immediately
- **WHEN** the provider returns 429 with a Retry-After value
- **THEN** the coordinator immediately applies the hard decrease ratio and holds new admissions for at least the Retry-After duration

#### Scenario: A 429 upgrades an active soft episode
- **WHEN** a soft congestion episode is active and the provider then returns 429
- **THEN** the coordinator upgrades the same episode to the hard target calculated from the episode's initial limit, without repeatedly multiplying the already-reduced limit

### Requirement: Stable providers SHALL recover through proportional probes
After a decrease, the coordinator SHALL increase concurrency only after congestion cooldown, a configured quiet interval without retryable failures, and a configured number of successful responses. Recovery SHALL use a configurable multiplicative growth factor bounded by the configured bulk target.

#### Scenario: A reduced limit recovers from six to fifteen
- **WHEN** the effective limit is 6, the recovery growth factor is approximately 1.33, and each recovery gate is satisfied without another failure
- **THEN** successive recovery probes produce limits of 8, 11, and 15 without exceeding the configured target

#### Scenario: A new incident pauses recovery
- **WHEN** a qualifying congestion episode occurs during recovery
- **THEN** the coordinator applies the classified decrease, resets the success streak, and requires a new quiet interval before another probe

### Requirement: Adaptive state SHALL be observable without secrets
Provider snapshots and logs SHALL distinguish raw retryable failures, congestion episodes, coalesced failures, recovery probes, effective and configured limits, sliding-window requests and failures, last failure class, cooldown, and controller state. These diagnostics MUST NOT contain credentials or prompt/response bodies.

#### Scenario: Operator can explain a temporary low limit
- **WHEN** a task is running below its configured pipeline concurrency
- **THEN** the provider snapshot identifies whether the cause is cooldown, a soft or hard congestion episode, queued admissions, or a recovery probe
