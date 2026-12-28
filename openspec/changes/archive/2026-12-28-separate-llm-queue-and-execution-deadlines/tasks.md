## 1. Public Timeout Contract

- [x] 1.1 Add profile and request `queue_timeout_seconds` configuration with validation, safe serialization, defaults, and per-business override precedence.
- [x] 1.2 Update the common gateway requirements and architecture documentation to distinguish queue, execution, attempt, and scheduler deadlines.

## 2. Gateway Timing Implementation

- [x] 2.1 Refactor initial limiter/provider admission so it uses the queue deadline and starts the execution deadline only after all leases are acquired.
- [x] 2.2 Keep retry admission, backoff, provider attempts, cancellation, and lease release bounded by the remaining execution deadline.
- [x] 2.3 Add redacted queue-wait and execution timing logs that make admission saturation distinguishable from provider latency.

## 3. Verification

- [x] 3.1 Add unit tests proving long initial queue waits preserve the full provider execution budget.
- [x] 3.2 Add unit tests for queue timeout, execution timeout, retries, cancellation, RPM admission, and lease cleanup.
- [x] 3.3 Run focused common LLM, orchestration, and CNInfo title-classification regression tests.
- [x] 3.4 Validate the OpenSpec change strictly and review the final diff for compatibility and unrelated changes.
