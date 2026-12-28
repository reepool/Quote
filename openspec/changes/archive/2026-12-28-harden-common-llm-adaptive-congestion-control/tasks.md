## 1. Configuration And State

- [x] 1.1 Add backward-compatible provider-resource settings for congestion coalescing, sliding-window thresholds, classified decrease, and proportional recovery.
- [x] 1.2 Extend provider snapshots with congestion episodes, coalesced failures, recovery probes, window statistics, failure class, and controller state.

## 2. Adaptive Controller

- [x] 2.1 Implement bounded provider outcome tracking and failure classification.
- [x] 2.2 Coalesce correlated failures so one congestion episode applies at most one decrease.
- [x] 2.3 Implement immediate hard decrease for 429 and thresholded soft decrease for retryable transport/server failures.
- [x] 2.4 Implement quiet-period proportional recovery bounded by the configured target.
- [x] 2.5 Preserve fair admission, cooldown, cancellation, and deadline behavior while limits change.

## 3. Gateway Integration And Observability

- [x] 3.1 Verify every retryable provider attempt reports exactly one adaptive outcome and schema repair does not report congestion.
- [x] 3.2 Add redacted logs for congestion episodes, coalesced failures, holds, and recovery probes.
- [x] 3.3 Update production provider configuration with conservative intelligent-flow defaults.

## 4. Documentation

- [x] 4.1 Update the common LLM orchestration requirements with the intelligent congestion-control algorithm and operating guidance.
- [x] 4.2 Update the common LLM gateway documentation with configuration fields, snapshot semantics, and rollout guidance.

## 5. Verification

- [x] 5.1 Add deterministic tests for isolated soft failures, correlated failure bursts, hard throttles, repeated incidents, and classified cooldown.
- [x] 5.2 Add deterministic tests for proportional `6 -> 8 -> 11 -> 15` recovery and recovery interruption.
- [x] 5.3 Run focused LLM orchestration and gateway regression tests, syntax checks, JSON validation, and diff review.
