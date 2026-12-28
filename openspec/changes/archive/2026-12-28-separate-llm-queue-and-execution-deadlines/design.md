## Context

`LlmClient.complete()` currently records `started` before profile, business RPM, and provider-resource admission, then derives one absolute deadline from that timestamp. In the observed CNInfo title-classification batch, 241 network requests shared 50 provider slots and slow responses took several minutes. Requests in later waves reached `_send_attempt()` with only seconds left even though they had spent most of their budget waiting for a legitimate slot.

The gateway already has cancellation-safe profile limiters and a fair provider coordinator. The defect is the clock model, not missing concurrency control.

## Goals / Non-Goals

**Goals:**

- Bound queue admission independently from provider execution.
- Start the execution/retry deadline only after the first complete admission lease is acquired.
- Keep every queue wait cancellable and finite.
- Preserve shared concurrency, RPM, cooldown, adaptive control, retry classification, and lease safety.
- Expose enough timing in logs to distinguish queue saturation from provider latency.

**Non-Goals:**

- Removing all business-level batch or pipeline deadlines.
- Increasing provider concurrency or RPM limits.
- Changing retryable HTTP classifications or CNInfo title-selection semantics.
- Allowing unbounded queued tasks.

## Decisions

1. Add `queue_timeout_seconds` to `LlmProfile` and `LlmRequest`. A request override wins, otherwise the profile value applies. The profile default is 3600 seconds so a bounded historical batch can wait through several slow waves without inheriting an infinite queue.
2. Keep `timeout_seconds` as one execution/retry budget, but start its clock after the first attempt obtains profile, business, fallback, and provider coordinator admission. This directly fixes the observed failure while retaining a total bound for HTTP, parsing, backoff, and later retries.
3. Before the first provider send, all admission APIs receive the initial queue deadline. After execution starts, retry admission consumes and is bounded by the one existing execution deadline; it does not receive a fresh queue or execution budget. A retry therefore cannot outlive the request, while the initial healthy queue no longer steals execution time.
4. Log `queue_timeout_seconds`, first-admission wait, execution remaining, and total latency separately. Existing response `latency_ms` remains wall-clock latency for compatibility.
5. Preserve the existing `deadline_exceeded` public classification for both queue and execution expiry, but add safe diagnostic phase context in logs rather than changing public error codes.

## Risks / Trade-offs

- [Risk] Wall-clock duration can increase because queue time no longer consumes execution time. -> Keep queue wait bounded and let schedulers retain their own task deadlines and kill switches.
- [Risk] A 3600-second default is too long for interactive calls. -> Interactive businesses can override `queue_timeout_seconds`; direct calls normally face little queueing and remain cancellable.
- [Risk] Later retry admission still consumes remaining execution time. -> This intentionally prevents repeated retries from extending a request indefinitely; only initial batch queue starvation is excluded.
- [Risk] Existing tests assume queue wait consumes `timeout_seconds`. -> Update the contract tests explicitly and retain separate tests for queue expiry, execution expiry, cancellation, and lease release.

## Migration Plan

1. Add model/config fields with backward-compatible defaults.
2. Refactor the client deadline initialization and add timing logs.
3. Update gateway and orchestration tests.
4. Update common LLM requirements and architecture documents.
5. Restart the application and rerun only `retry_failed_stage` CNInfo events; no database migration is required.

Rollback consists of reverting the client/model/document changes. No persisted data format changes are introduced.

## Open Questions

None. Business-specific queue overrides can be added later without changing the public model.
