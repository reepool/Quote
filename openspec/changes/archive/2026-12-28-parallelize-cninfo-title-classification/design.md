## Context

`LlmClient` already uses a shared async `httpx.AsyncClient`, a profile-wide semaphore,
RPM governance, independent request IDs, and independent schema validation. The CNInfo
classifier nevertheless awaits each chunk in a loop, while the active semantic profile
has `max_concurrency=1`.

## Decisions

### Use a dedicated profile

Add `corporate_action_title_classification` with the same provider and model but an
initial `max_concurrency=50`. Full-document extraction remains on
`semantic_extraction` with concurrency one.

### Use a bounded worker pool and merge deterministically

The classifier creates at most the configured number of worker coroutines. Workers pull
immutable request chunks from a queue, so a large batch does not create an unbounded
number of waiting tasks. Completed results are sorted by the original chunk index before
response validation and merge. Request payloads, idempotency hashes, event keys, and
announcement IDs never depend on completion order.

### Keep failures isolated

Transport or validation failure marks only events represented by the failed chunk as
retryable. Successful chunks remain usable. When a failed chunk contains multiple
events, the classifier performs a bounded second pass with one request per affected
event. This preserves the throughput benefit of bundled requests while preventing one
transient provider failure from permanently coupling unrelated events. Exact event and
announcement coverage is still required before an event produces evidence.

Retry attempts use the shared client's exponential backoff and jitter. The dedicated
title profile uses a larger base delay and one additional attempt than the original
initial setting because a burst of HTTP 503 responses should not be retried immediately
into the same provider pressure window.

The title classifier treats holder-group qualifiers such as "old shareholders" as
applicability uncertainty, not as proof of a different share class. Explicit share-class
markers remain eligible for scope mismatch. Explicit no-distribution observations are
handled by the deterministic applicability policy and do not require an ex-date search.

### Leave headroom below the provider maximum

The provider supports at most 60 concurrent requests. The default is 50 so operational
headroom remains available, while the operator parameter is bounded to 60. The dedicated
profile permits 60 requests per minute so the rate limiter does not silently cap the
initial 50-request wave. Reports retain request count, configured
concurrency, event errors, and aggregate latency evidence.

## Risks

- CDN throttling -> common gateway retry and RPM limits remain active; failed chunks are
  retryable and do not become evidence-unavailable.
- Response cross-wiring -> every response is validated against its captured immutable
  chunk and merged only in chunk-index order.
- Shared client lifecycle -> reuse the existing async transport connection pool; do not
  close the common client from the business classifier.
