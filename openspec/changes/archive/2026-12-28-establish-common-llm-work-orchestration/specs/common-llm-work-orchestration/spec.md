## ADDED Requirements

### Requirement: Provider account concurrency SHALL be coordinated globally within the application process
The orchestration layer SHALL resolve every LLM request to a provider/account resource key and SHALL enforce one shared in-process hard concurrency ceiling across all profiles, clients, and business workflows using that key. The configured ceiling MUST NOT exceed 60, and the default bulk-work admission target SHALL be 50 so operational headroom remains available. Direct `LlmClient.complete()` calls and orchestrated calls MUST use the same coordinator.

#### Scenario: Two profiles share one provider ceiling
- **WHEN** two business jobs submit 50 requests each through different profiles mapped to the same provider/account key
- **THEN** the combined in-flight count never exceeds the configured provider ceiling and neither profile bypasses the shared coordinator

#### Scenario: Invalid provider ceiling fails configuration
- **WHEN** configuration sets a provider/account concurrency ceiling above 60
- **THEN** configuration loading fails before any provider request is made

#### Scenario: Bulk work preserves operational headroom
- **WHEN** a bulk pipeline uses default settings
- **THEN** it admits at most 50 concurrent LLM calls even though the provider hard ceiling is 60

### Requirement: Admission SHALL be fair across workloads
The provider coordinator SHALL use bounded workload queues and fair admission so a large backfill cannot indefinitely starve another enabled workload. Workload weights and reserved capacity SHALL be configuration rather than business-specific code, and cancellation or deadline expiry while queued SHALL remove the item without consuming a provider lease.

#### Scenario: Short task progresses during a backfill
- **WHEN** a historical backfill has a continuously non-empty queue and a second workload submits eligible requests
- **THEN** the second workload receives provider admissions according to configured fairness without waiting for the backfill queue to empty

#### Scenario: Cancelled waiter consumes no slot
- **WHEN** a queued request is cancelled before admission
- **THEN** it is removed or skipped safely and the active provider count is unchanged

### Requirement: Reusable pipeline stages SHALL be bounded and business-neutral
The common package SHALL provide immutable work identity, bounded async queues, configurable stage workers, standardized stage outcomes, cancellation propagation, and metrics without importing announcement, PDF, financial, or database business modules. Queue payloads SHALL support immutable artifact references so callers are not required to buffer document bytes in memory.

#### Scenario: Backpressure stops unbounded production
- **WHEN** a downstream stage reaches its configured queue capacity
- **THEN** upstream producers wait or apply an explicit caller policy instead of accumulating unbounded work in memory

#### Scenario: Business callback retains payload ownership
- **WHEN** a company-action or business-profile pipeline defines a stage callback and payload type
- **THEN** the common runner executes and routes its outcome without interpreting the prompt, document, schema fields, approval status, or persistence model

### Requirement: Resource classes SHALL use independent budgets
The orchestration layer SHALL support separate named resource pools for LLM calls, document downloads, CPU-bound parsing, and persistence. A stage MUST release its current resource lease before waiting to acquire an unrelated downstream resource. Initial production configuration SHALL permit up to 50 bulk LLM calls, no more than eight PDF/OCR parsing workers, and one serial SQLite writer unless a storage backend explicitly supports a different write policy.

#### Scenario: Slow PDF parsing does not occupy LLM slots
- **WHEN** eight documents are being parsed and additional LLM-ready work exists
- **THEN** LLM work may use available provider slots independently and no parsing worker holds a provider lease while parsing

#### Scenario: SQLite writes are serialized
- **WHEN** many LLM results complete out of order and become ready for persistence
- **THEN** they enter a bounded writer queue and at most one SQLite write consumer commits them at a time

### Requirement: Work identity SHALL survive out-of-order completion
Every orchestrated item SHALL carry a stable business item key, run ID, stage name and sequence, attempt number, and idempotency key. LLM outcomes SHALL retain request IDs, request/input hashes, provider request identity when available, and the originating item key. A consumer MUST verify identity before committing an outcome.

#### Scenario: Responses complete in a different order
- **WHEN** requests for two instruments finish in the reverse order from submission
- **THEN** each response remains attached to its original business item and cannot be persisted under the other instrument or event

#### Scenario: Duplicate resume item is idempotent
- **WHEN** resume submits an item whose terminal stage outcome has already been committed under the same identity and input hash
- **THEN** the pipeline reports it as already completed and does not repeat the business write

### Requirement: Lifecycle and shutdown SHALL be explicit
Application-owned coordinators and clients SHALL be created during application startup and closed during shutdown. Task-owned orchestrators SHALL support async context management. Shutdown SHALL stop new admission, cancel or drain work according to a declared policy, release all resource leases, close owned HTTP transports, and emit a final outcome summary.

#### Scenario: Repeated manual tasks do not leak clients
- **WHEN** multiple manual bulk jobs start and finish sequentially
- **THEN** every task-owned client and worker set is closed and socket/resource counts do not grow without bound

#### Scenario: Shutdown during active work is resumable
- **WHEN** application shutdown begins while items are queued and calls are in flight
- **THEN** new admission stops, committed outcomes remain durable, uncommitted items remain eligible for resume, and all acquired leases are released

### Requirement: Retry and cooldown SHALL be shared and bounded
Provider transport retries SHALL use deadline-aware exponential backoff with bounded jitter. Retry-After or repeated provider throttling/server failures SHALL establish a shared provider/account cooldown observed by all profiles. Pipeline code MUST NOT add an independent unbounded retry loop around gateway calls.

#### Scenario: Provider throttling cools all profiles
- **WHEN** one profile receives a retryable provider throttle that activates shared cooldown
- **THEN** new requests for the same provider/account key wait for the cooldown while unrelated provider keys remain unaffected

#### Scenario: Deadline expires during backoff
- **WHEN** the remaining request deadline is shorter than the required cooldown or retry delay
- **THEN** the request fails as deadline exceeded without another provider attempt

### Requirement: Orchestration SHALL expose aggregate operational metrics
The orchestration layer SHALL expose per-provider, per-workload, and per-stage queue depth, active count, admission wait, execution latency, success, retry, failure, cancellation, and cooldown metrics. Metrics and logs MUST preserve identifiers needed for correlation while excluding API keys, authorization headers, and full sensitive prompts or responses.

#### Scenario: Operator can diagnose a slow batch
- **WHEN** a bulk job is running slowly
- **THEN** its progress output distinguishes provider queue wait, LLM execution, document parsing, persistence backlog, retries, and failures

#### Scenario: Metrics remain redacted
- **WHEN** a request fails after authentication and document content were supplied
- **THEN** metrics and ordinary logs contain hashes and IDs but no secret or complete prompt/response body
