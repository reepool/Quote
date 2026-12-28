## Context

Quote already has a provider-neutral `utils.llm` gateway for one structured LLM
request, but long-running business jobs still own their own loops, semaphores, retry
timing, and client lifecycle. The current CNInfo company-action workflow waits for one
event to finish title selection, document preparation, extraction, verification, and
persistence before starting the next event. Other announcement-reading workflows face
the same idle time while the provider takes minutes to respond.

The provider account permits at most 60 concurrent requests. A practical bulk target is
50, leaving ten slots for health checks, operator requests, and short interactive work.
Profile-local semaphores are insufficient because two profiles configured at 50 can
open 100 requests. Resource classes also have different limits: PDF/OCR parsing is CPU
and memory intensive and should remain at eight workers, while SQLite has one effective
writer.

The host has 16 CPU cores, 31 GiB RAM, a 1024 file-descriptor limit, and an HTTP client
whose default connection limit is 100. A synthetic 50-request payload test used about
208 MiB RSS and preserved distinct identities, so 50 waiting LLM calls are viable. This
does not justify 50 simultaneous PDF parses or database writers.

## Goals / Non-Goals

**Goals:**

- Enforce one provider/account concurrency budget across all local profiles and client
  instances, with a hard ceiling of 60 and a default bulk target of 50.
- Provide small reusable async primitives for bounded queues, backpressure, resource
  leases, fair scheduling, cancellation, recovery, and aggregate metrics.
- Make HTTP connection ownership and shutdown explicit and prevent leaked clients.
- Let business pipelines overlap independent work while retaining exact request and
  artifact identity when results complete out of order.
- Support incremental adoption without changing `LlmClient.complete()` for direct calls.

**Non-Goals:**

- Moving announcement discovery, attachment retrieval, PDF/OCR parsing, prompts,
  schemas, evidence validation, approval, or database persistence into `utils.llm`.
- Building a declarative workflow engine or forcing all business pipelines into one
  fixed stage graph.
- Providing distributed rate limiting across unrelated application deployments. The
  production deployment must continue to run one scheduler/task executor per provider
  account unless a future external coordinator is introduced.
- Changing production financial facts, company-action truth policy, or factor reads.

## Decisions

### 1. Keep transport orchestration under `utils/llm`, not announcement semantics

Add public orchestration primitives below `utils/llm` because provider budgets, request
queues, client pools, retry cooldowns, and LLM metrics are shared by every semantic
workflow. Keep `research.announcements` as the source-neutral official-announcement
boundary. Business packages remain responsible for deciding which announcements to
search, download, parse, validate, and persist.

Alternative considered: put the complete announcement pipeline below `utils/llm`.
Rejected because it would couple a provider-neutral model gateway to CNInfo routing,
PDF storage, financial evidence rules, and business databases.

### 2. Use a process-wide provider/account coordinator with nested profile limits

Each enabled profile resolves a stable resource key from provider plus configured
account scope. Every call first acquires the provider/account lease and then the
profile-specific lease/RPM allowance. The provider ceiling is validated as no greater
than 60; bulk pipelines default to requesting at most 50 slots. Direct calls use the
same coordinator and cannot bypass the account budget.

Acquisition and release are cancellation-safe. A request deadline covers queue wait,
rate-limit wait, cooldown, HTTP attempts, and schema repair. The coordinator is shared
by all `LlmClient` instances in the process rather than being constructed per client.

Alternative considered: only increase each profile's semaphore to 50. Rejected because
profile totals can exceed the account ceiling and competing jobs can starve each other.

### 3. Fairness is enforced at admission, not by business-specific priorities

The provider coordinator maintains bounded per-workload admission queues and performs
weighted round-robin admission. The default weight is one. A reserved interactive lane
may use part of the ten-slot headroom, but no business may silently claim all 60 slots.
Queue names and weights are configuration, not hard-coded knowledge of company actions
or business profiles.

Alternative considered: one global FIFO semaphore. Rejected because a large historical
backfill could fill the wait queue and starve a short operational task.

### 4. Expose composable stage runners rather than a workflow DSL

The common package provides:

- immutable `WorkItem` identity and metadata;
- bounded async input/output queues;
- a `StageRunner` that invokes a caller callback with configurable worker count;
- resource leases supplied by named coordinators;
- standardized `StageOutcome` routing for success, retryable failure, terminal failure,
  cancellation, and skipped/idempotent work;
- queue depth, wait time, active count, latency, and outcome metrics.

The business adapter creates its own stage graph and owns payload types. Large document
bytes are referenced by immutable artifact IDs or paths rather than retained in generic
queues.

Alternative considered: adopt Celery, Temporal, or a new distributed workflow service.
Rejected for the current single-host scheduler because it adds operational dependencies
without solving a demonstrated distributed requirement.

### 5. Resource budgets remain independent

The common coordinator supports separate named resource pools. The initial defaults are
50 active bulk LLM requests, at most eight CPU-bound document parses, configurable
bounded document downloads, and one serial SQLite writer. Holding one resource lease
while waiting for an unrelated resource is prohibited; a stage must release its lease
before enqueueing the next stage.

This prevents slow writes or PDF work from consuming scarce provider slots and avoids
deadlocks caused by nested lease acquisition.

### 6. Client and transport ownership is explicit

Application-owned clients are created during startup and closed during shutdown.
Task-owned clients use an async context manager and close after all workers drain.
`httpx` pool limits are derived from the provider ceiling plus bounded headroom and are
validated against configured concurrency. Closing a pipeline cancels admissions,
drains or records pending work according to policy, closes owned transports, and emits
final metrics.

Alternative considered: rely on garbage collection for client cleanup. Rejected because
long jobs and repeated manual tasks can leak sockets and make failures nondeterministic.

### 7. Retry uses jitter and shared cooldown without duplicating business retries

The gateway remains the owner of transport, 429, retryable 5xx, and schema-repair
attempts. Exponential delay adds bounded random jitter. `Retry-After` or repeated 429/5xx
responses can place the provider/account key into a shared cooldown observed by every
profile. Pipeline stages may retry preparation or persistence failures, but MUST NOT
wrap an LLM call in an independent unbounded retry loop.

### 8. Identity and recovery are first-class

Every work item carries a stable business item key, run ID, stage sequence, attempt, and
idempotency key. LLM outcomes retain local/provider request IDs and request/input hashes.
The common layer does not write business checkpoints; it exposes deterministic outcomes
so the caller can persist stage completion before acknowledging work. Resume requeues
only work that lacks a committed terminal outcome.

## Risks / Trade-offs

- [Fifty live requests can trigger provider/CDN throttling] -> Validate at 10, 25, then
  50; observe 429, latency, disconnects, and cooldown behavior before making 50 the
  production default.
- [In-memory coordination cannot protect multiple application processes] -> Keep one
  scheduler/task executor per provider account and document this deployment invariant;
  add an external lease service only if multi-process execution becomes necessary.
- [Fair scheduling adds queue complexity] -> Keep one tested admission coordinator and
  expose only workload name/weight, not custom scheduler callbacks.
- [Out-of-order completion can attach responses to the wrong event] -> Require immutable
  item IDs, request hashes, stage sequence, and identity validation before persistence.
- [Large queues can exhaust memory] -> Bound every queue and pass artifact references,
  not document bytes or full model responses, between stages.
- [Cancellation can leave accepted work uncommitted] -> Stop admission first, let
  bounded in-flight work reach an outcome or deadline, and persist resumable status.

## Migration Plan

1. Add configuration models and validation for provider/account budgets, workload
   weights, queue sizes, transport pool limits, and named resource pools with conservative
   defaults.
2. Implement the process-wide coordinator, stage primitives, lifecycle, metrics, fake
   clock/transport support, and focused concurrency/cancellation tests.
3. Route existing `LlmClient.complete()` through the shared provider/account coordinator
   without changing its public request/response contract.
4. Add startup/shutdown ownership for application-scoped clients and context-managed
   ownership for task-scoped clients.
5. Migrate one business pipeline, beginning with CNInfo company actions, and validate at
   concurrency 10, 25, and 50.
6. Migrate other LLM workflows only after the first pipeline demonstrates stable identity,
   rate-limit, memory, and shutdown behavior.

Rollback disables orchestration for bulk tasks and restores the existing bounded direct
call path. The old public `complete()` contract remains available throughout migration.

## Open Questions

- Whether production will ever run multiple task processes against the same provider
  account. If yes, an external distributed lease must be designed before enabling that
  topology.
- Whether the ten-slot headroom should be statically reserved or dynamically borrowed
  after live validation. Initial implementation keeps it reserved.
- Which metrics backend will consume coordinator snapshots. Logging and task reports are
  required first; a metrics exporter can be added later without changing the contract.
