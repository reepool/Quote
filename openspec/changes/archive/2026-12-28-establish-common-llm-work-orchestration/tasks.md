## 1. Configuration And Public Contracts

- [x] 1.1 Extend common LLM configuration models with provider/account resource keys, a validated hard ceiling no greater than 60, default bulk target 50, workload weights, queue capacities, HTTP pool limits, and named resource budgets.
- [x] 1.2 Add immutable public work-item, stage-outcome, resource-snapshot, and classified orchestration error models without importing any business module.
- [x] 1.3 Export the supported orchestration contracts from `utils.llm` and document that announcement acquisition, parsing, prompts, validation, and persistence remain caller-owned.

## 2. Provider And Resource Coordination

- [x] 2.1 Implement a process-wide provider/account coordinator shared across profiles and `LlmClient` instances, with cancellation-safe acquire/release and deadline-aware waiting.
- [x] 2.2 Implement bounded per-workload admission queues and deterministic fair scheduling with configurable weights and reserved operational headroom.
- [x] 2.3 Implement independent named resource pools for LLM calls, document downloads, CPU parsing, and serial persistence, including protection against holding unrelated nested leases.
- [x] 2.4 Add shared provider cooldown handling for Retry-After and repeated throttling/server failures.

## 3. Pipeline Primitives

- [x] 3.1 Implement bounded async stage queues with explicit close, drain, cancellation, and backpressure behavior.
- [x] 3.2 Implement a business-neutral stage runner that invokes caller callbacks, preserves immutable identity, and routes success, retryable failure, terminal failure, skipped, and cancelled outcomes.
- [x] 3.3 Add helpers for task groups, coordinated shutdown, resumable uncommitted outcomes, and aggregate stage/coordinator snapshots.
- [x] 3.4 Ensure generic queues support artifact references and do not require buffering document bytes or complete prompts/responses.

## 4. Gateway Integration And Lifecycle

- [x] 4.1 Route every `LlmClient.complete()` call through the shared provider/account coordinator while retaining existing profile concurrency/RPM enforcement and public request/response behavior.
- [x] 4.2 Add bounded jitter to retry delays and make limiter, cooldown, retry, and transport waits consume the same request deadline.
- [x] 4.3 Add explicit application-owned and task-owned client/transport lifecycle, async context management, idempotent close, and startup/shutdown integration.
- [x] 4.4 Validate HTTP connection-pool capacity against configured provider/client concurrency and keep file-descriptor use within a documented bound.
- [x] 4.5 Preserve workload, run, stage, business-item, idempotency, request ID, and request/input hash lineage in both successful and failed outcomes without sending orchestration metadata to the model.

## 5. Observability And Operations

- [x] 5.1 Add redacted per-provider, workload, and stage metrics for queue depth, active work, admission wait, latency, retry, cooldown, success, failure, cancellation, and shutdown state.
- [x] 5.2 Add periodic aggregate progress logging suitable for long bulk jobs without logging full prompts, responses, secrets, or one Telegram message per item.
- [x] 5.3 Document the single scheduler/task-executor deployment invariant for one provider account and the limitation that the first version is not a distributed cross-process limiter.

## 6. Verification And Rollout

- [x] 6.1 Add deterministic unit tests for shared cross-profile ceilings, fairness, cancellation, deadlines, cooldowns, lease release, and bounded backpressure using fake clocks/transports.
- [x] 6.2 Add lifecycle tests proving repeated tasks close clients, active connection counts remain bounded, and shutdown leaves committed work durable and uncommitted work resumable.
- [x] 6.3 Add identity tests with out-of-order responses and duplicate resume items to prove no cross-item result attachment or duplicate write acknowledgement.
- [x] 6.4 Run local synthetic 10, 25, and 50 request benchmarks and record latency, memory, file descriptors, queue metrics, and correctness of unique IDs/hashes.
- [x] 6.5 Keep an orchestration-disable rollback path to the existing bounded direct-call behavior until the first migrated business pipeline passes live validation.
