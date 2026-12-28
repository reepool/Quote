## Why

The common LLM gateway governs individual requests, but bulk semantic workflows still
build their own sequential loops, worker pools, connection lifecycles, and persistence
coordination. Slow model responses leave the application idle, while independently
configured profiles can exceed the provider account limit when multiple business jobs
overlap. A shared orchestration layer is now required so all LLM-assisted workflows can
use waiting time productively without coupling business semantics to transport code.

## What Changes

- Add provider-account resource coordination above profile limits, with a hard global
  concurrency ceiling of 60 and a default bulk target of 50.
- Add reusable bounded asynchronous pipeline primitives for named stages, queues,
  backpressure, immutable work identity, cancellation, recovery, and deterministic
  outcome routing.
- Add shared resource classes for LLM calls, document preparation, CPU-bound parsing,
  and serial persistence without forcing every stage to use the same concurrency.
- Add fair scheduling so title classification, document extraction, semantic
  verification, business-profile analysis, and future workflows share the same provider
  budget without profile-level overcommit or starvation.
- Add explicit `httpx` connection-pool sizing, task-owned or application-owned client
  lifecycle, retry jitter, provider cooldown, and aggregate metrics.
- Keep announcement acquisition, PDF/OCR logic, prompts, schemas, business validation,
  approval, and database writers outside `utils/llm`.
- Preserve the existing `LlmClient.complete()` contract for direct bounded calls while
  allowing business workflows to opt into orchestration incrementally.

## Capabilities

### New Capabilities
- `common-llm-work-orchestration`: Provider-wide resource budgets, bounded stage queues,
  fair scheduling, backpressure, lifecycle, recovery, and observability for reusable
  asynchronous LLM workflows.

### Modified Capabilities
- `common-llm-gateway`: Replace profile-only concurrency governance with combined
  provider-account and profile limits, explicit pooled transport lifecycle, jittered
  retries, and orchestration-compatible lineage and metrics.

## Impact

- Affected code: `utils/llm/`, `config/11_llm.json`, common configuration models, LLM
  gateway tests, application startup/shutdown integration, and future business adapters.
- Existing business prompts, schemas, evidence policies, announcement acquisition, and
  storage remain domain-owned and are not moved under `utils/llm`.
- The provider account limit is enforced across profiles and client instances, so two
  bulk jobs cannot each open 50 calls and exceed the confirmed account ceiling of 60.
- No database schema or production financial-fact read path is changed by this common
  capability.
