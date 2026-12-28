## Why

The common LLM gateway currently starts its total request deadline before provider concurrency and RPM admission. Large batches can therefore exhaust the execution budget while waiting in a healthy queue, causing requests to begin with only seconds remaining and fail predictably even though provider capacity becomes available.

## What Changes

- Separate bounded admission queue time from provider execution and retry time.
- Start the existing `timeout_seconds` execution budget only after the request first acquires all limiter and provider leases and is ready to send HTTP traffic.
- Add a configurable `queue_timeout_seconds` with profile defaults and per-request override so queued work remains bounded and cancellable.
- Preserve retry, cooldown, RPM, adaptive concurrency, and lease-release guarantees while reporting queue and execution timing separately.
- Update CNInfo title classification and all other common-gateway consumers automatically through the shared client behavior.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `common-llm-gateway`: Define separate queue-admission and provider-execution timeout semantics for every common LLM request.

## Impact

The change affects `utils/llm` request/profile models, limiter and provider admission orchestration, gateway logs and tests, and common LLM documentation. Existing callers remain source-compatible; optional business overrides can set a shorter or longer queue timeout without changing provider execution limits.
