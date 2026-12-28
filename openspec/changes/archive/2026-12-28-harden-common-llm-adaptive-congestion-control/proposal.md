## Why

The common LLM provider coordinator currently reacts to every retryable request failure independently. Correlated transport failures from one provider incident can therefore multiply the downshift within the same second, while recovery advances only one slot after many slow requests, leaving healthy bulk work underutilized long after an incidental fault.

## What Changes

- Replace per-request multiplicative downshift with provider-level congestion episodes that coalesce correlated failures inside a bounded window.
- Classify 429 throttles separately from 502/503/52x, timeouts, and transport failures, with hard and soft decrease policies.
- Add a bounded sliding outcome window so isolated transport faults are observed without immediately collapsing concurrency.
- Add proportional probe recovery so stable limits recover through steps such as `6 -> 8 -> 11 -> 15`, with probation and rollback when the probe fails.
- Expose congestion episode, recovery, failure-window, and effective-limit diagnostics in provider snapshots and logs.
- Keep the public `LlmClient.complete()` contract and all business pipelines unchanged; configuration controls the shared behavior.
- Update the public LLM orchestration requirements and operating documentation.

## Capabilities

### New Capabilities
- `adaptive-llm-congestion-control`: Provider-wide failure coalescing, classified decrease, sliding-window stability evaluation, probe recovery, and observable congestion state.

### Modified Capabilities
- `common-llm-gateway`: Retryable provider outcomes must feed the shared adaptive controller without duplicate reporting or business-specific flow-control logic.

## Impact

- Affected code: `utils/llm/models.py`, `utils/llm/client.py`, and `utils/llm/orchestration/`.
- Affected configuration: provider-resource adaptive congestion settings in `config/11_llm.json`.
- Affected observability: provider snapshots and common LLM logs gain additional non-secret fields.
- Affected documentation: common LLM gateway and orchestration requirements.
- No database schema, business prompt, structured response schema, or production financial data contract changes.
