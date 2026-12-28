## Why

The common LLM gateway currently coordinates concurrency across an account but only applies requests-per-minute limits per profile, allowing multiple business profiles that share one provider account and model to exceed the provider's aggregate quota. Grok 4.5 is limited to 60 requests per minute, so the platform needs a shared RPM gate with a conservative default of 58 and explicit, bounded business overrides.

## What Changes

- Add provider-resource/account-level RPM governance shared by every profile and workload using that resource.
- Set the common provider-resource RPM default to 58 requests per rolling minute.
- Preserve profile-level limits and add request/business-level overrides that may tighten, but never exceed, the provider-resource hard RPM limit.
- Keep concurrency and RPM as independent controls: adaptive concurrency responds to latency and 429/503 congestion while the RPM gate smooths request admission.
- Expose effective RPM limits and wait diagnostics in safe configuration and orchestration observability.
- Update the common LLM architecture/configuration documentation and unit tests for inheritance, overrides, aggregate sharing, deadlines, and explicit disable semantics.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `common-llm-gateway`: Require provider-resource shared RPM governance, a default limit of 58 RPM, and bounded profile/business override precedence.

## Impact

- Affects `utils/llm` configuration models, limiter registry, client admission flow, and orchestration snapshots.
- Updates `config/11_llm.json` so all Grok profiles sharing the configured account are protected by one 58 RPM budget.
- Adds optional request metadata/business parameters for lower RPM overrides without changing existing LLM response schemas.
- Requests may wait longer before network submission when the shared rolling-minute budget is exhausted; existing total deadlines remain authoritative.
