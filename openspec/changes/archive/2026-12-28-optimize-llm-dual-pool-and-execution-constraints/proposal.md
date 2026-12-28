## Why

Live apples-to-apples evaluation of the four active LLM sources (`deepseek:deepseek-flash`, `scorpio:deepseek-flash`, `scorpio:grok-4.7`, `zai:glm-5.3-flash`) on real 2025 A-share annual report extraction and independent source review revealed two structural mismatches in the current single-pool (`shared_semantic`) configuration and gateway execution constraints:

1. **Workload/model mismatch**: `scorpio:grok-4.7` is the only model that achieved 100% (11/11) finding recall on independent source review, yet timed out even at 540s on full extraction and costs ~10x more; meanwhile `scorpio:deepseek-flash` (backed by 3 independent upstreams) and `zai:glm-5.3-flash` are far more cost-effective for extraction/selection/classification once configured with adequate output headroom, reasoning depth, and timeouts.
2. **Compound execution constraints**: Multiple hard-coded or overly tight constraints across `config/13_llm.json`, `utils/llm/client.py`, `utils/llm/models.py`, `utils/llm/budget.py`, and `utils/llm/orchestration/pool.py` silently choke high-concurrency and long-running reasoning calls—including missing `response_truncated` failover, a 16,384 output-token admission ceiling in `LlmRunBudget`, 90s `queue_timeout_seconds`, 300s `attempt_timeout_seconds`, routed hop timeout division starving hop 1, `max(...)` instead of `sum(...)` HTTP connection-pool sizing across concurrent providers, and missing JSON deserialization for `disable_thinking` / `min_output_tokens`.

## What Changes

- **Dual-pool load-balancing architecture (`config/13_llm.json`)**:
  - Refactor `shared_semantic` (routes `semantic_extraction`, `corporate_action_title_classification`) into a cost-effective, high-throughput extraction/selection/classification pool containing `scorpio:deepseek-flash` (weighted primary), `zai:glm-5.3-flash` (tuned reasoning effort for balanced speed/quality), and `deepseek:deepseek-flash` (high-reliability official anchor/failover). Remove `scorpio:grok-4.7` from `shared_semantic`.
  - Introduce a dedicated `workpaper_review` pool and logical route `workpaper_review` for deep-reasoning independent source review, with `scorpio:grok-4.7` (`reasoning_effort: "high"`) as weighted primary and `deepseek:deepseek-flash` + `scorpio:deepseek-flash` as failover backups (excluding `zai:glm-5.3-flash`).
- **Tailored high-capacity configuration for `scorpio:deepseek`**:
  - Scale `provider_resources["scorpio:deepseek"]` to `requests_per_minute: 30`, `hard_max_concurrency: 60`, `default_bulk_concurrency: 54`, `reserved_concurrency: 6`, `http_max_connections: 70`, `http_max_keepalive_connections: 60`.
  - Configure `scorpio:deepseek` concrete profiles with `attempt_timeout_seconds: 420`, `max_retries: 2` (leveraging its 3 upstream backends), and `min_output_tokens: 32768`.
- **Gateway output-token floor, `disable_thinking` loading, and truncation-aware failover (`utils/llm/`)**:
  - Add optional `min_output_tokens: int = 0` on `LlmProfile` (parsed from JSON, included in `safe_dict` and route fingerprint contract) so strict-cap thinking upstreams automatically enforce `effective_max_output_tokens = max(request.max_output_tokens, profile.min_output_tokens)` without breaking legacy callers.
  - Fix `LlmProfile.from_mapping` / `safe_dict` / `_profile_contract` to load and preserve `disable_thinking` from `config/13_llm.json`.
  - Add `"response_truncated"` to `DEFAULT_FAILOVER_CODES`, pool `failover.on`, and `LlmPoolCoordinator._health_failure`, so strict-cap upstream truncations fail over cleanly to another healthy source.
  - Ensure `LlmResponseTruncatedError` retries do not pollute the prompt with `schema_repair` prior-response bloat when `raw_content` is truncated/empty.
- **Synchronous execution-constraint optimization across the gateway**:
  - Lengthen `attempt_timeout_seconds`, `timeout_seconds`, and `queue_timeout_seconds` across all enabled LLM profiles, and align pool `failover.max_hops` with `_routed_attempt_timeout_seconds` so first-hop execution is never starved below its profile `attempt_timeout_seconds`.
  - Aggregate shared `HttpxOpenAICompatibleTransport` `max_connections` and `max_keepalive_connections` across distinct provider resources using bounded `sum(...)` rather than `max(...)` (and mirror in `LogicalProfileDescription`), eliminating `httpx.PoolTimeout` when multiple high-concurrency providers run simultaneously.
  - Raise `LlmRunBudget` development single-request output-token admission ceiling from `16_384` to `32_768`.
  - Expand `shared_semantic.total_concurrency`, `pool.queue_size`, and `orchestration.default_queue_size` to match 60-concurrency providers and long-running reasoning workloads without premature queue rejections.
- **Documentation, tests, and cross-team handoff**:
  - Update `docs/development/common_llm_gateway_usage.md` and unit tests (`tests/unit/test_utils/test_llm_*.py`).
  - Deliver `docs/development/company_profile_llm_compatibility_and_timeout_handoff_20261201.md` documenting company-profile-owned constraints (`workpaper.py`, `workpaper_metric_format.py`, `operations.py`, `workpaper_llm.py`, `task_entry.py`, `reading_budget.py`) without editing files under active parallel development.

## Capabilities

### New Capabilities
<!-- None: all changes extend the existing common LLM gateway and weighted pool routing specifications. -->

### Modified Capabilities
- `weighted-llm-pool-routing`: Separate extraction/classification (`shared_semantic`) and deep-reasoning review (`workpaper_review`) into dual pools; support `response_truncated` in failover and member health tracking; size pool concurrency, queue depth, and multi-provider HTTP transport connections for high-concurrency and long-timeout workloads.
- `common-llm-gateway`: Support declarative `min_output_tokens` and `disable_thinking` profile configuration; avoid schema-repair prompt bloat on `response_truncated` retries; raise development unpriced output-token admission ceiling to `32_768`; align lengthened timeouts with routed attempt windows.

## Impact

- **Modified code & config**:
  - `config/13_llm.json`
  - `utils/llm/models.py`
  - `utils/llm/client.py`
  - `utils/llm/budget.py`
  - `utils/llm/orchestration/pool.py`
  - `docs/development/common_llm_gateway_usage.md`
  - `tests/unit/test_utils/test_llm_routing_config.py`, `test_llm_pool_routing.py`, `test_llm_routed_client.py`, `test_llm_physical_budget.py`, `test_llm_gateway.py`
- **New documentation**:
  - `docs/development/company_profile_llm_compatibility_and_timeout_handoff_20261201.md`
- **Explicitly untouched (parallel team boundary)**:
  - `research/company_profile/` (actively developed by the company-profile team; coordinated via the handoff document)
  - Existing production callers (`research/announcements/`, `scheduler/tasks.py`) remain backward-compatible because `semantic_extraction` and `corporate_action_title_classification` stay stable logical routes.
