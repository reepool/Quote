## ADDED Requirements

### Requirement: Physical run budget SHALL distinguish pre-inference HTTP rejections from unknown-usage failures
When `LlmClient` settles a failed physical send against `LlmRunBudget` (`utils/llm/budget.py`, `utils/llm/client.py`), the gateway SHALL pass the observed HTTP status code (when received) and stream-output telemetry into `LlmRunBudget.settle(...)`. If an attempt satisfies ALL of the following fail-closed conditions:
1. An explicit HTTP error response was received (`status_code in {429, 500, 502, 503, 504}` or non-2xx upstream rejection),
2. `usage` is absent (`None`), AND
3. `stream_summary` confirms zero model output / zero reasoning characters were streamed (no SSE completion/reasoning delta was received before rejection),

then `LlmRunBudget.settle(...)` SHALL:
- classify the attempt with `usage_status = "http_rejected_no_inference"` (distinct from `"unknown_reserved"` used for mid-stream aborts, client timeouts, or network disconnects where upstream inference may have run),
- release the conservative token reservation for that attempt (`charged_tokens = 0`) and set `charged_cost_cny = "0"` (when in priced mode or `"0"` zero-inference marker without forcing otherwise priced runs into `unknown`), while retaining `reserved_input_tokens`, `reserved_output_tokens`, `status = "http_failure"`, `http_status_code`, and `error_code` in the audit attempt log, and
- continue counting the attempt toward `physical_requests` and `LogicalRecoveryPolicy` recovery caps so broken channels cannot trigger unbounded retry loops.

For any timeout, transport disconnect, cancelled stream, or partial stream where model inference may have occurred without a usage block, `LlmRunBudget` MUST retain the existing conservative `"unknown_reserved"` full reservation unchanged.

#### Scenario: Fast HTTP 503 rejection releases conservative token reservation while preserving audit and retry caps
- **WHEN** a routed review request attempts `scorpio:chatgpt-sol` with a conservative reservation of `268,000` tokens and receives HTTP `503` in `1.2s` with `usage=None` and zero streamed tokens/characters
- **THEN** `LlmRunBudget.settle(...)` records `status="http_failure"`, `http_status_code=503`, `usage_status="http_rejected_no_inference"`, and `charged_tokens=0`
- **AND** the attempt still increments `physical_requests` and counts against `LogicalRecoveryPolicy` recovery limits
- **AND** the failover request to `scorpio:grok-4.7` is not starved of token budget by phantom 503 reservations

#### Scenario: Mid-stream timeout or transport abort retains full conservative reservation
- **WHEN** a streaming LLM request times out or disconnects after opening the stream (or without an HTTP rejection status) with `usage=None`
- **THEN** `LlmRunBudget.settle(...)` retains `usage_status="unknown_reserved"` and keeps the full conservative `charged_tokens` reservation unchanged

### Requirement: Routed pools SHALL expose member health telemetry and prevent silent single-model collapse during batch runs
The pool router (`utils/llm/orchestration/pool.py`, `utils/llm/client.py`) and preflight diagnostics SHALL provide transparent health and heterogeneity observability for multi-member pools such as `workpaper_review`:
1. **Circuit-breaker visibility and run-scoped reuse**: Within a multi-company execution process sharing a gateway client, consecutive upstream 503/5xx failures exceeding `failover.failure_threshold` MUST open that member's circuit for `open_seconds` and record structured circuit-state transitions in pool telemetry so subsequent tasks avoid repeatedly burning retries and latency on an already-down member.
2. **Explicit pool heterogeneity reporting**: Gateway/run snapshots MUST summarize per-member attempt counts, success counts, HTTP failure codes, and effective distinct successful `source_label` / `model` sets for each routed pool so callers and audits can distinguish true multi-model review from silent failover collapse onto one member.
3. **Optional non-mutating pool member preflight check**: Provide a bounded preflight diagnostic helper (invoked only on explicit authorized operator preflight, never on import or offline tests) to verify configured primary pool members before dispatching a paid batch, surfacing degraded/503 members explicitly without silently editing shared `config/13_llm.json`.

#### Scenario: Persistent 503 member opens circuit and exposes single-model collapse in run telemetry
- **WHEN** `scorpio:chatgpt-sol` returns HTTP `503` consecutively up to `failure_threshold` in `workpaper_review`
- **THEN** its circuit transitions to `open` for `open_seconds`, subsequent requests in the same run route directly to healthy primary members without futile 503 attempts, and pool telemetry reports `scorpio:chatgpt-sol` as degraded (`0` successes, `503` failures) alongside the effective distinct successful review models

### Requirement: Gateway usage and budget snapshots SHALL preserve token detail telemetry and provider diagnostic cost fields without fabricating CNY totals
`LlmUsage` (`utils/llm/models.py`) and `LlmRunBudget` snapshots (`utils/llm/budget.py`) SHALL backward-compatibly parse and preserve optional upstream usage details when returned by a provider:
1. `cached_tokens` (from `prompt_tokens_details.cached_tokens` or `cached_tokens`),
2. `reasoning_tokens` (from `completion_tokens_details.reasoning_tokens` or `reasoning_tokens`), and
3. `provider_cost_usd_ticks` (from `usage.cost_in_usd_ticks` when present as a non-negative integer).

`LlmRunBudget` MUST keep `charged_cost_cny` strictly bound to frozen `LlmPrice` CNY tables (remaining `"unknown"` whenever any priced-mode or unpriced-mode successful attempt lacks a frozen CNY `LlmPrice`) and MUST NEVER convert `provider_cost_usd_ticks` into a guessed CNY amount. Diagnostic `provider_cost_usd_ticks` and aggregate `cached_tokens` / `reasoning_tokens` SHALL be reported in separate diagnostic fields of the budget snapshot.

#### Scenario: Provider response with cached tokens, reasoning tokens, and USD ticks preserves all telemetry without fabricating CNY cost
- **WHEN** `grok-4.7` returns `usage` containing `prompt_tokens=51618`, `completion_tokens=3040`, `total_tokens=101781`, `prompt_tokens_details.cached_tokens=1152`, `completion_tokens_details.reasoning_tokens=47123`, and `cost_in_usd_ticks=1368452400` in `development_unpriced` mode without a frozen CNY `LlmPrice`
- **THEN** `LlmUsage` and the settled `LlmRunBudget` attempt record `cached_tokens=1152`, `reasoning_tokens=47123`, and `provider_cost_usd_ticks=1368452400`
- **AND** `charged_cost_cny` remains `"unknown"` while diagnostic snapshot totals expose exact summed `cached_tokens`, `reasoning_tokens`, and `provider_cost_usd_ticks`

#### Scenario: Legacy provider response without detail fields remains fully backward-compatible
- **WHEN** a provider returns only `prompt_tokens`, `completion_tokens`, and `total_tokens`
- **THEN** `LlmUsage` defaults `cached_tokens`, `reasoning_tokens`, and `provider_cost_usd_ticks` to `None` and all existing usage/budget tests pass unchanged
