## ADDED Requirements

### Requirement: Physical run budget SHALL distinguish pre-inference HTTP rejections from unknown-usage failures
When `LlmClient` settles a failed physical send against `LlmRunBudget` (`utils/llm/budget.py`, `utils/llm/client.py`), the gateway SHALL pass the observed HTTP status code (when received) and stream-output telemetry into `LlmRunBudget.settle(...)`. If an attempt satisfies ALL of the following fail-closed conditions:
1. An explicit pre-inference upstream rejection HTTP error response was received (`status_code in {429, 503}` — while ambiguous `500`/`502`/`504` failures retain conservative reservation in case upstream inference ran),
2. `usage` is absent (`None`), AND
3. `stream_summary` confirms zero model output and zero reasoning characters were streamed before rejection,

then `LlmRunBudget.settle(...)` SHALL:
- classify the attempt with `usage_status = "http_rejected_no_inference"` (distinct from `"unknown_reserved"` used for mid-stream aborts, client timeouts, or transport disconnects where upstream inference may have run),
- release the conservative token reservation for that attempt (`charged_tokens = 0`) and set `charged_cost_cny = "0"` (since zero inference occurred, without overriding `"unknown"` cost status caused by other unpriced successful attempts), while retaining `reserved_input_tokens`, `reserved_output_tokens`, `status = "http_failure"`, `http_status_code`, and `error_code` in the audit attempt log, and
- continue counting the attempt toward `physical_requests` and `LogicalRecoveryPolicy` recovery caps so a failing upstream cannot trigger unbounded retry loops.

For any timeout, transport disconnect, cancelled stream, or partial stream where model inference may have occurred without a usage block, `LlmRunBudget` MUST retain the existing conservative `"unknown_reserved"` full reservation unchanged.

#### Scenario: Fast HTTP 503 rejection releases conservative token reservation while preserving audit and retry caps
- **WHEN** a load-balanced review request attempts `scorpio:chatgpt-sol` with a conservative reservation of `268,000` tokens and receives HTTP `503` in `1.2s` with `usage=None` and zero streamed content/reasoning characters
- **THEN** `LlmRunBudget.settle(...)` records `status="http_failure"`, `http_status_code=503`, `usage_status="http_rejected_no_inference"`, `charged_tokens=0`, and `charged_cost_cny="0"`
- **AND** the attempt still increments `physical_requests` and counts against `LogicalRecoveryPolicy` recovery limits
- **AND** the automatic failover request to `scorpio:grok-4.7` is not starved of token budget by phantom 503 reservations, while aggregate `cost_status` still reflects `"unknown"` if the successful failover attempt is unpriced

#### Scenario: Mid-stream timeout or transport abort retains full conservative reservation
- **WHEN** a streaming LLM request times out or disconnects after opening the stream (or without an HTTP rejection status) with `usage=None`
- **THEN** `LlmRunBudget.settle(...)` retains `usage_status="unknown_reserved"` and keeps the full conservative `charged_tokens` reservation unchanged

### Requirement: Pool circuit breakers SHALL apply bounded exponential cooldown on repeated half-open probe failures
In `utils/llm/orchestration/pool.py`, when an already-open member transitions to `half_open` after `open_seconds` and its half-open probe fails again with a health failure (such as HTTP 503 during a sustained upstream outage), the pool coordinator SHALL apply a bounded exponential backoff multiplier to the next `open_seconds` cooldown window (e.g., `open_seconds * 2^(half_open_failures)`, capped at `min(open_seconds * 5, 300)` seconds) instead of retrying every fixed `60` seconds during long-running batch tasks. Upon any subsequent successful call to that member, the backoff state MUST reset immediately to the base `open_seconds` so healthy members return to normal weighted load balancing automatically.

#### Scenario: Sustained upstream 503 backs off half-open probes and resets immediately upon recovery
- **WHEN** `scorpio:chatgpt-sol` opens its circuit with `open_seconds=60` and fails two consecutive `half_open` probes with HTTP `503`
- **THEN** the cooldown window expands progressively (`60s` -> `120s` -> `240s`, capped at `300s`) so long batch runs avoid repeatedly probing a temporarily unavailable member every minute
- **AND** when a later `half_open` probe succeeds with HTTP `200`, the circuit returns to `closed` and resets its cooldown to the base `60s`

### Requirement: Gateway usage and budget snapshots SHALL preserve cached and reasoning token telemetry backward-compatibly
`LlmUsage` (`utils/llm/models.py`) and `LlmRunBudget` snapshots (`utils/llm/budget.py`) SHALL backward-compatibly parse and preserve optional upstream token-detail telemetry when returned by a provider:
1. `cached_tokens` (from `prompt_tokens_details.cached_tokens` or `cached_tokens`), and
2. `reasoning_tokens` (from `completion_tokens_details.reasoning_tokens` or `reasoning_tokens`).

`LlmRunBudget.snapshot()` SHALL retain all existing fields unchanged while exposing aggregate diagnostic counts (`reported_cached_tokens`, `reported_reasoning_tokens`, `http_rejected_no_inference_count`, and per-`source_label` attempt/success/failure summary) without introducing currency conversion or estimated cost calculation.

#### Scenario: Provider response with cached and reasoning token details preserves telemetry without changing billing behavior
- **WHEN** a provider returns `usage` containing `prompt_tokens=51618`, `completion_tokens=3040`, `total_tokens=101781`, `prompt_tokens_details.cached_tokens=1152`, and `completion_tokens_details.reasoning_tokens=47123`
- **THEN** `LlmUsage` and the settled `LlmRunBudget` attempt record `cached_tokens=1152` and `reasoning_tokens=47123`
- **AND** `LlmRunBudget.snapshot()` reports summed `reported_cached_tokens` and `reported_reasoning_tokens` while keeping existing `charged_tokens` and `charged_cost_cny` semantics unchanged

#### Scenario: Legacy provider response without detail fields remains fully backward-compatible
- **WHEN** a provider returns only `prompt_tokens`, `completion_tokens`, and `total_tokens`
- **THEN** `LlmUsage` defaults `cached_tokens` and `reasoning_tokens` to `None` and all existing usage/budget tests pass unchanged

### Requirement: Structured json_object requests SHALL support opt-in tail-user schema placement without weakening validation
`LlmRequest` (`utils/llm/models.py`) and `LlmClient._build_payload` (`utils/llm/client.py`) SHALL support an optional `schema_instruction_position: Literal["prefix", "tail_user"] = "prefix"` field for `json_object` / `prompt_only` structured output modes:
1. When set to `"prefix"` (the default), `LlmClient._build_payload` MUST preserve exact legacy behavior by inserting `compact_schema_instruction(schema)` as a leading `system` message at index `0`.
2. When explicitly set to `"tail_user"` and `response_schema` is supplied, `LlmClient._build_payload` MUST place `compact_schema_instruction(schema)` inside the final `user` message (never inserting a `system` message after `user` or `assistant` messages) so callers with shared static system + document prefixes preserve token-0 prefix cacheability across different stage schemas.
3. Both modes MUST run identical `validate_data(data, schema)`, `response_format={"type":"json_object"}` (in `json_object` mode), untrusted-input safety checks, and bounded schema repair.

#### Scenario: Opt-in tail_user schema placement preserves token-0 prefix and full schema validation
- **WHEN** a caller submits a `json_object` `LlmRequest` with `schema_instruction_position="tail_user"`, a static `system` safety message, a static `user` document message, and a trailing `user` task message
- **THEN** `LlmClient._build_payload` keeps `messages[0]` (`system`) and `messages[1]` (`user` document) untouched at the prefix, prepends `compact_schema_instruction(schema)` to the trailing `user` message, sends `response_format={"type":"json_object"}`, and runs full local `validate_data(data, schema)` and bounded schema repair on the response

#### Scenario: Default prefix placement remains byte-identical for all existing callers
- **WHEN** an existing caller constructs `LlmRequest` without specifying `schema_instruction_position`
- **THEN** `schema_instruction_position` defaults to `"prefix"` and serialized payloads and request hashes remain byte-identical to pre-change behavior
