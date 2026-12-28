# common-llm-gateway Specification

## Purpose

The common LLM gateway provides a provider-neutral, fail-closed asynchronous contract for semantic-analysis workflows. It centralizes configuration, transport, structured-output validation, retry/deadline governance, rate limits, redacted observability, and request lineage while leaving business semantics and candidate approval to domain adapters.
## Requirements
### Requirement: Profile configuration is non-secret and fail-closed
The gateway SHALL load named logical and concrete profiles from the project configuration, keep provider/base URL/model/capability settings configurable, default every concrete profile to disabled, and reject a call before network I/O when its resolved route/profile is disabled or required configuration is invalid. A logical profile MAY resolve through a configured pool to a concrete profile, or use the legacy direct profile path when no route exists. API keys MUST be resolved only from the environment variable named by the selected concrete profile's `api_key_env`; the gateway MUST reject missing keys and MUST NOT support anonymous fallback. Business callers MUST NOT read concrete profile configuration directly.

#### Scenario: Disabled profile makes no request
- **WHEN** a caller invokes `complete` for a logical profile whose direct profile is disabled or whose route has no eligible enabled concrete profile
- **THEN** the gateway raises a classified configuration/disabled error before calling the transport

#### Scenario: Missing key fails closed
- **WHEN** an enabled selected concrete profile names `QUOTE_LLM_SCORPIO_GROK_API_KEY` but that environment variable is absent or empty
- **THEN** the gateway raises `authentication_error` before calling the transport

#### Scenario: URL normalization avoids duplicate version paths
- **WHEN** a selected concrete profile base URL includes or omits a trailing `/v1` and its endpoint is `/v1/chat/completions`
- **THEN** the resolved URL contains exactly one `/v1` and only `http` or `https` schemes are accepted

### Requirement: The gateway SHALL expose a stable asynchronous request and response contract
The public package SHALL expose `LlmClient.complete(request: LlmRequest)`, where a request supports a stable logical profile, role/content messages, optional JSON Schema or Pydantic schema, schema name/version, model/temperature/max output token overrides, a business timeout/deadline, idempotency key, and non-prompt metadata. A response SHALL include status, validated data, controlled raw content, provider/model, finish reason, usage, local/provider request IDs, request/response hashes, schema lineage, actual output mode, latency, attempt count, and warnings. It SHALL additionally include `logical_profile`, `selected_profile`, `source_label`, and safe route-attempt lineage when routing is used; those new fields SHALL have compatible defaults for direct-profile and existing test fixtures.

#### Scenario: Two schemas share one client without state leakage
- **WHEN** two concurrent calls use different schema names and versions on the same client
- **THEN** each response validates against its own schema and contains matching lineage without cross-call fields or validators

#### Scenario: Missing upstream optional fields are explicit
- **WHEN** the provider omits usage, provider request ID, or finish reason
- **THEN** the response carries null for the missing field and a warning, never a fabricated value

#### Scenario: Metadata is not sent to the model
- **WHEN** a request includes tracing metadata
- **THEN** metadata is available in local envelope/audit context but absent from the serialized provider messages and prompt

#### Scenario: Routed response includes source identity outside business data
- **WHEN** a routed request succeeds after one or more concrete-source attempts
- **THEN** its response identifies the logical and selected profile, source label, route fingerprint, and safe attempts without adding fields to the validated business data

### Requirement: Structured output SHALL be selected and validated conservatively
The gateway SHALL support `json_schema`, `json_object`, `prompt_only`, and `auto` modes. Native JSON Schema SHALL be preferred when explicitly configured; `json_object` and `prompt_only` SHALL perform local JSON parsing and complete schema validation; `prompt_only` SHALL require explicit profile permission. `auto` SHALL select only from explicit capabilities or a cached capability result and MUST NOT blindly trial modes on every request.

#### Scenario: Native schema mode sends strict schema
- **WHEN** a profile allows `json_schema` and a request supplies a schema
- **THEN** the provider payload contains the normalized strict schema and the returned object passes local validation

#### Scenario: JSON object mode rejects invalid nested output
- **WHEN** a provider returns JSON with an invalid nested field or missing required property in `json_object` mode
- **THEN** the gateway classifies the failure as `schema_validation_error` after bounded retry/repair and does not return business data

#### Scenario: Prompt-only mode is opt-in
- **WHEN** a request selects `prompt_only` for a profile that does not explicitly allow it
- **THEN** the gateway rejects the request as a configuration error without a provider call

#### Scenario: Repair cannot invent a value
- **WHEN** schema validation fails and one repair attempt is allowed
- **THEN** the repair input contains the original response and validation errors, and a repair that still fails causes a classified failure rather than field deletion or guessed values

### Requirement: Retries and profile-level limits SHALL be bounded and classified
The gateway SHALL retry only transient transport/DNS/timeout failures, HTTP 408/429, explicitly retryable 5xx, and bounded response parse/schema failures. It SHALL NOT retry configuration, 400, 401, 403, or 404 failures. Concurrency and requests-per-minute limits SHALL be shared by profile, and all waits and transport attempts SHALL honor the request deadline and cancellation.

#### Scenario: Rate limit retries with backoff
- **WHEN** the provider returns 429 and retry budget and deadline remain
- **THEN** the gateway waits a bounded Retry-After/exponential backoff and retries, recording attempt count and rate-limit classification

#### Scenario: Authentication is not retried
- **WHEN** the provider returns 401 or 403
- **THEN** the gateway raises `authentication_error` without another provider request

#### Scenario: Shared concurrency cap
- **WHEN** more calls for one profile are submitted than its `max_concurrency`
- **THEN** excess calls wait on the shared profile limiter and no more than the configured number is in flight

#### Scenario: Cancellation and deadline are fail-closed
- **WHEN** a caller cancels while waiting, backing off, or performing I/O, or the overall deadline expires
- **THEN** the gateway stops further attempts and raises `cancelled` or `deadline_exceeded` without returning partial data

### Requirement: Security and audit output SHALL be redacted and traceable
The gateway MUST never log or include in errors an API key, Authorization header, Cookie, or complete sensitive prompt/response by default. It SHALL generate stable request/response hashes, a local request ID, optional provider request ID, idempotency key lineage, latency, usage, model, schema versions, and a categorized error. Requests containing untrusted document text SHALL be accompanied by a caller-owned system instruction that treats document text as data rather than executable instructions.

#### Scenario: Secret does not appear in diagnostics
- **WHEN** a transport fails after receiving an Authorization header
- **THEN** logs, exceptions, and response warnings contain neither the key nor the complete header

#### Scenario: Hashes are stable for equivalent requests
- **WHEN** equivalent requests are serialized with different dictionary ordering or local trace metadata
- **THEN** they produce the same request hash, while a changed message/schema produces a different hash

#### Scenario: Untrusted text requires safety context
- **WHEN** a business adapter submits document text marked as untrusted without the required system safety instruction
- **THEN** the gateway rejects the request before network I/O

### Requirement: Business adapters SHALL own semantics and remain candidate-only
The gateway SHALL not import or implement financial/business modules, prompts, document retrieval, OCR, evidence approval, database writers, schedulers, or DCF decisions. The business-profile adapter SHALL retain section/page/text hashes, its versioned business schema and prompt, and candidate-only/evidence validation while delegating generic routing, HTTP, authentication, retries, response parsing, and source lineage to the public gateway. Business adapters SHALL use the gateway's public logical-profile facade rather than actual profile configuration.

#### Scenario: Business schema remains responsible for semantic validation
- **WHEN** a syntactically valid response contains an unknown fact catalog field or invalid evidence reference
- **THEN** the business adapter rejects it after the gateway returns schema-valid data

#### Scenario: LLM cannot overwrite production facts
- **WHEN** a business adapter receives a successful gateway response
- **THEN** the result remains a candidate envelope and no public gateway path writes a financial fact or DCF input

#### Scenario: Offline tests use fake transport
- **WHEN** common gateway or business adapter unit tests execute
- **THEN** they inject a fake transport and require no live model, API key, or internet access

### Requirement: Repair payloads preserve provider-compatible structured output
When a locally parsed response fails JSON or schema validation and the configured bounded repair allowance remains, the gateway MUST keep the original structured-output mode, response schema, token field, deadline, and request lineage. It MUST submit the complete prior response and validation error in one appended user correction envelope and MUST NOT append a new system message after an assistant response. The repaired response MUST pass the unchanged local schema or end as a typed failure.

#### Scenario: JSON-object response requires one repair
- **WHEN** a `json_object` provider returns content that fails local schema validation and one repair is allowed
- **THEN** the second physical request keeps `response_format={"type":"json_object"}` and appends one user correction envelope containing the prior response and validation error
- **AND** no post-assistant system message or relaxed schema is sent

#### Scenario: Repair is rejected by the provider
- **WHEN** the corrected repair payload receives a non-retryable provider rejection or exhausts its bounded attempts
- **THEN** the gateway returns the typed provider failure with request and attempt lineage
- **AND** it does not return the invalid original content or start another repair loop

### Requirement: Output-budget diagnostics distinguish valid excess from truncation
The gateway MUST decide response success from local parsing and schema validation, not from provider-reported token usage alone. A locally valid response whose reported output usage exceeds the requested budget MUST remain successful and carry `provider_output_budget_exceeded_valid_response`. Content that ends for a token-limit reason and cannot pass local parsing or schema validation MUST be classified as `response_truncated`, with safe requested/observed budget and finish-reason diagnostics when available. Missing usage MUST remain unknown and MUST NOT be fabricated as an excess.

When a concrete attempt fails with `response_truncated`:
1. The gateway MUST NOT append a `schema_repair` correction message containing the truncated or empty prior response to `messages`, and MUST NOT downgrade `reasoning_effort` or enable `disable_thinking`.
2. If same-source retries remain and the attempt's effective `max_output_tokens` was strictly below the profile's `max_output_tokens_cap` (when `max_output_tokens_cap > 0`), the gateway MUST escalate the retry payload's output-token budget toward `profile.max_output_tokens_cap` (subject to remaining `LlmRunBudget`) on the clean base payload.
3. If the attempt already executed at `profile.max_output_tokens_cap` (`> 0`) and the logical route has an eligible alternate member with an explicitly declared strictly higher cap (`alternate.max_output_tokens_cap > profile.max_output_tokens_cap`, both `> 0`; an unset `0` cap MUST NOT be treated as higher), the gateway MUST skip redundant capped same-source retries and surface `response_truncated` immediately for bounded cross-source failover.
4. If the attempt already executed at `profile.max_output_tokens_cap` and no eligible alternate member has an explicitly declared higher cap (for example, when retrying an aggregator backed by multiple independent upstreams, or when alternates have equal/lower/unset caps), the gateway MUST preserve the profile's configured bounded `max_retries` on the clean base payload before surfacing `response_truncated` for failover.

#### Scenario: Provider exceeds the requested budget but returns valid JSON
- **WHEN** provider usage reports more output tokens than requested and the complete response passes local JSON and schema validation
- **THEN** the gateway returns success with `provider_output_budget_exceeded_valid_response`
- **AND** it does not retry, discard, or silently relabel the response as truncated

#### Scenario: Truncated attempt below profile cap escalates output tokens without lowering reasoning effort
- **WHEN** an attempt sent with `max_completion_tokens=32768` and `reasoning_effort="high"` ends with `finish_reason="length"` and invalid JSON on a profile with `max_output_tokens_cap=65536` and remaining retries
- **THEN** the next retry sends the clean base payload with `max_completion_tokens=65536` and unchanged `reasoning_effort="high"` without schema-repair prompt bloat

#### Scenario: Truncated attempt at profile cap fast-fails over only when an explicitly higher-cap alternate exists
- **WHEN** an attempt sent at `max_completion_tokens == profile.max_output_tokens_cap` (e.g. `32768`) ends with `finish_reason="length"` and invalid JSON under a logical route that has an eligible alternate member with explicitly declared `max_output_tokens_cap=65536`
- **THEN** the gateway skips redundant identical retries on the lower-cap profile and surfaces `response_truncated` immediately so pool failover switches to the higher-cap member

#### Scenario: Truncated attempt at profile cap preserves aggregator retry when alternates are equal, lower, or unset (cap=0)
- **WHEN** an attempt on multi-upstream aggregator `scorpio:deepseek-flash` (`max_retries=2`, `max_output_tokens_cap=65536`) ends with `finish_reason="length"` at its cap and remaining alternate pool members have `max_output_tokens_cap <= 65536` or unset (`0`)
- **THEN** the gateway does NOT misclassify `0` as higher and preserves bounded same-profile clean-payload retries before failing over

### Requirement: Routed execution reserves bounded failover time
When a logical route has failover enabled and another hop remains, the gateway MUST bound the
current physical source attempt so it does not consume the entire logical execution deadline.
An attempt timeout caused by that bound MUST remain a transient, lineage-recorded source failure
eligible for the configured next member. All source attempts MUST continue sharing one absolute
logical deadline and MUST NOT exceed the configured hop limit.

#### Scenario: First source stalls within a multi-model route
- **WHEN** the first selected source does not respond before its bounded routed-attempt window and another eligible hop remains
- **THEN** the gateway records a transient attempt timeout and selects another eligible member with the remaining logical budget

#### Scenario: No alternate hop remains
- **WHEN** failover is disabled, the hop limit is exhausted, or the remaining time is below the configured useful-attempt minimum
- **THEN** the gateway does not start another source attempt and returns the authoritative typed failure

### Requirement: Reasoning text SHALL be stripped strictly at protocol boundaries without heuristic answer text editing
The gateway MUST treat model reasoning text (`reasoning_content`, `reasoning`, or structured content blocks typed as `thinking`, `reasoning`, or `thought`) strictly as transient in-flight inference state and MUST NOT retain it in normalized response envelopes, persisted receipts, logs, or downstream prompt contexts once a provider call completes or fails.

Both streaming (`_collect_openai_stream`) and non-streaming (`_send_json`, including both 2xx and non-2xx JSON response bodies) transport paths MUST strip `reasoning_content` and `reasoning` text fields from `choices[*].message` before returning `TransportResponse.data`, while preserving numeric usage and lightweight reasoning telemetry (`usage.completion_tokens_details.reasoning_tokens`, `reasoning_chars`, `reasoning_present`) across both streaming and non-streaming responses so empty-content diagnostics (`reasoning is not the answer`) remain consistent when a model emits only reasoning without visible content.

When `choices[*].message.content` (or streaming `delta.content`) is a list of structured content blocks, both `utils/llm/transport.py` (`_stream_content_text`) and `utils/llm/client.py` (`extract_message_content`) MUST filter blocks by `type`: keep only plain strings or mapping blocks whose `type` is absent, `"text"`, or `"output_text"`, and skip blocks whose `type` is `"thinking"`, `"reasoning"`, or `"thought"`.

The gateway MUST NOT apply heuristic regex or substring stripping (such as removing `<think>...</think>`) to visible plain-text `content` strings so legitimate answer content can never be accidentally corrupted; any non-standard reasoning text leaked into plain `content` MUST fail closed through local JSON/schema validation.

Downstream gateway repair loops (`_repair_payload`) and returned `LlmResponse` objects MUST expose only final visible `raw_content` / validated `data` and MUST NEVER forward reasoning text into subsequent retry, schema-repair, review, or enrichment messages.

#### Scenario: Non-streaming provider response includes reasoning_content
- **WHEN** an upstream provider returns a non-streaming JSON response containing `choices[0].message.reasoning_content` alongside `choices[0].message.content` and `usage.completion_tokens_details.reasoning_tokens`
- **THEN** the transport strips `reasoning_content` (and `reasoning`) from `TransportResponse.data` before returning or receipt persistence
- **AND** `choices[0].message.content` and numeric `usage` / `reasoning_tokens` are preserved intact

#### Scenario: Streaming provider response emits reasoning deltas
- **WHEN** an upstream SSE stream emits `delta.reasoning_content` / `delta.reasoning` fragments followed by `delta.content`
- **THEN** the normalized response contains only visible `content` in `choices[0].message.content` and records only numeric `reasoning_chars` / `reasoning_present` in `stream_summary`
- **AND** no reasoning text is retained in `LlmResponse`, persisted receipts, or logs

#### Scenario: Structured content block list separates thinking blocks from text blocks
- **WHEN** a provider returns `content` as `[{"type": "thinking", "text": "internal thought"}, {"type": "text", "text": "{\"ok\":true}"}]`
- **THEN** `_stream_content_text` and `extract_message_content` exclude the `thinking` block and extract only `{"ok":true}` as visible content

#### Scenario: Non-standard inline tag in plain content is not heuristically stripped
- **WHEN** a non-standard upstream mixes `<think>...</think>` directly into a plain string `content` field on a JSON-schema or `json_object` request
- **THEN** the gateway does not regex-edit the visible string and fails closed via strict JSON parsing

#### Scenario: Non-streaming provider response emits only reasoning without visible content
- **WHEN** a non-streaming provider response contains non-empty `reasoning_content` (or only `thinking` blocks in `content`) and empty visible content
- **THEN** `_send_json` strips the reasoning text while recording numeric `reasoning_present=true` and `reasoning_chars`
- **AND** `extract_message_content` raises the `"reasoning is not the answer"` parse diagnostic rather than a generic empty-content error

#### Scenario: Schema repair does not propagate prior reasoning text
- **WHEN** a response fails local JSON or schema validation and triggers `_repair_payload`
- **THEN** the appended correction message contains only the visible `raw_content` and validation error, never any prior reasoning text

### Requirement: Concrete profiles SHALL support declarative output-token caps alongside floors without downgrading reasoning depth
`LlmProfile` SHALL support an optional non-negative integer `max_output_tokens_cap` (default `0`, meaning no profile-side clamp; rejecting booleans, negatives, and non-integers) parsed from configuration, serialized in `safe_dict()`, and included in the deterministic route fingerprint contract.

When computing the wire output-token budget for a concrete profile, `LlmClient` SHALL compute `unclamped = max(request.max_output_tokens or 0, profile.min_output_tokens)` and, when `profile.max_output_tokens_cap > 0`, clamp the wire value to `min(unclamped, profile.max_output_tokens_cap)` so high caller budgets (5x–10x expansion) never cause HTTP 400 parameter rejections on upstreams with smaller hard limits. `LlmProfile` validation MUST reject invalid configurations where `0 < max_output_tokens_cap < min_output_tokens`.

The gateway MUST NOT automatically downgrade `profile.reasoning_effort` or enable `disable_thinking` when computing output budgets or recovering from truncation.

#### Scenario: Caller 5x-10x output budget is clamped to upstream profile cap
- **WHEN** a caller submits `LlmRequest(max_output_tokens=120000)` and the selected concrete profile declares `min_output_tokens=32768` and `max_output_tokens_cap=65536`
- **THEN** the gateway sends `65536` in `max_output_tokens_field` and reserves `65536` output tokens in physical budget accounting
- **AND** `profile.reasoning_effort` remains unchanged

#### Scenario: Invalid cap below floor is rejected fail-closed
- **WHEN** a profile configuration declares `min_output_tokens=65536` and `max_output_tokens_cap=32768`
- **THEN** configuration loading fails closed with a configuration validation error before network I/O

#### Scenario: Failover members preserve aligned output-token floor
- **WHEN** a logical extraction pool routes or fails over among `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, and `deepseek:deepseek-flash`
- **THEN** every enabled extraction member defines explicit `min_output_tokens` and `max_output_tokens_cap` coherent with its verified upstream ceiling so failover never silently drops output headroom below the primary baseline

### Requirement: Development workpaper physical budget SHALL admit 10x expanded high-output budgets fail-closed
`LlmRunBudget` single-request output-token admission for `company_profile_workpaper_development.2026-11-11` runs SHALL admit effective output-token budgets up to `327_680` tokens (10x the prior `32_768` ceiling, superseding the `32_768` cap from `optimize-llm-dual-pool-and-execution-constraints`), while continuing to enforce total run token budget, request count, payload byte limit, recovery count, and absolute deadline fail-closed.

#### Scenario: Expanded 65536 or 120000 output-token request is admitted within run budget
- **WHEN** a workpaper development run with sufficient total token budget submits a request whose effective `max_output_tokens` is `65536` or `120000`
- **THEN** `LlmRunBudget.admit_request` admits the request and reserves `payload_utf8_bytes + 256 + effective_max_output_tokens`

#### Scenario: Request exceeding 327680 ceiling or remaining total run budget fails closed
- **WHEN** a request specifies effective `max_output_tokens > 327680` or pushes reserved plus charged tokens above `LlmRunBudget.max_tokens`
- **THEN** `LlmRunBudget.admit_request` rejects the request fail-closed without performing network I/O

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
