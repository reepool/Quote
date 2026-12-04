## ADDED Requirements

### Requirement: Reasoning text SHALL be treated as ephemeral and excluded from persistence and cross-turn prompts
The gateway MUST treat model reasoning text (`reasoning_content`, `reasoning`, or equivalent chain-of-thought fields) strictly as transient in-flight inference state and MUST NOT retain it in normalized response envelopes, persisted receipts, logs, or downstream prompt contexts once a provider call completes or fails.

Both streaming (`_collect_openai_stream`) and non-streaming (`_send_json`) transport paths MUST strip `reasoning_content` and `reasoning` text fields from `choices[*].message` before returning `TransportResponse.data`, while preserving numeric usage and stream telemetry (`usage.completion_tokens_details.reasoning_tokens`, `stream_summary.reasoning_chars`, `stream_summary.reasoning_present`) for accounting and diagnostics.

Downstream gateway repair loops (`_repair_payload`) and returned `LlmResponse` objects MUST expose only final visible `raw_content` / validated `data` and MUST NEVER forward reasoning text into subsequent retry, schema-repair, review, or enrichment messages.

#### Scenario: Non-streaming provider response includes reasoning_content
- **WHEN** an upstream provider returns a non-streaming JSON response containing `choices[0].message.reasoning_content` alongside `choices[0].message.content` and `usage.completion_tokens_details.reasoning_tokens`
- **THEN** the transport strips `reasoning_content` (and `reasoning`) from `TransportResponse.data` before returning or receipt persistence
- **AND** `choices[0].message.content` and numeric `usage` / `reasoning_tokens` are preserved intact

#### Scenario: Streaming provider response emits reasoning deltas
- **WHEN** an upstream SSE stream emits `delta.reasoning_content` / `delta.reasoning` fragments followed by `delta.content`
- **THEN** the normalized response contains only visible `content` in `choices[0].message.content` and records only numeric `reasoning_chars` / `reasoning_present` in `stream_summary`
- **AND** no reasoning text is retained in `LlmResponse`, persisted receipts, or logs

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

### Requirement: Development workpaper physical budget SHALL admit expanded high-output budgets fail-closed
`LlmRunBudget` single-request output-token admission for `company_profile_workpaper_development.2026-11-11` runs SHALL admit effective output-token budgets up to the configured high-output ceiling (at least `163_840` tokens, scalable up to `327_680` tokens when explicitly authorized by the run budget), while continuing to enforce total run token budget, request count, payload byte limit, recovery count, and absolute deadline fail-closed.

#### Scenario: Expanded 65536 or 120000 output-token request is admitted within run budget
- **WHEN** a workpaper development run with sufficient total token budget submits a request whose effective `max_output_tokens` is `65536` or `120000`
- **THEN** `LlmRunBudget.admit_request` admits the request and reserves `payload_utf8_bytes + 256 + effective_max_output_tokens`

#### Scenario: Request exceeding remaining total run budget still fails closed
- **WHEN** an expanded output-token request would push reserved plus charged tokens above `LlmRunBudget.max_tokens`
- **THEN** `LlmRunBudget.admit_request` rejects the request fail-closed without performing network I/O

## MODIFIED Requirements

### Requirement: Output-budget diagnostics distinguish valid excess from truncation
The gateway MUST decide response success from local parsing and schema validation, not from provider-reported token usage alone. A locally valid response whose reported output usage exceeds the requested budget MUST remain successful and carry `provider_output_budget_exceeded_valid_response`. Content that ends for a token-limit reason and cannot pass local parsing or schema validation MUST be classified as `response_truncated`, with safe requested/observed budget and finish-reason diagnostics when available. Missing usage MUST remain unknown and MUST NOT be fabricated as an excess.

When a concrete attempt fails with `response_truncated`:
1. The gateway MUST NOT append a `schema_repair` correction message containing the truncated or empty prior response to `messages`, and MUST NOT downgrade `reasoning_effort` or enable `disable_thinking`.
2. If same-source retries remain and the attempt's effective `max_output_tokens` was strictly below the profile's `max_output_tokens_cap` (when `max_output_tokens_cap > 0`), the gateway MUST escalate the retry payload's output-token budget toward `profile.max_output_tokens_cap` (subject to remaining `LlmRunBudget`) on the clean base payload.
3. If the attempt already executed at `profile.max_output_tokens_cap` (so no further same-profile output headroom exists) and logical-route failover has another eligible member, the gateway MUST stop redundant identical same-profile retries and surface `response_truncated` immediately for bounded cross-source failover.

#### Scenario: Provider exceeds the requested budget but returns valid JSON
- **WHEN** provider usage reports more output tokens than requested and the complete response passes local JSON and schema validation
- **THEN** the gateway returns success with `provider_output_budget_exceeded_valid_response`
- **AND** it does not retry, discard, or silently relabel the response as truncated

#### Scenario: Truncated attempt below profile cap escalates output tokens without lowering reasoning effort
- **WHEN** an attempt sent with `max_completion_tokens=32768` and `reasoning_effort="high"` ends with `finish_reason="length"` and invalid JSON on a profile with `max_output_tokens_cap=65536` and remaining retries
- **THEN** the next retry sends the clean base payload with `max_completion_tokens=65536` and unchanged `reasoning_effort="high"` without schema-repair prompt bloat

#### Scenario: Truncated attempt already at profile cap fails over without wasting identical retries
- **WHEN** an attempt sent at `max_completion_tokens == profile.max_output_tokens_cap` ends with `finish_reason="length"` and invalid JSON under a logical route with an eligible alternate member
- **THEN** the gateway does not waste additional identical retries on that capped profile and surfaces `response_truncated` so pool failover can try another eligible source
