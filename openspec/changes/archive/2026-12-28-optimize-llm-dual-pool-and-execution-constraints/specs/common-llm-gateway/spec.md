## ADDED Requirements

### Requirement: Concrete profiles SHALL support declarative output-token floors and thinking-mode controls
`LlmProfile` SHALL support an optional non-negative integer `min_output_tokens` (default `0`, rejecting booleans, negatives, and non-integers) and an optional strict boolean `disable_thinking` (default `False`) parsed from JSON configuration, serialized in `safe_dict()`, and included in the deterministic route fingerprint contract.

When `profile.min_output_tokens > 0`, `LlmClient` SHALL compute the effective wire output-token budget as `max(request.max_output_tokens or 0, profile.min_output_tokens)` so strict-cap reasoning upstreams automatically receive sufficient token headroom without requiring legacy callers to override every call site. The effective output-token budget SHALL be used for both request payload construction and `LlmRunBudget` reservation.

#### Scenario: Profile min_output_tokens enforces 32768 floor for legacy callers
- **WHEN** a concrete profile declares `min_output_tokens=32768` and a caller submits `LlmRequest(max_output_tokens=2500)` or `LlmRequest(max_output_tokens=12000)`
- **THEN** the gateway sends `32768` in the profile's `max_output_tokens_field` and reserves `32768` output tokens in physical budget accounting

#### Scenario: Explicit caller budget above floor is preserved
- **WHEN** a concrete profile declares `min_output_tokens=16384` and a caller submits `LlmRequest(max_output_tokens=32768)`
- **THEN** the gateway sends `32768` without clamping down to the floor

#### Scenario: disable_thinking loads declaratively from configuration
- **WHEN** a concrete profile sets `"disable_thinking": true` in `config/13_llm.json`
- **THEN** `LlmProfile.from_mapping` sets `profile.disable_thinking is True`, `LlmClient` sends `"thinking": {"type": "disabled"}`, and changing `disable_thinking` changes the route fingerprint

### Requirement: Development unpriced physical budget SHALL admit configured high-output reasoning requests
`LlmRunBudget` single-request output-token admission for `company_profile_workpaper_development.2026-11-11` runs SHALL admit effective output-token budgets up to `32_768` tokens while continuing to enforce total token, request count, payload byte, and deadline limits fail-closed.

#### Scenario: 32768 output-token request is admitted by development workpaper budget
- **WHEN** a workpaper development run submits a request with effective `max_output_tokens=32768` within remaining total token and byte budgets
- **THEN** `LlmRunBudget.admit_request` admits the request instead of failing with `payload_not_admitted`

#### Scenario: Output request above 32768 ceiling fails closed
- **WHEN** a workpaper development run submits a request with effective `max_output_tokens=32769`
- **THEN** `LlmRunBudget.admit_request` rejects the request fail-closed with `payload_not_admitted`

## MODIFIED Requirements

### Requirement: Output-budget diagnostics distinguish valid excess from truncation
The gateway MUST decide response success from local parsing and schema validation, not from provider-reported token usage alone. A locally valid response whose reported output usage exceeds the requested budget MUST remain successful and carry `provider_output_budget_exceeded_valid_response`. Content that ends for a token-limit reason and cannot pass local parsing or schema validation MUST be classified as `response_truncated`, with safe requested/observed budget and finish-reason diagnostics when available. Missing usage MUST remain unknown and MUST NOT be fabricated as an excess.

When a concrete attempt fails with `response_truncated` and same-source retries remain, the gateway MUST NOT append a `schema_repair` correction message containing the truncated or empty prior response to `messages`; it MUST retry using the clean base payload (for example, to hit a healthy upstream behind an aggregator) and otherwise surface `response_truncated` for bounded cross-source failover.

#### Scenario: Provider exceeds the requested budget but returns valid JSON
- **WHEN** provider usage reports more output tokens than requested and the complete response passes local JSON and schema validation
- **THEN** the gateway returns success with `provider_output_budget_exceeded_valid_response`
- **AND** it does not retry, discard, or silently relabel the response as truncated

#### Scenario: Token-limit response is incomplete
- **WHEN** the provider finish reason indicates a token limit and the returned content is incomplete or schema-invalid
- **THEN** any remaining same-source retry resends the unmodified base payload without schema-repair prompt bloat, and if truncation persists the final failure is typed `response_truncated`
- **AND** diagnostics preserve the finish reason and available budget data without exposing full prompt content

### Requirement: Routed execution reserves bounded failover time
When a logical route has failover enabled and another hop remains, the gateway MUST bound the current physical source attempt so it does not consume the entire logical execution deadline. An attempt timeout caused by that bound MUST remain a transient, lineage-recorded source failure eligible for the configured next member. All source attempts MUST continue sharing one absolute logical deadline and MUST NOT exceed the configured hop limit.

Repository pool and profile timeouts (`queue_timeout_seconds`, `attempt_timeout_seconds`, `timeout_seconds`, and `failover.max_hops`) MUST be sized coherently so that on a healthy first hop the divided routed-attempt window (`timeout_seconds / eligible_attempts`) is at least the selected profile's `attempt_timeout_seconds` and queued requests under RPM/concurrency throttling are not prematurely aborted by short queue timeouts.

#### Scenario: First source stalls within a multi-model route
- **WHEN** the first selected source does not respond before its bounded routed-attempt window and another eligible hop remains
- **THEN** the gateway records a transient attempt timeout and selects another eligible member with the remaining logical budget

#### Scenario: Coherent repository timeouts do not starve first-hop attempt window
- **WHEN** a routed request executes against `shared_semantic` or `workpaper_review` using default configured profile timeouts
- **THEN** hop 1 receives at least the selected profile's configured `attempt_timeout_seconds` (for example `420s` for `scorpio:deepseek-flash` and `540s` for `scorpio:grok-4.7`) while still reserving full budget for failover hops

#### Scenario: No alternate hop remains
- **WHEN** failover is disabled, the hop limit is exhausted, or the remaining time is below the configured useful-attempt minimum
- **THEN** the gateway does not start another source attempt and returns the authoritative typed failure
