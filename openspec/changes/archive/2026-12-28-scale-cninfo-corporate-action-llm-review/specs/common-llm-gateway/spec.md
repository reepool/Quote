## ADDED Requirements

### Requirement: Provider output token budgets SHALL be explicit and observable

The gateway SHALL allow each LLM profile to select exactly one supported provider field for a request-level maximum output token budget. The allowed fields SHALL be `max_tokens` and `max_completion_tokens`, the default SHALL preserve the existing `max_tokens` behavior, and the gateway SHALL reject unsupported field names before network I/O. When provider usage reports output tokens above the requested budget, the response SHALL remain available but SHALL include a stable warning and redacted diagnostics with requested and observed counts.

#### Scenario: Profile uses max completion tokens

- **WHEN** an enabled profile configures `max_output_tokens_field=max_completion_tokens` and the request sets `max_output_tokens=4096`
- **THEN** the provider payload contains `max_completion_tokens=4096`, does not contain `max_tokens`, and retains the token budget in request lineage

#### Scenario: Existing profile keeps backward compatibility

- **WHEN** a profile omits `max_output_tokens_field`
- **THEN** the gateway sends `max_tokens` exactly as before and existing adapters require no configuration migration

#### Scenario: Provider reports a budget overrun

- **WHEN** the request budget is 4096 and provider usage reports more than 4096 output tokens
- **THEN** the successful response includes `provider_output_budget_exceeded`, logs only requested/observed counts and hashes, and does not discard otherwise schema-valid business data

#### Scenario: Unsupported token field fails closed

- **WHEN** a profile configures an output token field outside the allowed set
- **THEN** configuration loading or request preparation fails before transport and no provider request is sent
