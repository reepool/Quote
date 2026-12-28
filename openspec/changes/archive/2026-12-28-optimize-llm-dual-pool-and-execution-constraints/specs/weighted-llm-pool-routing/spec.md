## ADDED Requirements

### Requirement: Workloads with distinct reasoning profiles SHALL be separated into dedicated pools
The common LLM gateway configuration SHALL separate high-throughput extraction/classification workloads from deep-reasoning independent source-review workloads into dedicated pools with distinct membership, weights, and timeout budgets.

The `shared_semantic` pool SHALL serve logical routes `semantic_extraction` and `corporate_action_title_classification` using cost-effective, high-throughput extraction members (`scorpio:deepseek-flash`, `zai:glm-5.3-flash`, and `deepseek:deepseek-flash`) and SHALL exclude slow high-cost review-only models such as `scorpio:grok-4.7`.

A dedicated `workpaper_review` pool SHALL serve the logical route `workpaper_review` for independent source review with `scorpio:grok-4.7` (`reasoning_effort: "high"`) as weighted primary and `deepseek:deepseek-flash` and `scorpio:deepseek-flash` as failover backups, excluding models that underperform on strict audit severity grading (`zai:glm-5.3-flash`).

#### Scenario: Extraction and title classification route through shared_semantic without Grok
- **WHEN** a caller submits `LlmRequest(profile="semantic_extraction")` or `LlmRequest(profile="corporate_action_title_classification")`
- **THEN** the gateway routes through pool `shared_semantic` across `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, and `deepseek:deepseek-flash` according to their configured weights and never selects `scorpio:grok-4.7`

#### Scenario: Independent source review routes through dedicated workpaper_review pool
- **WHEN** a caller submits `LlmRequest(profile="workpaper_review")`
- **THEN** the gateway routes through pool `workpaper_review` prioritizing `scorpio:grok-4.7` with `reasoning_effort="high"` and failing over to `deepseek:deepseek-flash` or `scorpio:deepseek-flash` on eligible failures

### Requirement: Shared HTTP transport connection pools SHALL aggregate capacity across distinct provider resources
When `LlmClient` constructs its default shared `HttpxOpenAICompatibleTransport`, the transport `max_connections` and `max_keepalive_connections` limits SHALL be calculated as the sum of `http_max_connections` and `http_max_keepalive_connections` across all distinct configured `provider_resources` (bounded by a safe positive ceiling), rather than taking only the maximum of a single resource. `LogicalProfileDescription` SHALL likewise aggregate distinct provider-resource HTTP connection limits for the profiles in that logical route.

#### Scenario: Concurrent multi-provider traffic does not starve shared HTTP connections
- **WHEN** `scorpio:deepseek` (`http_max_connections=70`), `deepseek` (`22`), and `zai` (`22`) are configured simultaneously
- **THEN** the shared transport configures at least `114` total connections (`70 + 22 + 22`) so concurrent requests to all three providers do not trigger `httpx.PoolTimeout`

## MODIFIED Requirements

### Requirement: Failover SHALL be bounded by one logical execution deadline
The gateway SHALL attempt bounded same-source retries and schema repair before cross-source failover. A route SHALL use one absolute execution deadline after its first transport-send admission; it SHALL apply to same-source retry, backoff, repair, member selection, failover, and all subsequent concrete attempts. Each transport attempt timeout SHALL be the minimum of the selected concrete profile attempt timeout, request override, and remaining route budget. A new attempt MUST NOT begin when remaining execution budget is below configured minimum attempt budget.

Failover SHALL require a terminal classified error in configured `failover.on`, an untried eligible member, remaining deadline, and an unused `max_hops` budget. `DEFAULT_FAILOVER_CODES` SHALL support `rate_limit_error`, `transient_transport_error`, `provider_error`, `response_parse_error`, `response_truncated`, and `schema_validation_error`. Configuration, route validation, cancellation, and deadline failures MUST NOT fail over. Authentication failures MUST NOT fail over unless `allow_auth_failover=true`; that exceptional path SHALL emit a high-priority operational signal.

#### Scenario: First source timeout leaves bounded failover time
- **WHEN** the first concrete source consumes part of a 60-second logical execution deadline and then fails with a retryable timeout
- **THEN** the next eligible source receives only the remaining budget, not a new 60-second timeout

#### Scenario: Truncated response triggers cross-source failover
- **WHEN** a concrete source fails with `response_truncated` and `response_truncated` is included in `failover.on` while an untried eligible member and sufficient deadline remain
- **THEN** the gateway fails over to the next eligible member instead of aborting the logical request

#### Scenario: No eligible source yields a classified terminal error
- **WHEN** all compatible members are unavailable, open, already attempted, or have exhausted the hop/deadline budget
- **THEN** the gateway returns or raises a classified fail-closed route error with safe attempt lineage and no business data

### Requirement: Pool member health SHALL use a circuit breaker separate from quota control
Each pool member SHALL maintain `closed`, `open`, and `half_open` circuit states. Configured classified failures—including `rate_limit_error`, `transient_transport_error`, `provider_error`, `response_parse_error`, `response_truncated`, and `schema_validation_error`—SHALL open the circuit after its threshold; after cooldown, only the configured bounded half-open probe capacity may be admitted. A successful probe SHALL close and reset the circuit; a failed probe SHALL reopen it. Circuit state SHALL be testable with an injected fake clock and observable without secrets. Truncation and schema failures SHALL NOT be misreported as provider HTTP quota congestion.

#### Scenario: Open member is skipped during routing
- **WHEN** a member circuit is open and another compatible healthy member exists
- **THEN** new logical requests are dispatched to the healthy member rather than the open member

#### Scenario: Repeated truncation opens member circuit without quota congestion false alarm
- **WHEN** a member hits consecutive `response_truncated` failures reaching `failure_threshold`
- **THEN** its pool circuit opens so subsequent requests route directly to healthy members while provider quota congestion counters remain unaffected

#### Scenario: Half-open probe recovers a member
- **WHEN** an open member's cooldown expires and its permitted probe succeeds
- **THEN** the member changes to closed and resumes weighted eligibility
