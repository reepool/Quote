## ADDED Requirements

### Requirement: Date applicability is event-specific
The system SHALL classify corporate-action date fields as required, supporting, conditional, or inapplicable according to a versioned source-profile and action-type policy.

#### Scenario: Cash dividend has no share-arrival date
- **WHEN** a cash-only dividend has a null share-arrival date
- **THEN** the event is not marked incomplete solely for that null field

#### Scenario: Effectful event lacks an effective date
- **WHEN** an SSE or SZSE dividend, distribution, bonus, capitalization, mixed, or rights event has economic effect but neither a raw nor governed effective date
- **THEN** the event is included in the unresolved governance queue

#### Scenario: CNInfo does not support BSE
- **WHEN** a BSE CNInfo observation has a missing effective date
- **THEN** it is reported as source unsupported and is not sent to CNInfo discovery or LLM resolution

### Requirement: Event governance state is durable and auditable
The system SHALL maintain one idempotent current governance state per CNInfo source event derived from raw observations, official evidence, analyses, and reviews.

#### Scenario: Candidate announcement exists
- **WHEN** an unresolved event has official candidate announcement evidence but no completed analysis
- **THEN** its state identifies candidate coverage and the next action as semantic resolution

#### Scenario: Official reviewed date exists
- **WHEN** an event has one governed resolved effective-date evidence record
- **THEN** its state is terminal resolved and retains the resolved date and lineage identity

#### Scenario: No announcement is selected
- **WHEN** a complete bounded official scan selects no matching announcement
- **THEN** the state is evidence unavailable, remains distinguishable from non-effective, and is retryable

#### Scenario: Empty evidence is not repeatedly scanned by default
- **WHEN** an event already has an evidence-unavailable state and no explicit retry is requested
- **THEN** it remains visible in the unresolved inventory but does not occupy the normal discovery batch

#### Scenario: Operator explicitly retries empty evidence
- **WHEN** an operator enables evidence-unavailable retry after source coverage or search policy changes
- **THEN** the event becomes eligible for a new bounded official-announcement scan

#### Scenario: Cancellation is model-only
- **WHEN** an LLM analysis describes a cancellation but no governed review confirms it
- **THEN** the event remains manual required and is not terminal non-effective

#### Scenario: Rejected analysis contains cancellation wording
- **WHEN** a rejected analysis or free-form review note contains cancellation wording but the validated terminal reason is absent
- **THEN** the event remains non-terminal and continues to block factor completeness

### Requirement: Full-market governance uses deterministic bounded stages
The system SHALL select stable event-key batches and run inventory, discovery, resolution, and optional factor scopes without changing the selected population between stages.

#### Scenario: Exact event batch is selected
- **WHEN** an operator supplies a target offset and maximum event count
- **THEN** each stage receives the same ordered source-event keys

#### Scenario: Dry-run discovers new candidates
- **WHEN** discovery dry-run finds announcements that are not persisted
- **THEN** the report identifies them as awaiting a write discovery pass and does not claim LLM analysis occurred for those new candidates

#### Scenario: One event fails
- **WHEN** discovery, document processing, LLM access, validation, or persistence fails for one event
- **THEN** other events continue and the failed event receives a retryable state with a classified reason

### Requirement: Effective-date discovery uses role-aware windows
The system SHALL use record, share-arrival, announcement, and trading-calendar information without combining contradictory dates into one unbounded interval.

#### Scenario: Record and arrival dates support one trading-day candidate
- **WHEN** a record date is followed by one governed trading day before or near the share-arrival date
- **THEN** that trading day is retained as an effective-date candidate and the surrounding dates form the primary announcement window

#### Scenario: Announcement date is an outlier
- **WHEN** an announcement date is distant from a close record-date and share-arrival cluster
- **THEN** the close cluster and announcement date form separate bounded windows rather than causing the event to be skipped

### Requirement: Announcement titles are classified semantically
The system SHALL send every announcement identity and title returned by the bounded event windows to the common LLM gateway and validate a structured three-state classification.

#### Scenario: Compensation-share implementation title lacks dividend keywords
- **WHEN** an announcement title semantically describes implementation of compensation-share distribution without containing the fixed dividend vocabulary
- **THEN** it can be classified relevant or possibly relevant and proceed to document retrieval

#### Scenario: LLM omits or invents an announcement
- **WHEN** the classification response does not cover every supplied announcement exactly once or contains an unknown announcement identity
- **THEN** the event is retryable and no evidence-unavailable conclusion is recorded

#### Scenario: Title is unrelated
- **WHEN** the LLM classifies a supplied title as unrelated
- **THEN** the decision is persisted as rejected evidence with model and prompt lineage and does not enter document parsing

### Requirement: Terminal outcomes are conservative
The system SHALL distinguish resolved, non-effective, superseded, manual-required, conflict, evidence-unavailable, and retryable outcomes, and SHALL require governed evidence or review for terminal financial conclusions.

#### Scenario: Reviewed non-effective event
- **WHEN** a governed review explicitly confirms that an event was not implemented
- **THEN** the event is terminal non-effective and does not block effective-date completeness

#### Scenario: Conflicting dates remain unresolved
- **WHEN** official evidence or reviewed analyses contain incompatible effective dates
- **THEN** the event is conflict/manual required, publishes no single resolved date, and continues to block factor completeness

### Requirement: Historical and incremental workflows share one policy
The system SHALL use the same applicability, state derivation, evidence, validation, and promotion rules for historical batches and future incremental CNInfo events.

#### Scenario: New daily partial event appears
- **WHEN** CNInfo daily ingestion creates a new SSE/SZSE event requiring an effective date
- **THEN** the incremental governance entry can discover and resolve it using the same bounded orchestration

#### Scenario: Late observation has historical business dates
- **WHEN** a newly created or updated observation has an announcement date or fiscal period outside the incremental lookback
- **THEN** observation time selects it for governance and exact-key discovery searches its own bounded historical evidence window

#### Scenario: Incremental scheduler remains guarded
- **WHEN** the new workflow is deployed before historical validation is complete
- **THEN** automatic incremental LLM execution remains disabled and dry-run by default

### Requirement: Governance state is queryable
The system SHALL expose paginated read-only governance-state results filtered by instrument, resolution state, terminal status, and next action.

#### Scenario: Operator inspects unresolved workload
- **WHEN** an operator queries non-terminal states
- **THEN** the response returns bounded event identity, applicability, state reason, next action, and lineage diagnostics without exposing secrets or modifying data
