## ADDED Requirements

### Requirement: Official date facts SHALL preserve multiple semantic roles
The system SHALL represent each explicit company-action date as a separate evidence-bound date fact containing the date, semantic date type, date basis, and one or more exact official evidence references. Multiple date facts MAY share the same calendar date without being treated as conflicting when their semantic roles differ.

#### Scenario: Listing and resumption share one date
- **WHEN** an official share-reform announcement states that consideration shares list and trading resumes on the same date
- **THEN** the analysis stores separate `listing_date` and `resumption_date` facts linked to their official quotes and retains both facts

#### Scenario: Date role lacks official evidence
- **WHEN** the model returns a date role that is not stated in any referenced official quote containing that date
- **THEN** the date fact fails validation and cannot become the canonical effective-date role

### Requirement: Canonical effective dates SHALL be selected deterministically
The system SHALL select the canonical `effective_date`, `effective_date_type`, and `date_basis` from validated date facts using event-type-compatible factor-date priority. It SHALL NOT select a date role solely because the model marked it primary or because it is the latest date.

#### Scenario: Share reform uses resumption date
- **WHEN** a validated share-reform event contains same-day listing and resumption facts and no ex-date fact
- **THEN** the canonical effective date uses the validated resumption-date role while retaining the listing-date fact

#### Scenario: Same-role dates conflict
- **WHEN** validated evidence contains two different dates for the same factor-relevant role
- **THEN** the event remains manual review and no canonical date is selected automatically

### Requirement: LLM economic extraction SHALL return primitive official facts
The business schema SHALL allow the model to return typed primitive economic facts with value, unit, beneficiary/base scope, and evidence references. Primitive values and scopes MUST occur in verified official quotes and SHALL NOT be accepted from model reasoning alone.

#### Scenario: Extract distribution totals and ratios
- **WHEN** an official announcement states a bonus-share total, bonus ratio, and cash total for the same shareholder scope
- **THEN** the structured analysis returns separate primitive facts for each value with approved units, common scope, and exact evidence references

#### Scenario: Primitive scope is unsupported
- **WHEN** a total or ratio does not identify the relevant shareholder/base scope in official evidence
- **THEN** the primitive remains unvalidated and cannot participate in automatic derivation

### Requirement: Economic terms SHALL use an approved deterministic formula catalog
The system SHALL independently derive normalized per-share economic terms only through named approved formulas using decimal arithmetic. It SHALL record formula ID, input fact IDs, normalized inputs, output field/value/unit, tolerance, and evidence lineage, and SHALL reject arbitrary model-provided expressions.

#### Scenario: Derive cash per share through a distribution base
- **WHEN** the same official scope provides a distributed-share total, the matching distributed-share ratio, and a cash total
- **THEN** the system derives the eligible base shares and cash per share, records both calculation steps, and accepts the term only when the result matches the model term within tolerance

#### Scenario: Direct ratio is explicit
- **WHEN** an official quote directly states a per-share or per-ten-share economic term
- **THEN** the system normalizes the direct ratio, records a direct-evidence derivation, and does not require an inferred denominator

#### Scenario: Formula inputs use different scopes
- **WHEN** candidate totals or ratios refer to different shareholder scopes
- **THEN** the formula is inapplicable and the event remains manual review

#### Scenario: Deterministic results conflict
- **WHEN** two applicable approved formulas produce materially different values for the same economic term
- **THEN** the system records a derivation conflict and does not validate the term automatically

### Requirement: Deterministic derivations SHALL control evidence gates
The `economic_terms_in_evidence` gate SHALL pass only when every non-null canonical economic term is directly supported by official evidence or independently reproduced by an approved deterministic derivation. Date gates SHALL use validated date facts rather than model field tags alone.

#### Scenario: Model arithmetic is reproducible
- **WHEN** the model returns a derived economic term and the approved formula catalog independently reproduces it from validated primitives
- **THEN** the economic evidence gate passes and the derivation lineage is persisted

#### Scenario: Model arithmetic cannot be reproduced
- **WHEN** the model returns a value that cannot be obtained from direct evidence or approved formulas
- **THEN** the economic evidence gate fails even when the response conforms to JSON Schema

### Requirement: Schema-version compatibility SHALL preserve historical review
The system SHALL persist the response schema version and SHALL validate or review each analysis using the matching version contract. Introducing v2 date and primitive facts SHALL NOT make stored v1 analysis rows unreadable or unreviewable.

#### Scenario: Review a legacy v1 analysis
- **WHEN** an operator reviews an existing v1 analysis after v2 deployment
- **THEN** the review path validates it with the v1 contract and preserves existing behavior

#### Scenario: Persist a v2 analysis
- **WHEN** a new analysis uses the v2 response schema
- **THEN** the stored result includes v2 date facts, primitive facts, deterministic derivations, and versioned prompt/parser lineage without rewriting prior analyses

### Requirement: Derived facts SHALL remain candidate-only until explicit review
Validated date and economic derivations SHALL remain analysis lineage and SHALL NOT modify raw CNInfo observations, resolved terms, effective-date evidence, or production factors without the existing explicit review operation.

#### Scenario: All v2 gates pass
- **WHEN** a v2 analysis has complete official evidence and all deterministic gates pass
- **THEN** it becomes `validated_candidate / quick_review` while raw observations and production factors remain unchanged
