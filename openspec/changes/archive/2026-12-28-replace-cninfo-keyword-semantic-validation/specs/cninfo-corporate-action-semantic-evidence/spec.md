## ADDED Requirements

### Requirement: LLM extraction returns evidence-bound semantic facts
The system SHALL require every v3 CNInfo date fact and economic primitive to include stable identity and exact semantic evidence spans that bind the typed assertion to one archived official quote.

#### Scenario: Economic primitive carries typed spans
- **WHEN** the LLM extracts a cash total from an official announcement
- **THEN** the response includes exact subject, relation, value, and unit text plus the referenced evidence identity

#### Scenario: Date fact carries role and value spans
- **WHEN** the LLM extracts a resumption date from an official announcement
- **THEN** the response includes exact role text and date text plus a stable date fact identity

### Requirement: Deterministic validation does not enumerate announcement semantics
The v3 deterministic validator SHALL validate exact span existence, identity, date and numeric parsing, unit compatibility, bounded association, and formula consistency without using action, date-role, or beneficiary-scope keyword lists to approve semantic meaning.

#### Scenario: Previously unseen valid wording
- **WHEN** an economic assertion uses official wording that is absent from Python keyword patterns but its structured spans and semantic verification are valid
- **THEN** the assertion remains eligible for deterministic derivation

#### Scenario: Altered numeric evidence
- **WHEN** the declared primitive value does not equal the exact cited value span after deterministic normalization
- **THEN** the primitive is rejected and the analysis requires review

### Requirement: Independent semantic verification gates typed assertions
The resolver SHALL submit a second bounded request through the common LLM gateway to verify each extracted assertion's type or date role and, for economic assertions, beneficiary scope.

#### Scenario: Semantic verifier approves an assertion
- **WHEN** the verifier returns one unique positive decision matching an extracted assertion identity
- **THEN** that assertion may proceed to deterministic formula validation

#### Scenario: Semantic verifier finds wrong fact type
- **WHEN** the extractor labels a share total as a cash total and the verifier rejects the type binding
- **THEN** the cash primitive is excluded and the analysis cannot become a validated candidate

#### Scenario: Verifier is unavailable
- **WHEN** extraction succeeds but the semantic-verification request fails with a classified gateway error
- **THEN** the extraction and safe verifier error lineage are retained and the analysis becomes manual required

### Requirement: Financial calculations remain deterministic
The system SHALL derive normalized corporate-action terms only from structurally and semantically verified primitives using the bounded Decimal formula catalog.

#### Scenario: Verified cash total is derived through verified share facts
- **WHEN** a cash total, distributed share total, and distributed share ratio pass all evidence gates with compatible scope
- **THEN** the program computes the per-share cash term and records formula inputs, output, tolerance, and evidence lineage

#### Scenario: LLM arithmetic is ignored
- **WHEN** the LLM returns an economic term that conflicts with the deterministic formula result
- **THEN** the analysis records a conflict and requires review

### Requirement: Schema-versioned compatibility and lineage are preserved
The system SHALL keep v1 and v2 analyses readable and reviewable while persisting v3 extraction and semantic-verifier lineage without a database migration.

#### Scenario: Historical v2 review
- **WHEN** a reviewer opens an existing v2 analysis
- **THEN** the system dispatches the v2 validator and does not require v3 semantic spans

#### Scenario: New v3 analysis persistence
- **WHEN** a v3 two-pass analysis completes
- **THEN** the stored result contains extraction facts, semantic decisions, deterministic derivations, verifier lineage, and aggregate usage metrics
