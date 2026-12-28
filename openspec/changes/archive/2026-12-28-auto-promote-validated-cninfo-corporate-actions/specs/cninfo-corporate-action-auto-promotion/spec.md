## ADDED Requirements

### Requirement: High-confidence CNInfo candidates shall be eligible for automatic promotion
The system SHALL classify a CNInfo analysis as automatically promotable only when it uses the current governed schema and parser, has `validated_candidate` status, passes every deterministic gate, completes independent semantic verification, has complete native-text evidence and context, represents an implemented event, has no conflicts, and meets the configured confidence threshold.

#### Scenario: All promotion gates pass
- **WHEN** a current-version CNInfo analysis satisfies every automatic-promotion condition
- **THEN** the system SHALL classify it as eligible for straight-through promotion

#### Scenario: Any uncertainty remains
- **WHEN** an analysis uses OCR, has incomplete context, a non-final stage, stale versions, failed gates, unresolved language, conflicts, insufficient confidence, or missing date evidence
- **THEN** the system SHALL not automatically promote it
- **AND** the analysis SHALL remain available in the appropriate review queue

### Requirement: Automatic promotion shall reuse governed review persistence
The system SHALL promote an eligible candidate through the existing resolution-review validation and atomic persistence path using a versioned system reviewer identity.

#### Scenario: Eligible candidate is promoted
- **WHEN** automatic promotion runs for an eligible unreviewed analysis
- **THEN** the system SHALL revalidate archived official pages
- **AND** it SHALL persist an auditable resolved review, resolved terms, and reviewed effective-date evidence atomically
- **AND** it SHALL not modify raw observations or production adjustment factors

#### Scenario: Revalidation fails
- **WHEN** the existing review path cannot reproduce all evidence gates or select complete official date evidence
- **THEN** automatic promotion SHALL fail closed without partial resolved writes
- **AND** the event SHALL remain available for human review

### Requirement: Human decisions shall take precedence
The system SHALL not automatically promote an event that already has any explicit review decision.

#### Scenario: Prior review exists
- **WHEN** an event has a prior resolved, rejected, conflict, or manual-required review
- **THEN** automatic promotion SHALL skip the event and preserve the existing decision

### Requirement: Resumed analyses shall be promotable without another LLM request
The system SHALL evaluate a matching persisted analysis for automatic promotion before skipping it under resume behavior.

#### Scenario: Current validated analysis is resumed
- **WHEN** `resume=true` finds a matching current-version validated analysis and no prior review exists
- **THEN** the system SHALL evaluate and, if eligible, promote that stored analysis without invoking the LLM

### Requirement: Automatic-promotion outcomes shall be observable
Task results and reports SHALL expose whether automatic promotion is enabled and count eligible, promoted, skipped, failed, and remaining manual-review outcomes.

#### Scenario: Mixed batch completes
- **WHEN** a batch contains promotable and uncertain analyses
- **THEN** the report SHALL distinguish automatic promotions from machine rework, quick review, and deep review
- **AND** it SHALL include bounded skip or failure reasons

### Requirement: Dry runs shall not write promotion state
Dry-run execution SHALL evaluate automatic-promotion eligibility without writing reviews, resolved terms, effective-date evidence, raw observations, or production factors.

#### Scenario: Dry-run candidate is eligible
- **WHEN** a dry-run analysis satisfies all automatic-promotion conditions
- **THEN** the report SHALL count it as eligible
- **AND** no promotion records SHALL be written
