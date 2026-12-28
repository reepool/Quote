## ADDED Requirements

### Requirement: Separate effective-date evidence
The system SHALL store derived special-action effective-date evidence separately
from raw CNInfo observations.

#### Scenario: Candidate announcement discovered
- **WHEN** an official announcement matches a missing-date special action
- **THEN** candidate evidence records the source event key, announcement metadata, search basis, and unresolved status without modifying raw `ex_date`

#### Scenario: Effective date resolved
- **WHEN** explicit official evidence provides an effective, resumption, listing, or consideration-delivery date
- **THEN** resolved evidence stores the date and basis while retaining the original CNInfo date fields unchanged

### Requirement: Bounded official discovery
The system SHALL discover official announcement candidates in a bounded window
derived from each event's structured announcement and record dates.

#### Scenario: Structured anchors are available
- **WHEN** a special action has an announcement or record date
- **THEN** discovery searches a limited surrounding period instead of the unbounded interval between unrelated corporate actions

### Requirement: Conservative factor use
The factor engine MUST NOT use candidate-only or unresolved evidence as an
effective date.

#### Scenario: Only metadata candidate exists
- **WHEN** an event has a matching announcement title but no explicit resolved date
- **THEN** the event remains pending and produces no CNInfo-derived factor

#### Scenario: Resolved evidence exists
- **WHEN** one current resolved evidence row identifies the effective date
- **THEN** factor derivation may use that date while reporting the evidence basis

