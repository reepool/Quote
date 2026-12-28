## ADDED Requirements

### Requirement: Canonical summaries are refreshable from normalized state
The system SHALL recompute canonical series quality summaries from persisted normalized decisions and instrument statuses without rebuilding factor rows.

#### Scenario: Complete promoted series is refreshed
- **WHEN** every persisted instrument status is complete and no persisted decision is blocked
- **THEN** refreshed coverage SHALL be `1.0`, overall completeness SHALL be `success`, and conflict count SHALL be `0`

#### Scenario: Low-confidence paths remain separate
- **WHEN** persisted decisions include low-confidence or historical-single-source selections but no blocked selection
- **THEN** the system SHALL report those counts separately and SHALL NOT include them in conflict count

### Requirement: Summary repair preserves factor economics
Canonical summary maintenance MUST update only operational summary and scalar status fields.

#### Scenario: Summary refresh is applied
- **WHEN** an operator confirms a summary refresh
- **THEN** canonical factor row identities, factors, cumulative factors, selected sources, and source observations SHALL remain unchanged

#### Scenario: Summary refresh is previewed
- **WHEN** an operator runs summary refresh with `dry_run=true`
- **THEN** the system SHALL report before/after summary values and expected row counts without writing the database

### Requirement: Decision migration repairs stale summaries
The system SHALL refresh summary fields after normalized decision migration or verification succeeds.

#### Scenario: Decisions already exist in normalized storage
- **WHEN** migration finds a verified normalized decision set and a stale series summary
- **THEN** it SHALL recompute and persist the summary without duplicating decisions

