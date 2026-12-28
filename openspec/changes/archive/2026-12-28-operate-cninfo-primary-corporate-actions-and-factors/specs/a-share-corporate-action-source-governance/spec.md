## ADDED Requirements

### Requirement: Independent CNInfo and TDX event histories
The system SHALL maintain CNInfo structured corporate actions and TDX XDXR events as independent source datasets and MUST NOT overwrite one source with rows from the other.

#### Scenario: Same event differs by source
- **WHEN** CNInfo and TDX report different dates or economic fields for an instrument
- **THEN** both source records remain queryable with their original provenance

### Requirement: Endpoint and overall completeness are distinct
The system SHALL distinguish a successful empty CNInfo endpoint from overall corporate-action completeness.

#### Scenario: CNInfo empty but TDX has events
- **WHEN** CNInfo returns a successful empty structured response and TDX contains events in the interval
- **THEN** CNInfo endpoint coverage is recorded as empty while overall completeness remains unresolved

### Requirement: CNInfo-primary source reconciliation
The system SHALL reconcile CNInfo and TDX events using exact dates, trading-session shifts, and economic fields, with CNInfo selected as primary evidence when compatible.

#### Scenario: Shifted compatible event
- **WHEN** CNInfo and TDX events occur within the allowed trading-session distance and their economic fields agree within tolerance
- **THEN** the event is classified as a shifted match and retains both source dates

#### Scenario: TDX-only event
- **WHEN** TDX contains an event with no compatible CNInfo observation
- **THEN** the event remains a provenance-labelled fallback candidate and requires independent validation

### Requirement: Historical and incremental maintenance
The system SHALL support checkpointed full-history repair and sequential incremental CNInfo maintenance across SSE, SZSE, and BSE stocks, including delisted instruments in historical mode.

#### Scenario: Daily active-stock refresh
- **WHEN** the scheduled incremental task runs
- **THEN** it refreshes the configured recent interval for active stocks without modifying production factor tables

#### Scenario: Manual historical repair
- **WHEN** an operator runs the historical task with inactive instruments included
- **THEN** the task processes the selected historical universe with resume support and explicit partial states

### Requirement: Full structured baseline before exception recovery
The system SHALL complete structured CNInfo history collection and source-isolated derivation before requiring announcement-level recovery.

#### Scenario: Historical source disagreement
- **WHEN** deterministic reconciliation leaves historical CNInfo-only, TDX-only, or conflicting events
- **THEN** the system records exception classes and continues full-market processing rather than requiring immediate per-company semantic review

### Requirement: Source corrections remain auditable
The system SHALL mark observations missing from a later complete snapshot as inactive rather than deleting them.

#### Scenario: Official event disappears
- **WHEN** a previously current CNInfo event is absent from a complete later snapshot
- **THEN** the old event remains queryable with retirement run and reason
