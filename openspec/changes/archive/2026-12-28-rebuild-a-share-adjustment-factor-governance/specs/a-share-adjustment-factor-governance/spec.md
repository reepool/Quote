## ADDED Requirements

### Requirement: Source observations remain isolated
The system SHALL persist A-share adjustment-factor observations with source, source profile, raw cumulative value, normalized event ratio, normalization version, and ingestion lineage without overwriting another source's observation.

#### Scenario: Same event is observed by two sources
- **WHEN** AkShare and BaoStock provide rows for the same instrument and ex-date
- **THEN** both observations SHALL remain queryable independently

### Requirement: Canonical cumulative factors use a source-independent basis
The system SHALL construct canonical cumulative factors from ordered normalized event ratios with a unit baseline and SHALL NOT concatenate raw cumulative values from different providers.

#### Scenario: Provider cumulative bases differ
- **WHEN** consecutive selected observations come from providers with incompatible raw cumulative bases
- **THEN** the canonical cumulative path SHALL use the event-ratio product and SHALL remain continuous across the source change

### Requirement: Normal writes contain source-basis transitions
The system SHALL preserve raw provider observations and SHALL rebase legacy-compatible A-share writes from event ratios rather than copying a different source's cumulative base.

#### Scenario: AkShare follows a BaoStock legacy row
- **WHEN** an AkShare event is written after the latest legacy row came from BaoStock
- **THEN** the legacy-compatible cumulative value SHALL equal the previous legacy cumulative value multiplied by the AkShare event ratio
- **AND** the unmodified AkShare cumulative value SHALL remain in the observation dataset

### Requirement: Canonical promotion is quality gated
The system SHALL require explicit coverage, internal-consistency, event-reconciliation, cumulative-anchor, and adjusted-price quality results before a canonical series version can be selected for production reads.

#### Scenario: Material conflicts remain
- **WHEN** a canonical rebuild exceeds a configured quality threshold or lacks required coverage
- **THEN** the series SHALL remain unpromoted and production reads SHALL remain on the configured existing dataset

#### Scenario: Targeted rebuild runs against an existing production version
- **WHEN** an operator rebuilds a subset of instruments or a full rebuild remains incomplete
- **THEN** the results SHALL remain in a non-production staging version
- **AND** the configured production version and its promotion status SHALL remain unchanged

### Requirement: Canonical coverage is explicit per instrument
The system SHALL distinguish a complete history with events, a complete history with no events, and an incomplete history for every instrument in a canonical version.

#### Scenario: Canonical row is absent
- **WHEN** adjusted quotes request an instrument with no canonical factor rows
- **THEN** the system SHALL return an identity factor only when the instrument is explicitly marked complete with no events
- **AND** otherwise SHALL use the configured fallback or return a clear availability error

### Requirement: Historical rebuild is resumable and bounded
The system SHALL support dry-run-first, checkpointed, sequential A-share source backfill by exchange, instrument, date range, chunk size, and request interval.

#### Scenario: Full-market rebuild is interrupted
- **WHEN** a write-mode rebuild stops after completing part of the instrument universe
- **THEN** a resumed run SHALL continue from its checkpoint without re-requesting completed instruments unless explicitly overridden

### Requirement: Factor datasets are auditable
The system SHALL provide bounded read access to source observations, canonical rows, series versions, quality status, and provenance.

#### Scenario: Operator investigates a mixed-source anomaly
- **WHEN** an operator queries an instrument and date range
- **THEN** the system SHALL return source observations and canonical values with source profiles and normalization versions
