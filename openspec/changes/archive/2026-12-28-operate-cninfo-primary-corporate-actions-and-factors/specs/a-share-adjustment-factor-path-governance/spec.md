## ADDED Requirements

### Requirement: CNInfo-derived event factor path
The system SHALL derive and persist a unit-baseline cumulative adjustment-factor path from current effective CNInfo events and unadjusted daily prices.

#### Scenario: Complete cash and bonus event
- **WHEN** a CNInfo event has an effective trading date, economic fields, and previous close
- **THEN** the system calculates the event factor, updates the cumulative product, and stores source and calculation evidence

#### Scenario: Missing factor evidence
- **WHEN** an event lacks an ex-date, previous close, or valid denominator
- **THEN** the system records a pending reason and does not fabricate a factor

### Requirement: Same-date event aggregation
The system MUST aggregate all effective CNInfo rows for one instrument and trading date before calculating one event factor.

#### Scenario: Dividend and rights issue share a date
- **WHEN** a dividend row and a rights row resolve to the same effective trading date
- **THEN** cash, share, and rights proceeds are combined into one factor calculation

### Requirement: Independent source factor paths
The system SHALL preserve CNInfo-derived, TDX-derived, Sina, and BaoStock factor paths with distinct source profiles.

#### Scenario: Query one factor path
- **WHEN** a caller filters factor observations by source profile
- **THEN** only that independently maintained path is returned

#### Scenario: Source disagreement during full-market rebuild
- **WHEN** CNInfo-derived and TDX-derived events disagree
- **THEN** both independently derived paths are persisted and the disagreement is reported without blocking path storage

### Requirement: Benchmark-first factor source selection
The system SHALL complete independent path persistence and publish source-neutral full-market comparison evidence before selecting a primary factor source.

#### Scenario: Full-market benchmark completes
- **WHEN** the governed full-market rebuild has persisted available independent paths
- **THEN** the system reports source coverage, comparable-instrument ratios, normalized cumulative-error distributions, threshold exceedances, and `source_selection_status=deferred`

#### Scenario: Targeted benchmark completes
- **WHEN** a benchmark covers only selected instruments or exchanges
- **THEN** it remains diagnostic evidence and cannot select or promote a full-market primary source

### Requirement: Event and cumulative comparison gates
The system SHALL compare source paths at event level and normalized cumulative-path level and MUST NOT treat cumulative convergence as resolution of event conflicts.

#### Scenario: Offsetting event errors
- **WHEN** multiple event discrepancies produce a small final cumulative difference
- **THEN** event conflicts remain reported and block automatic promotion

### Requirement: Explicit versioned canonical candidate
The system SHALL build a versioned canonical candidate only when explicitly requested, without changing production reads automatically.

#### Scenario: Default rebuild
- **WHEN** a manual or scheduled rebuild runs with default parameters
- **THEN** it persists independent paths and benchmark status without creating canonical rows

#### Scenario: Candidate passes targeted validation only
- **WHEN** a targeted subset passes all comparison gates
- **THEN** the result remains a staging candidate and is not promoted as a full-market production series

#### Scenario: Full-market promotion eligibility
- **WHEN** full-market coverage, pending-factor, event-conflict, and cumulative-error gates all pass
- **THEN** the series is marked promotion-eligible for a separate explicit promotion action
