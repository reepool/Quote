## ADDED Requirements

### Requirement: BSE official recent announcements are scanned once per market window
The system SHALL query the BSE official recent-market announcement feed once per requested daily window and SHALL locally filter relevant instruments and titles.

#### Scenario: Daily BSE discovery runs
- **WHEN** the A-share corporate-action daily task includes BSE
- **THEN** the system SHALL scan bounded BSE market pages newest-first and SHALL NOT issue one full-market scan per BSE instrument

#### Scenario: Requested start date is reached
- **WHEN** a scanned page contains announcements older than the requested overlap start date
- **THEN** discovery SHALL stop after completing the boundary page and report the observed bounds

### Requirement: BSE implementation PDFs produce source-isolated observations
The system SHALL parse standard BSE equity-distribution implementation PDFs into normalized source-neutral corporate-action observations while preserving BSE provenance.

#### Scenario: Standard implementation PDF is parsed
- **WHEN** an official BSE PDF explicitly states per-ten-share distribution terms, record date, and ex-date
- **THEN** the system SHALL persist per-share economic terms, labeled dates, official attachment lineage, and a deterministic source event key under `source=bse`

#### Scenario: Document terms are incomplete
- **WHEN** deterministic parsing cannot establish required economic terms or the ex-date
- **THEN** the system SHALL report a partial parse and SHALL NOT fabricate a complete implemented event

### Requirement: BSE official coverage remains bounded and honest
The system MUST distinguish recent-window official evidence from full-history event completeness.

#### Scenario: Recent window completes
- **WHEN** the provider scans through the requested recent start date without request or parsing-container failure
- **THEN** the system SHALL mark only that requested interval complete and SHALL NOT assert BSE full-history completeness

#### Scenario: Feed is truncated or fails
- **WHEN** the provider cannot reach the requested start date or a page request fails
- **THEN** coverage SHALL be partial or indeterminate, the prior cursor SHALL remain unchanged, and TDX/Sina maintenance SHALL continue independently

### Requirement: BSE official evidence does not overwrite factor sources
The BSE official path SHALL remain independent from current BSE factor and XDXR source tables.

#### Scenario: Official observation is persisted
- **WHEN** a BSE implementation event is accepted
- **THEN** it SHALL NOT overwrite Sina/AkShare factors, TDX XDXR rows, CNInfo observations, or the SSE/SZSE canonical series

