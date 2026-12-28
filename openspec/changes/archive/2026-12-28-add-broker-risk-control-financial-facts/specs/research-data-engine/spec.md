## ADDED Requirements

### Requirement: Broker Risk-Control Facts Must Use Financial Numeric Fact Storage
The Research Data Engine SHALL persist broker risk-control report facts through the existing financial source manifest and long-form financial numeric fact storage model.

#### Scenario: Risk-control facts are written
- **WHEN** broker risk-control report parsing emits numeric facts
- **THEN** the facts SHALL be persisted through the same financial numeric fact repository APIs used by financial statement ingestion
- **AND** the facts SHALL preserve source file id, parser version, source, source mode, source profile, canonical metadata, and ingestion run id

#### Scenario: Risk-control facts are queried by canonical name
- **WHEN** downstream services query financial numeric facts for `net_capital` or broker regulatory indicators
- **THEN** the storage layer SHALL return matching broker risk-control facts through the same canonical fact read path as other financial numeric facts

### Requirement: Broker Risk-Control Facts Must Preserve Hot And History Tier Semantics
The Research Data Engine SHALL treat broker risk-control facts as financial facts subject to existing hot/history tier placement and historical read semantics.

#### Scenario: Backfilled facts span historical periods
- **WHEN** broker risk-control backfill writes annual facts across multiple historical periods
- **THEN** those facts SHALL be placed in hot or history tier according to the configured financial fact tier policy

#### Scenario: Historical facts are needed for valuation or diagnostics
- **WHEN** a read path requests explicit historical broker risk-control facts
- **THEN** the read path SHALL include history tier facts rather than only reading the hot tier

### Requirement: Broker Risk-Control Updates Must Report Backfill And Incremental Progress Separately
The Research Data Engine SHALL report historical backfill progress separately from new-announcement incremental update progress for broker risk-control reports.

#### Scenario: Historical backfill completes
- **WHEN** a broker risk-control historical backfill run finishes
- **THEN** the result SHALL report target instruments, target periods, reports discovered, reports parsed, facts written, unchanged reports, parse failures, and missing reports

#### Scenario: Incremental update completes
- **WHEN** a broker risk-control incremental update run finishes
- **THEN** the result SHALL report announcements scanned, matching announcements, reports parsed, facts written, retryable pending reports, filtered announcements, and parse failures
