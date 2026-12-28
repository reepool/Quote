## ADDED Requirements

### Requirement: Broker Risk-Control Report Source Profile Must Be Explicit
Official financial source profiles SHALL include an explicit `broker_risk_control_report` profile for securities-company risk-control indicator disclosures.

#### Scenario: Broker risk-control profile is selected
- **WHEN** an operator runs broker risk-control validation, backfill, or incremental update
- **THEN** the system SHALL use the `broker_risk_control_report` source profile with configured disclosure metadata endpoints, title filters, artifact base URLs, parser version, request policy, and scope controls

#### Scenario: Unsupported exchange or company type is requested
- **WHEN** an operator requests broker risk-control ingestion for an unsupported exchange or non-securities company without an explicit validation override
- **THEN** the command SHALL refuse or skip that target with diagnostics before making report parsing writes

### Requirement: Broker Risk-Control PDF Artifacts Must Be Classified Separately From Structured Statements
The official financial filing discovery layer SHALL classify broker risk-control PDF reports as parseable regulatory PDF artifacts for the broker source profile, not as ordinary structured income statement, balance sheet, or cash flow statement payloads.

#### Scenario: Matching PDF report is discovered
- **WHEN** disclosure metadata resolves a PDF whose title matches broker risk-control report patterns
- **THEN** the artifact classifier SHALL mark it as `broker_risk_control_pdf`
- **AND** the selected parser candidate SHALL be `broker_risk_control_pdf.v1`

#### Scenario: Ordinary annual report PDF is discovered
- **WHEN** disclosure metadata resolves an ordinary annual report PDF without broker risk-control report title patterns
- **THEN** the broker risk-control source profile SHALL NOT parse it as a risk-control report

### Requirement: Broker Risk-Control Profile Must Be Rate Limited And Checkpointed
The broker risk-control report source profile SHALL define conservative request, retry, and checkpoint controls for both historical backfill and incremental scanning.

#### Scenario: Historical backfill uses bounded scope
- **WHEN** a historical broker risk-control backfill runs
- **THEN** it SHALL apply configured batch size, timeout, retry, request interval, target periods, and target instrument limits

#### Scenario: Incremental scan uses announcement watermark
- **WHEN** an incremental broker risk-control update runs
- **THEN** it SHALL use announcement-time or equivalent watermark state so repeated runs do not reprocess the same announcements unnecessarily
