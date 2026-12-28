## ADDED Requirements

### Requirement: Broker Risk-Control Reports Must Be Ingested As Financial Facts
The system SHALL ingest securities-company annual risk-control indicator reports through the existing financial statements module and persist parsed regulatory indicators as canonical long-form financial numeric facts.

#### Scenario: Report is discovered from disclosure metadata
- **WHEN** a target securities company has a CNInfo or exchange announcement whose title matches annual risk-control indicator report patterns
- **THEN** the system SHALL create or update a financial source manifest for the disclosure artifact
- **AND** the manifest SHALL identify the source profile as `broker_risk_control_report`

#### Scenario: Report is archived before parsing
- **WHEN** a broker risk-control report PDF is downloaded for parsing
- **THEN** the system SHALL store source URL, archive path when available, content hash, parser version, report period, report type, source, source mode, and ingestion run id in the financial source manifest

#### Scenario: Parsed facts are canonicalized
- **WHEN** the parser extracts net capital or related regulatory indicators from a report
- **THEN** each emitted numeric fact SHALL retain the source-native row label and value text
- **AND** each emitted numeric fact SHALL include canonical fact name, statement family, semantic, canonical unit, parser version, report period, period end, source profile, and source file id

### Requirement: Net Capital Must Be Parsed As The P0 Broker Field
The broker risk-control parser SHALL treat `net_capital` as the primary required field for broker DCF data readiness.

#### Scenario: Net capital row is present
- **WHEN** a report contains a parseable `净资本` row with a detectable money unit
- **THEN** the parser SHALL emit a `net_capital` canonical numeric fact in CNY
- **AND** the fact SHALL include source unit text and unit conversion diagnostics

#### Scenario: Net capital row is missing or ambiguous
- **WHEN** the parser cannot confidently identify the `净资本` row or its unit
- **THEN** the parser SHALL NOT emit a fabricated `net_capital` fact
- **AND** parser diagnostics SHALL identify the missing or ambiguous condition

### Requirement: Related Regulatory Indicators Should Be Parsed Conservatively
The broker risk-control parser SHALL parse related regulatory indicators when present and unambiguous, without making them required for broker DCF production success.

#### Scenario: Core regulatory ratios are present
- **WHEN** a report contains risk coverage ratio, capital leverage ratio, liquidity coverage ratio, or net stable funding ratio rows
- **THEN** the parser SHALL emit corresponding canonical ratio facts with percentage units normalized to decimals or a documented canonical percent unit

#### Scenario: Capital and leverage base rows are present
- **WHEN** a report contains core net capital, subordinated net capital, regulatory net assets, total risk capital reserve, balance-sheet and off-balance-sheet asset total, net capital to net assets, net capital to liabilities, or net assets to liabilities rows
- **THEN** the parser SHALL emit corresponding canonical facts with source-native labels and regulatory scope preserved

#### Scenario: Risk capital reserve breakdown rows are present
- **WHEN** a report contains market risk, credit risk, operational risk, or specific risk capital reserve rows
- **THEN** the parser SHALL emit corresponding canonical risk-capital-reserve facts when row identity and unit are unambiguous

#### Scenario: Proprietary and margin exposure ratios are present
- **WHEN** a report contains proprietary equity exposure, proprietary non-equity exposure, or margin financing amount to net capital rows
- **THEN** the parser SHALL emit corresponding canonical ratio facts with source-native labels preserved

#### Scenario: Detailed liquidity components are present
- **WHEN** a report contains high-quality liquid assets, future 30-day net cash outflow, available stable funding, or required stable funding rows
- **THEN** the parser MAY emit corresponding P2 canonical component facts with diagnostics indicating they are liquidity-ratio decomposition inputs

#### Scenario: Optional indicator is missing
- **WHEN** an optional regulatory indicator is absent from a report
- **THEN** the parser SHALL record the missing optional indicator in diagnostics without blocking `net_capital` ingestion

### Requirement: Historical Backfill Must Cover Broker Risk-Control Reports
The system SHALL support configurable historical backfill of broker risk-control reports for securities-company instruments and annual report periods.

#### Scenario: Backfill runs with default scope
- **WHEN** a broker risk-control backfill is executed without a narrower override
- **THEN** it SHALL target configured securities-company instruments and configured annual report periods
- **AND** it SHALL skip non-securities companies unless explicitly overridden for validation

#### Scenario: Existing parsed report is unchanged
- **WHEN** historical backfill finds a previously archived report with the same content hash and parser version
- **THEN** the run SHALL avoid duplicate writes and report the report as unchanged or already parsed

#### Scenario: Historical fact belongs to history tier
- **WHEN** a parsed report period falls outside the configured hot financial fact window
- **THEN** parsed numeric facts SHALL be written or migrated to the history tier while preserving source lineage

### Requirement: Incremental Updates Must React To New Broker Risk-Control Announcements
The system SHALL support daily or operator-triggered incremental updates for newly disclosed broker risk-control reports.

#### Scenario: New matching announcement is found
- **WHEN** an incremental scan finds a new broker risk-control report announcement
- **THEN** the system SHALL download, archive, parse, and upsert the parsed canonical facts through the same parser and storage path used by historical backfill

#### Scenario: Announcement is not yet parseable
- **WHEN** an incremental scan finds a matching announcement but the PDF is unavailable, blocked, or unparseable
- **THEN** the system SHALL record retryable diagnostics without marking the report period complete

#### Scenario: Incremental scan sees unrelated announcements
- **WHEN** an incremental scan sees annual reports, earnings reports, board notices, or other disclosures that do not match broker risk-control report patterns
- **THEN** the system SHALL ignore them for this source profile and SHALL NOT parse them as risk-control reports

### Requirement: Business-Line Revenue Must Not Be Inferred From Risk-Control Reports
The broker risk-control report parser SHALL NOT infer brokerage, investment banking, asset management, or proprietary revenue from regulatory capital or exposure disclosures.

#### Scenario: Operational-risk revenue rows are explicitly disclosed
- **WHEN** a risk-control report explicitly discloses brokerage, underwriting or advisory, asset management, proprietary trading, financing, or other business net revenue rows inside the operational-risk capital preparation table
- **THEN** the parser MAY emit them only as P2 regulatory operation-risk revenue facts
- **AND** the canonical names SHALL identify the regulatory operation-risk context

#### Scenario: Report contains exposure ratio rows
- **WHEN** a report contains proprietary securities or derivatives exposure ratios
- **THEN** the parser SHALL store them only as regulatory exposure facts
- **AND** the parser SHALL NOT emit brokerage revenue, investment banking revenue, asset management revenue, or proprietary revenue facts from those rows

#### Scenario: DCF needs broker revenue diagnostics
- **WHEN** broker DCF diagnostics request revenue mix inputs
- **THEN** the system SHALL use existing financial statement facts or future annual-report segment parsing rather than risk-control report inference
