## ADDED Requirements

### Requirement: Official Index Master Governance
The system SHALL provide dedicated A-share index master governance for supported `SSE` and `SZSE` index instruments.

#### Scenario: Index governance runs before current daily quote update
- **WHEN** a current daily quote update includes `instrument_type=index` for a supported A-share exchange
- **THEN** the system SHALL evaluate index master governance before resolving the current index quote universe
- **AND** the quote update SHALL use the post-governance local index state when selecting indexes to request

#### Scenario: Stock sync remains separate
- **WHEN** index governance runs for `SSE` or `SZSE`
- **THEN** the system SHALL NOT route index lifecycle decisions through the A-share stock-only `sync_instrument_master()` implementation

### Requirement: Official Index Source Authority
The system SHALL treat official index publishers as the highest-authority source for index master and lifecycle evidence.

#### Scenario: CNIndex index list is available
- **WHEN** CNIndex returns an official index list or detail record for a Shenzhen, Guozheng, or CNI index
- **THEN** the system SHALL normalize the code, name, full name, publisher, base date, publish date, price/total-return type, index family, quote channel, and source URL into index master evidence

#### Scenario: CSIndex basic information is available
- **WHEN** CSIndex returns official basic information for a CSI, SSE, or cross-market index
- **THEN** the system SHALL normalize the code, name, full name, publisher, base date, publish date, index type, publish channel, and source URL into index master evidence

#### Scenario: Official list has ambiguous duplicate canonical keys
- **WHEN** an official index list contains multiple rows with the same configured canonical key but different configured conflict-signature fields
- **THEN** the system SHALL skip those rows from automatic `instruments` writes by default
- **AND** it SHALL report the skipped duplicate-key groups as master-admission diagnostics

#### Scenario: Fallback source disagrees with official lifecycle evidence
- **WHEN** BaoStock or AkShare indicates an index is active but official lifecycle evidence marks it terminated or inactive
- **THEN** official lifecycle evidence SHALL determine current update eligibility
- **AND** the fallback disagreement SHALL be reported as diagnostic evidence

### Requirement: Index Lifecycle States
The system SHALL classify index lifecycle separately from stock delisting semantics.

#### Scenario: Official announcement confirms termination
- **WHEN** an official publisher announcement confirms that an index stops calculation or publication from an effective date
- **THEN** the system SHALL classify the index as `calculation_terminated`
- **AND** it SHALL store the effective date, evidence URL, announcement title, announcement date, matched code, and confidence

#### Scenario: Index has no recent quote but no termination evidence
- **WHEN** an index remains in an official list but official and fallback quote sources return no new daily rows beyond the configured stale threshold
- **THEN** the system SHALL classify the index as `stale_no_quote` or `review_required`
- **AND** it SHALL NOT classify the index as `calculation_terminated` without official lifecycle evidence

#### Scenario: Index lifecycle state excludes current update
- **WHEN** an index is classified as `calculation_terminated`, `inactive`, or configured `stale_no_quote`
- **THEN** normal current daily quote updates SHALL skip requesting daily data for that index
- **AND** the skip reason SHALL be included in structured daily update diagnostics

### Requirement: Announcement-Based Lifecycle Evidence
The system SHALL parse or classify official index announcements as lifecycle evidence.

#### Scenario: Announcement directly names index code
- **WHEN** an official announcement directly names an index code in a termination or publication-stop event
- **THEN** the system SHALL record lifecycle evidence with `confidence=direct`
- **AND** the matched index SHALL receive the announcement-derived lifecycle state

#### Scenario: Announcement implies paired return index
- **WHEN** an official announcement names a price index and the official index list identifies a paired total-return index in the same series
- **THEN** the system MAY infer lifecycle evidence for the paired index only if official quote evidence also stops after the same effective date
- **AND** inferred lifecycle evidence SHALL use `confidence=series_inferred`

#### Scenario: AlphaFocus termination fixture is processed
- **WHEN** the CNIndex 2026-04-14 announcement terminating `980055`, `980056`, and `980057` effective `2026-05-14` is processed
- **THEN** the system SHALL classify those codes as directly terminated
- **AND** it SHALL be able to classify paired `480055`, `480056`, and `480057` as series-inferred terminated when quote evidence ends on `2026-05-13`

### Requirement: Historical Index Data Preservation
The system SHALL preserve historical index quote data when lifecycle state changes.

#### Scenario: Index is terminated
- **WHEN** an index is classified as `calculation_terminated`
- **THEN** the system SHALL NOT delete existing `daily_quotes` rows for that index
- **AND** historical reads SHALL continue to return stored rows up to the last available date

#### Scenario: Terminated index is used in research
- **WHEN** a research workflow requests a terminated index after its last official quote date
- **THEN** the system SHALL NOT forward-fill missing post-termination quote rows as if the index remained active

### Requirement: Index Governance Reporting
The system SHALL expose index governance decisions in structured and Telegram reports.

#### Scenario: Daily report includes index lifecycle skips
- **WHEN** daily update skips one or more indexes due to lifecycle state
- **THEN** the structured report SHALL include counts by lifecycle skip reason and representative index samples

#### Scenario: Official source is degraded
- **WHEN** an official index source fails or falls back to cached evidence
- **THEN** the report SHALL show the degraded official source status separately from the quote update success status
