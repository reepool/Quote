## ADDED Requirements

### Requirement: A-share index governance shall protect instrument namespaces
The shared instrument master governance layer SHALL keep stock and index identities isolated when A-share index governance writes or updates `instruments`.

#### Scenario: Index candidate collides with stock instrument id
- **WHEN** A-share index governance prepares an index row whose `instrument_id` already belongs to a `type=stock` row
- **THEN** the system SHALL NOT overwrite the stock row
- **AND** it SHALL route the index candidate to a source-specific metadata identity or evidence-only outcome
- **AND** the governance result SHALL record the collision as a handled index namespace outcome rather than a stock master update

#### Scenario: Stock master remains authoritative
- **WHEN** A-share stock governance refreshes a stock whose `instrument_id` was previously polluted by index metadata
- **THEN** the stored row SHALL preserve or restore the stock identity
- **AND** A-share index governance SHALL NOT subsequently replace it with an index identity

### Requirement: A-share index quote namespaces require quote-code evidence
A-share index governance SHALL use `.SH` and `.SZ` index identities only for quote-capable exchange index codes.

#### Scenario: CNIndex row has valid SZSE quote code
- **WHEN** a CNIndex master row contains a 6-digit numeric `szse_quote_code`
- **THEN** governance MAY admit the index as `<szse_quote_code>.SZ` when lifecycle rules allow it
- **AND** it SHALL retain the CNIndex internal code in metadata or evidence

#### Scenario: CNIndex row lacks valid SZSE quote code
- **WHEN** a CNIndex master row lacks `szse_quote_code` or the value is not a 6-digit numeric exchange quote code
- **THEN** governance SHALL NOT admit that row as an active `.SZ` quote instrument
- **AND** it SHALL store or record the row as a `.CNI` metadata-only identity or evidence-only identity
- **AND** it SHALL exclude that identity from `tradable_only` daily quote universes

#### Scenario: CSIndex row lacks active quote admission
- **WHEN** a CSIndex full-list row does not have local quote evidence, official recent quote evidence, whitelist admission, or fallback recent quote evidence
- **THEN** governance SHALL NOT use that row to expand the active SSE/CSI daily quote universe
- **AND** it SHALL classify the row as reference-only or metadata-only for governance reporting

### Requirement: CSIndex full-list usage shall be admission gated
The system SHALL treat CSIndex full-list snapshots as official reference evidence and enrichment data, not as unconditional active-universe source data.

#### Scenario: Existing SSE or CSI index is present in CSIndex
- **WHEN** an existing local SSE/CSI index is found in the CSIndex full-list snapshot
- **THEN** governance SHALL use the CSIndex row to enrich or verify official metadata
- **AND** it SHALL preserve the existing active quote eligibility unless lifecycle or quote-admission rules change it

#### Scenario: New CSIndex row has quote evidence
- **WHEN** a CSIndex row is not present locally but has recent official quote data, configured whitelist admission, or trusted fallback quote evidence
- **THEN** governance MAY admit it as an active quote index
- **AND** the governance result SHALL identify the admission evidence

#### Scenario: New CSIndex row has no quote evidence
- **WHEN** a CSIndex row is not present locally and lacks quote-admission evidence
- **THEN** governance SHALL NOT add it to the active daily quote universe
- **AND** the absence of active admission SHALL NOT by itself produce a daily warning

### Requirement: A-share index ambiguity handling shall be deterministic
A-share index governance SHALL convert recognized duplicate or ambiguous official index identities into deterministic handled outcomes whenever the source fields provide enough namespace information.

#### Scenario: CNIndex duplicate group contains one quote-capable identity
- **WHEN** multiple CNIndex rows share a candidate canonical key and exactly one row has a valid 6-digit `szse_quote_code`
- **THEN** governance SHALL admit only that quote-capable identity as the `.SZ` quote instrument
- **AND** it SHALL route the remaining rows to metadata-only or evidence-only identities
- **AND** it SHALL report the duplicate group as handled rather than warning

#### Scenario: CNIndex duplicate group contains quote-code return variants
- **WHEN** multiple CNIndex rows share the same valid 6-digit `szse_quote_code` but differ by price-return, total-return, or HKD total-return identity
- **THEN** governance SHALL choose one deterministic active quote identity
- **AND** it SHALL prefer the price-return row when present
- **AND** otherwise it SHALL prefer the non-HKD/CNY variant when present
- **AND** it SHALL preserve the selected row's source-specific `source_symbol` for official daily quote downloads
- **AND** it SHALL report the duplicate group as handled rather than warning

#### Scenario: CNIndex duplicate group has no quote-capable identity
- **WHEN** multiple CNIndex rows share a candidate canonical key and none has a valid 6-digit `szse_quote_code`
- **THEN** governance SHALL avoid creating an active `.SZ` quote identity for the group
- **AND** it SHALL record metadata-only or evidence-only outcomes for auditability
- **AND** it SHALL report the duplicate group as handled when all rows are classified

#### Scenario: Duplicate group cannot be classified
- **WHEN** a duplicate official index group cannot be classified by source namespace, quote-code, metadata-only, or evidence-only rules
- **THEN** governance SHALL keep the group out of active quote admission
- **AND** it SHALL emit a warning with representative identifiers for operator review

### Requirement: A-share index lifecycle skip results shall not be warnings
The daily report SHALL distinguish successful index lifecycle filtering from actionable index governance warnings.

#### Scenario: Terminated index is excluded from daily universe
- **WHEN** an index has `calculation_terminated` lifecycle evidence and is excluded from the `tradable_only` daily quote universe
- **THEN** the daily report SHALL count it in lifecycle skip summaries
- **AND** it SHALL NOT include that index solely as a warning

#### Scenario: Series-inferred lifecycle result is excluded
- **WHEN** an index is skipped by `series_inferred` lifecycle evidence and the skip is applied before quote fetching
- **THEN** the daily report SHALL show it as a governance sample or summary
- **AND** it SHALL NOT mark the A-share daily update as warning solely because of that sample

#### Scenario: Invalid index remains active
- **WHEN** a metadata-only, invalid quote-code, or terminated index remains in the active `tradable_only` quote universe after governance
- **THEN** the daily report SHALL emit a warning
- **AND** it SHALL include enough sample identifiers to diagnose the governance failure

### Requirement: A-share index governance warnings shall be actionable
The daily report SHALL reserve index-governance warning status for failures or unhandled conditions that may affect data quality or daily runtime.

#### Scenario: CSIndex reference-only mode succeeds
- **WHEN** CSIndex full-list data is used only as admission-gated reference evidence and no active-universe contamination occurs
- **THEN** the report SHALL describe CSIndex as reference-only or admission-gated
- **AND** it SHALL NOT emit `CSIndex full-list endpoint is not enabled; SSE/CSI master refresh is diagnostic-only`

#### Scenario: Handled ambiguous groups exist
- **WHEN** ambiguous CNIndex groups are fully classified into quote-capable, metadata-only, or evidence-only outcomes
- **THEN** the report SHALL include handled counts in the governance summary
- **AND** it SHALL NOT mark those groups as warnings

#### Scenario: Official source failure affects governance
- **WHEN** an official source fetch, parse, or write failure prevents required index governance from determining active quote eligibility
- **THEN** the report SHALL emit a warning or error according to the continuation policy
- **AND** it SHALL state whether daily quote fetching continued with existing local universe state
