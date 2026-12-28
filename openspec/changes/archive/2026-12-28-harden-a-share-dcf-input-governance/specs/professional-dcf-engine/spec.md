## MODIFIED Requirements

### Requirement: DCF Inputs Must Be Local-First And Availability-Aware

The system SHALL build DCF calculations from a normalized local input bundle that preserves source lineage, rejects future data, and uses conservative estimated availability for A-share periodic financial statements when an actual publication date is unavailable.

#### Scenario: Future facts are excluded
- **WHEN** a financial fact has an actual or estimated `data_available_date` later than the requested valuation date
- **THEN** the DCF input bundle SHALL exclude that report from production calculations and select the latest earlier available report when one exists

#### Scenario: Missing A-share publication date uses conservative estimate
- **WHEN** an SSE, SZSE, or BSE periodic report lacks both `data_available_date` and `publish_date`
- **THEN** the DCF input bundle SHALL assign the applicable statutory latest filing deadline as an estimated availability date
- **AND** the response SHALL mark the date as estimated and include a warning rather than treating it as an actual publication date

#### Scenario: Missing non-A-share availability date blocks production
- **WHEN** a required financial fact outside the supported A-share estimation policy lacks an availability date and the request is not in research mode
- **THEN** DCF readiness SHALL include a blocker and the production calculation SHALL NOT report success

#### Scenario: Input lineage is returned
- **WHEN** a DCF calculation uses financial, market, share-count, beta, industry, or assumption inputs
- **THEN** the response SHALL include report periods, sources, source profiles, units, actual or estimated data available dates, quality flags, and lineage hashes for the inputs used

## ADDED Requirements

### Requirement: A-Share DCF Must Use Authoritative Shenwan Industry Membership

The system SHALL use locally governed Shenwan level-1, level-2, and level-3 membership as the primary industry identity for A-share DCF model selection.

#### Scenario: Current A-share model selection
- **WHEN** an A-share DCF request has an authoritative current Shenwan membership
- **THEN** model selection SHALL evaluate the Shenwan level-1/2/3 names and codes before raw quote-master industry text or company-name keywords
- **AND** the selected membership and source lineage SHALL be included in the DCF input identity

#### Scenario: Historical A-share model selection
- **WHEN** an A-share DCF request supplies a historical valuation date
- **THEN** the system SHALL use the Shenwan membership effective on that valuation date when locally available
- **AND** it SHALL NOT substitute a later classification without a warning

#### Scenario: Authoritative membership is unavailable
- **WHEN** no authoritative Shenwan membership is available for an A-share instrument
- **THEN** the system MAY use existing fallback classification logic
- **AND** SHALL report an industry-governance warning and reduced model-selection confidence

### Requirement: DCF Must Assemble Local Share Count, Capex, Cash, And Debt

The system SHALL assemble point-in-time share count and statement-period-aware capital expenditure from existing local datasets before evaluating model readiness.

#### Scenario: Share count is available locally
- **WHEN** valuation inputs contain a positive share count whose effective and available dates do not exceed the valuation date
- **THEN** DCF SHALL use that share count and record its as-of date, source, source mode, input kind, and lineage

#### Scenario: Annual capex is available
- **WHEN** the selected annual financial report contains `cash_flow_sheet.pay_fixed_assets_etc_cash`
- **THEN** DCF SHALL use the absolute annual amount as the capital-expenditure cash-flow proxy and record the proxy definition

#### Scenario: Interim cumulative capex can be bridged to TTM
- **WHEN** the selected report is Q1, semiannual, or Q3 and the prior annual plus prior-year same-period cumulative values are available
- **THEN** DCF SHALL calculate TTM capex as current cumulative plus prior annual minus prior-year same-period cumulative
- **AND** SHALL record all source periods and the derivation formula

#### Scenario: Interim capex bridge is incomplete
- **WHEN** an interim report lacks the rows required for a TTM bridge
- **THEN** production DCF SHALL retain a capex input gap instead of treating the interim cumulative amount as a full-year value

#### Scenario: Detailed balance-sheet cash and debt are available
- **WHEN** the selected financial report contains cash and interest-bearing debt component fields
- **THEN** DCF SHALL derive cash, interest-bearing debt, and lease liabilities with explicit component lineage
- **AND** SHALL NOT treat total liabilities as interest-bearing debt even when the provider field is named `total_debt`

#### Scenario: Interest-bearing debt components are missing
- **WHEN** no supported interest-bearing debt component is locally available
- **THEN** DCF SHALL report a debt input gap
- **AND** SHALL NOT fall back to total liabilities

### Requirement: RMB DCF Must Consume Local China Ten-Year Yield

The system SHALL use the local `china_treasury_10y` series in `interests.db` as the default RMB risk-free-rate input for A-share DCF.

#### Scenario: Local yield is available
- **WHEN** a China 10-year yield observation exists on or before the valuation date
- **THEN** DCF SHALL convert `percent_annual` to a decimal annual rate
- **AND** SHALL record the series id, observation date, source profile, source, unit, quality flag, and local lineage

#### Scenario: Local yield is unavailable
- **WHEN** no eligible local yield observation exists
- **THEN** DCF MAY use the configured fallback assumption
- **AND** SHALL report that the local rate was unavailable and the configured fallback was used

#### Scenario: Historical valuation uses historical yield
- **WHEN** an A-share DCF request supplies a historical valuation date
- **THEN** the selected risk-free-rate observation date SHALL NOT be later than the valuation date

### Requirement: DCF Must Quality-Gate Observed Beta

The system SHALL preserve observed Beta diagnostics and SHALL NOT use an unsuitable observed Beta directly in CAPM.

#### Scenario: Observed Beta is positive and usable
- **WHEN** an on-demand Beta is positive and is not explicitly rated low or unavailable
- **THEN** DCF MAY use it in the discount rate and SHALL record its benchmark and quality metadata

#### Scenario: Observed Beta is non-positive or low quality
- **WHEN** an on-demand Beta is non-positive or explicitly rated low/unavailable
- **THEN** DCF SHALL retain the raw observation in lineage
- **AND** SHALL use the configured fallback Beta with a structured warning
