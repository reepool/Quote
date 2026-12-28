## ADDED Requirements

### Requirement: Cyclical DCF Must Consume Local Commodity Cycle Diagnostics

The professional DCF engine SHALL use locally prepared commodity futures cycle inputs for `cyclical_fcff_midcycle.v1` when governed exposure mappings are available.

#### Scenario: Local futures context is attached
- **WHEN** a cyclical DCF request has an instrument or industry commodity exposure mapping and local cycle diagnostics are available
- **THEN** the DCF response SHALL include the selected commodity series id, latest price, price percentile, mid-cycle price candidate, cycle state, mapping direction, mapping confidence, data source policy, and diagnostic as-of date in `cyclical_model_diagnostics`
- **AND** the valuation code SHALL NOT request third-party commodity data during the DCF calculation

#### Scenario: Explicit mid-cycle margin remains authoritative
- **WHEN** the caller or local facts provide `midcycle_operating_margin`
- **THEN** commodity cycle diagnostics SHALL be reported but SHALL NOT override the explicit margin assumption

#### Scenario: Cycle diagnostics inform default margin normalization
- **WHEN** no explicit mid-cycle margin is available and the selected commodity diagnostic indicates a materially high or low cycle state
- **THEN** the cyclical DCF model SHALL adjust or clamp reported operating margin toward the configured mid-cycle band
- **AND** it SHALL record the normalization source and warnings used for that adjustment

#### Scenario: Commodity cycle inputs are missing
- **WHEN** no mapping or no local diagnostics are available for a cyclical DCF company
- **THEN** the DCF response SHALL include `cyclical_cycle_inputs_missing` or a more specific commodity-cycle input-gap warning
- **AND** it MAY still return a research calculation based on financial facts when production blockers are absent

## MODIFIED Requirements

### Requirement: DCF Must Expose External Input Gaps And Source Candidates

The system SHALL identify DCF inputs that are unavailable locally and expose source candidates before attempting remote enrichment.

#### Scenario: Commodity mapping gap is reported
- **WHEN** a cyclical company has no local commodity exposure mapping
- **THEN** the DCF diagnostics SHALL report the missing mapping as a local input gap rather than silently assuming no commodity exposure
