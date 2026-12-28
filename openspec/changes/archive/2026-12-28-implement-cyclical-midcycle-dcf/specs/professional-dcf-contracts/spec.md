## ADDED Requirements

### Requirement: Cyclical DCF Contract Must Expose Normalization Diagnostics

The professional DCF response SHALL expose mid-cycle normalization diagnostics for cyclical company valuations.

#### Scenario: Cyclical valuation result includes diagnostics
- **WHEN** `cyclical_fcff_midcycle.v1` succeeds
- **THEN** the result SHALL include `cyclical_model_diagnostics`
- **AND** diagnostics SHALL include reported operating margin, normalized operating margin, normalization source, cap/floor settings, and cycle input availability

#### Scenario: Cyclical comparison result preserves diagnostics
- **WHEN** model comparison returns a compact cyclical result
- **THEN** the compact result SHALL preserve `cyclical_model_diagnostics`
