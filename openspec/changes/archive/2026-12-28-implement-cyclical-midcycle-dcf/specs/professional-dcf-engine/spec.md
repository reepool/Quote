## MODIFIED Requirements

### Requirement: Cyclical Companies Must Not Use Peak-Cycle Generic FCFF By Default

The professional DCF engine SHALL value cyclical companies through a mid-cycle model rather than directly extrapolating the latest operating margin.

#### Scenario: Cyclical company maps to mid-cycle model
- **WHEN** a company is classified as cyclical by industry text or strong cyclicality characteristics
- **THEN** the default recommended model profile SHALL be `cyclical_fcff_midcycle.v1`
- **AND** the engine SHALL use normalized mid-cycle operating margin when required inputs are available

#### Scenario: Missing cyclical core inputs fail closed
- **WHEN** revenue, operating profit, or capital expenditure is missing
- **THEN** production responses SHALL return unavailable with structured blockers
- **AND** the engine SHALL NOT silently run ordinary `nonfinancial_fcff.v1`

## ADDED Requirements

### Requirement: Mid-Cycle FCFF Must Normalize Operating Profitability

The professional DCF engine SHALL implement `cyclical_fcff_midcycle.v1` by normalizing operating profitability before FCFF projection.

#### Scenario: Mid-cycle model succeeds
- **WHEN** a cyclical company has revenue, operating profit, capital expenditure, and discount-rate assumptions
- **THEN** the response SHALL calculate enterprise value, equity value, forecast rows, scenarios, sensitivity, and intrinsic value per share when shares are available
- **AND** the response SHALL include cyclical diagnostics showing reported and normalized operating margin

#### Scenario: Peak margin is capped
- **WHEN** reported operating margin exceeds the configured mid-cycle cap
- **THEN** normalized operating margin SHALL be capped
- **AND** the response SHALL record a warning that peak-cycle profitability was not permanently extrapolated

#### Scenario: Cycle inputs are missing
- **WHEN** commodity price or cycle index inputs are unavailable
- **THEN** the response SHALL include cycle-input warnings and diagnostics
- **AND** the model SHALL still be calculable when core FCFF inputs are available
