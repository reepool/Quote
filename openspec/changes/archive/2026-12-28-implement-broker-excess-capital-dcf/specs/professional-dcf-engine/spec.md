## MODIFIED Requirements

### Requirement: Financial Companies Must Not Use Generic FCFF By Default

The system SHALL prevent banks, brokers, and insurers from being automatically valued with generic non-financial FCFF models.

#### Scenario: Broker maps to excess capital model
- **WHEN** a securities company or broker is requested without an explicit model override
- **THEN** the default model profile SHALL be `broker_excess_capital.v1`
- **AND** the calculation SHALL use a broker-specific normalized earnings, residual-income, or excess-capital equity model when required inputs are available

#### Scenario: Forced financial FCFF is marked
- **WHEN** a caller forces a generic FCFF model for a financial company
- **THEN** the response SHALL include `forced_model_warning` and the financial-sector mismatch reason

## ADDED Requirements

### Requirement: Broker Excess Capital Model Must Normalize Cyclical Earnings

The professional DCF engine SHALL implement `broker_excess_capital.v1` as a direct equity model using normalized earnings, residual income, and bounded excess-capital adjustment.

#### Scenario: Broker model succeeds
- **WHEN** a broker has net income, book equity, net capital, shares outstanding, and cost-of-equity assumptions
- **THEN** the response SHALL calculate equity value, intrinsic value per share, implied P/B, normalized ROE, excess capital, forecast rows, and scenario outputs
- **AND** `enterprise_value` SHALL be null

#### Scenario: Peak ROE is normalized
- **WHEN** reported or derived ROE exceeds the configured normalized ROE cap
- **THEN** the model SHALL cap normalized ROE and record a warning that peak-cycle profitability was not permanently extrapolated

#### Scenario: Missing broker core facts fail closed
- **WHEN** net income, equity, net capital, or shares outstanding are missing
- **THEN** production responses SHALL return unavailable with structured blockers and SHALL NOT run generic FCFF

#### Scenario: Market cycle diagnostics are recorded
- **WHEN** market turnover, index level, or revenue mix inputs are missing
- **THEN** the response SHALL include broker market-cycle warnings rather than silently claiming full production confidence
