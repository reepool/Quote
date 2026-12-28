## ADDED Requirements

### Requirement: Broker DCF Must Consume Local Net Capital Facts
The professional DCF engine SHALL obtain broker `net_capital` from the prepared local financial input bundle when broker risk-control report facts are available.

#### Scenario: Local net capital fact is available
- **WHEN** `broker_excess_capital.v1` runs for a securities company and the local financial input bundle contains a canonical `net_capital` fact from a broker risk-control report
- **THEN** the DCF calculation SHALL use that fact as the broker net capital input
- **AND** the response lineage SHALL identify the report period, source profile, source file id, unit, data available date, and parser version

#### Scenario: Local net capital fact is unavailable
- **WHEN** `broker_excess_capital.v1` runs in production mode and no usable local `net_capital` fact or explicit caller override is available
- **THEN** the response SHALL keep the existing broker core input blocker
- **AND** valuation code SHALL NOT fetch risk-control reports remotely during calculation

### Requirement: Broker DCF Must Distinguish Regulatory Scope From Accounting Scope
The professional DCF engine SHALL preserve diagnostics when broker net capital comes from a regulatory risk-control report whose scope may differ from accounting equity.

#### Scenario: Regulatory report scope is known
- **WHEN** a broker DCF calculation uses `net_capital` from a risk-control report with known parent-company or regulatory scope
- **THEN** the response SHALL include that scope in input lineage or diagnostics

#### Scenario: Regulatory report scope is unknown or mismatched
- **WHEN** `net_capital` scope is unknown or differs from the equity fact scope used in the model
- **THEN** the DCF response SHALL include a warning rather than silently treating the inputs as fully comparable
