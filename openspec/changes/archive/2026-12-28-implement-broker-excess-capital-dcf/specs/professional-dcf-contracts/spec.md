## ADDED Requirements

### Requirement: Broker DCF Contract Must Distinguish Financial Equity Models

The professional DCF response SHALL make broker valuation outputs distinguishable from non-financial enterprise-value FCFF outputs.

#### Scenario: Broker result is equity-only
- **WHEN** `broker_excess_capital.v1` succeeds
- **THEN** `enterprise_value` SHALL be null
- **AND** `equity_value`, `implied_pb`, `excess_capital`, `normalized_roe`, and broker diagnostics SHALL be present

#### Scenario: Broker result records cycle limitations
- **WHEN** broker market-cycle inputs are unavailable or peak ROE is normalized
- **THEN** warnings and diagnostics SHALL explain the limitation
