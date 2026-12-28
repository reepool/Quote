## ADDED Requirements

### Requirement: Factor acquisition and factor promotion are separate decisions
The system SHALL treat provider routing as an acquisition decision and factor read-dataset selection as a separate promotion decision.

#### Scenario: AkShare is acquisition primary
- **WHEN** AkShare is configured as the A-share factor acquisition primary
- **THEN** fetched AkShare rows SHALL enter source observations
- **AND** the configuration SHALL NOT implicitly promote AkShare raw cumulative values as the production read path

### Requirement: Factor fallback preserves source identity
The system SHALL retain the actual provider identity and source profile when a factor request falls back to BaoStock or another provider.

#### Scenario: Primary factor source is unavailable
- **WHEN** the configured primary returns an indeterminate failure and fallback succeeds
- **THEN** persisted observations SHALL identify the fallback provider
- **AND** canonical normalization SHALL apply the same source-independent event-ratio contract

