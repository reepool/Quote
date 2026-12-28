## ADDED Requirements

### Requirement: A-Share Stock Sync Remains Stock-Only Authority
The existing A-share instrument master sync SHALL remain the authority for A-share stock master data and SHALL NOT be treated as the lifecycle authority for A-share indexes.

#### Scenario: Stock master sync runs before daily update
- **WHEN** normal A-share stock master sync runs for `SSE`, `SZSE`, or `BSE`
- **THEN** it SHALL continue to synchronize stock master data using the configured stock source authority
- **AND** it SHALL NOT overwrite official index lifecycle states produced by the index governance policy

#### Scenario: Index governance is required
- **WHEN** daily update includes A-share indexes
- **THEN** index lifecycle eligibility SHALL come from the index governance policy rather than stock sync source usage
