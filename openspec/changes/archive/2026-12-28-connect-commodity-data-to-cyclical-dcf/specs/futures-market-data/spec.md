## ADDED Requirements

### Requirement: Futures Exposure Mappings Must Support DCF Resolution

The futures market-data domain SHALL expose governed commodity exposure mappings at both instrument and industry scopes for cyclical DCF.

#### Scenario: Instrument mapping has priority
- **WHEN** both instrument and industry mappings exist for a DCF company
- **THEN** the DCF input resolver SHALL use the instrument mapping first
- **AND** it SHALL record that mapping scope in the returned context

#### Scenario: Industry mapping is used as fallback
- **WHEN** no instrument mapping exists but a local industry membership can be resolved and an industry mapping exists
- **THEN** the DCF input resolver SHALL use the industry mapping as a fallback
- **AND** it SHALL expose the industry key and mapping confidence in the DCF commodity-cycle context

#### Scenario: Mapping resolution remains local
- **WHEN** DCF resolves commodity exposure mappings
- **THEN** it SHALL read only local research and futures storage tables
- **AND** it SHALL NOT infer a commodity series from a company name, free text, or remote provider call inside the valuation request
