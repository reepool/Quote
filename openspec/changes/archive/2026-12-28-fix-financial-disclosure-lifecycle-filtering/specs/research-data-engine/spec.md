## ADDED Requirements

### Requirement: Financial Disclosure Maintenance Must Apply Instrument Lifecycle Before Source Repair
The Research Data Engine SHALL classify financial disclosure maintenance candidates using instrument lifecycle dates before attempting CNInfo data20, Sina, THS, or other financial statement repair sources.

#### Scenario: Local core gap predates listing
- **WHEN** financial disclosure incremental sync or reconciliation sync builds a local-core gap candidate for a report period whose period end is before the instrument `listed_date`
- **THEN** the candidate SHALL be recorded as `accepted_disclosure_gap` with classification `pre_listing_period`
- **AND** the candidate SHALL NOT be included in CNInfo data20, Sina, THS, or other source repair attempts

#### Scenario: Existing pending state predates listing after lifecycle data is available
- **WHEN** a previously recorded `pending_recheck` state is revisited and the instrument master now shows the report period predates `listed_date`
- **THEN** the state SHALL be superseded by an `accepted_disclosure_gap` with classification `pre_listing_period`
- **AND** the pending recheck window SHALL NOT be extended for that impossible disclosure period

#### Scenario: Lifecycle data is missing
- **WHEN** a candidate's instrument record does not contain a usable `listed_date` or `delisted_date`
- **THEN** the system SHALL preserve existing strict repair and blocker behavior rather than guessing a lifecycle explanation

#### Scenario: Source report separates lifecycle gaps from source failures
- **WHEN** a maintenance run contains both lifecycle-accepted candidates and true repair candidates
- **THEN** the run result SHALL count lifecycle-accepted candidates separately from CNInfo/Sina/THS attempts so operator reports do not present pre-listing periods as source failures
