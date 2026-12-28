## ADDED Requirements

### Requirement: Adjusted quote reads disclose factor dataset
The Quotes API SHALL apply adjustment factors from the configured read dataset and SHALL disclose the dataset, series version, and fallback status in response metadata.

#### Scenario: Legacy dataset is configured
- **WHEN** adjusted quotes are requested while `read_dataset=legacy`
- **THEN** the API SHALL preserve current adjusted-price behavior and report `legacy` factor provenance

#### Scenario: Canonical dataset is configured
- **WHEN** adjusted quotes are requested while an eligible canonical series version is configured
- **THEN** the API SHALL use canonical factors and report the canonical series version

#### Scenario: Canonical coverage is missing
- **WHEN** canonical factors are unavailable for the requested instrument
- **THEN** the API SHALL either return the explicitly configured legacy fallback with a fallback marker or fail with a clear data-availability diagnostic

