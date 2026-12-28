## ADDED Requirements

### Requirement: Official Index Sources Participate In Daily Routing
The routing configuration SHALL allow official index quote sources to be selected before BaoStock and AkShare for supported index families.

#### Scenario: CNIndex route is configured
- **WHEN** a `SZSE index` request targets a CNIndex-covered index and the route includes CNIndex first
- **THEN** the system SHALL attempt the CNIndex quote source before BaoStock or AkShare

#### Scenario: Existing fallback route remains available
- **WHEN** the official index source is unavailable, unsupported, or returns invalid data for a lifecycle-active index
- **THEN** the system SHALL continue to the remaining configured fallback sources in order

### Requirement: Route Selection Is Lifecycle-Aware
Daily index route selection SHALL respect index governance exclusion before source requests are made.

#### Scenario: Index is excluded by lifecycle policy
- **WHEN** index governance marks an index as excluded from current daily updates
- **THEN** the routing layer SHALL NOT call primary or fallback quote sources for that request
- **AND** it SHALL return a structured skip diagnostic instead of a source-empty warning

#### Scenario: Index is active
- **WHEN** index governance marks an index as active for current update
- **THEN** source routing SHALL preserve the configured primary and fallback behavior

