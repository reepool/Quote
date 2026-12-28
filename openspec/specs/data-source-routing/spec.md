# data-source-routing

## Purpose
This capability defines how configured data-source capabilities are separated from runtime route selection and validation.
## Requirements
### Requirement: Separate Source Capability From Runtime Routing
The system SHALL separate data source capability declaration from runtime route selection.

#### Scenario: Source capability does not imply routing priority
- **WHEN** a source declares that it supports a market or instrument type
- **THEN** the system treats that declaration as an eligibility boundary rather than a routing decision

### Requirement: Config-Driven Daily Route Order
The system SHALL resolve daily data download sources from a dedicated routing configuration indexed by exchange and instrument type.

#### Scenario: Daily route selects main and fallback sources
- **WHEN** a daily quote request is made for a configured `exchange + instrument_type`
- **THEN** the system uses the configured source array in order, treating the first source as primary and subsequent sources as fallback

### Requirement: Config-Driven Short-Range Empty-Result Policy
The system SHALL resolve short-range empty-result backup behavior from configuration rather than hard-coded instrument rules.

#### Scenario: Index route disables empty-result shortcut
- **WHEN** a short-range daily request for an index returns empty from the primary source
- **THEN** the system continues to configured fallback sources if the route behavior does not permit skipping backup

### Requirement: Route Validation At Startup
The system SHALL validate configured daily routes during initialization.

#### Scenario: Route references unsupported source
- **WHEN** a configured daily route references a source that is unavailable or does not support the requested exchange or instrument type
- **THEN** initialization fails with a clear configuration error

### Requirement: A-share stock instrument-list routing is official-first

The data source routing layer SHALL support an A-share stock instrument-list route that tries exchange-official sources before BaoStock and AkShare.

#### Scenario: Route selects market-specific official source

- **GIVEN** the configured A-share stock instrument-list route is `exchange_official -> baostock -> akshare`
- **WHEN** governance requests stock master rows for `SSE`, `SZSE`, or `BSE`
- **THEN** the routing layer SHALL resolve `exchange_official` to the corresponding market official source adapter
- **AND** it SHALL normalize the result into the shared instrument-list contract.

#### Scenario: Route falls back in configured order

- **GIVEN** the market official source returns unusable data
- **WHEN** routing attempts fallback sources
- **THEN** it SHALL try BaoStock before AkShare
- **AND** it SHALL stop at the first usable fallback unless diagnostics require continuing comparison.

#### Scenario: Route records source usage

- **GIVEN** routing attempts official and fallback sources
- **WHEN** it returns an instrument-list result
- **THEN** it SHALL include attempted sources, selected source, fallback reason, row counts, and elapsed timing in diagnostics.

### Requirement: Routing preserves shared source contracts

Official exchange stock master sources SHALL conform to the same instrument-list contract used by existing master governance.

#### Scenario: Governance consumes official source rows

- **GIVEN** an official exchange source returns normalized stock rows
- **WHEN** A-share stock governance consumes the source output
- **THEN** it SHALL not require scheduler-specific or exchange-specific branching outside the source routing and policy layers.

## MODIFIED Requirements

### Requirement: Daily Source Selection
The system SHALL use a single routing configuration as the authoritative source for daily data source selection.

#### Scenario: No implicit region fallback for daily route
- **WHEN** a daily request is made for an `exchange + instrument_type` that has no configured route
- **THEN** the system raises an explicit route configuration error instead of silently deriving a region-level default
