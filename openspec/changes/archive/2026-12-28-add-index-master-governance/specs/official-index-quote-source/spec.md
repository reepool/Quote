## ADDED Requirements

### Requirement: Official Index Daily Quote Sources
The system SHALL support official index daily quote sources for supported A-share index families.

#### Scenario: CNIndex daily data is requested
- **WHEN** a lifecycle-active CNIndex-covered index is requested for a date range
- **THEN** the official CNIndex quote source SHALL fetch daily index data and normalize date, open, high, low, close, change, percent, amount, volume, source, and source symbol fields

#### Scenario: CSIndex quote support is configured
- **WHEN** a CSIndex-covered index has an enabled official quote adapter
- **THEN** the system SHALL attempt the official CSIndex quote source before fallback quote sources

### Requirement: Official-First Index Quote Routing
The system SHALL prefer official index quote sources for supported index families while preserving configured fallback behavior.

#### Scenario: Official source returns valid data
- **WHEN** the official index quote source returns valid daily rows for the requested active index and date range
- **THEN** the system SHALL use those rows without calling lower-priority fallback sources

#### Scenario: Official source is unsupported for an active index
- **WHEN** the official index quote source does not support the requested active index family
- **THEN** the system SHALL continue to the configured fallback quote sources
- **AND** the routing diagnostics SHALL identify the official source as unsupported rather than empty

#### Scenario: Official source is temporarily unavailable
- **WHEN** the official index quote source fails due to network, parse, or temporary upstream errors for a lifecycle-active index
- **THEN** the system SHALL try configured fallback quote sources
- **AND** the report SHALL include official-source degradation diagnostics

### Requirement: Empty Active Index Results Preserve Fallback Semantics
The system SHALL not skip fallback quote sources for active indexes solely because an official or primary source returns an empty short-range result.

#### Scenario: Active index primary returns empty
- **WHEN** a lifecycle-active index receives an empty short-range result from the primary quote source
- **THEN** the system SHALL continue to configured fallback sources unless the index governance layer has already excluded the index from current updates

#### Scenario: Terminated index is requested
- **WHEN** index governance classifies an index as excluded from current updates
- **THEN** the quote update SHALL skip source requests for that index before invoking primary or fallback quote sources

### Requirement: Official Quote Provenance
The system SHALL preserve official quote source provenance in diagnostics and storage-compatible metadata.

#### Scenario: Official quote rows are saved
- **WHEN** official index quote rows are written to `daily_quotes`
- **THEN** the write path SHALL preserve enough source provenance to report that the rows came from the official index source

#### Scenario: Fallback quote rows are saved
- **WHEN** fallback sources provide rows for an active index after official source degradation
- **THEN** the report SHALL identify the fallback source used and the official-source failure or unsupported reason

