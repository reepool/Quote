## ADDED Requirements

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
