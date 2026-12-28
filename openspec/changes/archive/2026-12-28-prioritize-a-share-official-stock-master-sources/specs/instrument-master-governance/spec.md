## ADDED Requirements

### Requirement: A-share stock governance uses official-first source authority

A-share stock master governance SHALL use exchange-official sources as the primary source authority and BaoStock/AkShare as ordered fallback sources while preserving the shared governance policy framework.

#### Scenario: Daily update runs current A-share stock governance

- **GIVEN** `daily_data_update` requires the current A-share stock universe
- **WHEN** `run_master_governance_for_job()` resolves the `a_share_stock` requirement
- **THEN** it SHALL run the shared A-share stock governance policy
- **AND** the policy SHALL resolve source priority as exchange official, then BaoStock, then AkShare.

#### Scenario: Historical backfill keeps skip semantics

- **GIVEN** a job is running in historical backfill context
- **WHEN** the `a_share_stock` requirement is resolved
- **THEN** governance SHALL preserve existing `skip_for_backfill` behavior
- **AND** it SHALL NOT force an official master refresh solely because official-first sources are configured.

#### Scenario: Official source failure with fail-open configuration

- **GIVEN** an exchange-official A-share stock source fails
- **AND** fallback sources return usable rows
- **AND** governance is configured to continue on source degradation
- **WHEN** the policy completes
- **THEN** the job MAY continue
- **AND** the governance result SHALL include fallback source authority and warning diagnostics.

#### Scenario: Official source failure with fail-closed configuration

- **GIVEN** an exchange-official A-share stock source fails
- **AND** fallback continuation is disabled
- **WHEN** governance tries to refresh the current A-share stock universe
- **THEN** it SHALL stop before exposing an unverified current universe
- **AND** it SHALL return an operator-visible failure with source diagnostics.

### Requirement: Stock and index governance remain isolated

A-share stock official-first governance SHALL NOT modify A-share index governance source authority or overwrite index instrument rows.

#### Scenario: Stock and index codes overlap

- **GIVEN** a stock and an index share the same six-digit symbol under different instrument types
- **WHEN** A-share stock governance writes master data
- **THEN** it SHALL update only `instrument_type=stock` rows
- **AND** it SHALL NOT overwrite index names, sources, or lifecycle fields.
