## ADDED Requirements

### Requirement: Scheduled corporate-action maintenance is operationally incremental
The scheduler SHALL preserve the `a_share_cninfo_corporate_action_daily_sync` task name while executing bounded candidate discovery, targeted CNInfo refresh, fast TDX refresh, and affected-instrument factor maintenance.

#### Scenario: Automatic daily run
- **WHEN** the configured cron trigger starts the corporate-action daily task
- **THEN** the task SHALL use announcement cursor, overlap, event look-ahead, retry, candidate-cap, and safety-sweep parameters from scheduler configuration

#### Scenario: Operator supplies instruments
- **WHEN** an operator invokes the daily task with explicit instrument IDs
- **THEN** those IDs SHALL be refreshed directly and SHALL NOT be removed by automatic candidate discovery limits

### Requirement: Scheduled corporate-action reports expose nested incremental results
The scheduler report SHALL show actual discovery, source refresh, affected-instrument, factor, reconciliation, operational-status, and historical-readiness counters from the daily wrapper result.

#### Scenario: Nested factor result exists
- **WHEN** the daily wrapper contains a targeted factor rebuild result
- **THEN** the report SHALL read counts from that nested result rather than displaying zero or `N/A` top-level placeholders

#### Scenario: No factor work is required
- **WHEN** the targeted factor stage is skipped because there are no affected instruments
- **THEN** the report SHALL state that no factor rebuild was required instead of presenting it as a failure

### Requirement: Full-history company-action operations remain manual
The scheduler SHALL keep automatic daily maintenance separate from manual full-history company-action and factor-governance tasks.

#### Scenario: Historical completeness requires reevaluation
- **WHEN** an operator needs a complete historical benchmark after rules or source history change
- **THEN** the operator SHALL run the explicit historical backfill or factor rebuild task rather than relying on the daily scheduler job

