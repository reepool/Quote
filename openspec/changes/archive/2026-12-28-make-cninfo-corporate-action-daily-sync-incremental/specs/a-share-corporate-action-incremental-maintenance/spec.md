## ADDED Requirements

### Requirement: Daily CNInfo refresh is candidate driven
The system SHALL refresh structured CNInfo corporate actions only for bounded daily candidates instead of requesting every active SSE and SZSE stock.

#### Scenario: Announcement activity selects a stock
- **WHEN** the shared official-announcement stream observes a new announcement associated with an active SSE or SZSE stock after the committed cursor
- **THEN** that stock SHALL be included in the structured CNInfo refresh candidates without requiring title-level semantic classification

#### Scenario: Recent stored event selects a stock
- **WHEN** a stored CNInfo event has an announcement, record, ex, pay, or share-arrival date within the configured rolling or look-ahead window
- **THEN** that stock SHALL be included in the refresh candidates

#### Scenario: Failed source attempt selects a stock
- **WHEN** the latest relevant CNInfo endpoint status for an active stock is indeterminate
- **THEN** that stock SHALL be retried before ordinary announcement and safety candidates

#### Scenario: Silent correction safety sample
- **WHEN** no announcement or stored-event trigger identifies a silently revised structured response
- **THEN** a deterministic bounded rotating sample SHALL provide eventual re-observation without scanning the full market each day

#### Scenario: Announcement candidates exceed the cap
- **WHEN** a complete announcement scan identifies more refresh instruments than the current run can process
- **THEN** deferred announcement instruments SHALL be persisted and prioritized in later runs without forcing the provider cursor to repeat the same completed pages

### Requirement: Daily maintenance propagates affected instruments
The system SHALL expose and merge instruments affected by CNInfo inserts, semantic changes, reactivation, retirement, recent observations, and rolling-window TDX events.

#### Scenario: CNInfo row changes
- **WHEN** a structured CNInfo row is inserted, changed, reactivated, or retired
- **THEN** its instrument SHALL be included in the affected-instrument set

#### Scenario: Event remains unchanged
- **WHEN** an event in the rolling interval is unchanged but factor evidence may have become available
- **THEN** its instrument SHALL remain eligible for targeted factor rebuilding

#### Scenario: No affected instruments
- **WHEN** source refreshes complete without any affected instrument
- **THEN** the factor rebuild SHALL be reported as skipped and SHALL NOT scan historical paths for unrelated stocks

### Requirement: Factor rebuilding is targeted and history-correct
The daily task SHALL rebuild source-isolated cumulative paths only for affected instruments while reading each affected instrument's required historical event path.

#### Scenario: One stock changes
- **WHEN** one stock has a current-run event change
- **THEN** the rebuild SHALL target that stock and SHALL NOT rebuild unaffected market instruments

#### Scenario: BSE TDX event changes
- **WHEN** a BSE instrument has a rolling-window TDX XDXR event
- **THEN** its TDX-derived path MAY be rebuilt without requiring CNInfo endpoint coverage

### Requirement: Operational health and historical readiness are separate
The daily result SHALL report operational status separately from historical data-readiness status.

#### Scenario: Refresh succeeds with historical conflicts
- **WHEN** announcement discovery, CNInfo refresh, TDX refresh, persistence, and targeted rebuild execution succeed but historical conflicts or pending events remain
- **THEN** the daily operational status SHALL be `success` and historical readiness SHALL remain `partial`

#### Scenario: Source request is indeterminate
- **WHEN** a targeted CNInfo or TDX request times out or remains indeterminate after retries
- **THEN** the daily operational status SHALL be `partial` and the last validated observations SHALL be preserved

### Requirement: CNInfo completeness follows supported exchanges
The system SHALL require CNInfo endpoint completeness only for exchanges supported by the CNInfo structured provider.

#### Scenario: BSE is requested
- **WHEN** daily maintenance includes BSE instruments
- **THEN** BSE SHALL be reported as excluded from CNInfo with `source_not_supported` and SHALL NOT count as missing CNInfo endpoint coverage

### Requirement: Historical operations remain explicit
The system SHALL keep full-history event backfill, full-market factor rebuild, historical reconciliation, and production promotion outside automatic daily maintenance.

#### Scenario: Scheduled daily task runs
- **WHEN** `a_share_cninfo_corporate_action_daily_sync` runs automatically
- **THEN** it SHALL NOT rebuild unaffected full-market history, build a canonical candidate by default, or promote production factors
