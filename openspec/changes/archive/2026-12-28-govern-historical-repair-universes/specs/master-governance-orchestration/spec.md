## ADDED Requirements

### Requirement: Historical jobs reuse local governance state for target filtering
Historical jobs SHALL distinguish upstream current-master refresh from local governance-state filtering.

#### Scenario: Historical job skips refresh but filters local targets
- **WHEN** a historical backfill or repair job starts under the default historical governance policy
- **THEN** the master-governance orchestrator SHALL skip upstream current-master refresh
- **AND** the business job SHALL still apply existing local master and lifecycle state before resolving repair targets

#### Scenario: Local governance state is stale
- **WHEN** local lifecycle state is missing or stale for an instrument class required by a repair job
- **THEN** the repair workflow SHALL surface a stale-governance diagnostic
- **AND** it SHALL follow the configured continuation policy before making broad source requests

### Requirement: Explicit current refresh is reported for historical repair
Historical repair jobs SHALL report when they intentionally run current master governance.

#### Scenario: Historical job forces one governance scope
- **WHEN** a historical repair job explicitly requests current refresh for `a_share_index`
- **THEN** the orchestrator SHALL refresh only that requested scope
- **AND** the merged governance result SHALL state that the refresh was operator-requested for a historical repair workflow
