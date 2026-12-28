## ADDED Requirements

### Requirement: Historical repair universes use local governance state
Historical repair and backfill workflows SHALL apply local master lifecycle state before selecting instruments or gap segments for source requests.

#### Scenario: Ineligible index is skipped before source routing
- **WHEN** a historical repair job evaluates an A-share index whose local lifecycle state is `calculation_terminated`, `inactive`, or stale-no-quote under index governance policy
- **THEN** the job SHALL exclude that index from source requests for dates after the lifecycle boundary
- **AND** it SHALL record a lifecycle skip instead of a source failure

#### Scenario: Unknown no-local-quote index is bounded by repair failure throttling
- **WHEN** a historical repair job evaluates an active index with no local quote history and no lifecycle evidence
- **THEN** the job SHALL NOT classify that index as lifecycle-ineligible solely because local quotes are absent
- **AND** repeated no-data source failures for that instrument SHALL be bounded by configured per-instrument repair throttling

#### Scenario: Non-tradable current instrument is excluded from current-style repair
- **WHEN** a current-style repair run evaluates an instrument with `is_active=false` or `trading_status=0`
- **THEN** the instrument SHALL NOT be included in the default repair universe
- **AND** the skip reason SHALL identify the local master status used

### Requirement: Repair windows are clipped to lifecycle dates
Historical repair workflows SHALL constrain requested date ranges to the instrument's valid local lifecycle interval.

#### Scenario: Requested window extends after lifecycle end
- **WHEN** a repair request includes dates after an instrument's `delisted_date` or index lifecycle effective end date
- **THEN** the repair window SHALL be clipped to the last eligible date
- **AND** any excluded post-lifecycle dates SHALL be counted as lifecycle-skipped dates or segments

#### Scenario: Requested window is entirely outside lifecycle interval
- **WHEN** a repair request falls entirely before an instrument's `listed_date` or after its lifecycle end date
- **THEN** the workflow SHALL skip the instrument or gap segment without calling quote sources

### Requirement: Historical current-master refresh remains opt-in
Historical repair universe filtering SHALL NOT fetch upstream current master data unless an operator explicitly requests refresh.

#### Scenario: Default historical repair uses existing local state
- **WHEN** a historical repair or range backfill starts without a force-current-master-refresh option
- **THEN** it SHALL use existing local master and lifecycle state for filtering
- **AND** it SHALL NOT call stock, index, or HKEX upstream master refresh sources

#### Scenario: Operator explicitly requests refresh
- **WHEN** an operator enables current-master refresh for a repair job
- **THEN** the workflow SHALL run only the configured governance scopes before target selection
- **AND** the report SHALL state that current master governance was explicitly used during a historical repair workflow

### Requirement: Repair skip diagnostics are structured
Historical repair workflows SHALL return structured diagnostics for lifecycle-filtered targets.

#### Scenario: Repair report includes lifecycle skips
- **WHEN** a repair workflow completes after filtering lifecycle-ineligible targets
- **THEN** its structured result SHALL include skipped instrument count, skipped gap segment count, reason distribution, and bounded samples
- **AND** those skips SHALL be separate from source-empty, timeout, and source-error failures

#### Scenario: Dry run reports filtered targets
- **WHEN** a repair or backfill dry run is requested
- **THEN** the dry-run result SHALL include the same lifecycle skip diagnostics without making quote source requests

### Requirement: Override mode is explicit and bounded
Historical repair workflows SHALL require an explicit override to bypass lifecycle filtering.

#### Scenario: Operator bypasses lifecycle filter
- **WHEN** an operator enables lifecycle-filter override for a targeted repair
- **THEN** the workflow SHALL require explicit instrument IDs or an explicit small limit
- **AND** the report SHALL mark the run as using a lifecycle-filter override

#### Scenario: Broad override is rejected
- **WHEN** an operator requests lifecycle-filter override without a bounded target set
- **THEN** the workflow SHALL fail validation before source requests are made
