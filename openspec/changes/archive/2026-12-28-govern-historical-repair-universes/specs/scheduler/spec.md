## ADDED Requirements

### Requirement: Gap repair tasks apply repair-universe governance
Composite gap repair tasks SHALL apply historical repair universe governance before attempting source repair.

#### Scenario: Composite repair skips lifecycle-ineligible gaps
- **WHEN** `find_gap_and_repair` detects gaps for instruments that are lifecycle-ineligible for the requested date range
- **THEN** the task SHALL remove those gaps from the repair queue before calling `_fill_single_gap`
- **AND** its report SHALL include lifecycle-skip counters and samples

#### Scenario: Known source failures remain separate
- **WHEN** a gap is eligible by lifecycle but recently failed source repair
- **THEN** the existing gap skip-list behavior MAY skip that gap
- **AND** the skip-list count SHALL remain separate from lifecycle-skip counts

### Requirement: Monthly integrity checks use the same gap universe
Monthly data integrity checks SHALL use the same lifecycle-aware gap detection and repair universe as the composite gap repair task.

#### Scenario: Integrity check evaluates stopped indexes
- **WHEN** monthly integrity check scans A-share indexes that local governance has excluded from current publication
- **THEN** it SHALL not count post-lifecycle dates as ordinary missing quote gaps
- **AND** it SHALL report lifecycle exclusions separately from data quality gaps

### Requirement: Range backfill applies repair-universe governance
Range daily quote backfill SHALL filter and clip instruments using local repair-universe governance before per-instrument source fetches.

#### Scenario: Range backfill contains stopped index
- **WHEN** `daily_data_backfill_range` includes a stopped index and the requested range extends after its lifecycle end
- **THEN** it SHALL skip or clip the post-lifecycle fetch window before calling quote sources
- **AND** it SHALL count the skipped target in range-backfill diagnostics

#### Scenario: Range backfill remains historical-isolated
- **WHEN** range backfill runs with default settings
- **THEN** it SHALL NOT trigger upstream current master refresh solely because repair-universe governance is enabled

### Requirement: Scheduler exposes repair governance configuration
Scheduler job configuration SHALL expose lifecycle filtering and override settings for repair and backfill jobs.

#### Scenario: Repair filtering is configured
- **WHEN** scheduler configuration defines repair universe governance settings for a job
- **THEN** the task SHALL use those settings for target selection, dry-run reporting, and override validation

#### Scenario: Invalid broad override is configured
- **WHEN** scheduler configuration enables lifecycle-filter override without a bounded target policy
- **THEN** scheduler validation SHALL fail with an explicit diagnostic naming the job
