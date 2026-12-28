## ADDED Requirements

### Requirement: Scheduled A-share corporate-action incremental maintenance
The scheduler SHALL provide a single-instance incremental task that refreshes CNInfo primary events, TDX secondary events, affected derived factor tails, and reconciliation reports without promoting production factors.

#### Scenario: Successful incremental maintenance
- **WHEN** the scheduled task completes all source and derivation stages
- **THEN** it reports source counts, factor counts, conflicts, pending items, and production isolation

#### Scenario: Source degradation
- **WHEN** CNInfo or TDX returns indeterminate responses or factor derivation remains pending
- **THEN** the task returns partial status and preserves the last validated observations

### Requirement: Manual full-history operations remain separate
The scheduler SHALL keep full-history event backfill, factor rebuild, and canonical promotion as explicit manual operations.

#### Scenario: Scheduled task starts
- **WHEN** the automatic incremental task runs
- **THEN** it uses a bounded rolling interval and cannot trigger full-history promotion

### Requirement: Benchmark-first defaults
The scheduler SHALL default manual factor rebuild and scheduled incremental maintenance to independent-path persistence and benchmark reporting with canonical construction disabled.

#### Scenario: Operator omits canonical option
- **WHEN** a manual factor rebuild is triggered without `build_canonical=true`
- **THEN** the task stores source-isolated observations and benchmark status but creates no canonical rows
