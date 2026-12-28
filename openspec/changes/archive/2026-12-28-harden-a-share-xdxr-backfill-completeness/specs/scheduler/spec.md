## ADDED Requirements

### Requirement: A-share historical backfill reports business completeness
The Scheduler manual A-share historical backfill SHALL distinguish provider execution completion from historical corporate-action completeness.

#### Scenario: Execution succeeds but completeness is partial
- **WHEN** all requested chunks complete without provider errors but pending factors, unresolved lifecycle exclusions, degraded lifecycle fallbacks, or reference-only events remain
- **THEN** the top-level task status SHALL be `partial`
- **AND** the report SHALL NOT label the run as fully successful

#### Scenario: Completeness diagnostics are reported
- **WHEN** dividends or factors are selected
- **THEN** the structured result and Telegram report SHALL include raw events, saved events, derived factors, pending factors, provider-empty instruments, lifecycle exclusions, degraded fallbacks, reconciliation counts, and bounded remediation samples

#### Scenario: Resume skips provider chunks
- **WHEN** a resumed run reuses completed XDXR chunks
- **THEN** the scheduler SHALL still run local persisted-state completeness checks
- **AND** final status SHALL reflect current database state rather than zero current-run provider counters

### Requirement: Pending-factor repair policy is checkpoint-bound
The scheduler SHALL include the pending-factor quote repair option in normalized parameters and checkpoint identity.

#### Scenario: Repair policy changes between runs
- **WHEN** an operator changes `repair_pending_factor_quotes`
- **THEN** the scheduler SHALL resolve a different automatic checkpoint identity
- **AND** it SHALL NOT silently reuse completion state created under the other repair policy
