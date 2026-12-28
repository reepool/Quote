## ADDED Requirements

### Requirement: Scheduler exposes delisted A-share quote backfill
The scheduler SHALL expose an operator-triggered delisted A-share quote backfill task surface with structured dry-run, execution, and reporting semantics.

#### Scenario: Operator runs dry-run task
- **WHEN** the operator invokes the delisted A-share backfill task with dry-run enabled
- **THEN** the scheduler SHALL call the delisted target discovery workflow
- **AND** it SHALL return a structured report without fetching quote sources or writing quotes

#### Scenario: Operator runs bounded live task
- **WHEN** the operator invokes the delisted A-share backfill task with a limit or instrument-id filter
- **THEN** the scheduler SHALL run only the requested bounded target set
- **AND** it SHALL include processed count, rows saved, already-covered count, source-empty count, failure count, and remaining uncovered samples in the result

#### Scenario: Task is not a recurring default job
- **WHEN** scheduler configuration is loaded
- **THEN** the delisted A-share backfill task SHALL NOT be registered as a recurring cron job by default
- **AND** it SHALL require explicit operator invocation
