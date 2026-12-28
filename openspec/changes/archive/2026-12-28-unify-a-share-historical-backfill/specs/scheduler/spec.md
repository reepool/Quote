## ADDED Requirements

### Requirement: Scheduler exposes the A-share historical workflow as manual-only
The Scheduler SHALL expose `a_share_daily_data_historical_backfill` under the A-share quote and master-data domain with `manual_only=true`, no cron trigger, and one concurrent instance by default.

#### Scenario: Scheduler starts normally
- **WHEN** Scheduler loads configured jobs
- **THEN** it SHALL make the historical workflow available for direct operator execution without registering a timed trigger

#### Scenario: Existing scheduled jobs load
- **WHEN** the new manual job is configured
- **THEN** existing scheduled jobs SHALL retain their configured triggers and behavior

### Requirement: Manual historical runtime parameters are normalized
The Scheduler task surface SHALL accept ISO date strings or date objects and SHALL normalize list, boolean, integer, and date parameters before historical workflow execution.

#### Scenario: Operator passes key-value dates
- **WHEN** an operator runs the manual task with `start_date=YYYY-MM-DD` and `end_date=YYYY-MM-DD`
- **THEN** the task SHALL receive valid date values and SHALL NOT perform string date arithmetic

#### Scenario: Invalid date range is supplied
- **WHEN** the end date is earlier than the start date or a date is invalid
- **THEN** the task SHALL fail before provider calls with an explicit parameter error

### Requirement: Scheduler recognizes historical task statuses
The Scheduler SHALL treat normalized `success`, `partial`, `dry_run`, and `skipped` results as completed executions and SHALL treat `failed` and `blocked` results as unsuccessful executions.

#### Scenario: Dry run returns a plan
- **WHEN** the historical task returns `status=dry_run`
- **THEN** Scheduler SHALL record the invocation as successfully completed

#### Scenario: Source scan completes without writes
- **WHEN** the historical task returns `status=scan_only`
- **THEN** Scheduler SHALL record the invocation as successfully completed and the operator report SHALL identify it as a completed source scan rather than an unexecuted task

#### Scenario: Readiness blocker is returned
- **WHEN** the historical task returns `status=blocked`
- **THEN** Scheduler SHALL record the invocation as unsuccessful and retain the blocker summary

### Requirement: Scheduler reports historical stage summaries
Scheduler and Telegram reporting SHALL expose the historical task checkpoint identity, normalized range, dry-run state, stage statuses, totals, blockers, pending factors, and bounded failure samples.

#### Scenario: Historical task finishes partially
- **WHEN** the historical task returns `status=partial`
- **THEN** the operator report SHALL identify failed stages or instruments and the checkpoint available for resume

#### Scenario: Plan-only dry run finishes
- **WHEN** the historical task returns `status=dry_run`
- **THEN** the operator report SHALL label the result as a completed plan preview rather than `未执行`
