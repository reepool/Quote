# thin-scheduler-telegram-and-api-adapters Specification

## Purpose
TBD - created by archiving change decompose-scheduler-telegram-and-api-adapters. Update Purpose after archive.
## Requirements
### Requirement: `scheduler/tasks.py` and `utils/task_manager/handlers.py` SHALL be decomposed into thin domain adapters and a dedicated `ReportProjector`
`scheduler/tasks.py` (14,136 lines, 108 `ScheduledTasks` methods + 64 top-level module functions) MUST be split into thin domain task adapters (`quotes`, `master`, `corporate_actions`, `financials`, `research`, `market_data`, `operations`) and an independent `scheduler/report_projector.py` projecting structured `ExecutionResult` objects into Telegram/log reports, with every adapter module ≤1,500 lines and containing zero duplicated business loops. All 87 jobs in `config/05_scheduler.json` MUST carry explicit classification metadata (`prod_daily`, `prod_weekly`, `manual_ops`, `retired`) while keeping every active `job_id`, trigger schedule, dependency DAG, and enabled state unchanged. `utils/task_manager/handlers.py` (3,798 lines / 72 methods) MUST likewise be decomposed by command domain into modules ≤1,500 lines preserving all existing Telegram commands.

#### Scenario: 100% of enabled automatic and manual scheduler jobs resolve identically after adapter split
- **WHEN** the scheduler performs a no-write job resolution check across all 87 configured jobs in `config/05_scheduler.json`
- **THEN** every enabled automatic and manual job uniquely resolves to its domain adapter callable with identical parameter bindings, dependency DAG, and `ReportProjector` formatting output, and `scheduler/tasks.py` passes its lowered CI line ratchet

#### Scenario: Telegram command routing preserves all existing operator commands
- **WHEN** Telegram handler unit tests invoke status, run, stop, detail, backfill, and audit commands against the split handler modules
- **THEN** command parsing, authorization checks, service/scheduler dispatch, and user-facing replies behave identically to pre-split `handlers.py`

### Requirement: `api/routes.py` and `api/models.py` SHALL be split by business domain with backtest reads unified behind `BacktestQueryService`
`api/routes.py` (5,061 lines / 150 functions) and `api/models.py` (2,970 lines) MUST be decomposed into domain-aligned router and schema modules (`quotes`, `instruments`, `corporate_actions`, `financials`, `research`, `backtest_data`, `market_data`, `system`), each ≤1,500 lines, delegating directly to injected `ReadService` / `CommandService` instances. Backtest quote and financial vintage endpoints MUST route through a formal `BacktestQueryService` rather than constructing stores inside route modules. All existing HTTP paths, methods, query/body parameters, status codes, and response payloads MUST remain 100% backwards-compatible.

#### Scenario: OpenAPI route table and contract tests remain 100% backwards-compatible after split
- **WHEN** FastAPI builds its OpenAPI schema and executes the API contract/query regression suite after splitting `api/routes.py` and `api/models.py`
- **THEN** the exact set of existing paths, HTTP methods, request/response field schemas, and backtest query outputs matches the pre-split OpenAPI baseline with zero breaking diff, and `api/routes.py` shrinks to thin router assembly under its lowered CI ratchet

