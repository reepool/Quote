# authoritative-quote-maintenance-chain Specification

## Purpose
TBD - created by archiving change unify-quote-maintenance-chain-and-decouple-scripts. Update Purpose after archive.
## Requirements
### Requirement: All quote update and gap-repair entrypoints SHALL converge on a single authoritative application service
`QuoteMaintenanceService` and `GapRepairService` MUST serve as the sole authoritative writers for quote maintenance modes (`daily`, `target_date`, `range`, `historical`, `gap_repair`). CLI (`main.py`), REST API (`/data/update`, `/data/download/historical`, `/gaps/fill`), APScheduler jobs (`daily_data_update`, `hk_daily_data_update`, `find_gap_and_repair`, `weekly_data_maintenance`), Telegram bot commands, and operator scripts (`scripts/find_gap_and_repair.py`, `scripts/smart_fill_gaps.py`, `scripts/audit_tdx_factors.py`) MUST invoke these services with shared `InstrumentKey`, `CalendarPort`, authoritative master universe, source routing, `SyncMode`, and `ExecutionResult` semantics.

#### Scenario: CLI, Scheduler, API, and operator script produce equivalent quote-repair writes
- **WHEN** the same missing-quote fixture in a temporary SQLite database under `data/QuoteBak` is repaired via `GapRepairService`, `scripts/find_gap_and_repair.py`, and the scheduler task adapter
- **THEN** all entrypoints write identical `daily_quotes` rows, advance identical `change_watermark` positions, apply identical three-state trading-calendar admission, and emit structurally identical `ExecutionResult` summaries

#### Scenario: `DataManager` quote maintenance methods shrink to thin forwarding shells
- **WHEN** `QuoteMaintenanceService` and `GapRepairService` take ownership of quote update and gap-repair execution
- **THEN** duplicated implementation loops are deleted from `data_manager.py`, leaving at most thin forwarding wrappers (≤15 lines each) and permanently lowering the `data_manager.py` CI line ratchet

### Requirement: Telegram task manager SHALL execute zero `create_subprocess_exec` production script bypasses
`utils/task_manager/handlers.py` MUST NOT spawn `smart_fill_gaps.py`, `find_gap_and_repair.py`, or `audit_tdx_factors.py` via `asyncio.create_subprocess_exec` (removing `_run_script` production bypasses at lines 3656, 3680, 3693, and 3707). Telegram commands `/smart_fill_gaps`, `/find_gap_and_repair`, and `/audit_tdx_factors` MUST dispatch through the unified scheduler/application-service execution path so they honor job mutual exclusion, `db_workload_context("task")`, worker-loop isolation, heartbeat progress, and `/stop` cancellation.

#### Scenario: Telegram `/find_gap_and_repair` runs through managed scheduler/service path
- **WHEN** an authorized operator invokes `/find_gap_and_repair`, `/smart_fill_gaps`, or `/audit_tdx_factors` in Telegram
- **THEN** the command executes through the unified service/scheduler pathway inside `db_workload_context("task")` with zero subprocess spawning, respects single-instance exclusion, and supports `/status` inspection and `/stop` cancellation

### Requirement: Production Python modules SHALL have zero reverse imports of `scripts/`
All 8 pre-existing production imports of `scripts/` (`data_manager.py:5647,5657,5660,5907`, `research/financial_disclosure_incremental_sync.py:59`, `research/financial_statement_maintenance_repair.py:114,115,456`) MUST be migrated into proper production modules under `research/`, affected CLI scripts MUST become thin wrappers importing those production modules, and the `scripts/` allowlist in `tests/architecture/ratchet_baseline.json` MUST be reduced to empty (`0` allowed reverse imports).

#### Scenario: Production codebase passes zero-allowlist `scripts/` import fitness gate
- **WHEN** the AST architecture fitness gate runs across all production modules with an empty `scripts/` allowlist
- **THEN** zero production files import from `scripts.*`, and financial L1 import, numeric coverage audit, Sina/THS manifest preparation, broker risk-control backfill, and financial maintenance repair tests all pass identically

