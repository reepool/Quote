## 1. Eliminate All 8 Production Imports of `scripts/` (`ARCH-06`)

- [x] 1.1 Confirm Stage 1A is complete and zero other active changes hold the single-writer lock on `data_manager.py`.
- [x] 1.2 Migrate the financial L1 import, numeric fact coverage audit, Sina/THS local-core manifest/dry-run helpers, and SSE official financial JSON batch helpers out of `scripts/` into narrow production modules under `research/` (each ≤800 lines), and migrate broker risk-control backfill into a dedicated narrow module (`research/broker_risk_control_backfill.py`, not growing `research/broker_risk_control.py`).
- [x] 1.3 Rewire all 8 call sites (`data_manager.py:5647,5657,5660,5907`, `research/financial_disclosure_incremental_sync.py:59`, `research/financial_statement_maintenance_repair.py:114,115,456`) to the new `research/` modules, turn the original scripts into thin CLI wrappers, and clear the `scripts/` allowlist in `tests/architecture/ratchet_baseline.json` to `[]`.
- [x] 1.4 Verify financial disclosure, maintenance repair, coverage audit, broker risk-control, and `make check-arch` tests pass with zero production→`scripts/` imports.

## 2. Extract Authoritative `QuoteMaintenanceService` & `GapRepairService` (`ARCH-05`)

- [x] 2.1 Audit parameter and behavior differences across `DataManager` quote update/gap methods, `scripts/find_gap_and_repair.py`, `scripts/smart_fill_gaps.py`, and `scripts/audit_tdx_factors.py`, codifying explicit command models (`daily`, `target_date`, `range`, `historical`, `gap_repair` with explicit strategy modes).
- [x] 2.2 Implement `QuoteMaintenanceService`, `GapRepairService`, and `TdxFactorAuditService` using injected repositories, `DataSourceFactory`, `InstrumentKey`, `CalendarPort`, `instrument_master_governance`, and `ExecutionResult` with zero global `data_manager` imports.
- [x] 2.3 Run temporary-DB equivalence tests under `data/QuoteBak` proving identical `daily_quotes` writes, `change_watermark` advances, three-state calendar refusals, failure classifications, and report outputs between old and new implementations for A-share and HKEX fixtures.

## 3. Shrink `DataManager` & Unify CLI / API / Scheduler / Scripts / Telegram (`ARCH-05`)

- [x] 3.1 Replace extracted quote-maintenance and gap-repair loops in `data_manager.py` with thin forwarding shells (≤15 lines each), record transitional compatibility entries, and lower the `data_manager.py` ceiling in `tests/architecture/ratchet_baseline.json`.
- [x] 3.2 Rewire CLI (`main.py`), API (`/data/update`, `/data/download/historical`, `/gaps/fill`), scheduler tasks, and operator scripts (`scripts/find_gap_and_repair.py`, `scripts/smart_fill_gaps.py`, `scripts/audit_tdx_factors.py`) to call the authoritative services directly.
- [x] 3.3 Remove `create_subprocess_exec` production script bypasses (`_run_script` at `utils/task_manager/handlers.py:3656,3680,3693,3707`) and wire Telegram `/smart_fill_gaps`, `/find_gap_and_repair`, and `/audit_tdx_factors` through managed scheduler/service execution under `db_workload_context("task")` with exclusion and `/stop` support.

## 4. Verification, Production Cutover & Archive

- [x] 4.1 Run `make check-arch`, `make test-golden`, and quote/gap/Telegram/financial regression suites offline under `scripts/quote_dev_env.sh`; verify static scan finds zero `create_subprocess_exec` production script bypasses in `utils/task_manager/handlers.py`.
- [ ] 4.2 Execute production cutover SOP (§6.2): no-write job resolution check (89 total / 66 enabled, 0 missing handlers verified offline) and temporary-DB 3-entrypoint equivalence verified offline; live quiet-window restart and one full trading-day post-cutover observation remain pending operator cutover window.
- [x] 4.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-05`, `ARCH-06` -> `archived`), validate with `openspec validate unify-quote-maintenance-chain-and-decouple-scripts --strict`, and archive the change.
