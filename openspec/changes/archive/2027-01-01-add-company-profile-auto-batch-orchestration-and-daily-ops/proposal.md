## Why

Milestones 1–4 implemented and blind-evaluated all core Phase 2 annual company-profile update engines (0-LLM `ChangeTriageEngine`, `Mode I1`/`F1`/`F2` cross-year tiered updates, `Mode R0`/`R1`/S4b same-year revisions, and decoupled `ProfileEvolutionRecord` reconciliation), yet the production batch entry `company_profile_annual_batch_sync` still defaults to a Phase 1 full-only loop hardcoded to `fiscal_year=2025` and `manual_only=true`. To deliver hands-off daily rolling updates ahead of the FY2026 reporting season—safely handling both new listings and existing companies, same-year revisions, multi-year sequencing, and overnight peak overflow—the batch orchestrator must wire all Phase 2 engines into its unified `auto` pipeline and enable daily scheduling with strict single-instance cross-process locking.

## What Changes

- **Unified `update_strategy="auto"` Orchestration (`batch_auto_orchestrator.py` + thin wiring in `batch_runner.py` / `batch_service.py`)**:
  - Wire 0-LLM `ChangeTriageEngine` per pending candidate so new companies run full extraction (`initial`) while existing profiled companies automatically execute `I1` (20 req / 8M tok budget), `F1` (35 req / 15M tok), or `F2` (clean-slate + `BusinessRegime` transition metadata), followed by decoupled `reconcile_cross_year_profiles` persistence upon snapshot completion (reconciliation failure never rolls back published snapshots).
  - Integrate S4 same-year full-replacement revisions (`R0 → R1 → F1` upward-only escalation, wiring the live `GatewaySemanticProvider` for `R1` and seamlessly routing any `F1` escalation into the normal full worker queue) and S4b standalone correction notices into the default `auto` run, with companion notice deduplication and optional prior-year retroactive revisions (`include_prior_year_revisions`).
  - Add `change_tiers` filtering (`tier_1,tier_2,tier_3,tier_4,initial`) and wave/mode breakdown in progress snapshots & Telegram progress cards.
- **Dynamic Fiscal Year (`fiscal_year="auto"`) & Multi-FY Per-Company Sequencing Guard**:
  - Support `fiscal_year="auto"` (resolving the latest active reporting fiscal year dynamically from `effective_annual_reports` & Shanghai date) as well as explicit single `fiscal_year` or multi-year `fiscal_years` (e.g. `2025,2026`).
  - Enforce strict ascending `fiscal_year` serial execution per company across multi-FY runs while preserving cross-company bounded concurrency.
- **Daily Schedule (`01:30 Asia/Shanghai`) & Plan A Cross-Process Exclusive Lock**:
  - Per user approval, promote `company_profile_annual_batch_sync` in `config/05_scheduler.json` from `manual_only: true` to daily automatic `01:30 Asia/Shanghai` (`manual_only: false`, `category: "prod_daily"`, `run_on_main_loop: false`, `max_instances: 1`, `coalesce: true`, `fiscal_year: "auto"`, `update_strategy: "auto"`, `st_inclusion_policy: "all_active_st"`, `include_correction_notices: true`, `include_prior_year_revisions: true`), scheduled 75 minutes after `00:15` `annual_report_asset_daily_update` and staggered away from Monday `01:15` `database_backup`.
  - Add an OS-level non-blocking exclusive file lock (`output_root/.company_profile_batch.lock` via `fcntl.flock`) storing `pid` / `run_id` / `started_at`. When a `t`-day run is still active as `t+1` triggers (or a concurrent CLI/Telegram run is attempted), the new run exits immediately with `status="skipped_already_running"` and emits a Telegram reminder (Plan A: new arrivals are picked up idempotently on the next run).
- **Telegram `/run` Extended Parameter Parsing, Conflict Matrix & Docs Alignment**:
  - Register `change_tiers` and `fiscal_years` in Telegram `/run` list-parameter parsing (`utils/task_manager/handler_modules/core.py`) and update Telegram help text (`utils/task_manager/handler_modules/system_handlers.py`, `utils/task_manager/task_manager.py`).
  - Register `company_profile_annual_batch_sync` (#31) in `docs/operations/worker_isolation_write_conflict_matrix.md`, update `docs/telegram_task_manager.md`, `docs/api/restful_api.md`, and `docs/research/company_profile_http_tasks.md` with Phase 2 parameters, endpoints, and daily rolling SOP.

## Capabilities

### New Capabilities
- `company-profile-auto-batch-orchestration`: End-to-end daily and manual `company_profile_annual_batch_sync` orchestration combining `auto` triage routing (`initial`/`I1`/`F1`/`F2` + decoupled reconciliation), integrated S4 `R0→R1→F1` & S4b revision handling, `fiscal_year="auto"` & multi-FY per-company Sequencing Guard, Plan A cross-process `flock` overlap guard, Telegram `/run` parameter forwarding, and 31-job worker-isolation conflict governance.

### Modified Capabilities
<!-- None: existing Milestone 1–4 read/PIT/triage/revision/cross-year capability contracts remain intact and are composed cleanly by the new orchestration capability. -->

## Impact

- **New production module**: `research/company_profile/batch_auto_orchestrator.py` (keeps `batch_runner.py` ≤ 1,500L hard cap and enforces clean single-responsibility boundaries).
- **Updated production & config files**: `research/company_profile/batch_runner.py`, `research/company_profile/batch_candidates.py`, `research/company_profile/batch_service.py`, `research/company_profile/revision_executor.py` (thin helper wiring if needed), `config/05_scheduler.json`, `utils/task_manager/handler_modules/core.py`, `utils/task_manager/handler_modules/system_handlers.py`, `utils/task_manager/task_manager.py`.
- **Updated tests & docs**: `tests/unit/test_research/test_company_profile_m5_auto_batch_daily_ops.py` (new), `tests/unit/test_research/test_company_profile_6hm_s4_batch.py`, `tests/unit/test_scheduler/test_stage4b_worker_rollout_and_shutdown.py`, `docs/operations/worker_isolation_write_conflict_matrix.md`, `docs/telegram_task_manager.md`, `docs/api/restful_api.md`, `docs/research/company_profile_http_tasks.md`.
- **Production safety**: Zero live LLM calls during implementation/testing; zero modifications to existing production V3 JSON snapshots or `company_profile_read_index.sqlite3`.
