# company-profile-auto-batch-orchestration Specification

## Purpose
End-to-end daily and manual `company_profile_annual_batch_sync` orchestration combining `auto` triage routing (`initial`/`I1`/`F1`/`F2` + decoupled reconciliation), integrated S4 `R0 -> R1 -> F1` & S4b revision handling, `fiscal_year="auto"` & multi-FY per-company Sequencing Guard, Plan A cross-process `flock` overlap guard, Telegram `/run` parameter forwarding, and 31-job worker-isolation conflict governance.

## Requirements

### Requirement: Unified Auto Batch Orchestration Across New Companies, Existing Companies, and Revisions
The batch orchestrator (`company_profile_annual_batch_sync` with `update_strategy="auto"`) SHALL automatically route each pending company according to its current state and 0-LLM change triage result: new companies without a prior-year profile MUST run full initial extraction (`initial`), existing companies with a prior-year profile MUST execute their triage-assigned cross-year mode (`I1`, `F1`, or `F2`) with mode-specific budgets (`I1`: 20 physical requests / 8M conservative tokens; `F1`/`F2`/`initial`: 35 physical requests / 15M conservative tokens) and corresponding `cross_year_strategy` / `update_metadata` / `regime` payload, and same-year replacement revisions MUST first attempt the upward-only `R0 -> R1 -> F1` funnel before falling back to full `F1` extraction.

#### Scenario: New company and existing companies routed distinctly in a single auto batch
- **WHEN** `run_company_profile_annual_batch` runs with `update_strategy="auto"` on a batch containing one company with no prior profile, one routine existing company (`I1`), and one restructuring existing company (`F2`)
- **THEN** the new company receives full initial strategy and `F1`/`initial` budget, the routine company receives `Mode I1` strategy (prior section navigation hints and number-free prior context) and `I1` budget (`20` req / `8,000,000` tok), and the restructuring company receives `Mode F2` clean-slate strategy with `BusinessRegime` transition metadata

#### Scenario: Same-year replacement revision handled via R0 or R1 without duplicate full extraction
- **WHEN** an already-profiled `(instrument_id, fiscal_year)` receives a replacement PDF in `effective_annual_reports` (`decision_kind="replacement"`) and `update_strategy="auto"` runs
- **THEN** the orchestrator executes the same-year revision funnel first; if `Mode R0` (0 LLM) or `Mode R1` succeeds, the company is counted as succeeded and MUST NOT be re-dispatched for full extraction; if it escalates to `F1`, it flows cleanly into the `F1` worker queue with `change_tier="tier_4_revision"`

#### Scenario: Standalone S4b correction notice screened and applied without replacing primary report
- **WHEN** `include_correction_notices=True` and a profiled company has a standalone correction notice (not absorbed by a full replacement PDF)
- **THEN** non-profile boilerplate notices are skipped at 0 LLM cost (`no_profile_impact`), while profile-impacting notices are dispatched to `execute_s4b_correction_addendum` when a semantic provider is available

### Requirement: Decoupled Post-Publish Cross-Year Reconciliation in Auto Runs
Upon successful publication of a cross-year V3 snapshot for a company that has a reviewed prior-fiscal-year profile, the orchestrator SHALL automatically invoke `reconcile_cross_year_profiles` and persist the resulting immutable `ProfileEvolutionRecord` independently from snapshot publication.

#### Scenario: Reconciliation failure never rolls back published profile snapshot
- **WHEN** a company's FY `N` V3 snapshot publishes successfully and the subsequent cross-year reconciliation raises an exception
- **THEN** the published FY `N` V3 snapshot MUST remain intact and readable, the company outcome MUST remain `succeeded` with `reconciliation_status="failed_pending_retry"`, and the error MUST be recorded for later `reconcile_only` backfill

### Requirement: Dynamic Fiscal Year Resolution and Multi-FY Per-Company Sequencing Guard
The batch orchestrator SHALL support `fiscal_year="auto"` (resolving the latest production `local_valid` full annual report fiscal year from `effective_annual_reports`, with fallback to `current_year - 1`), explicit single integer `fiscal_year`, and explicit multi-year `fiscal_years` (or comma-separated `fiscal_year`). When multiple fiscal years are queued for the same company, the orchestrator SHALL execute that company's fiscal years strictly in ascending order while preserving concurrency across distinct companies.

#### Scenario: Dynamic fiscal_year="auto" tracks latest available reporting season
- **WHEN** `fiscal_year="auto"` is passed and `effective_annual_reports` contains local valid full annual reports up to `fiscal_year=2026`
- **THEN** the orchestrator resolves target fiscal year `[2026]` without hardcoding `2025`

#### Scenario: Multi-FY backfill enforces ascending serial order per company
- **WHEN** a batch runs with `fiscal_years=[2025, 2026]` for company `A` and company `B` with `concurrency=4`
- **THEN** company `A` FY2025 and company `B` FY2025 MAY execute concurrently, but company `A` FY2026 MUST NOT start until company `A` FY2025 completes; if company `A` FY2025 fails, company `A` FY2026 MUST be skipped cleanly with `prior_fy_failed` rather than running out of order

### Requirement: Change-Tier Wave Filtering and Extended Telegram Parameter Forwarding
The batch orchestrator SHALL support `change_tiers` filtering (`tier_1`, `tier_2`, `tier_3`, `tier_4`, `initial` and canonical aliases such as `tier_1_routine`, `tier_2_structural`, `tier_3_regime_reset`, `tier_4_revision`) and Telegram `/run company_profile_annual_batch_sync` MUST parse comma-separated `change_tiers` and `fiscal_years` parameters cleanly alongside all existing parameters.

#### Scenario: Filtering batch execution to tier_3 and tier_4 waves only
- **WHEN** a batch runs with `change_tiers=["tier_3", "tier_4"]`
- **THEN** only `tier_3_regime_reset` and `tier_4_revision` candidates are dispatched, while `tier_1_routine`, `tier_2_structural`, and `initial` candidates are excluded from that wave

#### Scenario: Telegram /run parses extended list and scalar parameters
- **WHEN** an operator sends `/run company_profile_annual_batch_sync fiscal_years=2025,2026 change_tiers=tier_1,tier_2 update_strategy=auto include_delisted_backfill=true`
- **THEN** `_parse_run_runtime_parameters` parses `fiscal_years=["2025", "2026"]`, `change_tiers=["tier_1", "tier_2"]`, `update_strategy="auto"`, and `include_delisted_backfill=True` without error

### Requirement: Daily Schedule After Asset Download and Plan A Cross-Process Exclusive Lock
`company_profile_annual_batch_sync` SHALL be configured in `config/05_scheduler.json` as an automatic daily worker-isolated job (`enabled: true`, `manual_only: false`, `category: "prod_daily"`, `trigger: cron 01:30 Asia/Shanghai`, `max_instances: 1`, `coalesce: true`, `parameters.run_on_main_loop: false`, `parameters.fiscal_year: "auto"`, `parameters.update_strategy: "auto"`, `parameters.st_inclusion_policy: "all_active_st"`, `parameters.include_correction_notices: true`, `parameters.include_prior_year_revisions: true`). All non-read-only batch executions SHALL acquire a non-blocking OS-level exclusive file lock (`output_root/.company_profile_batch.lock` via `fcntl.flock`).

#### Scenario: Cross-process or t+1 overlap skips immediately under Plan A
- **WHEN** a `t`-day batch execution holds `output_root/.company_profile_batch.lock` and a `t+1` scheduled run or CLI invocation starts against the same `output_root`
- **THEN** the second invocation MUST NOT wait or modify `batch_progress.json`; it MUST exit immediately with `status="skipped_already_running"`, include the active holder's metadata (`pid`, `run_id`, `started_at`), and emit a Telegram notification so newly arrived reports are processed on the next run

#### Scenario: Read-only dry_run and triage_only do not contend with write lock
- **WHEN** an active batch run holds `output_root/.company_profile_batch.lock` and an operator runs `dry_run=True` or `update_strategy="triage_only"`
- **THEN** the read-only command succeeds immediately without acquiring or blocking on the write lock

### Requirement: Operational Conflict Matrix and Documentation Parity
All operational, Telegram, and API documentation (`docs/operations/worker_isolation_write_conflict_matrix.md`, `docs/telegram_task_manager.md`, `docs/api/restful_api.md`, `docs/research/company_profile_http_tasks.md`) and scheduler isolation tests SHALL reflect the 31 enabled automatic worker-isolated jobs and all Phase 2 batch/API parameters accurately.

#### Scenario: Worker isolation rollout test validates all 31 automatic jobs
- **WHEN** `tests/unit/test_scheduler/test_stage4b_worker_rollout_and_shutdown.py` and `python main.py config-check` execute
- **THEN** all 31 enabled non-manual automatic jobs (including `company_profile_annual_batch_sync`) validate with `parameters.run_on_main_loop == False` and zero schema errors
