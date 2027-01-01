## Context

Milestones 1–4 built and verified every core building block of Phase 2 Company Profile Annual Rolling Updates:
- Milestone 1: `company_profile_read_index.sqlite3` v2, strict PIT `as_of`, 5D `freshness_and_lifecycle`, `/history`, and 0-LLM `ChangeTriageEngine`.
- Milestone 2: S4 same-year revisions (`Mode R0`, `Mode R1`, S4b correction addenda), immutable `company_profile_evolution.v1`, and `/diff`.
- Milestone 3: S1/S2/S3 cross-year tiered updates (`Mode I1`, `Mode F1`, `Mode F2` + `BusinessRegime`), PDF-native S5d `audit_opinion.py`, upward-only escalation, and independent cross-year semantic reconciler (`reconcile_only`).
- Milestone 4: 20-stock FY2024→FY2025 blind evaluation + S4/S5 live verification + post-audit fixes (`6dc2f1c1`).

Currently, however:
1. `research/company_profile/batch_runner.py` is at `1,444` lines (hard cap `1,500` lines), and its default `update_strategy="auto"` path still executes Phase 1 full-only extraction without calling `ChangeTriageEngine`, passing `cross_year_strategy` / mode-specific `company_budget` / `update_metadata`, running integrated S4 revisions (`R0→R1→F1` + S4b), or triggering post-publish cross-year reconciliation.
2. `config/05_scheduler.json` hardcodes `fiscal_year: 2025` and `manual_only: true` on `company_profile_annual_batch_sync`.
3. No cross-process file lock guards `output_root` / `batch_progress.json` against simultaneous scheduler + CLI runs, and multi-FY batch runs do not yet enforce per-company ascending fiscal-year sequencing.

## Goals / Non-Goals

**Goals:**
- Wire unified `update_strategy="auto"` end-to-end inside a dedicated cohesive module `research/company_profile/batch_auto_orchestrator.py` (keeping `batch_runner.py` ≤ 1,500 lines and all new modules ≤ 800 lines):
  - Automatic new-company (`initial` full) vs existing-company (`I1` / `F1` / `F2`) triage routing with mode-specific budgets (`I1`: 20 req / 8M tok; `F1`/`F2`/`initial`: 35 req / 15M tok; `R1`/S4b: 10 req / 3M tok; reconciler: 3 req / 1.5M tok).
  - Integrated S4 pre-pass inside `auto` (and `revisions_only` with live gateway adapter): same-year replacement PDFs attempt `R0` (0 LLM) → `R1` (bounded LLM patch) → seamless handoff to the `F1` worker queue upon escalation; S4b standalone correction notices are screened 0-LLM and patched when impacting profile facts; companion correction notices are deduplicated.
  - Decoupled post-publish cross-year reconciliation: whenever a company completes a cross-year snapshot and a reviewed prior-FY snapshot exists, invoke `reconcile_cross_year_profiles` + `persist_cross_year_evolution`; any reconciliation failure records `reconciliation_status="failed_pending_retry"` without rolling back or deleting the published V3 snapshot.
  - Dynamic `fiscal_year="auto"` resolution and explicit multi-FY (`fiscal_years=[2025, 2026]` or `"2025,2026"`) support with a strict per-company ascending-FY Sequencing Guard (cross-company concurrency preserved; within a company, FY `N` must complete before FY `N+1` starts).
  - `change_tiers` filtering (`tier_1,tier_2,tier_3,tier_4,initial`) and structured mode/tier breakdown in `batch_progress.json` and Telegram progress cards.
- Promote `company_profile_annual_batch_sync` in `config/05_scheduler.json` to daily `01:30 Asia/Shanghai` (`manual_only: false`, `category: "prod_daily"`, `run_on_main_loop: false`, `max_instances: 1`, `coalesce: true`).
- Add a cross-process non-blocking exclusive lock (`output_root/.company_profile_batch.lock` via `fcntl.flock(LOCK_EX | LOCK_NB)`) implementing user-approved **Plan A**: if a `t`-day run is still active when `t+1` (or CLI/Telegram) fires, exit immediately with `status="skipped_already_running"`, emit a Telegram reminder with holder metadata (`run_id`, `pid`, `started_at`), and let the next run pick up new arrivals via exact idempotent diff.
- Align Telegram `/run` list-key parsing (`change_tiers`, `fiscal_years`), help text, worker-isolation conflict matrix (30 → 31 automatic jobs), Telegram ops guide, and REST API documentation.

**Non-Goals:**
- No live/paid LLM calls during Milestone 5 implementation or tests.
- No modifications to existing production V3 JSON snapshots or production `company_profile_read_index.sqlite3`.
- No changes to `Mode I1` prompt/sharding cost tuning (deferred per Milestone 4 Decision #2).
- No Plan B `drain_new_arrivals` loop (user explicitly selected Plan A).

## Decisions

1. **Dedicated Orchestration Module `research/company_profile/batch_auto_orchestrator.py` (Single Authoritative Submodule)**:
   - *Why*: `batch_runner.py` is already `1,444` lines against the `1,500`-line architecture ratchet. Extracting lock management, dynamic FY / multi-FY sequencing, `auto` triage + S4 pre-pass + per-company strategy/budget builder, bounded `R1`/reconciler gateway adapter, and post-publish decoupled reconciliation into `batch_auto_orchestrator.py` keeps both files cohesive, testable, and compliant with ≤ 1,500L (target ≤ 800L) without duplicating the single authoritative execution chain (`batch_service` → `batch_runner` → `task_entry` → `operations` → `runtime`).
2. **OS-Level Non-Blocking `fcntl.flock` Lock at `output_root/.company_profile_batch.lock` (Plan A)**:
   - *Why*: APScheduler's `max_instances=1` only prevents overlap within a single scheduler process. An OS-level `flock` on the target `output_root` prevents cross-process overlap (scheduler vs CLI vs manual retry), auto-releases if the holder crashes (`SIGKILL`/OOM), and keeps isolated test/eval directories independent from production.
   - *Dry-run / read-only modes*: `dry_run=True` and `update_strategy="triage_only"` are strictly read-only and MUST NOT acquire the write lock or be blocked by an active batch run.
3. **Dynamic `fiscal_year="auto"` Resolution**:
   - *Why*: Hardcoding `2025` breaks automated rolling when FY2026 annual reports arrive.
   - *Rule*: When `fiscal_year` is `"auto"` or `None` (and `fiscal_years` is omitted), query `MAX(fiscal_year)` from production `local_valid` full annual reports in `effective_annual_reports` (filtered by `decision_state='current'` when present); fall back to `now_sh.year - 1` if the table is empty or unavailable. Explicit single integer `fiscal_year=2025` and explicit `fiscal_years=[2025, 2026]` remain 100% supported.
4. **Per-Company Ascending-FY Sequencing Guard**:
   - *Why*: Multi-FY backfills (e.g., `2025,2026`) require FY2025 to be published & indexed before FY2026 triage, `I1` navigation reuse, and cross-year reconciliation run for the same stock.
   - *Rule*: Group pending items by `instrument_id` ordered by ascending `fiscal_year`. The concurrency pool schedules at most one active task per `instrument_id`; when FY `N` finishes for company `X`, its next queued FY `N+1` becomes eligible (or is skipped with explicit `prior_fy_failed` reason if FY `N` failed, preventing corrupt cross-year lineage). Different companies continue executing concurrently up to `concurrency`.
5. **Integrated S4 Revision Funnel in `auto` (`R0 → R1 → F1`)**:
   - *Why*: Revised annual reports (`variant='correction'` / `decision_kind='replacement'`) appear in `effective_annual_reports` with a new `content_hash` for an already-profiled `(instrument_id, fiscal_year)`. Running them straight through full extraction wastes tokens when `R0` (0 LLM) or `R1` (targeted patch) suffices.
   - *Rule*: In `update_strategy="auto"` (unless excluded by `change_tiers`), before dispatching full extraction workers, run `discover_pending_revisions`:
     - Execute `R0` (0 LLM) and `R1` (bounded `R1` gateway provider when `llm_config` available; skipped/escalated cleanly if offline/custom `company_executor`) for pending full-replacement revisions;
     - Any revision that completes in `R0` or `R1` is immediately recorded as succeeded and excluded from the full-extraction queue (no duplicate work!);
     - Any revision that returns `escalated_to_f1` stays in (or is routed to) the normal worker queue with `update_mode="F1"`, `change_tier="tier_4_revision"`, and full `F1` budget;
     - Pending standalone S4b correction notices (when `include_correction_notices=True`) are screened 0-LLM (`no_profile_impact` / `pending_pdf_acquisition` skipped at 0 LLM cost; `impact_confirmed` patched via `execute_s4b_correction_addendum` when provider is available, otherwise recorded cleanly for escalation).
6. **Daily Schedule at `01:30 Asia/Shanghai`**:
   - *Why*: `annual_report_asset_daily_update` starts at `00:15` daily; `database_backup` starts Monday `01:15`. Scheduling `company_profile_annual_batch_sync` at `01:30` daily (`manual_only: false`, `category: "prod_daily"`, `run_on_main_loop: false`) leaves a 75-minute acquisition buffer and avoids colliding with Monday backup startup, while reading `research.db` strictly read-only (`mode=ro`).

## Risks / Trade-offs

- **[Risk] Existing unit tests assert `company_profile_annual_batch_sync` is `manual_only=True` and count exactly `30` automatic jobs** → *Mitigation*: Update `tests/unit/test_research/test_company_profile_6hm_s4_batch.py` and `tests/unit/test_scheduler/test_stage4b_worker_rollout_and_shutdown.py` (30 → 31 automatic jobs, all verified `run_on_main_loop=false`) alongside `docs/operations/worker_isolation_write_conflict_matrix.md`.
- **[Risk] First daily run after enabling `01:30` with `include_prior_year_revisions=true` will process any unprofiled FY2025 revisions in production** → *Mitigation*: Explicitly disclosed to and approved by the user; `R0` handles non-core revisions at 0 LLM cost, `R1` is capped at 10 req / 3M tok per company, and consecutive-failure circuit breaker (`max_consecutive_failures=10`) + Telegram `/stop` remain active.
- **[Risk] `batch_runner.py` approaching 1,500-line architecture fitness limit** → *Mitigation*: Place all new orchestration logic in `research/company_profile/batch_auto_orchestrator.py` and keep `batch_runner.py` edits strictly minimal (net ≤ 1,490 lines, verified by `pytest tests/architecture/`).
- **[Risk] Reconciliation failure or timeout blocking snapshot availability** → *Mitigation*: Post-publish reconciliation runs strictly after `_publish_staged_v3_outputs` commits the V3 snapshot and catches exceptions into `reconciliation_status="failed_pending_retry"`, never deleting or rolling back the published profile.
