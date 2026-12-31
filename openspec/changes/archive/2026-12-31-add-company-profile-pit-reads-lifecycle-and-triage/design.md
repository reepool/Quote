## Context

Phase 1 + Milestone 0 completed full-market FY2025 company-profile coverage (`5,471 / 5,471` active A-share stocks, including all `195` active `ST/*ST` stocks; `12,559` immutable V3 JSON files in `data/research/company_profile_research_v1_20261123`). Concurrently, the repository completed its system architecture refactoring (`ARCH-01`–`ARCH-28`), including `ARCH-17` modularization of `research/company_profile/` (every module now ≤ 1,500 lines, `reads.py` split into `read_index.py` / `read_projections.py` / `read_plans.py`, `batch_service.py` split into `batch_candidates.py` / `batch_runner.py`, and `scheduler/adapters/research_company.py` forwarding cleanly via `**kwargs`) and CI architecture fitness gates (`tests/architecture/test_architecture_fitness.py`).

This design covers **Phase 2 Milestone 1** from `docs/development/company_profile_annual_update_requirements.md` (v2): the 0-LLM read-side PIT/multi-year foundation, five-dimensional orthogonal lifecycle overlay, `/history` endpoint, and deterministic 0-LLM multi-source change triage engine (`ChangeTriageEngine`) wired into batch `triage_only` mode.

## Goals / Non-Goals

**Goals:**
- Upgrade `company_profile_read_index.sqlite3` to schema v2 (self-healing atomic rebuild, zero edits to V3 JSON files) with `published_at`, `effective_knowledge_date`, update/regime/audit columns, `evolution_files`, and PIT/evolution indexes.
- Add multi-fiscal-year and strict Point-In-Time (`as_of`) resolution across single-stock, batch, and catalog read paths with scoped fiscal-year/PIT file pruning (`< 200ms` warm reads, zero look-ahead leakage).
- Implement read-only five-dimensional orthogonal `freshness_and_lifecycle` overlays (`freshness_status`, `late_filing`, `listing_risk_status`, `profile_lifecycle_state`, `audit_opinion_type`) with the statutory IPO filing obligation guard (`listed_date <= "{target_fy}-12-31"`), the A+H `effective_annual_reports(local_valid)` priority guard over `official_asset_coverage.incomplete`, and strict `as_of` PIT scoping.
- Expose `GET /api/v1/research/company/{instrument_id}/annual-profile/history` and additive optional filters/parameters on existing `api/company_profile_routes.py` read routes without breaking zero-argument legacy callers.
- Implement deterministic 0-LLM `ChangeTriageEngine` (`annual_change_triage.v1`) across all 6 local signal dimensions (with async financial-lag degradation and "不适用" boilerplate negation guard) and integrate `update_strategy=triage_only` (+ `include_delisted_backfill`) into `batch_candidates.py` / `batch_runner.py` / `batch_service.py`.
- Pass all post-refactoring CI architecture fitness gates (≤ 1,500 lines/file, zero monolith backflow, zero hardcoded `data/*.db` or `/tmp` literals, zero hardcoded stock codes, zero bare `except:`, static/whitelisted SQL only).

**Non-Goals:**
- No LLM calls, no prompts, no automated revision patching (`Mode R0`/`R1` execution belongs to Milestone 2), no cross-year LLM extraction or `ProfileEvolutionRecord` generation (Milestone 3), and no real-LLM blind evaluation (Milestone 4).
- No mutations to existing 5,471-company V3 JSON corpus, `quotes.db`, `research.db`, or `financials.db`.
- No automatic scheduled LLM triggers (`company_profile_annual_batch_sync` stays strictly `manual_only=true`).
- No edits to legacy monoliths (`data_manager.py`, `scheduler/tasks.py`, `api/routes.py`, `main.py`, `api/app.py`, `api/middleware.py`, `scheduler/scheduler.py`).

## Decisions

### Decision 1: Modular Placement & Line-Budget Guardrails (`ARCH-17`)
- **Choice**: Place new Milestone 1 capabilities in three dedicated cohesive submodules under `research/company_profile/`:
  1. `logical_view.py` (~350–500L): PIT `effective_knowledge_date` derivation (Asia/Shanghai date normalization from `published_at` / optional `addendum_sources`), deterministic anchor selection for `(default / fiscal_year / as_of / work_id)`, and `/history` timeline assembly.
  2. `lifecycle_overlay.py` (~400–600L): Read-only joint SQLite queries (`mode=ro`, `PRAGMA query_only=ON`) across `quotes.db`, `research.db`, and index state to compute the five orthogonal lifecycle dimensions, statutory IPO guard, A+H `local_valid` priority guard, withdrawn/ambiguous asset detection, and PIT-safe filtering when `as_of` is set.
  3. `change_triage.py` (~500–750L): Versioned `TriageThresholds` (`annual_change_triage.v1`), 6 signal evaluators, "不适用" negation-guarded PDF structure/phrase scanner, async financial-lag degradation, and batch triage report aggregation.
- Keep `read_index.py` (currently 967L), `read_projections.py` (currently 1,266L), `batch_candidates.py` (982L), and `batch_runner.py` (1,150L) cleanly below the 1,500L hard cap by delegating logic to the new submodules.
- **Alternative Considered**: Expanding `read_projections.py` and `batch_runner.py` inline. Rejected because `read_projections.py` is already at 1,266L and would immediately trip Gate 3 (`<= 1,500L`) and violate `ARCH-17` modularity.

### Decision 2: Read Index Schema v2 & Scoped Multi-Year File Pruning
- **Choice**: Bump `READ_INDEX_SCHEMA_VERSION` from `"1"` to `"2"` in `read_index.py`. Extend `record_files` with 9 additive columns (`published_at`, `effective_knowledge_date`, `update_mode`, `change_tier`, `regime_id`, `is_transition_year`, `audit_opinion_type`, `same_period_predecessor_work_id`, `prior_fiscal_year_work_id`) populated during `_parse_record_file()` (existing Phase 1 JSONs cleanly parse `published_at` / `effective_knowledge_date` from `report.published_at`, and `NULL` / `0` for future Phase 2 optional blocks). Add `evolution_files` table scanning optional `company_profile_evolution.v1/*.json` alongside `company_profile_common_core.v1/*.json`, plus `idx_record_files_pit` and `idx_evolution_pair`.
- Add scoped filename lookup `filenames_for_instruments(..., fiscal_year=..., as_of=...)` in `read_index.py`: when `fiscal_year` is given, return only filenames for that fiscal year; when `as_of` is given, return only filenames belonging to the maximum eligible `fiscal_year` with `effective_knowledge_date <= as_of`; when default latest is requested, return only filenames for each instrument's latest eligible `fiscal_year`.
- **Rationale**: Keeps single-stock/batch reads O(1) (`1–3` JSON files per company) even after 5+ fiscal years accumulate `50,000+` files, while retaining exact equivalence with direct-scan fallback when the output root is read-only.

### Decision 3: Strict PIT (`as_of`) Knowledge-Date Semantics
- **Choice**: Define `effective_knowledge_date` as the `Asia/Shanghai` (`UTC+8`) calendar date (`YYYY-MM-DD`) of `max(report.published_at, *(addendum.published_at for addendum in addendum_sources))`. Records with missing/unparseable `published_at` receive `effective_knowledge_date = None` and are **excluded** from strict `as_of` queries (never falling back to file `mtime` or local processing timestamps).
- For `as_of` lifecycle overlays:
  - Future delistings (`delisted_date > as_of`) are masked out (`profile_lifecycle_state = "active"`, `delisted_date = None`);
  - Future annual reports / revisions / correction notices (`published_at_date > as_of`) are excluded before computing `freshness_status`, `pending_revision_update`, and `associated_correction_notices`;
  - Statutory deadline checks (`> (expected_fy + 1)-04-30`) evaluate relative to `as_of` (instead of wall-clock today) when `as_of` is provided;
  - Note on `instruments.is_st`: because `quotes.db:instruments` stores current ST status without a full historical ST transition log, when `as_of` is in the past, mark `listing_risk_basis = "current_master_snapshot_unversioned"` (or only assert historical ST when corroborated by same-period snapshot/history) so callers are never misled about historical ST transitions.
- **Alternative Considered**: Using raw `report.published_at[:10]` string prefix. Rejected because UTC timestamps like `2026-12-27T16:00:00+00:00` represent China local `2026-12-28 00:00:00+08:00`; normalizing timezone-aware ISO strings to `Asia/Shanghai` prevents 1-day look-ahead bias on A-share disclosures.

### Decision 4: Database Path Resolution Without Hardcoded Literals (Stage 3B Gate)
- **Choice**: Pass explicit optional `db_dir`, `quotes_db`, `research_db`, `financials_db` paths to `CompanyProfileReadService` and `ChangeTriageEngine`. When omitted, resolve sibling DB files from `output_root` (`output_root.parent.parent / "<name>.db"` when under `.../data/research/...`) or fall back to `UnifiedConfigManager().get_database_path("<domain>")` (`"quotes"`, `"research"`, `"financials"`). Never embed `"data/*.db"` string literals in production Python code.
- If a DB file is absent (e.g., isolated unit test fixtures with only V3 JSON files), degrade cleanly without crashing existing JSON-only tests.

### Decision 5: Zero-Underestimation 0-LLM Triage & Async Lag Degradation
- **Choice**: `ChangeTriageEngine` evaluates all 6 signal dimensions independently and produces structured `TriageSignal(dimension, status, observed, triggered_tier, reason, evidence)` entries:
  - `status` is one of `"evaluated"`, `"unavailable"`, `"not_applicable"`.
  - **Highest-severity wins** (`L0` for delisted/missing/withdrawn/ambiguous assets; `R0/R1/F1` for same-year revisions; `F2` for missing/unhealthy prior baseline or Tier 3 restructuring; `F1` for Tier 2 structural changes; `I1` only when all critical checks confirm routine stability).
  - **Async Financial-Lag Degradation**: If `financials.db` lacks the target fiscal year's annual row, mark financial signals `status="unavailable"`. If PDF structure diff is available and confirms high stability (TOC Jaccard ≥ 0.70, revenue table overlap ≥ 0.75, zero non-negated restructuring/M&A phrases), `I1` remains allowed with `degraded_dimensions=["financial_mutations"]`; if PDF diff is also unavailable, conservatively escalate to `F1` (never default blindly to `I1`).
  - **"不适用" Negation Guard**: When scanning PDF text for high-sensitivity M&A/divestiture/restructuring phrases, inspect the adjacent text window following the match for boilerplate negation markers (`□适用 ☑不适用`, `☑不适用`, `不适用`, `报告期内无`, `报告期内未发生`, `无重大变化`, `不存在`) and suppress false-positive triggers while recording `negated_boilerplate_hits` for auditability.
- **Batch Wiring**: Add `update_strategy: str = "auto"` (Milestone 1 supports `"auto"` [existing default execution behavior] and `"triage_only"` [0-LLM full triage + distribution report]) and `include_delisted_backfill: bool = False` to `batch_candidates.py` / `batch_runner.py` / `batch_service.py`. When `update_strategy == "triage_only"`, zero LLM calls are made regardless of `dry_run`, and `batch_progress.json` + Telegram Markdown summary card report the exact mode/tier distribution (`R0/R1/I1/F1/F2/L0`, `tier_1..4/initial`, non-ST vs `` `ST/*ST` ``).

## Risks / Trade-offs

- **[Risk] Schema v2 bump triggers one-time atomic rebuild on the 12,559-file production index** → Mitigation: `_rebuild_atomic()` already uses parallel 8-worker parsing into a temp SQLite file + atomic `os.replace()`, completing in ~5–10 seconds with zero JSON mutations and zero reader downtime. Verify exact latency and zero mutations against live `data/research/company_profile_research_v1_20261123` (via an isolated read-only copy or non-mutating check).
- **[Risk] Backward compatibility with existing `test_company_profile_read_index.py` equivalence assertions** → Mitigation: Keep `research_profile_index()` legacy item schema unchanged when no new filters are passed; ensure `logical_view.py` and `lifecycle_overlay.py` produce identical output under both SQLite-indexed and direct-scan fallback modes.
- **[Risk] PDF structure diff latency across 5,471 companies during full-market `triage_only`** → Mitigation: In `ChangeTriageEngine`, read already-cached `BusinessProfilePdfArtifact` files first when available; allow `pdf_diff_mode="cached_only" | "parse_if_missing" | "off"` (default `"cached_only"` for fast full-market triage when scanning thousands of stocks without pre-parsed cache, and `"parse_if_missing"` for targeted/dual-year triage where PDFs are parsed via existing `BusinessProfilePdfArtifactExtractor`).
- **[Risk] Dynamic SQL fitness gate (`ARCH-22`)** → Mitigation: Write all SQL queries in `read_index.py`, `lifecycle_overlay.py`, and `change_triage.py` using static SQL strings with `?` parameters (or closed-constant `IN (?, ...)` placeholder builders that never interpolate table/column identifiers).

## Migration Plan

1. No database schema migrations on `quotes.db`, `research.db`, or `financials.db` (strictly read-only access).
2. `company_profile_read_index.sqlite3` upgrades automatically and atomically from `schema_version="1"` to `"2"` on first read sync; rollback simply reverts code and triggers automatic atomic rebuild back to `"1"` with zero data loss.
3. All new HTTP API parameters and `/history` route are strictly additive; existing callers require zero changes.
