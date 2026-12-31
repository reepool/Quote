## Why

Phase 1 + Milestone 0 achieved 100.00% FY2025 full-market coverage (`5,471 / 5,471` active A-share stocks including all 195 active `ST/*ST` companies) with immutable V3 JSON workpapers and a fast SQLite read index, and the repository's system architecture refactoring (`ARCH-01`–`ARCH-28`, including `ARCH-17` modularization of `research/company_profile/`) has now completed. Before building automated same-year revision patching (Milestone 2) and cross-year LLM update/reconciliation pipelines (Milestone 3) ahead of the FY2026 disclosure season, Quote needs the 0-LLM read-side and triage foundation (Phase 2 Milestone 1 in `docs/development/company_profile_annual_update_requirements.md`): strict Point-In-Time (`as_of`) and multi-fiscal-year reads that prevent look-ahead leakage, five-dimensional orthogonal freshness/risk/lifecycle overlays (handling IPOs, A+H dual-listings, ST/`*ST`, overdue non-disclosure, withdrawn/ambiguous assets, and delisted freezes), and a deterministic 0-LLM multi-source change triage engine (`ChangeTriageEngine`) integrated into batch `triage_only` dry-run reporting.

## What Changes

- **Upgrade derived per-root SQLite read index (`company_profile_read_index.sqlite3`) to schema v2**:
  - Add non-breaking columns to `record_files` (`published_at`, `effective_knowledge_date`, `update_mode`, `change_tier`, `regime_id`, `is_transition_year`, `audit_opinion_type`, `same_period_predecessor_work_id`, `prior_fiscal_year_work_id`), an `evolution_files` table indexing `company_profile_evolution.v1/*.json`, and PIT/evolution indexes (`idx_record_files_pit`, `idx_evolution_pair`).
  - Trigger self-healing atomic rebuild automatically on schema version mismatch (`"1"` → `"2"`) while mutating zero immutable V3 JSON files.
  - Prune candidate file loads by target `fiscal_year` or `effective_knowledge_date <= as_of` so multi-year reads validate only the relevant fiscal year's JSONs.
- **Add multi-fiscal-year, strict PIT (`as_of`), and lifecycle-aware read views**:
  - Extend `CompanyProfileReadService` (`research/company_profile/read_projections.py` + new dedicated submodules `logical_view.py` and `lifecycle_overlay.py`) to support optional `fiscal_year`, `as_of`, `work_id`, and `include_evolution` parameters across single-stock (`research_profile`), batch (`research_profiles`), and catalog (`research_profile_index`) reads while keeping zero-argument calls 100% backward compatible.
  - Compute five orthogonal read-only lifecycle dimensions (`freshness_status`, `late_filing`, `listing_risk_status`, `profile_lifecycle_state`, `audit_opinion_type`) jointly from local `quotes.db`, `research.db`, and the read index, enforcing the statutory IPO obligation guard (`listed_date <= "{target_fy}-12-31"`), the A+H `effective_annual_reports(local_valid)` priority guard over `official_asset_coverage.incomplete`, and strict `as_of` PIT filtering (no future reports, revisions, or delistings).
  - Add `GET /api/v1/research/company/{instrument_id}/annual-profile/history` (supporting optional `as_of`) and expose new optional query/filter parameters (`fiscal_year`, `as_of`, `work_id`, `include_evolution`, `change_tier`, `freshness_status`, `listing_risk_status`, `audit_opinion_type`, `include_delisted`) on existing `api/company_profile_routes.py` read endpoints.
- **Add deterministic 0-LLM multi-source change triage engine (`ChangeTriageEngine`) and batch `triage_only` mode**:
  - Create dedicated `research/company_profile/change_triage.py` (`triage_policy_version = "annual_change_triage.v1"`) combining 6 local signal dimensions (security/Shenwan industry changes, control changes, structured financials with async-lag degradation, official periodic asset/revision/correction events, prior-vs-target PDF TOC & revenue-table/restructuring diff with "不适用" boilerplate negation guard, and prior baseline health) to route each company deterministically to `Mode R0 / R1 / I1 / F1 / F2 / L0` with zero underestimation bias.
  - Wire `update_strategy=triage_only` (plus `include_delisted_backfill=false|true`) into `research/company_profile/batch_candidates.py` / `batch_runner.py` / `batch_service.py` so `/run company_profile_annual_batch_sync fiscal_year=YYYY update_strategy=triage_only dry_run=true` produces a full-market 0-LLM triage distribution snapshot and Telegram-safe Markdown card.
- **Zero LLM calls & zero production data mutations**: Milestone 1 is 100% read-only/offline and preserves `manual_only=true` with no automatic scheduled LLM triggers.

## Capabilities

### New Capabilities
- `company-profile-lifecycle-and-pit-views`: Multi-fiscal-year logical profile resolution, strict Point-In-Time (`as_of`) filtering with zero look-ahead bias, five-dimensional orthogonal freshness/risk/lifecycle overlay (`freshness_and_lifecycle`) with statutory IPO and A+H guards, and read-only `/history` timeline queries.
- `company-profile-zero-llm-change-triage`: Deterministic 0-LLM multi-source change triage radar (`ChangeTriageEngine`, `annual_change_triage.v1`) with async financial-lag degradation, "不适用" negation guard, and batch `update_strategy=triage_only` distribution reporting.

### Modified Capabilities
- `company-profile-indexed-research-reads`: Upgrade derived per-root SQLite read index schema to v2 with PIT/evolution metadata and add scoped fiscal-year/PIT file pruning for multi-year scale without breaking existing read API contracts.

## Impact

- **New dedicated submodules** (each ≤ 1,500 lines, complying with `ARCH-17` and `ratchet_baseline.json`):
  - `research/company_profile/lifecycle_overlay.py`
  - `research/company_profile/logical_view.py`
  - `research/company_profile/change_triage.py`
- **Targeted extensions to post-refactoring company-profile modules** (all kept well below 1,500-line ceiling):
  - `research/company_profile/read_index.py`
  - `research/company_profile/read_projections.py` & `research/company_profile/reads.py`
  - `research/company_profile/batch_candidates.py`, `research/company_profile/batch_runner.py`, `research/company_profile/batch_service.py`
  - `api/company_profile_routes.py`
- **Explicitly untouched core monoliths** (`ARCH-17` guardrail): zero edits to `data_manager.py`, `scheduler/tasks.py`, `api/routes.py`, `main.py`, `api/app.py`, `api/middleware.py`, or `scheduler/scheduler.py`.
- **Persistence & compatibility**: Zero mutations to existing 5,471-company / 12,559-file V3 JSON corpus; `company_profile_read_index.sqlite3` self-heals atomically from v1 to v2 on first sync; existing API read contracts remain 100% backward compatible when optional query parameters are omitted.
