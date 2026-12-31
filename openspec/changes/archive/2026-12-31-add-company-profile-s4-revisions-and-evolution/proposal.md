## Why

Listed A-share companies regularly publish post-publication annual report revisions (full replacement PDFs and standalone correction notices) as well as retroactive prior-year revisions. Re-extracting full workpapers from scratch wastes LLM cost and introduces wording drift on unchanged sections, while ad-hoc edits break physical span integrity, overwrite immutable V3 snapshots, or silently lift independent human `UseReview` restrictions.

Milestone 2 implements the complete Scenario S4 same-year revision & correction-notice workflow (`Mode R0` 0-LLM deterministic coordinate re-anchoring and `Mode R1` targeted section/addendum patching with automatic `R0 -> R1 -> F1` escalation) together with the decoupled immutable `company_profile_evolution.v1` ledger and `GET /annual-profile/diff` read API per `docs/development/company_profile_annual_update_requirements.md` §5.4, §6.1–§6.2, §7.3, and §9.2.

## What Changes

- **Immutable Evolution Ledger & Diff API**: Add `research/company_profile/evolution.py` owning `ProfileEvolutionRecord` (`company_profile_evolution.v1`), deterministic same-year revision diff building, atomic write-through persistence on `CompanyProfileResearchWriter.persist_evolution(...)`, decoupled persistence (evolution failure never rolls back a published V3 snapshot), and `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` (0 LLM, strictly read-only).
- **Deterministic Revision Diff, Notice Deduplication & OCR Guard**: Add `research/company_profile/revision_diff.py` implementing 0-LLM section-level normalized text diffing over consolidated prior V3 reading chains, companion correction-notice deduplication (`companion_notice_absorbed_by_full_revision`), standalone S4b correction-notice rule/LLM impact screening, OCR-scan `R0` blocking (`ocr_scan_revision -> F1`), unread restatement-heading guard, and byte-level physical span re-anchoring.
- **S4 Revision Execution (`Mode R0` & `Mode R1`)**: Add `research/company_profile/revision_executor.py` executing:
  - `Mode R0` (0 LLM): deterministic coordinate re-anchoring across consolidated prior snapshots, preserving verified `quality_review` and conservatively inheriting all `UseReview` decisions;
  - `Mode R1` (targeted LLM patch + local source review & verify): handling both S4a-1 partial PDF revisions (≤30% affected facts) and S4b standalone correction-notice addenda (`addendum_sources` + `evidence_source_kind="correction_addendum"` + `versioned_work_identity_hash` addendum digest isolation), inheriting unaffected `UseReview` decisions while flagging revised-fact restrictions for re-review;
  - Automatic upward-only escalation (`R0 -> R1 -> F1`), S4c multi-revision jump tracking (`skipped_intermediate_versions`), and S4d retroactive prior-year protection (never downgrading a newer fiscal year's default current profile).
- **Backward-Compatible V3 & Read/Batch Wiring**:
  - Extend `WorkpaperEvidence` and `CompanyProfileWorkpaper` with optional `None`-default addendum fields omitted from legacy JSON serialization (100% byte-identical backward compatibility with all existing 12,559 V3 JSONs);
  - Extend `versioned_work_identity_hash(...)` with optional `addendum_hashes` (exact legacy hash when empty);
  - Ensure S4b addendum successors deterministically outrank unpatched same-`document_version` bases across `_record_sort_key`, `resolve_primary_anchor`, and `list_profile_headers(latest_only=True)`;
  - Extend `batch_candidates.py` / `batch_runner.py` / `batch_service.py` with `update_strategy="revisions_only"`, `include_correction_notices`, and `include_prior_year_revisions` (keeping `manual_only=true` and zero automatic scheduled LLM triggers).

## Capabilities

### New Capabilities
- `company-profile-s4-revisions`: Same-year annual report revision diffing, companion correction-notice deduplication, OCR guard, `Mode R0` 0-LLM deterministic re-anchoring, `Mode R1` targeted patching (S4a-1 & S4b addendum), conservative `UseReview` inheritance, upward-only `R0 -> R1 -> F1` escalation, S4c/S4d lineage handling, and batch `revisions_only` orchestration.
- `company-profile-evolution-ledger`: Immutable decoupled `company_profile_evolution.v1` persistence via `CompanyProfileResearchWriter`, write-through `evolution_files` read-index sync, deterministic same-year revision diff construction, and read-only `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` query service.

### Modified Capabilities
- `company-profile-indexed-research-reads`: Add write-through `evolution_files` upsert on `persist_evolution`, deterministic S4b `effective_knowledge_date` / addendum-successor precedence on non-`as_of` default reads and `latest_only` catalog queries, and read-only `research_profile_diff` access.

## Impact

- **New modules**: `research/company_profile/evolution.py`, `research/company_profile/revision_diff.py`, `research/company_profile/revision_executor.py`, and `tests/unit/test_research/test_company_profile_m2_s4_revisions_evolution.py`.
- **Modified modules (thin wiring, all ≤ 1,500 lines)**: `research/company_profile/workpaper_validation.py`, `research/company_profile/workpaper_schema.py`, `research/company_profile/work_repository.py`, `research/company_profile/runtime.py`, `research/company_profile/read_index.py`, `research/company_profile/read_plans.py`, `research/company_profile/logical_view.py`, `research/company_profile/read_projections.py`, `research/company_profile/reads.py`, `research/company_profile/batch_candidates.py`, `research/company_profile/batch_runner.py`, `research/company_profile/batch_service.py`, and `api/company_profile_routes.py`.
- **Zero impact on protected areas**: Zero edits to `data_manager.py`, `research/storage.py`, `scheduler/tasks.py`, `api/routes.py`, `main.py`, `api/app.py`, `api/middleware.py`, `scheduler/scheduler.py`; zero mutations to existing production V3 JSONs or production SQLite databases; `company_profile_annual_batch_sync` stays `manual_only=true`.
