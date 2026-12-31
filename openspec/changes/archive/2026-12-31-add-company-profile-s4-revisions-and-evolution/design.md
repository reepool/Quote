## Context

Phase 2 Milestone 1 (`ac146632`) delivered Read Index v2 (`evolution_files` table + PIT columns), strict `as_of` logical views, five-dimensional orthogonal `freshness_and_lifecycle` overlays, `/history`, and the 0-LLM `ChangeTriageEngine`.

Milestone 2 delivers the end-to-end **Scenario S4** same-year revision & correction-notice execution pipeline together with the immutable **`company_profile_evolution.v1`** ledger and read-only `/diff` endpoint (`docs/development/company_profile_annual_update_requirements.md` §5.4, §6.1–§6.2, §7.3, §8.2, §8.4, §9.2).

Live database inspection on 2026-12-31 confirmed 24 distinct FY2025 hash-changed full replacements with both predecessor and replacement PDFs locally valid on disk (including `002979.SZ`, `920123.BJ`, `920964.BJ`, `301248.SZ`, all 4 having both reviewed original and replacement V3 snapshots for read-only replay verification), plus companion `更正公告` announcements on the exact same filing dates.

## Goals / Non-Goals

**Goals:**
- Keep immutable V3 JSON files as the single source of truth; never overwrite or mutate existing snapshots on disk.
- Consolidate prior same-report reading chains (`workpaper_enrichment`, `workpaper_review_recovery`, `independent_research_release`) before diffing so revision snapshots are self-contained and record `lineage.absorbed_predecessor_work_ids`.
- Execute **`Mode R0`** (0 LLM) with strict byte-level coordinate verification (`page_text[start:end] == quote`, controlled whitespace-only coordinate recalculation allowed with zero text/number changes), blocking OCR-scanned revisions and unread restatement headings.
- Execute **`Mode R1`** (targeted LLM patch + local source review & verify) for S4a-1 partial full-PDF revisions (≤30% affected facts) and S4b standalone correction notices (`addendum_sources` + `evidence_source_kind="correction_addendum"` + `versioned_work_identity_hash` addendum digest isolation).
- Conservatively inherit all `WorkpaperUseReview` independent restrictions on unaffected facts; never auto-lift unaffected human restrictions; flag modified-fact restrictions for re-review instead of silently dropping or misbinding them.
- Guarantee upward-only escalation (`R0 -> R1 -> F1`), S4c multi-revision jump tracking (`skipped_intermediate_versions`), and S4d retroactive prior-year protection (never downgrading a newer fiscal year's default view).
- Persist decoupled `ProfileEvolutionRecord` (`company_profile_evolution.v1/<evolution_id>.json`) via `CompanyProfileResearchWriter.persist_evolution(...)` with write-through `evolution_files` index upsert; failure to write evolution never rolls back an already-published V3 snapshot.
- Expose read-only `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` and batch `update_strategy="revisions_only"` while keeping every `research/company_profile/*.py` module ≤ 1,500 lines and `company_profile_annual_batch_sync` strictly `manual_only=true`.

**Non-Goals:**
- Cross-year `Mode I1` / `Mode F1` / `Mode F2` execution, cross-year LLM semantic reconciliation, `BusinessRegime` minting, and `unexplained_disappearance` full-PDF sweeps (Milestone 3).
- Automatic scheduled LLM execution or unauthorized network downloading of missing correction-notice PDFs.
- Any edits to core monoliths/skeletons (`data_manager.py`, `scheduler/tasks.py`, `api/routes.py`, `main.py`, `api/app.py`, `api/middleware.py`, `scheduler/scheduler.py`) or production V3 JSON files.

## Decisions

### 1. Three Focused New Modules Under 1,500-Line Ceiling
To respect the `ratchet_baseline.json` 1,500-line ceiling on `research/company_profile/*.py` without bloating `read_index.py` (1,401L), `read_projections.py` (1,422L), `batch_runner.py` (1,368L), or `change_triage.py` (1,428L):
- **`research/company_profile/evolution.py`**: `ProfileEvolutionRecord`, `ProfileEvolutionSummary`, `EvolutionItem`, deterministic `build_same_year_revision_evolution(...)`, atomic persistence helper, and `load_profile_evolution_diff(...)`.
- **`research/company_profile/revision_diff.py`**: Prior chain consolidation (`consolidate_prior_snapshot_for_revision`), companion vs standalone correction-notice discovery & rule/LLM impact screening, OCR scan guard, unread restatement-heading guard, normalized section text diff, and byte-level physical span re-anchoring (`plan_same_year_revision`).
- **`research/company_profile/revision_executor.py`**: `execute_mode_r0_reanchor(...)`, `execute_mode_r1_targeted_patch(...)`, `execute_s4b_correction_addendum(...)`, unified `run_same_year_revision(...)` with automatic `R0 -> R1 -> F1` escalation, decoupled evolution emission, and batch `revisions_only` orchestration helper.

### 2. 100% Backward-Compatible V3 Addendum & Re-Anchoring Semantics
- `WorkpaperEvidence` gains optional `evidence_source_kind: Literal["primary_report", "correction_addendum"] | None = None` and `addendum_announcement_id: str | None = None`, popped by `@model_serializer(mode="wrap")` when `None` so every existing V3 JSON serializes byte-for-byte identically (zero hash drift).
- `CompanyProfileWorkpaper` gains optional `addendum_sources: tuple[WorkpaperAddendumSource, ...] | None = None` (popped when `None`/empty). `source_integrity()` validates primary evidence against `self.report.document_version` and `correction_addendum` evidence against `self.addendum_sources[*].content_hash`, while `generation.extraction.physical_pages` checks primary evidence pages only so S4b addenda preserve primary extraction attribution cleanly.
- `validate_pages(pages, *, addendum_pages=None)` validates primary spans against `pages` and addendum spans against `addendum_pages[ev.document_version]`.
- For `Mode R0`, `WorkpaperFact` contains no physical page numbers (`workpaper_fact_hash(fact)` is invariant across page shifts!). Remapping `reading_scope.sections`, `evidence`, `generation`/`quality_review` call `section_ids`/`physical_pages` (recording exact pre-reanchor provenance in `processing_identity["revision_reanchor_provenance"]`) and updating `use_review.report` preserves 100% cryptographic validity of `checked_fact_hashes`, `metric_limit.fact_sha256`, `subject_scope_limit.fact_sha256`, and `WorkpaperUseDecision.fact_sha256` with **0 LLM calls**.

### 3. S4b Identity Isolation & Deterministic Read Precedence
- `versioned_work_identity_hash(processing_identity_hash, instrument_id, document_version, *, addendum_hashes=())` keeps the exact legacy digest when `addendum_hashes` is empty and mixes in a canonical sorted `addendum_hashes_digest` when non-empty so S4b patched snapshots never collide with the unpatched original V3 JSON.
- `_record_sort_key` (`read_plans.py`), `resolve_primary_anchor` (`logical_view.py`), `list_profile_headers(latest_only=True)` (`read_index.py`), and `direct_profile_headers_from_rows` (`logical_view.py`) all order by `effective_knowledge_date DESC` (and `has_addendum DESC`) after `is_effective` so S4b addendum successors deterministically supersede unpatched same-`document_version` bases without relying on `mtime` or `work_id` order.

### 4. Companion Notice Deduplication & Offline Safety
- Any `correction_notice_without_full_replacement` announcement whose `(instrument_id, fiscal_year)` has a current full replacement PDF with `published_at >= notice.published_at - 1 day` is marked `companion_notice_absorbed_by_full_revision` (never double-processed as S4b; if its local PDF exists, its text may be passed as an auxiliary hint alongside the authoritative full-PDF diff).
- Standalone S4b notices whose PDF blob is not yet present locally are reported cleanly as `pending_pdf_acquisition` without making unapproved network requests.

## Risks / Trade-offs

- **[Risk] `Mode R0` silently misses a subtle numeric or table-header edit inside a re-anchored page** → **Mitigation**: Re-anchoring requires exact normalized section text parity (zero character/digit/sign delta), verifies surrounding paragraph context hash, rejects ambiguous multi-match spans, blocks OCR scans, checks unread headings for restatement markers, and escalates immediately to `R1` on any single failure.
- **[Risk] `Mode R1` LLM patch hallucinates or drops a citation on a modified fact** → **Mitigation**: Every patched/added fact passes programmatic `_check_fact_source` + `standardize_workpaper_metrics` + `validate_pages` AND a dedicated local source-review + verification call before receiving a `"reviewed"` hash binding; rejected facts are isolated or trigger escalation to `F1`.
- **[Risk] Evolution persistence error disrupts a completed revision publish** → **Mitigation**: Snapshot persistence commits first via `CompanyProfileResearchWriter.persist(...)`; `persist_evolution(...)` runs in an isolated decoupled step recording `reconciliation_status="failed_pending_retry"` on error without deleting or rolling back the V3 snapshot.
- **[Risk] Retroactive S4d prior-year revision alters default current view for a newer fiscal year** → **Mitigation**: Both `resolve_primary_anchor` and `_record_sort_key` rank by `fiscal_year / report_period DESC` first, so updating FY2024 never displaces FY2025.
