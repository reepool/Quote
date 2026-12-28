## Context

Quote completed Phase 1 of its LLM-led company-profile initiative on 2026-12-28 (`5,275 / 5,275 = 100.00%` effective 2025 A-share annual reports in `data/research/company_profile_research_v1_20261123` with a write-through SQLite WAL read index `company_profile_read_index.sqlite3`). However, two full generations of code still coexist:

- `research/business_profile_*.py`: **46 files / 46,215 lines** (pre-LLM / early rule & semantic pipeline generation)
- `research/company_profile/*.py`: **58 files / 81,396 lines** (mix of Phase 1 LLM-led workpaper modules and pre-Phase-1 M4 / Stage 4 / Stage 5 / shadow-batch rule modules)
- `research/company_profile_sync.py`: **1 file / 224 lines** (retired shadow sync facade)
- Combined footprint: **105 files / 127,835 lines** (**~29.4%** of all production Python in Quote).

Full-repository AST dependency analysis verified that Phase 1 production code (`batch_service.py`, `task_entry.py`, `operations.py`, `runtime.py`, `reads.py`, `http_tasks.py`, `api/company_profile_routes.py`, `workpaper*.py`) does **not** run legacy rule logic, yet **5 narrow coupling bridges** keep 32/46 `business_profile_*` files and the 15,039-line `core_evidence_selection.py` transitively imported:

1. **PDF/OCR Bridge**: `research/business_profile_pdf_artifacts.py` (1,353L) is the active Phase 1 PDF & GPU PaddleOCR engine used by `batch_service.py`, `operations.py`, and `saved_draft_input.py`. It imports only `research.document_processing.pdf`—zero other `business_profile_*` files.
2. **Async Work-Repo & Asset Registration Bridge**:
   - `research/business_profile_async_production.py` (4,205L) exports a handful of infrastructure primitives (`BusinessProfileWorkRepository`, `ensure_business_profile_storage_ready`, `_run_thread_call`, `_stable_hash`, `get_business_profile_write_coordinator`, `StageBudget`, `WORK_STAGES`, `BusinessProfileAsyncProductionService`) used by `batch_service.py`, `operations.py`, `runtime.py`, and `scheduler/tasks.py`, while internally importing 8 legacy `business_profile_*` subsystems (transitively dragging in 32 files).
   - `research/business_profile_production_operations.py` (1,377L) exports `register_business_profile_shared_annual_report_asset` used by `batch_service.py` and `operations.py` (internally depending only on `research.announcements` and `business_profile_documents.py`).
3. **Internal Stage 5 / Core-Evidence Inversion Bridge**:
   - `research/company_profile/stage5_provider.py` (5,195L) is imported by `task_entry.py`, `workpaper_review.py`, `direct_reading.py`, and `saved_draft_input.py` solely for `CommonGatewaySemanticProvider`, `report_logical_id`, and `_logical_report_request_id`.
   - `research/company_profile/runtime.py` imports `core_evidence_selection.py` (15,039L) at module top level, even though in `WORKPAPER_READING_STRATEGY` (`runtime.py:639-646`) it merely instantiates an empty `CoreEvidenceSelection(...)` shell and skips all rule extraction.
4. **DCF Valuation & Legacy `/business-profile` API Bridge**:
   - `data_manager.py:10373` calls `_resolve_business_profile_context` (`data_manager.py:10696`), which imports `BusinessProfileRepository`, `BusinessProfileResolver`, and `build_empty_business_profile_context` from `research/business_profile_governance.py` (2,603L) to populate `financial_bundle["business_profile_context"]` for `research/professional_dcf.py:616`.
   - `api/routes.py:1219-1325` exposes 3 legacy routes (`/business-profile`, `/business-profile/history`, `/review-queue`) via the same `DataManager` methods.
   - Live inspection of `data/research.db` confirms `company_profiles = 0 rows`, `company_business_profile_regimes = 0 rows`, `company_business_profile_events = 0 rows` (only small early artifacts: `business_profile_evidence = 767`, `exceptions = 403`).
5. **Read-Service Legacy Projection Bridge**:
   - `research/company_profile/reads.py` top-level imports `stage4_restricted_read.py` (`FrozenChapterArtifacts`, `project_stage4_restricted_views`), `commodity_exposure.py` (which imports `research.business_profile_product_catalog.py:432`), and `runtime.py` (`CompanyProfileRuntimeRecordV3`).

This design implements **`ARCH-17`** (`docs/development/system_architecture_refactoring_requirements.md`) while observing all 12 production invariants in §6.1.

## Goals / Non-Goals

**Goals:**
- Retire **~65–70 obsolete source files (~85,000–95,000 lines)** across `research/business_profile_*.py`, `research/company_profile/*.py`, and `research/company_profile_sync.py`, plus obsolete CLI scripts and pure-legacy unit tests.
- Converge `research/company_profile/` to a clean, self-contained Phase 1 authoritative set (~18–22 modules) with **zero** transitive AST dependency on legacy `business_profile_*` pipelines, `core_evidence_selection.py`, or Stage 4/5/M4 rule harnesses.
- Protect 100% of Phase 1 production data (`data/research/company_profile_research_v1_20261123`, `company_profile_read_index.sqlite3`, official PDFs, `data/research.db` tables/rows), live `/api/v1/research/company/annual-profile*` endpoints, Telegram `/run company_profile_annual_batch_sync`, and `professional_dcf.py` valuation behavior.
- Deliver in four small, independently verifiable, independently rollback-safe slices (Slice 0 → Slice 1 → Slice 2 → Slice 3).

**Non-Goals:**
- No Phase 2 annual incremental update or principal-business change detection features (separate OpenSpec change).
- No splitting of retained Phase 1 modules such as `direct_reading.py` (note: AST check shows `direct_reading.py` itself is imported ONLY by `bounded_entry.py` and will become zero-reachable after Slice 1—verify in Slice 3 before deciding retain vs retire!) or `reads.py`/`workpaper_review.py` unless strictly required to sever a coupling bridge.
- No dropping or migrating SQLite tables/rows in `data/research.db`.
- No merging databases or building a generic cross-domain persistence framework.
- No live paid LLM calls or enabling automatic scheduled company-profile runs.

## Decisions

### Decision 1: Four-Slice Strangler Retirement Instead of Directory-Wide Deletion
- **Choice**: Execute in strictly ordered vertical slices:
  - **Slice 0**: Offline golden verification gate (corpus read-index check, `batch_service dry_run`, API route tests, DCF smoke test, import smoke test).
  - **Slice 1**: Delete 23 verified zero-production-reachable source files (24,434 lines) + 12 obsolete scripts + pure-legacy tests, AFTER removing `research/company_profile/__init__.py` top-level re-exports (`.stage5_adjudication`, `.stage5_service`), removing the `business_profile_backfill_control` lazy shell in `scheduler/tasks.py`, and decoupling 3 test helpers.
  - **Slice 2**: Sever all 5 coupling bridges by promoting the PDF/OCR module and extracting minimal shared primitives; decouple `runtime.py`, `reads.py`, and `data_manager.py` (DCF + legacy routes).
  - **Slice 3**: Batch-delete remaining legacy `business_profile_*`, `core_evidence_selection.py`, `stage5_provider.py`, `stage5*.py`, `m4_next_batch.py`, `stage4_restricted_read.py`, `company_profile_sync.py`, and all 7 retired scheduler shells once AST reachability hits `0`.
- **Rationale**: Prevents breaking `api.app`, `scheduler.tasks`, `batch_service`, `reads.py`, or `professional_dcf.py` mid-migration, and gives every commit an exact, small rollback point.
- **Alternative Considered**: Moving all legacy files into a `legacy/` folder first. Rejected per `AGENTS.md §10.2` ("不建立长期 legacy 垃圾区")—Git history already preserves all retired files permanently.

### Decision 2: Exact Destination for Promoted PDF/OCR & Extracted Shared Primitives (Slice 2)
- **Choice**:
  1. Promote `research/business_profile_pdf_artifacts.py` → `research/document_processing/annual_report_pdf_artifacts.py` (right beside `research/document_processing/pdf/`, its sole internal dependency). Keep no permanent alias once all callers (`batch_service.py`, `operations.py`, `saved_draft_input.py`, `scripts/research_business_profile_pdf_artifact.py`, and `test_business_profile_pdf_artifacts.py`) are updated in Slice 2.
  2. Create `research/company_profile/work_infra.py` (narrow infrastructure module, ~250–400 lines) holding ONLY the primitives genuinely imported by Phase 1: `BusinessProfileWorkRepository`, `ensure_business_profile_storage_ready`, `_run_thread_call`, `_stable_hash`, `get_business_profile_write_coordinator`, `StageBudget`, `WORK_STAGES`, and `register_business_profile_shared_annual_report_asset` (plus the minimal annual-report period helper from `business_profile_documents.py` if needed).
  3. Create `research/company_profile/gateway_provider.py` (~150–300 lines) extracting `CommonGatewaySemanticProvider`, `report_logical_id`, and `_logical_report_request_id` out of the 5,195-line `stage5_provider.py`, with zero dependency on `stage5.py`, `stage5_bundle.py`, or `acceptance_policy.py`.
  4. Create `research/company_profile/record_models.py` (or place in `models.py`) holding `CompanyProfileRuntimeRecord`, `CompanyProfileRuntimeRecordV2`, `CompanyProfileRuntimeRecordV3`, `COMMON_CORE_STORAGE_NAMESPACE`, `COMMON_CORE_WRITER_NAME`, and `json_compatible` so `reads.py` can deserialize all 12,070 production JSONs without pulling in `runtime.py` or `core_evidence_selection.py`.
- **Rationale**: Every extracted module has ≥2 verified current Phase 1 callers and removes tens of thousands of transitive lines, adhering strictly to `AGENTS.md §10.2`.

### Decision 3: Decoupling `professional_dcf.py` and Legacy `/business-profile` API Routes
- **Choice**:
  - Extract a tiny standalone helper `build_empty_business_profile_context(instrument_id, as_of_date, warning=...)` (preserving the exact dict shape expected by `research/professional_dcf.py`: `schema_version`, `status`, `profile_version`, `lineage_hash`, `data_available_cutoff`, `model_recommendation`, `executable_exposure_mappings`).
  - Update `data_manager.py:_resolve_business_profile_context` to return this clean empty context directly without importing `research/business_profile_governance.py` (given live `research.db` has `0` rows in `company_profiles`, `company_business_profile_regimes`, and `company_business_profile_events`; DCF continues running cleanly with identical behavior when no legacy business profile exists).
  - For legacy HTTP routes in `api/routes.py` (`/research/company/{instrument_id}/business-profile`, `/business-profile/history`, `/research/business-profile/review-queue`), preserve route registration with an explicit deprecation notice / empty-context payload pointing to `/api/v1/research/company/{instrument_id}/annual-profile` during a deprecation window rather than breaking external clients with 404/500.
- **Alternative Considered**: Wiring `professional_dcf.py` directly into Phase 1 V3 JSONs during this cleanup change. Rejected as scope creep—bridging Phase 1 V3 commodity exposure into DCF is a separate domain feature change, not a legacy retirement prerequisite.

### Decision 4: Decoupling `reads.py` from Stage 4 & Legacy Product Catalog
- **Choice**:
  - Audit `reads.py`'s exact usage of `stage4_restricted_read` (`FrozenChapterArtifacts`, `project_stage4_restricted_views`) and `commodity_exposure` (`assess_commodity_exposures`).
  - In Phase 1 production V3 reads (`research_profile_index`, `research_profile`, `research_profiles`, `plan_enrichment`, `plan_review_recovery`, `export_annual_profiles`), none of the legacy Stage 4 restricted views or `business_profile_product_catalog` lookups are required on the hot path. Isolate or remove the obsolete Stage 4 read helper methods from `reads.py` and remove the unused `load_business_product_catalog` dependency (or replace with a decoupled catalog loader only if `commodity_exposure.py` is retained for Phase 1 reads).

### Decision 5: Complete Inventory Classification

#### Slice 1 — Immediate Zero-Production-Reachable Deletions (23 source files / 24,434 lines)
- **`research/business_profile_*.py` (10 files / 5,256 lines)**:
  - `business_profile_bulk_benchmark.py` (97L), `business_profile_exchange_discovery.py` (161L), `business_profile_exposure_components.py` (126L), `business_profile_llm.py` (820L), `business_profile_pdf_benchmark.py` (662L), `business_profile_rollout.py` (420L), `business_profile_backfill_control.py` (528L — after removing `scheduler/tasks.py` lazy shell), `business_profile_benchmark.py` (373L), `business_profile_catalog_governance.py` (780L), `business_profile_precision_review.py` (1,289L).
- **`research/company_profile/*.py` (13 files / 19,178 lines)**:
  - `shadow_batch.py` (602L), `shadow_batch_audit.py` (766L), `shadow_batch_service.py` (1,238L), `shadow_evidence.py` (2,861L), `stage5_adjudication.py` (126L — after removing `__init__.py` export), `stage5_benchmark.py` (1,642L), `stage5_service.py` (1,289L — after removing `__init__.py` export), `counterparty_research.py` (1,735L), `material_input_research.py` (1,661L), `operating_quantity_research.py` (1,658L), `segment_financial_research.py` (2,050L), `resource_probe.py` (953L), `bounded_entry.py` (2,597L).
- **Companion obsolete scripts (12 files)** & **pure-legacy unit tests (~34 files)** (decoupling the 3 active tests that imported helpers from `bounded_entry`/`resource_probe`).

#### Slice 3 — Post-Bridge-Cut Batch Retirement (~45–50 source files / ~65,000+ lines)
- **Remaining legacy `research/business_profile_*.py` (35 files / ~39,606 lines)** — everything except promoted `business_profile_pdf_artifacts.py`.
- **`research/company_profile_sync.py` (224L)** + `research/__init__.py` export removal.
- **Legacy `research/company_profile/*.py` (~14–18 files / ~33,000+ lines)**: `core_evidence_selection.py` (15,039L), `stage5_provider.py` (5,195L), `direct_reading.py` (5,901L — verify 0 active callers after Slice 1 removes `bounded_entry.py`!), `stage5.py` (1,297L), `stage5_bundle.py` (621L), `core_assessment_projection.py` (1,089L), `workflow.py` (900L), `first_expansion.py` (775L), `live_plan.py` (479L), `acceptance_policy.py` (468L), `source_review.py` (442L), `m4_next_batch.py` (431L), `stage4_restricted_read.py` (417L), `live_run.py` (324L), `legacy_retirement.py` (298L), `projection.py` (266L), `core_skeleton.py` (216L), plus verifying whether `report_interpretation.py` (2,938L) / `report_wire.py` (801L) / `commodity_exposure.py` (720L) still have any active Phase 1 call sites after decoupling `reads.py`/`runtime.py`/`reading_budget.py`.
- **7 Retired Scheduler Shells** in `scheduler/tasks.py`, `data_manager.py`, and `config/05_scheduler.json`: `business_profile_daily_incremental`, `business_profile_backfill`, `business_profile_backfill_control`, `business_profile_semantic_repair`, `company_profile_shadow_sync`, `business_profile_structured_sync`, `business_profile_unit_rule_control`.

#### Retained Phase 1 Authoritative Core (~18–22 lean modules)
- `research/document_processing/annual_report_pdf_artifacts.py` (promoted PDF + GPU OCR)
- `research/company_profile/`: `batch_service.py`, `task_entry.py`, `operations.py` (trimmed), `runtime.py` (trimmed), `reads.py` (trimmed + SQLite WAL index), `http_tasks.py`, `annual_render.py`, `saved_draft_input.py`, `workpaper.py`, `workpaper_delivery.py`, `workpaper_enrichment.py`, `workpaper_llm.py`, `workpaper_metric_format.py`, `workpaper_review.py`, `workpaper_sections.py`, `workpaper_semantic_policy.py`, `workpaper_source_requests.py`, `models.py`, `contracts.py`, `execution.py`, `reading_budget.py`, `candidate_registry.py`, `operator_closure.py`, `publication.py`, plus new narrow `work_infra.py`, `gateway_provider.py`, `record_models.py`.

## Risks / Trade-offs

- **[Risk] Package import crash on `research.company_profile.__init__.py` top-level re-exports** → **Mitigation**: Clean `__init__.py` exports BEFORE deleting any submodule; enforce `python -c "import api.app, scheduler.tasks, data_manager, research.company_profile.batch_service, research.company_profile.reads"` in every slice gate.
- **[Risk] Breaking `professional_dcf.py` when removing `business_profile_governance.py`** → **Mitigation**: Extract schema-compatible empty context builder in Slice 2 and run full `test_professional_dcf*.py` suite before deleting `business_profile_governance.py` in Slice 3.
- **[Risk] Breaking `CompanyProfileRuntimeRecordV3` deserialization of existing 12,070 V3 JSONs** → **Mitigation**: Freeze Slice 0 golden corpus test that loads and validates real V3 JSONs and read-index queries from `data/research/company_profile_research_v1_20261123` (read-only) after every slice.
- **[Risk] Breaking active Phase 1 tests that borrowed helper functions from deleted legacy test/source modules** → **Mitigation**: Audit all cross-file imports in `tests/` before each deletion slice; migrate helper utilities used by active tests before deleting legacy files.
- **[Risk] Concurrent edits to `data_manager.py`, `scheduler/tasks.py`, or `api/routes.py` by another active change** → **Mitigation**: Enforce single-writer coordination (`system_architecture_refactoring_requirements.md` §6.1 #8); Slice 1 touches only minimal lines in `scheduler/tasks.py`, and Slice 2/3 changes to `data_manager.py`/`scheduler/tasks.py`/`api/routes.py` are isolated in atomic commits.

## Migration Plan

1. **Slice 0**: Land golden offline verification test/script and confirm baseline passes before deleting any file.
2. **Slice 1**: Land single atomic commit deleting 23 dead source files + 12 scripts + pure-legacy tests after clearing `__init__.py` & `scheduler/tasks.py` backfill shell. Run golden verification + full `test_company_profile_*` active suite + `ruff`.
3. **Slice 2**: Land bridge-cutting PR (PDF/OCR promotion, narrow `work_infra.py` / `gateway_provider.py` / `record_models.py`, DCF context decoupling, `reads.py` decoupling). Run AST reachability proof confirming zero remaining production edges to legacy modules + golden verification + DCF tests + `batch_service dry_run`.
4. **Slice 3**: Land batch retirement PR deleting remaining legacy `business_profile_*` and pre-Phase-1 `company_profile/` files + 7 retired scheduler shells + pure-legacy tests. Run full verification, restart service in quiet window if deployed, and observe one scheduling cycle.
5. **Rollback**: Because zero production databases or V3 JSONs are mutated, any slice can be reverted in `<1 minute` via `git revert <slice-commit>` and service restart.

## Open Questions

1. **`var/company_profile_*` (~267 MB) & `docs/development/company_profile_stage55_adjudication_ledger.v1.json`**: Once Slice 1 deletes `stage5_adjudication.py` and `test_company_profile_stage5_adjudication.py`, confirm with operator whether `var/company_profile_stage5*` / `var/company_profile_shadow_batch` (267 MB local historical artifacts) and the Stage 5.5 ledger JSON should also be removed or retained as frozen historical archive.
2. **Legacy `/business-profile*` HTTP route sunset**: Confirm whether external consumers still poll `/api/v1/research/company/{id}/business-profile*` (keeping deprecation empty-context responses in Slice 2/3) or whether those 3 routes can be removed immediately in Slice 3.
3. **`direct_reading.py` (5,901L), `report_interpretation.py` (2,938L), `report_wire.py` (801L), `commodity_exposure.py` (720L)**: Re-verify AST reachability after Slice 1 & Slice 2 to confirm whether `direct_reading.py` is 100% dead (currently only imported by `bounded_entry.py`) and whether `reads.py` / `runtime.py` still need any small helper from `report_interpretation.py` or `commodity_exposure.py` before retiring them in Slice 3.
