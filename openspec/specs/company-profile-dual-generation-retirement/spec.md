# company-profile-dual-generation-retirement

## Purpose
This capability defines the safe, zero-data-loss retirement of the legacy `research/business_profile_*.py` and retired Stage 4/5/M4 `research/company_profile/*.py` dual-generation architecture (`ARCH-17`), preserving 100% of Phase 1 LLM-led annual company-profile production assets, read contracts, GPU-first OCR, DCF valuation context compatibility, active scheduler jobs, and offline AST fitness gates.

## Requirements

### Requirement: Production data assets and Phase 1 read contracts SHALL remain immutable throughout retirement
All retirement slices MUST preserve every Phase 1 production data artifact and read contract without mutation, schema breakage, or implicit paid LLM execution. Specifically, `data/research/company_profile_research_v1_20261123` (all 5,278 reviewed companies, 12,070 V3 JSON files, and `company_profile_read_index.sqlite3`), official annual-report PDF archives, and existing tables and historical rows in `data/research.db` MUST remain untouched.

#### Scenario: Phase 1 V3 corpus and read index remain readable after every slice
- **WHEN** any retirement slice (Slice 1, Slice 2, or Slice 3) is applied
- **THEN** `CompanyProfileReadService` opens `data/research/company_profile_research_v1_20261123` with zero schema validation errors, returns identical `research_profile_index`, single-company, and batch query projections, and makes zero writes to any V3 JSON file or production SQLite database

#### Scenario: Batch dry-run and API startup execute without triggering LLM calls
- **WHEN** `run_company_profile_annual_batch(dry_run=True)` and `api/company_profile_routes.py` endpoints are exercised after any slice
- **THEN** candidate discovery, indexed `skip_existing`, catalog filtering/pagination, and single/batch reads complete cleanly with zero external network or LLM calls

### Requirement: Package entry imports SHALL never break during phased module deletion
Before deleting any module inside `research/company_profile/` or `research/business_profile_*.py`, all top-level package re-exports (`research/company_profile/__init__.py`, `research/__init__.py`) and production lazy/eager imports referencing that module MUST be removed or redirected first.

#### Scenario: Deleting Batch 1 modules preserves clean package imports
- **WHEN** the 23 zero-production-reachable modules in Slice 1 (including `stage5_adjudication.py`, `stage5_service.py`, `shadow_batch*.py`, `shadow_evidence.py`, `bounded_entry.py`, and `business_profile_backfill_control.py`) are removed
- **THEN** importing `api.app`, `scheduler.tasks`, `data_manager`, `research.company_profile.batch_service`, `research.company_profile.reads`, and `research.company_profile.task_entry` succeeds with zero `ModuleNotFoundError` or `ImportError`

#### Scenario: Companion obsolete scripts and pure-legacy tests retire alongside deleted modules
- **WHEN** a legacy module is deleted in Slice 1 or Slice 3
- **THEN** its obsolete CLI/benchmark scripts and pure-legacy unit tests are retired in the same slice, and any active Phase 1 test previously borrowing helper utilities from a deleted module is decoupled first so the test suite has zero broken imports

### Requirement: Phase 1 PDF/OCR and narrow infrastructure primitives SHALL be decoupled from legacy business-profile and Stage 5 modules
The system MUST sever all five architectural coupling bridges before deleting legacy modules in Slice 3, and every newly created or promoted module MUST avoid module-level import side effects (no DB connections, file writes, or network calls on import) and MUST NOT hardcode `/tmp`:
1. Promote `research/business_profile_pdf_artifacts.py` (which has zero dependency on other `business_profile_*` modules) to an explicitly named shared PDF/GPU-OCR asset module.
2. Extract the narrow primitives genuinely used by Phase 1 (`BusinessProfileWorkRepository`, `BusinessProfileAnnouncementFrontierRepository`, minimal async queue stage-drain helper replacing `BusinessProfileAsyncProductionService._drain_stage`, `ensure_business_profile_storage_ready`, `_run_thread_call`, `_stable_hash`, `get_business_profile_write_coordinator`, `StageBudget`, `WORK_STAGES`, `register_business_profile_shared_annual_report_asset` plus the 3 pure document-classification/period helpers from `business_profile_documents.py`, and `CommonGatewaySemanticProvider`, `report_logical_id`, `_logical_report_request_id`) into small, dependency-clean modules with zero transitive import of legacy rule/semantic pipelines.
3. Separate `CompanyProfileRuntimeRecord` and `CompanyProfileRuntimeRecordV3` (together with their pure Pydantic field models `CompanyProfileCoreAssessment` and `ActivatedChapter`, while excluding legacy `CompanyProfileRuntimeRecordV2`) from `runtime.py`, remove the empty `CoreEvidenceSelection` placeholder from the V9/Phase 1 execution path, and decouple `execution.py` from `core_assessment_projection`/`workflow` so `core_evidence_selection.py` (15,039 lines) and retired legacy modules (`report_interpretation.py`, `direct_reading.py`, `report_wire.py`, `reading_budget.py`) are no longer imported by Phase 1.
4. Decouple `research/company_profile/reads.py` from top-level and V2-legacy imports of `stage4_restricted_read.py`, `commodity_exposure.py -> business_profile_product_catalog.py` (preserving a schema-compatible zero-dependency `NOT_ASSESSED` `commodity_exposure` projection in `render_profile()` for V3 records), and `report_interpretation.py -> direct_reading.py`.

#### Scenario: Phase 1 AST reachability to legacy modules drops to zero after Slice 2
- **WHEN** an automated AST reachability audit runs from `batch_service.py`, `task_entry.py`, `operations.py`, `runtime.py`, `reads.py`, `http_tasks.py`, and `api/company_profile_routes.py` after Slice 2
- **THEN** zero legacy `research/business_profile_*.py` modules (excluding the promoted PDF/OCR module), zero `core_evidence_selection.py`, and zero `stage5_provider.py` imports are transitively reachable

#### Scenario: GPU-first scanned PDF OCR remains behaviorally unchanged after PDF module promotion
- **WHEN** `batch_service.py` or `saved_draft_input.py` extracts native or scanned PDF artifacts after Slice 2
- **THEN** both native extraction and near-zero/zero-text GPU-first OCR fallback (`pdfium_paddleocr_gpu` -> CPU fallback) produce identical artifact schemas and recovery states

### Requirement: Professional DCF valuation and legacy `/business-profile` HTTP routes SHALL remain decoupled from `business_profile_governance.py`
`data_manager.py:_resolve_business_profile_context` (consumed by `research/professional_dcf.py` and legacy `/research/company/{instrument_id}/business-profile*` routes in `api/routes.py`) MUST be decoupled from `research/business_profile_governance.py` before legacy `business_profile_*` files are deleted in Slice 3.

#### Scenario: DCF valuation executes cleanly without `business_profile_governance.py`
- **WHEN** `DataManager` prepares a DCF financial bundle and invokes `research/professional_dcf.py` after Slice 2/3
- **THEN** `_resolve_business_profile_context` returns a schema-compatible `business_profile_context` structure (preserving `schema_version`, `status`, `profile_version`, `lineage_hash`, `data_available_cutoff`, and `executable_exposure_mappings`) without importing `research.business_profile_governance`, `api/models.py`'s `business_profile_context` response field remains intact, and DCF calculation tests pass with zero numeric drift

#### Scenario: Legacy `/business-profile` endpoints degrade transparently during sunset window
- **WHEN** a client requests `GET /api/v1/research/company/{instrument_id}/business-profile`, `/business-profile/history`, or `/api/v1/research/company-profiles/review-queue` before formal route removal
- **THEN** the endpoint responds cleanly with an explicit deprecation/empty-context payload (or documented sunset response) directing callers to `/api/v1/research/company/{instrument_id}/annual-profile`, without raising 500 `ImportError`

### Requirement: Retired legacy scheduler shells and orphaned static catalog configs SHALL be removed cleanly without altering active jobs
All seven disabled/retired legacy business-profile and shadow-sync task shells (`business_profile_daily_incremental`, `business_profile_backfill`, `business_profile_backfill_control`, `business_profile_semantic_repair`, `company_profile_shadow_sync`, `business_profile_structured_sync`, `business_profile_unit_rule_control`) MUST be removed from `scheduler/tasks.py`, `data_manager.py`, `research/__init__.py`, `config/05_scheduler.json`, and `config/03_data.json` (`company_profile_shadow_sync`), and `operator_closure.RETIRED_OPERATOR_ENTRIES` MUST include all seven names (adding `business_profile_structured_sync` and `business_profile_unit_rule_control` alongside the existing five), along with removing the 6 zero-caller `config/business_profile_*.json` static catalog files once their legacy readers retire, while keeping active `company_profile_annual_batch_sync` (`manual_only=true`), `company_profile_common_core`, and `config/13_llm.json` completely untouched. Removing these `enabled=false` legacy job definitions is an explicit `ARCH-17` retirement exception and MUST NOT change any enabled automatic or manual job's schedule, dependencies, or parameters.

#### Scenario: Active scheduler jobs and Telegram operator refusal notices remain intact
- **WHEN** scheduler configuration loading, task registry resolution, and Telegram `/run <retired_job>` refusal checks (`utils/task_manager/handlers.py` + `operator_closure.is_retired_operator_entry`) run after Slice 3
- **THEN** every enabled automatic job and manual job (`company_profile_annual_batch_sync`, `company_profile_common_core`, and all non-company-profile jobs) resolves identically to pre-change behavior, and invoking any retired legacy task name via Telegram/CLI returns a clear refusal notice pointing to `company_profile_annual_batch_sync` or `company_profile_common_core` without importing deleted modules

### Requirement: Automated AST reachability, production cutover SOP, and golden regression gates SHALL guard every slice
Each retirement slice MUST pass an automated offline verification gate before merge, confirming zero dangling imports, zero production reachability to retired targets, zero `/tmp` leakage (`TMPDIR=/home/python/Quote/data/QuoteBak`), zero import-time side effects in extracted modules, and 100% pass rate on the Phase 1 company-profile, DCF, and cross-domain scheduler/master regression suites. Slice 3 deployment MUST additionally verify no-write job resolution, quiet-window service restart, and one post-cutover scheduling cycle with `<1 minute` rollback readiness.

#### Scenario: Static AST fitness check blocks re-introducing legacy dependencies
- **WHEN** the AST retirement verification script runs across `api/`, `scheduler/`, `utils/`, `research/`, `main.py`, and `data_manager.py` after Slice 3
- **THEN** the script confirms zero imports of retired `business_profile_*` or Stage 4/5/M4 legacy modules and exits 0
