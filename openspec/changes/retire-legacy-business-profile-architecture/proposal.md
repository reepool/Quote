## Why

Company-profile development has completed Phase 1 (`5,275 / 5,275 = 100.00%` automated 2025 A-share LLM workpaper delivery + derived SQLite read index), yet two full generations of code still coexist across `research/business_profile_*.py` (46 files / 46,215 lines) and `research/company_profile/*.py` (58 files / 81,396 lines)—accounting for **29.4% (127,611 lines)** of all production Python code. Although Phase 1 runtime paths no longer execute legacy rule engines, a handful of narrow infrastructure imports ("coupling bridges" across PDF/OCR, work repository, asset registration, gateway adapter, DCF context, and legacy read projections) keep 30+ obsolete `business_profile_*` modules and the 15,039-line `core_evidence_selection.py` monolith transitively reachable. Retiring the superseded generation now—directly implementing **`ARCH-17`** in `docs/development/system_architecture_refactoring_requirements.md`—removes ~65–70 obsolete files (~85,000–95,000 lines) and gives Phase 2 annual incremental updates a clean, minimal foundation without disrupting live reads, batch runs, or DCF valuation.

## What Changes

This change delivers a phased, AST-verified, zero-data-loss retirement of legacy company-profile and business-profile code across four independently verifiable vertical slices (Slice 0 through Slice 3):

- **Slice 0 (Golden Production Verification Baseline)**:
  - Establish a zero-network regression verification harness covering live Phase 1 `5,275/5,275` V3 JSON + `company_profile_read_index.sqlite3` sample reads, `batch_service.py` `dry_run=true`, `api/company_profile_routes.py`, `research/professional_dcf.py`, and top-level import checks for `api.app`, `scheduler.tasks`, and `data_manager`.
- **Slice 1 (Zero-Reachability Dead Code Removal — 23 source files / 24,434 lines + companion scripts/tests)**:
  - Remove package-init top-level re-exports of retired modules (`.stage5_adjudication`, `.stage5_service`) from `research/company_profile/__init__.py` before file deletion so package import never breaks.
  - Remove the lazy import shell for retired `business_profile_backfill_control` in `scheduler/tasks.py` while keeping explicit retired-entry refusal semantics.
  - Decouple 3 active test helper imports from `bounded_entry` / `resource_probe`.
  - Delete 10 zero-production-reachable `research/business_profile_*.py` files (5,256 lines) and 13 zero-production-reachable `research/company_profile/*.py` files (19,178 lines, including `shadow_batch*`, `shadow_evidence`, `stage5_adjudication/benchmark/service`, 4 experiment research slices, `resource_probe`, `bounded_entry`), plus their 12 obsolete CLI/benchmark scripts and pure-legacy unit tests.
- **Slice 2 (Cut All 5 Coupling Bridges via Minimal Shared Primitives)**:
  - Promote `research/business_profile_pdf_artifacts.py` (1,353 lines, zero dependency on other `business_profile_*` modules) to an explicitly named shared PDF/GPU-OCR asset module (with optional thin re-export during cutover).
  - Extract the narrow shared primitives actually used by Phase 1 (`BusinessProfileWorkRepository`, `ensure_business_profile_storage_ready`, `_run_thread_call`, `_stable_hash`, `get_business_profile_write_coordinator`, `StageBudget`, `WORK_STAGES`, `register_business_profile_shared_annual_report_asset`, `CommonGatewaySemanticProvider`, `report_logical_id`, `_logical_report_request_id`) into small, dependency-clean modules so Phase 1 stops importing `business_profile_async_production.py`, `business_profile_production_operations.py`, and `stage5_provider.py`.
  - Extract `CompanyProfileRuntimeRecordV3` (the authoritative V3 JSON deserialization schema) out of `runtime.py` and eliminate the empty `CoreEvidenceSelection` placeholder in `runtime.py`'s V9/Phase 1 path.
  - Decouple `data_manager.py:_resolve_business_profile_context` (used by `research/professional_dcf.py` and legacy `/business-profile` routes in `api/routes.py`) from `business_profile_governance.py` via a lightweight, zero-legacy-dependency context adapter/fallback while explicitly defining the deprecation/sunset window for legacy `/research/company/{instrument_id}/business-profile*` routes (live `research.db` has `0` rows in `company_profiles`, `company_business_profile_regimes`, and `company_business_profile_events`).
  - Decouple `research/company_profile/reads.py` from top-level imports of `stage4_restricted_read.py` and `commodity_exposure.py -> business_profile_product_catalog.py`.
- **Slice 3 (Batch Retirement of Legacy Generation & Retired Scheduler Shells)**:
  - Delete the remaining ~33 legacy `research/business_profile_*.py` modules (~35,000+ lines), `research/company_profile_sync.py`, `research/company_profile/core_evidence_selection.py` (15,039 lines), `stage5_provider.py` (5,195 lines), `stage5.py`, `stage5_bundle.py`, `m4_next_batch.py`, `stage4_restricted_read.py`, and superseded M4/Stage4/Stage5 orchestration helpers + pure-legacy tests once AST reachability from all production entry points hits `0`.
  - Remove all 7 retired task shells (`business_profile_daily_incremental`, `business_profile_backfill`, `business_profile_backfill_control`, `business_profile_semantic_repair`, `company_profile_shadow_sync`, `business_profile_structured_sync`, `business_profile_unit_rule_control`) from `scheduler/tasks.py`, `data_manager.py`, `research/__init__.py`, and `config/05_scheduler.json` (preserving explicit retired-job refusal notices where operator-facing commands exist).
  - Preserve **100% of production data assets untouched**: `data/research/company_profile_research_v1_20261123` (5,278 reviewed companies / 12,070 V3 JSONs / `company_profile_read_index.sqlite3`), official annual-report PDFs, and existing SQLite tables/rows in `data/research.db`.

## Capabilities

### New Capabilities

- `company-profile-dual-generation-retirement`: Defines the AST-verified, phased retirement contract (`ARCH-17`) for legacy `business_profile_*` and pre-Phase-1 `company_profile/` modules, covering package import safety, the 5 coupling-bridge decoupling boundaries, DCF and legacy API compatibility transitions, retired scheduler shell removal, production data immutability, and automated reachability/regression gates.

### Modified Capabilities

<!-- None: Phase 1 LLM-led delivery, indexed research reads, focused source review, and DCF financial calculation contracts remain behaviorally unchanged. -->

## Impact

- **Governance Mapping**: Directly implements **`ARCH-17`** (`docs/development/system_architecture_refactoring_requirements.md`, Stage 3 / Theme D) and follows `docs/development/project_development_governance.md` production invariants.
- **Affected Code**:
  - `research/business_profile_*.py` (45 legacy files retired; 1 PDF/OCR module promoted)
  - `research/company_profile/*.py` (converging from 58 files / 81K lines to ~18–22 lean Phase 1 authoritative modules)
  - `research/company_profile_sync.py`, `research/__init__.py`
  - `data_manager.py` (removes retired `run_business_profile_*` / `run_company_profile_shadow_sync` shells; decouples `_resolve_business_profile_context` for DCF)
  - `scheduler/tasks.py`, `config/05_scheduler.json` (removes 7 retired task shells)
  - `api/routes.py` (deprecation/lightweight adapter for `/business-profile*` routes; `api/company_profile_routes.py` unchanged)
  - `scripts/` (retires 12+ obsolete Stage5/benchmark/shadow scripts) and `tests/unit/test_research/` (retires pure-legacy test suites)
- **Single-Writer Lock Coordination**: Slice 2/3 touches `data_manager.py`, `scheduler/tasks.py`, and `api/routes.py`; per `system_architecture_refactoring_requirements.md` §6.1 invariant #8, coordinate so no conflicting active refactoring change mutates those exact sections concurrently.
- **Non-Goals**: Does not merge databases, drop SQLite tables/rows in `data/research.db`, mutate any Phase 1 V3 JSON or `company_profile_read_index.sqlite3`, alter DCF financial math, enable scheduled paid LLM runs, or implement Phase 2 incremental annual-report diffing (Phase 2 remains a separate change).
