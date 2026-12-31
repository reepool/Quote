# company-profile-evolution-ledger Specification

## Purpose
TBD - created by archiving change add-company-profile-s4-revisions-and-evolution. Update Purpose after archive.
## Requirements
### Requirement: Immutable decoupled `company_profile_evolution.v1` ledger and unique writer persistence
The system SHALL define a strict `ProfileEvolutionRecord` schema (`schema_version="company_profile_evolution.v1"`, `research/company_profile/evolution.py`) persisted atomically in `output_root/company_profile_evolution.v1/<evolution_id>.json` exclusively through `CompanyProfileResearchWriter.persist_evolution(...)`, decoupled from V3 snapshot persistence so an evolution write failure never rolls back or deletes an already-published V3 profile snapshot.

#### Scenario: Same-year revision emits idempotent evolution record with 7-state summary and fact items
- **WHEN** a same-year revision completes via `Mode R0`, `Mode R1`, or `Mode F1`
- **THEN** `build_same_year_revision_evolution(...)` builds a deterministic `ProfileEvolutionRecord` (`evolution_kind="same_year_revision"`) containing `from_work_id`, `to_work_id`, `from_document_version`, `to_document_version`, `from_workpaper_sha256`, `to_workpaper_sha256`, `reconciliation_policy_version`, `summary` counts across the 7 lifecycle states, fact-level `items`, `revision_diff_scope`, `companion_notices_absorbed`, and `skipped_intermediate_versions`, and `CompanyProfileResearchWriter.persist_evolution(...)` writes it atomically and idempotently while write-through updating the `evolution_files` index table

#### Scenario: Evolution persistence failure never rolls back a published V3 snapshot
- **WHEN** `CompanyProfileResearchWriter.persist(v3_record)` succeeds and subsequent `persist_evolution(evo_record)` raises a storage or runtime error
- **THEN** the published V3 JSON remains intact and immediately readable, and the revision execution result records `reconciliation_status="failed_pending_retry"` with diagnostic error details

### Requirement: Read-only `/diff` evolution query API and service method
The system SHALL expose `CompanyProfileReadService.research_profile_diff(...)` and `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` (0 LLM, strictly read-only) returning the matching `ProfileEvolutionRecord` by `(from_fiscal_year, to_fiscal_year)`, `(from_work_id, to_work_id)`, or default latest evolution pair, with indexed O(1) lookup and direct-scan fallback.

#### Scenario: Default and targeted `/diff` queries return exact evolution ledger with 0 LLM calls
- **WHEN** a client calls `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` (with no pair params, or with `from_fiscal_year` + `to_fiscal_year`, or with `from_work_id` + `to_work_id`)
- **THEN** the API resolves the matching `company_profile_evolution.v1` record from the read index (or direct-scan fallback on read-only storage), returns HTTP 200 with full `summary`, `items`, lineage IDs, and `research_only=True` (or HTTP 404 when no matching evolution record exists, and HTTP 422 on malformed query parameter combinations), executing zero LLM calls and writing to zero databases

