# company-profile-evolution-ledger Specification

## Purpose
TBD - created by archiving change add-company-profile-s4-revisions-and-evolution. Update Purpose after archive.
## Requirements
### Requirement: Immutable decoupled `company_profile_evolution.v1` ledger and unique writer persistence
The system SHALL define a strict `ProfileEvolutionRecord` schema (`schema_version="company_profile_evolution.v1"`, `research/company_profile/evolution.py`) persisted atomically in `output_root/company_profile_evolution.v1/<evolution_id>.json` exclusively through `CompanyProfileResearchWriter.persist_evolution(...)`, supporting both `evolution_kind="same_year_revision"` and `evolution_kind="cross_year"` (with optional `cross_period_disappearance_alerts`, `omission_enrichment_targets`, `regime_transition_summary`, and item-level `non_comparable_reason`), decoupled from V3 snapshot persistence so an evolution write failure never rolls back or deletes an already-published V3 profile snapshot.

#### Scenario: Same-year revision or cross-year update emits idempotent evolution record with 7-state summary and fact items
- **WHEN** a same-year revision completes via `Mode R0`, `Mode R1`, or `Mode F1`, OR a cross-year update/backfill reconciles consecutive fiscal years (`Mode I1`, `Mode F1`, `Mode F2`, or `reconcile_only`)
- **THEN** the system builds a deterministic `ProfileEvolutionRecord` containing `from_work_id`, `to_work_id`, `from_document_version`, `to_document_version`, `from_workpaper_sha256`, `to_workpaper_sha256`, `reconciliation_policy_version`, `effective_date`, `summary` counts across the 7 lifecycle states, fact-level `items` (including `subtype`, `comparable`, `non_comparable_reason`, and `full_pdf_check_result`), optional `cross_period_disappearance_alerts`, `omission_enrichment_targets`, and `regime_transition_summary`, and `CompanyProfileResearchWriter.persist_evolution(...)` writes it atomically and idempotently while write-through updating the `evolution_files` index table

#### Scenario: Evolution persistence failure never rolls back a published V3 snapshot
- **WHEN** `CompanyProfileResearchWriter.persist(v3_record)` succeeds and subsequent `persist_evolution(evo_record)` raises a storage or runtime error
- **THEN** the published V3 JSON remains intact and immediately readable, and the execution result records `reconciliation_status="failed_pending_retry"` with diagnostic error details

### Requirement: Read-only `/diff` evolution query API and service method
The system SHALL expose `CompanyProfileReadService.research_profile_diff(...)` and `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` (0 LLM, strictly read-only) returning the matching `ProfileEvolutionRecord` by `(from_fiscal_year, to_fiscal_year)`, `(from_work_id, to_work_id)`, or default latest evolution pair, with indexed O(1) lookup, direct-scan fallback, and dynamic S4d `prior_baseline_revised_after_reconciliation` detection.

#### Scenario: Default and targeted `/diff` queries return exact evolution ledger and flag S4d prior-baseline revisions
- **WHEN** a client calls `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` (with no pair params, or with `from_fiscal_year` + `to_fiscal_year`, or with `from_work_id` + `to_work_id`)
- **THEN** the API resolves the matching `company_profile_evolution.v1` record from the read index (or direct-scan fallback on read-only storage), dynamically sets `prior_baseline_revised_after_reconciliation=True` whenever a `cross_year` record's `from_fiscal_year` has since received a newer reviewed `document_version != from_document_version` (without mutating the immutable evolution JSON), and returns HTTP 200 with full `summary`, `items`, `cross_period_disappearance_alerts`, lineage IDs, and `research_only=True` (or HTTP 404 when absent / HTTP 422 on invalid query params), executing zero LLM calls and writing to zero databases

