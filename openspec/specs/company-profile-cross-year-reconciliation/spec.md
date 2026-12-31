# company-profile-cross-year-reconciliation Specification

## Purpose
TBD - created by archiving change add-company-profile-cross-year-updates-and-reconciler. Update Purpose after archive.
## Requirements
### Requirement: Independent decoupled cross-year semantic reconciler with 7-state lifecycle classification
The system SHALL provide an independent cross-year semantic reconciler (`research/company_profile/cross_year_reconciler.py`) that compares projected effective prior-year facts (consolidated base + same-report enrichments, excluding `withheld`, `duplicate`, and `source_only` records) against current-year effective facts via deterministic pre-alignment plus optional compact structured LLM verification, classifying every item across the 7 lifecycle states (`carried_unchanged`, `updated_metrics_or_details`, `modified_scope_or_role`, `newly_introduced`, `explicitly_retired`, `regime_superseded`, `unexplained_disappearance`).

#### Scenario: Reconciler separates prior_year_coverage_fill from genuine organic or M&A expansion and flags non-comparable accounting reclassifications
- **WHEN** reconciling FY2024 vs FY2025 projected effective facts where: (a) a newly appearing FY2025 fact includes a non-zero prior-year comparative figure (`上年同期`), (b) another newly appearing fact explicitly states report-period M&A consolidation (`非同一控制下企业合并`/`纳入合并范围`), (c) another states report-period R&D commercialization (`新研发`/`量产`), and (d) an updated revenue metric discloses gross-to-net policy change (`净额法`/`总额法`)
- **THEN** the reconciler assigns subtypes `prior_year_coverage_fill` (incrementing `prior_year_coverage_fill_count` without inflating organic/M&A expansion counts), `ma_acquisition`, `organic_expansion`, and marks the policy-changed metric `comparable=False` with `non_comparable_reason="accounting_reclassification"`

#### Scenario: Regime reset classifies prior shell structural facts as regime_superseded without false disappearance alerts
- **WHEN** reconciling a `Mode F2` `tier_3_regime_reset` company whose core business switched via restructuring or backdoor listing
- **THEN** prior shell structural facts are classified as `regime_superseded` (incrementing `regime_superseded_count`), NOT `unexplained_disappearance`, and `regime_transition_summary` captures the old-to-new regime handoff

### Requirement: 0-LLM `unexplained_disappearance` full-PDF keyword sweep guard
The system SHALL run a deterministic 0-LLM full-PDF sweep (`run_unexplained_disappearance_guard`) across ALL pages of the new annual report PDF (including unread sections) for every prior core fact (`business_structure`, `products_services`, `revenue_model`, or major `scale_and_mix` segment) that lacks a match in current facts and lacks an explicit retirement disclosure.

#### Scenario: Full-PDF sweep distinguishes extraction omissions from renames and true silence
- **WHEN** a prior core business/product fact disappears from current extracted facts and the full-PDF sweep inspects all pages of the new annual report
- **THEN**:
  - if substantive mentions exist in the new PDF outside/missed by extraction, the item is marked `extraction_omission_detected` (incrementing `omission_detected_count`), recording hit pages/excerpts and emitting a structured `omission_enrichment_target` (reason `prior_core_business_present_in_source_but_omitted`);
  - if confirmed merged/renamed into an existing current category, it is marked `merged_or_renamed` (incrementing `merged_or_renamed_count`);
  - if zero substantive hits exist across the entire new PDF, it is excluded from current effective facts, NOT fabricated as discontinued/divested, and emitted in `cross_period_disappearance_alerts` (`unmentioned_in_new_report`, incrementing `unmentioned_disappearance_count`)

### Requirement: Batch `reconcile_only` zero-re-extraction backfill and cross-year strategy options
The system SHALL support `update_strategy="reconcile_only"` (plus `"incremental_only"` and `"full_only"`) in `run_company_profile_annual_batch` (`batch_candidates.py` / `batch_runner.py` / `cross_year_reconciler.py`) to compute and persist missing or S4d-stale `cross_year` `ProfileEvolutionRecord` ledgers without re-extracting any V3 profile snapshot, keeping `manual_only=true`.

#### Scenario: Batch `reconcile_only` backfills cross-year evolution ledgers idempotently with zero snapshot re-extraction
- **WHEN** `run_company_profile_annual_batch(fiscal_year=2025, update_strategy="reconcile_only", dry_run=False)` runs on an output root containing companies with reviewed FY2024 and FY2025 V3 profiles missing a `cross_year` evolution ledger (or whose FY2024 baseline was retroactively revised)
- **THEN** the batch creates and persists their `company_profile_evolution.v1` (`evolution_kind="cross_year"`) records via `CompanyProfileResearchWriter.persist_evolution(...)`, leaves all V3 profile JSONs untouched, skips already-reconciled pairs idempotently on repeat runs, and reports structured `reconciliation_summary` counts

