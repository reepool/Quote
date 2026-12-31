## Why

When a new fiscal year's annual report is published, blanket re-extraction wastes LLM cost on stable companies (~65–75% of A-shares) and cannot distinguish organic new businesses from prior-year omissions (`prior_year_coverage_fill`), whereas blind JSON patching causes severe confirmation bias, zombie facts, and broken physical spans. Meanwhile, major restructurings/backdoor listings (`S3`) require clean-slate regime resets with explicit transition-year warnings, and non-standard audit opinions (`S5d`) must be extracted from annual report PDFs rather than missing financial-table columns.

Milestone 3 implements the end-to-end **Scenario S1/S2/S3 cross-year tiered update pipeline** (`Mode I1`, `Mode F1`, `Mode F2`, `BusinessRegime` transition-year guards, PDF-native audit opinion extraction, upward-only `I1 -> F1 -> F2` mid-run escalation) and the **independent decoupled cross-year semantic reconciler** (7-state lifecycle ledger, `unexplained_disappearance` full-PDF keyword sweep guard, `reconcile_only` backfill mode, and S4d staleness markers on `/diff`) per `docs/development/company_profile_annual_update_requirements.md` §3.2–§3.3, §4.2.3–§4.2.4, §5.1–§5.3, §5.5.2 (S5d), §6.1–§6.2, §8.2, §8.4, and §9.2.

## What Changes

- **PDF-Native Audit Opinion & BusinessRegime Metadata (`research/company_profile/audit_opinion.py`)**: Extract S5d audit opinions (`unqualified`, `unqualified_with_emphasis`, `unqualified_with_going_concern`, `qualified`, `adverse`, `disclaimer`, `unknown`) with boilerplate `"非标准审计报告的说明 □适用 ☑不适用"` negation guards, page/excerpt provenance, and `source_reliability_warning` / `audit_disclaimer_caution`; build typed `BusinessRegimeMetadata` (`regime_id`, `predecessor_regime_id`, `regime_transition_type`, `effective_date`, `knowledge_time`, `is_transition_year`, `transition_year_warning`, `comparison_basis`).
- **Cross-Year Tiered Update Strategy (`research/company_profile/cross_year_strategy.py`)**:
  - `Mode I1`: prior reading-scope navigation reuse (≥85% title match within char budget) + new-subsection scanner (auto-including expansion headings and auto-escalating restructuring/M&A headings), strictly number-free prior entity checklist + active prior open gaps + prior expected-plan re-evaluation hints, and diff-weighted focused v19 review sharding (100% source-checked, zero skipped facts);
  - `Mode F1`: structural-change section-selection emphasis + S2a–S2f semantic guidance (partial-period M&A consolidation, `same_control_restated`, `accounting_reclassification` gross-to-net recognition changes, divestiture loss-of-control dates);
  - `Mode F2`: clean-slate zero-prior-context enforcement (zero prior shell entities/gaps/plans) + transition-year dual-basis separation (statutory consolidated mix vs post-restructuring ongoing business mix) + new `BusinessRegime`;
  - Upward-only mid-run escalation evaluator (`I1 -> F1 -> F2`, never downgrading `F1`/`F2`).
- **Independent Cross-Year Semantic Reconciler & `unexplained_disappearance` Guard (`research/company_profile/cross_year_reconciler.py`)**:
  - Reconcile projected effective prior facts (including same-report enrichments, excluding `withheld`/`duplicate`/`source_only`) against current effective facts across the 7 lifecycle states (`carried_unchanged`, `updated_metrics_or_details`, `modified_scope_or_role`, `newly_introduced` with `organic_expansion` / `ma_acquisition` / `prior_year_coverage_fill` / `newly_observed_origin_unclear`, `explicitly_retired`, `regime_superseded`, `unexplained_disappearance`) via deterministic candidate pairing + optional compact structured LLM call;
  - Run 0-LLM full-PDF keyword sweep across ALL pages of the new annual report for every disappeared core fact, classifying `extraction_omission_detected` (emitting enrichment target & information gap), `merged_or_renamed`, or `unmentioned_in_new_report` (emitting `cross_period_disappearance_alerts` without fabricating retirement or continuity);
  - Persist decoupled `ProfileEvolutionRecord(evolution_kind="cross_year")` via `CompanyProfileResearchWriter.persist_evolution(...)` and add `update_strategy="reconcile_only"` (plus `incremental_only` / `full_only`) to batch orchestration (`manual_only=true`).
- **Evolution Ledger & Thin Pipeline Wiring**:
  - Extend `evolution.py` with backward-compatible optional cross-year fields (`cross_period_disappearance_alerts`, `omission_enrichment_targets`, `regime_transition_summary`, `non_comparable_reason` on items) and dynamic S4d `prior_baseline_revised_after_reconciliation` detection on `/diff`;
  - Wire thin hooks into `workpaper_llm.py`, `workpaper_review_runner.py`, `runtime.py`, `batch_candidates.py`, and `batch_runner.py` (all files ≤ 1,500 lines).

## Capabilities

### New Capabilities
- `company-profile-cross-year-updates`: Cross-year `Mode I1` / `Mode F1` / `Mode F2` navigation, prompt, and diff-weighted review strategies, PDF-native S5d audit opinion extraction, `BusinessRegime` transition-year dual-basis metadata, and upward-only `I1 -> F1 -> F2` mid-run escalation.
- `company-profile-cross-year-reconciliation`: Independent decoupled cross-year semantic reconciler (7-state lifecycle model with `prior_year_coverage_fill` and `accounting_reclassification` separation), 0-LLM `unexplained_disappearance` full-PDF sweep guard, and batch `reconcile_only` backfill execution.

### Modified Capabilities
- `company-profile-evolution-ledger`: Support `evolution_kind="cross_year"` records with `cross_period_disappearance_alerts`, `omission_enrichment_targets`, `regime_transition_summary`, and dynamic S4d `prior_baseline_revised_after_reconciliation` detection on `/diff` queries.

## Impact

- **New modules**: `research/company_profile/audit_opinion.py`, `research/company_profile/cross_year_strategy.py`, `research/company_profile/cross_year_reconciler.py`, and `tests/unit/test_research/test_company_profile_m3_cross_year_and_reconciler.py`.
- **Modified modules (thin wiring, all ≤ 1,500 lines)**: `research/company_profile/evolution.py`, `research/company_profile/workpaper_llm.py`, `research/company_profile/workpaper_review_runner.py`, `research/company_profile/runtime.py`, `research/company_profile/batch_candidates.py`, `research/company_profile/batch_runner.py`.
- **Zero impact on protected areas**: Zero edits to `data_manager.py`, `research/storage.py`, `scheduler/tasks.py`, `api/routes.py`, `main.py`, `api/app.py`, `api/middleware.py`, `scheduler/scheduler.py`, or `change_triage.py`; zero mutations to existing production V3 JSONs or production SQLite databases; `company_profile_annual_batch_sync` remains `manual_only=true`.
