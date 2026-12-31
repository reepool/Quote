# company-profile-cross-year-updates Specification

## Purpose
TBD - created by archiving change add-company-profile-cross-year-updates-and-reconciler. Update Purpose after archive.
## Requirements
### Requirement: Mode I1 baseline-aware routine cross-year refresh with navigation reuse and diff-weighted review
The system SHALL support `Mode I1` (`research/company_profile/cross_year_strategy.py` wired into `workpaper_llm.py` and `workpaper_review_runner.py`) for routine cross-year updates (`Tier 1`), reusing verified prior reading-scope navigation when title coverage is `>= 85%` within character budgets, scanning all newly appearing headings, injecting strictly number-free prior entity checklists and prior open-gap hints, and partitioning focused v19 source review into diff-weighted shards while verifying 100% of facts against the new report's physical evidence.

#### Scenario: Mode I1 reuses prior navigation and appends new business subsections while saving section-selection LLM call
- **WHEN** `Mode I1` runs on a new annual report whose section heading tree matches `>= 85%` of prior `reading_scope.sections` within `max_section_characters` and `max_selected_total_characters` and contains a newly added business subsection (e.g., "人工智能业务进展") without restructuring/M&A escalation markers
- **THEN** `plan_i1_navigation_reuse(...)` accepts navigation reuse, appends the newly added business subsection within budget, bypasses the `select_profile_sections` LLM call while recording an auditable deterministic selection call (`source_label="local:i1_navigation_reuse"`), and produces a schema-valid workpaper anchored 100% to the new report's physical pages

#### Scenario: Mode I1 strips all prior numbers, prose, and review comments from prompt context
- **WHEN** `build_i1_prior_context(...)` builds the prior-year checklist for `Mode I1`
- **THEN** `prior_entity_checklist` contains ONLY pure business/product/service entity names with zero digits, percentages, monetary amounts, prior prose sentences, or prior review remarks, alongside concise `prior_open_gaps` and `prior_pending_plans` re-evaluation cues

#### Scenario: Mode I1 falls back to LLM section selection when heading coverage drops below 85% or escalates on new M&A/restructuring headings
- **WHEN** a new annual report's heading tree matches `< 85%` of prior sections or overflows character budget
- **THEN** `plan_i1_navigation_reuse(...)` returns `reuse_accepted=False` so `run_workpaper` runs normal LLM section selection; and when a newly appearing non-negated heading announces major restructuring or M&A/divestiture, `Mode I1` escalates upward pre-extraction to `Mode F2` or `Mode F1`

#### Scenario: Mode I1 diff-weighted focused review verifies every fact with tighter sharding for numeric/changed/risk facts
- **WHEN** `Mode I1` executes v19 `WORKPAPER_FOCUSED_REVIEW_POLICY` source review
- **THEN** `partition_facts_diff_weighted(...)` assigns all numeric, changed, `material_changes`/`operating_drivers`, and high-risk-qualifier facts to tight shards (`default_shard_size`) and groups stable purely qualitative facts into wider shards (`2 * default_shard_size`), verifying 100% of facts against the new report with zero facts skipped

### Requirement: Mode F1 structural-change reading and Mode F2 clean-slate BusinessRegime reset
The system SHALL support `Mode F1` (structural business changes S2a–S2f) and `Mode F2` (major restructuring/backdoor regime reset S3 and clean initial builds) with strict zero-prior-context enforcement for `Mode F2`, transition-year dual-basis separation, and typed `BusinessRegimeMetadata`.

#### Scenario: Mode F1 injects structural-change section emphasis and accounting-reclassification instructions
- **WHEN** `Mode F1` prepares selection and extraction strategy for a `Tier 2` structural change
- **THEN** selection instructions prioritize business changes, M&A/divestiture, consolidation-scope changes, segment notes, and discontinued operations, and extraction instructions enforce partial-period consolidation start dates, `same_control_restated`, and `accounting_reclassification` (e.g., gross-to-net revenue recognition) qualifiers

#### Scenario: Mode F2 enforces zero prior shell context and mints a transition-year BusinessRegime on restructuring
- **WHEN** `Mode F2` prepares execution for a `Tier 3` restructuring/backdoor stock with mid-year closing in the target fiscal year
- **THEN** `build_cross_year_processing_context(mode="F2", ...)` strips ALL prior entity checklists, prior gaps, and prior plans (empty prior context), injects transition-year dual-basis instructions separating statutory consolidated mix from post-restructuring ongoing business mix, and `build_regime_metadata(...)` mints a new `regime_id` linked via `predecessor_regime_id` with `is_transition_year=True`, `effective_date`, `comparison_basis`, and `transition_year_warning`

### Requirement: PDF-native S5d audit opinion extraction with CSRC checkbox negation guard
The system SHALL extract audit opinion metadata directly from annual report PDF text (`research/company_profile/audit_opinion.py`) with a negation guard for boilerplate `"非标准审计报告的说明 □适用 ☑不适用"` clauses, and attach it into `processing_identity["audit_opinion"]` so Read Index v2 and all profile read endpoints surface `audit_opinion_type` and `source_reliability_warning`.

#### Scenario: Non-standard and standard audit opinions are classified accurately from PDF text
- **WHEN** `extract_audit_opinion_from_pages(pages)` inspects annual report pages containing: (a) "无法表示意见", (b) "否定意见", (c) "保留意见" (excluding "无保留意见"), (d) "无保留意见" + "与持续经营相关的重大不确定性", (e) "带强调事项段的无保留意见", (f) "标准无保留意见", or (g) "非标准审计报告的说明 □适用 ☑不适用" alongside "标准无保留意见"
- **THEN** it classifies them accurately as `disclaimer` (with `source_reliability_warning=True`, `audit_disclaimer_caution=True`), `adverse`, `qualified`, `unqualified_with_going_concern`, `unqualified_with_emphasis`, `unqualified`, and `unqualified` (negated boilerplate ignored), recording exact `evidence_page` and `excerpt`

### Requirement: Upward-only mid-run escalation (`I1 -> F1 -> F2`)
The system SHALL enforce upward-only escalation (`evaluate_mid_run_escalation`) whenever `Mode I1` detects newly introduced core business segments, `> 30%` core product churn, primary revenue category replacement, or core business disappearance linked to restructuring/divestiture cues, and MUST never downgrade a `Mode F1` or `Mode F2` run to `Mode I1`.

#### Scenario: Mode I1 escalates upward on hidden structural or regime shift while F1/F2 never downgrade
- **WHEN** an `I1` run's post-extraction/reconciliation check detects a newly introduced core segment, primary category swap, or `> 30%` product churn
- **THEN** `evaluate_mid_run_escalation(...)` returns `escalated=True` targeting `F1` (or `F2` on regime reset cues) with explicit reasons; and calling the evaluator on an `F1` or `F2` run with calm signals NEVER downgrades its mode

