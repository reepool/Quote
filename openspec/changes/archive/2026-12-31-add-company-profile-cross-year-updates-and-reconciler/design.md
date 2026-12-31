## Context

Phase 2 Milestone 1 (`ac146632`) delivered Read Index v2, strict PIT `as_of` views, five-dimensional `freshness_and_lifecycle` overlays, `/history`, and the 0-LLM `ChangeTriageEngine`. Milestone 2 (`3f733f33`) delivered Scenario S4 same-year revisions (`Mode R0`/`Mode R1`/S4b), immutable `company_profile_evolution.v1` persistence, and `/diff`.

Milestone 3 completes the core Phase 2 business loop for cross-year annual report updates (`S1`/`S2`/`S3`) and automated cross-period semantic reconciliation (`docs/development/company_profile_annual_update_requirements.md` §3.2–§3.3, §4.2.3–§4.2.4, §5.1–§5.3, §5.5.2, §6.1–§6.2, §8.2, §8.4, §9.2).

## Goals / Non-Goals

**Goals:**
- Implement `Mode I1` with deterministic navigation reuse + new-subsection guard, strictly number-free prior entity checklist + open-gap hints, and diff-weighted v19 sharded source review (never skipping source verification of any fact).
- Implement `Mode F1` structural-change reading emphasis (S2a–S2f, partial-period consolidation, `same_control_restated`, `accounting_reclassification`) and `Mode F2` strict clean-slate isolation (zero prior shell context) + `BusinessRegime` transition-year dual-basis separation.
- Extract S5d audit opinion directly from annual report PDF text (with CSRC checkbox negation guard) and attach it into `processing_identity["audit_opinion"]` so Read Index v2 and all four read endpoints surface `audit_opinion_type` and `source_reliability_warning` automatically.
- Enforce upward-only mid-run escalation (`I1 -> F1 -> F2`) on structural/restructuring triggers detected during navigation mapping, extraction, or reconciliation.
- Implement the independent decoupled cross-year semantic reconciler operating strictly on projected effective facts (base + same-report enrichments, excluding `withheld`/`duplicate`/`source_only`), distinguishing `organic_expansion` / `ma_acquisition` / `prior_year_coverage_fill`, running the 0-LLM full-PDF keyword sweep guard on every disappeared core fact, and supporting `update_strategy="reconcile_only"` zero-re-extraction backfill.
- Detect S4d `prior_baseline_revised_after_reconciliation` dynamically on `/diff` without mutating immutable evolution JSONs.

**Non-Goals:**
- Live paid LLM execution on the 103 dual-year corpus (Milestone 4 A/B blind evaluation).
- Multi-fiscal-year per-company serialized queue orchestration & full Telegram operations handbook (Milestone 5).
- Any edits to core monoliths/skeletons, `change_triage.py`, production V3 JSONs, or automatic scheduled LLM triggers.

## Decisions

### 1. Three Focused New Modules Keeping Every Existing Module ≤ 1,500 Lines
- **`research/company_profile/audit_opinion.py`** (~300L): PDF-native S5d audit opinion extractor (with `"非标准审计报告的说明 □适用 ☑不适用"` negation guard) + `BusinessRegimeMetadata` & transition-year detector.
- **`research/company_profile/cross_year_strategy.py`** (~700L): `Mode I1` navigation reuse & new-subsection scanner, number-free prior entity checklist builder, diff-weighted v19 shard partitioner, `Mode F1`/`F2` prompt overlays, and upward-only `I1 -> F1 -> F2` mid-run escalation evaluator.
- **`research/company_profile/cross_year_reconciler.py`** (~850L): Projected effective-fact loader, 0-LLM pre-alignment + optional compact structured LLM semantic reconciler (reusing `SemanticProvider`), 0-LLM full-PDF `unexplained_disappearance` keyword sweep guard, decoupled `ProfileEvolutionRecord(evolution_kind="cross_year")` emitter, and `reconcile_only` batch backfill runner.

### 2. Strict Number-Free `I1` & Zero-Prior-Context `F2` Prompt Hygiene
- `build_i1_prior_context(...)` strips ALL digits, percentages, currency amounts, prior prose, and prior review comments from `prior_entity_checklist` and asserts programmatically that no numeric tokens remain (preventing confirmation bias and zombie numbers).
- `build_cross_year_processing_context(mode="F2", ...)` rejects/omits ALL prior entities, prior gaps, and prior plans so shell-swap/restructuring rebuilds are 100% clean-slate.

### 3. Deterministic Navigation Reuse Inside `workpaper_llm.py`
- When `Mode I1` navigation reuse succeeds (`coverage >= 0.85`, within `max_section_characters` and `max_selected_total_characters`, and no restructuring/M&A escalation heading triggered), `run_workpaper` bypasses the `select_profile_sections` LLM call and records an auditable deterministic `WorkpaperModelCall` (`model="deterministic_navigation_reuse"`, `source_label="local:i1_navigation_reuse"`, `contract_status="accepted"`), preserving full `WorkpaperGenerationMetadata` validity for both offline and `real=True` runs.

### 4. Dynamic S4d Staleness Flag Without Mutating Immutable Evolution Files
- `load_profile_evolution_diff(...)` checks `read_index` for whether `(instrument_id, from_fiscal_year)` now has a newer reviewed `document_version != evo.from_document_version` (from an S4d retroactive revision) and sets `prior_baseline_revised_after_reconciliation=True` dynamically in the read payload while keeping `company_profile_evolution.v1/*.json` 100% immutable.

## Risks / Trade-offs

- **[Risk] `Mode I1` navigation reuse misses a newly added business subsection** → **Mitigation**: Scan every newly appearing heading in the new report's section tree; auto-append business/product/market expansion headings within budget, auto-escalate restructuring/M&A headings to `F1`/`F2`, and fall back to LLM section selection whenever title match coverage `< 0.85` or budget overflows.
- **[Risk] `unexplained_disappearance` falsely labels an extraction omission as business exit** → **Mitigation**: Always run a 0-LLM full-PDF sweep across ALL pages (including unread chapters) before classification: substantial hits in unread/missed text become `extraction_omission_detected` (emitting an enrichment target & information gap), confirmed renames become `merged_or_renamed`, and true silence becomes `unmentioned_in_new_report` (disappearance alert, never fabricated retirement).
- **[Risk] Boilerplate CSRC `"非标准审计报告的说明 □适用 ☑不适用"` triggers false non-standard audit warning** → **Mitigation**: Reuse same-line/clause negation guard so checked `不适用` / `无` clauses are ignored and only affirmative audit-opinion sentences from 重要提示 or 审计报告 are accepted.
