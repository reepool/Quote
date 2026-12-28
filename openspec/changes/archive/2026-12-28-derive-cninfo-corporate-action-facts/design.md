## Context

The existing CNInfo corporate-action resolver stores one canonical `effective_date`, a list of alternative dates, normalized economic terms, exact evidence quotes, and deterministic gates. The `600108.SH` share-reform sample exposed two remaining limitations:

- the model correctly found that `2006-06-14` was both the consideration-share listing date and the trading-resumption date, but evidence field tags did not preserve all date roles;
- the official PDF stated a bonus-share total, bonus ratio, and cash total from which the per-share cash amount is exactly reproducible, while the direct-quote gate only accepted a literal per-share/per-ten-share amount.

The analysis tables already store arbitrary versioned JSON, prompt/schema/parser versions, and review lineage, so this change can be additive without a database migration. Existing v1 analyses must remain queryable and reviewable.

## Goals / Non-Goals

**Goals:**

- represent every relevant official date as an evidence-bound fact and preserve multiple roles on the same date;
- select one factor-relevant canonical date role deterministically from validated date facts;
- let the model extract primitive official numeric facts without trusting model arithmetic;
- derive normalized economic terms through a small approved formula catalog using decimal arithmetic and explicit units/scopes;
- persist derivation inputs, formulas, outputs, tolerances, and evidence lineage in the analysis JSON;
- keep unsupported, underdetermined, cross-scope, or conflicting calculations in manual review;
- preserve v1 analysis review compatibility and existing raw/factor isolation.

**Non-Goals:**

- do not build a general symbolic algebra or arbitrary expression evaluator;
- do not enumerate announcement wording in deterministic code;
- do not automatically approve reviews or write production factors from LLM output;
- do not infer primitive facts from TDX, market prices, or other reference sources;
- do not rewrite existing analysis rows or raw CNInfo observations.

## Decisions

### 1. Advance the business response to schema v2 while retaining legacy validation

`cninfo_corporate_action_resolution.v2` keeps the existing canonical fields for downstream compatibility and adds:

- `date_facts`: date, semantic role, basis, and evidence IDs;
- `economic_primitives`: typed value, unit, beneficiary/base scope, and evidence IDs;
- evidence rows gain stable `evidence_id` values used by facts.

The model does not author trusted derivation results. The parser adds `economic_derivations` after deterministic calculation. Review code selects the appropriate schema/normalizer by the stored schema version so v1 rows remain reviewable.

Alternative considered: add optional fields to v1. Rejected because the new evidence contract changes validation semantics and needs an explicit version boundary.

### 2. Date facts are many-to-one; canonical date selection is deterministic

The model extracts every explicit date role independently. Multiple facts may share one date. Each fact must reference at least one valid exact quote containing both the date and the role phrase. The validator chooses the canonical role by event-type policy, preferring factor-relevant roles such as ex-date or resumption date while retaining all other date facts.

The canonical `effective_date`, `effective_date_type`, and `date_basis` are normalized from the selected fact. A model-selected primary role that conflicts with validated facts is replaced; a role without evidence cannot be selected.

### 3. Primitive extraction and calculation are separate responsibilities

The LLM extracts official primitives such as:

- cash total;
- eligible/base share count;
- bonus, capitalization, or rights share total;
- direct per-share or per-ten-share ratios;
- rights price;
- beneficiary/base scope.

Each primitive must be present in an exact evidence quote and have an approved unit. Program code normalizes `10k_CNY` to `CNY`, `10k_shares` to `shares`, and per-ten-share values to per-share values using `Decimal`.

### 4. Use a bounded formula catalog, not arbitrary model formulas

The first catalog supports:

1. direct ratio normalization;
2. `base_shares = distributed_share_total / distributed_share_ratio_per_share`;
3. `term_per_share = term_total / base_shares`;
4. the equivalent chained calculation using one distributed-share total/ratio pair and another total with the same beneficiary scope.

The validator discovers applicable formulas from primitives, recomputes outputs, and compares them with model economic terms. Every derivation records formula ID, input fact IDs, normalized inputs, output field/value/unit, tolerance, and evidence IDs. Multiple materially different results, missing scope, zero denominator, unsupported units, or insufficient inputs fail closed.

New formulas are added as named, tested catalog entries. This bounds financial behavior while allowing announcement language to remain an LLM concern.

### 5. Scope compatibility is mandatory

Totals and ratios may be combined only when their `beneficiary_scope` values match and are not `unknown`. For example, a cash total for circulating shareholders cannot be divided by total company shares. Direct ratios do not need a derived denominator but still preserve scope lineage.

The model may propose scope labels, but the quote must contain corresponding language such as circulating shareholders, all shareholders, or rights-eligible shareholders. Unproven scope remains manual review.

### 6. Existing gates consume deterministic facts

`date_in_evidence`, date-type compatibility, and resolved fields are evaluated against validated `date_facts`. `economic_terms_in_evidence` passes when each non-null term is either directly evidenced or reproduced by an approved derivation. Model confidence does not bypass these checks.

The normalized result retains canonical economic terms and adds derivation lineage. Review and factor overlays continue to consume canonical per-share terms, so downstream interfaces remain stable.

### 7. Candidate-only and review boundaries remain unchanged

Even an all-gates-passed v2 result becomes `validated_candidate / quick_review`. It does not automatically create resolved evidence or factors. Existing explicit review re-runs the stored schema-version validator against archived pages before writing reviewed overlays.

## Risks / Trade-offs

- [The model omits a primitive or evidence reference] -> Keep the event in manual review; do not infer missing primitives from reference sources.
- [A total and ratio describe different shareholder groups] -> Require matching proven scope before applying a formula.
- [PDF extraction splits digits or units] -> Use bounded OCR-spacing normalization and exact quote hashes; ambiguous values remain manual.
- [Multiple formulas produce different outputs] -> Record a deterministic conflict and reject automatic validation.
- [Schema v2 increases response size] -> Keep evidence references compact and page selection bounded; cost optimization is secondary to correctness.
- [Legacy v1 review breaks] -> Dispatch validation by stored schema version and retain v1 tests.

## Migration Plan

1. Deploy v2 schema, prompt/parser versions, legacy v1 schema dispatch, and deterministic fact helpers without changing scheduler defaults.
2. Run unit tests for multi-role dates, direct ratios, chained total/ratio derivation, scope mismatch, conflicting derivations, and legacy review.
3. Restart the application and re-run `600108.SH`; expect validated date facts for record/listing/resumption and a reproducible cash derivation.
4. Inspect the persisted analysis and review queue before resolving any event.
5. Expand to a bounded sample of ordinary dividends,送转, rights issues, and share reforms; unsupported formulas remain manual.
6. Rollback by restoring the v1 profile/parser. Existing v2 analysis rows remain audit history and are ignored by older review code rather than rewriting raw data.

## Open Questions

- Which additional beneficiary scopes are required after the first bounded sample beyond all shareholders, circulating shareholders, and rights-eligible shareholders?
- Which split/reverse-split or restructuring formulas should enter the catalog after empirical review of unsupported events?
