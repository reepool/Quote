## Context

The first CNInfo corporate-action LLM pilot now completes reliably, archives official PDF evidence, validates exact quotes, and keeps results candidate-only. A representative `600108.SH` share-reform event completed in 87.8 seconds with 6,332 input tokens and 6,819 reported output tokens despite a 4,096 `max_tokens` request. Its result entered `manual_required` because six gates failed, including unit and event compatibility checks that are at least partly machine-correctable.

The current review storage is additive and auditable, but the operational path is incomplete: the analysis query exposes raw results, the review write only permits `validated_candidate`, there is no enriched queue or bounded batch action, and all gate failures are presented as equivalent manual work. The change must preserve official-evidence requirements, source isolation, candidate-only behavior, and production-factor non-impact.

## Goals / Non-Goals

**Goals:**

- enforce the provider-appropriate output token parameter and diagnose usage overruns;
- reduce avoidable token usage and false `manual_required` results through a tighter schema and deterministic normalization;
- classify unresolved analyses into machine rework, quick review, and deep review;
- expose compact review cards that avoid opening full PDFs for ordinary cases;
- allow reviewers to correct a candidate under the same exact-evidence gates;
- support bounded, item-isolated batch decisions for quick-review records;
- retain complete analysis, correction, decision, and resolved-evidence lineage.

**Non-Goals:**

- no automatic approval of unsupported dates, OCR-poor evidence, cancellations, corrections, or same-semantic-date conflicts;
- no direct edits to raw CNInfo observations;
- no production factor source switch;
- no general-purpose annotation platform or heavy frontend in this change;
- no model-specific business logic in the common LLM gateway.

## Decisions

### 1. Make the provider token field explicit

`LlmProfile` gains `max_output_tokens_field`, restricted to `max_tokens` and `max_completion_tokens`, with `max_tokens` as the backward-compatible default. `LlmClient` emits only the configured field. The `semantic_extraction` profile uses `max_completion_tokens` for the current Grok-compatible service.

When provider usage reports output tokens above the requested budget, the response remains usable but carries `provider_output_budget_exceeded`; logs record requested and observed counts. Failing the response after generation would waste the completed result without recovering cost, so overrun is an operational warning and rollout gate rather than a parse failure.

Alternative considered: send both token fields. Rejected because many OpenAI-compatible services reject unknown or mutually exclusive parameters.

### 2. Constrain the business schema before adding more model calls

The CNInfo schema uses enums for canonical units and currencies, bounded evidence/conflict/alternative arrays, typed alternative dates, and maximum string lengths. The prompt asks for one primary effective date and treats record, payment, arrival, listing, and resumption dates as typed related dates rather than automatic conflicts.

Schema validation and one bounded repair remain in the common gateway. A malformed unit should be repaired by the model or fail as a structured-output problem, not become a human review item.

### 3. Normalize safe aliases but keep evidence gates hard

Before business gates, a deterministic normalizer maps safe unit/currency aliases and event aliases to canonical values. It may normalize representation but may not invent a date, number, quote, page, or event relationship.

`mixed_distribution` is compatible with `share_reform` when the official evidence and candidate metadata identify a share-reform implementation. Alternative dates of different semantic types no longer fail `no_conflict`; only explicit conflicts or multiple different dates competing for the same effective semantic role do.

`date_in_evidence`, exact quote/page/hash, context completeness, uncertain/cancelled language, and same-role date conflict remain hard gates.

### 4. Derive a review tier and gate signature

Each analysis receives a deterministic `review_tier`, `gate_signature`, and `review_reasons`:

- `machine_rework`: only schema, canonical unit, alias, or compatible event/date-type mapping problems remain;
- `quick_review`: official exact evidence is complete, there is one supported primary date, and the remaining decision is policy-sensitive or requires reviewer confirmation;
- `deep_review`: date is absent from the quote, evidence is missing/low quality/truncated, the announcement is corrected/cancelled/ambiguous, or dates conflict within the same semantic role.

Machine-rework rows are excluded from the human queue by default and can be re-analyzed after parser/prompt changes. This prevents technical debt from becoming reviewer workload.

### 5. Build review cards from existing additive storage

No new mandatory table is required. The queue service joins the latest LLM analysis with the CNInfo observation, candidate announcement metadata, artifact/page lineage, and existing reviews. It returns a compact card containing source terms, proposed terms/date/type, failed gates, review tier, exact quotes, page/hash, announcement URL, usage, model/version, and prior decision status.

The queue API supports pagination and filters for instrument, validation status, review tier, gate name/signature, source profile, action/event type, and reviewed/unreviewed state. Sorting defaults to quick review first, then oldest candidate.

### 6. Allow evidence-bound reviewer corrections

The existing review endpoint accepts an optional `corrected_result`. For a resolved decision on `manual_required`, the service merges only explicitly allowed fields into a copy of the stored result, validates the corrected object against the business schema, reloads archived official pages, and reruns all deterministic gates. Resolution is allowed only when the corrected result becomes a fully validated candidate and the selected date appears in the selected exact quote.

The correction, pre/post gate results, reviewer, notes, analysis ID, evidence identity, and versions are stored in `review_payload_json`. The raw observation and original model analysis remain unchanged.

### 7. Batch review is bounded and item-isolated

`POST /corporate-actions/resolution-reviews/batch` accepts at most 100 actions. Each item uses the same single-review validator and transaction boundary, returning success or a classified error. Bulk resolved actions are allowed only for `quick_review`; `deep_review` must be submitted individually. There is no “approve all by filter” operation.

This design supports fast keyboard- or UI-driven review without weakening evidence checks. A future frontend can consume review cards and batch actions without changing the business contract.

### 8. Measure scale before enabling full history

Scheduler and API reports aggregate tier counts, top gate signatures, input/output tokens, latency percentiles where available, provider-budget overruns, reviewed counts, and item failures. Historical write runs remain serial by profile and resumable. Automatic incremental execution stays disabled until holdout accuracy and cost gates pass.

## Risks / Trade-offs

- [The provider ignores `max_completion_tokens`] → log the overrun, stop full-history rollout, and validate the provider contract with a bounded live sample before continuing.
- [A tighter token cap truncates JSON] → classify as schema/parse machine rework; do not send it to human review or resolve it.
- [Alias normalization hides a semantic difference] → restrict normalization to enumerated representation aliases and require exact numeric/date evidence afterward.
- [Batch review causes accidental mass approval] → cap at 100, validate each item independently, prohibit filter-wide approval, and disallow deep-review bulk resolution.
- [Manual correction bypasses model gates] → corrected results rerun the same schema and evidence gates; only review lineage changes, never raw observations.
- [Queue joins become expensive] → paginate, select latest analysis IDs first, and avoid returning full page text beyond cited snippets.

## Migration Plan

1. Add the provider token-field configuration and offline gateway tests; keep existing defaults backward compatible.
2. Tighten the CNInfo schema, add normalization/tier tests, and replay frozen fake responses including `600108.SH`.
3. Add review-card query and filters using existing tables; deploy read-only first.
4. Extend corrected single review and add bounded batch review with negative tests.
5. Run a small write pilot so analysis and page lineage are queryable; inspect budget warnings and tier distribution.
6. Process a stratified holdout, measure reviewer time and correction accuracy, then decide whether to start historical batches.
7. Rollback by disabling the task/profile and corrected/batch endpoints; existing additive analysis and review lineage remains auditable.

## Open Questions

- Whether the current provider counts hidden reasoning tokens inside `output_tokens`; the new warning and live contract sample will establish this without exposing model internals.
- Whether a dedicated review frontend is needed after the API workflow is exercised; this change keeps the API contract ready but does not introduce a new UI stack.
