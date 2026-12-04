# company-profile-output-budget-and-format Specification

## Purpose
TBD - created by archiving change harden-company-profile-output-budget-and-format. Update Purpose after archive.
## Requirements
### Requirement: Company-profile workflow SHALL expand output, review, timeout, and company token budgets by 5x-10x without degrading reasoning depth
Company-profile workpaper extraction, review, repair, verification, and task entry (`workpaper_llm.py`, `workpaper_review.py`, `task_entry.py`, `http_tasks.py`, `stage5_provider.py`, `reading_budget.py`) MUST prioritize complete, high-quality semantic output and MUST NOT lower `reasoning_effort` or enable `disable_thinking` to avoid truncation.

Under the new versioned processing identity, the system SHALL:
1. Scale extraction `max_output_tokens` from the legacy `12,000` baseline by **5x–10x** according to selected source-text length (for example, `60,000` for standard packets and `120,000` for long-text packets exceeding `40,000` characters), delegating final upstream-safe clamping to the selected profile's `max_output_tokens_cap`.
2. Scale review, targeted repair, and final verification `max_output_tokens` (removing the hard-coded `16,384` / `12,000` ceilings in `task_entry.py` and `workpaper_review.py`) to versioned expanded budgets (`60,000–120,000`, clamped by each review/repair profile's `max_output_tokens_cap`) so dense reports do not truncate downstream after extraction succeeds.
3. Require that every enabled concrete profile resolved for `shared_semantic` and `workpaper_review` under the new 5x–10x high-output processing identity declares an explicit verified `max_output_tokens_cap > 0` (failing closed at admission/preflight if missing, so expanded `60,000–120,000` caller budgets cannot leak unclamped to an upstream with a lower API ceiling and trigger non-retryable HTTP 400 errors).
4. Raise the per-company task token budget validation ceiling in `task_entry.py` from `3,000,000` to at least `15,000,000` (supporting `5,000,000–10,000,000` per-company token budgets) and align `logical_request_timeout_seconds`, `max_elapsed_seconds`, `seconds`, `physical_requests`, and `priced_cost_cny` bounds across `workpaper_llm.py`, `task_entry.py`, and `http_tasks.py` so high-output reasoning calls and recoveries are not prematurely aborted by legacy `620s` / `1800s` timeouts.
5. Preserve legacy processing identities, historical task plans, and previously frozen failure/acceptance receipts unchanged.

#### Scenario: Long-text report packet requests expanded 5x-10x extraction and review output budgets
- **WHEN** an extraction and source-review run executes under the new versioned processing identity for a long annual-report packet (`source_text` length `> 40,000` characters)
- **THEN** `workpaper_llm.py` and `workpaper_review.py` request expanded `max_output_tokens` in the `60,000–120,000` range (clamped only by the selected concrete profile's verified `max_output_tokens_cap`)
- **AND** `reasoning_effort` remains at the profile's configured high-quality level (`high` / `xhigh`)
- **AND** `logical_request_timeout_seconds` provides sufficient window for the configured attempt timeout plus bounded recovery

#### Scenario: Task plan accepts 5x-10x per-company token and extended timeout budgets
- **WHEN** an authorized company-profile task plan specifies a per-company token budget of `5,000,000` or `10,000,000` tokens and extended logical/elapsed timeouts
- **THEN** `task_entry.py` and `http_tasks.py` validate and apply those budgets to `LlmRunBudget` without rejecting them at legacy `3,000,000` token or `1,800s` elapsed ceilings

#### Scenario: High-output identity fails closed if target review or extraction profile lacks explicit max_output_tokens_cap
- **WHEN** a run under the new 5x–10x high-output processing identity resolves an enabled `shared_semantic` or `workpaper_review` concrete profile whose `max_output_tokens_cap` is `0` (unset)
- **THEN** preflight/admission fails closed with a configuration error before sending a `60,000–120,000` wire request that could trigger HTTP 400

#### Scenario: Legacy processing identity keeps original baseline behavior
- **WHEN** a caller or replay invokes a legacy processing identity without the new budget/format contract flag
- **THEN** its original `workpaper_max_output_tokens`, `review_max_output_tokens`, `logical_request_timeout_seconds`, prompt text, and hash lineage remain unchanged

### Requirement: Workpaper extraction prompts SHALL enforce minified JSON, safe default omission, and core-first metric density
Under the new versioned extraction prompt/processing identity, extraction instructions SHALL explicitly require:
1. **Single-line minified JSON**: No pretty-print indentation spaces, no formatting newlines, and no extra whitespace outside string literals.
2. **Omission of null, empty, and default optional fields**: Omit optional keys whose value is `null`, `[]`, or equal to the schema default (such as `currency: null`, `comparison_basis: null`, `uncertainty_reason: null`, `qualifier: "exact"`, empty `facts: []`, empty `narrative_facts: []`, empty `metrics: []`, or empty `limitations: []`).
3. **Local normalizer default-omission safety**: All local normalization and consumption paths in `workpaper.py`, `stage5_provider.py`, and `workpaper_metric_format.py` MUST safely populate schema defaults whenever any of those optional keys are omitted (preventing 6.GP-style missing-default rejections or `KeyError`).
4. **Core-first metric discipline**: Prioritize substantive business structure, products/services, earning mechanisms, total company revenue, primary segment/product/region mixes, and material YoY changes; avoid expanding full auxiliary balance-sheet schedules, minor subsidiaries, or secondary breakdown tables into dozens of granular `metric` objects, recording omitted detail tables honestly in `limitations` for optional on-demand enrichment.

Local strict JSON parsing, source-literal binding, single-metric `raw`/`null` preservation, and independent source-review standards MUST remain completely unchanged.

#### Scenario: Minified JSON omitting all default and empty fields passes full local validation and normalization
- **WHEN** the model returns single-line minified JSON omitting `facts`, `narrative_facts`, `currency`, `comparison_basis`, `uncertainty_reason`, `qualifier="exact"`, empty `metrics`, and empty `limitations`
- **THEN** local `WorkpaperDraftResponse` validation, `normalize_workpaper_draft`, and metric-format preservation populate exact canonical defaults and pass source-binding checks identically to verbose JSON without `KeyError` or spurious rejection

#### Scenario: Core-first metric discipline does not relax source or accuracy checks
- **WHEN** an extraction under the new prompt identity omits secondary auxiliary table rows and records the omitted scope in `limitations`
- **THEN** all retained core facts and metrics still undergo unchanged strict source-binding, subject/period, and independent source-review checks

### Requirement: First-read section selection SHALL enforce a coherent aggregate character budget without deadlocking on indivisible core subsections
First-read section selection in `workpaper_llm.py` SHALL complement the existing per-section limit (`max_section_characters`) with an explicit aggregate selected-section character budget (recommended soft target `35,000–55,000` characters and configurable normal multi-section cap, default `80,000` characters, surfaced in the selection prompt and validated locally).

To avoid deadlocking when a report contains an indivisible core operating subsection larger than the normal multi-section aggregate cap while still strictly enforcing the cap on multi-section sprawl:
1. If a report selects a single valid indivisible core subsection (`len(selected_section_ids) == 1` and `<= max_section_characters`), the adapter MUST allow it to proceed directly without wasting a re-selection call and rely on expanded 5x–10x output budgets and two-phase split fallback.
2. When a multi-section selection (`len(selected_section_ids) >= 2`) exceeds the normal aggregate cap (`80,000` chars), the adapter MUST perform at most one bounded compression re-selection prompt using a distinct `request_id` informing the model of the selected total and `80,000`-character budget, guiding banks and conglomerates to pick compact operating overview, income-composition, and segment-definition subsections.
3. The re-selected result MUST satisfy either `sum(characters) <= 80,000` or reduction to a single valid subsection (`len == 1` and `<= max_section_characters`); if a multi-section re-selection still exceeds `80,000` chars, the adapter MUST fail closed rather than silently dispatching an unbounded multi-section packet.
4. When compression re-selection succeeds, `WorkpaperGenerationMetadata.selection` MUST bind to the final effective selection's exact `request_id` and receipt while retaining the initial oversized selection receipt in execution audit/budget accounting.
5. Unselected subsections MUST remain honestly recorded in `deferred` / `limitations` and MUST NOT be treated as "not disclosed".

#### Scenario: Oversized multi-section selection succeeds after bounded compression re-selection
- **WHEN** a bank annual report's initial selection picks 6 subsections totaling `112,000` characters (exceeding the `80,000` normal multi-section cap) and the one bounded re-selection (with its own `request_id`) narrows the selection to 4 subsections totaling `52,000` characters
- **THEN** extraction proceeds on the `52,000`-character pack, `WorkpaperGenerationMetadata.selection` binds to the final re-selection `request_id`, and both selection calls are accounted in run budget/receipts

#### Scenario: Multi-section re-selection that still exceeds 80K fails closed
- **WHEN** a multi-section selection totaling `112,000` characters triggers compression re-selection and the model returns 5 subsections still totaling `111,500` characters
- **THEN** the adapter fails closed instead of silently bypassing the `80,000`-character multi-section cap

#### Scenario: Indivisible single core subsection above 80K does not deadlock
- **WHEN** an annual report's smallest complete core operating subsection is `88,000` characters (`<= max_section_characters=160,000`) and is selected on its own (`len == 1`)
- **THEN** the adapter permits the valid single-section packet to proceed directly to high-budget extraction without an unnecessary re-selection call or zero-draft deadlock

### Requirement: Oversized annual reports SHALL support a lineage-complete bounded two-phase split extraction fallback
When a full 8-element extraction under the new processing identity still fails with `LlmResponseTruncatedError` after gateway output-cap escalation and pool failover—and remaining company token, request, and deadline budgets permit—`workpaper_llm.py` SHALL execute a deterministic, bounded two-phase split extraction fallback:
1. **Phase A (Core 4 elements)**: Extract `business_structure`, `products_services`, `revenue_model`, and `scale_and_mix`.
2. **Phase B (Operating 4 elements)**: Extract `operations_and_inputs`, `customers_channels_markets`, `operating_drivers`, and `material_changes` (plus optional `company_features` / `supply_chain` only if disclosed in the same packet).
3. **Shared source prefix & deterministic merge**: Both phases MUST receive the byte-identical canonical `source_text` and `reading_scope` prefix (maximizing upstream prompt-cache reuse) and MUST be merged deterministically into one standard `WorkpaperDraftResponse`.
4. **Lineage, author attribution, and non-duplicating usage contract**: `WorkpaperGenerationMetadata` (`workpaper.py`) SHALL add an optional backward-compatible `extraction_phases: tuple[WorkpaperModelCall, ...] = ()` field (omitted on legacy single-call drafts). On split drafts, `extraction` MUST hold Phase A's exact real `WorkpaperModelCall` (never a fabricated merged `request_id`, `response_hash`, or synthetic model name) and `extraction_phases` MUST hold `(phase_a, phase_b)`. All receipt validation, usage aggregation, Markdown rendering, and API metadata consumers (`workpaper.py`, `workpaper_llm.py`, `workpaper_review.py`, `reads.py`) MUST iterate through one authoritative `extraction_calls(generation)` helper (returning `extraction_phases` when non-empty, else `(extraction,)`) so Phase A is never double-counted and multi-model split drafts expose all actual phase models rather than misattributing the entire draft to Phase A's model alone.
5. **Fail-closed partial handling**: If either phase fails or truncates, the adapter MUST NOT guess, patch, or promote a half-merged draft as a complete profile.

#### Scenario: Truncated 8-element extraction recovers via lineage-complete 4+4 split
- **WHEN** a dense annual report exhausts single-call `response_truncated` recovery at the provider's physical output cap and remaining company token/request/deadline budget permits two bounded calls
- **THEN** `workpaper_llm.py` executes Phase A (4 core elements) and Phase B (4 operating elements) over byte-identical `source_text`, validates each phase's own exact receipt and hash, merges them deterministically into one `WorkpaperDraftResponse` recording both calls in `extraction_phases`, and proceeds through unchanged independent source review, writer, read, and API projections

#### Scenario: Failure in Phase B does not publish a partial merged profile
- **WHEN** Phase A succeeds but Phase B fails due to truncation or budget exhaustion
- **THEN** no partial 4-element profile is promoted as a complete automatic profile and both phase receipts and failure diagnostics are preserved

#### Scenario: Cross-model two-phase split reports accurate multi-model attribution without double-counting usage
- **WHEN** Phase A executes on `deepseek-v4-flash` and Phase B executes on `glm-5.3-flash` during a two-phase split fallback
- **THEN** `extraction_calls(generation)` returns exactly `(phase_a, phase_b)` with zero double-counting of Phase A tokens, and API/Markdown projections expose both actual phase models instead of attributing the entire draft solely to `deepseek-v4-flash`

#### Scenario: Legacy single-call workpaper metadata shape is unchanged
- **WHEN** a standard single-call extraction succeeds (without split fallback)
- **THEN** `WorkpaperGenerationMetadata` omits `extraction_phases` and preserves exact legacy JSON serialization and single-receipt verification

### Requirement: Company-profile artifacts and cross-stage prompts SHALL exclude model reasoning text
All company-profile execution receipts (`task_entry.py` `_TaskReceiptTransport`), `stage5_provider.py` `workpaper_receipts`, persisted workpaper artifacts, and cross-stage model calls (`extract` -> `review` -> `repair` -> `verify` -> `enrich`) MUST NOT persist or forward model `reasoning_content` / `reasoning` text. Only structured outputs, visible `raw_content` (where required for hash-bound replay), and numeric telemetry (`reasoning_tokens`, `reasoning_chars`, `reasoning_present`, `reasoning_effort`) SHALL be recorded.

#### Scenario: Saved company-profile receipts omit reasoning text
- **WHEN** a company-profile run completes or fails and writes execution receipts to disk
- **THEN** receipt JSON files contain zero `reasoning_content` or `reasoning` text fields while retaining `usage.completion_tokens_details.reasoning_tokens` and `stream_summary.reasoning_chars` for audit accounting

