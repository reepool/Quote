## ADDED Requirements

### Requirement: Company-profile extraction SHALL expand output and company token budgets by 5x-10x without degrading reasoning depth
Company-profile workpaper extraction and task entry (`workpaper_llm.py`, `task_entry.py`, `stage5_provider.py`, `reading_budget.py`) MUST prioritize complete, high-quality semantic output and MUST NOT lower `reasoning_effort` or enable `disable_thinking` to avoid truncation.

Under the new versioned processing identity, the system SHALL:
1. Scale extraction `max_output_tokens` from the legacy `12,000` baseline by **5x–10x** according to selected source-text length (for example, `60,000` for standard packets and up to `120,000` for long-text packets exceeding a configurable threshold such as `40,000` characters), delegating final upstream-safe clamping to the selected profile's `max_output_tokens_cap`.
2. Raise the per-company task token budget validation ceiling in `task_entry.py` from `3,000,000` to at least `15,000,000` so authorized runs can configure **5x–10x** per-company token budgets (`5,000,000–10,000,000` tokens relative to the `1,000,000` baseline) without schema rejection.
3. Preserve legacy processing identities, historical task plans, and previously frozen failure/acceptance receipts unchanged.

#### Scenario: Long-text report packet requests expanded 5x-10x extraction output budget
- **WHEN** an extraction runs under the new versioned processing identity for a long annual-report packet (`source_text` length `> 40,000` characters)
- **THEN** `workpaper_llm.py` requests an expanded `max_output_tokens` in the `60,000–120,000` range (clamped only by the selected concrete profile's verified `max_output_tokens_cap`)
- **AND** `reasoning_effort` remains at the profile's configured high-quality level (`high` / `xhigh`)

#### Scenario: Task plan accepts 5x-10x per-company token budget
- **WHEN** an authorized company-profile task plan specifies a per-company token budget of `5,000,000` or `10,000,000` tokens
- **THEN** `task_entry.py` validates and applies that budget to `LlmRunBudget` without rejecting it at the old `3,000,000` cap

#### Scenario: Legacy processing identity keeps original baseline behavior
- **WHEN** a caller or replay invokes a legacy processing identity without the new budget/format contract flag
- **THEN** its original `workpaper_max_output_tokens`, prompt text, and hash lineage remain unchanged

### Requirement: Workpaper extraction prompts SHALL enforce minified JSON, default omission, and core-first metric density
Under the new versioned extraction prompt/processing identity, extraction instructions SHALL explicitly require:
1. **Single-line minified JSON**: No pretty-print indentation spaces, no formatting newlines, and no extra whitespace outside string literals.
2. **Omission of null, empty, and default optional fields**: Omit optional keys whose value is `null`, `[]`, or equal to the schema default (such as `currency: null`, `comparison_basis: null`, `uncertainty_reason: null`, `qualifier: "exact"`, empty `metrics: []`, or empty `limitations: []`), relying on existing Pydantic model defaults in `WorkpaperMetric`, `WorkpaperFact`, and `WorkpaperElement` without relaxing any validation constraint.
3. **Core-first metric discipline**: Prioritize substantive business structure, products/services, earning mechanisms, total company revenue, primary segment/product/region mixes, and material YoY changes; avoid expanding full auxiliary balance-sheet schedules, minor subsidiaries, or secondary breakdown tables into dozens of granular `metric` objects, recording omitted detail tables honestly in `limitations` for optional on-demand enrichment.

Local strict JSON parsing, source-literal binding, single-metric `raw`/`null` preservation, and independent source-review standards MUST remain completely unchanged.

#### Scenario: Minified JSON omitting default fields passes full local validation
- **WHEN** the model returns single-line minified JSON omitting `currency`, `comparison_basis`, `uncertainty_reason`, `qualifier="exact"`, and empty `metrics` arrays
- **THEN** local `WorkpaperDraftResponse` validation and normalization populate the exact same canonical defaults and pass source-binding checks identically to verbose JSON

#### Scenario: Core-first metric discipline does not relax source or accuracy checks
- **WHEN** an extraction under the new prompt identity omits secondary auxiliary table rows and records the omitted scope in `limitations`
- **THEN** all retained core facts and metrics still undergo unchanged strict source-binding, subject/period, and independent source-review checks

### Requirement: First-read section selection SHALL enforce an aggregate character budget alongside per-section bounds
First-read section selection in `workpaper_llm.py` SHALL complement the existing per-section limit (`max_section_characters`) with an explicit aggregate selected-section character budget (recommended soft target `35,000–55,000` characters and configurable hard ceiling, default `75,000–80,000` characters, communicated in the selection prompt and validated locally).

When a candidate selection's combined section characters exceed the aggregate ceiling:
1. Selection instructions SHALL guide the model—especially for banks and large conglomerates—to choose compact, high-value operating overview, income-composition, and segment-definition subsections rather than pulling an entire oversized management discussion block.
2. If the returned selection still exceeds the aggregate hard ceiling, the adapter MUST handle it explicitly and fail-closed or perform a bounded re-selection prompt within existing request budgets rather than silently forwarding an unbounded 110K+ character packet.
3. Unselected subsections MUST remain honestly recorded in `deferred` / `limitations` and MUST NOT be treated as "not disclosed".

#### Scenario: Oversized multi-section selection is bounded before extraction
- **WHEN** a bank annual report's section selection returns multiple subsections whose individual sizes are under `160,000` characters but whose sum is `112,000` characters (exceeding the `80,000` aggregate cap)
- **THEN** the adapter detects the aggregate budget breach before sending extraction and rejects or triggers bounded re-selection within budget instead of dispatching an oversized extraction payload

#### Scenario: Compact high-value selection passes aggregate budget check
- **WHEN** a report's selected operating overview, business model, and compact income-composition subsections total `42,000` characters
- **THEN** selection succeeds on the first pass with unchanged source-page remapping and evidence anchoring

### Requirement: Oversized annual reports SHALL support bounded two-phase split extraction fallback
When a full 8-element extraction under the new processing identity still fails with `LlmResponseTruncatedError` after gateway output-cap escalation and pool failover—or when an explicitly configured dense-report split condition is met—`workpaper_llm.py` SHALL support a deterministic, bounded two-phase split extraction fallback within the same company budget:
1. **Phase A (Core 4 elements)**: Extract `business_structure`, `products_services`, `revenue_model`, and `scale_and_mix`.
2. **Phase B (Operating 4 elements)**: Extract `operations_and_inputs`, `customers_channels_markets`, `operating_drivers`, and `material_changes` (plus optional `company_features` / `supply_chain` only if disclosed in the same packet).
3. **Shared source prefix & deterministic merge**: Both phases MUST receive the identical canonical `source_text` and `reading_scope` prefix (maximizing upstream prompt-cache reuse) and MUST be merged deterministically into one standard `WorkpaperDraftResponse` preserving full per-call lineage, usage attribution, and source bindings before entering the unchanged single source-review, writer, query, and API projection pipeline.
4. **Fail-closed partial handling**: If either phase fails or truncates, the adapter MUST NOT guess, patch, or promote a half-merged draft as a complete profile.

#### Scenario: Truncated 8-element extraction recovers via two-phase 4+4 split
- **WHEN** a dense annual report exhausts single-call `response_truncated` recovery at the provider's physical output cap and remaining company token/request/deadline budget permits two bounded calls
- **THEN** `workpaper_llm.py` executes Phase A (4 core elements) and Phase B (4 operating elements) over the identical `source_text`, merges them deterministically into one `WorkpaperDraftResponse`, and proceeds to standard independent source review

#### Scenario: Failure in Phase B does not publish a partial merged profile
- **WHEN** Phase A succeeds but Phase B fails due to truncation or budget exhaustion
- **THEN** no partial 4-element profile is promoted as a complete automatic profile and both phase receipts and failure diagnostics are preserved

### Requirement: Company-profile artifacts and cross-stage prompts SHALL exclude model reasoning text
All company-profile execution receipts (`task_entry.py` `_TaskReceiptTransport`), `stage5_provider.py` `workpaper_receipts`, persisted workpaper artifacts, and cross-stage model calls (`extract` -> `review` -> `repair` -> `verify` -> `enrich`) MUST NOT persist or forward model `reasoning_content` / `reasoning` text. Only structured outputs, visible `raw_content` (where required for hash-bound replay), and numeric telemetry (`reasoning_tokens`, `reasoning_chars`, `reasoning_present`, `reasoning_effort`) SHALL be recorded.

#### Scenario: Saved company-profile receipts omit reasoning text
- **WHEN** a company-profile run completes or fails and writes execution receipts to disk
- **THEN** receipt JSON files contain zero `reasoning_content` or `reasoning` text fields while retaining `usage.completion_tokens_details.reasoning_tokens` and `stream_summary.reasoning_chars` for audit accounting
