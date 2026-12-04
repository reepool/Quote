## Context

In the 6.GS fixed-20 live acceptance run (`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-fixed20-live-source-follow-up-20261203/`), `601169.SH` (Bank of Beijing) and `600755.SH` (Xiamen ITG) failed to produce drafts due to `finish_reason="length"` at `completion_tokens=32768` on `deepseek-v4-flash` (`reasoning_effort="high"`). Although 6.GS4 (commit `2a6a756f`) restored `response_format="json_object"` so truncation now raises `LlmResponseTruncatedError`, five underlying constraints remain:

1. **Token budget ceilings are too tight across four layers**:
   - `workpaper_llm.py` / `task_entry.py` default extraction `max_output_tokens = 12_000`;
   - `config/13_llm.json` sets `min_output_tokens = 32768` only on `scorpio:deepseek`, leaving `zai:glm-5.3-flash` and official `deepseek:deepseek-flash` without floors (causing output budget drop to `12_000` on failover);
   - `utils/llm/budget.py` (`LlmRunBudget.admit_request`) hard-caps single-request output tokens at `32_768` for `company_profile_workpaper_development.2026-11-11`;
   - `research/company_profile/task_entry.py` caps per-company `budget.tokens <= 3_000_000`.
2. **Quality-first principle on reasoning**: The user explicitly requires **no degradation of `reasoning_effort` or thinking capability**. Where reasoning and visible content share `max_completion_tokens`, output and company budgets must be expanded by **5x–10x** (bounded by each upstream's real API ceiling), while reasoning text itself must be discarded immediately after inference (never saved to disk or forwarded across turns).
3. **Format & input bloat**: Both truncated extractions spent ~43.7% of characters on pretty-printed indentation/newlines, repeated `null`/default fields across 89–114 metrics, and `601169.SH` pulled `112,383` characters across selected sections because there was no aggregate section-selection budget.
4. **Truncation retry loops waste identical attempts**: `utils/llm/client.py` currently retries `LlmResponseTruncatedError` with the exact same `payload` (same `max_completion_tokens`), even when already capped at the provider limit.
5. **Non-streaming reasoning leak**: `utils/llm/transport.py` strips `reasoning_content`/`reasoning` during SSE streaming (`_collect_openai_stream`), but `_send_json` returns the raw provider JSON dict untouched into `TransportResponse.data`, which `_TaskReceiptTransport` writes directly to receipt files on disk.

## Goals / Non-Goals

**Goals:**
- Expand output-token and per-company token budgets by **5x–10x** (with safe per-profile upstream clamping `max_output_tokens_cap`) while preserving full `reasoning_effort="high"` / `"xhigh"` quality.
- Guarantee **ephemeral reasoning discard** across both streaming and non-streaming transport paths, persisted receipts, logs, and all cross-turn prompts (`schema_repair`, `review`, `repair`, `verify`, `enrich`).
- Reduce visible extraction token bloat by **35%–45%** via minified single-line JSON, default/null key omission, and core-first metric granularity under a new versioned workpaper processing identity.
- Bound aggregate selected-section character length during first-read navigation to prevent 110K+ character outliers.
- Upgrade gateway `LlmResponseTruncatedError` handling to escalate output tokens up to `max_output_tokens_cap` or fast-failover without wasting identical capped retries.
- Provide a bounded, cache-friendly two-phase (4+4 element) split extraction fallback for exceptionally dense annual reports that still hit an upstream single-call ceiling.

**Non-Goals:**
- **NEVER** lower `reasoning_effort` (`high` -> `medium`/`low`) or enable `disable_thinking` as a truncation workaround.
- **NEVER** patch truncated JSON brackets/fields or promote partial drafts as valid company profiles.
- **NEVER** lower the 95% core macro recall, 99% verified-object accuracy, source-binding, subject/period, or own-final acceptance standards.
- Do not modify historical frozen 6.GS evidence, main 99-company / 555-file research root, or authorize 100-company/production rollout in this change.

## Decisions

### Decision 1: Separate "Caller Desired Budget (5x–10x)" from "Upstream Physical Cap (`max_output_tokens_cap`)"
- **Choice**:
  - Raise business-layer `workpaper_max_output_tokens` under the new processing identity from `12,000` to tiered `60,000` (standard packets, 5x) and `120,000` (long packets `> 40K` chars, 10x), and raise `task_entry.py` per-company `budget.tokens` ceiling from `3,000,000` to `15,000,000` (supporting `5,000,000–10,000,000` per-company budgets).
  - Raise `LlmRunBudget` single-request output-token admission ceiling in `utils/llm/budget.py` from `32_768` to `327_680` (with total `max_tokens` still strictly enforced fail-closed).
  - Introduce `max_output_tokens_cap: int = 0` on `LlmProfile` (`utils/llm/models.py`, `config/13_llm.json`). Wire budget computation becomes:
    `effective = max(request.max_output_tokens or 0, profile.min_output_tokens)`
    `if profile.max_output_tokens_cap > 0: effective = min(effective, profile.max_output_tokens_cap)`.
  - Align `min_output_tokens` and verified `max_output_tokens_cap` across all `shared_semantic` pool members (`scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`) and extend `attempt_timeout_seconds` / `timeout_seconds` proportionally (e.g., `540s–600s` attempt timeout for 64K–128K generations).
- **Rationale**: Different OpenAI-compatible upstreams enforce hard API limits (e.g. `32768`, `65536`, `131072`) and reject higher `max_completion_tokens` with HTTP 400. Separating caller budget (5x–10x) from per-profile physical cap guarantees each source uses its maximum safe output capacity without causing 400 errors or dropping back to `12,000` on failover.
- **Alternative considered**: Setting a single global constant like `131072` for all providers. Rejected because any provider whose hard limit is `65536` or `32768` would fail with non-retryable HTTP 400.

### Decision 2: Enforce Ephemeral Reasoning Discard at the Transport Boundary
- **Choice**: Add a shared helper `_strip_reasoning_fields(payload)` in `utils/llm/transport.py` invoked on non-streaming `_send_json` responses (matching `_collect_openai_stream`, which already omits reasoning text from `choices[0].message`), stripping `reasoning_content` and `reasoning` from `choices[*].message` while keeping `usage.completion_tokens_details.reasoning_tokens` and optional numeric `reasoning_chars` / `reasoning_present` diagnostics. Add explicit guard assertions in `task_entry.py` receipt serialization and `client.py` `_repair_payload` tests confirming zero reasoning text is persisted or forwarded.
- **Rationale**: Stripping at the transport normalization boundary provides a single authoritative choke point so no downstream receipt writer, cache, logger, or repair/review prompt can accidentally capture or forward chain-of-thought text.
- **Alternative considered**: Stripping only in `task_entry.py` receipt writing. Rejected because other callers, logs, or future non-streaming profiles could still leak reasoning text.

### Decision 3: Versioned Prompt Identity for Minified JSON, Default Omission, and Core-First Metric Discipline
- **Choice**: Gate the updated extraction instructions behind a new explicit workpaper prompt/format identity flag (e.g. `workpaper_output_format="compact_minified_core.v1"`) so legacy identities and hash-bound saved-response replays remain untouched. The new instruction explicitly requires:
  1. Single-line minified JSON (no indentation, no newlines, no cosmetic spaces);
  2. Omitting `null`, `[]`, and default-valued optional fields (`currency`, `comparison_basis`, `uncertainty_reason`, `qualifier="exact"`, empty `metrics`/`limitations`);
  3. Core-first metric discipline: prioritize company totals, main business/product/region mixes, and key YoY metrics; avoid expanding full auxiliary balance-sheet/subsidiary detail schedules into dozens of metric objects.
- **Rationale**: Empirical data from 6.GS shows ~43.7% of characters in `601169.SH` and `600755.SH` were pure indentation/newlines and ~50% of JSON volume was `scale_and_mix` detail tables. Because `WorkpaperMetric` / `WorkpaperFact` already declare defaults for optional keys, omitting them requires zero schema weakening and saves ~35%–45% visible output tokens immediately.
- **Alternative considered**: Abbreviating JSON field names (`f`, `m`, `v`). Rejected because it would require a parallel schema dialect and risk hurting model schema adherence for marginal gain over minification + default omission.

### Decision 4: Aggregate Selected-Section Character Budget in `workpaper_llm.py`
- **Choice**: Introduce `max_selected_total_characters` (default `80_000`, soft prompt target `35_000–55_000`) alongside existing per-section `max_section_characters = 160_000`. The selection prompt surfaces this aggregate budget and instructs banks/conglomerates to pick compact operating overview + income-composition + segment-definition subsections. Locally, `workpaper_llm.py` verifies `sum(by_id[sid].characters for sid in selection.selected_section_ids) <= max_selected_total_characters`; on breach, it performs at most one bounded re-selection prompt informing the model of the selected total and cap (within existing company budget), failing closed if still exceeded.
- **Rationale**: `601169.SH` passed per-section bounds yet accumulated `112,383` characters (`36,481` prompt tokens), which simultaneously inflated reasoning tokens (`21,606`) and extracted metrics (`89+`). Bounding the aggregate sum addresses the upstream input bloat directly.

### Decision 5: Quality-Preserving Truncation Escalation + Fast Failover in `LlmClient`
- **Choice**: In `utils/llm/client.py` when `LlmResponseTruncatedError` is raised:
  - Keep `reasoning_effort` and `disable_thinking` strictly unchanged.
  - Check if `effective_max_output_tokens < profile.max_output_tokens_cap` (when cap > 0). If yes and same-source retries remain, rebuild the clean base payload with `effective_max_output_tokens = profile.max_output_tokens_cap` (subject to `LlmRunBudget`) and retry once.
  - If already at `profile.max_output_tokens_cap` (or no higher cap is configured on this profile) and logical-route failover has another eligible member, raise `LlmResponseTruncatedError` immediately rather than burning remaining same-profile retries with an identical capped payload.
- **Rationale**: Resending the exact same capped request at `temperature=0` on a single-limit upstream wastes 170–300 seconds and 32K+ tokens per retry with low odds of fitting. Fast failover lets the pool immediately try another member with a higher cap or non-shared reasoning quota.

### Decision 6: Bounded Two-Phase Split Extraction Fallback (4+4 Elements)
- **Choice**: Add an opt-in/versioned fallback in `workpaper_llm.py` triggered when a full 8-element extraction exhausts gateway truncation recovery (or optionally when `source_text` exceeds a high-density threshold):
  - Phase A extracts `business_structure`, `products_services`, `revenue_model`, `scale_and_mix` (schema restricts/requires those 4 elements; the other 4 are omitted or marked `deferred_split_phase`).
  - Phase B extracts `operations_and_inputs`, `customers_channels_markets`, `operating_drivers`, `material_changes` (and optional `company_features`/`supply_chain`).
  - Both phases send the **byte-identical** `source_text` and `reading_scope` prefix to leverage upstream prompt caching (`cached_tokens`), and are merged deterministically into one standard `WorkpaperDraftResponse` with both physical calls recorded in `workpaper_receipts` / model lineage.
  - If either phase fails, the extraction fails closed without publishing a half-draft.
- **Rationale**: Even if a specific upstream provider enforces a hard `32,768` or `65,536` single-call ceiling, splitting 8 elements into 4+4 halves the per-call output requirement and lets the 5x–10x company budget guarantee reliable completion on mega-banks/conglomerates without modifying downstream source review, writer, or API contracts.

## Risks / Trade-offs

- **[Upstream API hard ceiling unknown before live probe]** → Mitigation: Declare `max_output_tokens_cap` per concrete profile in `config/13_llm.json`; before running live validation on `601169.SH` and `600755.SH`, verify actual accepted `max_completion_tokens` ceiling for `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, and `deepseek:deepseek-flash` in the approved network environment (and clamp cleanly in config).
- **[Longer generation latency approaching attempt timeout]** → Mitigation: Align `attempt_timeout_seconds` (`540s–600s`) and `timeout_seconds` (`1800s–2700s`) with higher output caps so valid long generations are not killed mid-stream by client timeouts.
- **[Larger single-request reservation consuming company ledger faster on unknown failures]** → Mitigation: Expanding per-company token budgets by 5x–10x (`5M–10M`) and raising `task_entry.py` ceiling (`15M`) provides ample headroom for both larger reservations and two-phase fallback without prematurely exhausting company budgets.
- **[Prompt-driven metric conciseness could accidentally omit a core revenue component]** → Mitigation: Prompt explicitly ranks core business roles, company total revenue, and primary segment/product mixes as mandatory priorities before restricting auxiliary tables; independent high-reasoning source review (`grok-4.7` / `gpt-6.2-sol`) and source-gap enrichment continue catching any material omission; live validation on `601169.SH` and `600755.SH` will verify both completion and 3/3 core recall.
- **[Two-phase split duplicates input tokens across two calls]** → Mitigation: Keeping the `source_text` prefix byte-identical enables provider prompt caching (`cached_tokens`), and two-phase split is used only as a bounded fallback on truncation / extreme density rather than every normal company.

## Migration Plan

1. **Offline implementation & verification**: Implement gateway changes (`utils/llm/`), config updates (`config/13_llm.json`), and new versioned company-profile identity (`research/company_profile/`) with full unit and fake-transport integration tests; preserve all legacy identities, saved receipts, and the main 99-company / 555-file research root.
2. **Upstream cap confirmation**: Verify real supported `max_completion_tokens` ceiling for each enabled `shared_semantic` member in the approved network environment and finalize `max_output_tokens_cap` in `config/13_llm.json`.
3. **Bounded two-company live re-verification**: Under an explicit frozen task card and budget authorization (separate from this spec change), re-run only the two previously truncated reports (`601169.SH` Bank of Beijing and `600755.SH` Xiamen ITG) to confirm full draft completion, reasoning-free receipts, compact JSON savings, and independent source-review quality before planning the next prospective 20-company acceptance run.
4. **Rollback**: Because all company-profile prompt/format/split changes are gated by a new explicit processing identity and `max_output_tokens_cap` defaults to `0` (no-op) on profiles that omit it, rolling back requires only reverting the processing identity selection or config values without any data migration.

## Open Questions

- **Exact upstream hard ceilings for `max_completion_tokens`**: Need to confirm during implementation/preflight whether `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, and official `deepseek:deepseek-flash` accept `65536`, `131072`, or higher in `max_completion_tokens`, and set each profile's `max_output_tokens_cap` accordingly.
- **Exact split-trigger mode**: Whether two-phase 4+4 split should run strictly on `LlmResponseTruncatedError` fallback (recommended default to avoid extra calls on normal reports) or also proactively when `source_text` exceeds a high character threshold (e.g. `> 65,000` chars).
