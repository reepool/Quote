## Context

In the 6.GS fixed-20 live acceptance run (`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-fixed20-live-source-follow-up-20261203/`), `601169.SH` (Bank of Beijing) and `600755.SH` (Xiamen ITG) failed to produce drafts due to `finish_reason="length"` at `completion_tokens=32768` on `deepseek-v4-flash` (`reasoning_effort="high"`). Although 6.GS4 (commit `2a6a756f`) restored `response_format="json_object"` so truncation now raises `LlmResponseTruncatedError`, six underlying constraints remain:

1. **Token budget and timeout ceilings are too tight across layers**:
   - `workpaper_llm.py` / `task_entry.py` default extraction `max_output_tokens = 12_000`, `review_max_output_tokens = 16_384` (`workpaper_review.py` default `12_000`), and `logical_request_timeout_seconds = 620`;
   - `config/13_llm.json` sets `min_output_tokens = 32768` only on `scorpio:deepseek`, leaving `zai:glm-5.3-flash` and official `deepseek:deepseek-flash` without floors (causing output budget drop to `12_000` on failover);
   - `utils/llm/budget.py` (`LlmRunBudget.admit_request`) hard-caps single-request output tokens at `32_768` for `company_profile_workpaper_development.2026-11-11` (originally set by `optimize-llm-dual-pool-and-execution-constraints`);
   - `research/company_profile/task_entry.py` caps per-company `budget.tokens <= 3_000_000` and `max_elapsed_seconds <= 1_800`.
2. **Quality-first principle on reasoning**: The user explicitly requires **no degradation of `reasoning_effort` or thinking capability**. Where reasoning and visible content share `max_completion_tokens`, output, review, and company budgets must be expanded by **5x–10x** (bounded by each upstream's real API ceiling), while reasoning text itself must be discarded strictly at protocol boundaries (never saved to disk or forwarded across turns, and never heuristically regex-stripped from visible answer strings).
3. **Format, default-omission safety, and input bloat**: Both truncated extractions spent ~43.7% of characters on pretty-printed indentation/newlines, repeated `null`/default fields across 89–114 metrics, and `601169.SH` pulled `112,383` characters across selected sections because there was no aggregate section-selection budget. Meanwhile, 6.GP previously revealed that omitting default keys (such as `facts`) can trigger local normalizer rejections unless explicitly guarded.
4. **Truncation recovery vs. multi-upstream aggregator behavior**: `utils/llm/client.py` currently retries `LlmResponseTruncatedError` with the exact same `payload` without escalating output tokens, yet blindly skipping all same-source retries on cap would starve multi-upstream aggregators (`scorpio:deepseek-flash`, 3 independent backends) when no alternate pool member has a higher cap.
5. **Reasoning leaks in non-streaming and block-list responses**: `utils/llm/transport.py` strips `reasoning_content`/`reasoning` during SSE streaming (`_collect_openai_stream`), but `_send_json` passes raw provider JSON untouched into `TransportResponse.data`, and both `_stream_content_text` (`transport.py`) and `extract_message_content` (`client.py`) concatenate every mapping block with `"text"` in `content: list` without filtering `type in {"thinking", "reasoning", "thought"}`.
6. **Single-receipt assumption blocks split fallback**: `WorkpaperGenerationMetadata.extraction` (`workpaper.py:926`), `workpaper_llm.py:767` (`len(original_receipts) != 1`), `workpaper_review.py`, and `reads.py` currently assume a single extraction call and single `raw_content` hash, which must be extended backward-compatibly for two-phase split extraction.

## Goals / Non-Goals

**Goals:**
- Expand extraction, review/repair/verify, and per-company token budgets by **5x–10x** (with safe per-profile upstream clamping `max_output_tokens_cap` and aligned timeouts) while preserving full `reasoning_effort="high"` / `"xhigh"` quality.
- Guarantee **protocol-level ephemeral reasoning discard** across streaming, non-streaming, and structured `content` block-list paths without heuristic regex editing of visible answer text.
- Reduce visible extraction token bloat by **35%–45%** via minified single-line JSON, default/null key omission (with audited local normalizer compatibility), and core-first metric granularity under a new versioned workpaper processing identity.
- Bound multi-section aggregate character length during first-read navigation without deadlocking on indivisible single core subsections.
- Upgrade gateway `LlmResponseTruncatedError` handling with cap escalation and higher-cap-aware failover that preserves multi-upstream aggregator retries when no higher-cap alternate exists.
- Provide a lineage-complete, cache-friendly two-phase (4+4 element) split extraction fallback for exceptionally dense annual reports.

**Non-Goals:**
- **NEVER** lower `reasoning_effort` (`high` -> `medium`/`low`) or enable `disable_thinking` as a truncation workaround.
- **NEVER** apply heuristic regex stripping (e.g., `<think>...</think>`) to plain-text answer strings.
- **NEVER** patch truncated JSON brackets/fields or promote partial drafts as valid company profiles.
- **NEVER** lower the 95% core macro recall, 99% verified-object accuracy, source-binding, subject/period, or own-final acceptance standards.
- Do not modify historical frozen 6.GS evidence, main 99-company / 555-file research root, or authorize 100-company/production rollout in this change.

## Decisions

### Decision 1: Separate "Caller Desired Budget (5x–10x across all stages)" from "Upstream Physical Cap (`max_output_tokens_cap`)"
- **Choice**:
  - Raise business-layer `workpaper_max_output_tokens` under the new processing identity from `12,000` to tiered `60,000` (standard packets, 5x) and `120,000` (long packets `> 40K` chars, 10x), and expand `review_max_output_tokens` (used for review/repair/verify) from `16,384` to configurable `60,000–120,000`.
  - Raise `task_entry.py` per-company `budget.tokens` ceiling from `3,000,000` to `15,000,000` (supporting `5,000,000–10,000,000` per-company budgets), raise `logical_request_timeout_seconds` from `620` to `1,200–2,700` under high-output identities, and align `task_entry.py` / `http_tasks.py` `max_elapsed_seconds`, `seconds`, `physical_requests`, and `priced_cost_cny` bounds.
  - Raise `LlmRunBudget` single-request output-token admission ceiling in `utils/llm/budget.py` from `32_768` to **`327_680`** (10x of `32_768`, explicitly superseding `optimize-llm-dual-pool-and-execution-constraints`'s `32_768` admission ceiling; total `max_tokens` remains fail-closed).
  - Introduce `max_output_tokens_cap: int = 0` on `LlmProfile` (`utils/llm/models.py`, `config/13_llm.json`). Wire budget computation becomes:
    `effective = max(request.max_output_tokens or 0, profile.min_output_tokens)`
    `if profile.max_output_tokens_cap > 0: effective = min(effective, profile.max_output_tokens_cap)`.
  - Align `min_output_tokens`, explicit verified `max_output_tokens_cap > 0`, and `attempt_timeout_seconds` / `timeout_seconds` (`540s–600s` attempt / `1800s–2700s` logical) across all enabled `shared_semantic` and `workpaper_review` concrete profiles, and fail closed during high-output identity preflight/admission if any resolved enabled `shared_semantic` or `workpaper_review` concrete profile still has `max_output_tokens_cap == 0` (preventing unclamped `120,000` wire requests from causing non-retryable HTTP 400 errors on review/extraction upstreams).
- **Rationale**: Different OpenAI-compatible upstreams enforce distinct hard API limits (`32768`, `65536`, `131072`, etc.) and reject higher values with HTTP 400. Decoupling 5x–10x caller intent from per-profile physical caps maximizes every source safely, prevents failover budget drops to `12,000`, and keeps review/timeout limits from becoming the next bottleneck.
- **Alternative considered**: Setting one global `120000` constant for all providers. Rejected because any upstream with a `65536` or `32768` hard API cap would fail with non-retryable HTTP 400.

### Decision 2: Protocol-Level Ephemeral Reasoning Discard (Zero Heuristic Text Editing)
- **Choice**:
  - Add a shared `_strip_reasoning_fields(payload)` helper in `utils/llm/transport.py` invoked on non-streaming `_send_json` responses (both 2xx and non-2xx JSON bodies) so `reasoning_content` and `reasoning` are removed from `choices[*].message` before returning `TransportResponse.data`, matching `_collect_openai_stream`. When stripping reasoning fields or skipping `thinking`/`reasoning`/`thought` content blocks on non-streaming responses, attach lightweight text-free numeric telemetry (`reasoning_present`, `reasoning_chars`) so `extract_message_content` preserves the `"reasoning is not the answer"` diagnostic identically to streaming when visible content is empty.
  - Update `_stream_content_text` (`utils/llm/transport.py`) and `extract_message_content` (`utils/llm/client.py`) so when `content` is a list of blocks, blocks with `type in {"thinking", "reasoning", "thought"}` are excluded (only counting their characters in `reasoning_chars` if streaming) and only plain strings or blocks with absent `type` or `type in {"text", "output_text"}` are concatenated into visible content.
  - Explicitly forbid regex stripping on plain `content` strings (e.g., `<think>...</think>`); any non-standard leaked text fails closed during strict JSON parsing rather than silently mutating answer text.
  - Preserve numeric telemetry (`usage.completion_tokens_details.reasoning_tokens`, `stream_summary.reasoning_chars`, `reasoning_present`) and assert zero reasoning text in `task_entry.py` receipts and `client.py` `_repair_payload`.
- **Rationale**: Protocol-field and typed-block filtering achieves 100% accurate separation on all supported OpenAI-compatible providers with zero risk of corrupting visible answers.

### Decision 3: Versioned Compact Output Format + Local Normalizer Default-Omission Audit
- **Choice**: Gate the updated extraction instructions behind a new explicit workpaper processing identity flag (`workpaper_output_format="compact_minified_core.v1"`) so legacy identities and saved-response replays remain bit-for-bit untouched. The instruction requires:
  1. Single-line minified JSON (no indentation, no cosmetic newlines);
  2. Omitting `null`, `[]`, and default-valued optional keys (`facts`, `narrative_facts`, `currency`, `comparison_basis`, `uncertainty_reason`, `qualifier="exact"`, `metrics`, `limitations`);
  3. Core-first metric discipline (totals, primary segment/product/region mixes, material YoY figures first; omit auxiliary balance-sheet/minor-subsidiary schedules with honest `limitations`).
  Audit and harden all local normalizer/consumption paths in `workpaper.py`, `stage5_provider.py`, and `workpaper_metric_format.py` so omitting any optional/default key never raises `KeyError` or spurious schema rejection (preventing 6.GP-style regressions).
- **Rationale**: Eliminating ~43.7% whitespace and repeated default keys cuts visible output tokens by ~35%–45% with zero schema relaxation, while auditing local normalizers ensures the instruction cannot backfire.

### Decision 4: Coherent Aggregate Section-Selection Budget Without Single-Section Deadlock
- **Choice**: Introduce `max_selected_total_characters` (default `80_000`, soft prompt target `35_000–55_000`) alongside `max_section_characters = 160_000`.
  - If a report selects a single indivisible valid core subsection (`len(selected_section_ids) == 1` and `<= max_section_characters`), allow it to proceed directly without wasting a re-selection call, relying on the 5x–10x output budget and two-phase split fallback.
  - When a multi-section selection (`len(selected_section_ids) >= 2`) exceeds `max_selected_total_characters`, issue at most one bounded compression re-selection prompt using a distinct `request_id` reporting the combined length and `80,000`-character budget (guiding banks/conglomerates toward compact operating overview + income composition + segment definition subsections).
  - The re-selected output MUST satisfy `sum <= max_selected_total_characters` or reduce to one valid subsection (`len == 1` and `<= max_section_characters`), failing closed otherwise (never silently allowing an oversized multi-section pack to bypass the cap). `WorkpaperGenerationMetadata.selection` binds to the final effective selection's `request_id` while retaining the initial oversized selection receipt in execution audit/budget accounting.
- **Rationale**: Strictly enforces the `80K` cap against multi-section sprawl like `601169.SH` (`112K`), keeps `selection` receipt lineage unambiguous, and avoids deadlocking on reports with an indivisible single 85K core subsection.

### Decision 5: Cap-Aware Truncation Escalation & Aggregator-Safe Failover in `LlmClient`
- **Choice**: Pass a boolean `prefer_failover_at_output_cap` from `LlmClient._complete_routed` into `_complete_concrete`, computed as `True` iff failover is enabled, another eligible hop remains in the pool, `profile.max_output_tokens_cap > 0`, and at least one remaining eligible member has an **explicitly declared strictly higher cap** (`alternate.max_output_tokens_cap > profile.max_output_tokens_cap`, both `> 0`; never treating unset `0` as higher).
  - On `LlmResponseTruncatedError` (always preserving `reasoning_effort` and `disable_thinking` unchanged):
    1. If `effective_max_output_tokens < profile.max_output_tokens_cap` (cap > 0) and same-source retries remain: escalate `effective_max_output_tokens` to `profile.max_output_tokens_cap` (within `LlmRunBudget`) on the clean base payload and retry.
    2. Else if already at `profile.max_output_tokens_cap` and `prefer_failover_at_output_cap` is `True`: skip remaining identical same-profile retries and raise `LlmResponseTruncatedError` immediately so `_complete_routed` fails over to the higher-cap member.
    3. Else (including multi-upstream aggregators like `scorpio:deepseek-flash` when remaining alternates have equal, lower, or unset `0` caps): preserve the profile's configured bounded `max_retries` on the clean base payload before failing over.
- **Rationale**: Eliminates wasted retries on lower-cap single upstreams while preventing false fast-failover to unconfigured (`cap=0`) members and preserving Scorpio's 3-backend aggregator retry value.

### Decision 6: Lineage-Complete Two-Phase Split Extraction Fallback (4+4 Elements)
- **Choice**: Triggered in `workpaper_llm.py` when a full 8-element extraction under the new processing identity still fails with `LlmResponseTruncatedError` after gateway recovery and remaining company budget allows 2 calls:
  - Phase A extracts `business_structure`, `products_services`, `revenue_model`, `scale_and_mix`.
  - Phase B extracts `operations_and_inputs`, `customers_channels_markets`, `operating_drivers`, `material_changes` (plus optional `company_features`/`supply_chain`).
  - Both phases receive the **byte-identical** `source_text` and `reading_scope` prefix (for upstream prompt caching).
  - **Lineage, author attribution, and non-duplicating usage contract**: Add optional `extraction_phases: tuple[WorkpaperModelCall, ...] = ()` to `WorkpaperGenerationMetadata` (`workpaper.py`), omitted in `preserve_legacy_shape` when empty so legacy single-call drafts are bit-for-bit unchanged. For split drafts, `extraction` holds Phase A's exact real `WorkpaperModelCall` (never fabricating a merged `request_id`, `response_hash`, or synthetic model name) while `extraction_phases` holds `(phase_a, phase_b)`. Provide one authoritative `extraction_calls(generation)` helper (returning `extraction_phases` when non-empty, else `(generation.extraction,)`) used across `workpaper.py`, `workpaper_llm.py`, `workpaper_review.py`, and `reads.py` so Phase A usage is never double-counted, each phase's own exact receipt and hash is validated independently, and API/Markdown projections expose all actual phase models when Phase A and Phase B hit different routed models.
  - Fail closed if either phase fails or truncates; never promote a 4-element half-draft.
- **Rationale**: Solves both the upstream single-call physical ceiling and the existing single-receipt binding invariant cleanly without breaking any legacy single-call verification or downstream review/API consumer.

## Risks / Trade-offs

- **[Upstream API hard ceiling unknown before live probe]** → Mitigation: Declare `max_output_tokens_cap` per concrete profile in `config/13_llm.json`; verify real accepted `max_completion_tokens` ceiling for `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`, `scorpio:grok-4.7`, and `scorpio:chatgpt-sol` in the approved network environment before live runs.
- **[Longer generation latency approaching attempt/logical timeouts]** → Mitigation: Align `attempt_timeout_seconds` (`540s–600s`), `logical_request_timeout_seconds` (`1200s–2700s`), and `task_entry.py` `max_elapsed_seconds`/`seconds` with expanded output caps.
- **[Larger single-request reservation consuming company ledger faster on unknown failures]** → Mitigation: Expanding per-company token budgets by 5x–10x (`5M–10M`) and raising `task_entry.py` ceiling (`15M`) provides ample headroom without prematurely exhausting company budgets.
- **[Default-omission prompt triggering local normalizer regressions]** → Mitigation: Explicit code audit + unit tests covering omission of every optional key (`facts`, `narrative_facts`, `metrics`, `limitations`, `currency`, `comparison_basis`, `qualifier`, `uncertainty_reason`).
- **[Prompt-driven metric conciseness risking core omission]** → Mitigation: Prompt ranks core business roles, company total revenue, and primary segment/product mixes as mandatory priorities before restricting auxiliary schedules; independent high-reasoning source review and source-gap enrichment remain unchanged; live re-verification on `601169.SH` and `600755.SH` will confirm both completion and 3/3 core recall.

## Migration Plan

1. **Offline implementation & verification**: Implement gateway changes (`utils/llm/`), config updates (`config/13_llm.json`), and new versioned company-profile identity + split lineage support (`research/company_profile/`) with full unit and fake-transport tests; preserve all legacy identities, saved receipts, and the main 99-company / 555-file research root.
2. **Upstream cap confirmation**: Verify real supported `max_completion_tokens` ceiling for each enabled `shared_semantic` and `workpaper_review` member in the approved network environment and finalize `max_output_tokens_cap` in `config/13_llm.json`.
3. **Bounded two-company live re-verification**: Under an explicit frozen task card and budget authorization (separate from this spec change), re-run only the two previously truncated reports (`601169.SH` Bank of Beijing and `600755.SH` Xiamen ITG) to confirm full draft completion, reasoning-free receipts, compact JSON savings, and independent source-review quality before planning the next prospective 20-company acceptance run.
4. **Rollback**: All company-profile prompt/format/split changes are gated by a new explicit processing identity, `max_output_tokens_cap` defaults to `0` (no-op), and `extraction_phases` is omitted when empty; rolling back requires only reverting config or identity selection with zero data migration.

## Open Questions

- **Exact upstream hard ceilings for `max_completion_tokens`**: Confirm during preflight whether `scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`, `scorpio:grok-4.7`, and `scorpio:chatgpt-sol` accept `65536`, `131072`, or higher in `max_completion_tokens`, and set each profile's `max_output_tokens_cap` accordingly.
- **Archive order with `optimize-llm-dual-pool-and-execution-constraints`**: When archiving both changes into `openspec/specs/common-llm-gateway/spec.md`, ensure this change's `327_680` `LlmRunBudget` single-request output-token admission supersedes `optimize-llm-dual-pool-and-execution-constraints`'s `32_768` ceiling.
