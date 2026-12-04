## Why

During the 6.GS fixed-20 live acceptance run (`workpaper-fixed20-live-source-follow-up-20261203`), two of the first five companies—Bank of Beijing (`601169.SH`) and Xiamen ITG (`600755.SH`)—produced zero draft profiles because extraction responses on `deepseek-v4-flash` hit the `32,768` `max_completion_tokens` ceiling (`finish_reason="length"`). That pushed the theoretical core-recall ceiling to `90%` (`< 95%`) and triggered an early stop for the remaining 15 companies.

Root-cause analysis of the original receipts (`original-evidence.tar.gz`) showed four compounding causes:
1. **Shared reasoning + output token ceiling and timeout limits too tight across stages**: `deepseek-v4-flash` (`reasoning_effort="high"`) consumed `21,606` (`65.9%`) and `17,888` (`54.6%`) reasoning tokens out of `32,768`, leaving insufficient headroom for complete structured JSON output on dense financial/trading annual reports—while `workpaper_max_output_tokens` was `12,000`, `review_max_output_tokens` was `16,384`, `logical_request_timeout_seconds` was `620`, `LlmRunBudget` hard-capped single-request output admission at `32,768`, `task_entry.py` capped per-company task token budgets at `3,000,000` (and `max_elapsed_seconds` at `1,800`), and failover profiles (`semantic_extraction__zai`, `semantic_extraction__deepseek`) omitted `min_output_tokens`.
2. **Verbose pretty-printed JSON and table over-expansion**: Both failed drafts emitted 1,230–1,719 lines of 2-space indented JSON (`43.6%–43.7%` whitespace, 15K–20K pure indent spaces), repeated `null`/default optional fields, and expanded 89–114 granular metrics (`scale_and_mix` alone took ~20,000 chars each).
3. **Unbounded aggregate section-selection length**: Section selection checked only per-section `<= 160,000` chars without an aggregate character budget, allowing `601169.SH` to pull `112,383` chars (`36,481` prompt tokens, ~3.5x normal).
4. **Truncation recovery and reasoning hygiene gaps**: Even after 6.GS4 re-enabled `response_format="json_object"`, `LlmClient` still retries `LlmResponseTruncatedError` with the exact same payload without output escalation or cap-aware failover; non-streaming transport responses pass provider `reasoning_content` / `reasoning` fields straight into `TransportResponse.data` (persisted by receipt writers); and structured `content` block lists do not filter `thinking`/`reasoning` block types.

Per user direction, **output quality and full reasoning depth MUST NOT be sacrificed** (`reasoning_effort` MUST NOT be downgraded to `medium` or disabled). Instead, we must expand output and company-level token budgets by **5x–10x** (subject to explicit per-provider physical API caps), enforce strict **protocol-level ephemeral reasoning discard** (never persisted to disk or passed across turns, and never regex-stripping visible answer text), tighten output format & section-selection hygiene, and provide cap-aware truncation recovery plus a lineage-complete two-phase split extraction fallback for oversized reports.

## What Changes

- **Quality-first 5x–10x token budget & timeout expansion with per-provider physical caps**:
  - Keep existing high-quality reasoning settings (`reasoning_effort="high"` / `"xhigh"`) unchanged; explicitly prohibit lowering reasoning effort or enabling `disable_thinking` as a truncation workaround for company-profile extraction or review.
  - Scale business-layer output-token budgets across extraction, review, repair, and verification by **5x–10x** relative to current baselines (`workpaper_max_output_tokens` from `12,000` to tiered `60,000–120,000`; `review_max_output_tokens` from `16,384` to configurable `60,000–120,000`), and raise `task_entry.py` per-company `budget.tokens` ceiling from `3,000,000` to at least `15,000,000` (supporting `5,000,000–10,000,000` per-company budgets) alongside aligned `logical_request_timeout_seconds`, `max_elapsed_seconds`, `seconds`, and `priced_cost_cny` bounds.
  - Add declarative `max_output_tokens_cap` on `LlmProfile` (`config/13_llm.json`, `utils/llm/models.py`) so each upstream source clamps wire `max_completion_tokens` to its verified real API ceiling (preventing HTTP 400 errors) while aligning `min_output_tokens` across all `shared_semantic` pool members (`scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`) to prevent budget drop on failover.
  - Raise `LlmRunBudget` single-request output-token admission ceiling in `utils/llm/budget.py` from hard-coded `32,768` to **`327_680`** (10x of `32,768`, superseding the `32_768` ceiling introduced in `optimize-llm-dual-pool-and-execution-constraints`) and align `attempt_timeout_seconds` / `timeout_seconds` for longer high-output generations.
- **Strict protocol-level ephemeral reasoning discard (no persistence, no cross-turn propagation, no text guessing)**:
  - Strip `reasoning_content` / `reasoning` fields across both streaming (`_collect_openai_stream`) and non-streaming (`_send_json`, both 2xx and error JSON bodies) paths in `utils/llm/transport.py`, and filter structured `content` block lists by `type` in `transport.py` and `client.py` (skipping `thinking`/`reasoning`/`thought` blocks, preserving `text`/`output_text`/untyped text blocks) while retaining numeric usage and lightweight reasoning telemetry (`reasoning_tokens`, `reasoning_chars`, `reasoning_present` on both streaming and non-streaming responses so empty-content diagnostics stay accurate).
  - Explicitly prohibit heuristic regex stripping (e.g., `<think>...</think>`) on visible answer strings so answer content can never be accidentally corrupted; non-standard leaked text fails closed via strict JSON parsing.
  - Enforce in `utils/llm/client.py` and `research/company_profile/` (`task_entry.py`, `stage5_provider.py`, `workpaper_llm.py`, `workpaper_review.py`) that reasoning text is never written to receipt JSONs, checkpoints, workpaper artifacts, or logs, and never forwarded into `schema_repair`, source review, targeted repair, or enrichment prompts.
- **Compact JSON output format & metric-density specification (versioned prompt identity)**:
  - Under a new versioned workpaper processing identity (preserving legacy identities and saved-response hashes), require single-line minified JSON output (no indentation, no pretty-print newlines), omission of `null` / empty-list / default-value optional fields (auditing all local normalizers in `workpaper.py`, `stage5_provider.py`, and `workpaper_metric_format.py` to prevent 6.GP-style missing-default rejections), and core-first metric discipline.
- **Aggregate section-selection character budget coherent with per-section limits**:
  - Add a soft target (`35K–55K` chars) and normal multi-section aggregate cap (`80K` chars) in `workpaper_llm.py`: a single indivisible core subsection (`len == 1` and `<= max_section_characters`) proceeds directly without deadlocking, whereas multi-section selections (`len >= 2` and `> 80K`) trigger at most one bounded compression re-selection (using a distinct `request_id` with `WorkpaperGenerationMetadata.selection` bound to the final effective call) that MUST meet `<= 80K` or reduce to one valid subsection, failing closed otherwise.
- **Cap-aware truncation recovery without quality downgrade or aggregator starvation**:
  - Upgrade `LlmClient` `LlmResponseTruncatedError` handling so that: (1) if `effective_max_output_tokens < profile.max_output_tokens_cap`, escalate output tokens up to `max_output_tokens_cap` on clean base payload retries (keeping `reasoning_effort` unchanged); (2) if already at `profile.max_output_tokens_cap` AND the logical route has an eligible alternate member with an explicitly declared strictly higher cap (`alternate.max_output_tokens_cap > current.max_output_tokens_cap`, both `> 0`; never treating unset `0` as higher), skip redundant capped same-source retries and fail over immediately; otherwise preserve configured profile `max_retries` (allowing multi-upstream aggregators like `scorpio:deepseek-flash` to retry another backend).
- **Lineage-complete bounded two-phase split extraction fallback (4+4 elements)**:
  - When a full 8-element extraction still hits an upstream single-call physical output ceiling, execute a deterministic two-phase extraction fallback within `workpaper_llm.py` (Core 4 elements + Operating 4 elements over byte-identical `source_text` prefix for prompt-cache reuse), extend `WorkpaperGenerationMetadata` with backward-compatible optional `extraction_phases` lineage (keeping Phase A's real call in `extraction` without fabricating merged hashes, routing all usage/receipt/author consumers through a single `extraction_calls()` helper to prevent double counting or single-model misattribution across `workpaper.py`, `workpaper_llm.py`, `workpaper_review.py`, and `reads.py`), and fail closed if either phase fails.

## Capabilities

### New Capabilities
- `company-profile-output-budget-and-format`: Quality-first 5x–10x output, review, timeout, and company-level token budget expansion, minified/default-omitting workpaper JSON format & local normalizer safety, coherent aggregate section-selection budgeting, and lineage-complete bounded two-phase split extraction fallback for oversized annual reports.

### Modified Capabilities
- `common-llm-gateway`: Protocol-level ephemeral reasoning-text stripping (streaming, non-streaming, and structured `content` block lists without regex guessing); declarative per-profile `max_output_tokens_cap` and expanded `327_680` `LlmRunBudget` single-request output-token admission (superseding `optimize-llm-dual-pool-and-execution-constraints`'s `32_768` cap); cap-aware truncation recovery (escalate up to cap without downgrading `reasoning_effort`, fast-failover when a higher-cap alternate exists while preserving aggregator retries otherwise).

## Impact

- **Affected gateway & config owners**:
  - `config/13_llm.json`
  - `utils/llm/models.py`
  - `utils/llm/transport.py`
  - `utils/llm/client.py`
  - `utils/llm/budget.py`
  - `docs/development/common_llm_gateway_usage.md`
- **Affected company-profile owners**:
  - `research/company_profile/workpaper.py`
  - `research/company_profile/workpaper_llm.py`
  - `research/company_profile/workpaper_metric_format.py`
  - `research/company_profile/workpaper_review.py`
  - `research/company_profile/reads.py`
  - `research/company_profile/stage5_provider.py`
  - `research/company_profile/task_entry.py`
  - `research/company_profile/http_tasks.py`
  - `research/company_profile/reading_budget.py`
- **Tests**:
  - Unit tests under `tests/unit/test_utils/test_llm_*.py` and `tests/unit/test_research/test_company_profile_*.py` (offline fake-transport verification covering all positive/negative cases).
- **Explicit non-goals & protected invariants**:
  - Does NOT relax 95% core macro recall, 99% verified-object accuracy, source-binding, subject/period, or own-final verification standards.
  - Does NOT mutate existing historical results, frozen 6.GS failure records, main 99-company / 555-file research root, or authorize production/100-company rollout.
  - Keeps `restore-company-profile-llm-led-generalization` as the canonical product-acceptance change; supersedes only the `32_768` single-request output-token admission ceiling in `optimize-llm-dual-pool-and-execution-constraints`.
