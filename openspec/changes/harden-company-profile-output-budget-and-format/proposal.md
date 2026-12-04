## Why

During the 6.GS fixed-20 live acceptance run (`workpaper-fixed20-live-source-follow-up-20261203`), two of the first five companies—Bank of Beijing (`601169.SH`) and Xiamen ITG (`600755.SH`)—produced zero draft profiles because extraction responses on `deepseek-v4-flash` hit the `32,768` `max_completion_tokens` ceiling (`finish_reason="length"`). That pushed the theoretical core-recall ceiling to `90%` (`< 95%`) and triggered an early stop for the remaining 15 companies.

Root-cause analysis of the original receipts (`original-evidence.tar.gz`) showed four compounding causes:
1. **Shared reasoning + output token ceiling too tight**: `deepseek-v4-flash` (`reasoning_effort="high"`) consumed `21,606` (`65.9%`) and `17,888` (`54.6%`) reasoning tokens out of `32,768`, leaving insufficient headroom for complete structured JSON output on dense financial/trading annual reports—while `workpaper_max_output_tokens` was only `12,000`, `LlmRunBudget` hard-capped single-request output admission at `32,768`, `task_entry.py` capped per-company task token budgets at `3,000,000`, and failover profiles (`semantic_extraction__zai`, `semantic_extraction__deepseek`) omitted `min_output_tokens`.
2. **Verbose pretty-printed JSON and table over-expansion**: Both failed drafts emitted 1,230–1,719 lines of 2-space indented JSON (`43.6%–43.7%` whitespace, 15K–20K pure indent spaces), repeated `null`/default optional fields, and expanded 89–114 granular metrics (`scale_and_mix` alone took ~20,000 chars each).
3. **Unbounded aggregate section-selection length**: Section selection checked only per-section `<= 160,000` chars without an aggregate character budget, allowing `601169.SH` to pull `112,383` chars (`36,481` prompt tokens, ~3.5x normal).
4. **Truncation recovery and reasoning hygiene gaps**: Even after 6.GS4 re-enabled `response_format="json_object"`, `LlmClient` still retries `LlmResponseTruncatedError` with the exact same capped payload, and non-streaming transport responses pass provider `reasoning_content` / `reasoning` fields straight into `TransportResponse.data` (which receipt writers persist to disk).

Per user direction, **output quality and full reasoning depth MUST NOT be sacrificed** (`reasoning_effort` MUST NOT be downgraded to `medium` or disabled). Instead, we must expand output and company-level token budgets by **5x–10x** (subject to explicit per-provider physical API caps), enforce strict **ephemeral reasoning discard** (never persisted to disk or passed across turns once a call finishes), tighten output format & section-selection hygiene, and provide bounded truncation escalation plus a two-phase split extraction fallback for oversized reports.

## What Changes

- **Quality-first 5x–10x token budget expansion with per-provider physical caps**:
  - Keep existing high-quality reasoning settings (`reasoning_effort="high"` / `"xhigh"`) unchanged; explicitly prohibit lowering reasoning effort or enabling `disable_thinking` as a truncation workaround for company-profile extraction or review.
  - Scale business-layer output-token budgets and per-company task token budgets by **5x–10x** relative to current baselines (`workpaper_max_output_tokens` from `12,000` baseline to tiered `60,000–120,000` for normal/long-text packets; per-company task token budget ceiling in `task_entry.py` raised from `3,000,000` to `15,000,000–20,000,000` to support `5,000,000–10,000,000` per-company budgets).
  - Add declarative `max_output_tokens_cap` on `LlmProfile` (`config/13_llm.json`, `utils/llm/models.py`) so each upstream source clamps wire `max_completion_tokens` to its verified real API ceiling (preventing HTTP 400 errors) while aligning `min_output_tokens` across all `shared_semantic` pool members (`scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`) to prevent budget drop on failover.
  - Raise `LlmRunBudget` single-request output-token admission ceiling in `utils/llm/budget.py` from hard-coded `32,768` to support configured expanded output budgets (up to `327,680` or profile-declared cap) and align `attempt_timeout_seconds` / `timeout_seconds` for longer high-output generations.
- **Strict ephemeral reasoning discard (no persistence, no cross-turn propagation)**:
  - Ensure both streaming (`_collect_openai_stream`) and non-streaming (`_send_json`) paths in `utils/llm/transport.py` strip `reasoning_content` / `reasoning` text from normalized response envelopes before returning `TransportResponse.data`, while preserving numeric telemetry (`usage.completion_tokens_details.reasoning_tokens`, `stream_summary.reasoning_chars`, `reasoning_present`).
  - Enforce in `utils/llm/client.py` and `research/company_profile/` (`task_entry.py`, `stage5_provider.py`, `workpaper_llm.py`, `workpaper_review.py`) that reasoning text is never written to receipt JSONs, checkpoints, workpaper artifacts, or logs, and never forwarded into `schema_repair`, source review, targeted repair, or enrichment prompts.
- **Compact JSON output format & metric-density specification (versioned prompt identity)**:
  - Under a new versioned workpaper processing identity (preserving legacy identities and saved-response hashes), require single-line minified JSON output (no indentation, no pretty-print newlines), omission of `null` / empty-list / default-value optional fields (already defaulted by `WorkpaperMetric` / `WorkpaperFact` Pydantic models), and core-first metric discipline (extract main business totals, top segment/product/region mixes, and material YoY figures rather than expanding full auxiliary balance-sheet/subsidiary detail tables into dozens of granular metric objects).
- **Aggregate section-selection character budget & guardrails**:
  - Add soft target (`35K–55K` chars) and explicit aggregate hard cap (configurable, default `75K–80K` chars for first-read selection) alongside existing per-section limits in `workpaper_llm.py`, preventing oversized multi-section packs like `601169.SH`'s `112K` chars while retaining compact income/segment definition pairing and honest `deferred` scope declarations.
- **Smart truncation recovery without quality downgrade**:
  - Upgrade `LlmClient` `LlmResponseTruncatedError` handling so that instead of resending an identical capped payload: (1) if the current effective output budget is below the selected profile's `max_output_tokens_cap`, escalate `max_output_tokens` up to that cap (keeping `reasoning_effort` unchanged) before retrying; (2) if already at the profile's `max_output_tokens_cap`, skip redundant identical retries on that same capped profile and surface `response_truncated` immediately for pool failover to another member with a higher cap or separate reasoning quota.
- **Bounded two-phase split extraction fallback for oversized reports**:
  - When an extraction still hits an upstream single-call physical output ceiling (or when a dense report exceeds a configurable split threshold), provide a deterministic two-phase extraction fallback within the same company-profile owner (`workpaper_llm.py`) that splits the 8 elements into two bounded 4-element calls sharing the identical `source_text` prefix (maximizing provider prompt-cache hits), merges them deterministically into one standard `WorkpaperDraftResponse`, and feeds the unified draft into the unchanged single source-review and delivery pipeline.

## Capabilities

### New Capabilities
- `company-profile-output-budget-and-format`: Quality-first 5x–10x output and company-level token budget expansion, minified/default-omitting workpaper JSON format & metric-density guidance, aggregate section-selection character budgeting, and bounded two-phase split extraction fallback for oversized annual reports.

### Modified Capabilities
- `common-llm-gateway`: Ephemeral reasoning-text stripping across both streaming and non-streaming transport/receipt/cross-turn boundaries; declarative per-profile `max_output_tokens_cap` and expanded `LlmRunBudget` single-request output-token admission; quality-preserving truncation recovery (escalate output cap up to profile ceiling or fast-failover without downgrading `reasoning_effort`).

## Impact

- **Affected gateway & config owners**:
  - `config/13_llm.json`
  - `utils/llm/models.py`
  - `utils/llm/transport.py`
  - `utils/llm/client.py`
  - `utils/llm/budget.py`
  - `docs/development/common_llm_gateway_usage.md`
- **Affected company-profile owners**:
  - `research/company_profile/workpaper_llm.py`
  - `research/company_profile/stage5_provider.py`
  - `research/company_profile/task_entry.py`
  - `research/company_profile/reading_budget.py`
- **Tests**:
  - Unit tests under `tests/unit/test_utils/test_llm_*.py` and `tests/unit/test_research/test_company_profile_*.py` (offline fake-transport verification covering all positive/negative cases).
- **Explicit non-goals & protected invariants**:
  - Does NOT relax 95% core macro recall, 99% verified-object accuracy, source-binding, subject/period, or own-final verification standards.
  - Does NOT mutate existing historical results, frozen 6.GS failure records, main 99-company / 555-file research root, or authorize production/100-company rollout.
  - Keeps `restore-company-profile-llm-led-generalization` as the canonical product-acceptance change; this change scopes the targeted engineering/gateway hardening required before re-verifying `601169.SH` and `600755.SH` and planning the next prospective 20-company run.
