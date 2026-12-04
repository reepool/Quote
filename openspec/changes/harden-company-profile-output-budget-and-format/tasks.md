## 1. Gateway Ephemeral Reasoning Discard & Output-Cap Plumbing

- [ ] 1.1 Update `utils/llm/transport.py` (`_send_json` and `_collect_openai_stream`) to strip `reasoning_content` and `reasoning` text fields from `choices[*].message` before returning `TransportResponse.data`, while preserving numeric `usage.completion_tokens_details.reasoning_tokens` and stream telemetry (`reasoning_chars`, `reasoning_present`).
- [ ] 1.2 Add declarative `max_output_tokens_cap: int = 0` to `LlmProfile` in `utils/llm/models.py` (with validation rejecting booleans, negatives, non-integers, and `0 < max_output_tokens_cap < min_output_tokens`), include it in `safe_dict()` and route fingerprint contracts, and update `utils/llm/client.py` to compute `effective_max_output_tokens` via floor + cap clamping without modifying `reasoning_effort` or `disable_thinking`.
- [ ] 1.3 Upgrade `LlmResponseTruncatedError` recovery in `utils/llm/client.py` to escalate `max_output_tokens` up to `profile.max_output_tokens_cap` on clean base payload retries (preserving `reasoning_effort`), and fast-failover to another eligible pool member instead of burning identical retries once already at `profile.max_output_tokens_cap`.
- [ ] 1.4 Verify `LlmClient._repair_payload` and `LlmResponse` expose only visible `raw_content` / validated `data` and never propagate reasoning text into subsequent retry, repair, or downstream contexts.

## 2. 5x-10x Budget Expansion & Cross-Source Configuration Alignment

- [ ] 2.1 Raise `LlmRunBudget` single-request output-token admission ceiling in `utils/llm/budget.py` for `company_profile_workpaper_development.2026-11-11` from hard-coded `32_768` to support expanded 5x-10x output budgets (up to `327_680`) while preserving fail-closed total-token, request-count, payload-byte, recovery-count, and deadline enforcement.
- [ ] 2.2 Raise per-company task token budget ceiling in `research/company_profile/task_entry.py` from `3_000_000` to at least `15_000_000` (supporting `5_000_000-10_000_000` per-company budgets), and remove hard-coded `12000` extraction output-token overrides so versioned processing identities govern extraction budgets.
- [ ] 2.3 Confirm verified maximum `max_completion_tokens` ceilings for enabled `shared_semantic` concrete profiles (`scorpio:deepseek-flash`, `zai:glm-5.3-flash`, `deepseek:deepseek-flash`), align `min_output_tokens`, `max_output_tokens_cap`, and extended `attempt_timeout_seconds` / `timeout_seconds` in `config/13_llm.json` without lowering `reasoning_effort`, and update `docs/development/common_llm_gateway_usage.md`.
- [ ] 2.4 Align `research/company_profile/reading_budget.py` reservation calculations with both `min_output_tokens` and `max_output_tokens_cap` across pool profiles.

## 3. Compact JSON Output Format & Aggregate Section-Selection Budget

- [ ] 3.1 Add a new versioned workpaper processing identity flag in `research/company_profile/workpaper_llm.py` and `research/company_profile/stage5_provider.py` that enables tiered 5x-10x extraction `max_output_tokens` (`60_000` standard / `120_000` for long `source_text > 40_000` chars) while preserving all legacy identities and saved-response hashes unchanged.
- [ ] 3.2 Add versioned compact extraction instructions in `research/company_profile/workpaper_llm.py` enforcing single-line minified JSON (no indentation/formatting newlines), omission of `null` / empty-list / default-valued optional fields, and core-first metric discipline (avoiding full auxiliary detail-table expansion while recording omitted tables in `limitations`), without relaxing local Pydantic, source-literal, subject/period, or review constraints.
- [ ] 3.3 Implement aggregate selected-section character budgeting (`max_selected_total_characters`, default `80_000`, soft prompt target `35_000-55_000`) in `research/company_profile/workpaper_llm.py` with bounded re-selection or fail-closed handling when combined selected sections exceed the cap.
- [ ] 3.4 Verify `research/company_profile/task_entry.py` (`_TaskReceiptTransport`) and `stage5_provider.py` (`workpaper_receipts`) never write `reasoning_content` or `reasoning` text to persisted receipts, checkpoints, or workpaper artifacts.

## 4. Bounded Two-Phase Split Extraction Fallback

- [ ] 4.1 Implement a bounded two-phase split extraction fallback (Phase A: `business_structure`, `products_services`, `revenue_model`, `scale_and_mix`; Phase B: `operations_and_inputs`, `customers_channels_markets`, `operating_drivers`, `material_changes` plus optional `company_features`/`supply_chain`) in `research/company_profile/workpaper_llm.py` triggered when single-call extraction exhausts gateway truncation recovery within remaining company budget.
- [ ] 4.2 Guarantee byte-identical `source_text` and `reading_scope` prefixes across Phase A and Phase B for upstream prompt-cache reuse, deterministic merge into one standard `WorkpaperDraftResponse` with complete per-call lineage/usage attribution, and fail-closed rejection if either phase fails or truncates.

## 5. Offline Verification & Re-Verification Readiness

- [ ] 5.1 Add gateway unit tests under `tests/unit/test_utils/` covering non-streaming and streaming reasoning-text stripping, `max_output_tokens_cap` floor/cap clamping and validation errors, expanded `LlmRunBudget` admission, and `LlmResponseTruncatedError` cap-escalation vs. fast-failover behavior (asserting `reasoning_effort` is never lowered).
- [ ] 5.2 Add company-profile unit and fake-transport tests under `tests/unit/test_research/` covering tiered 5x-10x extraction output budgets, `5M-10M` per-company `task_entry` budgets, minified/default-omitting JSON validation parity, aggregate section-selection budget enforcement, two-phase 4+4 split merge and partial-failure fail-closed behavior, receipt reasoning-free assertions, and legacy identity backward compatibility.
- [ ] 5.3 Run targeted `pytest` suites, `openspec validate harden-company-profile-output-budget-and-format --strict`, and confirm zero regressions on existing 99-company / 555-file read/export/API projections before requesting a bounded live re-verification card on `601169.SH` and `600755.SH`.
