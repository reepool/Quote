## 1. Provider Output Budget Governance

- [x] 1.1 Add `max_output_tokens_field` to LLM profiles with safe validation, backward-compatible serialization, and configuration documentation
- [x] 1.2 Emit the configured token field in provider payloads and add `provider_output_budget_exceeded` response warnings with redacted logs
- [x] 1.3 Configure `semantic_extraction` for `max_completion_tokens` and add focused gateway/config regression tests

## 2. CNInfo Schema and Machine Rework

- [x] 2.1 Bound the company-action schema and canonicalize economic units, currencies, related dates, evidence, conflicts, and text lengths
- [x] 2.2 Add deterministic normalization for safe aliases without inventing dates, values, or evidence
- [x] 2.3 Correct share-reform mixed-distribution compatibility and distinguish related semantic dates from true same-role conflicts
- [x] 2.4 Derive review tier, gate signature, and review reasons for machine rework, quick review, and deep review
- [x] 2.5 Add frozen tests for the `600108.SH` failure signature, unit repair, legitimate related dates, and hard evidence conflicts

## 3. Actionable Review Queue

- [x] 3.1 Add database operations that select the latest analysis and join observation, announcement, artifact, page, and prior-review lineage
- [x] 3.2 Add paginated review-card API filters for tier, gate/signature, source/action/event type, instrument, validation status, and reviewed state
- [x] 3.3 Keep machine-rework records out of the default human queue and add compact evidence/usage/version response tests

## 4. Corrected and Batch Review

- [x] 4.1 Extend single review to accept bounded corrected fields for manual-required analyses and rerun schema plus archived-evidence gates
- [x] 4.2 Persist original/corrected results, pre/post gates, reviewer, evidence, and version lineage without modifying raw observations
- [x] 4.3 Add a maximum-100 item-isolated batch review operation and prohibit batch resolution of deep-review items
- [x] 4.4 Add API and business tests for valid correction, unsupported quote, partial batch failure, deep-review rejection, and resolved overlay isolation

## 5. Operations and Documentation

- [x] 5.1 Add scheduler/report aggregates for review tiers, gate signatures, token totals, budget overruns, latency, and continuation state
- [x] 5.2 Add review queue and batch-review operating examples plus rollout, cost, and quality gates to the development documentation
- [x] 5.3 Update manual task reports and logs so operators can distinguish machine rework from actual human workload

## 6. Verification

- [x] 6.1 Run common LLM gateway, CNInfo adapter, database, API, scheduler, logging, and factor-boundary regression tests
- [x] 6.2 Run syntax, JSON, diff, source-isolation, secret-redaction, and unrelated-worktree checks
- [x] 6.3 Review the completed change against the OpenSpec scenarios and document any live-provider validation still requiring an operator-approved paid call

## 7. Review Follow-up Fixes

- [x] 7.1 Persist review, resolved terms, and effective-date evidence in one transaction
- [x] 7.2 Reject corrected evidence that is not linked to the reviewed source event
- [x] 7.3 Preserve existing non-failed analyses when a same-input retry fails
- [x] 7.4 Push review queue JSON filters, ordering, counts, and pagination into SQLite
