## ADDED Requirements

### Requirement: Versioned extraction and source-review prompts SHALL explicitly enforce disclosure-status fidelity and approximate qualifier preservation
Under the opt-in `v11` section-guide / `v19` source-review processing identity (`company_profile_section_guide.2026-12-06.focused-review.v11` and `company_profile_workpaper_review.v19.focused-source-review`), both extraction instructions (`workpaper_llm.py`) and source-review/repair/verification instructions (`workpaper_review.py`) MUST explicitly include two general, company-agnostic semantic rules that were previously omitted from compact `v10`/`v18` paths:
1. **Disclosure applicability state is not economic absence**: A disclosure item marked `不适用` (or equivalent applicability checkbox) establishes only that disclosure-item status; it MUST NOT be expanded into a categorical claim that no major business/product/service change or event occurred unless the cited source explicitly states that economic conclusion. During source review, unconfirmed expansion from `不适用` MUST be flagged for narrowing to the source-native disclosure status or explicit local uncertainty limitation.
2. **Source-native approximate and boundary qualifiers MUST be preserved**: When the cited source or fact prose qualifies a numeric value with approximation or boundary wording (such as `约`, `近`, `超`, `超过`, `突破`, `左右`, `以上`), both `raw_value` and `qualifier` MUST preserve that qualification (`approximate` or `greater_than`) and MUST NOT silently strip the qualifier to `qualifier="exact"`. In extraction minified-output instructions, optional default omission MUST explicitly clarify that non-`exact` qualifiers MUST NEVER be omitted and `raw_value` MUST keep its literal approximation prefix.
3. **Legacy identity isolation**: Legacy processing identities (`v8`/`v9`/`v10` and `v15`–`v18`) MUST preserve their exact historical prompt text, schema versions, and hash lineage unchanged.

#### Scenario: New v11/v19 review wire includes both restored semantic rules
- **WHEN** `review_workpaper` constructs the initial review, repair, and final verification requests under the `v11`/`v19` processing identity
- **THEN** the sent system instructions explicitly contain both the `不适用` disclosure-status anti-expansion rule and the `近/约/超/突破` approximate/bound qualifier preservation rule
- **AND** existing own-bound-citation verification instructions (`EVIDENCE_REVIEW_INSTRUCTIONS`) remain intact

#### Scenario: Legacy v10/v18 replay retains exact historical instructions
- **WHEN** a caller executes or replays a workpaper under the legacy `v10`/`v18` identity
- **THEN** the generated prompt text and request hash remain byte-identical to pre-change behavior

### Requirement: Focused source review SHALL decompose monolithic initial review into evidence-anchored fact shards and one macro core-omission check
Under the opt-in `v19` focused source-review policy (`workpaper_review.py`), initial source review MUST NOT require a single LLM call to audit 40–80+ facts and 70–100+ metrics against an entire ~100,000-character packet simultaneously when the draft exceeds a configurable shard threshold (default `focused_review_shard_size = 10` facts). Instead, within the same single review stage (without adding a third review round or multi-model voting loop), `workpaper_review.py` SHALL execute:
1. **Evidence-anchored fact/metric verification shards**: Partition draft facts deterministically (preserving element/fact order) into bounded shards of at most `focused_review_shard_size` facts (configurable, default 8–12). Each shard request SHALL supply ONLY:
   - the shard's own facts and `fact_hashes`,
   - the `SectionPacket` subset containing ONLY the `evidence_ids` actually cited by facts in that shard plus compact report-local definitions (if present in the selected packet), explicitly omitting uncited packet pages so the reviewer cannot hallucinate own-citation support from adjacent uncited pages, and
   - any scoped `source_validation_feedback` diagnostics applicable to facts in that shard.
2. **One lightweight macro core-omission review**: Execute one bounded macro check over the selected section packet and a compact summary index of draft facts (fact ID, element, concise text summary, status, and author limitations—omitting dense metric arrays) to assess:
   - whether the three core business questions (main business, products/services, earning mechanisms) and major income composition have material omissions,
   - whether draft `limitations` contradict supplied source text, and
   - optional `source_requests` / `source_request_outcomes` when `source_acquisition_policy` is enabled.
3. **Deterministic aggregation into the existing review contract**: Merge all shard findings and macro findings deterministically into one standard `WorkpaperSubjectReviewResponse` / `WorkpaperQualityReview` (de-duplicating finding IDs with shard prefixes, verifying `reviewed_fact_ids` covers 100% of draft facts exactly once across shards, and preserving all local `metric_limit` and `subject_scope_limit` hash/index checks).
4. **Unchanged downstream single-repair and own-final contract**: Downstream targeted repair MUST remain at most one merged `repair_profile_workpaper` call followed by its own `verify_profile_workpaper_repair` call; no additional automatic review loop is permitted.
5. **Complete lineage and fail-closed partial handling**: Every shard call and macro call MUST be recorded in `WorkpaperQualityReview.calls` with its own real `request_id`, `model`, `source_label`, `reasoning_effort`, `usage`, and `response_hash` (never fabricating a synthetic merged receipt or double-counting tokens). If any shard fails or violates the `reviewed_fact_ids` coverage contract, the review MUST mark the chain `incomplete`/`failed` fail-closed and MUST NOT silently certify unchecked facts as reviewed.

#### Scenario: Evidence-anchored shard isolates missing own-page citation without uncited page bleed
- **WHEN** a draft contains fact `oi-n03` mentioning a customer-service center that appears only on `source-0047/p51` while `oi-n03.evidence_ids` cites only `["source-0046"]` (`p50`)
- **THEN** the focused review shard containing `oi-n03` supplies `source-0046` (and compact report definitions if present) and excludes `source-0047`
- **AND** the reviewer evaluates `oi-n03` strictly against its own bound evidence rather than seeing `p51` in the same prompt

#### Scenario: Focused review shards and macro check aggregate deterministically into one review contract
- **WHEN** a 44-fact, 98-metric draft executes under `v19` focused source review with shard size `10`
- **THEN** `workpaper_review.py` dispatches 5 evidence-anchored shards plus 1 macro core-omission check, verifies that the union of shard `reviewed_fact_ids` equals all 44 draft fact IDs without duplicates or omissions, merges findings deterministically, and executes at most one merged repair and one own-final verification
- **AND** `WorkpaperQualityReview.calls` records every shard, macro, repair, and final call with exact receipt lineage and zero double-counting

#### Scenario: Single shard failure fails closed without certifying unchecked facts
- **WHEN** shard 3 of 5 fails due to provider timeout or schema contract error
- **THEN** `review_workpaper` marks the review `incomplete` or `failed`, preserves partial diagnostics and completed shard receipts without promoting unchecked shard facts as `reviewed`, and keeps the original draft queryable under existing restricted projections

#### Scenario: Small drafts below shard threshold avoid unnecessary extra calls
- **WHEN** a draft or targeted enrichment packet contains at most `focused_review_shard_size` facts (e.g., 7 facts) and compact source text
- **THEN** focused review runs one evidence-anchored shard (or retains single-call review when all packet evidence is already cited by that shard) without multiplying calls unnecessarily

### Requirement: Pre-review validation SHALL emit narrow deterministic literal-consistency advisory diagnostics without rewriting content
Under the opt-in `v19` focused source-review policy, the local program pre-check (`_source_validation_feedback` in `workpaper_review.py` / helper in `workpaper.py`) SHALL inspect each draft fact before initial review and emit two additional purely literal, company-agnostic diagnostic entries inside `source_validation_feedback` (explicitly marked `trust: "untrusted_program_diagnostics_not_source_evidence"`):
1. **`metric_qualifier_mismatch`**: Emit when a `WorkpaperMetric` has `qualifier == "exact"` and its `raw_value` has no approximation/bound prefix, while the enclosing fact's `text` or its bound `evidence_ids` source text contains an explicit approximation/bound qualifier (`约`, `近`, `超`, `超过`, `突破`, `左右`, `以上`) directly adjacent to that metric's numeric literal. The diagnostic SHALL include `fact_id`, `metric_index`, `raw_value`, and the matched literal snippet.
2. **`disclosure_na_expansion_risk`**: Emit when a fact's `text` asserts categorical absence of major business/product/service changes (such as `未发生重大变化` or `未发生重大调整`) while its bound `evidence_ids` source text contains `不适用` and does NOT contain that literal no-change phrase. The diagnostic SHALL include `fact_id`, `evidence_ids`, and the reason.
3. **Strict non-mutation and advisory-only boundary**: The program MUST NOT automatically edit fact prose, mutate `qualifier`, fill or delete metric values, quarantine valid facts solely on an advisory signal, or inject company/industry whitelists. Final semantic disposition (`correct`, `limit_metrics`, `quarantine`, `human_review`, or valid retention) MUST remain with the LLM source review and existing independent review rules.

#### Scenario: Literal approximate qualifier mismatch is surfaced as advisory feedback
- **WHEN** fact `F-OD-02` contains prose `"占整体约64%"` and cited source `"约64%"`, while `metrics[4]` has `raw_value="64%"` and `qualifier="exact"`
- **THEN** `_source_validation_feedback` emits a `metric_qualifier_mismatch` diagnostic referencing `fact_id="F-OD-02"` and `metric_index=4` inside `source_validation_feedback`
- **AND** the original fact text and metric fields remain unmodified prior to LLM review

#### Scenario: Disclosure N/A expansion risk is surfaced without mutating supported clauses
- **WHEN** fact `MC-N1` contains `"报告期内公司业务、产品或服务未发生重大变化或调整"` while its bound source `source-0030` contains only `"不适用"` for that disclosure item without literal `"未发生重大变化"` wording
- **THEN** `_source_validation_feedback` emits a `disclosure_na_expansion_risk` diagnostic for `MC-N1`
- **AND** the diagnostic does not alter `MC-N1` or reject separately supported subsidiary-consolidation clauses in the same fact

#### Scenario: Legitimate exact metrics and explicit source-stated no-change prose produce zero spurious advisories
- **WHEN** a fact cites source text that literally states `"占整体64%"` without an approximation word, or literally states `"报告期内公司主营业务未发生重大变化"`
- **THEN** neither `metric_qualifier_mismatch` nor `disclosure_na_expansion_risk` is emitted for that fact

### Requirement: Cross-stage workpaper requests SHALL place immutable source context in a stable prompt prefix to enable upstream prompt caching
Under the `v11`/`v19` processing identity, `stage5_provider.py` and `workpaper_review.py` SHALL structure messages for multi-call stages that share the same immutable selected source packet (macro omission review, merged repair, and own-final verification) so that:
1. The immutable system schema/rules and immutable `source_text` (plus static report identity) appear in a byte-identical prefix before stage-specific variable inputs (`draft`, `repair_targets`, `repaired_facts`, `findings`).
2. `source_text` MUST remain marked and framed as untrusted source data per the gateway's untrusted-input safety contract (never treated as executable instructions).
3. Legacy `v10`/`v18` request message structures MUST remain unchanged for historical replay compatibility.

#### Scenario: Repair and final verification share byte-identical source prefix
- **WHEN** a `v19` run executes macro review, merged repair, and final verification over the same selected section packet
- **THEN** the immutable `source_text` message block preceding the variable stage payload is byte-identical across those stages
- **AND** the gateway's untrusted-input safety validation passes without weakening prompt-injection protections

### Requirement: Bounded offline and live comparison verification SHALL guard promotion without modifying historical records or production permissions
Verification of this change MUST follow a two-step bounded protocol aligned with project acceptance governance:
1. **Mandatory zero-call offline gate**: Before any live LLM call is authorized, unit and fake-transport vertical-slice tests MUST prove `v11`/`v19` prompt presence, shard partitioning/isolation (uncited pages excluded from shards), deterministic aggregation, `metric_qualifier_mismatch` & `disclosure_na_expansion_risk` positive/negative cases, stable cache-prefix byte equality, legacy `v10`/`v18` backward compatibility, and zero writes to the main 119-company / 601-file research store.
2. **Optional bounded live comparative re-check (explicit user authorization required)**: Any live A/B comparison on the frozen 6.GX six-report inputs MUST be gated behind a separate explicit user execution & budget authorization, MUST run in an isolated `QuoteBak` root with zero writes to the main 119/601 store or historical 6.GX scores, and MUST report the four proved-error targets, four N/A disclosure targets, 24 positive controls, actual model heterogeneity, token/cache/reasoning breakdown, and wall-clock latency side-by-side against the frozen 6.GX baseline.

#### Scenario: Offline engineering completion does not trigger live calls or alter main store
- **WHEN** all offline implementation and regression tasks in this change complete
- **THEN** zero live LLM calls are sent, main 119/601 research files and historical 6.GX/6.GV scores remain byte-identical, and production status remains `not_authorized`
