## ADDED Requirements

### Requirement: Versioned extraction and source-review prompts SHALL restore general semantic fidelity rules and inherit all v10/v18 capabilities
Under the opt-in `v11` section-guide / `v19` source-review processing identity (`company_profile_section_guide.2026-12-06.focused-review.v11` and `company_profile_workpaper_review.v19.focused-source-review`), both extraction instructions (`workpaper_llm.py`) and source-review/repair/verification instructions (`workpaper_review.py`) MUST preserve configured `high`/`xhigh` reasoning depth (never lowering `reasoning_effort` or enabling `disable_thinking`), inherit every existing `v10`/`v18` capability, and explicitly include two general, company-agnostic semantic rules previously lost during prompt compaction:
1. **Disclosure applicability state is not economic absence**: A disclosure item marked `不适用` (or equivalent applicability checkbox) establishes only that disclosure-item status; it MUST NOT be expanded into a categorical claim that no major business/product/service change or event occurred unless the cited source explicitly states that economic conclusion. During source review, unconfirmed expansion from `不适用` MUST be flagged for narrowing to the source-native disclosure status or explicit local uncertainty limitation.
2. **Source-native approximate and boundary qualifiers MUST be preserved**: When the cited source or fact prose qualifies a numeric value with approximation or boundary wording (such as `约`, `近`, `超`, `超过`, `突破`, `左右`, `以上`), both `raw_value` and `qualifier` MUST preserve that qualification (`approximate` or `greater_than`) and MUST NOT silently strip the qualifier to `qualifier="exact"`. In extraction minified-output instructions, optional default omission MUST explicitly clarify that non-`exact` qualifiers MUST NEVER be omitted and `raw_value` MUST keep its literal approximation prefix.
3. **Complete v10/v18 inheritance via centralized version helpers**: `v11`/`v19` MUST inherit `v10`/`v18` table-column uncertainty framing, report-definition indexing (`include_report_definitions`), own-bound citation checks (`EVIDENCE_REVIEW_INSTRUCTIONS`), `subject_scope_limit`, `limit_metrics`, `owner_binding`, and `source_spelling_v24` through centralized policy-family helpers/sets across `workpaper.py`, `workpaper_llm.py`, `workpaper_review.py`, and `workpaper_delivery.py` so no version allowlist silently drops an existing check.
4. **Legacy identity isolation**: Legacy processing identities (`v8`/`v9`/`v10` and `v15`–`v18`) MUST preserve their exact historical prompt text, schema versions, and hash lineage unchanged.

#### Scenario: New v11/v19 review wire includes both restored rules and full v10/v18 inheritance
- **WHEN** `review_workpaper` constructs initial review, repair, and final verification requests under the `v11`/`v19` processing identity
- **THEN** the sent instructions explicitly contain both the `不适用` disclosure-status anti-expansion rule and the `近/约/超/突破` approximate/bound qualifier preservation rule
- **AND** own-bound citation rules, table-column uncertainty framing, report-definition indexing, `subject_scope_limit`, `owner_binding`, and `source_spelling_v24` are all active identically to `v10`/`v18`

#### Scenario: Legacy v10/v18 replay retains exact historical instructions
- **WHEN** a caller executes or replays a workpaper under the legacy `v10`/`v18` identity
- **THEN** the generated prompt text and request hash remain byte-identical to pre-change behavior

### Requirement: Focused source review SHALL decompose monolithic initial review into evidence-anchored fact shards and one macro check while supplying the full packet to repair and final verification
Under the opt-in `v19` focused source-review policy (`workpaper_review.py`), initial source review MUST NOT force a single LLM call to audit 40–80+ facts and 70–100+ metrics against an entire ~100,000-character packet when the draft exceeds `focused_review_shard_size` (default `10` facts). Instead, within the same single review stage (without adding a third review round or multi-model voting loop, and without lowering `reasoning_effort`), `workpaper_review.py` SHALL execute:
1. **Evidence-anchored fact/metric verification shards**: Partition draft facts deterministically (preserving element/fact order) into bounded shards of at most `focused_review_shard_size` facts. Each shard request (`request_id = f"{work_id}:workpaper:review:shard-{i:02d}"`) SHALL supply ONLY:
   - the shard's own facts and `fact_hashes`,
   - the `SectionPacket` subset containing ONLY the `evidence_ids` actually cited by facts in that shard plus compact report-local definitions (bounded section entries whose `section_path` denotes definitions/glossary), explicitly excluding uncited business pages so the reviewer cannot hallucinate own-citation support from adjacent uncited pages, and
   - any scoped `source_validation_feedback` diagnostics applicable to facts in that shard.
2. **One lightweight macro core-omission review**: Execute one bounded macro check (`request_id = f"{work_id}:workpaper:review:macro"`) over the complete selected `SectionPacket` and a compact draft summary (each fact's `fact_id`, `element`, `period`, `subject_scope`, concise `text`, and author `limitations`, omitting dense `metrics[]` and `fact_hashes`) to assess:
   - material omissions in the three core business questions (main business, products/services, earning mechanisms) and major income composition,
   - contradictions between draft `limitations` and supplied source text, and
   - optional `source_requests` / `source_request_outcomes` when `source_acquisition_policy` is enabled.
3. **Deterministic aggregation and full-packet repair/final closure**: Merge all shard findings and macro findings deterministically into one standard `WorkpaperSubjectReviewResponse` / `WorkpaperQualityReview` (prefixing `finding_id` deterministically per shard/macro, verifying `reviewed_fact_ids` covers 100% of draft facts exactly once across shards, and preserving all local `metric_limit` and `subject_scope_limit` hash/index checks). Downstream targeted repair (`repair_profile_workpaper`, at most one merged call) and own-final verification (`verify_profile_workpaper_repair`, one call) MUST receive the **complete selected `SectionPacket`** so missing adjacent-page citations detected by an isolated shard (such as `oi-n03` missing `p51`) can be accurately rebound from the selected packet rather than forcing deletion of supported facts.
4. **Complete dynamic receipt lineage, downstream read compatibility, and fail-closed semantics**:
   - Every shard call and macro call MUST be recorded in `WorkpaperQualityReview.calls` with its own real `request_id`, actual read `section_ids`/`physical_pages`, `model`, `source_label`, `reasoning_effort`, `usage`, and `response_hash` (zero fabricated merged calls, zero double-counting). Dynamic `call_ids` in `review_workpaper` MUST include all shard, macro, repair, and verification `request_id` values so no receipt is silently dropped.
   - Downstream consumers (`workpaper_delivery.py` `project_workpaper_delivery`, `workpaper_source_requests.py` `source_checked_fact_hashes` / `validated_source_request_outcomes`, `workpaper_review.py` `plan_review_follow_up` / `prepare_review_recovery` / `_inherit_current_review_guards`, and `reads.py` `workpaper_summary`) MUST validate `v19` sharded initial reviews via one shared helper: requiring the macro call (covering full packet `section_ids`/`physical_pages`) and all shard calls (collectively covering every cited fact evidence and accepted/stop) rather than requiring a single `review_profile_workpaper` call to equal all packet pages, and exposing `review_models` in `reads.py` when load-balanced shards execute across multiple models.
   - If any shard or macro call fails or violates `reviewed_fact_ids` coverage, `review_workpaper` MUST fail closed (`incomplete`/`failed`) without promoting unchecked facts as reviewed; legacy `v10`/`v18` single-call validation and resume paths MUST remain unchanged.
   - `task_entry.py` / `CompanyProfileTaskPlan.v2` validation for `v19` plans MUST align per-company `physical_requests` budgeting with sharded logical calls (`ceil(facts / shard_size) + 1 + 2` plus failover headroom) rather than failing on legacy 12-request caps.

#### Scenario: Evidence-anchored shard isolates missing own-page citation and full-packet repair rebinds it
- **WHEN** a draft contains fact `oi-n03` mentioning a customer-service center that appears only on `source-0047/p51` while `oi-n03.evidence_ids` cites only `["source-0046"]` (`p50`)
- **THEN** the focused review shard containing `oi-n03` supplies `source-0046` (plus compact definitions if present) and excludes `source-0047`, allowing initial review to flag the missing own citation
- **AND** the subsequent merged `repair_profile_workpaper` and `verify_profile_workpaper_repair` receive the complete selected `SectionPacket` (including `source-0047/p51`) so repair can bind `["source-0046", "source-0047"]` and pass own-final verification

#### Scenario: Downstream delivery and read summaries accept v19 sharded calls and report multi-model attribution
- **WHEN** a 44-fact draft completes `v19` focused review via 5 evidence-anchored shards (3 on `grok-4.7`, 2 on `gpt-6.2-sol`) plus 1 macro check, 1 merged repair, and 1 own-final verification
- **THEN** all 8 calls and receipts are retained in `WorkpaperQualityReview.calls` and returned `receipts` with zero dropped receipts and zero token double-counting
- **AND** `project_workpaper_delivery` and `source_checked_fact_hashes` recognize the completed `v19` review set without downgrading facts to `pending`
- **AND** `reads.py` `workpaper_summary` exposes both actual review models in `review_models` rather than reporting only the first shard's model

#### Scenario: Single shard failure fails closed without certifying unchecked facts
- **WHEN** shard 3 of 5 fails due to provider timeout or schema contract error
- **THEN** `review_workpaper` marks the review `incomplete` or `failed`, preserves completed shard receipts and failure diagnostics without promoting unchecked shard facts as `reviewed`, and keeps the original draft queryable under existing restricted projections

#### Scenario: Small drafts below shard threshold avoid unnecessary extra calls
- **WHEN** a draft or targeted enrichment packet contains at most `focused_review_shard_size` facts and compact source text
- **THEN** focused review runs one evidence-anchored shard (skipping redundant sharding) while keeping the same contract and lineage rules

### Requirement: Pre-review validation SHALL emit narrow deterministic literal-consistency advisory diagnostics without rewriting content
Under the opt-in `v19` focused source-review policy, the local program pre-check (`collect_literal_consistency_advisories` in `workpaper.py`, surfaced via `_source_validation_feedback` in `workpaper_review.py`) SHALL inspect each draft fact before initial review and emit two purely literal, company-agnostic diagnostic entries inside `source_validation_feedback` (explicitly marked `trust: "untrusted_program_diagnostics_not_source_evidence"`):
1. **`metric_qualifier_mismatch`**: Emit when a `WorkpaperMetric` has `qualifier == "exact"` and its `raw_value` has no approximation/bound prefix, while the enclosing fact's `text` or its bound `evidence_ids` source text contains an explicit approximation/bound qualifier (`约`, `近`, `超`, `超过`, `突破`, `左右`, `以上`) directly adjacent to that metric's numeric-and-unit literal AND the same fact prose does not separately contain an unqualified exact occurrence of that same numeric-and-unit literal. The diagnostic SHALL include `fact_id`, `metric_index`, `raw_value`, and the matched literal excerpt.
2. **`disclosure_na_expansion_risk`**: Emit when a fact's `text` asserts categorical absence of major business/product/service changes (such as `未发生重大变化` or `未发生重大调整`) while its bound `evidence_ids` source text contains `不适用` and does NOT contain that literal no-change phrase. The diagnostic SHALL include `fact_id`, `evidence_ids`, and the reason.
3. **Strict non-mutation and advisory-only boundary**: The program MUST NOT automatically edit fact prose, mutate `qualifier`, fill or delete metric values, quarantine valid facts solely on an advisory signal, or inject company/industry whitelists. Final semantic disposition MUST remain with the LLM source review and existing independent review rules.

#### Scenario: Literal approximate qualifier mismatch is surfaced as advisory feedback
- **WHEN** fact `F-OD-02` contains prose `"占整体约64%"` and cited source `"约64%"`, while `metrics[4]` has `raw_value="64%"` and `qualifier="exact"`
- **THEN** `_source_validation_feedback` emits a `metric_qualifier_mismatch` diagnostic referencing `fact_id="F-OD-02"` and `metric_index=4` inside `source_validation_feedback`
- **AND** the original fact text and metric fields remain unmodified prior to LLM review

#### Scenario: Disclosure N/A expansion risk is surfaced without mutating supported clauses
- **WHEN** fact `MC-N1` contains `"报告期内公司业务、产品或服务未发生重大变化或调整"` while its bound source `source-0030` contains only `"不适用"` for that disclosure item without literal `"未发生重大变化"` wording
- **THEN** `_source_validation_feedback` emits a `disclosure_na_expansion_risk` diagnostic for `MC-N1`
- **AND** the diagnostic does not alter `MC-N1` or reject separately supported subsidiary-consolidation clauses in the same fact

#### Scenario: Legitimate exact metrics and explicit source-stated no-change prose produce zero spurious advisories
- **WHEN** a fact cites source text that literally states `"占整体64%"` without an approximation word, or co-occurs with an unqualified exact `"64%"` in the same fact prose, or literally states `"报告期内公司主营业务未发生重大变化"`
- **THEN** neither `metric_qualifier_mismatch` nor `disclosure_na_expansion_risk` is emitted for that fact

### Requirement: Cross-stage workpaper requests SHALL place immutable source context in a stable prompt prefix to enable upstream prompt caching
Under the `v11`/`v19` processing identity, `stage5_provider.py` and `workpaper_review.py` SHALL structure messages for multi-call stages that share the same immutable selected source packet (macro omission review, merged repair, and own-final verification) so that:
1. The immutable system schema/rules and immutable `source_text` (plus static report identity) appear in a byte-identical prefix before stage-specific variable inputs (`draft_summary`, `repair_targets`, `repaired_facts`, `findings`).
2. `source_text` MUST remain marked and framed as untrusted source data per the gateway's untrusted-input safety contract (never treated as executable instructions).
3. Legacy `v10`/`v18` request message structures MUST remain unchanged for historical replay compatibility.

#### Scenario: Macro review, repair, and final verification share byte-identical source prefix
- **WHEN** a `v19` run executes macro review, merged repair, and final verification over the same selected section packet
- **THEN** the immutable `source_text` message block preceding the variable stage payload is byte-identical across those stages
- **AND** the gateway's untrusted-input safety validation passes without weakening prompt-injection protections

### Requirement: Bounded offline and live comparison verification SHALL guard promotion without modifying historical records or production permissions
Verification of this change MUST follow a two-step bounded protocol aligned with project acceptance governance:
1. **Mandatory zero-call offline gate**: Before any live LLM call is authorized, unit and fake-transport vertical-slice tests MUST prove `v11`/`v19` prompt presence and full `v10`/`v18` inheritance, shard partitioning/isolation (uncited pages excluded from shards while full packet is passed to repair/final), deterministic aggregation, downstream `project_workpaper_delivery` / `source_checked_fact_hashes` / `reads.py` compatibility, `metric_qualifier_mismatch` & `disclosure_na_expansion_risk` positive/negative cases, stable cache-prefix byte equality, legacy `v10`/`v18` backward compatibility, and zero writes to the main 119-company / 601-file research store.
2. **Optional bounded live comparative re-check (explicit user authorization required)**: Any live A/B comparison on the frozen 6.GX six-report inputs MUST be gated behind a separate explicit user execution & budget authorization, MUST run in an isolated `QuoteBak` root with zero writes to the main 119/601 store or historical 6.GX scores, and MUST report the four proved-error targets, four N/A disclosure targets, 24 positive controls, actual review models, `cached_tokens`/`reasoning_tokens` telemetry, real vs 503-released token ledger, and wall-clock latency side-by-side against the frozen 6.GX baseline.

#### Scenario: Offline engineering completion does not trigger live calls or alter main store
- **WHEN** all offline implementation and regression tasks in this change complete
- **THEN** zero live LLM calls are sent, main 119/601 research files and historical 6.GX/6.GV scores remain byte-identical, and production status remains `not_authorized`
