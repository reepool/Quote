## Context

CNInfo LLM analyses are persisted separately from governed resolved terms. Today every `validated_candidate` is classified as `quick_review`, and only an explicit review transaction can revalidate archived pages, select official date evidence, write resolved economic terms, and create governed effective-date evidence. That transaction already provides the correct safety boundary, but requiring a person to invoke it for every all-gates-passed result does not scale.

## Goals / Non-Goals

**Goals:**
- Automatically invoke the existing resolution transaction for demonstrably high-confidence, current-version analyses.
- Preserve the same archived-page revalidation, evidence lineage, idempotency, and atomic writes used by human review.
- Allow resumed analyses to be promoted without another LLM request.
- Keep uncertain cases visible in machine-rework, quick-review, or deep-review queues with explicit reasons.
- Report automatic promotion separately from analysis and manual review counts.

**Non-Goals:**
- Writing or rebuilding production adjustment factors.
- Modifying raw CNInfo observations.
- Automatically accepting OCR-derived evidence, stale analysis versions, non-final stages, conflicts, or prior human decisions.
- Removing the manual correction and rejection APIs.

## Decisions

1. **Reuse the existing review bundle transaction.** Automatic promotion will submit a system-owned `resolved` decision through the same DataManager method as manual review. This avoids a second persistence path and ensures the result is revalidated against archived official pages before resolved terms are written.

2. **Use an explicit, versioned eligibility policy.** Eligibility requires the current v3 schema and parser, `validated_candidate`, all deterministic gates passing, `all_gates_passed`, completed independent semantic verification, complete context, final `implemented` stage, confidence at or above 0.90, no conflict arrays, native usable text only, and deterministic official evidence for the selected effective date.

3. **Respect operator precedence.** Any existing review decision for the event blocks automatic promotion. Automatic processing never supersedes a human resolution, rejection, conflict, or manual-required decision.

   The precedence check is repeated inside the atomic review-bundle transaction after locking the underlying observation event. The earlier orchestration check remains only as a fast skip and reporting aid.

4. **Promote on new analysis and resume.** A newly persisted eligible analysis is promoted immediately. When `resume=true` finds an identical current analysis, the system evaluates and promotes it without calling the LLM again.

   Daily incremental selection excludes events that already have any review decision so resolved or rejected events cannot repeatedly occupy the bounded first batch. Historical offset-based manual runs retain the stable candidate set unless the operator explicitly enables this filter.

5. **Separate resolved overlays from factors.** Automatic promotion may write `corporate_action_resolution_reviews`, `corporate_action_resolved_terms`, and reviewed effective-date evidence. It must continue to report `raw_observation_modified=false` and `production_factor_modified=false`.

6. **Fail to review, not to production.** Eligibility or promotion failures leave the analysis in the review queue and are reported as promotion skips/failures; they do not weaken gates or write partial resolved state.

## Risks / Trade-offs

- **[Model confidence is not calibrated]** → Confidence is only one gate; exact official evidence, independent verification, deterministic derivation, and full local revalidation remain mandatory.
- **[A policy bug could promote a bad candidate]** → The existing review transaction performs a second full validation and atomic write, and no production factor is changed.
- **[Previously reviewed events could be overwritten]** → Any prior event-level review blocks automatic promotion.
- **[OCR may appear valid but contain transcription errors]** → Auto-promotion requires every used page to be native text with usable quality.
- **[Operational counts become confusing]** → Reports distinguish eligible, promoted, skipped, failed, and remaining manual-review tiers.

## Migration Plan

1. Deploy the eligibility helper, orchestration parameter, resume handling, reporting, and tests with auto-promotion enabled for non-dry runs.
2. Restart the application so scheduler parameters and policy code reload.
3. Run a bounded existing candidate with `resume=true` to verify promotion without an LLM call.
4. Expand bounded batches while monitoring promotion and exception counts.
5. Roll back by setting `auto_promote_validated=false`; existing resolved overlays remain auditable and can be superseded through the current review API.

## Open Questions

- Production-factor consumption of automatically resolved overlays remains a separate governed change after full-market validation.
