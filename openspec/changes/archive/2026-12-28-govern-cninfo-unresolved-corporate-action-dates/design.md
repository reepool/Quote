## Context

The current CNInfo corporate-action stack already stores raw observations, candidate announcement evidence, immutable documents, LLM analyses, reviews, resolved terms, and resolved effective-date evidence. It also exposes separate manual tasks for announcement discovery, LLM resolution, and factor rebuild. What is missing is a stable event-level inventory and orchestration layer that can answer which dates are actually required, what stage every unresolved event has reached, and what should happen next.

The live database currently contains 381 unresolved SSE/SZSE events and 1,645 BSE rows with missing `ex_date`. BSE is outside the supported CNInfo source boundary and must not enter the resolution queue. Most optional nulls such as cash payment dates on non-cash actions or share-arrival dates on cash-only dividends are not factor blockers.

## Goals / Non-Goals

**Goals:**

- Define a versioned applicability policy for required, recommended, and inapplicable corporate-action dates.
- Maintain one auditable current governance state per CNInfo source event.
- Select deterministic bounded batches and pass exact event keys through discovery and LLM stages.
- Reuse existing official announcement, document, LLM validation, auto-promotion, and factor-rebuild paths.
- Distinguish resolved, candidate, rework, manual, conflict, non-effective, superseded, evidence-unavailable, retryable, and source-unsupported states.
- Support historical manual execution and future incremental execution with the same orchestration method.

**Non-Goals:**

- Do not request CNInfo BSE data or fill BSE CNInfo rows from TDX.
- Do not require every optional date field to be populated.
- Do not overwrite raw CNInfo observations or automatically edit their `ex_date`.
- Do not weaken official-evidence, exact-quote, semantic, or auto-promotion gates.
- Do not enable the incremental LLM scheduler by default or switch production factor reads.

## Decisions

### Use a versioned applicability policy

A pure business helper classifies date fields by source profile and action type. `effective_date` is required for effectful dividend, distribution, bonus, capitalization, mixed distribution, and rights events. `record_date`, `pay_date`, and `share_arrival_date` are supporting or conditional fields and do not independently block factor derivation. Unsupported BSE observations are reported separately.

This avoids using null counts as a data-quality proxy and keeps the policy testable without database or network access.

### Add one current governance-state table

Add `corporate_action_resolution_states`, keyed by instrument and source event. It stores the applicability policy version, resolution state, terminal flag, reason, next action, candidate count, latest analysis/review identity, resolved date, attempt timestamps, run identity, and bounded diagnostics JSON.

The table is a materialized operational projection, not a new source of financial facts. Raw observations, evidence, analyses, and reviews remain authoritative. Each governance run recomputes the state from those records, so stale projections can be repaired idempotently.

### Pass exact source-event keys between stages

Extend existing discovery and LLM methods with an optional `source_event_keys` filter. The new orchestrator selects a stable batch ordered by instrument and event key, then invokes discovery and resolution only for those events. This prevents offsets from referring to different populations after candidate evidence is added.

### Build role-clustered search windows and date candidates

`record_date` and `share_arrival_date` are the primary effective-date anchors.
The system uses the governed exchange trading calendar to compute the next
trading day after `record_date` as an effective-date candidate and checks that
candidate against the share-arrival sequence. `announcement_date` is an
independent, lower-priority anchor because it may identify a board proposal or
shareholder resolution rather than an implementation notice.

Nearby role dates form one bounded search window. Distant clusters produce
separate windows instead of one oversized min/max range or an unbounded failure.
Every window retains its date roles, candidate effective dates, and diagnostics.

### Use LLM title classification as the discovery selector

The announcement provider returns every title in each bounded event window.
The business layer sends bounded batches of event context and exact
announcement identities to the common LLM gateway. The structured response
must classify every supplied announcement as `relevant`, `possibly_relevant`,
or `unrelated`, assign an announcement role, and provide confidence and a short
reason. The program rejects missing, duplicate, or invented announcement IDs.

Relevant and possibly relevant records become candidate evidence and proceed to
document retrieval. Unrelated records are stored as rejected evidence so the
decision is auditable and can be replayed after prompt/model changes. Title
classification only selects documents; it never resolves an effective date or
economic term. Keyword matching remains diagnostic-only and is not a hard gate.

### Orchestrate scopes without duplicating business logic

Add `a_share_cninfo_corporate_action_resolution_governance` with scopes `inventory`, `discovery`, `resolution`, and `factors`. Inventory is always evaluated. Discovery scans selected events lacking candidates. Resolution processes selected events with candidate evidence through the existing document/LLM/auto-promotion path. Factor rebuild is optional and runs only after the event stages, using the existing isolated CNInfo rebuild.

Dry runs do not persist candidate evidence or governance states. Consequently, newly discovered dry-run candidates are reported as requiring a write discovery pass before LLM resolution; the task must not pretend they were analyzed.

### Derive terminal states conservatively

Raw or reviewed resolved dates are terminal `resolved_source` or `resolved_evidence`. Explicit reviewed rejection can become `non_effective` or `superseded` only when the review payload states that reason. Model-only cancellation or correction remains `manual_required`. A completed scan with no selected announcement becomes `evidence_unavailable`, but remains retryable unless explicitly reviewed as terminal.

Terminal rejection classification reads only the validated
`review_payload.terminal_reason`; model output, corrected output, and free-form
review notes cannot independently remove a factor blocker. Resolved evidence is
restricted to the same governed official-source set used by factor derivation.
When multiple governed dates conflict, the projection exposes no single
resolved date and retains all conflicting dates in diagnostics.

Normal bounded runs exclude prior `evidence_unavailable` events so repeated
empty scans do not occupy every batch. Operators can explicitly set
`retry_evidence_unavailable=true` after source coverage or search policy changes
to make those events eligible for discovery again.

### Keep incremental execution isolated and default-disabled

The existing incremental scheduler entry delegates to the new orchestration with a bounded lookback and reviewed-event exclusion. It remains disabled and dry-run by default until historical coverage and provider runtime are acceptable.

Incremental inventory selection also considers observation creation/update time,
so late or backfilled rows with historical business dates are not missed. Once
an exact event key is selected, announcement discovery uses that event's bounded
business anchors even when they fall outside the observation lookback window.

## Risks / Trade-offs

- [State projection diverges from evidence] -> Recompute from authoritative tables on every selected run and store policy/run versions.
- [Historical scans consume excessive CNInfo requests] -> Stable batches, exact event filters, sequential source access, checkpoint offsets, and existing rate limits.
- [Title classification consumes excessive LLM calls] -> Batch all bounded event titles, cap each request by title count, preserve exact IDs, and process sequentially under the common profile limit.
- [LLM title false-negative hides evidence] -> Use three-state classification, download both relevant and possibly relevant records, persist rejected decisions, and support explicit replay.
- [Bad source dates create a huge window] -> Cluster date roles and search each bounded cluster independently rather than combining all dates.
- [A no-candidate scan is mistaken for no event] -> Use `evidence_unavailable`, never `non_effective`, and keep it retryable.
- [LLM cancellation text is auto-accepted] -> Require explicit governed review before terminal non-effective or superseded classification.
- [Dry-run cross-stage expectations are misleading] -> Report discovered-but-unpersisted candidates and defer their analysis.
- [Factor rebuild runs with unresolved events] -> Preserve completeness gates and expose unresolved blocking counts.

## Migration Plan

1. Deploy the additive model, operations, API, applicability helper, and orchestration task; restart so the table and scheduler entry load.
2. Run inventory-only dry run for SSE/SZSE full history and compare counts with direct database queries.
3. Run a small discovery write batch, then a separate bounded resolution write batch.
4. Expand historical batches while monitoring state counts, LLM runtime, and review workload.
5. Run factor dry runs after resolved-event growth and inspect remaining blockers.
6. Keep incremental scheduling disabled until the historical queue is stable; then enable only the bounded governance job.
7. Rollback by disabling the new task. The additive state table may remain without affecting raw events or factors.

## Open Questions

None for the initial implementation. OCR remains separately configured, and evidence-unavailable events remain eligible for later retries.
