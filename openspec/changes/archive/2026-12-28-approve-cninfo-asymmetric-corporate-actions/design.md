## Context

CNInfo observations are already persisted with raw economic fields, and the announcement discovery/document pipeline has persisted candidate metadata, extracted pages, and the latest LLM result for a large part of the backlog. The normal resolution path intentionally validates economic terms as if the event applied to all listed shares. That gate is inappropriate when the official announcement describes a benefit limited to circulating shareholders or another eligible subset.

The change must operate on CNInfo tables only. It must not call the CNInfo network client, document downloader, OCR adapter, or LLM gateway while applying the passthrough policy.

## Goals / Non-Goals

**Goals:**

- Identify asymmetric events from already persisted CNInfo analysis/evidence and deterministic announcement text.
- Reuse the stored CNInfo observation terms and the existing governed effective date rather than recomputing ordinary distribution economics.
- Persist an auditable resolved review and active resolved-term overlay without mutating the raw observation.
- Make the operation idempotent and expose eligible, skipped, and blocked counts.

**Non-Goals:**

- Do not infer an asymmetric event from a generic “股改” mention that is only background context.
- Do not approve ordinary all-shareholder dividends, bonus issues, capitalization, or rights issues.
- Do not repair missing documents, run OCR, invoke an LLM, or discover new announcements.
- Do not alter production factor tables or introduce a second external data source.

## Decisions

1. **Use an explicit governance scope.** Add `asymmetric_review` to the CNInfo resolution governance scopes. This keeps the operation separate from discovery and semantic extraction and makes the no-network behavior observable.

2. **Eligibility is evidence-bound and conservative.** An event is eligible only when the latest stored analysis has an implementation/completion stage, a valid effective date, and evidence linking the date to a persisted CNInfo implementation-grade announcement. All stored quotes for the selected announcement remain available when selecting date evidence. A generic share-reform candidate, proposal, negotiation, adjustment, opinion, or approval announcement is insufficient unless its title or persisted evidence explicitly establishes implementation/completion. The selected announcement, the CNInfo observation, or an economic primitive tied to the event must also contain an explicit limited-beneficiary marker such as “流通股股东” together with a special-event marker such as “股权分置/对价/补偿股份/债转股/重组”. Markers found only in a different candidate announcement do not qualify the selected date evidence.

3. **Preserve CNInfo observation economics.** The resolved-term overlay copies the non-null economic fields from the current CNInfo observation. It does not copy a misleading LLM normalization or apply the all-shareholder formula. The review payload records `resolution_policy=cninfo_asymmetric_passthrough_v1`, the beneficiary marker, and the original observation values.

4. **Reuse stored evidence without revalidation downloads.** The passthrough review references the existing announcement candidate and the LLM evidence lineage. It does not reload document pages or rerun deterministic semantic gates. The policy is an explicit operator-governed exception for this event class, not a claim that the ordinary gates passed.

5. **Write through the existing review bundle.** Use the existing review, resolved-terms, and effective-date-evidence tables so current factor overlays and audit APIs see the result. Raw observations remain immutable. A deterministic review key makes retries update the same bundle.

6. **Keep ordinary resolution behavior unchanged.** The new scope short-circuits before discovery/resolution stages only for the selected batch. Existing `resolution` behavior continues to download/analyze unresolved ordinary events.

7. **Use mutation-safe asymmetric pagination.** Dry-runs advance by the scanned batch size. Write runs advance past only the still-actionable rows already scanned, compensating for events that became terminal during the write so unscanned rows are not skipped.

8. **Expose asymmetric operation results.** The scheduler report shows asymmetric scanned, eligible, promoted, updated, unchanged, skipped, blocked, and failed counts, blocked-reason counts, and the asymmetric continuation offset.

## Risks / Trade-offs

- **[Risk]** A title or evidence page may mention a reform without the current event being asymmetric. → Require both a special-event marker and an explicit beneficiary-scope marker tied to an economic primitive or the selected evidence quote.
- **[Risk]** An old analysis may have a wrong effective date. → Require an existing implementation-grade candidate/evidence row and preserve its date lineage; items without a stored effective date remain blocked.
- **[Risk]** Users may confuse a passthrough approval with a normal validated candidate. → Store and expose the distinct `resolution_policy` and review note in the review payload and report counters.
- **[Risk]** Existing reviewed events could be overwritten. → Respect `exclude_reviewed_events` and use the existing review-bundle idempotency/review supersession rules.

## Migration Plan

1. Deploy code and tests; no schema migration is required.
2. Run `scopes=inventory,asymmetric_review` with `dry_run=true` and inspect eligible/skipped samples.
3. Run the same bounded batch with `dry_run=false` to write CNInfo review bundles.
4. Re-run inventory to confirm those events project to `resolved_evidence` and ordinary pending items remain unchanged.
5. Roll back by disabling the scope; raw observations are unchanged and review bundles can be superseded through the existing review API.
