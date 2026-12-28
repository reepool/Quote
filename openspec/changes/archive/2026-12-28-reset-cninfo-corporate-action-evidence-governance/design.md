## Context

The current development database contains 601 legacy lexical candidate rows covering 266 events, plus LLM-classified candidates and rejected rows. Evidence persistence is append/upsert oriented and has no reset or stale-candidate retirement, so later scans cannot produce a clean rebuild. Resolution state also ignores title-stage event applicability, contextual titles are promoted too broadly, and common announcement scan state is keyed only by instrument rather than event/window.

CNInfo structured observations and CNInfo full-text archives are independent official datasets. A structured historical event may exist even when CNInfo no longer exposes its implementation announcement. Live checks show this for pre-2002 records, so archive absence must be represented explicitly without copying TDX evidence into the CNInfo dataset.

## Goals / Non-Goals

**Goals:**
- Provide an explicit, dry-run-first reset for non-resolved CNInfo derived governance data.
- Preserve resolved evidence and all lineage required to audit it.
- Force rebuilt events through current LLM title classification before semantic document analysis.
- Route only implementation-grade documents to semantic resolution.
- Make explicit scope mismatch/non-effectiveness terminal and non-blocking.
- Close complete pre-2002 no-evidence scans as official archive unavailable.
- Persist event/window-specific announcement scan diagnostics.

**Non-Goals:**
- Do not modify raw CNInfo observations.
- Do not merge, copy, or reconcile TDX events into CNInfo tables.
- Do not automatically select the production corporate-action source.
- Do not infer pre-2002 effective dates without official CNInfo evidence.

## Decisions

### Manual reset is a dedicated scheduler task

Add a manual-only `a_share_cninfo_corporate_action_resolution_reset` task. Dry run is the default. Write mode requires an explicit confirmation flag and deletes only selected SSE/SZSE non-resolved derived data. A dedicated task keeps destructive maintenance separate from normal inventory/discovery/resolution scopes.

Events without any temporal anchor are excluded from ordinary bounded resets. Full-history development cleanup must explicitly set `include_unanchored=true`; exact `source_event_keys` remain eligible because their identity supplies the operator boundary.

The reset preserves an entire event when it has governed `resolved` effective-date evidence. For all other selected events it deletes announcement evidence, LLM analyses, reviews, resolved terms, resolution states, and unreferenced document artifacts/pages. Common announcement audit/scan-state rows for the corporate-action purpose are cleared so rebuilt diagnostics are not mixed with development history.

Alternative considered: retire rows with another status. Rejected because the user explicitly requested a clean development reset and the old lexical rows are not production history.

### Applicability is projected before candidate routing

Deterministic explicit markers for old/original shareholders, legal-person/employee shares, and non-A share classes mark the event as scope-mismatched for the A-share factor path. Existing explicit no-distribution handling remains. LLM title-stage applicability can also produce `non_effective` or `scope_mismatch`; these outcomes become terminal only when there is no governed resolved evidence and the classification result is internally consistent.

### Candidate role and relevance are separate

`relevant` or `possibly_relevant` is not sufficient to enter semantic extraction. Only implementation-grade roles are candidates: implementation, implementation completion, record-date notice, share-arrival notice, rights issue, share reform, and compensation-share distribution. Plans, board/shareholder resolutions, periodic reports, listing/prospectus documents, cancellation notices, and generic other documents remain rejected/context evidence for audit.

### Historical archive cutoff is 2002-01-01

For a complete CNInfo scan with zero implementation-grade candidates, events whose best structured anchor is before `2002-01-01` become terminal `official_archive_unavailable`. They pass the CNInfo resolution workflow without creating a factor or borrowing TDX evidence. Events on or after the cutoff remain `evidence_unavailable` and reviewable/retryable.

The anchor priority is implementation announcement date, record date, share-arrival date, then fiscal-period year end. A missing anchor cannot use the archive cutoff and remains manual.

### Audit scope includes event and window identity

Every announcement query adds `source_event_key`, window index, search basis, and bounded dates to `AnnouncementScope.source_options`. The common scope key already includes source options, so this produces independent scan-state rows without changing the common module schema.

The normalized announcement row remains unique by announcement identity. A separate `announcement_audit_context` relation records each event/window `scope_key`, so one official announcement can retain multiple business-selection contexts without duplicating the announcement or attachment.

## Risks / Trade-offs

- [Reset deletes development artifacts] -> Require dry-run preview, explicit confirmation, bounded exchanges/instruments/date range, and preserve any event with resolved evidence.
- [Applicability markers could be too broad] -> Use explicit phrases only, preserve raw observations, and keep tests for mixed/new-old shareholder wording.
- [Pre-2002 cutoff may hide a recoverable document] -> Record the completed scan windows and archive-unavailable reason; the raw event remains queryable and can be manually reopened later.
- [Context documents may contain useful facts] -> Persist them as rejected/context evidence but do not spend semantic-resolution capacity on them by default.

## Migration Plan

1. Deploy code and restart the application.
2. Run reset dry run for SSE/SZSE and inspect counts of preserved resolved events and rows to delete.
3. Run reset in confirmed write mode.
4. Run governance inventory/discovery across all SSE/SZSE events with title classification enabled.
5. Run semantic resolution only for implementation-grade candidates.
6. Rebuild CNInfo factors after governance reports no unresolved factor blockers except explicitly reviewable post-2002 cases.

Rollback consists of restoring the database backup taken before the reset. No raw observation or TDX table is changed.

## Open Questions

None. The cutoff and source-isolation policy are explicitly supplied by the user.
