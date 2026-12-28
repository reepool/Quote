## Context

The project currently stores production adjustment factors, TDX-derived XDXR audit events, and provider factor paths, but it has no source-neutral official corporate-action observation layer. Live probes on 2026-07-17 confirmed that `akshare.stock_dividend_cninfo` and `akshare.stock_allotment_cninfo` expose useful CNInfo structured records for normal SSE/SZSE stocks. The same probes also showed that early delisted stocks can produce malformed empty dividend responses, BSE rows can omit ex-dates and numeric fields, and CNInfo announcement identity resolution still works for those instruments.

The first implementation phase must therefore collect official structured evidence without claiming complete histories and without changing factor production. Full-market calls are slow, source-sensitive, and must remain manual, sequential, resumable, and rate-limited.

## Goals / Non-Goals

**Goals:**

- Persist normalized CNInfo dividend and allotment observations with raw evidence and deterministic source event keys.
- Preserve missing dates and fields as missing rather than coercing them to zero.
- Record endpoint-level coverage states per instrument so malformed or partial source responses remain visible.
- Support historical and delisted A-share instruments across SSE, SZSE, and BSE.
- Provide a safe manual dry-run/write workflow with checkpoints, bounded request rates, and read-only inspection.

**Non-Goals:**

- Do not promote CNInfo observations into production adjustment factors in this phase.
- Do not overwrite `adjustment_factors`, `adjustment_factors_tdx`, or existing canonical factor versions.
- Do not claim that structured CNInfo data alone covers share-reform consideration, splits, consolidations, mergers, or every pre-2000 event.
- Do not perform an automatic full-market network crawl during deployment or tests.

## Decisions

### Use a source-neutral observation table

Add `corporate_action_observations` rather than writing CNInfo rows into the TDX audit table or factor observations. Corporate-action facts and factor paths have different semantics, and official rows may legitimately lack an ex-date before announcement recovery.

Alternative considered: extend `adjustment_factors_tdx`. Rejected because that table is explicitly TDX-only and every row requires a computed factor.

### Persist endpoint-level coverage separately

Add `corporate_action_instrument_status` keyed by instrument, source, source profile, and requested date interval. Coverage values include `complete_with_events`, `complete_no_events`, `partial_missing_fields`, and `indeterminate`. Only successful structured responses may produce complete states; exceptions and malformed empty payloads are indeterminate. A narrow validation run must not overwrite a previously established full-history result.

Alternative considered: infer coverage from observation counts. Rejected because zero rows cannot distinguish a real no-event history from a broken response.

### Reuse AkShare only as the CNInfo transport adapter

Call `stock_dividend_cninfo` and `stock_allotment_cninfo` behind a project-owned provider class. Persist `source=cninfo` and explicit adapter profiles so upstream identity is not confused with AkShare or Eastmoney.

Alternative considered: duplicate CNInfo's dynamic `Accept-Enckey` JavaScript implementation. Rejected because it creates a second brittle authentication implementation with no immediate data-quality benefit.

### Normalize all economic values to per-share units

Cash dividend, bonus shares, capitalization shares, and rights shares are stored per share. TDX per-10-share fields are converted only during later reconciliation. Raw provider values and descriptions remain in `raw_payload_json`.

### Parse simple implementation descriptions only as qualified fallback evidence

When CNInfo numeric fields are absent but an implementation description contains standard `10派`, `10送`, or `10转增` expressions, parse the values and mark the row as `parsed_description`. Missing ex-dates remain missing and require announcement recovery.

### Keep the workflow manual and isolated

Add `a_share_cninfo_corporate_action_backfill` as a manual-only scheduler task. Dry-run performs no source requests or writes. Write mode uses one sequential request stream, configurable request intervals, per-instrument timeouts, and checkpoints.

AkShare remains the transport implementation, but the project-owned adapter injects a bounded HTTP timeout without mutating AkShare or the process-wide `requests` module. The orchestrator awaits each synchronous request to completion before starting the next endpoint so a timeout cannot leave an abandoned request running concurrently with later calls.

### Reconcile complete source snapshots without deleting evidence

Each successful endpoint response records which source event keys were observed in the requested interval. Previously current rows that disappear from a complete later snapshot are marked inactive with retirement lineage rather than deleted. Indeterminate responses never retire prior observations. If an inactive source event reappears, the normal upsert reactivates it.

### Treat failed rights issues as non-effective evidence

CNInfo allotment payloads expose failure refund dates and actual allotted quantities. An explicit refund date marks the event failed and therefore ineligible for later factor derivation. A zero actual quantity without an explicit outcome remains partial rather than being labelled implemented.

## Risks / Trade-offs

- [CNInfo structured history is incomplete for early and special events] -> Persist explicit partial coverage and schedule announcement recovery as a later stage before canonical factor construction.
- [AkShare wrapper changes can turn empty payloads into exceptions] -> Treat exceptions as indeterminate and never as confirmed no-event histories.
- [BSE descriptions contain values while structured columns are null] -> Parse only standard descriptions, retain provenance, and keep date completeness separate.
- [Full-market per-instrument calls are expensive] -> Keep concurrency at one, apply request intervals, checkpoint every instrument, and require manual execution.
- [A source revision changes or removes an existing event] -> Upsert by deterministic source event key, store row hashes and versions, and reconcile complete snapshots with current/inactive lineage.
- [A report-period filter hides events whose implementation occurs later] -> Filter primarily by ex-date and otherwise by announcement date; use the implementation announcement as the primary dividend identity anchor rather than fiscal period alone.

## Migration Plan

1. Deploy additive models and startup table bootstrap.
2. Deploy provider, persistence, API, and manual task while production reads remain unchanged.
3. Run a targeted write for normal SSE/SZSE, BSE, and delisted samples.
4. Review coverage states and normalized values before authorizing a full-market run.
5. Build announcement recovery and canonical event/factor derivation in a subsequent change.

Rollback consists of disabling the manual job and leaving the additive official observation tables unused. No existing production dataset requires restoration.

## Open Questions

- Whether CNInfo or China Securities Depository and Clearing can provide a contracted bulk file that supersedes per-instrument web calls.
- Which announcement categories and document parsers will cover share-reform consideration and pre-2000 missing structured events.
- Whether BSE implementation dates can be recovered from a stable structured BSE endpoint before PDF parsing is introduced.
