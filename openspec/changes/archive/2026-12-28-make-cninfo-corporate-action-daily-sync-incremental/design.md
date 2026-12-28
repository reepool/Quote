## Context

`a_share_cninfo_corporate_action_daily_sync` currently uses a seven-day source window but still sends two structured CNInfo requests for every active SSE/SZSE stock, refreshes every active TDX instrument, and invokes a 1990-to-current factor rebuild for the entire active universe. The 2026-07-22 run took about 2 hours 36 minutes. Its source refresh succeeded, but the wrapper returned `partial` because historical pending events, CNInfo/TDX disagreements, and BSE CNInfo non-coverage were evaluated as daily operational failures. The Telegram formatter also read the wrapper as if it were the nested rebuild result and reported zero counts.

The project already has a shared official-announcement acquisition service, cursor state, announcement audit, source observation row hashes, and idempotent structured CNInfo writes. The incremental design should compose those capabilities rather than add another storage subsystem.

## Goals / Non-Goals

**Goals:**

- Bound CNInfo daily requests to instruments with evidence of possible change.
- Preserve a high-recall recovery path for silent upstream corrections.
- Propagate inserted, changed, reactivated, retired, recent-event, and TDX-event instruments into targeted factor rebuilding.
- Distinguish source-refresh health, incremental derivation health, and historical readiness.
- Keep BSE TDX maintenance independent from unsupported CNInfo coverage.
- Preserve current task names, manual commands, independent factor profiles, and production isolation.

**Non-Goals:**

- Selecting or promoting a production adjustment-factor source.
- Clearing the historical unresolved-event inventory during the daily task.
- Making the daily task wait for LLM title or document analysis.
- Replacing the manual full-history CNInfo backfill or full-market factor benchmark.
- Claiming that public upstream sources provide complete CDC.

## Decisions

### 1. Use announcement activity as a high-recall refresh trigger

The daily task scans the shared CNInfo announcement stream for SSE and SZSE from its committed cursor with an overlap window. Every active instrument associated with any newly observed announcement becomes a structured CNInfo refresh candidate. The scan does not need to decide whether the title is a distribution announcement: refreshing a bounded set of companies is cheaper and safer than either scanning all 5,000 stocks or making the operational task wait for LLM classification.

Alternative considered: classify titles before refreshing structured data. This reduces requests but couples source freshness to LLM availability and can miss novel wording. Title and document semantics remain in the asynchronous unresolved-event workflow.

### 2. Combine five candidate sources with explicit priority

Candidates are merged in this order: explicit operator instruments, latest failed or indeterminate CNInfo attempts, deferred announcement candidates from the prior run, stored actions whose announcement/record/ex/pay/arrival dates intersect the rolling or look-ahead window, current announcement activity, and a deterministic rotating safety sample. Reasons and counts remain visible in the result. A configurable cap is applied after priority ordering. Deferred announcement instruments are persisted in `announcement_scan_state` metadata and consumed before new lower-priority candidates, so a complete source scan can advance its cursor without starving the tail of a busy day.

The completed announcement cursor and final deferred queue are committed only after the targeted structured CNInfo refresh returns. If the process stops between discovery and refresh, the prior cursor and queue remain intact and the next run safely rediscovers the work. Announcement-triggered candidates whose refresh remains indeterminate stay in the deferred queue in addition to their endpoint retry status.

The rotating sample is required because CNInfo may silently revise structured rows without publishing a machine-detectable CDC event. It is bounded and deterministic, so it does not turn the daily task back into a full-history scan.

### 3. Keep the fast TDX active-universe scan for now

The full active-universe TDX XDXR pass currently completes in roughly two minutes and provides an independent freshness check for SSE, SZSE, and BSE. The pass will return instruments that contain events in the rolling interval. Those instruments join the affected set. TDX candidate reduction can be considered later if its runtime changes materially.

### 4. Rebuild full paths only for affected instruments

Cumulative factors depend on the complete preceding event path. For every affected instrument, the system rebuilds its source-isolated path from the historical baseline through the current date. It does not rebuild unaffected instruments. If there are no affected instruments, the factor stage is explicitly skipped.

The affected set includes current-run source changes and all instruments with an event in the rolling interval, so an unchanged event whose prior-close evidence becomes available is still reconsidered.

### 5. Separate operational status from data readiness

The top-level daily status reflects whether discovery, CNInfo refresh, TDX refresh, persistence, and targeted rebuild execution completed. Historical pending factors, source-only events, and conflicts are reported under `data_readiness` and do not by themselves convert a successful daily refresh into `partial`.

A failed or degraded announcement scan, indeterminate source response, timeout, persistence failure, or targeted rebuild exception remains an operational partial/failure.

### 6. Apply source support to completeness gates

CNInfo endpoint-completeness requirements apply only to `CNINFO_SUPPORTED_EXCHANGES`. BSE instruments remain valid TDX-only observations and are reported as `source_not_supported`, not as missing CNInfo coverage.

### 7. Preserve manual historical boundaries

The existing CNInfo backfill and factor rebuild tasks continue to support explicit full-history operation. The automatic task cannot promote canonical factors and does not run full-market historical reconciliation. A separate low-frequency read-only completeness audit can be added later without changing this daily contract.

## Risks / Trade-offs

- [Announcement scanning is degraded or page-limited] -> The shared scan state does not advance the cursor, the task returns operational `partial`, and the overlap is preserved for the next run.
- [A structured CNInfo correction has no announcement] -> Use the deterministic rotating safety sample and retain manual or periodic full reconciliation.
- [Candidate volume spikes after a busy disclosure day] -> Apply a configurable cap after priority ordering, persist deferred announcement instruments in the shared scan state, and consume that queue before new ordinary candidates.
- [Historical pending events remain large] -> Report them as readiness inventory without blocking daily freshness; resolve them through the existing governance and LLM workflows.
- [Targeted rebuild still reads full history for an affected stock] -> This is intentional for cumulative correctness and remains bounded by affected instrument count.
- [Current worktree contains concurrent LLM pipeline changes] -> Limit edits to the daily orchestration sections and focused tests, preserving adjacent work.

## Migration Plan

1. Add candidate discovery and affected-instrument result fields without changing manual backfill behavior.
2. Change daily orchestration to candidate CNInfo refresh plus full-active TDX refresh and targeted factor rebuild.
3. Correct CNInfo-supported-exchange completeness and nested reporting.
4. Deploy with `build_canonical=false` and existing single-instance scheduling.
5. Run targeted dry tests, then one full scheduled observation and compare runtime and candidate counts with the 2026-07-22 baseline.
6. Roll back by restoring the previous orchestration method; independent source tables and production reads are unaffected.

## Open Questions

- The initial safety-sweep size and candidate cap should be tuned after observing several trading days of announcement volume.
- A future weekly changed-only reconciliation may replace or reduce the rotating safety sample after enough evidence is collected.
