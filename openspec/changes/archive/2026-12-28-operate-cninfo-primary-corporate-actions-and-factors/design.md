## Context

The repository already stores CNInfo structured observations in `corporate_action_observations`, TDX XDXR events in `adjustment_factors_tdx`, provider factor paths in `adjustment_factor_observations`, and versioned candidates in `adjustment_factors_canonical`. Targeted validation confirmed that CNInfo is strong for normal listed stocks but can return structurally empty histories for early delisted stocks, while TDX contains useful events with occasional date and economic-field conflicts. BaoStock has known cumulative-factor discontinuities and is no longer suitable as a primary source.

The next phase must turn these isolated datasets into a durable operating model without collapsing evidence into one mutable table and without changing current production factor reads.

## Goals / Non-Goals

**Goals:**

- Maintain CNInfo and TDX corporate-action histories independently with daily incremental refresh and manual full repair.
- Use CNInfo as the official structured event baseline and TDX as an independent secondary event dataset with provenance and conflict status.
- Derive a CNInfo factor path from effective official events and unadjusted prices.
- Persist CNInfo-derived, TDX-derived, Sina, and BaoStock paths in the existing source-neutral factor observation architecture.
- Persist complete independent paths first, compare event ratios and normalized cumulative paths second, and defer source selection and canonical construction until the full-market benchmark is reviewed.

**Non-Goals:**

- Do not write CNInfo or TDX results into the legacy production table `adjustment_factors`.
- Do not silently accept a TDX event merely because CNInfo is empty.
- Do not claim that structured CNInfo endpoints cover share reform, mergers, splits, consolidations, or every early delisted event.
- Do not automatically promote a canonical factor series in the scheduled daily workflow.

## Decisions

### Keep two raw event datasets and one unified factor-observation architecture

CNInfo events remain in `corporate_action_observations`; TDX events remain in `adjustment_factors_tdx`. They are backups and complements but never overwrite one another. Derived factor paths use `adjustment_factor_observations` with distinct source profiles such as `cninfo_event_derived_v1`, `tdx_event_derived_v1`, and `sina_hfq_factor`.

This provides the user's requested independently maintained paths without adding another source-specific physical table that duplicates the existing governance schema. Read-only APIs expose each logical path as a separate dataset.

### Distinguish endpoint coverage from overall event completeness

`complete_no_events` means only that one structured endpoint successfully returned no rows for the requested interval. If TDX, announcements, or price evidence contains unmatched events, the overall instrument result remains incomplete and requires recovery. This prevents the `000003.SZ` empty CNInfo endpoint from being interpreted as proof of no historical actions.

### Use CNInfo as the official event baseline without preselecting the factor source

An exact or trading-session-shifted CNInfo/TDX match retains both lineages and uses CNInfo economics in the CNInfo-derived path. A TDX-only event remains in the independent TDX-derived path regardless of whether it is accepted into a later canonical series. Full-market path persistence is not blocked by event disagreement, and no disagreement automatically triggers per-company announcement analysis.

### Benchmark all independent paths before selecting a canonical source

The operational order is fixed: complete CNInfo history, derive and persist the CNInfo path, persist the TDX path, measure available Sina and BaoStock path coverage, and then publish a source-neutral benchmark. The benchmark reports comparable instruments, coverage ratios, normalized cumulative error distributions, threshold exceedances, and unresolved event classes. It records `source_selection_status=deferred` and MUST NOT recommend or promote a primary factor source automatically.

Canonical construction is a separate explicit option. The default manual rebuild and scheduled maintenance settings persist independent source observations and benchmark evidence only. `build_canonical=true` may create an isolated staging candidate for research, but still cannot change production reads.

### Derive factors from event economics and the effective trading session

For aggregate per-share cash `d`, bonus/capitalization shares `b`, rights shares `r`, rights proceeds `rp`, and previous close `P`, the event factor is:

```text
factor = P * (1 + b + r) / (P - d + rp)
```

Multiple official rows on one effective date are aggregated before calculation. Non-trading official dates move to the next trading session with both dates retained. Failed actions are excluded; missing ex-dates or previous closes remain pending.

### Compare normalized paths rather than provider scales

CNInfo-derived and TDX-derived event products use a unit baseline. BaoStock and Sina cumulative paths may use different scales, so comparison uses normalized qfq-equivalent multipliers and reports maximum, mean, and threshold exceedance rates. Event-level conflicts remain blockers even when final cumulative values converge.

### Separate daily maintenance from historical repair, benchmarking, and promotion

The daily task refreshes a bounded recent interval for active stocks, updates both raw event datasets, rebuilds affected independent factor tails, and records reconciliation and benchmark status. Full-history backfill, candidate construction, announcement recovery, source selection, and canonical promotion remain manual actions with checkpoints and explicit reports.

### Use exception-driven evidence recovery

Structured CNInfo collection and independent factor derivation run for the entire governed universe before announcement recovery. Announcement search is reserved for material unresolved boundaries after deterministic event matching and cumulative-path comparison. Historical uncertainty may remain explicitly labelled and MUST NOT block unrelated recent cash-dividend data or independent path persistence.

## Risks / Trade-offs

- [CNInfo per-symbol daily scanning is expensive] -> Keep concurrency at one, apply a conservative interval, checkpoint progress, and allow exchange or instrument partitioning.
- [TDX dates can be non-trading or represent a different corporate-action milestone] -> Normalize only to an effective trading session while retaining the original source date.
- [A successful empty CNInfo endpoint can still be historically incomplete] -> Store endpoint completeness separately from overall reconciliation completeness.
- [Price history gaps block factor derivation] -> Persist pending reasons and repair quotes before recalculation.
- [Multiple errors can offset in cumulative comparison] -> Keep event-field, event-factor, and cumulative-path gates independent.

## Migration Plan

1. Harden CNInfo empty-response and numeric normalization semantics.
2. Add CNInfo event-to-factor derivation and source-profile persistence.
3. Add CNInfo/TDX reconciliation and overall completeness reports.
4. Add scheduled incremental maintenance with canonical construction disabled by default.
5. Run the full-market CNInfo backfill and persist independent CNInfo/TDX paths.
6. Produce the full-market multi-source benchmark and review coverage and error distributions.
7. Consider a canonical candidate and production promotion only after an explicit source-selection decision.

Rollback disables the new scheduled task and leaves additive observations unused. Existing production factor reads and tables require no restoration.

## Open Questions

- Which announcement categories are sufficient to validate TDX-only share-reform and early delisted events.
- Whether a contracted CNInfo or ChinaClear bulk feed can replace per-symbol historical scanning.
- What cumulative error thresholds should govern eventual production promotion after the first full-market comparison.
