## Why

The project now has isolated CNInfo corporate-action observations and TDX XDXR audit events, but they are not yet operated as a durable primary/secondary dataset and CNInfo events do not yet produce an independently maintained adjustment-factor path. BaoStock factor anomalies and early CNInfo/TDX event conflicts require an official-first, provenance-preserving workflow before any production factor replacement.

## What Changes

- Operate full-history CNInfo dividend and allotment collection as the primary structured A-share corporate-action dataset, with manual historical backfill and conservative scheduled incremental refresh.
- Continue TDX XDXR collection as an independent secondary dataset; never overwrite either raw source with the other.
- Add source-aware event reconciliation that classifies exact matches, shifted dates, economic conflicts, CNInfo-only events, and TDX-only fallback candidates.
- Build and persist an independently derived CNInfo adjustment-factor path from current effective CNInfo events and unadjusted daily prices.
- Preserve a separate TDX-derived factor path and compare both against BaoStock legacy factors and Sina HFQ factors at event and cumulative-path levels.
- Complete the full-market CNInfo event baseline and persist independently derived CNInfo and TDX paths before selecting any factor source.
- Produce source-neutral full-market benchmark evidence across CNInfo-derived, TDX-derived, Sina, and BaoStock paths, including coverage and normalized cumulative-error distributions.
- Build versioned canonical factor candidates only through an explicit opt-in operation after benchmark review; no source is selected automatically and current production reads remain unchanged.
- Treat confirmed empty CNInfo structured endpoints as endpoint-level empty coverage while retaining an overall incomplete state when announcements or secondary sources indicate missing historical events.

## Capabilities

### New Capabilities

- `a-share-corporate-action-source-governance`: Full-history and incremental CNInfo/TDX event maintenance, endpoint and overall completeness, source reconciliation, and provenance-preserving fallback rules.
- `a-share-adjustment-factor-path-governance`: CNInfo-derived and TDX-derived factor paths, BaoStock/Sina reference comparisons, full-market source benchmarks, and explicitly requested versioned canonical candidates.

### Modified Capabilities

- `scheduler`: Add conservative automated incremental corporate-action maintenance while keeping full-history repair and promotion manual.

## Impact

- Affects CNInfo and TDX corporate-action adapters, scheduler configuration and tasks, database models and operations, factor derivation and comparison logic, read-only APIs, reports, and tests.
- Reuses `corporate_action_observations`, `adjustment_factors_tdx`, `adjustment_factor_observations`, and `adjustment_factors_canonical` rather than replacing production tables.
- Adds only additive governance state and source-specific derived series; current `adjustment_factors` production reads remain unchanged until a later explicit promotion decision.
