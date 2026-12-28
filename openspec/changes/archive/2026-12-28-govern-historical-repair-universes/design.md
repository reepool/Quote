## Context

The system now has stock, HKEX, and A-share index master-governance policies, but historical repair workflows still have older target selection semantics. `find_gap_and_repair`, monthly integrity checks, `fill_data_gaps()`, and range daily backfill resolve instruments from local active master rows and then call source routes for every detected missing segment. This is correct only when local active state is already lifecycle-clean.

The 2026-06-14 `find_gap_and_repair` run exposed the gap: stopped or stale A-share indexes remained `active` locally and generated hundreds of source calls across CNIndex, CSIndex, BaoStock, and AkShare. Current daily update has index-governance integration, but historical backfills intentionally skip upstream current-master refresh; the missing layer is a local governance-state filter for historical/repair universes.

## Goals / Non-Goals

**Goals:**
- Apply existing local master lifecycle state before historical repair and backfill jobs call data sources.
- Keep historical jobs isolated from automatic upstream current-master refresh unless explicitly requested.
- Centralize lifecycle/date filtering so `find_gap_and_repair`, monthly integrity, `fill_data_gaps()`, and range backfill share the same rules.
- Produce structured skip counters and representative samples for lifecycle-excluded instruments and gap segments.
- Preserve valid historical quotes and valid pre-termination repair windows.
- Add tests that prove stopped indexes are skipped before source routing is called.

**Non-Goals:**
- Do not rebuild index master governance or official index source adapters.
- Do not make historical jobs force-refresh current master data by default.
- Do not delete historical quote rows or mutate research outputs.
- Do not treat ordinary quote gaps alone as confirmed lifecycle termination.
- Do not remove BaoStock, AkShare, CNIndex, or CSIndex fallback routes for lifecycle-eligible instruments.

## Decisions

### Add a local repair-universe filter service

Introduce a small service or DataManager helper that accepts exchange, instrument type, requested date range, and mode, then returns eligible instruments plus structured skip diagnostics. It reads local `instruments` fields and available lifecycle/evidence metadata, but it does not fetch upstream master lists by default.

Alternative considered: add one-off index skips inside `find_gap_and_repair`. Rejected because `monthly_data_integrity_check`, `fill_data_gaps()`, and `update_daily_data_range()` use the same target-selection pattern and would continue wasting source calls.

### Filter before gap generation and before source fetch

Gap-producing flows should filter instruments before `_detect_instrument_gaps()` so stopped instruments do not inflate gap counts. Gap-repair flows should also re-check eligibility in `_fill_single_gap()` because gap records can be loaded from older reports or skip lists.

Alternative considered: only improve `gap_skip_list`. Rejected because the skip list records failures after source calls; lifecycle-ineligible instruments should be skipped deterministically before source routing.

### Clip eligible windows to lifecycle dates

If an instrument has `listed_date`, `delisted_date`, or index lifecycle effective dates, the requested window should be clipped to the valid quote-publication interval. If the clipped window is empty, the instrument or gap segment is skipped with a lifecycle reason.

Alternative considered: simply require `is_active=1` and `trading_status=1`. Rejected because historical repair may legitimately fill pre-delisting history for inactive instruments when explicitly requested, while current-style repair should not extend beyond lifecycle end dates.

### Keep current-refresh policy separate from local filtering

Historical tasks continue to return `skip_for_backfill` or equivalent for upstream current-master refresh by default. The new filter is not a refresh; it uses local governance state and therefore is safe for historical jobs.

Alternative considered: run `index_master_governance_sync` as a dependency of `find_gap_and_repair`. Rejected because it changes historical job cost and can surprise operators by refreshing current master data during a repair run. A force-refresh override can be added for operator-directed maintenance.

### Report lifecycle skips as first-class outcomes

Repair reports should include skipped instrument count, skipped gap segment count, reason distribution, and samples. These must be separate from source failures so operators can see the difference between "correctly skipped due to lifecycle" and "source failed or returned empty".

Alternative considered: silently drop lifecycle-ineligible targets. Rejected because it hides the effect of governance and makes it hard to diagnose stale master rows or overly aggressive filtering.

## Risks / Trade-offs

- Stale local master state can still include stopped indexes -> expose stale/freshness diagnostics and allow explicit governance refresh before repair when needed.
- Aggressive filtering could skip legitimate historical repair -> clip by date and provide an override mode for targeted forensic repair.
- Evidence schema differs by market and instrument type -> start with normalized local fields plus index governance states, then keep policy-specific mapping isolated.
- Additional skip reporting can make Telegram messages long -> aggregate counters and show bounded samples only.
- Backfill semantics differ from current updates -> tests must cover current-style gap repair, historical range backfill, and explicit override paths separately.

## Migration Plan

1. Add the local repair-universe filter and diagnostics model.
2. Wire `detect_data_gaps()` to accept filtering mode and diagnostics output.
3. Wire `find_gap_and_repair`, monthly integrity, and `fill_data_gaps()` through the filtered gap path.
4. Wire `update_daily_data_range()` through the same target filter before per-instrument fetch.
5. Add report fields and Telegram summaries for lifecycle skips.
6. Add regression tests with stopped A-share index samples and an active index/stock control.
7. Update docs for historical repair behavior and override options.

Rollback is configuration-first: disable lifecycle filtering for repair jobs or use the operator override mode. No historical quote data is deleted by this change.

## Open Questions

- Should the default repair mode allow pre-delisting repairs for inactive instruments, or should inactive instruments require an explicit override even when the requested window is fully historical?
- Should `gap_skip_list` store lifecycle-skip reasons separately from source failure reasons to keep retry TTLs independent?
- Should BSE index governance remain unsupported and only use generic `is_active/trading_status` filtering in this change?
