## Context

A-share stock master governance currently uses the shared `a_share_stock` policy and is invoked before current-universe jobs such as `daily_data_update`. The shared framework already provides the right orchestration surface: scope dispatch, mode handling, freshness checks, historical backfill isolation, report aggregation, and local `instruments` writes.

The weak point is source authority. BaoStock and AkShare are useful public data sources, but they are not the official issuers of stock listing, suspension, and delisting lifecycle facts. Recent daily-update reports show frequent fallback warnings when BaoStock contributes no rows, which means the system can continue using non-authoritative lifecycle evidence.

This change keeps the shared governance framework and changes only the A-share stock source priority:

```text
SSE/SZSE/BSE official exchange sources
  -> BaoStock fallback
  -> AkShare fallback
```

Index governance remains separate and continues to use the existing CNIndex/CSIndex policy work. HKEX also remains separate and keeps its own lifecycle-write semantics.

## Goals

- Make the three exchanges' official channels the primary A-share stock master authority.
- Preserve existing governance mode compatibility: `audit_only`, `freshness_gated`, `force_refresh`, and `skip_for_backfill`.
- Keep BaoStock as the first fallback and AkShare as the second fallback.
- Record source authority and evidence in a way that daily reports and audits can distinguish official writes from degraded fallback writes.
- Require official terminal evidence before writing `delisted` lifecycle state.
- Keep current task entry points, scheduler behavior, Telegram commands, and historical backfill isolation compatible.

## Non-Goals

- Do not move A-share index master governance into the stock governance source chain.
- Do not introduce HKEX `lifecycle_write` as an A-share governance mode.
- Do not infer delisting from missing quotes or missing current-list membership alone.
- Do not delete historical quotes, valuation rows, or research artifacts.
- Do not require implementation to depend on manual browser-only pages.

## Decisions

### Official Sources Are Routed Through Existing Source Infrastructure

The implementation should add exchange-official instrument-list sources behind the existing source factory and governance policy. A-share stock governance should continue to ask for the `a_share_stock` requirement and should not call exchange-specific HTTP clients directly from scheduler or Telegram handlers.

Expected logical source priority:

```json
{
  "instrument_list": {
    "a_stock": ["exchange_official", "baostock", "akshare"]
  }
}
```

`exchange_official` is a route alias. It resolves to the market-specific official adapter for `SSE`, `SZSE`, or `BSE`.

### Source Authority Is Explicit

Governance results and reports should expose source authority, not only status:

- `official`
- `official_with_fallback_fields`
- `baostock_fallback`
- `akshare_fallback`
- `degraded`

This prevents a successful current-universe update from hiding the fact that lifecycle evidence came from a fallback source.

### Lifecycle Writes Are Evidence-Gated

Official current-list membership is positive evidence of current activity. Absence from a current list is only a candidate signal unless another official terminal source confirms delisting, termination, or delisting-board transfer.

Lifecycle write rules:

- Official current list contains the stock: active/suspended/current fields may be updated.
- Official terminal evidence exists: `status=delisted`, `is_active=0`, `trading_status=0`, and `delisted_date` may be written.
- Current list absence without terminal evidence: record discrepancy or review candidate; do not delist.
- BaoStock/AkShare fallback can supplement fields only when official evidence is missing or explicitly incomplete.
- BaoStock/AkShare fallback must not reactivate officially delisted instruments.

### Rollout Is Audit-First

The implementation should first support no-write source discovery and `audit_only` comparison. Write behavior should be enabled only after official source parsing, normalization, fallback ordering, and report diagnostics are verified with tests and bounded live smoke.

### Shared Governance Modes Stay Shared

A-share stock governance must remain compatible with existing modes:

- `audit_only`
- `freshness_gated`
- `force_refresh`
- `skip_for_backfill`

This preserves the current orchestration contract and avoids adding a market-specific mode vocabulary for A-share stocks.

## Risks And Mitigations

### Official Endpoint Stability

Official exchange endpoints may change field names, pagination, encodings, or anti-scraping behavior.

Mitigation: isolate parsing in source adapters, store parser versions and snapshot hashes, add fixture tests, and expose degraded/fallback status in reports.

### False Delisting

If current-list absence is treated as terminal evidence, active or suspended stocks could be incorrectly deactivated.

Mitigation: require official terminal evidence before writing delisted state.

### Duplicate Or Cross-Type Instrument Pollution

A-share codes can overlap with index codes. Stock governance must not overwrite index names or lifecycle fields.

Mitigation: preserve `instrument_type=stock` filtering and tests that stock rows are not overwritten by index rows.

### Operational Noise During Fallback

When official sources fail, tasks may still complete through fallback sources, but lifecycle authority is degraded.

Mitigation: report source authority and fallback row counts per exchange.

## Migration Plan

1. Add source adapters and fixture tests for SSE, SZSE, and BSE official stock lists.
2. Wire official source routing into `instrument_list.a_stock` without changing scheduler entry points.
3. Run `audit_only` against the current database and compare official, BaoStock, AkShare, and local rows.
4. Enable non-destructive safe writes for official current-list additions and field refreshes.
5. Enable lifecycle writes only for official terminal evidence.
6. Switch production default source priority to official-first after report and fallback behavior are verified.

## Open Questions

- Exact official endpoints and downloadable artifacts for each exchange must be confirmed during implementation and captured in source adapter docs.
- BSE historical and code-format edge cases should be validated against official rows before enabling lifecycle writes.
- The storage location for raw official evidence can reuse existing metadata/discrepancy tables if sufficient; otherwise a narrowly scoped evidence table should be added.
