## Why

The production A-share adjustment-factor table currently mixes BaoStock and AkShare cumulative paths even though their cumulative bases are not compatible. BaoStock is also unavailable due to account blacklisting, and database evidence shows historical BaoStock rows with invalid event-factor semantics and unexplained cumulative resets, so continuing direct mixed-source writes can materially distort qfq/hfq prices.

## What Changes

- Add isolated per-source adjustment-factor observations that preserve raw cumulative values, provider event factors, source profile, normalization version, and ingestion lineage.
- Add a canonical A-share factor dataset whose cumulative path is rebuilt from normalized event ratios with a unit baseline instead of copying provider cumulative values.
- Add immediate write containment so AkShare observations no longer introduce raw source-base jumps into the legacy production path.
- Add a resumable, manual-only AkShare full-history rebuild and validation task with dry-run, targeted instruments, checkpoints, bounded chunks, and quality reporting.
- Compare canonical paths against TDX XDXR events, Eastmoney implemented distributions, legacy BaoStock rows, and year-end/latest cumulative anchors without treating BaoStock as authoritative.
- Add explicit quality gates and a configuration-controlled read switch; the existing `adjustment_factors` table remains the default until promotion is approved.
- Expose read-only source/canonical factor inspection so anomalies can be traced without querying SQLite directly.
- Do not delete or overwrite historical BaoStock evidence during this change.

## Capabilities

### New Capabilities
- `a-share-adjustment-factor-governance`: Source-isolated factor observations, canonical normalization, rebuild, reconciliation, quality gates, and controlled promotion.

### Modified Capabilities
- `data-source-routing`: A-share factor acquisition must distinguish source observations from the promoted read dataset and must not mix raw cumulative bases.
- `scheduler`: Operators need a manual-only, resumable A-share factor rebuild and validation task.
- `quote-api-query-semantics`: Adjusted quote reads must use an explicitly configured factor dataset and disclose that dataset in response metadata.

## Impact

- Database: additive source-observation and canonical-series tables; no destructive migration.
- Data ingestion: A-share daily, weekly, gap-repair, and historical factor writes gain source isolation and cumulative rebasing.
- API/query layer: configurable legacy/canonical reads and read-only factor inspection endpoints.
- Scheduler/Telegram: new manual rebuild/validation task and bounded quality report.
- Operations: full AkShare history requires checkpointed sequential requests because the upstream Sina interface warns against bulk access.
