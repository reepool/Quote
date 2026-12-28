## Why

`industry_standard_sync` can see `source_files=unchanged` while the current
instrument master has gained a newly listed stock. In that case the task used to
report degraded coverage even when cached Shenwan official classification
history already contained the missing stock's classification.

This created a stale-readiness failure for BSE after `920211.BJ` entered the
current research universe later than the last full Shenwan rewrite.

## What Changes

- Run `industry_standard_sync` after the market close window instead of before
  the trading day starts.
- Force A-share instrument-master governance before the A-share
  `daily_data_update` reads its tradable universe.
- Force A-share instrument-master governance before `industry_standard_sync`
  resolves its current research target universe.
- When Shenwan source files are unchanged but authoritative membership coverage
  is incomplete, repair missing current memberships from cached
  `industry_classification_history` plus `industry_taxonomy`.
- Keep degraded reporting when cached history cannot cover the missing
  instruments.

## Impact

- Affected runtime paths: `DataManager.update_daily_data()`,
  `DataManager.run_industry_standard_sync()`.
- Affected storage reads: `industry_classification_history`,
  `industry_taxonomy`, `industry_memberships`.
- Affected scheduler config: `daily_data_update` and `industry_standard_sync`
  master-governance policy, plus `industry_standard_sync` cron time.
- No database schema change.
