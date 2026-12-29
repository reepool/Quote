# Equity Trading Calendar Readiness & Rollout Audit (2026-12-28)

> Audit mode: Read-only inspection of production `data/quotes.db` (`file:data/quotes.db?mode=ro`), `config/03_data.json`, and `config/05_scheduler.json` for OpenSpec change `define-equity-trading-calendar-status` (Tasks 1.1 & 3.2). Zero production writes and zero extra BaoStock requests were executed.

## 1. Per-Market Production `trading_calendar` Coverage

| Exchange | Qualified Verified Coverage (`source` qualifying) | Unverified / Legacy Rows (`source IS NULL`) | Explicit `is_trading_day=0` | `session_type='half_day'` | Latest Row Date | Current Calendar Route (`config/03_data.json`) |
|---|---|---|---|---|---|---|
| **SSE** | `baostock` open (`full_day`): 8,675 rows (`1990-12-19`..`2026-07-10`); `baostock` closed: 4,334 rows (`1990-12-22`..`2026-09-27`) | 122 open-only rows (`2026-06-10`..`2026-12-31`, overwritten by `akshare` Sina) | Ends `2026-09-27` (31 closed days missing in `2026-10-01`..`2026-12-28`) | 0 | `2026-12-31` | `["akshare", "baostock"]` |
| **SZSE** | `baostock` open (`full_day`): 8,677 rows (`1990-12-19`..`2026-07-10`); `baostock` closed: 4,334 rows (`1990-12-22`..`2026-09-27`) | 120 open-only rows (`2026-06-17`..`2026-12-31`, overwritten by `akshare` Sina) | Ends `2026-09-27` | 0 | `2026-12-31` | `["akshare", "baostock"]` |
| **BSE** | `baostock` open (`full_day`): 8,677 rows (`1990-12-19`..`2026-07-10`); `baostock` closed: 4,310 rows (`1990-12-22`..`2026-07-12`) | 120 open-only rows (`2026-06-17`..`2026-12-31`, overwritten by `akshare` Sina) | Ends `2026-07-12` | 0 | `2026-12-31` | `["akshare", "baostock"]` |
| **HKEX** | **0 verified rows** | 9,049 open-only rows (`1990-12-19`..`2027-03-01`) | **0 rows** | **0 rows** | `2027-03-01` | `["akshare"]` (`akshare_local_holidays` heuristic only) |

### Key Concrete Production Samples Observed

1. **HKEX 2026-12-24 (Half-Day) & 2026-12-25 (Christmas Closed)**:
   - `trading_calendar` has `2026-12-24` as `is_trading_day=1, source=NULL, session_type=NULL` (missing both provenance and `half_day` session type).
   - `trading_calendar` has **no row** for `2026-12-25` (absent row, not explicit `is_trading_day=0`).
   - `daily_quotes` for HKEX has `2,890` (`12-21`), `2,890` (`12-22`), `2,886` (`12-23`), `2,884` (`12-24`), and `0` (`12-25`).
2. **A-share (`SSE`/`SZSE`/`BSE`) `2026-06-10..2026-12-31` Overwrite & `2027-01-01` Cliff**:
   - Previously, `routing.calendar.a_stock = ["akshare", "baostock"]` caused `akshare` Sina open-only rows (`source=NULL`) to overwrite `baostock` rows from June 2026 onward and omit weekends/National Day after `2026-09-27`.
   - With `define-equity-trading-calendar-status` implemented, `akshare` rows are tagged `akshare_sina` / `akshare_local_holidays` (tier 0, unqualified), cannot overwrite verified rows, and trigger gap-only fallback to `baostock`.
   - **Imminent cliff**: All three A-share exchanges have **zero calendar rows after `2026-12-31`** (3 days from audit date `2026-12-28`).
   - **Downstream impact verified**: `a_share_daily_data_historical_backfill` (`index_composition` stage) currently fails `evaluate_calendar_coverage('SSE', 2004-01-02, 2026-12-28)` with `missing_days=31` (`2026-10-01`..`2026-12-28`) specifically because of those omitted closed days, whereas `2004-01-02..2026-09-27` passes with `missing_days=0`.

## 2. Proposed Production Enablement Scope & Pre-Rollout Blockers

Production deployment / service restart and historical calendar backfills are **not authorized** by this change and require separate operator approval. Before restarting `quote-system.service` on this code:

### Ready After Bounded Near-Term Refresh (`SSE`, `SZSE`, `BSE`)
- **Proposed initial scope**: Daily updates & near-term catchup from `2026-06-01` onward (plus historical `1990-12-19..2026-07-10` already verified by `baostock`).
- **Blocker A1 (Mandatory before restart)**: Refresh `SSE`, `SZSE`, `BSE` calendar via BaoStock for `2026-06-01..2027-12-31` (or BaoStock's latest published horizon) so `2026-06-10..2026-12-31` unverified `<NULL>` rows and missing `2026-09-28..2026-12-31` closed days are replaced with verified `source='baostock'` open/closed records, and `2027-01-01+` coverage is populated before New Year.
- **Recommendation A2**: Reorder `routing.calendar.a_stock` in `config/03_data.json` to `["baostock", "akshare"]` (or keep gap-only fallback, which already prevents `akshare_sina` from short-circuiting BaoStock while avoiding wasted Sina calls).
- **Historical scope not covered by auto-backfill**: Any BSE dates before official BSE launch (`2021-11-15`) or dates outside BaoStock's published horizon remain governed by their existing verified evidence without fabricating closures.

### Blocked Pending Authoritative Source (`HKEX`)
- **Blocker H1 (Hard blocker before enabling strict enforcement on `hk_daily_data_update`)**: `HKEX` has **0 verified rows** in `data/quotes.db`, and `routing.calendar.hk_stock = ["akshare"]` only returns unqualified `akshare_local_holidays` (`holidays.HongKong()` heuristic). Restarting `quote-system.service` before loading verified HKEX exchange calendar evidence will block `hk_daily_data_update` (17:30 HKT) as `calendar_unknown`.
- **Required prerequisite for HKEX**: Import verified HKEX securities trading calendar records (explicit `open`, `half_day`, and `closed` dates from HKEX official schedule/circulars, tagged e.g. `source='hkex_official'` or `hkex_circular`) covering at least the active rollout horizon (`2026-12-01..2027-12-31`), and wire a sustainable official HKEX calendar adapter before enabling HKEX automatic refresh.
- **Unchanged EOD timing**: Half-day sessions (such as `2026-12-24` and `2026-12-31`) resolve to `open` with `session_type='half_day'` and keep the existing `17:30 HKT` `hk_daily_data_update` schedule without early triggering.

## 3. Temporary Dev Artifact Cleanup Summary

- Verified no temporary test databases or scratch files were written to `/tmp`, `/var/tmp`, or repository root; all pytest/SQLite temp artifacts ran under `TMPDIR=/home/python/Quote/data/QuoteBak`.
- Removed stray test-generated `data/reports/daily_update_report_2026-12-24.json` after mocking report generation in unit tests.
