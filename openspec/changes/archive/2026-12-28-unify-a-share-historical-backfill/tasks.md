## 1. Contracts And Safe Storage

- [x] 1.1 Extend TDX audit upsert with a raw-event mode that preserves existing computed factor and validation fields
- [x] 1.2 Add a governed DataManager XDXR history backfill service that includes inactive stocks, lifecycle filtering, date filtering, timeouts, and structured counters
- [x] 1.3 Add deferred TDX factor derivation so missing prior-close events remain persisted as pending and later runs can update them

## 2. Historical Readiness And Resume

- [x] 2.1 Add normalized A-share historical backfill parameter and scope validation helpers
- [x] 2.2 Add exchange-inception-aware trading-calendar coverage checks that block quote requests on missing coverage
- [x] 2.3 Add parameter-bound, atomically saved checkpoint manifests with frozen universe and per-stage completion state
- [x] 2.4 Extend range quote backfill with optional instrument filters and factor-sync control while preserving existing defaults

## 3. Scheduler Orchestration

- [x] 3.1 Implement the `a_share_daily_data_historical_backfill` manual stage pipeline with dry-run planning, governed universe, calendar gate, chunked quote work, dividends, factors, and normalized status
- [x] 3.2 Add bounded Scheduler/Telegram stage reporting for checkpoint, blockers, coverage, failures, and pending factors
- [x] 3.3 Register the manual-only Scheduler job and template/example configuration with no cron trigger and dry-run default
- [x] 3.4 Update generic Scheduler success semantics and runtime parameter handling for the new normalized dry-run and blocked results without changing existing task behavior

## 4. Verification

- [x] 4.1 Add unit tests for raw XDXR persistence, computed-field preservation, inactive/lifecycle universe behavior, and pending factors
- [x] 4.2 Add unit tests for parameter normalization, checkpoint identity/resume, and calendar coverage gates
- [x] 4.3 Add Scheduler task/config/report tests covering dry-run, blocked, partial, and successful stage results
- [x] 4.4 Run focused regression tests for existing daily update, range backfill, factor backfill, repair-universe governance, and Scheduler dependencies

## 5. Operational Documentation

- [x] 5.1 Document dry-run-first invocation, limited write smoke testing, resume/checkpoint behavior, stage scopes, and non-impact on production factor data
- [x] 5.2 Validate OpenSpec artifacts and record implementation completion status

## 6. Source-Scan Reliability Follow-up

- [x] 6.1 Add `scan_sources` parameter normalization and a read-only Scheduler source-scan path that never saves checkpoints or business rows
- [x] 6.2 Add TDX XDXR silent-disconnect detection with one health probe, reconnect, and retry
- [x] 6.3 Distinguish plan preview and source-scan completion in bounded operator reports
- [x] 6.4 Add unit tests for scan-only no-write behavior, factor counting, report labels, and XDXR reconnect handling
- [x] 6.5 Update configuration examples and operator documentation with source-scan commands and semantics
- [x] 6.6 Run focused regression tests, validate OpenSpec, and perform a bounded live XDXR scan
