## 1. Provider And Planning

- [x] 1.1 Add governed BaoStock historical constituent queries for HS300, ZZ500, and SZ50 without creating a second quota or session path.
- [x] 1.2 Implement canonical member normalization, index-specific count guardrails, deterministic daily trading-date planning with probe-only monthly mode, and unsupported-index fail-closed behavior.
- [x] 1.3 Add no-network quota estimation with configured daily-job reserve and expose current shared quota state safely.

## 2. Backfill Service And Storage

- [x] 2.1 Implement a resumable plan-bound index constituent history backfill service with per-unit acquisition artifacts and checkpoints.
- [x] 2.2 Persist deterministic membership-only snapshots, collapse unchanged observations, and append non-overlapping validity revisions with honest acquisition-time semantics.
- [x] 2.3 Extend constituent read/API readiness to distinguish membership availability from deferred historical weights while preserving existing response fields.

## 3. Existing Workflow Integration

- [x] 3.1 Replace the unavailable `index_composition` placeholder in `a_share_daily_data_historical_backfill` with the bounded service and keep the existing job as historical owner.
- [x] 3.2 Add configuration and operator reporting for supported indexes, sampling, request reserve, chunk size, checkpoint location, and explicit write mode.
- [x] 3.3 Document dry-run, resume, temporary-database, backup, production execution, and validation commands without adding a competing cron.

## 4. Automated Verification

- [x] 4.1 Add unit tests for date planning, source mapping, code normalization, guardrails, unsupported indexes, quota estimation, and zero-request dry-run.
- [x] 4.2 Add service/storage tests for checkpoints, resume, unchanged collapse, immutable replay, validity boundaries, gaps, membership-only readiness, and PIT behavior.
- [x] 4.3 Add scheduler and API tests proving scope isolation, parameter/report propagation, pagination compatibility, and no calls to unrelated historical stages.
- [x] 4.4 Run focused tests, broader affected suites, static/compile checks, OpenSpec validation, and review all implementation diffs.

## 5. Controlled Source And Temporary Database Validation

- [x] 5.1 Run a bounded live probe for one historical date per supported index through the shared BaoStock governor and record request deltas, fields, member counts, and normalized samples.
- [x] 5.2 Run a representative multi-year backfill into a temporary database in bounded chunks and validate integrity, coverage, intervals, readiness, PIT, pagination, checkpoints, and idempotent replay.
- [x] 5.3 Confirm Zhongzheng 1000 remains unavailable unless the live capability probe proves an approved historical method.

## 6. Production Backfill And Acceptance

- [x] 6.1 Inspect disk/quota headroom, create a recoverable `quotes.db` backup, record SHA-256, and verify both source and backup integrity before writes.
- [x] 6.2 Execute the supported-index production history in quota-safe resumable chunks, preserving daily-job reserve and recording checkpoints and request usage.
- [x] 6.3 Validate production row counts, member-count guardrails, interval coverage/gaps, API/PIT/readiness behavior, database integrity, and idempotent replay.
- [x] 6.4 Update the historical backfill ledger with actual production evidence, remaining weight/precision limitations, and forward-maintenance status.
