## 1. Official Source Adapter

- [x] 1.1 Add normalized CNInfo dividend and allotment response models and description parsing helpers
- [x] 1.2 Implement a sequential CNInfo provider around the existing AkShare CNInfo adapters with explicit success, empty, partial, and indeterminate states
- [x] 1.3 Add unit tests for field normalization, per-share units, missing fields, and malformed empty responses

## 2. Storage And Coverage Governance

- [x] 2.1 Add source-neutral corporate-action observation and instrument coverage models
- [x] 2.2 Bootstrap the additive tables on existing SQLite databases
- [x] 2.3 Implement deterministic idempotent observation upserts, coverage upserts, and paginated reads
- [x] 2.4 Add database tests for revisions, confirmed empty histories, and partial coverage

## 3. Historical Backfill Workflow

- [x] 3.1 Implement DataManager universe planning and checkpointed CNInfo backfill orchestration
- [x] 3.2 Ensure dry-run performs no network calls or writes and resume skips completed instruments
- [x] 3.3 Add partial-status and completeness reporting for missing dates, source failures, and historical announcement recovery requirements

## 4. Scheduler And API

- [x] 4.1 Register `a_share_cninfo_corporate_action_backfill` as a manual-only scheduler task with conservative rate limits
- [x] 4.2 Add a concise Telegram report for dry-run, success, partial, and failure outcomes
- [x] 4.3 Add a paginated read-only API for official observations and coverage state
- [x] 4.4 Add scheduler and API unit tests

## 5. Verification And Documentation

- [x] 5.1 Run focused unit and regression tests plus syntax and diff checks
- [x] 5.2 Run bounded live probes for normal SSE/SZSE, BSE, and delisted instruments without a full-market crawl
- [x] 5.3 Document the task commands, data semantics, source limitations, and production isolation

## 6. Review Hardening

- [x] 6.1 Enforce a real adapter-level HTTP timeout while preserving one sequential request stream
- [x] 6.2 Normalize failed and zero-allocation rights issues without treating them as implemented events
- [x] 6.3 Reconcile complete source snapshots with current/inactive observation lineage
- [x] 6.4 Store and query coverage independently for each requested date interval, including existing-schema migration
- [x] 6.5 Add focused tests, rerun review, and verify production-factor isolation before commit
