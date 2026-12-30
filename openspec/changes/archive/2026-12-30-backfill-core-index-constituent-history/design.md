## Context

`BacktestQuoteStore` already persists immutable index snapshots, member rows, validity revisions, and strict `known_at` reads. `BacktestDataMaintenance.ingest_index_snapshots` can accept normalized historical snapshots, and the A-share historical job already exposes an `index_composition` placeholder. The missing part is a historical provider path and a bounded execution service.

BaoStock exposes date-specific methods for HS300, ZZ500, and SZ50, but returns membership without weights or authoritative announcement timestamps. The provider now has a project-wide `BaostockAccessGovernor`, persistent request counter, and single-session lock shared with daily jobs. Historical acquisition must use those controls rather than import and call the BaoStock SDK independently.

The consumers are an external quantitative backtest platform and internal point-in-time APIs. Effective membership history is useful, but it must not be represented as knowledge available to a historical strategy when it was only acquired during this backfill.

## Goals / Non-Goals

**Goals:**

- Backfill reproducible membership history for `000300.SH`, `000905.SH`, and `000016.SH` from a proven free date-specific source.
- Minimize BaoStock requests while detecting membership changes at a documented sampling resolution.
- Share existing quota/session governance, expose dry-run request budgets, and support restart from checkpoints.
- Store deterministic immutable snapshots and non-overlapping validity intervals without fabricating weights or publication time.
- Verify temporary and production databases for completeness, PIT behavior, idempotency, and API readiness.

**Non-Goals:**

- Historical weights, index divisor, free-float factors, or industry return calculation.
- Claiming constituent knowledge before the actual acquisition timestamp when source publication evidence is absent.
- Supporting Zhongzheng 1000 before a historical source capability is proven.
- Starting a separate cron or bypassing `a_share_daily_data_historical_backfill` and `index_master_governance_sync` ownership.
- Reconstructing exact intramonth effective dates that the source response does not prove.

## Decisions

### 1. Reuse `BaostockSource` and its access governor

Add a bounded historical index-membership method to `BaostockSource`. It performs login, query, row collection, and logout through `_run_bs_call`, so every actual SDK call is reserved in the shared quota file and the complete session holds the shared lock. The service never imports BaoStock directly.

Alternative: create a small standalone BaoStock script. Rejected because it would create an uncounted competing session and violate the existing operational quota contract.

### 2. Plan every trading-day observation and execute bounded batches

The production planner selects every in-range trading day from the governed SSE calendar. BaoStock is queried once per supported index and observation date, while consecutive responses with the same normalized member hash collapse to one stored change snapshot. A configurable monthly mode exists only for source probes and temporary validation.

Daily observation avoids shifting a rebalance to month end. The service executes at most 4,000 constituent queries per run by default, below the configured 5,000 hourly ceiling, checkpoints each unit, and resumes later. The total baseline is expected to require several batches and must preserve 5,000 daily requests for existing jobs.

### 3. Separate effective observation from knowledge time

For BaoStock rows, `effective_date` and `reference_date` are the requested observation date. `available_at` and `decision_available_at` are the aware timestamp when the response was acquired locally, with `availability_quality=local_backfill_observation`. Strict `known_at` reads before that timestamp fail closed.

Alternative: use midnight on the historical query date as `available_at`. Rejected because that would create look-ahead knowledge unsupported by the source.

### 4. Persist membership-only readiness honestly

A source response is accepted only when all member codes normalize, no duplicate members remain, and the member count is within an index-specific guardrail. Accepted snapshots use `completeness_state=complete` for membership, `weight_unit=null`, member `weight=null`, and explicit metadata `membership_readiness=ready`, `weight_readiness=deferred`.

Current official weights and equal weights are not substitutes for historical weights. API results surface both readiness dimensions so membership consumers can proceed while weight-dependent strategies remain blocked.

### 5. Use deterministic identities and append-only validity revisions

Snapshot identity is derived from index, observation date, source profile, and normalized member hash. Member rows are sorted by canonical instrument ID. A rerun of the same source response is unchanged; a different response for the same immutable identity fails rather than mutating history.

For each changed snapshot, validity starts on its observation date and ends at the next changed snapshot's observation date. The last interval ends after the last successfully acquired observation, not the requested end date, so a partial batch cannot claim unacquired coverage. No interval is synthesized before the first accepted snapshot.

### 6. Run as a resumable stage of the existing historical job

The `index_composition` scope invokes a dedicated backfill service from `a_share_daily_data_historical_backfill`. A checkpoint records the immutable plan hash, completed index/date requests, response hashes, inserted snapshot IDs, and quota counters. Resume requires the same plan hash; changing the range or index set creates a new checkpoint.

Dry-run performs no login and no network request. It reads quota state, computes planned calls including login/logout overhead, applies configured reserve capacity, and reports whether the plan can run today. Write mode stops before the next call when quota headroom, session ownership, network health, or response quality fails.

### 7. Keep Zhongzheng 1000 capability gated

The service registry contains only the three verified BaoStock methods. A bounded capability probe can record that no supported method exists for `000852.SH`; it cannot enable production backfill. Adding it later requires source evidence and an OpenSpec update or explicit artifact revision.

## Risks / Trade-offs

- [A daily response can still reflect a change after its official announcement/effective timestamp] -> Preserve the observation-date basis and do not claim official announcement precision until that evidence is added.
- [BaoStock may return an empty or partial response] -> Enforce index-specific member-count guardrails, store no snapshot, and checkpoint the failure for operator review.
- [Backfill acquisition time makes strict historical `known_at` queries unavailable before 2026] -> Preserve truth; consumers needing reconstructed effective-date-only history must opt into non-strict mode and accept the limitation.
- [Quota state can change between planning and execution] -> Reserve before every call and stop cleanly; dry-run is an estimate, not a reservation.
- [A partial batch may be mistaken for full-range coverage] -> End validity at the successful observation frontier and report `batch_query_limit_reached` until resumed.
- [Production write failure after network acquisition] -> Retain normalized batch artifacts/checkpoints so database ingestion can resume without repeating successful source calls where possible.

## Migration Plan

1. Add provider, planner, checkpoint, normalization, and readiness tests with fixture responses and no live network dependency.
2. Run a no-network dry-run for a narrow range and verify quota estimates and zero usage changes.
3. Run a bounded live probe for one date per supported index and inspect member counts, code normalization, response semantics, and quota increments.
4. Execute a multi-year temporary-database backfill in bounded chunks; validate hashes, intervals, API pages, strict/non-strict PIT behavior, and idempotent replay.
5. Back up `quotes.db`, record SHA-256 and `PRAGMA quick_check`, then run production chunks with checkpointing and quota reserve.
6. Validate production counts and sample dates, rerun idempotently, and enable forward maintenance only after the historical baseline passes.
7. Rollback uses the recorded database backup if production validation fails; source artifacts and checkpoints are retained for diagnosis. No destructive table-wide cleanup is part of the normal path.

## Open Questions

- Whether a free official announcement archive can later provide exact rebalance effective dates and historical publication timestamps.
- Whether an independently verified free source can provide Zhongzheng 1000 membership and historical weights.
