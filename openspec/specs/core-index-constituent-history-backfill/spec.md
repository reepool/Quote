# core-index-constituent-history-backfill Specification

## Purpose
TBD - created by archiving change backfill-core-index-constituent-history. Update Purpose after archive.
## Requirements
### Requirement: Supported historical index universe
The system SHALL backfill historical membership only for index/date query capabilities proven by the configured source registry, and SHALL initially support `000300.SH`, `000905.SH`, and `000016.SH`. It MUST report unproven indexes such as `000852.SH` as unavailable rather than substituting current constituents.

#### Scenario: Supported core index is planned
- **WHEN** an operator requests a bounded history range for `000300.SH`
- **THEN** the planner maps it to the BaoStock HS300 historical query and reports deterministic observation dates

#### Scenario: Unsupported index fails closed
- **WHEN** an operator requests `000852.SH` without a proven historical provider capability
- **THEN** the stage reports `unavailable` with zero provider requests and writes no snapshot

### Requirement: Governed BaoStock access
All historical BaoStock calls SHALL use the existing `BaostockSource`, project quota state, and session lock. The system MUST reserve quota before each actual SDK call, MUST execute a single BaoStock session serially, and MUST stop without bypass when quota, lock, timeout, or network controls reject a call.

#### Scenario: Dry-run preserves quota
- **WHEN** an operator runs the index composition stage with `dry_run=true`
- **THEN** the report includes estimated calls and remaining headroom while login, query, logout, and quota state remain untouched

#### Scenario: Daily reserve prevents execution
- **WHEN** planned calls would consume configured capacity reserved for daily jobs
- **THEN** write execution stops before network access and reports insufficient quota headroom

#### Scenario: Existing session owns the lock
- **WHEN** another local BaoStock task holds the shared session lock
- **THEN** the stage stops with a retryable session-conflict result and does not create a parallel session

### Requirement: Bounded observation planning
The production planner SHALL create deterministic observation dates from every in-range governed trading day and SHALL report the sampling precision. It MUST support a monthly mode only for bounded probes, and MUST execute production queries in resumable batches below configured hourly and daily headroom.

#### Scenario: Multi-month production range is planned
- **WHEN** a date range crosses multiple calendar months
- **THEN** the production plan contains every sorted unique in-range trading day

#### Scenario: Batch query ceiling is reached
- **WHEN** incomplete planned observations remain after the configured per-run query ceiling
- **THEN** the service checkpoints the successful frontier, reports partial status, and resumes later without refetching completed units

#### Scenario: Non-trading boundary is normalized
- **WHEN** a requested boundary is not a trading day
- **THEN** the planner uses a documented in-range trading boundary or reports that no observation date exists

### Requirement: Source response quality and normalization
The backfill SHALL normalize BaoStock codes to canonical instrument IDs, sort and deduplicate members, and validate every response against configured index-specific count guardrails. Empty, malformed, duplicate-conflicting, or implausibly partial responses MUST NOT be persisted.

#### Scenario: Valid response is normalized
- **WHEN** a source response contains valid `sh.600000` and `sz.000001` member codes
- **THEN** the stored members use `600000.SH` and `000001.SZ` in deterministic order

#### Scenario: Partial response is blocked
- **WHEN** an HS300 response falls below its configured minimum member count
- **THEN** the date is recorded as a quality failure, no snapshot is written, and later dates are not used to silently fill the gap

### Requirement: Immutable membership-only snapshots
Accepted observations SHALL be stored as immutable membership snapshots with deterministic semantic hashes. Historical member weights MUST remain null unless a source proves date-specific weights, and readiness MUST distinguish `membership_ready` from `weight_deferred`.

#### Scenario: Membership snapshot has no fabricated weights
- **WHEN** a valid BaoStock membership response is persisted
- **THEN** all member weights are null and the snapshot/API metadata reports membership ready and historical weights deferred

#### Scenario: Identical replay is idempotent
- **WHEN** the same normalized source response is replayed for the same index and observation date
- **THEN** no new snapshot, member, validity, or change-log row is created

#### Scenario: Immutable identity conflicts
- **WHEN** different normalized content is presented under an existing immutable snapshot identity
- **THEN** the write fails explicitly and leaves the existing snapshot unchanged

### Requirement: Honest temporal semantics
The system SHALL store the historical source observation date separately from the aware local acquisition timestamp. In the absence of source publication evidence, `available_at` and validity decision time MUST equal the acquisition time and MUST NOT be backdated to the observation date.

#### Scenario: Strict query before acquisition fails
- **WHEN** a strict constituent query uses `known_at` earlier than the backfill acquisition timestamp
- **THEN** the API returns unavailable and does not expose the later-acquired snapshot

#### Scenario: Effective-date-only query is explicit
- **WHEN** a consumer uses non-strict mode for a historical as-of date
- **THEN** the API may return the effective membership and clearly labels availability quality as local backfill observation

### Requirement: Validity interval derivation
The system SHALL derive non-overlapping membership validity intervals from consecutive changed observations. Equal consecutive member hashes SHALL collapse, no interval SHALL start before the first accepted observation, and a missing/failed observation SHALL remain visible as a coverage gap.

#### Scenario: Unchanged trading days collapse
- **WHEN** consecutive trading-day observations have identical normalized members
- **THEN** only the first changed snapshot defines the continuing interval and the later observation is retained in checkpoint evidence without a duplicate snapshot

#### Scenario: Membership change closes prior interval
- **WHEN** a later accepted observation has a different member hash
- **THEN** the prior interval ends exclusively on the later observation date and the new interval begins on that date

### Requirement: Resumable historical workflow
The existing `a_share_daily_data_historical_backfill` job SHALL own the `index_composition` historical stage. The stage SHALL persist a plan-bound checkpoint after each successful bounded unit and SHALL resume only when the requested plan hash matches.

#### Scenario: Interrupted batch resumes
- **WHEN** a run stops after some index/date observations were acquired and persisted
- **THEN** a matching resume skips completed units and continues from the next incomplete unit

#### Scenario: Changed plan does not reuse checkpoint
- **WHEN** dates, indexes, sampling policy, source profile, or quality guardrails differ from the checkpoint plan
- **THEN** the service creates or requires a distinct checkpoint and does not mix results

### Requirement: Verification and production safeguards
Production backfill SHALL require successful unit tests, no-network dry-run, bounded live source probe, temporary-database validation, database backup with hash and integrity check, chunked execution, API/PIT/readiness validation, and idempotent replay. The production path MUST be additive and MUST NOT clear existing tables.

#### Scenario: Temporary database validation succeeds
- **WHEN** a representative historical range is written to a temporary database
- **THEN** validation confirms expected member-count ranges, canonical codes, non-overlapping intervals, API pagination, PIT behavior, and unchanged replay

#### Scenario: Production prerequisites are missing
- **WHEN** backup, disk capacity, integrity check, quota headroom, or live probe evidence is absent
- **THEN** production write does not start and the report identifies the missing prerequisite
