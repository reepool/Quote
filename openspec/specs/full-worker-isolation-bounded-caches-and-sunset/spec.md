# full-worker-isolation-bounded-caches-and-sunset Specification

## Purpose
TBD - created by archiving change complete-concurrency-security-api-contracts-and-sunset. Update Purpose after archive.
## Requirements
### Requirement: All long-running API triggers and remaining automatic scheduled jobs SHALL execute under unified three-tier concurrency isolation
The 5 long-running production sync POST endpoints (4 special-commodity syncs and 1 futures official calendar backfill) MUST converge onto the unified scheduler/async job submission channel rather than executing long loops directly inside FastAPI request contexts. All remaining 26 automatic scheduled jobs MUST be audited against the database write-conflict matrix and migrated in controlled batches to worker event-loop execution (`run_on_main_loop=false`) with `worker_context.yield_checkpoint` cooperative cancellation checkpoints so API read endpoints maintain P95 `< 500ms` during heavy scheduled workloads, and `SIGTERM` graceful shutdown produces zero half-writes with idempotent reruns.

#### Scenario: Heavy scheduled sync and API-submitted sync preserve API read latency and support `/stop` cancellation
- **WHEN** any migrated automatic job or API-submitted special-commodity/futures sync runs in the worker event loop alongside concurrent API read traffic
- **THEN** API read latency remains under the `<500ms` P95 SLO, concurrent jobs targeting the same SQLite DB serialize cleanly via write coordination, and `/stop` or `SIGTERM` cancels at the next `yield_checkpoint` without leaving partial database writes

### Requirement: All in-process caches SHALL be strictly bounded and lightweight list queries SHALL avoid unnecessary `pandas` allocations
Every in-process cache (`_factor_cache`, `_dcf_run_cache`, `RateLimitMiddleware.request_counts`, calendar/diagnostic caches) MUST use a shared bounded LRU+TTL container enforcing configured maximum entries/bytes and periodic expired-entry eviction. Lightweight API list endpoints MUST project query rows directly into dictionaries/Pydantic schemas without constructing unnecessary intermediate `pandas.DataFrame` copies, and task-scoped temporary files under `data/QuoteBak` MUST be auto-cleaned upon task completion.

#### Scenario: Bounded caches cap memory growth under high-cardinality traffic
- **WHEN** synthetic high-cardinality requests populate rate-limit counters, factor cache, and DCF run cache beyond configured `max_entries`
- **THEN** cache entry counts strictly stay at or below `max_entries`, expired entries are actively evicted, and memory usage plateaus rather than growing unboundedly

### Requirement: Zero-caller transitional compatibility facades and obsolete validation scripts SHALL sunset cleanly at program closeout
After AST reachability confirms zero remaining callers and at least one full production observation cycle has passed, all transitional compatibility wrappers accumulated across Stages 1–4 (`DataManager` legacy forwarding shells, `ResearchStorageManager`/`DatabaseOperations` transitional delegates, vertical-domain re-export shims, and verified obsolete `scripts/dev_validation/` one-off scripts) MUST be deleted, and all 28 `ARCH-01` through `ARCH-28` items in `docs/development/system_architecture_refactoring_requirements.md` §9.1 MUST transition to `archived` after two consecutive clean weekly production scheduling cycles.

#### Scenario: Post-sunset codebase passes all 12 quality standards and architecture fitness gates with zero legacy compatibility shells
- **WHEN** the architecture fitness suite and Golden Financial Invariant Suite run after Stage 4B sunset cleanup
- **THEN** zero undocumented compatibility shells remain, zero active production files exceed 1,500 lines without explicit governance approval, and all 5 fitness gates plus security/cache/concurrency regression suites pass 100%

