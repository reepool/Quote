## 1. Bounded In-Process Caches & Lightweight Query Efficiency (`ARCH-21`)

- [ ] 1.1 Create `utils/bounded_cache.py` implementing a thread-safe `BoundedTTLCache` (LRU + TTL + max_entries / optional max_bytes + active expired-key sweep).
- [ ] 1.2 Replace unbounded in-process state (`_factor_cache`, `_dcf_run_cache`, `RateLimitMiddleware.request_counts`, and source calendar/diagnostic caches) with `BoundedTTLCache` configured via typed `AppSettings`, adding high-cardinality memory-cap unit tests.
- [ ] 1.3 Eliminate unnecessary intermediate `pandas.DataFrame` allocations in lightweight API list endpoints and verify automatic cleanup of task-scoped temporary directories under `data/QuoteBak` on completion.

## 2. Full Worker-Loop Rollout & API Long-Task Convergence (`ARCH-20`)

- [ ] 2.1 Converge the 5 API long-running sync routes (`/research/commodities/series-catalog-sync`, `/research/commodities/policy-discovery`, `/research/commodities/price-sync`, `/research/commodities/calendar-governance`, `/research/futures/calendar/official-backfill`) onto managed scheduler/async job submission supporting run status lookup, exclusion, and `/stop` cancellation.
- [ ] 2.2 Produce the exact `26 remaining automatic jobs × 7 SQLite DBs` write-conflict matrix and verify loop-bound resource safety across all 26 jobs.
- [ ] 2.3 Migrate the 26 remaining automatic jobs in `config/05_scheduler.json` to worker event-loop execution (`run_on_main_loop=false`) in three controlled batches (Batch 1 low-risk/health/backup → Batch 2 research/vertical markets → Batch 3 core equity quotes & corporate actions), adding `worker_context.yield_checkpoint` to long loops and verifying API read P95 `<500ms` under load.
- [ ] 2.4 Verify `SIGTERM` graceful shutdown cancels active worker runs within `shutdown_grace_seconds`, leaves zero half-writes, and allows clean idempotent reruns.

## 3. Unified API Auth, CORS, SQL Whitelist, Health Probes & Contract Convergence (`ARCH-22`, `ARCH-27`)

- [ ] 3.1 Implement unified declarative FastAPI auth & scope dependencies in `api/security.py` consolidating trusted-identity and task-token checks (keeping legacy env/header aliases) with typed rollout toggle (`audit_log` -> `enforce`), protecting all 15 write/review/trigger POST endpoints and sensitive asset endpoints without impacting read-only endpoints.
- [ ] 3.2 Replace unrestricted production `cors_origins: ["*"]` with configurable environment CORS allowlists, and complete a static whitelist audit + architecture fitness gate covering every dynamic SQL table/column identifier.
- [ ] 3.3 Split real `GET /health/live` (process alive) and `GET /health/ready` (core SQLite DBs readable, `data/QuoteBak` writable, scheduler alive) probes while maintaining backwards-compatible `GET /health`; centralize one single application version constant across `api/app.py`, `/`, and all health endpoints.
- [ ] 3.4 Converge ordinary and new API routes onto one standard error envelope while preserving `annual_report_error.v1` compatibility; audit `access.log` and callers of stub `POST /data/validate` (`api/routes.py:5043`) and either wire real `DataValidator` logic or retire it via deprecation headers and sunset window.
- [ ] 3.5 Observe `auth_enforcement_mode=audit_log` across one full production cycle to confirm all legitimate internal/operator callers send valid credentials, then switch production configuration to `enforce`.

## 4. Compatibility Facade Sunset, Program Closeout & Archive (`ARCH-24`)

- [ ] 4.1 Run full-repo AST zero-caller audits across all transitional compatibility facades (`DataManager` legacy forwarding wrappers, `ResearchStorageManager`/`DatabaseOperations` transitional delegates, vertical-domain re-export shims) and classify the remaining `scripts/dev_validation/` scripts into retained `operator` runbooks vs `obsolete` removals.
- [ ] 4.2 Delete all verified zero-caller transitional compatibility facades and obsolete scripts after a clean production observation cycle, tightening `tests/architecture/ratchet_baseline.json` to final steady-state fitness rules (zero undocumented >1,500-line production files).
- [ ] 4.3 Execute final Stage 4 production closeout SOP (§6.2 & §7 Stage 4 exit criteria): confirm 100% green `make check-arch` + `make test-golden` + full test suite and two consecutive clean weekly production scheduling cycles with zero regression alerts.
- [ ] 4.4 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-20`, `ARCH-21`, `ARCH-22`, `ARCH-24`, `ARCH-27` -> `archived`, closing all `ARCH-01` ～ `ARCH-28`), validate with `openspec validate complete-concurrency-security-api-contracts-and-sunset --strict`, and archive the change.
