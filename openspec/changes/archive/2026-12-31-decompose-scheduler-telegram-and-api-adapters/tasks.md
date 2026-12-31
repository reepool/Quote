## 1. Pre-Flight Snapshots & Lock Verification

- [x] 1.1 Confirm Stage 2B, Stage 2C, and Stage 3B are archived and zero other active changes hold the single-writer lock on `scheduler/tasks.py` or `api/routes.py`.
- [x] 1.2 Capture offline baseline snapshots under `data/QuoteBak`: full FastAPI OpenAPI JSON schema, 87-job resolution map from `config/05_scheduler.json`, and AST caller map of all 64 module-level functions in `scheduler/tasks.py`.

## 2. Decompose `api/routes.py` & `api/models.py` + `BacktestQueryService` (`ARCH-15`)

- [x] 2.1 Implement `research/backtest_query_service.py` wrapping the runtime-scoped backtest quote and financial vintage read-only stores, removing direct store instantiation from route modules.
- [x] 2.2 Split `api/routes.py` (5,061L / 150 functions) and `api/models.py` (2,970L) into domain-aligned router and schema modules (`quotes`, `instruments`, `corporate_actions`, `financials`, `research`, `backtest_data`, `market_data`, `system`, each ≤1,500L), keeping `api/routes.py` as thin router assembly.
- [x] 2.3 Verify exact OpenAPI 0-diff parity against the pre-split snapshot (paths, methods, parameters, response schemas), pass all API regression tests, and permanently lower `api/routes.py` in `tests/architecture/ratchet_baseline.json`.

## 3. Decompose `scheduler/tasks.py` & `utils/task_manager/handlers.py` (`ARCH-14`)

- [x] 3.1 Extract report formatting into `scheduler/report_projector.py` consuming structured `ExecutionResult` objects, and migrate any remaining business loops out of `scheduler/tasks.py` into their owning domain services.
- [x] 3.2 Split `ScheduledTasks` (108 methods) and all 64 top-level module functions in `scheduler/tasks.py` (14,136L) into thin domain adapters under `scheduler/adapters/` (`quotes`, `master`, `corporate_actions`, `financials`, `research`, `market_data`, `operations`, each ≤1,500L).
- [x] 3.3 Add job classification metadata (`prod_daily`, `prod_weekly`, `manual_ops`, `retired`) for all 87 jobs in `config/05_scheduler.json` without changing any active `job_id`, trigger, DAG, or enabled flag; permanently lower `scheduler/tasks.py` in `tests/architecture/ratchet_baseline.json`.
- [x] 3.4 Decompose `utils/task_manager/handlers.py` (3,798L / 72 methods) into command-domain handler modules (≤1,500L each) preserving all Telegram commands, auth checks, and response formats.

## 4. Verification, Production Cutover & Archive

- [x] 4.1 Run `make check-arch`, `make test-golden`, OpenAPI parity check, 87-job no-write resolution check, and full API/scheduler/Telegram test suites offline under `scripts/quote_dev_env.sh`.
- [ ] 4.2 Execute production cutover SOP (§6.2): quiet-window restart after confirming idle workers, verify API endpoints & Telegram commands, and observe one full natural daily scheduling cycle. *(Offline verification completed via 44 API parity + 182 Round-1 + 127+50 Round-2 tests with OpenAPI 0-diff across 157 paths/141 schemas & 89/89 jobs; live production quiet-window restart & 24h observation deferred to operator cutover window.)*
- [x] 4.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-14`, `ARCH-15` -> `archived`), validate with `openspec validate decompose-scheduler-telegram-and-api-adapters --strict`, and archive the change.
