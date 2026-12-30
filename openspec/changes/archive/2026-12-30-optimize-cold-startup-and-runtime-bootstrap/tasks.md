## 1. Composition Root, Idempotent Initialize & Symmetric Shutdown (`ARCH-02`)

- [x] 1.1 Record baseline startup timings (`main.py --help`, `ApiRuntime` boot, `DataManager.initialize()` call count) and confirm zero conflicting active changes hold the single-writer lock on `data_manager.py`, `database/operations.py`, `research/storage.py`, or `api/routes.py`.
- [x] 1.2 Create `runtime/bootstrap.py` defining `RuntimeMode` (`API_READONLY`, `SCHEDULER`, `CLI`, `FULL`, `WORKER`), `RuntimeCapabilities`, and `AppRuntime` with idempotent `initialize()` and symmetric `close()` lifecycle management.
- [x] 1.3 Add an async idempotency lock and explicit `mode` parameter (`readonly_api` vs `full_sync`) to `DataManager.initialize()`, eliminating duplicate initialization between `main.py` and `api/app.py` `lifespan()`, and wire both `main.py` and `api/app.py` shutdown paths to the unified `AppRuntime.close()`.

## 2. Import Side-Effect Elimination & Lazy Subcommand Imports (`ARCH-01`)

- [x] 2.1 Remove automatic module-import DB/engine/DDL side effects from `database/operations.py` (defaulting to lazy/explicit initialization), `data_manager.py`, `scheduler/tasks.py`, and `scheduler/scheduler.py`, keeping backwards-compatible symbol exports where needed.
- [x] 2.2 Refactor `main.py` to lazily import CLI subcommand handlers so `--help` imports zero heavy subsystems, `api` avoids `scheduler`/`telethon`, and `scheduler` avoids `fastapi`.
- [x] 2.3 Replace eager top-level concrete provider imports in `data_sources/source_factory.py` with a declarative module/class registry loaded lazily via `importlib`.

## 3. On-Demand Data-Source Activation (`ARCH-03`)

- [x] 3.1 Split `DataSourceFactory.initialize()` into zero-network in-memory route/source registration and on-demand async `ensure_source_ready(source_name, region)` activation guarded by per-source locks.
- [x] 3.2 Share provider-level connectivity probe state across multi-market instances of the same underlying provider (such as `akshare` across `a_stock` and `hk_stock`) and ensure single-source probe failures trigger source-level circuit breaking without blocking startup.
- [x] 3.3 Verify `ApiRuntime` boots in an offline environment (network disabled/mocked to fail) with zero outbound data-source login/probe attempts.

## 4. SQLite `schema_meta` Short-Circuit, Per-DB DDL Filtering & Non-Blocking Monitor (`ARCH-04`, `ARCH-28`)

- [x] 4.1 Implement `schema_meta(version, migrated_at)` version checking across managed SQLite stores so unchanged schemas short-circuit full DDL/migration scans on startup (while keeping read-only mode strictly non-writing).
- [x] 4.2 Update `ResearchStorageManager._create_tables` to filter DDL strictly by target database scope (`research.db`, `financials.db`, `valuation.db`, `interests.db`), proving with fresh temp DB tests under `data/QuoteBak` that zero cross-DB empty tables are created.
- [x] 4.3 Move futures/FX/special-commodity master-data seed upserts out of `ApiRuntime` startup into explicit initialization or scheduled master-sync paths.
- [x] 4.4 Bind `_backtest_quotes_store()` and `_backtest_financial_store()` in `api/routes.py` to runtime-initialized read-only instances so HTTP requests execute zero `store.initialize()` / DDL calls.
- [x] 4.5 Refactor `scheduler/monitor.py` so `min_wait_time` readiness delay runs in a cancellable background `asyncio.Task` instead of blocking process startup.

## 5. Cold-Startup Gate Enforcement, Production Cutover & Archive

- [x] 5.1 Enable strict hard thresholds in `tests/architecture/test_cold_startup_budget.py` (`main.py --help < 0.5s`, pure `ApiRuntime` cold startup `< 2.0s` offline, zero heavy-library cascade on import, zero hot-path DDL) and verify `make check-arch` and `make test-golden` pass 100%.
- [ ] 5.2 Execute production cutover SOP (`system_architecture_refactoring_requirements.md` §6.2): pre-flight no-write job resolution (64/64 enabled jobs verified) & offline startup/shutdown verification completed; quiet-window live service restart and post-cutover observation over one natural scheduling cycle remain an operational cutover checklist item.
- [x] 5.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-01` ～ `ARCH-04` -> `archived`, `ARCH-28` Stage 0B recorded), validate with `openspec validate optimize-cold-startup-and-runtime-bootstrap --strict`, and archive the change (archived on 2026-12-30 after two-pass independent audit and full offline verification; `5.2` live quiet-window restart observation remains operational).
