# lazy-runtime-bootstrap-and-cold-startup Specification

## Purpose
TBD - created by archiving change optimize-cold-startup-and-runtime-bootstrap. Update Purpose after archive.
## Requirements
### Requirement: Production modules SHALL execute zero I/O, DDL, or heavy-library cascading on import
Importing `main`, `database.operations`, `data_manager`, `scheduler.tasks`, `scheduler.scheduler`, or `data_sources.source_factory` MUST NOT open SQLite connections, run schema DDL/migrations, spawn background threads, perform network calls, or eagerly import heavy third-party data-source packages (`akshare`, `yfinance`, `baostock`, `pytdx`, `paddleocr`). `main.py` MUST lazily import subsystem entrypoints per CLI subcommand so `python main.py --help` completes in under `0.5s` without importing FastAPI, APScheduler, Telethon, or data-source clients.

#### Scenario: CLI help executes rapidly with zero heavy subsystem imports
- **WHEN** a fresh Python subprocess runs `python main.py --help`
- **THEN** the command exits 0 in under `0.5s` and `sys.modules` contains none of `fastapi`, `apscheduler`, `telethon`, `akshare`, `yfinance`, `baostock`, or `pytdx`

#### Scenario: Importing core storage and factory modules performs zero side effects
- **WHEN** a fresh Python subprocess imports `database.operations`, `data_sources.source_factory`, and `data_manager`
- **THEN** zero SQLite files are opened or created, zero DDL statements run, and zero outbound network sockets are opened

### Requirement: Explicit composition root SHALL enforce idempotent initialization and symmetric shutdown across all entrypoints
The system MUST provide a composition root (`runtime/bootstrap.py`) defining minimal runtime views (`ApiRuntime`, `SchedulerRuntime`, `CliRuntime`, `WorkerRuntime`). Calling `initialize()` repeatedly within the same process MUST be idempotent (preventing the `main.py` + `api/app.py` double-initialization defect), and both `main.py` and `api/app.py` MUST execute the same symmetric `Runtime.close()` shutdown sequence releasing database engines, active data-source sessions, LLM coordinator resources, annual-profile background tasks, and Telegram clients.

#### Scenario: Starting API via `main.py api` initializes subsystems exactly once
- **WHEN** `main.py api` starts uvicorn and FastAPI enters its `lifespan` startup hook
- **THEN** `ApiRuntime` initializes shared read-only storage and services exactly once (zero duplicate initialization of `DataManager`, research stores, or backtest stores)

#### Scenario: Exiting CLI, API, or Full mode runs symmetric resource teardown
- **WHEN** a process started via `main.py api`, `main.py full`, `main.py scheduler`, or `main.py run-job` terminates normally or via `SIGTERM`
- **THEN** `Runtime.close()` releases all initialized DB engines, data sources, and bot/task resources symmetrically without leaking open SQLite file descriptors or leaving hanging shutdown hooks

### Requirement: Data-source startup SHALL decouple in-memory registration from on-demand network activation
`DataSourceFactory` MUST separate lightweight in-memory configuration registration (zero network calls) from concrete provider instantiation and network connectivity/login activation (`pytdx`, `pytdxdata`, `baostock`, `akshare`, `yfinance`, etc.). Pure read-only API startup (`ApiRuntime`) MUST complete in under `2.0s` with zero external network calls; shared underlying providers (such as `akshare` across `a_stock` and `hk_stock`) MUST share probe state to avoid duplicate probes; and failure to activate any single external source MUST degrade via source-level circuit breaking without blocking process startup.

#### Scenario: Pure read-only API starts in under 2 seconds with network disabled
- **WHEN** `ApiRuntime` boots in an environment with zero outbound internet access
- **THEN** FastAPI becomes ready in under `2.0s`, zero external data-source login or probe requests are issued, and all local read endpoints serve data normally

#### Scenario: Sync command activates only required sources lazily and degrades on single-source failure
- **WHEN** a quote sync task requests A-share quotes and one configured provider fails connectivity probe
- **THEN** only the sources applicable to that route are lazily instantiated/probed, shared underlying providers are probed at most once, and the failing source is isolated without crashing unrelated sources or startup

### Requirement: SQLite initialization SHALL short-circuit via `schema_meta`, filter tables per target database, and eliminate hot-path DDL
Each managed SQLite database (`quotes.db`, `research.db`, `financials.db`, `valuation.db`, `interests.db`, `futures.db`, `fx.db`) MUST record schema state in a `schema_meta(version, migrated_at)` table so subsequent startups skip full DDL/migration scans when the schema version matches. `ResearchStorageManager._create_tables` MUST filter DDL strictly to tables owned by the target database (stopping cross-database empty-table creation across `financials.db`, `valuation.db`, and `interests.db`). Furthermore:
1. `ApiRuntime` MUST NOT perform futures/FX/special-commodity master-data seed upserts during startup;
2. HTTP request handlers (including backtest quote and financial vintage endpoints in `api/routes.py`) MUST reuse runtime-scoped read-only stores and execute zero `store.initialize()` / DDL statements per request;
3. `scheduler/monitor.py` MUST run its `min_wait_time` readiness delay asynchronously in a background task rather than blocking process startup.

#### Scenario: Initializing `financials.db` creates only financial-domain tables
- **WHEN** `ResearchStorageManager` initializes a fresh temporary `financials.db`, `valuation.db`, or `interests.db` under `data/QuoteBak`
- **THEN** each database contains only its owned tables plus `schema_meta` and zero empty tables belonging to other research databases

#### Scenario: Repeated backtest API requests execute zero DDL or store re-initialization
- **WHEN** a client sends consecutive HTTP requests to backtest quote and financial vintage endpoints
- **THEN** the pre-initialized read-only stores from `ApiRuntime` serve every request with zero `store.initialize()` calls and zero SQLite `CREATE TABLE`/`ALTER TABLE` statements

#### Scenario: Scheduler startup does not block on monitor `min_wait_time`
- **WHEN** `SchedulerRuntime` or full system startup initializes `SchedulerMonitor`
- **THEN** startup returns immediately once scheduler registration finishes while monitor readiness waiting proceeds asynchronously in the background

