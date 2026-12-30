## 1. Canonical `InstrumentKey` & Multi-Provider Codecs (`ARCH-07`)

- [x] 1.1 Implement immutable `InstrumentKey(symbol, exchange, market)` and provider alias codecs (DB canonical `.SH/.SZ/.BJ/.HK/.US`, TDX, BaoStock, Tencent, AkShare, Yahoo, CNInfo) in `utils/code_utils.py`, keeping `CodeConverter` as a thin delegating wrapper.
- [x] 1.2 Replace duplicated symbol/exchange normalization logic in `data_sources/base_source.py`, `research/listed_broker_dealer_scope.py`, `research/announcement_assets/models.py`, `research/company_profile/operations.py`, and remaining production callers with `InstrumentKey`.
- [x] 1.3 Add table-driven contract tests covering A-share (SSE/SZSE/BSE), HKEX, US, and index codes verifying 100% round-trip compatibility with existing database keys and explicit failure on malformed codes.

## 2. Cross-Market `CalendarPort` & Residual Heuristic Removal (`ARCH-08` Remainder)

- [x] 2.1 Create `utils/calendar_port.py` defining the narrow `CalendarPort` protocol and status DTO, and implement thin adapters for equity (`utils/equity_trading_calendar.py`), futures, FX, and special-commodity calendars preserving each market's business rules.
- [x] 2.2 Remove residual `DateUtils.is_trading_day` heuristic fallbacks in `scheduler/tasks.py:5580,5608` (and any other scheduling/write call sites discovered by AST audit), replacing them with `CalendarPort` and structured refusal/diagnostic reporting.
- [x] 2.3 Add offline unit and contract tests proving zero heuristic calendar calls occur on scheduling/write paths across all four domains.

## 3. Narrow Shared Technical Primitives (`ARCH-09`)

- [x] 3.1 Create `utils/sqlite_store_helper.py` encapsulating WAL, `busy_timeout`, read-only URI opening, `schema_meta` integration, coordinated write gate, and guaranteed `finally`-close connection hygiene; adopt it across at least two verified storage managers without altering schemas.
- [x] 3.2 Extract a single idempotent proxy-patch installation core shared by `proxy_patch_bootstrap.py` and `utils/proxy_patch_runtime.py`, removing duplicate installation code while keeping `proxy_patch_bootstrap.py` free of heavy imports.
- [x] 3.3 Rename `utils/security_utils.py:RateLimiter` (e.g., to `ApiRequestRateLimiter` with a documented transitional alias) to eliminate the class-name collision with `data_sources/base_source.py:RateLimiter`; unify shared proxy/TLS/CA/timeout config access in `utils/http_transport.py` and strict base date parsing in `utils/date_utils.py`.

## 4. Master Universe Ownership, `SyncMode` & `ExecutionResult` Contracts (`ARCH-25`)

- [x] 4.1 Create `utils/sync_contracts.py` defining `SyncMode` (`incremental`, `backfill`, `reconcile`, `rebuild`, `audit`) and structured `ExecutionResult` models with serialization helpers.
- [x] 4.2 Refactor daily quote pre-run master sync (`DataManager._maybe_sync_instrument_master_before_daily_update` + `instrument_master_governance.py`) into an explicit, observable pre-step reported in a dedicated sub-result field rather than an implicit side effect.
- [x] 4.3 Add canonical `SyncMode` metadata for existing `*_shadow_sync` jobs in `config/05_scheduler.json` (preserving all existing `job_id`s unchanged) and add a fitness check prohibiting newly added `*_shadow_sync` job IDs.

## 5. Authoritative Backup Manifest Completion (`ARCH-18` Backup Scope)

- [x] 5.1 Explicitly add `interests` (`data/interests.db`) to `database_backup_config.databases` in `config/04_database.json` and verify backup dry-run/temp-DB execution covers all 7 production SQLite databases.
- [x] 5.2 Rewire any remaining `main.py backup` or caller references to `scheduler/database_backup.py`, remove obsolete `DataManager.backup_data` (`data_manager.py:38693`) and dead `backup_config` branches, and lower the `data_manager.py` ratchet baseline accordingly.

## 6. Verification, Production Cutover & Archive

- [x] 6.1 Run `make check-arch`, `make test-golden`, and targeted unit suites for code normalization, calendars, SQLite helper, proxy patch, master governance, and online backup under `scripts/quote_dev_env.sh`.
- [ ] 6.2 Execute production cutover SOP (§6.2): verify no-write job resolution (87 total / 64 enabled verified offline) and 7-DB temp-DB backup coverage of `interests.db` (verified offline); quiet-window live restart and one natural daily sync cycle remain pending operator cutover window.
- [x] 6.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-07`, `ARCH-08`, `ARCH-09`, `ARCH-25` -> `archived`, `ARCH-18` backup milestone noted), validate with `openspec validate unify-core-domain-primitives-and-governance-contracts --strict`, and archive the change.
