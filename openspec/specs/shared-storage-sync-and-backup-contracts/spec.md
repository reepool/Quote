# shared-storage-sync-and-backup-contracts Specification

## Purpose
TBD - created by archiving change unify-core-domain-primitives-and-governance-contracts. Update Purpose after archive.
## Requirements
### Requirement: Shared low-level primitives SHALL consolidate verified duplicate infrastructure without over-abstraction
Only primitives with at least two verified production callers sharing identical semantics MUST be consolidated:
1. `SqliteStoreHelper` unifying SQLite connection creation, WAL mode, `busy_timeout`, read-only URI opening, `schema_meta` integration, coordinated write gates, and guaranteed `finally`-close hygiene;
2. A single proxy-patch installation core shared by `proxy_patch_bootstrap.py` (thin early entrypoint) and `utils/proxy_patch_runtime.py` with idempotent once-per-process installation;
3. Disambiguated rate-limiter naming renaming `utils/security_utils.py:RateLimiter` so it no longer collides with `data_sources/base_source.py:RateLimiter`, while keeping distinct algorithms separate;
4. Unified proxy/TLS/CA/timeout configuration access for `aiohttp`, `requests`, and `httpx` (preserving all three HTTP clients) and a shared strict base date parser leaving domain financial date semantics in thin wrappers.

#### Scenario: Proxy patch installs idempotently via a single implementation
- **WHEN** both `proxy_patch_bootstrap.install_akshare_proxy_patch()` and `utils.proxy_patch_runtime` are invoked in the same process
- **THEN** both delegate to one shared installer core and apply patches at most once without duplicate hook wrapping or eager heavy-module imports

#### Scenario: `SqliteStoreHelper` closes connections deterministically and enforces WAL/timeout policy
- **WHEN** multiple storage managers open read-only or writable SQLite connections via `SqliteStoreHelper`
- **THEN** every connection applies the configured `busy_timeout` and WAL/mode policy and closes cleanly on both normal exit and raised exceptions

### Requirement: Master-data universe ownership and `SyncMode`/`ExecutionResult` contracts SHALL be explicit across sync domains
`instrument_master_governance.py` MUST serve as the single authoritative owner for equity/index/HKEX instrument universes. Daily quote workflows MUST surface pre-run instrument-master synchronization as an explicit, observable pre-step with its own structured report section rather than an implicit hidden side effect. All sync domains MUST adopt a shared `SyncMode` enum (`incremental`, `backfill`, `reconcile`, `rebuild`, `audit`) and structured `ExecutionResult` contract; existing `*_shadow_sync` `job_id`s MUST remain backwards-compatible in `config/05_scheduler.json` while carrying explicit canonical mode metadata and prohibiting new `*_shadow_sync` job names.

#### Scenario: Daily quote update reports pre-run master sync explicitly
- **WHEN** daily quote update executes with pre-run instrument-master refresh enabled
- **THEN** the returned `ExecutionResult` records the master-sync sub-step status, counts, and failures distinctly from quote-ingestion counters rather than conflating them

#### Scenario: Legacy `*_shadow_sync` jobs keep compatible IDs with explicit `SyncMode` metadata
- **WHEN** scheduler metadata is inspected for `industry_shadow_sync`, `financial_summary_shadow_sync`, `shareholder_shadow_sync`, and `financial_statements_shadow_sync`
- **THEN** all existing `job_id`s resolve identically while declaring their canonical `SyncMode` in metadata, and contract validation rejects newly added `*_shadow_sync` job definitions

### Requirement: Production online database backup manifest SHALL explicitly include `interests.db` and retire legacy single-DB backup
`config/04_database.json` MUST explicitly include `interests` (`data/interests.db`) inside `database_backup_config.databases` alongside `quotes`, `research`, `financials`, `valuation`, `futures`, and `fx`. Legacy `DataManager.backup_data` (`data_manager.py:38693`) and dead `backup_config` branches MUST be removed so `scheduler/database_backup.py` is the single authoritative online backup path.

#### Scenario: Online backup manifest covers all 7 production SQLite databases
- **WHEN** `scheduler/database_backup.py` loads `config/04_database.json`
- **THEN** the explicit configured database list includes all 7 production SQLite databases including `data/interests.db`, and no production caller references `DataManager.backup_data`

