# narrow-domain-storage-repositories Specification

## Purpose
TBD - created by archiving change split-research-and-quote-storage-repositories. Update Purpose after archive.
## Requirements
### Requirement: `research/storage.py` SHALL be decomposed into per-database narrow repositories and isolated schema owners
`research/storage.py` (15,300 lines) MUST be decomposed into narrow domain repositories (`financial`, `valuation`, `industry`, `shareholder`, `interests`, `ingestion_watermark`, `research_core`) and four physically isolated per-database schema/migration owners (`research.db`, `financials.db`, `valuation.db`, `interests.db`) reusing `SqliteStoreHelper` and `schema_meta`. Each new repository and schema module MUST remain under 1,500 lines and preserve existing physical SQLite database separation, connection routing scopes, write coordination, and `finally`-close hygiene.

#### Scenario: Each research database schema owner initializes only its own tables
- **WHEN** `research_schema`, `financials_schema`, `valuation_schema`, and `interests_schema` initialize fresh temporary SQLite files under `data/QuoteBak`
- **THEN** each database receives exclusively its owned tables plus `schema_meta`, existing migration upgrades execute idempotently, and `ResearchStorageManager` delegates cleanly with its file length locked below the lowered CI ratchet

#### Scenario: Legacy cross-database empty tables are cleaned only under strict triple-gate preconditions
- **WHEN** the controlled maintenance cleanup inspects historical misplaced tables in `financials.db`, `valuation.db`, or `interests.db`
- **THEN** the tool refuses to drop any table unless (1) a verified online backup exists for that database, (2) `SELECT COUNT(*) FROM <table>` equals `0`, and (3) static/manifest verification confirms zero active read/write references to that table in that database

### Requirement: `database/operations.py` SHALL be decomposed into table-family Quote repositories preserving dual async pool isolation
`database/operations.py` (10,239 lines) MUST be decomposed into narrow `quotes.db` repositories under `database/repositories/`: `InstrumentRepository`, `DailyQuoteRepository`, `CalendarRepository`, `CorporateActionQuoteRepository`, and `WatermarkRepository` (each under 1,500 lines). All repositories MUST preserve `database/connection.py`'s `api_async_engine` vs `task_async_engine` (`NullPool` worker-safe) workload separation and `db_workload_context` semantics, and `DatabaseOperations` MUST shrink to a documented transitional aggregating delegate (closing the §9.2 historical baseline note).

#### Scenario: Narrow Quote repositories preserve exact SQL, transaction, and workload-isolation semantics
- **WHEN** `InstrumentRepository`, `DailyQuoteRepository`, `CalendarRepository`, `CorporateActionQuoteRepository`, and `WatermarkRepository` execute under both `db_workload_context("api")` and `db_workload_context("task")` (including worker event loops) against temporary SQLite DBs under `data/QuoteBak`
- **THEN** query outputs, upsert/conflict behavior, `conflict_blocked:` calendar persistence, official reference-price factor writes, and `change_watermark` updates are 100% identical to pre-refactoring `DatabaseOperations` with zero connection or file-descriptor leaks

