## 1. Decompose `research/storage.py` Schemas & Narrow Repositories (`ARCH-12`)

- [x] 1.1 Confirm Stage 2B is archived and zero other active changes hold the single-writer lock on `research/storage.py` or `database/operations.py`.
- [x] 1.2 Split `_create_tables` (2,131 lines) and `_migrate_tables` (375 lines) into four isolated per-database schema/migration owners under `research/repositories/schemas/` (`research`, `financials`, `valuation`, `interests`), wired to `SqliteStoreHelper` and `schema_meta`.
- [x] 1.3 Extract domain repositories under `research/repositories/` (`financial`, `valuation`, `industry`, `shareholder`, `interests`, `ingestion_watermark`, `research_core` — splitting financial read/write if needed so every module is <1,500 lines), preserving physical multi-DB isolation, connection routing, write coordination, and shared-connection transaction boundaries.
- [x] 1.4 Reduce `research/storage.py` (`ResearchStorageManager`) to a documented transitional aggregating delegate, update domain services to inject narrow repositories directly, and permanently lower `research/storage.py` in `tests/architecture/ratchet_baseline.json`.
- [x] 1.5 Implement the explicit triple-gated maintenance command (`--dry-run` default) to prune historical misplaced empty tables from `financials.db`, `valuation.db`, and `interests.db` only after verified online backup, `COUNT(*) == 0` check, and zero-reference check; validate thoroughly on temporary DB copies under `data/QuoteBak`.

## 2. Decompose `database/operations.py` into Narrow Quote Repositories (`ARCH-13`)

- [x] 2.1 Extract `InstrumentRepository`, `DailyQuoteRepository`, `CalendarRepository`, `CorporateActionQuoteRepository`, and `WatermarkRepository` under `database/repositories/` (each <1,500 lines), preserving `api_async_engine`/`task_async_engine` (`NullPool` worker-safe) and `db_workload_context` semantics plus optional shared-session Unit-of-Work support.
- [x] 2.2 Rewire `QuoteMaintenanceService`, `GapRepairService`, `corporate_actions/` services, and master-data governance services to inject only the narrow Quote repositories they require.
- [x] 2.3 Reduce `database/operations.py` (`DatabaseOperations`) to a documented transitional aggregating delegate, permanently lower `database/operations.py` in `tests/architecture/ratchet_baseline.json`, and close the §9.2 historical +441-line exception note.
- [x] 2.4 Add regression tests covering both `api` and worker-loop `task` workloads across all 5 Quote repositories verifying SQL/transaction parity and zero connection/fd leaks.

## 3. Verification, Controlled Production Cutover & Archive

- [x] 3.1 Run `make check-arch`, `make test-golden`, `sqlite-connection-hygiene`, `api-db-resource-isolation`, and full research/quote repository test suites offline under `scripts/quote_dev_env.sh`.
- [ ] 3.2 Execute production cutover SOP (§6.2): quiet-window restart, full daily sync & reconciliation observation, and (only after confirmed online backup + idle window) controlled execution of misplaced empty-table pruning. *(Offline architecture/golden/hygiene/dual-pool suites and temp-DB triple-gate empty-table pruning verified; live quiet-window restart, observation, and production empty-table pruning pending production ops window after online backup.)*
- [x] 3.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-12`, `ARCH-13` -> `archived`) & §9.2 (retire `database/operations.py` baseline note), validate with `openspec validate split-research-and-quote-storage-repositories --strict`, and archive the change.
