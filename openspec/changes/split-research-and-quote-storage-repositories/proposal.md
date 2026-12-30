## Why

系统中最核心的两个数据持久化巨石长期持续膨胀：`research/storage.py` 已达 **15,300 行 / 232 方法**（单类横跨 `research.db`、`financials.db`、`valuation.db`、`interests.db` 四库，`_create_tables` 单方法达 2,131 行、`_migrate_tables` 达 375 行，且历史上向 `financials.db`/`valuation.db`/`interests.db` 混建了大量非所属空表）；`database/operations.py` 在 2026-12-29～30 两天合法业务合入中再增 +441 行并**突破万行大关（10,239 行 / 167 方法 / 28 个超 100 行）**，单类承担 `quotes.db` 的全部主数据、三态日历、日线行情、官方参考价复权与公司行为 CRUD。本变更（Stage 2C，实现 `ARCH-12` + `ARCH-13`）在严格保留现有按域隔离多 SQLite + WAL 物理布局与 API/Task 双异步连接池前提下，将两个万行存储巨石拆分为职责单一、边界清晰的窄领域仓储与按库隔离的独立 Schema/Migration Owner，并在维护窗口安全清理存量历史非所属空表。

## What Changes

- **拆分 `research/storage.py`（15,300 行）为按库/表归属的窄仓储与独立 Schema Owner**（`ARCH-12`）：
  - 保留 `research.db`、`financials.db`、`valuation.db`、`interests.db` 四库物理隔离、连接路由 scope、写协调器及 `SqliteStoreHelper` 纪律；
  - 沿用并推广既有 `FinancialStatementStorageRepository` 范式，将 232 个方法按数据域拆出至 `research/storage/` 子包：
    - 窄仓储：`financial_repository.py`、`valuation_repository.py`、`industry_repository.py`、`shareholder_repository.py`、`interests_repository.py`、`ingestion_watermark_repository.py`、`research_core_repository.py`（每文件严守 ≤1,500 行，目标 ≤800 行）；
    - 按库隔离的 Schema/Migration Owner：`schemas/research_schema.py`、`schemas/financials_schema.py`、`schemas/valuation_schema.py`、`schemas/interests_schema.py`（彻底拆解 2,131 行 `_create_tables` 与 375 行 `_migrate_tables`，接入 Stage 0B `schema_meta` 短路）；
  - **存量非所属空表受控维护清理**：提供显式维护命令/脚本，严格遵守 §6.1 #4 前置条件（**先完成在线备份 + 逐表校验 `COUNT(*) == 0` + 静态确认全仓零查询引用**），清理 `financials.db`、`valuation.db`、`interests.db` 中历史混建的非所属空表；
  - 原 `ResearchStorageManager` 收敛为过渡聚合委托壳，大幅下调 `research/storage.py` CI 棘轮并登记 Stage 4B 退场清单。
- **拆分 `database/operations.py`（10,239 行）为按表族归属的窄 Quote Repositories**（`ARCH-13`）：
  - 完整保留 `database/connection.py` 的 `api_async_engine`（连接池）与 `task_async_engine`（`NullPool` worker-safe）及 `db_workload_context` 双 workload 隔离；
  - 按表族拆出 `database/repositories/`：
    - `instrument_repository.py`（证券主数据、港股/A 股官方主数据、退市生命周期）；
    - `daily_quote_repository.py`（日线 OHLCV 行情批量读写与覆盖查询）；
    - `calendar_repository.py`（三态股票交易日历、`conflict_blocked:` 持久化与准入查询）；
    - `corporate_action_quote_repository.py`（TDX/CNInfo/HKEX/Canonical 公司行为表与官方参考价复权因子 CRUD）；
    - `watermark_repository.py`（`change_watermark` 与增量变更水位）；
  - 原 `DatabaseOperations` 收敛为过渡聚合委托壳，新领域服务（行情维护、公司行为、主数据治理）只注入所需窄 Repository，同步大幅下调 `database/operations.py` CI 棘轮并核销 §9.2 历史补记（+441 行）。

## Capabilities

### New Capabilities

- `narrow-domain-storage-repositories`: 定义研究四库窄领域仓储与按库独立 Schema/Migration Owner 架构、存量非所属空表安全清理契约（备份 + 零行 + 零引用前置），以及 `quotes.db` 按表族拆分的窄异步仓储契约（保留双异步连接池与 `db_workload_context` 隔离）。

### Modified Capabilities

<!-- 既有 `data-storage-layout`、`api-db-resource-isolation`、`sqlite-connection-hygiene`、`daily-sync-change-watermarks`、`equity-trading-calendar-status` 与所有表结构/主键/数据语义 100% 不变。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-12`**、**`ARCH-13`**，对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 2C。
- **前置依赖**：`decompose-data-manager-into-domain-services`（Stage 2B，且复用了 Stage 0B `schema_meta` 与 Stage 1A `SqliteStoreHelper`）。
- **单巨石写锁影响**：持有 `research/storage.py` 与 `database/operations.py` 写锁（两文件均大幅净减行并下调 CI 棘轮，同时核销 §9.2 `database/operations.py` 历史基线例外）。
- **受影响文件**：`research/storage.py`、`research/storage/`（新建窄仓储与分库 schema 子包）、`database/operations.py`、`database/repositories/`（新建窄 Quote 仓储子包）、`runtime/bootstrap.py`、消费仓储的领域服务、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：绝不合并现有 7 个 SQLite 数据库；不修改任何文件路径、canonical 表名、业务主键、WAL 设置与历史业务数据行；空表清理严禁在无备份或 `COUNT(*) > 0` 时执行；保留 `api_async_engine`/`task_async_engine` 与 `finally`-close 连接卫生。
- **非目标**：不将研究域同步 `sqlite3` 强行改写为 SQLAlchemy ORM；不拆分 `research/announcement_assets/repository.py`（5,329 行，归属 Stage 3A `ARCH-16`）；不拆分 `scheduler/tasks.py`/`api/routes.py`（归属 Stage 4A）。
