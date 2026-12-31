## Context

`research/storage.py`（15,300 行 / 232 方法）与 `database/operations.py`（10,239 行 / 167 方法）分别承担了研究四库与 `quotes.db` 的全部持久化逻辑。`research/storage.py` 内虽已存在 `FinancialStatementStorageRepository` 作为良好先例，但仍被嵌在同一 15K 行文件中且四库 DDL 混在 2,131 行 `_create_tables` 内；`database/operations.py` 则因缺乏按表族切分，仅在 12/29–30 两天合入三态日历与官方参考价复权即净增 +441 行破万行。完成 Stage 2B 搬空 `DataManager` 后，领域服务已显式独立，现可将两大存储巨石彻底拆窄。

## Goals / Non-Goals

**Goals:**
- 按库与表归属将 `research/storage.py` 拆为窄领域仓储与四库独立 Schema/Migration Owner，完全拆解 2,131 行 `_create_tables` 与 375 行 `_migrate_tables`；
- 在维护窗口以“在线备份 + `COUNT(*) == 0` + 零查询引用”三道硬门禁安全清理 `financials.db`/`valuation.db`/`interests.db` 中的存量非所属空表；
- 将 `database/operations.py` 按表族拆为 5 个窄异步 Quote Repository，完整保留 `api_async_engine`/`task_async_engine`（`NullPool`）与 `db_workload_context`；
- 原 `ResearchStorageManager` 与 `DatabaseOperations` 收敛为过渡聚合委托，大幅锁低两文件 CI 棘轮并核销 §9.2 历史记录。

**Non-Goals:**
- 不合并 7 个 SQLite 数据库，不修改任何表名、列名、索引或历史业务行；
- 不将研究域同步 `sqlite3` 改写为异步 ORM（保持成熟的双引擎边界）；
- 不拆分 `research/announcement_assets/repository.py`（归属 Stage 3A `ARCH-16`）。

## Decisions

1. **包与兼容路径无缝过渡（避免 Python 包名与原 `.py` 冲突）**：
   - *方案选择*：
     - 研究仓储新建 `research/repositories/`（内含 `financial_repository.py`、`valuation_repository.py`、`industry_repository.py`、`shareholder_repository.py`、`interests_repository.py`、`ingestion_watermark_repository.py`、`research_core_repository.py` 及 `schemas/` 子包），原 `research/storage.py` 保留为过渡聚合委托入口，彻底避免与同名包目录冲突；
     - `quotes.db` 仓储新建 `database/repositories/`（`instrument_repository.py`、`daily_quote_repository.py`、`calendar_repository.py`、`corporate_action_quote_repository.py`、`watermark_repository.py`），原 `database/operations.py` 保留为过渡聚合委托入口。
   - *备选对比*：直接把 `research/storage.py` 改成 `research/storage/__init__.py` 虽可行，但在渐进逐域迁移期间会产生大量单次 diff 噪音；分离 `research/repositories/` + 过渡委托可按单域逐批迁移、单批验证、单批调低棘轮。
2. **存量非所属空表清理设计为独立显式维护命令（dry-run 默认开启）**：
   - *方案选择*：提供显式维护入口 `prune-misplaced-empty-research-tables --dry-run/--apply`，严格内置三重前置校验：① 核查目标库在线备份在有效期内完成且通过校验；② 对每张待删表在只读事务外再次核验 `COUNT(*) == 0`（任何一行非空立即跳过并告警）；③ 对照目标库表白名单与全仓 AST/SQL 引用扫描确认 0 业务查询依赖。绝不在进程启动期自动 `DROP TABLE`。
3. **跨表原子事务边界明确归属**：
   - *方案选择*：若存在跨表族的单事务写入（如行情保存 + `change_watermark` 更新），由窄仓储接收可选共享 `session`/`connection` 参数（Unit-of-Work 透传），既保持仓储职责窄化又不破坏原有事务原子性。

## Risks / Trade-offs

- `[大库 financials.db（~77GB）在清理空表时若触发长时间锁表]` → `DROP TABLE` 对零行空表仅修改 SQLite schema 页，耗时毫秒级，但仍须安排在非高峰维护窗口确认零活跃写任务（`/status` 与 `/api/v1/system/worker-runs` 空闲）且完成在线备份后执行。
- `[拆分 database/operations.py 时遗漏 db_workload_context 或 worker loop NullPool 语义]` → 为全部 5 个窄 Quote 仓储编写专门的 `api` vs `task`（独立线程 worker loop）并发与连接关闭回归测试，验证零连接泄漏与零 cross-loop 异常。
- `[单仓储文件拆分不均导致某域仓储仍超过 1,500 行]` → 如 `financial_repository.py` 方法数偏多，直接按“财务报表/事实写入”与“财务覆盖率/对账读取”拆成 2 个 ≤1,000 行高内聚仓储。

## Migration Plan

1. **Pre-Flight**：确认 Stage 2B 已归档且 `research/storage.py`、`database/operations.py` 写锁空闲；执行全量离线单测与连接卫生基线测试。
2. **分批纵切**：
   - Slice 1：`research/repositories/schemas/` 四库独立 Schema Owner 拆解（拆空 2,131 行 `_create_tables` + 375 行 `_migrate_tables`）；
   - Slice 2：逐域拆出研究四库窄仓储并下调 `research/storage.py` 棘轮；
   - Slice 3：逐表族拆出 `database/repositories/` 五个窄 Quote 仓储，更新领域服务注入并下调 `database/operations.py` 棘轮；
   - Slice 4：在离线临时副本上验证空表清理工具三重门禁，再于生产维护窗口（在线备份完成后）执行空表安全清理。
3. **生产切换 SOP（§6.2）**：验证 `make check-arch`、`make test-golden`、双连接池隔离与连接关闭测试；非高峰窗口切换后观测 1 个完整自然日调度周期及财务/股东对账读取性能，出现锁冲突或查询回归按红线原子回滚。

## Open Questions

- 无阻塞性待决项；`ResearchStorageManager` 与 `DatabaseOperations` 过渡聚合壳登记至 Stage 4B 兼容退场清单。
