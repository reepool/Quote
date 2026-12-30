## Context

实测表明，当前 Quote 进程启动缓慢且脆弱的直接根源集中在四个叠加瓶颈：
1. 顶层隐式单例（`database_operations = DatabaseOperations()`、`data_manager = DataManager()`、`scheduled_tasks = ScheduledTasks()`、`task_scheduler = TaskScheduler()`）与 `main.py`/`source_factory.py` 顶层全量导入；
2. `main.py` 与 `api/app.py` `lifespan()` 重复调用两次无幂等锁的 `data_manager.initialize()`，且 `main.py` 退出 `finally` 未统一走 `data_manager.close()`；
3. `DataSourceFactory.initialize()` 串行初始化 11 个启用源实例，其中 6 个同步/异步直接联网探活或登录（`baostock` 30s 超时、`pytdx` 8s、`yfinance` 5s+10s、`akshare` A/H 重复探活两次）；
4. `ResearchStorageManager` 每次启动对四库跑 2,131 行无过滤 `_create_tables` + 375 行 `_migrate_tables`（并向 `financials.db`/`valuation.db`/`interests.db` 混建非所属空表），期货/外汇/商品启动期执行主数据 upsert，`api/routes.py` `_backtest_*_store()` 每次请求调 `store.initialize()`，`scheduler/monitor.py:68` 硬 `await asyncio.sleep(self.min_wait_time)` 阻塞主启动链。

## Goals / Non-Goals

**Goals:**
- `python main.py --help` 耗时 `<0.5s`，零重型三方库级联导入；
- 纯只读 `ApiRuntime` 冷启动 `<2.0s` 且断网环境下 100% 正常启动并提供全部本地只读查询；
- 消除双重 `initialize()` 并实现 CLI / API / Scheduler / Full 全模式对称 `Runtime.close()`；
- 落地 `schema_meta` 短路与按库过滤建表（立刻阻止跨库混建），消除请求热路径 DDL 与启动期主数据写库；
- 消除 `scheduler/monitor.py` 启动阻塞硬 `sleep`，并将 Stage 0A 冷启动测试切为强制门禁。

**Non-Goals:**
- 不改变既有 7 个 SQLite 数据库路径、表结构或业务数据；
- 不在本变更中物理删除存量 `financials.db`/`valuation.db`/`interests.db` 里历史已混建的空表（该操作需备份+零行核验，由 Stage 2C `ARCH-12` 在维护窗口执行）；
- 不拆分 `DataManager`、`ResearchStorageManager` 或 `DatabaseOperations` 的业务方法实现（归属 Stage 2）；
- 不破坏现有模块级符号导入兼容性（如存量代码 `from data_manager import data_manager` 在过渡期仍可通过惰性代理或未初始化实例兼容，直到 Stage 2/4 退场）。

## Decisions

1. **轻量显式组合根 `runtime/bootstrap.py` + 兼容惰性代理**：
   - *方案选择*：新建 `runtime/bootstrap.py`，定义 `RuntimeMode`（`API_READONLY` / `SCHEDULER` / `CLI` / `FULL` / `WORKER`）与 `AppRuntime` 上下文管理器，按模式最小装配所需组件；同时为 `database_operations`、`data_manager` 保留构造零副作用（`auto_initialize=False`）的兼容符号，避免一次性改动全仓上百处导入。
   - *备选对比*：直接引入第三方 DI 容器（如 `dependency-injector`）或一步删除全仓 `data_manager` 全局符号会引发大爆炸改动且增加无谓框架复杂度，违背非过度工程红线。
2. **数据源“注册表元数据”与“懒实例化工厂”分离**：
   - *方案选择*：将 `source_factory.py` 顶部 11 个具体源类 import 替换为 `SOURCE_CLASS_SPECS: dict[str, tuple[str, str]]`（模块路径 + 类名），`register_configured_sources()` 仅读取配置构建路由表与元数据（纯内存 <5ms）；仅当同步路径首次请求某 `(source_name, region)` 时才 `importlib.import_module` 并执行带 `asyncio.Lock` 幂等保护的 `ensure_source_ready()`；同一底层 provider（如 `akshare`）共享按 provider 维度的健康探活缓存。
   - *备选对比*：改为启动期并发 `asyncio.gather` 初始化全部 11 源仍会让纯只读 API 依赖外网且拖入重型库，不能解决读写面混装根因。
3. **`ResearchStorageManager` 按库所有权映射 + `schema_meta` 版本短路**：
   - *方案选择*：先在现有 `research/storage.py` 中抽离表名→目标库归属声明（与现存 `_drop_financial_tables_from_research_database` 等清理集合严格对齐），使 `_create_tables(db_scope)` 只执行所属库 DDL；每个库建表前先查 `schema_meta` 的 `schema_version`，若等于当前 `SCHEMA_VERSION` 常量则直接 O(1) 短路返回（只读模式缺失 `schema_meta` 时只做只读兼容打开，不隐式写库）。
   - *备选对比*：在 Stage 0B 顺手拆出 15,300 行的 `research/storage.py` 仓储会导致变更体积失控并与 Stage 2C 冲突；按库过滤 + 版本短路只需极小增量即可立刻止血并带来数量级启动提速。
4. **回测只读 Store 提升为 `ApiRuntime` 单例只读资源**：
   - *方案选择*：在 `ApiRuntime.initialize()` 中一次性创建只读 `BacktestQuoteStore` 与 `FinancialVintageStore`（仅做只读打开与连接验证，不重复跑 `initialize()` DDL），`api/routes.py` `_backtest_quotes_store()` / `_backtest_financial_store()` 直接读取已装配实例（保留对未通过 `ApiRuntime` 启动的单测场景的一次性兜底初始化）。
5. **`SchedulerMonitor` 后台异步等待**：
   - *方案选择*：`SchedulerMonitor.initialize()` 立即注册后台 `asyncio.Task` 执行 `min_wait_time` 等待与后续循环监控，并在 `Runtime.close()` 中取消并等待该 Task 优雅退出。

## Risks / Trade-offs

- `[单测或存量脚本依赖 import database.operations 时自动建表]` → 在单测 fixture 与 `main.py init` 显式调用 `ensure_initialized()`，对 `DatabaseOperations` 暴露明确惰性初始化兜底或清晰错误提示，确保全量单测绿灯。
- `[懒激活导致首次行情同步承担原本在启动期发生的 2–10s 连接建连延迟]` → 仅影响首次同步调用一次，后续复用已激活实例；同步提供可选 CLI/管理端预热钩子与单源熔断，彻底解放日常 API 重启与本地查询。
- `[只读 ApiRuntime 打开旧生产库时若尚未写入 schema_meta 表]` → 只读模式检测不到 `schema_meta` 时不尝试写入 DDL，仅记录提示日志并按既有表正常读取；待 `SchedulerRuntime` 或 `main.py init` 首次写入后自动进入版本短路通道。

## Migration Plan

1. **Pre-Flight**：确认 Stage 0A 门禁全绿，且无其他 active 变更触碰 `data_manager.py`/`database/operations.py`/`research/storage.py`/`api/routes.py`。
2. **分批纵切**：
   - Slice 1：`runtime/bootstrap.py` + `DataManager.initialize()` 幂等锁与模式参数 + 统一 `Runtime.close()`；
   - Slice 2：`main.py` 按子命令懒导入 + 取消 `DatabaseOperations` 等顶层自动初始化；
   - Slice 3：`DataSourceFactory` 延迟导入、纯内存注册与按需懒激活（共享 AkShare 探活）；
   - Slice 4：`schema_meta` 短路 + `ResearchStorageManager` 按库精准建表 + 移出 `ApiRuntime` 主数据 seed + 消除 `_backtest_*_store` 请求期 DDL + `scheduler/monitor.py` 后台异步启动；
   - Slice 5：开启 Stage 0A `test_cold_startup_budget.py` 硬预算断言。
3. **生产切换 SOP（§6.2）**：在非高峰窗口确认 `/status` 与 `/api/v1/system/worker-runs` 空闲后重启服务；核验纯 API 冷启动 `<2s`、零外网启动日志、`/health` 正常与首个完整日调度周期写入/watermark/报告完全一致。
4. **回滚红线与路径**：若出现任何任务因懒激活未就绪失败、连接泄漏或启动异常，立即 `git revert` 本变更提交并重启恢复上一已验证基线（`<1 分钟`）。

## Open Questions

- 无阻塞性待决项；`company_profile_only` 参数在本变更过渡期兼容映射到 `RuntimeCapabilities(domains={"company_profile"})`，其参数名彻底退场归属 Stage 3B（`ARCH-19`）。
