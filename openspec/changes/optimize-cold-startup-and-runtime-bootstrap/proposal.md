## Why

当前 Quote 进程冷启动慢且读面与外部网络强耦合，存在四重叠加根因：① `main.py` 顶层导入全仓（API + 调度 + Telegram + DataManager），`database/operations.py`、`data_manager.py`、`scheduler/tasks.py`、`scheduler/scheduler.py` 存在模块 import 期自动初始化副作用，`data_sources/source_factory.py` 顶层导入全部 11 个源及其重型库；② `main.py api` / `main.py full` 与 `api/app.py` `lifespan()` 重复执行两次无幂等保护的 `data_manager.initialize()`，且 `main.py` 退出 `finally` 与 `api/app.py` 关闭链不对称；③ `DataSourceFactory.initialize()` 启动期串行初始化 11 个启用源实例，其中 6 个直接发起实时联网探活或登录（`pytdx`、`pytdxdata`、`baostock` 最长 30s、`akshare` A/H 重复探活两次、`yfinance` 直连+网关探测），导致纯只读 API 也被外网阻塞；④ `ResearchStorageManager.initialize()` 每次启动对 4 个研究库全量跑 2,131 行 `_create_tables` + 375 行 `_migrate_tables` 且未按库过滤导致 `financials.db`/`valuation.db`/`interests.db` 被混建非所属空表，启动期还对期货/外汇/商品库执行主数据 upsert 写库，`api/routes.py` 在每次 HTTP 请求热路径执行回测 `store.initialize()`，`scheduler/monitor.py` 启动硬 `await asyncio.sleep(min_wait_time)` 拖慢主启动流。落地 Stage 0B（`ARCH-01` ～ `ARCH-04` + `ARCH-28` 监控去 sleep）可在零业务口径变更前提下将 CLI 降至 `<0.5s`、纯只读 API 冷启动降至 `<2s`（零外网依赖）。

## What Changes

- **消除模块 import 期副作用与按命令延迟导入**（`ARCH-01`）：
  - 移除 `database/operations.py`（`DatabaseOperations(auto_initialize=False)` 默认行为与延迟装配）、`data_manager.py`、`scheduler/tasks.py`、`scheduler/scheduler.py` 的模块顶层自动 I/O / DDL 初始化；
  - `main.py` 按子命令延迟导入（`--help` 零重型业务导入、`api` 不拉 `scheduler`/`telethon`、`scheduler` 不拉 `fastapi`）；
  - `DataSourceFactory` 改为按源名注册表延迟导入具体源类，启动不再在 import 阶段级联加载 `akshare`/`yfinance`/`baostock`/`pytdx`。
- **显式组合根 `runtime/bootstrap.py`、幂等初始化与对称关闭链**（`ARCH-02`）：
  - 引入轻量组合根 `runtime/bootstrap.py`，提供 `ApiRuntime`（纯只读、零联网、零主数据 seed 写库）、`SchedulerRuntime`、`CliRuntime`、`WorkerRuntime` 四类最小装配视图；
  - 为过渡期 `DataManager.initialize(mode=...)` 增加异步幂等锁与模式参数（`readonly_api` vs `full_sync`），彻底消除 `main.py` + `api/app.py` 双重 `initialize()`；
  - 统一 `main.py` 与 `api/app.py` 退出路径复用同一 `Runtime.close()` 关闭链，保证 DB 引擎、数据源、LLM 协调器、年报后台任务与 Telegram 连接对称释放。
- **数据源“纯内存注册”与“按需懒激活”分离**（`ARCH-03`）：
  - 将 `DataSourceFactory.initialize()` 拆分为毫秒级纯内存配置注册与按需首次使用激活（或独立健康检查/预热触发）；
  - 纯只读 API 与本地查询启动期发起 **0 次**外部网络探活或登录请求；
  - 同一底层源（如 AkShare 覆盖 `a_stock`/`hk_stock`）共享连接探活状态，消除重复探活；单源初始化失败按源级熔断降级，不阻塞整体应用启动。
- **SQLite `schema_meta` 版本短路、按库精准建表与热路径零 DDL**（`ARCH-04`、`ARCH-28` 启动去 sleep）：
  - 为研究四库及核心 SQLite 存储引入统一 `schema_meta(version, migrated_at)` 短路检查，版本号一致时跳过全量 DDL/迁移扫描；
  - 修复 `ResearchStorageManager._create_tables` 按目标库（`research.db`/`financials.db`/`valuation.db`/`interests.db`）精准过滤建表语句，立即止住跨库混建非所属空表（存量空表安全清理衔接 Stage 2C `ARCH-12`）；
  - 将期货/外汇/商品启动期主数据 seed upsert 移出 `ApiRuntime`，仅在显式 `init` 命令或定时主数据任务触发；
  - 将 `api/routes.py` 中 `_backtest_quotes_store()` / `_backtest_financial_store()` 改为 `ApiRuntime` 启动装配一次、HTTP 请求热路径零 `store.initialize()`；
  - 将 `scheduler/monitor.py` 的 `min_wait_time` 启动等待改为后台异步任务执行，不再阻塞主启动流程。

## Capabilities

### New Capabilities

- `lazy-runtime-bootstrap-and-cold-startup`: 定义无副作用模块导入、显式多视图组合根（`ApiRuntime`/`SchedulerRuntime`/`CliRuntime`/`WorkerRuntime`）、幂等启停契约、数据源按需懒激活、SQLite `schema_meta` 短路与按库精准建表、请求热路径零 DDL 以及非阻塞监控启动规范。

### Modified Capabilities

<!-- 无既有业务能力规范语义变化；API/CLI/Scheduler/Telegram 对外行为与所有金融计算口径保持 100% 等价。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-01`**、**`ARCH-02`**、**`ARCH-03`**、**`ARCH-04`** 及 **`ARCH-28`**（`scheduler/monitor.py` 去除启动阻塞硬 sleep 部分），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 0B。
- **前置依赖**：`establish-architecture-fitness-gates-and-repo-hygiene`（Stage 0A，冷启动硬预算门禁在本变更完成后由基线测量切换为强制拦截）。
- **单巨石写锁影响**：在 `data_manager.py`、`database/operations.py`、`research/storage.py`、`api/routes.py` 中仅做窄启动/关闭/装配接线改造，严格遵守 `HEAD=b9365521` 行数棘轮，不新增任何业务逻辑；按 §6.1 #8 要求与后续 Stage 1B/2A/2C 串行推进。
- **受影响文件**：`runtime/bootstrap.py`（新增）、`main.py`、`api/app.py`、`api/routes.py`（`_backtest_*_store` 装配）、`data_manager.py`（幂等锁与模式装配）、`database/operations.py`（取消 import 期自动建连/DDL）、`data_sources/source_factory.py`（延迟导入与懒激活）、`research/storage.py`（`schema_meta` 短路与按库过滤建表）、`scheduler/monitor.py`、`scheduler/tasks.py`、`scheduler/scheduler.py`、`tests/architecture/test_cold_startup_budget.py`。
- **生产不变量**：不改变 7 个 SQLite 数据库物理布局与既有表数据；不删除存量历史空表（推迟至 Stage 2C 经备份+空表核验执行）；不改变任何活跃 `job_id`、调度时间、API 端点契约或金融口径。
- **非目标**：不拆解 `DataManager`/`ResearchStorageManager`/`DatabaseOperations` 业务方法体（归属 Stage 2）；不改造配置强类型 Schema（归属 Stage 3B）；不移除 `company_profile_only` 之外的业务特判（在 Stage 3B 中随 `required_capabilities` 彻底退场，本变更先提供 `RuntimeCapabilities` 底座）。
