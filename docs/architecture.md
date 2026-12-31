# Quote 当前架构

> 文档类型：current
>
> 本文描述 `HEAD = 3a97d6e6`（`ARCH-01` ～ `ARCH-28` 已全部实施并归档）代码与配置中的稳定事实。架构演进规则与历史重构台账以 [系统架构重构需求总纲](development/system_architecture_refactoring_requirements.md) 为准。

## 1. 系统定位

Quote 是本地优先的**五层模块化单体** Python 量化研究系统，负责 A 股 / 港股 / 美股行情、证券主数据、权威交易日历、公司行为与复权、财务 PIT、估值与 DCF、行业、股东、公告与年报资产、全 A 股 LLM 公司画像、商品期货、外汇及特殊商品等数据的采集、维护、查询与分析。

系统运行于 Python 3.10+，使用 FastAPI 提供 API，APScheduler 执行配置化任务，SQLite 按数据域物理隔离存储。生产代码对 `scripts/` 的反向 import 已清零（CI Gate-1 `[]`）；支持单进程 `full` 与双进程（只读 `api` + 独立 `scheduler`）两种部署拓扑，详见 [部署拓扑手册](operations/deployment_topology_runbook.md)。

## 2. 五层架构总览

```text
Layer 1: Adapters      main.py (CLI) | api/ (FastAPI) | scheduler/ | Telegram | scripts/
                                  |            |             |            |
                                  +------------+-------------+------------+
                                               v
Layer 2: Composition Root          runtime/bootstrap.py (AppRuntime)
                                               |
                                               v
Layer 3: Domain & Read Services    quote_maintenance/ | corporate_actions/ | research/
                                               |
                              +----------------+----------------+
                              v                                 v
Layer 4: Repos & Providers    database/repositories/    data_sources/
                              research/repositories/    research/providers/
                              |
                              v
Layer 5: Shared Primitives    config/schemas/ | code_utils | calendar | sqlite/cache/llm/runtime
```

依赖方向严格自上而下；同一业务动作允许多个入口，但必须汇聚到一个权威应用服务和一个写入 owner。

## 3. 各层权威模块

### Layer 1：Adapters（外部适配入口）

| 模块 | 当前职责 |
|---|---|
| `main.py`（1,491 行） | 按子命令懒导入的 CLI 入口与 `config-check` 配置校验命令 |
| `api/app.py`（326 行） | FastAPI 应用装配、生命周期与中间件；路由按域拆分至 `api/routers/`、`api/schemas/`、`api/security.py`、`api/errors.py`、`api/announcement_asset_routes.py`、`api/company_profile_routes.py`；`api/routes.py`（125 行）仅作薄兼容路由装配门面 |
| `scheduler/scheduler.py` | APScheduler 初始化、依赖 DAG、worker 隔离执行与优雅停机；任务适配拆分至 `scheduler/adapters/`，报告投影位于 `scheduler/report_projector.py`；`scheduler/tasks.py`（299 行）仅作薄兼容门面 |
| `utils/task_manager/handler_modules/` | Telegram 运维命令处理器模块化集合，经托管任务或权威服务派发 |
| `scripts/` | 人工 operator、回填、迁移与开发验证工具；生产模块对其反向依赖为 `0`（Gate-1 `[]`） |

`config/05_scheduler.json` 中 **30/30** 个已启用自动任务均已显式配置 `parameters.run_on_main_loop: false`，在独立 worker 事件循环上运行（详见 [worker 隔离写冲突矩阵](operations/worker_isolation_write_conflict_matrix.md)）。

### Layer 2：Composition Root（组合根）

- `runtime/bootstrap.py`（`AppRuntime`）：统一管理 `API_READONLY`（只读零联网、零主数据写库）、`FULL`、`SCHEDULER`、`CLI` 四种运行模式，提供幂等初始化与对称 `close()` 清理链、多 worker 拓扑防护与双进程支持。

### Layer 3：Domain & Read Services（领域与应用服务）

| 模块 | 当前职责 |
|---|---|
| `quote_maintenance/` | 日线行情下载/更新、区间回补、缺口检测与修复、主数据与已退市行情回补的权威执行链 |
| `corporate_actions/` | 显式 5 阶段状态机（`state_machine.py`）、CNINFO/TDX 公司行为治理、复权因子校验与晋升服务 |
| `research/` | 统一研究读面 `ResearchQueryService`（`research/query_service.py`）与回测读面 `BacktestQueryService`（`research/backtest_query_service.py`）；垂直域含 `company_profile/`、`futures/`、`fx/`、`special_commodity/`、`dcf/`、财务与估值、行业、股东及公告资产服务 |

其中 **公司画像 Phase 1**（全市场 2025 年报 5,275/5,275 自动化覆盖及只读 SQLite 索引）已结项归档；Phase 2 年度滚动更新按独立 OpenSpec change 推进，严禁向顶层兼容门面回流业务逻辑。

### Layer 4：Repositories & Providers（存储与上游协议）

| 模块 | 当前职责 |
|---|---|
| `database/repositories/` | `quotes.db` 域分窄 repository 集合；`database/operations.py`（797 行）为受 CI 棘轮保护的薄兼容门面 |
| `research/repositories/` | 4 个独立 DB schema owner（`schemas/{financials,interests,research,valuation}_schema.py`）+ 11 个窄 repository 类（`research/repositories/__init__.py` 懒导出）；`research/storage.py`（1,681 行）为受 CI 棘轮保护的薄兼容门面 |
| `data_manager.py`（4,042 行） | 受 CI 棘轮保护的顶层薄兼容门面，仅保留委托转发，禁止新增领域逻辑 |
| `data_sources/` | 懒激活行情、主数据、公司行为与交易日历上游源适配器 |
| `research/providers/` | 财务、估值、行业、股东、公告、期货、外汇等上游协议与源数据解析 |

### Layer 5：Shared Primitives（共享基础设施原语）

- `config/schemas/`：基于 Pydantic v2 的类型化配置 `AppSettings` 与 `QUOTE_<DOMAIN>_<KEY>` 环境变量映射；
- `utils/code_utils.py`：`InstrumentKey` 证券标识归一化原语；
- `utils/calendar_port.py`、`utils/equity_trading_calendar.py`：跨市场日历端口与股票三态交易日历；
- `utils/sqlite_store_helper.py`：共享 SQLite 连接与 WAL 策略辅助；
- `utils/bounded_cache.py`：有界内存缓存原语；
- `utils/native_runtime_supervisor.py`：原生子进程（PDF/浏览器）生命周期监管；
- `utils/storage_lifecycle.py`：存储目录/数据库生命周期与健康检查集成；
- `utils/worker_context.py`：worker 事件循环协作取消、检查点（`yield_checkpoint`）与心跳；
- `utils/llm/`：统一公共 LLM 双池路由网关与预算/配额控制。

## 4. 数据存储边界

生产数据按数据域物理隔离为 7 个 SQLite 数据库（均采用 WAL 模式，绝不合并）：

- `data/quotes.db`：证券主数据、行情、交易日历、公司行为、复权因子与行情维护状态；
- `data/research.db`：行业分类/指数分析、年报资产元数据、研究记录与画像相关元数据；
- `data/financials.db`：财务事实、披露来源清单、映射、可得日与股东数据；
- `data/valuation.db`：估值输入与历史估值序列；
- `data/interests.db`：无风险利率序列与观测值；
- `data/futures.db`：商品期货主数据、交易日历、行情、连续序列及特殊商品数据；
- `data/fx.db`：外汇主数据、发布日历与汇率序列。

数据库路径、表名、canonical key、连接 scope、双池/NullPool workload 隔离、WAL/超时和事务语义属于长期兼容约束。

## 5. 业务执行链与运行约束

```text
入口参数
  -> canonical InstrumentKey / universe
  -> 权威交易日历 (CalendarPort / 三态准入)
  -> source routing 与自适应限流
  -> 规范化与保存验证
  -> 单一写入 owner (Repository)
  -> 结构化结果 / 报告
```

核心运行与治理约束：

- API、CLI、Scheduler、Telegram 与 operator 工具维持既有公共契约；
- 保留既有活跃调度 `job_id`、触发时间、DAG 依赖与启用状态集合；
- 严格遵守交易日三态准入、财务 PIT 可得日、退市生命周期与复权/回测时点语义；
- 写入路径重构和回归使用临时数据库或冻结 fixture，不在生产库上试验；
- 新增共享抽象须满足至少两个当前真实调用方并在同一变更中删除重复实现；
- CI 静态适应度门禁持续守卫零生产反向依赖（`scripts/`）、核心门面行数棘轮、零违例 `/tmp` 路径与零裸 `except:`。

## 6. 权威文档

- 开发和长期治理：[project_development_governance.md](development/project_development_governance.md)
- 系统架构重构需求总纲：[system_architecture_refactoring_requirements.md](development/system_architecture_refactoring_requirements.md)（`ARCH-01` ～ `ARCH-28` 唯一权威）
- 开发入口：[development/README.md](development/README.md)
- 部署拓扑手册：[operations/deployment_topology_runbook.md](operations/deployment_topology_runbook.md)
- Worker 隔离写冲突矩阵：[operations/worker_isolation_write_conflict_matrix.md](operations/worker_isolation_write_conflict_matrix.md)
- 兼容门面与退场审计：[operations/stage4b_sunset_audit.md](operations/stage4b_sunset_audit.md)
- API 参考：[api/restful_api.md](api/restful_api.md)
- 调度运行手册：[features/scheduler_system.md](features/scheduler_system.md)
- 完整文档索引：[README.md](README.md)
