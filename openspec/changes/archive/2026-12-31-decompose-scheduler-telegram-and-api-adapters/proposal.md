## Why

在 Stage 1～3 将核心业务服务、仓储与配置体系彻底理顺之后，外部适配层仍残留四个高体量入口巨石：`scheduler/tasks.py`（**14,136 行**：`ScheduledTasks` 108 个方法 + 64 个模块级函数，混杂参数解析、任务调用与大量 Telegram 文本报告排版）、`utils/task_manager/handlers.py`（**3,798 行 / 72 个方法**，其中 11 个超 100 行）、`api/routes.py`（**5,061 行 / 150 个函数**，仍含回测 Store 直连查询）以及 `api/models.py`（**2,970 行**全站 Pydantic 模型混堆）。由于业务逻辑在 Stage 2 已迁移至领域服务，此时拆分外部适配层可以真正实现“薄适配器壳”（只做参数解析、鉴权、调用权威服务、报告/响应投影），彻底杜绝在入口文件中复制业务循环。本变更（Stage 4A）实现 **`ARCH-14`** 与 **`ARCH-15`**。

## What Changes

- **按域拆解 `scheduler/tasks.py`（14,136 行，含 64 个类外函数）与独立 `ReportProjector`**（`ARCH-14`）：
  - 先核查并迁出仍残留在 `scheduler/tasks.py` 内的任何纯业务循环至对应领域服务（严禁把千行循环机械搬进 adapter）；
  - 将 `ScheduledTasks` 的 108 个方法及 64 个类外模块级函数按域拆分为轻量适配器模块 `scheduler/adapters/`（`quotes.py`、`master.py`、`corporate_actions.py`、`financials.py`、`research.py`、`market_data.py`、`operations.py`，单文件 ≤1,500 行、目标 ≤800 行）；
  - 将各任务中大量重复的 Markdown/Telegram 报告排版逻辑独立抽离至 `scheduler/report_projector.py`，直接消费统一 `ExecutionResult`；
  - 为 `config/05_scheduler.json` 中全部 87 个活跃/手工 job 补齐分类元数据（`prod_daily` / `prod_weekly` / `manual_ops` / `retired`），100% 保持既有活跃 `job_id`、触发时间、DAG 依赖与启用集合不变；
  - `scheduler/tasks.py` 退化为薄任务注册表与兼容入口，大幅锁低其 CI 棘轮基线。
- **按命令域拆分 Telegram `utils/task_manager/handlers.py`（3,798 行 / 72 方法）**（`ARCH-14`）：
  - 按命令职责拆分为窄 handler 模块（状态与运行观测、任务触发与停止、补数与审计命令、系统/帮助路由），消除 11 个超 100 行大方法，保持全部既有 Telegram 命令交互格式与白名单权限 100% 兼容。
- **按域拆分 `api/routes.py`（5,061 行）与 `api/models.py`（2,970 行），收口 `BacktestQueryService`**（`ARCH-15`）：
  - 沿用已成功拆出的 `api/announcement_asset_routes.py` 与 `api/company_profile_routes.py` 范式，将 `api/routes.py` 150 个函数与 `api/models.py` 拆分为按域对齐的路由与模型模块（`quotes`、`instruments`、`corporate_actions`、`financials`、`research`、`backtest_data`、`market_data`、`system`，单文件 ≤1,500 行）；
  - 将回测直连 Store（`_backtest_quotes_store` / `_backtest_financial_store`）正式收口为 `BacktestQueryService`（由 `ApiRuntime` 注入，路由层零 Store 细节）；
  - `api/routes.py` 仅留顶层 `APIRouter` 装配与兼容符号导出，100% 保持既有 URL 路径、HTTP 状态码、请求参数与响应 JSON 字段零破坏；同步大幅锁低 `api/routes.py` CI 棘轮基线。

## Capabilities

### New Capabilities

- `thin-scheduler-telegram-and-api-adapters`: 定义按域拆分 `scheduler/tasks.py`（含 64 个类外函数与独立 `ReportProjector`）、`utils/task_manager/handlers.py`、`api/routes.py` 与 `api/models.py`，以及回测 `BacktestQueryService` 收口契约（保持 100% 既有 job/Telegram/REST 外部契约等价）。

### Modified Capabilities

<!-- 既有 `scheduler`、`quote-api-query-semantics`、`data-api-query-validation`、`financial-operations-scheduler` 等全部外部调度与 API 契约保持 100% 向后兼容。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-14`** 与 **`ARCH-15`**，对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 4A。
- **前置依赖**：`decompose-data-manager-into-domain-services`（Stage 2B）、`split-research-and-quote-storage-repositories`（Stage 2C）、`introduce-typed-config-and-remove-hardcoded-special-cases`（Stage 3B）。
- **单巨石写锁影响**：持有 `scheduler/tasks.py` 与 `api/routes.py` 写锁（两文件实现主体全部搬空并大幅锁低 CI 棘轮），与 Stage 4B 严格串行。
- **受影响文件**：`scheduler/tasks.py`、`scheduler/adapters/`（新增）、`scheduler/report_projector.py`（新增）、`config/05_scheduler.json`（仅增补分类元数据字段）、`utils/task_manager/handlers.py`、`utils/task_manager/` 子模块、`api/routes.py`、`api/models.py`、`api/routers/` & `api/schemas/`（新增）、`research/backtest_query_service.py`（新增）、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：全部 87 个 job 的 `job_id`、调度时间、依赖组与启用状态 0 变更；所有对外 REST URL、方法、参数与响应模型字段 0 破坏；所有 Telegram 命令与输出可读性兼容。
- **非目标**：不改造剩余 26 个自动任务切入 worker loop 或收敛 API 5 处长任务执行模型（归属 Stage 4B `ARCH-20`）；不启用 15 个写端点强制认证、不改错误信封、不删兼容门面（归属 Stage 4B `ARCH-22`/`ARCH-27`/`ARCH-24`）。
