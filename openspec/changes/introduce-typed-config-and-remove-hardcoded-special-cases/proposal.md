## Why

配置访问碎片化、生产硬编码与架构骨架特判仍是阻碍系统可配置性、易读性与可扩展性的深层顽疾：① 全仓 14 份主分文件配置（`config/00_sys.json`～`13_llm.json`）及 5 份策略/目录 JSON 缺乏强类型 Schema 与启动 Fail-Fast 校验，业务代码中散落 **86 次 `.get_nested(` 与 460 次 `config.get(`**、`futures_config`/`fx_config` 重复镜像桥以及 28 个命名不统一的环境变量；② 生产代码仍存在 **72 处硬编码交易所列表**（`['SSE', 'SZSE', ...]`）、30+ 处硬编码 `data/*.db` 路径、**18 处生产代码级股票代码字面量**（基准指数映射、源探活标的、个股特判）；③ 架构控制流层存在明显业务特判：`main.py:78,1273` 的 `company_profile_only=True`、`api/app.py:76` 与 `api/middleware.py:48-70,437,505` 用 `"annual-report" in path` 字符串截获异常与鉴权、`scheduler/scheduler.py:112-116` 硬编码导入 `is_retired_operator_entry` 过滤特定业务任务，以及 `data_sources/cninfo_non_xdxr_announcements.py` 等通用模块内的个股代码硬分支。本变更（Stage 3B，实现 `ARCH-18` 全量与 `ARCH-19`）建立强类型配置单一真源并彻底清除架构骨架业务特判。

## What Changes

- **全量强类型分域配置 Schema 与启动 Fail-Fast 校验**（`ARCH-18`）：
  - 基于 Pydantic v2 为全部 14 份主配置文件（`00_sys.json`、`01_log.json`、`02_tg.json`、`03_data.json`、`04_database.json`、`05_scheduler.json`、`06_monitor.json`、`07_api.json`、`08_cache.json`、`09_report.json`、`10_research.json`、`11_futures.json`、`12_fx.json`、`13_llm.json`）及 5 份保留策略/目录 JSON（`a_share_canonical_factor_source_overrides.json`、`a_share_code_lineage.json`、`backtest_data_resources.json`、`backtest_data_rollout.json`、`listed_broker_dealer_scope.json`）建立强类型配置模型；
  - 启动阶段执行一键 Fail-Fast 合法性校验（类型、必填项、路径与端口/阈值范围），消除 `futures_config`/`fx_config` 重复镜像桥；
  - 统一环境变量覆盖规范为 `QUOTE_<DOMAIN>_<KEY>`，通过兼容映射层支持现有 28 个历史环境变量并输出结构化弃用告警（密钥 100% 经 `.env`/环境变量注入，不落明文 JSON）；
  - 系统性替换业务层散落的 `.get_nested(` 与 `config.get(` 为强类型配置对象访问。
- **全面清零生产硬编码（路径 / 交易所列表 / 探活与个股字面量 / 魔术常量）**（`ARCH-18`）：
  - 30+ 处生产硬编码 `data/*.db` 路径统一来自强类型 `DatabaseSettings`；
  - 72 处硬编码交易所默认列表统一收敛至市场配置与策略表（`ExchangeRulesSettings`）；
  - 18 处生产代码股票代码字面量（基准指数映射、源探活标的、个股特判）全部迁移至受控配置文件或治理表（如 `config/` 声明式映射表），生产代码个股特判硬编码降至 **0**；
  - 固定超时、重试、批大小、缓存阈值统一可配置化。
- **消除架构骨架全部业务特判，推进策略化与声明式注册**（`ARCH-19`）：
  - `main.py` 彻底移除 `company_profile_only=True` 特例，改由 `RuntimeCapabilities`（Stage 0B 组合根底座）驱动通用域能力装配；
  - `api/app.py` 与 `api/middleware.py` 移除 `"annual-report" in path` 与 `path.endswith("/business-profile")` 字符串截获，改为路由级显式声明 `RouteErrorProfile` 与声明式鉴权/限流依赖（保持 `annual_report_error.v1` 输出契约 100% 兼容）；
  - `scheduler/scheduler.py` 移除硬编码导入 `is_retired_operator_entry` 特判，将任务生命周期状态 `lifecycle_state`（`active` / `manual_only` / `retired`）升级为 `JobConfig` 一等强类型字段，所有退役拒绝逻辑由统一生命周期策略驱动；
  - `data_sources/cninfo_non_xdxr_announcements.py` 等模块的个股例外与市场制度差异（A 股/港股/双柜台/期货夜盘）全部数据化为受控策略表。

## Capabilities

### New Capabilities

- `typed-configuration-and-policy-driven-control-flow`: 定义 14 份主配置与 5 份策略 JSON 的强类型 Pydantic Schema、启动 Fail-Fast 校验、`QUOTE_<DOMAIN>_<KEY>` 环境变量兼容映射、零生产硬编码（数据库路径/交易所列表/个股字面量）及架构骨架零业务特判契约。

### Modified Capabilities

<!-- 所有既有 JSON 配置文件键名与历史环境变量保持向后兼容，无外部行为破坏；`annual_report_error.v1` 响应格式与既有退役任务拒绝语义保持不变。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-18`**（全量闭环）与 **`ARCH-19`**，对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 3B。
- **前置依赖**：`unify-core-domain-primitives-and-governance-contracts`（Stage 1A）、`modularize-oversized-vertical-domain-modules`（Stage 3A，使强类型配置直接落到模块化后的清晰域包）。
- **单巨石写锁影响**：仅替换装配层与控制流特判（`main.py`、`api/app.py`、`api/middleware.py`、`scheduler/scheduler.py`、`utils/config_manager.py` 及各已拆域包配置访问），不改变 `api/routes.py` 与 `scheduler/tasks.py` 文件结构。
- **受影响文件**：`config/schemas/`（新增分域 Pydantic Schema）、`utils/config_manager.py`、`main.py`、`api/app.py`、`api/middleware.py`、`scheduler/scheduler.py`、`data_sources/cninfo_non_xdxr_announcements.py`、各域配置与交易所/路径/探活读取点、`config/*.json`（仅增补可选元数据与策略表，保持兼容）、`tests/architecture/test_architecture_fitness.py`（新增零个股硬编码与零骨架特判静态扫描）。
- **生产不变量**：既有 `config/00_sys.json`～`13_llm.json` 生产配置与 `.env` 历史环境变量无需人工紧急改写即可直接启动通过；不改变任何业务口径、调度时间、鉴权结果或错误响应格式。
- **非目标**：不重构 API 写端点认证加固与统一普通错误信封（归属 Stage 4B `ARCH-22`/`ARCH-27`，本变更先提供声明式 `RouteErrorProfile` 机制）；不拆分 `api/routes.py`/`scheduler/tasks.py`（归属 Stage 4A）。
