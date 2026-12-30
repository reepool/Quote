## Context

Quote 当前由 14 份主分文件配置（`00_sys.json`～`13_llm.json`）与 5 份策略/目录 JSON 驱动，但 `ConfigManager` 仅暴露弱类型字典查询（生产代码中散落 86 次 `.get_nested(` 与 460 次 `config.get(`），存在 `futures_config`/`fx_config` 重复镜像桥、28 个命名不一的环境变量、72 处硬编码交易所默认列表、30+ 处 `data/*.db` 硬编码、18 处生产代码级股票代码字面量，以及 `main.py`/`api/app.py`/`api/middleware.py`/`scheduler/scheduler.py` 中多处以业务名字符串或业务函数写死的特判分支。Stage 3A 完成后各域边界已清晰独立，本变更将系统配置全面强类型化并彻底净化架构控制流骨架。

## Goals / Non-Goals

**Goals:**
- 为全部 14 份主配置与 5 份策略 JSON 建立分域 Pydantic v2 Schema 及启动一键 Fail-Fast 校验，提供 `python main.py config-check` 诊断命令；
- 统一 `QUOTE_<DOMAIN>_<KEY>` 环境变量覆盖规范并全兼容既有 28 个环境变量；
- 清零 30+ 处 `data/*.db` 硬编码、72 处交易所列表硬编码与 18 处生产代码级股票代码字面量，系统性迁移 `.get_nested`/`config.get` 到强类型属性访问；
- 彻底清除 `company_profile_only`、`"annual-report" in path`、`is_retired_operator_entry` 调度硬编码导入等控制流特判，全部收口至声明式能力/策略/生命周期模型。

**Non-Goals:**
- 不修改既有生产 JSON 文件的向后兼容结构，不要求运维在升级前重写 `config/*.json` 或 `.env`；
- 不在本变更中为 15 个裸奔写端点启用强制认证或收敛普通 API 错误信封（归属 Stage 4B `ARCH-22`/`ARCH-27`，本变更先建立 `RouteErrorProfile` 声明式底座）；
- 不拆分 `api/routes.py` 或 `scheduler/tasks.py`（归属 Stage 4A）。

## Decisions

1. **分域 Pydantic Settings + `ConfigManager` 兼容层渐进迁移**：
   - *方案选择*：新建 `config/schemas/` 按域拆分为轻量模型文件（`system.py`、`logging.py`、`data_sources.py`、`database.py`、`scheduler.py`、`api.py`、`research.py`、`market_data.py`、`llm.py`、`policies.py`），汇总为不可变根对象 `AppSettings`；`ConfigManager` 底层持有已校验的 `AppSettings` 实例，保留过渡 `.get()`/`.get_nested()` 仅作历史测试兼容，新/已迁移业务代码 100% 访问强类型字段。
   - *备选对比*：直接将所有 14 份配置塞进单个 2,000 行 `settings.py` 会制造新的配置巨石，违背轻量化要求。
2. **环境变量兼容映射表集中在一处声明**：
   - *方案选择*：在 `config/schemas/env_compat.py` 维护 `LEGACY_ENV_ALIASES: dict[str, str]`（把全部 28 个旧变量精确映射到 `QUOTE_<DOMAIN>_<KEY>`），优先级为 `QUOTE_*` > 旧环境变量（首次命中打一次 `WARNING` 弃用日志）> JSON 文件 > Schema 默认值。
3. **声明式 `RouteErrorProfile` 取代路径字符串匹配**：
   - *方案选择*：在 FastAPI 路由注册或依赖元数据（`route.dependant` / 自定义 `APIRoute` 子类 `QuoteAPIRoute`）上声明 `error_profile: Literal["default", "annual_report_v1"]` 与 `auth_policy` / `rate_limit_profile`，`api/app.py` 异常处理器与 `api/middleware.py` 读取 `request.scope["route"]` 元数据而非做 `"annual-report" in path` 字符串猜测；对 404/未匹配路由采用清晰回退规则，保证 `annual_report_error.v1` 测试 100% 绿灯。
4. **`JobConfig.lifecycle_state` 一等字段化**：
   - *方案选择*：在 `SchedulerSettings` 的 `JobConfig` 模型中引入 `lifecycle_state: Literal["active", "manual_only", "retired"]`（默认从既有 `enabled`/`manual_only` 兼容推导），同时保留独立声明式退役目录 `retired_jobs` 供 Telegram/CLI 输出明确迁移指引；`scheduler/scheduler.py` 只依赖 `JobConfig.lifecycle_state`，不再 `import research.company_profile.operator_closure`。
5. **18 处生产股票代码字面量数据化**：
   - 基准指数映射（如沪深 300/上证指数等）归入 `config/market_benchmarks.json`；数据源连通性探活标的归入 `03_data.json` 各源的 `probe_symbols` 字段；`cninfo_non_xdxr_announcements.py` 等特例规则归入 `config/corporate_action_rules.json` 策略表。

## Risks / Trade-offs

- `[严格 Pydantic extra="forbid" 可能导致生产环境历史残留未知 JSON 键启动失败]` → 先在离线验证脚本对当前仓库全部 19 份 `config/*.json` 执行全量解析测试；对已知过渡字段显式标注 `deprecated` 并打告警，对明显拼写错误或非法类型执行 Fail-Fast 阻断。
- `[批量替换 460 次 config.get 与 72 处交易所列表跨文件广，易引入遗漏]` → 按域分批迁移并配合新增 AST 门禁（检查零 `data/*.db` 硬编码、零生产个股特判字面量、零骨架特判字符串、零新增 `.get_nested(`），逐批跑通全量测试。

## Migration Plan

1. **Pre-Flight**：确认 Stage 3A 已归档；扫描全仓记录全部 19 份 JSON 实测字段、28 个环境变量及 18 处个股字面量完整清单。
2. **分批实施**：
   - Slice 1：`config/schemas/` 14+5 强类型 Schema + `env_compat.py` + `main.py config-check` 命令 + 对当前全部 19 份真实 JSON 零报错加载验证；
   - Slice 2：清除 `futures_config`/`fx_config` 重复镜像桥、30+ 处 `data/*.db` 硬编码、72 处硬编码交易所列表与 18 处股票代码字面量；
   - Slice 3：迁移业务代码 86 次 `.get_nested(` 与 460 次 `config.get(` 至强类型 `AppSettings`；
   - Slice 4：清除 `company_profile_only`、`"annual-report" in path` 与 `scheduler/scheduler.py` 退役特判导入，并固化静态 AST 门禁。
3. **生产切换 SOP（§6.2）**：先在生产配置副本上执行 `python main.py config-check` 验证 100% 通过（0 错误）；非高峰窗口重启验证全任务解析、年报错误格式测试与 1 个自然日周期观测；遇配置不兼容立即原子 `git revert`。

## Open Questions

- 无阻塞性待决项；历史 28 个旧环境变量别名保留兼容至完成运维文档迁移后再另行宣布退场。
