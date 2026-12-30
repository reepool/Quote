## Context

经 Stage 1～3 演进后，全部领域业务与仓储均已模块化、强类型化，此时外部入口层四个超重文件——`scheduler/tasks.py`（14,136L，含 108 方法 + 64 类外函数）、`utils/task_manager/handlers.py`（3,798L / 72 方法）、`api/routes.py`（5,061L / 150 函数）与 `api/models.py`（2,970L）——成为最后一批尚未瘦身的结构性瓶颈。把适配器拆薄不仅彻底消除五大受控巨石的最后两块，更为 Stage 4B 逐批落地 worker 隔离放量、15 个写端点统一鉴权与错误信封收敛提供清晰、互不干扰的路由和任务边界。

## Goals / Non-Goals

**Goals:**
- 按 7 个业务域拆分 `scheduler/tasks.py`（全量归位 108 方法与 64 个类外函数），将报告排版抽为独立 `scheduler/report_projector.py`，补齐 87 job 分类元数据；
- 按命令域拆分 `utils/task_manager/handlers.py`；
- 按 8 个业务域拆分 `api/routes.py` 与 `api/models.py`，建立正式 `BacktestQueryService`；
- 保持 100% OpenAPI 契约、调度表与 Telegram 命令零破坏，大幅下调 `scheduler/tasks.py` 与 `api/routes.py` CI 棘轮。

**Non-Goals:**
- 不机械把残余业务循环搬入适配器——盘点发现任何残余业务循环必须先迁回所属领域服务；
- 不改变任何 API URL 路径、HTTP 状态码、错误信封或认证策略（认证与错误信封收敛由 Stage 4B 独立控制灰度）；
- 不修改剩余 26 个自动任务的 `run_on_main_loop` 状态（由 Stage 4B 按写冲突矩阵逐批放量）。

## Decisions

1. **OpenAPI Schema 黄金快照差分防回归**：
   - *方案选择*：拆分 `api/routes.py` 与 `api/models.py` 前，先导出当前 `app.openapi()` JSON 作为离线黄金快照基准；拆分完成后逐端点比对路径集合、HTTP 方法、请求参数、响应模型字段与类型，确保零意外漂移。
2. **调度器任务注册采用显式域适配器聚合**：
   - *方案选择*：新建 `scheduler/adapters/{quotes,master,corporate_actions,financials,research,market_data,operations}.py` 与 `scheduler/report_projector.py`；`ScheduledTasks` 通过组合这些薄适配器并对外暴露一致的 task name 映射表（保持 `scheduler/scheduler.py` 解析契约与全部 87 个 job 名称不变），且不再包含模块级 64 个散落函数（原函数名仅在确有外部测试引用时做过渡 re-export）。
3. **Telegram `handlers.py` 按命令域组合拆分**：
   - *方案选择*：拆为 `utils/task_manager/handlers/` 子包（`core.py` 负责路由注册/白名单校验/公共发送原语，`status_handlers.py`、`job_handlers.py`、`maintenance_handlers.py`、`system_handlers.py`），通过 `utils/task_manager/handlers.py` 或包 `__init__.py` 保持 `TaskManagerHandlers` 公共类名不变。
4. **`BacktestQueryService` 封装回测只读 Store 细节**：
   - *方案选择*：将 `api/routes.py` 顶部 `_backtest_quotes_store()` / `_backtest_financial_store()` 及相关组装逻辑收敛到 `research/backtest_query_service.py`，经 `ApiRuntime` 注入 `api/routers/backtest_data.py`，彻底消除路由层直接触碰底层存储类。

## Risks / Trade-offs

- `[FastAPI 路由注册顺序影响通配路径匹配（如 /research/commodities/policy-candidates/review vs /{candidate_id}/review）]` → 严格保留每个域内静态路径先于路径参数的注册顺序，并通过 OpenAPI 快照 + 路径解析单元测试全量验证。
- `[64 个模块级函数被历史单测直接 import from scheduler.tasks import _xxx]` → 拆前执行全仓 AST 扫描，纯业务辅助迁入领域服务并更新对应单测，少量确需过渡的导出登记 Stage 4B 清理清单。

## Migration Plan

1. **Pre-Flight**：确认 Stage 2B/2C/3B 已归档且 `scheduler/tasks.py`、`api/routes.py` 单写者锁空闲；导出当前 `app.openapi()` 黄金快照与 87 个 job 解析清单。
2. **分批纵切**：
   - Slice 1：`api/routes.py` + `api/models.py` 按 8 域拆分 + `BacktestQueryService` 收口 + OpenAPI 快照 0-diff 验证 + 下调 `api/routes.py` 棘轮；
   - Slice 2：`scheduler/report_projector.py` + 迁出 `scheduler/tasks.py` 残余业务循环 + 按 7 域拆分 108 方法与 64 个类外函数 + 87 job 分类元数据 + 下调 `scheduler/tasks.py` 棘轮；
   - Slice 3：`utils/task_manager/handlers.py` 按命令域拆分。
3. **生产切换 SOP（§6.2）**：验证 100% 活跃/手工 job 无写解析与 OpenAPI 0-diff；非高峰窗口切换重启后观测 API 请求、Telegram 交互与 1 个完整自然日定时调度周期；遇异常立即原子 `git revert`。

## Open Questions

- 无阻塞性待决项；`api/routes.py`、`scheduler/tasks.py` 中任何过渡 re-export 登记至 Stage 4B 清理。
