## Context

当前行情日更、补数与缺口修复是 Quote 最高频的生产写路径，但控制循环散落在 `DataManager`（约 16.8% 类体）、`scheduler/tasks.py`、`scripts/find_gap_and_repair.py`、`scripts/smart_fill_gaps.py` 和 Telegram `_run_script` 子进程旁路中；同时 `data_manager.py`、`financial_disclosure_incremental_sync.py` 与 `financial_statement_maintenance_repair.py` 仍存在 8 处直接导入 `scripts/` 与 `scripts/dev_validation/` 的反向依赖。Stage 1A 已建立 `InstrumentKey`、`CalendarPort`、权威主数据前置步骤与 `SyncMode`/`ExecutionResult` 契约，本变更（Stage 1B）直接基于这些契约完成最高生产风险链路的单链收口与反向依赖清零。

## Goals / Non-Goals

**Goals:**
- 建立 `QuoteMaintenanceService` 与 `GapRepairService` 作为行情日更/指定日补数/区间补数/历史回补/缺口修复的唯一写入 owner，覆盖 CLI、API、Scheduler、Telegram 与 3 个 operator 脚本；
- 彻底移除 `utils/task_manager/handlers.py` 中 3 处 `create_subprocess_exec` 生产旁路，统一纳入互斥、worker 隔离与 `db_workload_context("task")`；
- 迁出全部 8 处生产→`scripts/` 反向导入至 `research/` 正式模块，CI 白名单归零锁死；
- 实质缩减 `data_manager.py` 约 5,000～6,500 行行情/缺口实现并下调 CI 棘轮基线。

**Non-Goals:**
- 不拆出公司行为与复权逻辑（18,896 行，归属 Stage 2A `extract-corporate-actions-domain-and-state-flow`）；
- 不拆分 `database/operations.py` 行情底层 SQL（归属 Stage 2C，本变更先通过注入 `DatabaseOperations` 接口调用，后续无缝替换为 `DailyQuoteRepository`/`InstrumentRepository`）；
- 不拆分 `utils/task_manager/handlers.py` 其余非 subprocess 命令（归属 Stage 4A）。

## Decisions

1. **采用绞杀者五步法拆分行情维护域**：
   - *方案选择*：新建高内聚域包 `quote_maintenance/`（或 `services/quote_maintenance/`，含 `models.py`、`maintenance_service.py`、`gap_repair_service.py`、`tdx_factor_audit_service.py`），通过构造函数显式注入仓储、源工厂、`CalendarPort` 与主数据治理服务，彻底杜绝反向导入全局 `data_manager`；
   - 先用 `data/QuoteBak` 临时 SQLite 库执行新旧路径等价测试（写入行数、主键、`change_watermark`、三态日历拒绝、失败分类与报告字段），再将 `DataManager` 对应方法体替换为 ≤15 行薄转发并删除旧实现。
2. **Telegram 三个运维命令接入统一调度/作业提交通道**：
   - *方案选择*：`handle_smart_fill_gaps_command`、`handle_find_gap_and_repair_command` 与 `/audit_tdx_factors` 解析命令参数后转换为标准 `SyncMode` 请求，经由统一任务执行器在 worker loop + `db_workload_context("task")` 下运行，结果经既有进度与报告通道回推 Telegram，彻底删除 `_run_script` 的 `create_subprocess_exec` 生产路径。
   - *备选对比*：继续保留子进程仅加锁无法共享数据库连接池隔离、`yield_checkpoint` 进度心跳与 `/stop` 协作取消，也违背治理总纲 §2.1。
3. **8 处 `scripts/` 反向依赖按业务归属精准迁入 `research/`**：
   - 财务数值事实覆盖率审计（`audit_financial_numeric_fact_coverage`）与 L1 全量导入/本地核心 manifest/干跑/SSE 官方 JSON 批解析迁入 `research/financial_coverage_audit.py` 与 `research/financial_local_core_import.py`（每文件严格控制在 ≤800 行）；
   - 券商风控报告回填迁入 `research/broker_risk_control.py`（或伴生 `research/broker_risk_control_backfill.py`，避免把已 2,748 行的 `broker_risk_control.py` 推胖！）；
   - 原 `scripts/` 与 `scripts/dev_validation/` 脚本改为薄 CLI 转发，保留操作习惯零中断。

## Risks / Trade-offs

- `[scripts/smart_fill_gaps.py 与 find_gap_and_repair.py 历史上可能存在细微参数/重试差异]` → Slice 1 先做逐参数差异对照表，把合法差异收敛为 `GapRepairCommand` 显式模式字段（如 `strategy="chunked_range"` vs `"exact_daily"`），既保持操作语义等价又杜绝两套写库循环。
- `[迁入券商风控回填逻辑若直接放进已有 2,748 行的 research/broker_risk_control.py 会触犯大文件增长限制]` → 明确独立新建窄模块 `research/broker_risk_control_backfill.py`（≤400 行），严守轻量化门禁。
- `[行情日更属于每日 20:00 关键生产任务]` → 必须在 `data/QuoteBak` 临时库上跑通 A 股与港股双市场等价测试（含半日市、停牌、缺失源降级与 watermark 推进），并于盘后非调度窗口切换观测至少 1 个完整交易日。

## Migration Plan

1. **Pre-Flight**：确认 Stage 1A 已归档且当前无其他 active 变更持有 `data_manager.py` 写锁；备份/记录当前 `daily_data_update`、`hk_daily_data_update`、`find_gap_and_repair` 报告基线样本。
2. **分批纵切**：
   - Slice 1：迁出 8 处生产→`scripts/` 导入至 `research/` 正式模块，脚本改薄封装，将 CI `scripts/` 白名单清零；
   - Slice 2：落地 `QuoteMaintenanceService` 与 `GapRepairService` + 临时库等价对比测试；
   - Slice 3：`DataManager` 行情/缺口方法改薄转发并净删旧循环 + 调低 `data_manager.py` 棘轮；
   - Slice 4：将 `scripts/find_gap_and_repair.py`、`smart_fill_gaps.py`、`audit_tdx_factors.py` 与 `utils/task_manager/handlers.py`（删除 `create_subprocess_exec` 旁路）全部切至新权威服务。
3. **生产切换 SOP（§6.2）**：验证 100% 活跃/手工 job 无写解析；非高峰窗口切换后观测首个自然交易日 A/H 股日更、缺口检测与 Telegram 命令执行；若出现写入缺失/重复、watermark 停滞或失败率异常，按红线立即 `git revert` 回滚。

## Open Questions

- 无阻塞性待决项；`DataManager` 行情薄转发壳登记到 Stage 4B 兼容退场清单。
