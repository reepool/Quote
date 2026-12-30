## Why

当前行情维护、缺口修复与对账存在严重的多路径冗余与反向架构污染，属于生产正确性风险最高的结构痛点：① 缺口检测与修复在 CLI、`api/routes.py`、`DataManager`、`scheduler/tasks.py`、两个独立脚本（`scripts/find_gap_and_repair.py`、`scripts/smart_fill_gaps.py`）以及 Telegram Bot（`utils/task_manager/handlers.py:3656,3680,3693` 通过 `create_subprocess_exec` 旁路启动 `smart_fill_gaps.py`、`audit_tdx_factors.py`、`find_gap_and_repair.py`）之间存在多套互不等价实现，且 subprocess 旁路绕过了调度互斥锁、`db_workload_context("task")` 与 worker 取消管理；② 生产代码仍存在 **8 处直接反向 import `scripts/`**（`data_manager.py:5647,5657,5660,5907`、`research/financial_disclosure_incremental_sync.py:59`、`research/financial_statement_maintenance_repair.py:114,115,456`），一次性验证脚本的任意修改都会直接破坏日常财务同步与修复。落地 Stage 1B（`ARCH-05` + `ARCH-06`）将行情维护收口至唯一权威应用服务，彻底清除 Telegram 生产 subprocess 旁路，并将生产→`scripts/` 反向依赖归零锁死。

## What Changes

- **抽取唯一行情维护与缺口修复权威应用服务**（`ARCH-05`）：
  - 从 `DataManager` 抽出 `QuoteMaintenanceService` 与 `GapRepairService`（依托 Stage 1A 的 `InstrumentKey`、`CalendarPort`、权威主数据 universe、`SyncMode` 与 `ExecutionResult`）；
  - 统一 `daily`、`target_date`、`range`、`historical`、`gap_repair` 五种模式命令合同，共用同一源路由、交易日三态准入、保存校验、watermark 推进与结构化报告；
  - `DataManager` 内被迁出的行情更新与缺口修复方法体删除并收敛为 ≤15 行薄转发（同步锁低 `data_manager.py` CI 棘轮）；
  - `scripts/find_gap_and_repair.py`、`scripts/smart_fill_gaps.py`、`scripts/audit_tdx_factors.py` 退化为薄参数适配器，只做 CLI 解析并调用权威应用服务。
- **彻底清除 Telegram `create_subprocess_exec` 生产旁路**（`ARCH-05`）：
  - 移除 `utils/task_manager/handlers.py` 中 `_run_script`（`L3695`/`L3707`）对 `smart_fill_gaps.py`、`audit_tdx_factors.py`、`find_gap_and_repair.py` 的 subprocess 旁路调用；
  - `/smart_fill_gaps`、`/find_gap_and_repair`、`/audit_tdx_factors` 命令统一汇聚至调度器/应用服务执行，自动继承互斥保护、worker 事件循环隔离、`/stop` 取消与 `db_workload_context("task")`，保持既有 Telegram 命令名与输出可读性兼容。
- **生产代码对 `scripts/` 反向依赖彻底归零**（`ARCH-06`）：
  - 将全部 8 处被生产调用的逻辑迁入 `research/` 正式模块（如 `research/financial_coverage.py`、`research/financial_local_core_import.py`、`research/broker_risk_control.py` 对应模块）：
    - `data_manager.py:5647,5657,5660,5907`（L1 财务全量导入、数值事实覆盖率审计、新浪/同花顺本地核心 manifest 准备、券商风控报告回填）；
    - `research/financial_disclosure_incremental_sync.py:59`（数值事实覆盖率审计）；
    - `research/financial_statement_maintenance_repair.py:114,115,456`（`LiveAuditTarget`、本地核心 dryrun 验证、SSE 官方财务 JSON 批处理解析）；
  - 原 `scripts/` 与 `scripts/dev_validation/` 对应脚本改为导入正式 `research/` 模块的薄 CLI 封装（或无操作者价值则标记清理）；
  - 将 Stage 0A 架构门禁 `tests/architecture/ratchet_baseline.json` 中的 8 处 `scripts/` 历史白名单清零为 `[]`，永久阻断任何生产→`scripts/` 反向依赖。

## Capabilities

### New Capabilities

- `authoritative-quote-maintenance-chain`: 定义行情日更/补数/历史回补/缺口修复的唯一权威应用服务合同（CLI、API、Scheduler、Telegram 与 operator 脚本全入口汇聚）、零 Telegram 生产 subprocess 旁路，以及生产代码对 `scripts/` 零反向依赖硬约束。

### Modified Capabilities

<!-- 既有 `a-share-daily-quote-failure-classification`、`daily-sync-change-watermarks`、`data-source-routing` 与 `scheduler` 契约语义保持 100% 不变，本变更将其多条碎片实现收敛为单一权威服务。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-05`**、**`ARCH-06`**，对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 1B。
- **前置依赖**：`unify-core-domain-primitives-and-governance-contracts`（Stage 1A）。
- **单巨石写锁影响**：持有 `data_manager.py` 写锁（搬出约 16.8% 行情/缺口逻辑 + 移除 4 处 `scripts/` 导入，净大幅减行并调低 CI 棘轮）；同步触碰 `utils/task_manager/handlers.py`（仅移除 3 处 subprocess 旁路）。按 §6.1 #8 严禁与 Stage 2A/2B 并行。
- **受影响文件**：`quotes/` 或 `services/quote_maintenance.py` & `services/gap_repair.py`（新增权威服务）、`data_manager.py`、`scheduler/tasks.py`、`api/routes.py`（`/data/update`、`/data/download/historical`、`/gaps/fill` 转发对齐）、`utils/task_manager/handlers.py`、`scripts/find_gap_and_repair.py`、`scripts/smart_fill_gaps.py`、`scripts/audit_tdx_factors.py`、`research/financial_disclosure_incremental_sync.py`、`research/financial_statement_maintenance_repair.py`、`research/` 正式迁入模块、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：行情写入行数、业务主键、复权关联、watermark 推进、失败分类与 Telegram 命令名保持 100% 等价；禁止迁移期双写；全部等价测试在 `data/QuoteBak` 临时库上运行。
- **非目标**：不拆出公司行为与复权（归属 Stage 2A）；不拆分 `utils/task_manager/handlers.py` 其余 69 个命令方法（归属 Stage 4A）；不改 `api/routes.py` 认证与错误信封（归属 Stage 4B）。
