## Why

系统多个域仍在基础设施与核心领域边界上各自为政，直接放大数据错配和运维风险：① 证券代码规范化散落在 `utils/code_utils.py`、`data_sources/base_source.py`、`listed_broker_dealer_scope.py`、`announcement_assets/models.py`、`company_profile/operations.py` 等多处，`.SSE/.SH`、`.BSE/.BJ`、`.HKEX/.HK` 混用易引发静默空查；② 尽管 `ARCH-08` A/H 股三态交易日历核心已于 2026-12-29 归档落地，但 `scheduler/tasks.py:5580,5608` 仍残留非股票分支的 `DateUtils.is_trading_day` 启发式回退，且股票/期货/外汇/商品尚缺统一 `CalendarPort` 接口形状；③ 4 个 `*StorageManager` 与 `AnnouncementAssetRepository` 重复实现 SQLite WAL/timeout/只读 URI 逻辑，`proxy_patch_bootstrap.py` 与 `utils/proxy_patch_runtime.py` 存在双安装核且 5 处顶层重复调用，`data_sources/base_source.py:40` 与 `utils/security_utils.py:257` 两个不同类撞名 `RateLimiter`；④ 日更任务在 `DataManager._maybe_sync_instrument_master_before_daily_update`（`data_manager.py:17810,37818`）中隐式夹带主数据写库，财务/股东/行业/估值等同步任务仍沿用过期 `*_shadow_sync` 命名且缺少统一 `SyncMode` 与 `ExecutionResult` 合同；⑤ `config/04_database.json` 的 `database_backup_config.databases` 显式清单遗漏 `interests.db`，且仍残留历史 `backup_config` 与 `DataManager.backup_data`（`data_manager.py:38693`）。落地 Stage 1A 先行统一这些核心原语与治理契约，为 Stage 1B 行情单链与 Stage 2 巨石拆解奠定统一底座。

## What Changes

- **唯一 Canonical 证券标识 `InstrumentKey` 与边界编解码**（`ARCH-07`）：
  - 升级 `utils/code_utils.py` 提供不可变值对象 `InstrumentKey(symbol, exchange, market)` 与统一解析/渲染器（支持库主键格式 `.SH/.SZ/.BJ/.HK/.US` 及 TDX/BaoStock/Tencent/AkShare/Yahoo/CNInfo 外部别名）；
  - 全仓替换散落的代码规范化函数为单一入口，保持数据库现有主键格式 100% 不变（零全库迁移）。
- **跨市场统一 `CalendarPort` 与清除残留启发式回退**（`ARCH-08` 余项）：
  - 在已归档 `utils/equity_trading_calendar.py` 与 `HKEXOfficialCalendarSource` 之上定义窄协议 `CalendarPort`，为股票、期货、外汇、特殊商品四个域提供一致查询接口形状（保留各市场独有业务判断规则）；
  - 彻底清除 `scheduler/tasks.py:5580,5608` 等调度与写入路径中残留的 `DateUtils.is_trading_day` 启发式假期回退，复用三态阻塞诊断语义（启发式仅限展示或明确标注降级诊断）。
- **克制的共享原语收敛（≥2 真实调用方准入）**（`ARCH-09`）：
  - 抽取窄技术原语 `SqliteStoreHelper`（连接工厂、WAL、`busy_timeout`、只读 URI、`schema_meta`、协调写门，复用 `enforce-sqlite-connection-closing` 的 finally-close 纪律）；
  - 提炼唯一代理补丁安装核心，整合 `proxy_patch_bootstrap.py`（保留轻量早期入口避免拉入重依赖）与 `utils/proxy_patch_runtime.py`，消除重复实现与多处顶层重复调用；
  - 将 `utils/security_utils.py:257` 的 `RateLimiter` 重命名为语义清晰的类名（如 `ApiRequestRateLimiter`，留短暂兼容别名）消除与 `data_sources/base_source.py:40` 的同名冲突；
  - 收敛共享代理/TLS/CA/超时配置入口供 `aiohttp`/`requests`/`httpx` 共用（保持三客户端按场景并存），收敛严格基础日期解析器（保留带金融语义的薄边界函数）。
- **主数据 Universe 权威边界与统一 `SyncMode` / `ExecutionResult` 合同**（`ARCH-25`）：
  - 确立 `instrument_master_governance.py` 为全市场 universe 唯一权威 owner；将 `DataManager._maybe_sync_instrument_master_before_daily_update` 显式化为行情命令的可观测前置步骤与独立报告字段，消除隐式副作用；
  - 定义统一 `SyncMode` 枚举（`incremental`、`backfill`、`reconcile`、`rebuild`、`audit`）与结构化 `ExecutionResult` 契约，在保持既有 `job_id`（含 `industry_shadow_sync`、`financial_summary_shadow_sync`、`shareholder_shadow_sync`、`financial_statements_shadow_sync`）100% 兼容前提下，以元数据与文档消除过期 `shadow` 语义误导并禁止新建任务使用 `*_shadow_sync`。
- **备份清单显式补全 `interests.db` 与旧单库备份退场**（`ARCH-18` 备份部分）：
  - 在 `config/04_database.json` 的 `database_backup_config.databases` 显式补列 `interests`（`data/interests.db`）；
  - 下线历史遗留 `DataManager.backup_data`（`data_manager.py:38693`）与旧 `backup_config` 死分支，使 `scheduler/database_backup.py` 成为唯一生产在线备份路径。

## Capabilities

### New Capabilities

- `canonical-instrument-and-calendar-ports`: 定义全仓唯一 `InstrumentKey` 规范化/别名渲染契约及跨市场统一 `CalendarPort` 协议（在已归档 `equity-trading-calendar-status` 基础上消除调度/写路径残留启发式假期回退）。
- `shared-storage-sync-and-backup-contracts`: 定义窄共享技术原语（`SqliteStoreHelper`、单一代理安装核、无撞名限流器、统一传输配置与基础日期解析）、权威主数据 universe 显式前置步骤、统一 `SyncMode`/`ExecutionResult` 合同及覆盖 `interests.db` 的唯一在线备份清单。

### Modified Capabilities

<!-- 既有 `equity-trading-calendar-status` 股票三态语义与 `instrument-master-governance` 主数据治理规则保持不变，本变更仅在其上补齐跨市场统一接口形状、清理残留启发式并收口共享原语与备份清单。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-07`**、**`ARCH-08`**（余项收口）、**`ARCH-09`**、**`ARCH-25`** 及 **`ARCH-18`**（`interests.db` 备份清单补全与旧备份退场），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 1A。
- **前置依赖**：`optimize-cold-startup-and-runtime-bootstrap`（Stage 0B）。
- **单巨石写锁影响**：仅对 `data_manager.py`（显式化 `_maybe_sync_instrument_master_before_daily_update` 报告输出并删除遗留 `backup_data`）和 `scheduler/tasks.py`（清理 5580/5608 启发式日历调用）做极窄改动且净行数只减不增。
- **受影响文件**：`utils/code_utils.py`、各域代码规范化调用点、`utils/calendar_port.py`（新增）、`utils/equity_trading_calendar.py`、`scheduler/tasks.py`、`utils/sqlite_store_helper.py`（新增）、`proxy_patch_bootstrap.py`、`utils/proxy_patch_runtime.py`、`utils/security_utils.py`、`utils/http_transport.py`、`utils/sync_contracts.py`（新增）、`research/instrument_master_governance.py`、`data_manager.py`、`config/04_database.json`、`scheduler/database_backup.py`。
- **生产不变量**：不修改任何数据库表主键格式；不改变任何既有活跃 `job_id` 与调度表；不合并 `aiohttp`/`requests`/`httpx` 或合并不同限流算法；保留股票/期货/外汇/商品各自交易日历业务规则。
- **非目标**：不抽取 `QuoteMaintenanceService`/`GapRepairService`（归属 Stage 1B）；不推进全量 14 份 JSON 强类型配置（归属 Stage 3B）；不拆分 `research/storage.py` 业务仓储（归属 Stage 2C，本变更先提供 `SqliteStoreHelper` 底座）。
