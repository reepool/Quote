# Quote 项目框架问题发现与改善方案

> 编制日期：2026-08-17
> 性质：只读框架排查，不改生产代码
> 范围：对照项目文档与当前主仓代码，重点看框架不合理、代码冗余、可复用而不复用、同一问题多解决出口
> 不覆盖：数据完整性缺口（港股 `listed_date`、ST 历史、指数成分等），那些已在 `docs/development/open_issues_backlog.md`

---

## 0. 结论摘要

Quote 已经从「行情下载与调度系统」长成「本地优先的投研数据平台」，但**应用层框架没有跟着长**。真正在跑的系统有两套并行底座：

1. **Quote 行情底座**：`data_sources/` + SQLAlchemy 异步 `quotes.db` + `BaseDataSource` 限流
2. **Research 研究底座**：`research/` + 多份同步 `sqlite3` 库 + 按域复制的 `*StorageManager`

两套底座被一个 3.8 万行、438 个方法的 `DataManager` 粘在一起。调度、API、CLI、Telegram 都打到这个门面上。结果不是缺能力，而是：

- 同一业务动作有 4～7 条入口，语义不完全一致
- 每个新域都复制一套存储 / HTTP / 规范化 / 同步编排
- OpenSpec 纵向切片留下了大量完整的迷你子系统，共享原语没有被抽出来
- 对外文档仍按 v2.3/v2.4「8 个定时任务、77 个文件、2.5 万行」描述系统

**改善原则**：不重写、不合并数据库、不把研究域硬塞回 `BaseDataSource`。先冻结神对象继续膨胀，再按业务痛点收口「同一问题只留一条执行链」，最后才抽共享原语。

---

## 1. 当前真实架构（文档对照）

### 1.1 代码体量（排除 tests / worktrees）

| 位置 | 约略规模 | 角色 |
|---|---|---|
| `data_manager.py` | 38,439 行 / 438 方法 | 全局应用服务、服务定位器、研究门面 |
| `research/` | 178 个 py 文件 | 财务、估值、行业、画像、公告资产、期货、外汇、商品 |
| `research/business_profile_*.py` | 46 文件 / 37,260 行 | 公司业务画像整条治理链 |
| `scheduler/tasks.py` | 13,414 行 / 116 方法 | 93 个 job 的薄包装 + 大量格式化 |
| `research/storage.py` | 14,190 行 / 247 方法 | `research.db` / `financials.db` / `interests.db` 同步 SQLite |
| `database/operations.py` | 9,716 行 / 158 方法 | `quotes.db` 几乎全部 CRUD |
| `data_sources/` | 35 文件 | 行情源 + A 股公司行为/复权治理 |
| `api/routes.py` | 4,827 行 / 138 个端点函数 | 几乎全部 HTTP API |
| `scripts/` | 121 个 py | 运维、回填、dev_validation |
| `tests/` | 353 个 py | 测试体量已超过业务包 |

生产 Python 合计约 **33 万行**（不含 tests）。文档仍写 2.5 万行、77 个文件。

### 1.2 实际启动与调用链

```
CLI (main.py: scheduler/api/full/download/update/status/job/interactive/gap)
API (api/routes.py + announcement_asset_routes.py)
Telegram (utils/task_manager)
Scheduler (config/05_scheduler.json → scheduler/tasks.py)
Scripts (scripts/*.py, 常被 Telegram subprocess 直接拉起)
        │
        ▼
   DataManager  (几乎所有业务都经过这里)
        │
        ├── quotes 路径: SourceFactory / DatabaseOperations / quotes.db (async SQLAlchemy)
        ├── research 路径: ResearchStorageManager / futures/fx/commodity StorageManager (sync sqlite3)
        └── announcement assets: 独立 schema + repository + backup/restore
```

`DataManager` 已不再只是「数据下载器」。它同时负责：行情下载、复权缓存、公告资产作业、业务画像、行业、财务、估值、股东、期货/外汇/商品存储初始化、LLM 客户端、研究 API 读模型。API 路由大量直接 `await data_manager.get_research_*`。

### 1.3 文档与代码的系统性偏差

| 文档说法 | 代码事实 |
|---|---|
| 8 种内置定时任务 | `config/05_scheduler.json` 有 **93** 个 job |
| 存在 `utils/gap_manager/` | **目录不存在**；缺口逻辑散在 `DataManager`、scheduler、scripts、Telegram |
| `api/routes/` 分子模块 | 实际是单文件 `api/routes.py` |
| Python 3.8+、conda 3.9 | 项目约定与运行基线是 3.10+ |
| 架构图只画 SQLite `quotes.db` | 至少还有 `research.db`、`financials.db`、`valuation.db`、`futures.db`、`fx`、`interests.db`、商品库、公告资产库 |
| `BaseDataSource` 统一所有数据源 | 研究域有另一套 `research/providers` 契约，不走行情源基类 |
| 架构图把 `YFinanceSource` 画了两次 | 文档自身重复，说明已失修 |

这些不是文案问题。新人和后续任务会按错误地图加代码，继续复制出口。

---

## 2. 问题分类总表

严重度：

- **P0**：会直接造成运维误操作、口径分叉或后续功能必然继续腐化
- **P1**：明显冗余，收口后能降低回归成本，但不阻塞当前生产
- **P2**：卫生/文档/历史残留，适合顺手清理

| ID | 类别 | 问题 | 严重度 |
|---|---|---|---|
| A1 | 框架 | `DataManager` 神对象成为唯一应用层 | P0 |
| A2 | 框架 | Quote 异步 ORM 与 Research 同步 sqlite3 双底座无共享适配 | P0 |
| A3 | 框架 | 调度器从 8 任务配置表膨胀成 93 个域流水线注册表 | P1 |
| A4 | 框架 | OpenSpec 纵向切片没有回收共享原语 | P1 |
| A5 | 框架 | 生产代码反向依赖 `scripts/dev_validation`（层倒置） | P0 |
| B1 | 多出口 | 缺口检测/修复至少 6 条互不完全等价的链 | P0 |
| B2 | 多出口 | 日更/回补/指定日补数：CLI、API、scheduler、Telegram 语义分叉 | P0 |
| B3 | 多出口 | 复权因子：TDX / CNInfo / canonical 选择-晋升-维护并行 | P0 |
| B4 | 多出口 | 财务同步：shadow / catchup / reconciliation / L1 import / disclosure 重叠 | P1 |
| B5 | 多出口 | 股东、行业、估值、业务画像各自 3～5 个 job 做相近事 | P1 |
| B6 | 多出口 | 备份：统一服务 vs 遗留单库 vs 公告资产；`interests.db` 未进备份清单 | P1 |
| B8 | 多出口 | 主数据既有独立 job，又会在日更里隐式刷新 | P1 |
| B7 | 多出口 | 公告获取：通用 acquisition vs 年报资产 vs 公司行为公告 vs 画像归档 | P1 |
| C1 | 未复用 | 证券代码规范化至少 6 套 | P0 |
| C2 | 未复用 | HTTP/TLS：`aiohttp`、`requests+http_transport`、`httpx` 三套 | P1 |
| C3 | 未复用 | 限流：两套同名 `RateLimiter` + `AdaptiveThrottle` + LLM | P1 |
| C4 | 未复用 | 股票交易日：`date_utils` 假期启发式 vs 库内官方日历可打架 | P0 |
| C5 | 未复用 | LLM 公共网关已存在，CNInfo 公司行为仍有 3500+ 行专用编排 | P1 |
| C6 | 未复用 | 四个 `*StorageManager` 复制连接、schema、migration 模式 | P1 |
| C7 | 未复用 | Telegram 对缺口/审计 **subprocess 拉脚本**，不走 scheduler 服务 | P0 |
| C8 | 未复用 | 日期解析：`DateUtils.parse_date_string` 闲置，各域自写 `_normalize_date` | P1 |
| C9 | 未复用 | 日志：`logging_manager` 存在，研究模块和脚本大量 `getLogger` / `basicConfig` | P2 |
| C10 | 未复用 | 代理安装：`proxy_patch_bootstrap` 与 `proxy_patch_runtime` 各有一份 `install_akshare_proxy_patch` | P1 |
| D1 | 冗余 | 业务画像 46 个模块 / 3.7 万行，生命周期阶段文件并存 | P1 |
| D2 | 冗余 | CNInfo 公司行为 11 个文件 / 1.2 万行，pipeline 与 job 一一映射 | P1 |
| D3 | 冗余 | `scripts/dev_validation` 72 个一次性探针/迁移脚本长期留在主仓 | P2 |
| D4 | 冗余 | 根目录 `test_*.py`、空 `CLAUDE.md`、四套 OpenSpec skill 副本 | P2 |
| E1 | 文档 | 架构/README/开发指南仍描述旧系统 | P0 |
| E2 | 文档 | `implementation_plan.md` 变成 21 万字符变更流水账 | P2 |

---

## 3. 分类详述

### A. 框架不合理

#### A1. `DataManager` 是唯一应用层，也是最大耦合源（P0）

证据：

- 38,439 行、438 个方法、3 个类（其中业务几乎全在 `DataManager`）
- 方法覆盖下载、缺口、复权、公告资产、业务画像、行业、财务、估值、股东、LLM、研究只读 API
- `api/routes.py` 的研究端点直接调用 `data_manager.get_research_*`
- `scheduler/tasks.py` 绝大多数 job 只是取参数后转调 `DataManager`

这不是「文件太大」这么简单。它造成三个结构性后果：

1. **无法按域独立演进**：改年报资产会碰到行情下载同一文件，review 和回归范围失控
2. **新功能默认加方法**：成本最低的扩展方式就是再写一个 `run_*` / `get_research_*`
3. **测试必须构造整个世界**：很多单测要 mock 半个 `DataManager`，而不是一个窄服务

目标形态不是拆微服务，而是：**DataManager 只保留行情下载与系统装配；研究/公告/复权各自有应用服务，API 和 scheduler 调服务而不是调门面。**

#### A2. 双存储底座，研究域用复制而不是适配（P0）

这是有意识的正确决策走偏了。

`implementation_plan.md` 要求「服务集成、存储隔离」：`quotes.db` 继续异步 SQLAlchemy，研究域独立库、业务层走 repository。这个方向对。

落地后实际出现的是：

| 管理器 | 文件 | 访问方式 |
|---|---|---|
| `DatabaseManager` / `DatabaseOperations` | `database/` | 异步 SQLAlchemy，API/task 双连接池 |
| `ResearchStorageManager` | `research/storage.py` 14,190 行 | 同步 sqlite3 + 自研协调 cursor |
| `FuturesStorageManager` | `research/futures_market_data.py` | 同步 sqlite3，与业务混在 9,455 行文件里 |
| `FxStorageManager` | `research/fx_market_data.py` | 同上 |
| `SpecialCommodityStorageManager` | `research/special_commodity_market_data.py` | 同上 |
| 公告资产 repository | `research/announcement_assets/repository.py` 9,365 行 | 又一套 schema/migration/backup |
| 回测存储 | `research/backtest_data/*_store.py` | 再直接 `sqlite3.connect` |

架构文档仍写「研究库由同步 storage manager 经 `asyncio.to_thread()` 隔离」。这是真的，但四个 StorageManager 没有共享：

- 连接超时 / WAL / busy timeout
- schema 迁移登记
- 只读 URI 打开
- 备份与 VACUUM
- 变更日志 / watermark 写入

**不要**把研究库并回 `quotes.db`，也 **不要** 上新 ORM。缺的是一个很窄的 `SqliteStore`（连接、迁移、只读、备份钩子），各域继续自己的表。

#### A3. 调度器变成域流水线注册表（P1）

`ScheduledTasks` 一个类 116 个方法，配置 93 个 job。其中大量是：

```text
读 JobConfig → 调 DataManager.run_xxx → 格式化 Telegram 报告
```

问题不在 APScheduler，而在：

- 没有「任务类型」（日更 / 回填 / 对账 / 治理 / 仅手工）的一等模型
- 同一域用 job 名表达阶段：`shadow` / `catchup` / `reconciliation` / `rebuild` / `full_rebuild`
- 文档仍按 8 个内置任务讲解，运维心智和真实配置脱节

`scheduler/dependencies.py` 的 DAG 是后来补的正确能力，但任务爆炸后，依赖图很难被人读懂。

#### A4. 纵向切片没有回收原语（P1）

OpenSpec / 分阶段交付把每个域做成了可独立验收的闭环。这在当时是对的。副作用是每个域都自带：

- config dataclass
- storage / repository
- provider
- sync service
- scheduler job
- CLI script
- readiness / gate
- 专用 backup 或 audit

公司画像、公告资产、CNInfo 公司行为是三个最明显的「完整迷你平台」。共享层（HTTP、代码规范化、日历端口、SQLite 助手、作业报告）没有被强制复用，所以下一张切片还会再造一套。

#### A5. 生产代码反向依赖校验脚本（P0）

`scripts/dev_validation/` 名义上是一次性探针。生产路径却直接 import 其中的函数：

| 生产模块 | 依赖的脚本 |
|---|---|
| `data_manager.py` | `backfill_broker_risk_control_reports`、`audit_financial_numeric_fact_coverage`、`prepare_sina_ths_local_core_import_manifest` |
| `research/financial_disclosure_incremental_sync.py` | `audit_financial_numeric_fact_coverage` |
| `research/financial_statement_maintenance_repair.py` | `live_audit_sina_ths_local_core`、`validate_sina_ths_local_core_dryrun`、`validate_sse_official_financial_json_batches_live` |
| `scripts/research_financial_l1_full_import.py` 等运维入口 | 同上若干 audit/manifest 模块 |

这是层倒置：应用服务依赖「开发校验脚本」，脚本一改口径，日更和披露增量同步一起变。`dev_validation` 也不能当历史目录归档，因为生产还挂在上面。

**收口目标**：把被生产 import 的函数搬进 `research/`（例如 `research/financial_coverage.py`），脚本改成薄包装。未进入生产 import 的探针才可以标 `manual_only`。

研究库还通过 `attach_quotes_db` 把 `quotes.db` ATTACH 进来做 join。存储隔离因此不是物理断开，备份、锁和 schema 变更会跨库传导。这强化了 A2「不要合并库、但要统一连接策略」的判断。

---

### B. 同一问题多个解决出口

「多个入口」本身可以接受：CLI、API、Telegram、定时任务是运维需要。问题是 **入口后面没有汇到同一条执行链**，或汇了但参数/universe/失败语义不同。

#### B1. 行情缺口检测与修复（P0）

当前至少有：

| 出口 | 位置 | 实际做法 |
|---|---|---|
| CLI `main.py gap` | `QuoteSystem.detect_data_gaps` | 检测 + 报告 |
| API `GET /gaps`、`POST /gaps/fill` | `api/routes.py` → `DataManager` | 后台任务填补 |
| `DataManager.detect_data_gaps` / `fill_data_gaps` | 约 14999、15376 行 | 所谓「正统」实现 |
| 调度 `find_gap_and_repair` | `scheduler/tasks.py` | 周日定时精确修复 |
| 调度 `monthly_data_integrity_check` | 同上 | 月度完整性，再触发修复 |
| 脚本 `scripts/find_gap_and_repair.py` | 独立脚本 | 逐日对比日历修复 |
| 脚本 `scripts/smart_fill_gaps.py` | 独立脚本 | 大段缺口 Phase 1 |
| Telegram `/find_gap_and_repair`、`/smart_fill_gaps` | `handlers.py` | **subprocess 跑脚本**，不调 scheduler |

文档还描述了一个不存在的 `utils/gap_manager/`。

风险：

- Telegram 修缺口和调度修缺口可能用不同 universe、不同停牌/退市过滤
- 「Phase 1 / Phase 2」只存在于脚本和机器人文案，API/CLI 没有同一模型
- 改 `DataManager.fill_data_gaps` 不会自动覆盖脚本路径

**收口目标**：只保留一个 `GapRepairService`。CLI/API/scheduler/Telegram 全部调它。两个脚本改为薄 CLI，禁止 Telegram `create_subprocess_exec`。

#### B2. 日更、历史下载、指定日补数（P0）

| 意图 | 出口 |
|---|---|
| 历史下载 | `main.py download`、API `/data/download/historical`、若干 backfill job |
| 当日更新 | `main.py update`、API `/data/update`、`daily_data_update` / `hk_daily_data_update` / `us_daily_data_update` |
| 指定日补数 | `main.py update --target-date`、Telegram `/backfill`、`/run daily_data_update <date>` |
| A 股历史回补 | `a_share_daily_data_historical_backfill`、`utils/a_share_historical_backfill.py`、`delisted_a_share_quote_backfill` |
| 范围回补 | `daily_data_backfill_range` |

这些最终多数进 `DataManager.update_daily_data*` / `download_historical_data`，相对缺口问题要好。仍有分叉：

- 市场被拆成 A/HK/US 三个 job，参数结构相似但 universe 治理不同（港股强制 HKEX master）
- Telegram `/backfill` 与 CLI `--target-date` 是否走同一 `instrument_types` / 交易所过滤，需要靠读代码确认，文档没有单一合同

**收口目标**：一张「行情写入作业」合同：`market + mode(daily|range|historical|target_date) + universe policy`。三个日更 job 只是该合同的调度绑定。

#### B3. A 股复权因子与公司行为（P0）

`data_sources/` 下仅 CNInfo 相关就有 11 个文件、约 12,311 行。调度侧对应一串 job：

- 观察：`a_share_cninfo_corporate_action_daily_sync`、`a_share_tdx_corporate_action_weekly_full_refresh`、`a_share_cninfo_corporate_action_backfill`
- 特殊公告：`a_share_cninfo_special_action_discovery`
- LLM：`a_share_cninfo_corporate_action_llm_resolution`、`..._llm_incremental`
- 治理：`..._resolution_governance`、`..._resolution_reset`、`a_share_corporate_action_validation`
- 因子重建：`a_share_adjustment_factor_rebuild`、`a_share_cninfo_adjustment_factor_rebuild`
- 权威选择：`a_share_canonical_adjustment_factor_selection` / `promotion` / `storage_maintenance`
- 历史：`a_share_canonical_corporate_action_history_backfill`

这是「多阶段治理」而不是简单重复。真正的框架问题是：

1. 阶段之间的数据流只存在于 job 名和 OpenSpec，没有一个可读的状态机模块
2. LLM 决议有专用 3,567 行文件，公共 `utils/llm` 只被部分调用
3. Telegram `/audit_factors` 又 subprocess 跑 `scripts/audit_tdx_factors.py`

新人无法回答「今天日更到底以哪张因子表为准」。这会直接导致回测口径错误。

**收口目标**：画一张权威流水线（观察 → 决议 → canonical 选择 → 查询引擎），其余 job 标成该流水线的阶段或手工工具，而不是平行能力。

#### B4. 财务同步重叠（P1）

并存 job：

- `financial_summary_shadow_sync`
- `financial_statements_shadow_sync`
- `financial_statements_catchup_sync`
- `financial_statements_reconciliation_sync`
- `financial_l1_full_import`
- `financial_disclosure_incremental_sync`
- `financial_disclosure_reconciliation_sync`

再加上 `scripts/research_financial_statements_backfill.py`、`research_financial_l1_full_import.py` 等。

命名上 `shadow` 曾表示「只写研究库、不影响行情」。现在财务已经是生产域，shadow 语义过期，但 job 名还在。catchup / reconciliation / disclosure 的边界只有读各自模块才能分清。

#### B5. 股东 / 行业 / 估值 / 画像 的「同步族」（P1）

同一模式反复出现：

- 股东：`shadow`（仅手工）+ `incremental` + `reconciliation`
- 行业：`shadow` + `standard_sync` + `rebuild_official` + `gap_fill` + `mapping_refresh`
- 估值：`input_sync` + `input_full_backfill` + `history_rebuild` + `12q_rebuild` + `full_rebuild` + `weekly_reconcile`
- 画像：`structured_sync` + `daily_incremental` + `backfill` + `backfill_control` + `unit_rule_control` + 语义生产

增量 / 对账 / 全量 三分法本身合理。问题是每个域自己发明参数、checkpoint、readiness，没有共享的 `IngestionMode`。

#### B6. 备份出口（P1）

- 生产正统：`scheduler/database_backup.py` 的 `DatabaseBackupService`（配置键 `database_backup_config`）
- 遗留：`database/connection.py` 的 `backup_database()`，`DataManager.backup_data`
- 周维护任务里仍有「备份由 database_backup 单独负责」的运行时警告
- 公告资产另有完整 `AnnouncementAssetBackupService`（这是合理的，对象不是 SQLite 单文件）

风险主要在运维：有人跑 `DataManager.backup_data` 或旧 `backup_config`，以为已经覆盖 `financials.db` / `valuation.db`。

另外，`database_backup_config.databases` 显式列出 quotes / research / financials / valuation / futures / fx，**没有 `interests.db`**。无风险利率序列若只靠 `include_globs: ["data/*.db"]` 之类的兜底，清单和实际覆盖会分叉。

#### B7. 公告获取四层（P1）

这是「可复用而不复用」和「多出口」的交叉点。

| 层 | 位置 | 声称职责 |
|---|---|---|
| 通用获取 | `research/announcements/` | 源中立 query、路由、fallback、附件 |
| 年报资产 | `research/announcement_assets/` 27 文件 | 归档、容量、备份、消费方协调 |
| 交易所/巨潮 provider | `research/providers/official_exchange_announcements.py`、`cninfo_announcements.py` | 实际上游 |
| 公司行为公告 | `data_sources/cninfo_*` | 除权除息决议语料 |
| 画像归档 | `research/business_profile_archive.py`、`business_profile_official_archive_sync.py` | 曾有自己的发现/下载，文档称已迁到通用层 |

`DataManager` 同时装配 `AnnouncementAcquisitionService` 和 `AnnouncementAssetAccess`，再给业务画像、券商风控当消费方。方向对，但旧路径和脚本（`scripts/dev_validation/migrate_*announcement*`）仍在，边界要靠注释维持。`research/annual_report_assets.py` 是目录投影层，不是第二套下载器，但运维面上仍像平行系统。

#### B8. 主数据隐式刷新（P1）

A 股 / 港股 / 指数主数据有独立 job（`a_share_stock_master_sync`、`hkex_instrument_master_sync`、`index_master_governance_sync`），触发面也收敛到 `DataManager.sync_*`。

日更还会走 `_maybe_sync_instrument_master_before_daily_update` 这类带内刷新。结果是：主数据变更可能发生在「看起来只是行情日更」的作业里，失败语义和 Telegram 报告都挂在日更名下。港股日更强制 HKEX master 前置是对的；问题是这条副作用没有出现在 Canonical Path 表上。

---

### C. 可复用而不复用

#### C1. 证券代码 / 交易所规范化（P0）

已发现的独立实现：

- `utils/code_utils.py`：`SZSE↔SZ`、`SSE↔SH` 存储格式转换
- `utils/exchange_utils.py`：地区 ↔ 交易所
- `data_sources/base_source.py` `_generate_instrument_id`：本地 `suffix_map`（SSE→SH 等）
- `research/listed_broker_dealer_scope.py`：六位数字补 `.SZ/.SH`
- `research/announcement_assets/models.py`：只做 `strip().upper()`
- `data_sources/hkex_instrument_master.py`：港股代码
- `data_sources/official_index_source.py`：指数代码
- `research/backtest_data/index_constituent_history_backfill.py`：成分股代码
- `research/business_profile_disclosure_templates.py`：交易所名

API 文档同时出现 `000001.SZSE` 和 `000001.SZ`。测试里两种后缀混用。这不是风格问题：覆盖率、下载、研究查询只要有一处漏转换，就会静默空结果。

**应收口到一个模块**（已有 `code_utils` 可升级，而不是再新建第三个）：输入任意常见写法，输出 canonical `instrument_id` + `exchange` + 存储别名。

#### C2. HTTP 客户端三套（P1）

- 行情源：`aiohttp.ClientSession`（`akshare_source`、`yfinance_source`、`a_share_official_stock_master`）
- 研究 provider：`utils/http_transport.py` + `requests`（这是较新的共享层）
- LLM：`utils/llm/transport.py` 只用 `httpx`

`http_transport` 已经是正确回收。行情源和 LLM 没有迁过去，有其异步/协议原因，但 TLS 额外 CA、超时、代理 patch 仍应走同一配置入口。`proxy_patch_runtime` 与 `http_transport` 的关系目前只有部分源遵守。

#### C3. 限流三套（P1）

- `data_sources/base_source.py`：`RateLimiter`（分/时/日窗口 + 最小间隔）
- `utils/adaptive_throttle.py`：同步自适应 pacing（研究源更常用）
- `utils/llm/rate_limit.py`：provider RPM

另有同名类 `utils/security_utils.py` 的 `RateLimiter`，服务 API 中间件，与数据源限流无关。同名会让人 import 错模块。

研究源正确地没用 `BaseDataSource`（契约不同），但限流政策（来源名、最小间隔、429 冷却）没有统一注册表。每个 provider 自己读一块 config。

#### C4. 股票交易日启发式与库内日历可打架（P0）

股票官方路径是 `quotes.db` 的 `TradingCalendar` + `SourceFactory.get_trading_days` / `is_trading_day`。

并行还存在 `utils/date_utils.py` 的 `DateUtils.is_trading_day`：用 `holidays` 包做周末 + 国家公共假期判断，**不读交易日历表**。调休开市、交易所临时休市会与库内日历不一致。若缺口修复、下载窗口或研究 as-of 误用启发式，会造出假缺口或漏掉真缺口。

期货 / 外汇 / 商品各自有 calendar governance，这在业务上是对的（交易所交易日 ≠ 发布日历 ≠ 观察日）。缺的是接口：`CalendarPort.is_open(market, date)`。测试必须为每个域准备不同 fixture（`open_issues_backlog.md` 的 FUT-CALENDAR-002 就是症状）。

**收口目标**：股票路径禁止用 `DateUtils.is_trading_day` 做写入决策；该函数要么删掉，要么改成对 DB 日历的薄封装并改名。

#### C5. LLM 网关未成为唯一出口（P1）

`utils/llm` 已是完整公共网关（client、schema、orchestration、rate limit）。业务画像语义抽取走了它。

同时仍存在：

- `data_sources/cninfo_corporate_action_llm.py`（3,567 行）
- `data_sources/cninfo_announcement_title_llm.py`（770 行）

`DataManager` 既 `_get_or_create_llm_client()`，又直接 import CNInfo LLM 模块。`research/business_profile_llm.py` 还有独立的 `OpenAICompatibleLlmConfig` / extractor 配置面。公共网关解决「怎么调用模型」，CNInfo 模块还包含「怎么拆公告、怎么落决议表」。后者可以保留，但传输/重试/schema 校验不应再分叉。

#### C6. StorageManager 复制（P1）

见 A2。期货/外汇/商品三个文件每个 9,000+ 行，**存储 + 同步 + 治理 + provider 适配写在一起**。研究域的 `storage.py` 已经过大，但至少还是「纯存储」；这三个文件连这层都没分开。

#### C7. Telegram 脚本旁路（P0）

`TaskManagerHandlers._run_script` 用 `asyncio.create_subprocess_exec` 跑：

- `scripts/smart_fill_gaps.py`
- `scripts/find_gap_and_repair.py`
- `scripts/audit_tdx_factors.py`

这绕过了：

- scheduler 互斥 / DAG
- `db_workload_context("task")`
- DataManager 已初始化的源与连接池
- 与 API 相同的参数校验

同类任务若再通过 `/run find_gap_and_repair` 走调度，同一时刻可能有两条修复在写 `quotes.db`。

#### C8. 日期解析未走公共助手（P1）

`DateUtils.parse_date_string` / `ensure_date` / `normalize_date_range` 已存在。各域仍大量自写 `_normalize_date` / `_parse_date` / `strptime`，例如：

- `research/providers/akshare_valuation_inputs.py`、`cninfo_shareholders.py`、`akshare_business_profile.py`
- `research/financial_disclosure_incremental_sync.py`、`valuation_service.py`
- `data_sources/cninfo_special_action_resolution.py`
- `scripts/backfill_delisted_a_share_quotes.py`

`get_shanghai_time` 复用较好；字符串 → date 是缺口。这和 C1 一样，会造成 as-of / 报告期静默错位。

#### C9. 日志通道未收口（P2）

`utils/logging_manager.py` 把日志分到 `sys.log` / `task.log` / `access.log`。研究模块普遍 `logging.getLogger(__name__)`，脚本则 `basicConfig`。结果是同一作业的进度和错误不一定进运维在看的 `task.log`。

#### C10. 代理 patch 双安装器（P1）

`proxy_patch_bootstrap.py` 与 `utils/proxy_patch_runtime.py` 都定义 `install_akshare_proxy_patch`。bootstrap 有意在 import 早期执行，但运行时第二份实现会让「到底装了哪份、读了哪份 JSON」变得不确定。`http_transport` 也没有强制所有 provider 走 `create_requests_session`。

---

### D. 代码冗余与阶段堆积

#### D1. 业务画像模块爆炸（P1）

46 个 `business_profile_*.py`、约 3.7 万行，覆盖：结构化摄入、官方归档、PDF artifact、目录治理、人工审核、语义抽取、异步生产、rollout gate……

这是按里程碑堆文件，不是按稳定边界拆分。典型并存：

- `business_profile_benchmark.py` / `bulk_benchmark.py` / `pdf_benchmark.py` / `benchmark_probe.py`
- `business_profile_rollout.py` / `production_rollout.py` / `production_operations.py`
- `business_profile_llm.py` / `semantic_*.py` 一组

很多文件是闸门阶段的产物，生产路径实际只走其中几条。没有「现行主链」清单时，每次改动都要在 46 个文件里猜。

#### D2. 公司行为文件按 job 切（P1）

一个治理流水线被切成 11 个模块 + 10 个以上 scheduler 方法。模块边界跟着 OpenSpec 任务走，而不是跟着数据生命周期走。结果是「改除权日解析」可能要动 incremental、pipeline、llm、resolution_governance、factor_governance。

#### D3. `scripts/dev_validation` 72 个文件（P2）

探针、一次迁移、人工决策导入、shadow 提升、容量冻结等全部留在主仓。它们对当时验收有价值，现在会：

- 让人误以为是生产入口
- 复制即将过时的 schema 假设
- 拖慢「该跑哪条命令」的判断

应标成 `manual_only` / 归档目录，而不是继续当常规脚本树。

#### D4. 仓库卫生（P2）

- 根目录 `test_akshare.py`、`test_db.py`、`test_db2.py`、`test_data_api.py`、`test_env.py`、`test_requests_v8.py`（有的是空文件）
- `CLAUDE.md` 为空，规则全在 `AGENTS.md`
- `.agent` / `.claude` / `.codex` / `.gemini` 四套 OpenSpec skill 副本
- 文档中的 GitHub 链接仍是 `your-username/Quote`

---

### E. 文档与心智模型过期（P0）

对框架危害最大的文档问题：

1. `docs/architecture.md`、`README.md`、`docs/development/README.md` 描述的是 2025 年行情下载器
2. 真实系统说明散落在 `implementation_plan.md`（过长）和几十份 `docs/development/*_requirements.md`
3. `docs/README.md` 索引未列入研究引擎、财务、期货、LLM、公告资产
4. 调度文档 `docs/features/scheduler_system.md` 比 architecture 新，但仍不是 93 job 的完整合同

没有一张「现行主链」图，框架问题会以文档为中介自我复制。

---

## 4. 改善原则（必须先遵守）

这些约束来自项目自身的 `AGENTS.md`，避免「治理完善」变成第二次过度工程。

1. **不重写 DataManager**。按域把方法搬出，门面暂时转发。
2. **不合并 SQLite 文件**。隔离是对的；只抽连接/迁移原语。
3. **不强迫研究 provider 继承 `BaseDataSource`**。行情源契约（OHLCV、限流窗口）不适合财务/公告。
4. **不新建平台框架**（provenance、schema registry、通用 ingestion SDK）。只收口已经重复三次以上的原语。
5. **先收口执行链，再抽共享库**。多个出口并到同一服务，比先写 `CoreFramework` 更有业务价值。
6. **现行生产路径冻结后再删旧文件**。业务画像和公告资产尤其不要在生产闸门未稳定时做大挪移。
7. **文档先于重构**。先写清「哪条是主链」，否则重构会选错删除对象。

---

## 5. 分阶段改善方案

### 阶段 0：地图与冻结（约 2～3 人日，不改行为）

交付物：

1. 用本文替换过期架构叙述：更新 `docs/architecture.md` 的层次图、任务数、数据库清单；`docs/README.md` 增加研究域索引
2. 一张 **Canonical Path 表**（建议就放在 architecture 里）：每个业务动作只标一个实现函数，其余标 `alias` / `legacy` / `manual`
3. 约定：**新功能禁止**向 `data_manager.py`、`scheduler/tasks.py`、`research/storage.py`、`api/routes.py` 继续堆大段逻辑；只允许转发到新模块
4. 给 93 个 job 打标签：`prod_daily` / `prod_weekly` / `manual_only` / `legacy_alias`

验收：新人能回答「日更、缺口、复权、财务、年报资产各自的唯一执行入口是什么」。

### 阶段 1：先收口会打库的多出口（P0，约 1 周）

只做三件事，都是写库路径：

**1. 缺口修复单链**

- 抽出 `GapRepairService`（可先从 `DataManager.fill_data_gaps` 搬）
- `scripts/find_gap_and_repair.py`、`smart_fill_gaps.py` 改为调用该服务
- Telegram 删除 `_run_script`，改为 `scheduler.run_job_now` 或直接 await 服务
- CLI `gap`、API `/gaps/fill`、`monthly_data_integrity_check` 复用同一服务
- 文档删除 `utils/gap_manager/`

**2. 行情写入作业合同**

- 明确 `update_daily_data` / `update_daily_data_range` / historical download 的参数合同
- Telegram `/backfill` 与 CLI `--target-date` 共用
- A/HK/US 三个日更 job 只绑定 market，不复制下载循环

**3. 证券代码唯一规范化**

- 扩展现有 `utils/code_utils.py`（不要新建包）
- API、研究查询、公告资产、券商名单、回测成分股、`BaseSource._generate_instrument_id` 全部走它
- 加一组表驱动测试：`000001` / `000001.SZ` / `000001.SZSE` / `000001.XSHE`

**4. 股票交易日禁止启发式写入**

- 缺口修复、下载窗口、日更 universe 只读 `TradingCalendar`
- 清点并替换 `DateUtils.is_trading_day` 的写路径调用

验收：对同一标的同一天，CLI/API/Telegram/调度修复缺口写入的行集合一致；任意入口解析出的 `instrument_id` 一致；调休日不会被启发式判成休市。

### 阶段 2：拆神对象的「搬家式」重构（P0/P1，可按域分批）

每批只搬一个域，DataManager 留转发方法，测试不过不删旧代码。

建议顺序（按耦合和写风险）：

1. **公告资产** — 已有相对完整的 `research/announcement_assets/`，DataManager 前 1,200 行基本是装配层，最适合先变薄
2. **研究只读 API** — `get_research_*` 迁到 `research/query_service.py`（文件已存在，应成为真正入口）
3. **财务/估值/股东同步** — scheduler 直接调 `research/*_sync.py`，不再经 DataManager；同时把生产 import 的 `scripts/dev_validation` 函数搬进 `research/`
4. **行情下载** — DataManager 回归本职

`api/routes.py` 按域拆文件（文档早就这么画了）：`quotes.py`、`research_*.py`、`system.py`。这是机械拆分，行为不变。

`scheduler/tasks.py` 按域拆：`tasks/quotes.py`、`tasks/research_financial.py` 等，或至少把报告格式化从执行里拿出去。

### 阶段 3：共享原语（P1，只抽已重复 ≥3 次的）

| 原语 | 来源 | 做法 |
|---|---|---|
| `SqliteStore` | 四个 StorageManager + announcement repository | 连接、WAL、timeout、只读 URI、executescript 迁移登记 |
| `CalendarPort` | 股票/期货/外汇/商品 | 协议 + 四个适配器，测试可注入 |
| HTTP TLS/代理入口 | `http_transport` + `proxy_patch_runtime` | 行情 aiohttp 与 LLM httpx 只复用配置，不强制同一客户端 |
| 限流注册表 | `RateLimiter` / `AdaptiveThrottle` / LLM | 按 `source_name` 读同一 config 段；API 限流改名，避免与数据源 `RateLimiter` 撞名 |
| 日期解析 | `DateUtils.parse_date_string` | 删除各域 `_normalize_date` 副本 |
| 代理安装 | `proxy_patch_bootstrap` / `proxy_patch_runtime` | 只保留一处 `install_akshare_proxy_patch`，另一处转发 |
| `IngestionMode` | 各域 shadow/incremental/reconcile/full | 枚举 + 报告字段，不写通用引擎 |
| LLM 传输 | `utils/llm` | CNInfo 决议编排保留，调用改走 `LlmClient` |

明确不做：统一 Provider 基类、统一 Backup 框架、跨库事务、消息队列。

### 阶段 4：域内主链整理（P1，等阶段 0 的 Canonical Path）

**复权**：用状态机模块表达观察 → LLM/人工决议 → canonical 选择 → `AdjustmentEngine` 查询。调度 job 变成状态机的 trigger，而不是平行故事。

**财务**：重命名或标注过期的 `*_shadow_sync`；文档写清 summary vs statements vs disclosure 的数据对象。

**业务画像**：单独列「生产主链」5～8 个模块，其余标 `legacy/benchmark/gate`。不在本阶段合并文件。

**公告**：消费方只允许经 `AnnouncementAcquisitionService` + `AnnouncementAssetAccess`。`scripts/dev_validation/migrate_announcement_*` 移出默认可执行路径。

### 阶段 5：卫生与文档（P2，可穿插）

- 根目录 `test_*.py` 删除或搬进 `scripts/dev_validation/legacy/`
- `dev_validation` 先把被生产 import 的模块搬出，其余按「仍用于生产闸门 / 历史一次迁移」分组
- 缩短 `implementation_plan.md`：结论进 architecture，流水账进 CHANGELOG 或 archive
- 填 `CLAUDE.md` 或删除并指向 `AGENTS.md`，避免空文件误导
- 四套 OpenSpec skill 保留一套源，其余做引用（若各工具链必须本地副本，加一句「以 `.codex/skills` 或仓库 `.claude/skills` 为准」）

---

## 6. 建议的优先级排期

若只能做一部分，按投资回报：

| 顺序 | 项 | 为什么先做 |
|---|---|---|
| 1 | 阶段 0 Canonical Path + 更新 architecture | 成本低，阻止继续加出口 |
| 2 | B1 缺口单链 + C7 去掉 Telegram subprocess | 直接消除双写风险 |
| 3 | C1 代码规范化 + C4 股票交易日只读库 | 静默空查询和假缺口 |
| 4 | A5 把生产依赖的 validation 函数搬进 research | 解除脚本改口径污染日更 |
| 5 | 冻结 DataManager/routes/tasks 膨胀 | 不搬代码也能改善趋势 |
| 6 | 研究只读查询迁出 DataManager | API 是高频修改面 |
| 7 | SqliteStore 小原语 | 降低期货/外汇/商品下一轮复制 |
| 8 | 复权流水线状态机文档+模块 | 口径风险高，改动面大，放在单链稳定之后 |
| 9 | 业务画像文件合并 | 等生产闸门稳定，不要和进行中的公告资产改动缠在一起 |

当前工作区已有一批 **未提交的公告资产改动**。阶段 4 的公告/画像整理不应与那批改动缠在一起。

---

## 7. 明确不在本方案内的事

- 不把系统拆成微服务、不上消息队列
- 不把 `research.db` 等并入 `quotes.db`
- 不为了「架构完整」上 provenance / schema registry
- 不在一次变更里重写 `data_manager.py`
- 不处理 `open_issues_backlog.md` 已列的数据缺口（港股上市日、ST 历史、指数成分、财务 vintage 等）
- 不把测试失败（如期货 calendar fixture）当成框架问题单独扩 scope；那是契约测试欠账，应走已建议的独立 change

---

## 8. 与现有文档的关系

| 文档 | 关系 |
|---|---|
| `docs/development/open_issues_backlog.md` | 数据能力缺口；本方案不重复 |
| `implementation_plan.md` | 研究引擎需求与演进史；本方案指出它过长，应降级为史 |
| `docs/architecture.md` | 应被阶段 0 更新；当前不能当地图用 |
| `docs/features/scheduler_system.md` | 相对较新，可作 job 说明的底稿，但需补全 93 job 分类 |
| `AGENTS.md` | 改善时必须遵守的反过度工程约束 |

---

## 9. 附录：建议的 Canonical Path 初稿

> 阶段 0 应把下表核对进代码并写进 architecture。此处是排查时的判断，不是已落地的接口。

| 业务动作 | 建议唯一实现 | 允许的触发器 | 应降级为转发/删除 |
|---|---|---|---|
| A 股当日行情更新 | `DataManager.update_daily_data`（直至拆出 QuoteSyncService） | scheduler `daily_data_update`、CLI `update`、API `/data/update`、Telegram `/run` | 复制下载循环的其它方法 |
| 指定日补数 | 同上，`target_date` 参数 | CLI `--target-date`、Telegram `/backfill` | 第二套 backfill 实现 |
| 缺口修复 | 新建 `GapRepairService` | scheduler `find_gap_and_repair`、API `/gaps/fill`、CLI `gap --fill`、Telegram 调 job | `smart_fill_gaps.py` 与 `find_gap_and_repair.py` 内联逻辑；Telegram subprocess |
| 交易日历（股票） | `SourceFactory.get_trading_days` | scheduler `trading_calendar_update`、API `/calendar/*` | 各处手写节假日 |
| 复权查询 | `AdjustmentEngine` + 缓存 | API `adjust=` | 源内现场复权 |
| 复权权威写入 | canonical selection/promotion | 对应三个 job | 把 TDX/CNInfo rebuild 当权威 |
| 财务事实读取 | `research.query_service` / storage 读 API | HTTP `/research/financial*` | 路由里直接拼 SQL |
| 年报资产日更 | `research.announcement_assets.daily` | scheduler `annual_report_asset_daily_update` | DataManager 内重复编排 |
| 公告发现/下载 | `AnnouncementAcquisitionService` | 资产日更、画像、股东增量 | 域内自建 CNInfo HTTP |
| LLM 调用 | `utils.llm.LlmClient` | 画像语义、CNInfo 决议 | 模块内直接 httpx/openai |
| 数据库备份 | `DatabaseBackupService` | scheduler `database_backup` | `connection.backup_database`、`DataManager.backup_data` |
| 证券代码 | `utils.code_utils`（升级后） | 全局 | 各域 `normalize_instrument_id` |

---

*本文是框架诊断，不是实施变更单。实施时应按阶段单独立项，每阶段保持可回滚、行为兼容，并避开正在进行的公告资产未提交改动。*
