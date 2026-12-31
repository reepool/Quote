# Quote 系统架构重构需求总纲

> **文档状态**：`current` / **唯一权威重构需求纲领**（v1.2 全仓同步修订版）
>
> **编制与修订日期**：2026-12-30（代码基线：`master` 提交 `b9365521`）
>
> **适用对象**：项目负责人、人工开发者及所有参与 Quote 仓库开发的 AI 代理
>
> **权威效力与替代关系**：
> - 自本文发布之日起，本文取代历史文档 [`framework_refactoring_program.md`](framework_refactoring_program.md)（2026-08-18）及 [`framework_audit_and_improvement_plan.md`](framework_audit_and_improvement_plan.md)（2026-08-17），成为后续 Quote 系统架构重构的**唯一权威需求总纲**。
> - 历史文档保留于仓库作为背景参考与历史基线，不追溯改写，不再作为新立项或验收依据。
> - 本文与长期治理规则 [`project_development_governance.md`](project_development_governance.md) 协同生效；所有后续系统重构类 OpenSpec change 必须绑定本文需求编号（`ARCH-01` ～ `ARCH-28`，已发布编号采用追加制永不重排），并遵循本文定义的生产不变量、实施方法、动态台账与验收标准。

---

## 1. 背景与现状基线（2026-12-30 `HEAD=b9365521` 实测）

Quote 已从早期单库行情下载脚本演进为覆盖 **A 股 / 港股 / 美股行情、证券主数据、权威交易日历、公司行为与复权治理、财务 PIT、估值与 DCF、行业分类、股东、公告与年报资产、全 A 股 LLM 公司画像、商品期货、外汇、特殊商品** 的本地优先量化投研数据平台。

截至 `2026-12-30`（`HEAD=b9365521`），系统刚完成一轮密集清理与基线加固：
- **已归档收口（2026-12-28 ～ 12-30 累计归档 94 项，历史总归档 286 项）**：包括 W1 文档整理（已删 210 KB `implementation_plan.md`）、`isolate-long-tasks-from-api-event-loop`、`accelerate-financial-readiness-queries`、`cut-financial-reconciliation-read-amplification`、`retire-legacy-business-profile-architecture`（`ARCH-17` 双代退场，净减近 10 万行生产代码）、`define-equity-trading-calendar-status`（`ARCH-08` 三态交易日历核心 + `HKEXOfficialCalendarSource`）及 `backfill-core-index-constituent-history`；
- **历史框架草案已清空、新总纲 12 项 OpenSpec 已就绪**：2026 年 8 月基于旧纲要生成且长期为 `0%` 实施的 8 个 W2–W9 OpenSpec 草案已于 `b9365521` 直接删除；基于本文 v1.2 分解覆盖 `ARCH-01` ～ `ARCH-28` 的 **12 个分阶段 OpenSpec change**（Stage 0A～Stage 4B）已全部立项就绪（见 §9.1）；
- **下一步关键矛盾**：虽然旧公司画像退场使全仓纯生产代码骤降 **24.9%**，但五大传统受控巨石主体仍未拆解，且 `database/operations.py` 在 12/29–12/30 两天合法业务迭代中净增 **+441 行并突破 10,000 行大关**；同时公司画像 Phase 2 年度滚动更新需求（[`company_profile_annual_update_requirements.md`](company_profile_annual_update_requirements.md)）已定稿即将进入开发，**急需先落地 Stage 0（CI 适应度门禁 + 冷启动优化）作为后续演进的防退化地基**。

### 1.1 代码库体量实测基线（2026-08 vs 2026-12-30 `HEAD=b9365521`）

| 维度 / 核心对象 | 2026-08 基线 | 2026-12-30 `HEAD` 实测 | 净变化 | 关键结构事实 |
|---|---:|---:|---:|---|
| 纯生产 Python（不含 `tests/` 与 `scripts/`） | ~330,000 行（旧口径含脚本） | **293 文件 / 296,939 行**（含 `scripts/` 329,543 行） | 经 `ARCH-17` 净减 ~9.8 万行 | `research/` 171 文件 / 156,416 行；`tests/` 399 文件 / 192,840 行 |
| `data_manager.py` | 38,439 行 / 433 方法 | **38,776 行 / 432 方法** | 较 12/28 **-1,080 行**（较 08 月仍 +337） | 70 方法 >100 行；公司行为/复权占类体 **48.9%**（18,896 行），研究占 19.3%，行情/主数据/缺口占 16.8% |
| `research/storage.py` | 14,190 行 / 247 方法 | **15,300 行 / 232 方法** | **+1,110 行** | 36 方法 >100 行；`_create_tables` 单方法 2,131 行，`_migrate_tables` 375 行，且会向 4 个独立库混建非所属空表 |
| `scheduler/tasks.py` | 13,414 行 / 111 方法 | **14,136 行 / 108 方法** | 较 12/28 **-667 行**（较 08 月仍 +722） | 另有 64 个模块级函数；`05_scheduler.json` 含 87 job（启用 64 / 自动运行 30 / 手工 38） |
| `database/operations.py` | 9,716 行 / 158 方法 | **10,239 行 / 167 方法** | **+523 行（12/29–30 新增 +441，破万行！）** | 28 方法 >100 行，单类承担 `quotes.db` 全部主数据、三态日历、行情、官方参考价复权与公司行为 CRUD |
| `api/routes.py` + `api/models.py` | 4,827 行（路由） | **5,061 行路由 + 2,970 行模型** | **+234 行（路由）** | 虽已拆出公告资产与公司画像两个独立路由文件，主路由仍集中 150 个函数，且 15 个 `@router.post` 写/审核/触发端点零认证（另含 1 个空壳桩 `POST /data/validate`） |
| 公司画像域（`ARCH-17` 退场后） | 46 文件 / 37,260 行 | **28 文件 / 25,491 行**（`business_profile_*` 已归零） | 较 12/28 **-76 文件 / -102,120 行** | 占纯生产包降至 8.6%；但保留文件中仍有 6 个超 1,500 行，以新抽离的 `work_infra.py`（3,170 行）、`workpaper_review.py`（2,724）、`reads.py`（2,679）为首 |
| 其余超 4,000 行保留型巨石单文件 | 局部存在 | **6 个超 4,000 行文件** | 持续膨胀 | `special_commodity_market_data.py`（10,969）、`futures_market_data.py`（10,098）、`announcement_assets/repository.py`（5,329 / 118 方法）、`official_futures.py`（4,499）、`professional_dcf.py`（4,142）、`fx_market_data.py`（4,011）；另有次级观察热点 `cninfo_corporate_action_llm.py`（3,699）、`work_infra.py`（3,170）、`source_factory.py`（2,652） |
| Telegram 交互与运维入口 | — | **`utils/task_manager/handlers.py` 3,798 行** | — | 单类 72 方法（11 个 >100 行），且仍含 3 处 `create_subprocess_exec` 脚本旁路 |
| 仓库与流程积压 | 89 未归档 | **0 个历史积压 OpenSpec（新总纲 12 项就绪）+ 5 个 `.worktrees/`** | 12/28–30 归档 94 项（总归档 286 项） | 仍余根目录 6 个现场 `test_*.py`、空 `CLAUDE.md`、50 个 `scripts/dev_validation` 脚本、`.github/workflows/test.yml` 触发分支仍指向旧 `main/develop` 而非 `master` |

### 1.2 透过表象看到的五大深层结构根因

现有架构痛点集中源于以下五个共同母因：

1. **隐式全局单例（Service Locator）泛滥与组合根（Composition Root）缺失**：  
   模块顶层直接实例化 `config_manager`、`db_manager`、`database_operations`（`auto_initialize=True`）、`data_manager`、`scheduled_tasks`、`task_scheduler`，全仓各处直接 `from data_manager import data_manager`。这同时导致：① import 期不可控副作用与极慢冷启动；② 模块边界被彻底击穿；③ 单元测试必须 mock 半个系统；④ `DataManager` 被迫成为全局依赖垃圾桶；⑤ CLI 与 API 进程退出关闭链不对称。
2. **数据读面（Query Plane）与数据生产面（Ingestion/Control Plane）混装**：  
   Quote 既承担低延迟只读研究/回测 API，又承担重 I/O、多外部源、长耗时的定时同步与重建任务。两面共用同一套 `DataManager.initialize()` 启动路径、部分共享事件循环、单进程部署且在 HTTP 请求热路径做建表检查，造成“只读 API 启动也要串行初始化 11 个行情/日历源实例（其中 6 个直接联网探活/登录）并执行主数据写库”“长对账任务阻塞 API/Bot”等结构性冲突。
3. **纵向业务切片持续演进，但核心巨石尚未拆解、保留新文件偏重**：  
   `ARCH-17` 虽已清理近 10 万行历史双代遗留，但五大传统受控文件与 6 个保留型超 4,000 行垂直域单文件尚未动工，新抽离的 `work_infra.py`（3,170 行）与长期演进的 `source_factory.py`（2,652 行）也需及时拆窄，否则下一阶段业务（如公司画像 Phase 2）会沿大文件继续堆积。
4. **策略/配置与控制流混写，导致硬编码与特例补丁蔓延**：  
   全仓仍存在 72 处硬编码交易所列表 `['SSE', 'SZSE', ...]`、30+ 处硬编码 `data/*.db`、5 处违例 `/tmp` 路径、18 处生产代码级股票代码字面量（基准映射/探活/个股特判）、28 个命名不统一的环境变量、86 次 `.get_nested(` 与 460 次 `config.get(` 非类型化配置读取；同时存在 `company_profile_only=True`、`"annual-report" in path` 特例异常/鉴权、`scheduler.py` 业务退役特判等控制流补丁。
5. **治理停留在纸面软约束，缺少自动化适应度门禁（Fitness Functions）**：  
   缺少 CI 反向依赖拦截、核心文件行数棘轮、冷启动预算检测与绿灯测试基线（且 CI workflow 仍监听旧分支 `main/develop`），导致仅 12/29–12/30 两天内 `database/operations.py` 即无例外登记净增 +441 行并破万行。

---

## 2. 必须保留的存量成熟资产与重构边界

**重构不是推倒重来，而是面向长期演进的结构收口与能力提纯。** 以下存量设计已经过生产验证，属于 Quote 的核心工程优势，**重构过程中必须完整保留并持续强化**：

### 2.1 十一项必须保留的成熟架构优势

| 序号 | 成熟资产 | 现状位置与价值 | 重构中的保护要求 |
|---|---|---|---|
| 1 | **按数据域物理隔离的多 SQLite + WAL 存储布局** | `quotes.db`、`research.db`、`financials.db`、`valuation.db`、`interests.db`、`futures.db`、`fx.db` 独立隔离，写锁互不干扰、单库故障隔离、备份粒度清晰 | **绝不合并数据库**，不改变数据库文件路径、canonical 表结构与核心业务主键 |
| 2 | **API / Task 双异步连接池与 NullPool Worker-Safe 设计** | `database/connection.py` 隔离 `api_async_engine`（连接池）与 `task_async_engine`（`nullpool`，每次 checkout 绑定使用方事件循环），防止任务占满 API 连接 | 完整保留双 workload 语义与 `db_workload_context` 隔离边界 |
| 3 | **长任务 Worker 事件循环隔离与协作取消机制（FR-18）** | `utils/worker_context.py` + `scheduler/scheduler.py` 实现独立线程事件循环、Telethon 主循环 marshalling、`/stop`、心跳与 `yield_checkpoint` | 保留并扩大覆盖面，补齐剩余 26 个自动重任务放量与 API 5 处长任务收敛 |
| 4 | **配置驱动的调度器与任务依赖 DAG** | `config/05_scheduler.json` + `scheduler/dependencies.py` 支持声明式定时、手动任务、`max_instances`、上下游依赖执行与 Telegram 运维管理 | 保留 APScheduler、所有现有活跃 `job_id`、调度时间、DAG 依赖及启用状态集合 |
| 5 | **统一公共 LLM 双池路由网关** | `utils/llm/` 具备双池路由、加权分发、自适应拥塞控制、RPM 配额与预算上限管控 | 保持唯一公共 LLM 调用出口地位，禁止任何模块绕过网关直连模型 HTTP |
| 6 | **共享 HTTP/TLS 传输层与自适应源退避** | `utils/http_transport.py`（源级 CA/TLS 校验、重试）与 `utils/adaptive_throttle.py`（429/限流自适应冷却） | 保留并推广为统一配置入口，不强行合并异步 `aiohttp` / 同步 `requests` / LLM `httpx` |
| 7 | **严谨的金融时间语义与权威治理体系** | 财务 PIT 可得日、`utils/equity_trading_calendar.py` 三态股票交易日历与准入拦截 + `HKEXOfficialCalendarSource`、`AdjustmentEngine` + Canonical 三源复权与官方参考价/股东收益回测模式（`13e0d6bb`/`13e1d833`）、多数据源主备路由与降级容错、港股/A 股/期货官方主数据治理 | **最高优先级不变量**：重构不得改变复权（含官方参考价与股东收益口径）、交易日三态准入、可得日、退市生命周期与回测时点语义 |
| 8 | **Phase 1 公司画像 LLM-led 主链与衍生只读索引范式** | 5,275/5,275 全覆盖 V3 JSON 作为唯一事实源，`company_profile_read_index.sqlite3`（WAL）作为毫秒级可重建只读索引，子进程 GPU OCR 隔离 | 完整保留 5,275 家成果与“事实源 + 可重建衍生索引”模式，并作为 Phase 2 年度更新及全站存储演进基石 |
| 9 | **已收敛的统一公告获取与共享年报资产服务** | `research/announcements/` + 已瘦身的 `research/announcement_assets/`（含独立路由 `api/announcement_asset_routes.py`） | 保持单一公告获取与共享年报资产 owner，不再新增平行公告下载器 |
| 10 | **统一在线 SQLite 备份与 OpenSpec 契约文化** | `scheduler/database_backup.py`（限速分片在线备份 + 完整性校验 + 留存轮转）及完善的单元/契约测试积累 | 保留统一在线备份引擎（补全 `interests.db` 显式清单），清理旧单库备份遗留方法 |
| 11 | **共享 PDF 原生 Worker 隔离引擎（12/29 新沉淀）** | `research/document_processing/pdf/native_worker.py` + `core.py` 已推广至公司行为、港股主数据、年报资产、券商风控与公司画像 5 条业务线，实现原生进程生命周期绑定与不完整抽取拦截 | 保持唯一原生 PDF 解析隔离底座，并在 `ARCH-26` 中与 `nodriver_session.py` 协同收口为统一原生运行时监管原语 |

### 2.2 明确的非目标（防过度工程红线）

- **不拆分微服务**，不引入消息队列（Kafka/RabbitMQ）、分布式注册中心或独立网关服务；继续保持单机本地优先的**清晰模块化单体**（支持按部署需要将只读 API 与定时调度拆为同仓双进程独立运行）；
- **不合并现有 SQLite 数据库**，不强行将研究域同步 `sqlite3` 改写为全仓 ORM；
- **不强行统一不同协议与并发模型的客户端**（`aiohttp` / `requests` / `httpx` 按场景共存，只统一配置与治理语义）；
- **不建设空泛的“通用平台框架”**（如全局血缘平台、通用 Ingestion SDK、Schema Registry、全平台数据质量评分系统）；任何共享抽象必须满足“**至少 2 个当前真实生产调用方语义一致且抽取后可删除真实重复代码**”；
- **不无故破坏既有对外功能、只读消费契约与投资研究语义**；所有既有对外 API 读端点、CLI 命令、Telegram 命令和定时任务行为默认保持向后兼容；涉及安全加固（写接口认证）或弃用空壳端点的调整，一律通过可配置灰度开关与过渡公告期平滑落地，不做突发性破坏变更；
- **不以行数达标为目的进行机械拆文件**，禁止制造大量只有一两个薄函数的无内聚碎片文件；行数指标作为 Review 触发线与 CI 棘轮门槛，确属高内聚稳定边界的模块可经 §9.2 登记例外。

---

## 3. 目标架构蓝图与 12 项系统质量硬标准

### 3.1 目标架构形态：五层模块化单体 + 显式组合根 + 读写面分离

```text
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 1: 外部适配层 (External Adapters — 薄外壳，只做参数/鉴权/展示)     │
│  CLI (main.py) | FastAPI (api/routes/*) | Scheduler (scheduler/tasks/*) │
│  Telegram (utils/task_manager/*)       | Operator Scripts (scripts/*)   │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │ 经由显式 Composition Root 装配注入
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 2: 运行时装配根 (Runtime / Composition Root — 按需最小初始化)      │
│  ApiRuntime (纯只读, 零联网) | SchedulerRuntime | CliRuntime | Worker   │
└───────────────────┬───────────────────────────────┬─────────────────────┘
                    │ (只读数据面 Query Plane)       │ (受控写入面 Command Plane)
                    ▼                               ▼
┌─────────────────────────────────────┐ ┌─────────────────────────────────┐
│  Layer 3A: 只读查询服务              │ │  Layer 3B: 应用命令与领域服务    │
│  QueryService / ReadService         │ │  CommandService / StateMachine  │
│  • 严格本地只读 (SQLite mode=ro)     │ │  • 唯一写入 owner、幂等、事务边界 │
│  • 无隐式联网、无写库、无启动 DDL    │ │  • 显式阶段流与结构化结果报告    │
└───────────────────┬─────────────────┘ └───────────┬─────────────────────┘
                    │                               │
                    ▼                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 4: 数据访问与上游协议层 (Repositories & Provider Ports)            │
│  Quote Repos (quotes.db) | Research Repos (按库/表分域) | Backtest Repos │
│  Market Providers (data_sources/) | Research Providers (research/prov.) │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  Layer 5: 共享基础原语层 (Shared Primitives — 独立可调用、无业务寄生)     │
│  TypedConfig | InstrumentKey | TradingCalendarPort | SqliteStoreHelper  │
│  HttpTlsConfig | AdaptiveThrottle | LlmGateway | PdfNativeWorker | Log  │
│  NativeRuntimeSupervisor | WorkerContext & yield_checkpoint | Projector │
└─────────────────────────────────────────────────────────────────────────┘
```

**强制依赖方向规则**：
- 依赖严格自上而下：`Adapters → Runtime → Application/Domain Services → Repositories/Providers → Shared Primitives`；
- 领域层与仓储层**严禁**反向依赖 `api/`、`scheduler/`、`utils/task_manager/`、`main.py` 或全局 `data_manager`；
- 所有生产代码**严禁**反向依赖 `scripts/`、`tests/` 或 `openspec/`；
- `Shared Primitives`（第 5 层）保持零业务域反向依赖，可被内部业务、独立脚本、测试和后续模块直接调用。

### 3.2 标准化业务域子包骨架（供现有拆解与未来扩展复用）

所有中大型业务域（行情维护、主数据治理、公司行为与复权、财务、估值/DCF、行业、股东、公告资产、公司画像、期货、外汇、特殊商品）统一遵循以下清晰、可预测的目录角色边界（按需裁剪，不强制创建空文件）：

```text
<domain_package>/
  ├── models.py          # 领域值对象、输入 Command、结构化 ExecutionResult 与状态枚举
  ├── policies.py        # 市场/制度/业务规则策略（数据与配置驱动，替代硬编码 if/else）
  ├── repository.py      # 所属库/表的纯 SQL/ORM 持久化与独立 schema/migration owner
  ├── providers/         # 上游数据源协议与原始字段解析（source-specific，不拥有写库权）
  ├── read_service.py    # 本地只读查询与输出投影（供 API/研究/回测复用，无联网写库）
  ├── service.py         # 权威应用命令服务（唯一写入 owner、编排、幂等、水位更新）
  └── state_machine.py   # （仅多阶段域需要，如公司行为、公司画像 Phase 2）显式状态流转定义
```

### 3.3 重构后系统的 12 项质量硬标准

以下 12 项标准覆盖整体性、完整性、复用性、可扩展性、轻量化、可配置性、易读性、易操作性、去硬编码、去特殊处理、去多余路径及性能/安全/鲁棒性/资源效率，全部转化为可验证约束：

| # | 质量维度 | 核心架构要求 | 明确禁止的反模式 | 量化/可验证验收标准 |
|---|---|---|---|---|
| 1 | **整体性** | 五层单向依赖、显式组合根装配、统一进程启停生命周期、模块边界严格按业务能力与数据所有权划分 | 生产代码 import `scripts/`；域服务 import 全局 `data_manager`；循环依赖靠函数内临时 import 掩盖；CLI 与 API 关闭链不对称 | 架构依赖测试（CI）100% 通过；0 处生产→脚本反向依赖 |
| 2 | **完整性** | 全业务域、全数据生命周期（采集→校验→幂等写→水位日志→只读读→备份恢复→容量清理）纳入统一架构视图，明确“权威事实源 / 可重建衍生索引 / 可清理临时态”三层归属 | 存在未登记的第二查询链（如请求内裸建 Store）、未实现空壳接口（`POST /data/validate`）或漏进备份清单的生产库（`interests.db`） | 全域 100% 生产表、API 端点、调度 job、备份对象与磁盘目录在清单和代码中一一对应 |
| 3 | **通用模块可调用性** | 共享原语层（配置、证券标识、交易日历端口、SQLite 助手、HTTP/TLS 配置、LLM 网关、PDF 原生 Worker/OCR 资产提取、外部原生进程监管、协作取消与报告投影）独立封装、窄接口、无全局门面寄生 | 调用单个共享能力（如代码规范化、PDF 解析、LLM 调用）时隐式拉起 `DataManager` 或初始化无关数据库 | 任意共享原语可独立 import 并零副作用运行；单测无需构造 `DataManager` |
| 4 | **后续功能易于扩展性** | 遵循开闭原则：新增数据源只需实现 Provider 并注册配置；新增业务域/API/调度任务只需新增域子包与注册表条目（如支撑公司画像 Phase 2 年度更新与行业增强） | 新增一个业务能力必须修改 `data_manager.py` / `api/routes.py` / `scheduler/tasks.py` 主干代码 | 新增典型域或数据源对既有核心控制文件修改行数为 0（注册表声明除外） |
| 5 | **代码文件轻量化** | 生产 Python 文件职责单一、体量可控；巨石按业务与角色内聚拆分，同步反对机械碎片化 | 放任 5,000～40,000 行巨石继续增长，或拆成大量仅一两个函数的碎片文件 | Review 触发与 CI 棘轮线：新生产模块目标 **≤800 行**、警戒 **1,200 行**、硬线 **1,500 行**（超线须经 §9.2 登记例外）；单类 **≤30 方法**；单函数 **≤80 行**；存量大文件以 `b9365521` 为新基线只减不增 |
| 6 | **变量可配置性** | 所有环境差异、路径、超时、重试、并发度、批大小、缓存上限、限流阈值、功能开关纳入强类型配置 Schema；统一 `QUOTE_*` 环境变量覆盖；启动 Fail-Fast 校验；消除死配置 | 业务代码散落 86 次 `.get_nested(` 与 460 次 `config.get(`；重复镜像配置靠运行期告警；生产日志残留已删模块悬空 `DEBUG` 与失效监控配置 | 全部配置由强类型模型承载；启动前一键校验合法性；密钥 100% 经 `.env`/环境变量注入；无悬空死配置 |
| 7 | **杜绝硬编码** | 消灭代码内硬编码路径（含 `/tmp` 与 `data/*.db`）、交易所默认列表、探测股票代码、固定 URL/超时/批大小与魔术字符串 | 在函数默认参数写死 `['SSE', 'SZSE', 'BSE']`、写死 `/tmp/py-yfinance`、在通用业务模块写死个股代码特判 | 静态扫描生产代码 `/tmp` 硬编码为 **0**；非文档/非测试路径生产个股特判硬编码为 **0**；数据库路径 100% 来自配置 |
| 8 | **杜绝特殊处理** | 通用控制流（启动、路由异常、中间件鉴权、调度加载）保持领域无关；不同市场/资产/业务的真实制度差异通过 **Policy / Registry / 配置声明** 表达 | `main.py` 写死 `company_profile_only=True`；`api/app.py` 用 `"annual-report" in path` 截获异常；`scheduler.py` 硬编码导入特定业务退役名单 | 启动、调度、API 骨架零特定业务名字符串特判；新老业务遵循同一注册/错误/鉴权协议 |
| 9 | **杜绝多路径冗余** | **单一权威执行链 + 唯一写入 owner**；明确区分并保护**正当冗余**（多源主备容错与降级、LLM 多池路由、多份在线备份）与清除**有害冗余**（同一业务动作多套互不等价的实现） | 缺口修复在脚本/DataManager/Scheduler 各写一套；Telegram subprocess 绕过调度；日更隐式刷主数据 | 同一业务动作从 CLI/API/Scheduler/Telegram 触发全部汇聚至同一应用服务，产出等价写入与报告 |
| 10 | **易读性** | 模块命名准确反映现行职责；多阶段复杂流程有显式状态机模块；清除所有零引用死代码、历史实验文件与过期注释 | 生产域任务仍叫 `*_shadow_sync`；两个无关类同名 `RateLimiter`；阶段状态散落在十余个 job 名中 | 无已确认零引用僵尸模块；核心多阶段域（公司行为/财务/画像）均有单一可读状态流入口 |
| 11 | **易操作性与可观测性** | 多入口参数一致且支持 `dry_run`；统一结构化 `ExecutionResult` 与兼容清晰的 API 错误信封；全链路贯通 `request_id`/`run_id` 日志；提供真实 `liveness`/`readiness` 探针 | `/health` 永远静态返回 `"healthy"`；3 套错误响应信封与漂移版本号（`1.2.0` vs `1.0.0`）；任务卡死无心跳或无法 `/stop` | 全任务支持统一状态查询、进度心跳与可预期停止；API 探针真实反映库可读与服务就绪 |
| 12 | **性能、安全、鲁棒性与资源高效** | **性能**：毫秒级 CLI、秒级只读 API 启动、热路径零 DDL；**资源**：进程内缓存有界 LRU/TTL、依赖按角色分层、外部 Chrome/Xvfb/OCR 并发受控与磁盘容量治理；**安全与鲁棒**：统一声明式认证/Scope 鉴权（含写接口灰度加固）、收紧 CORS、Fail-Closed 日历、明确单/多进程边界、优雅停机零半写 | 启动串行初始化 11 源（6 源联网）且跑 2 次 `initialize()`；HTTP 请求调 `store.initialize()`；15 个 POST 写/触发接口零认证；无界内存缓存；Chrome/Xvfb 僵尸泄漏；裸 `except:` | `main.py --help` **<0.5s**；纯 API 冷启动 **<2s**（零外网依赖）；长任务期间 API 读接口 **P95 <500ms**；无界缓存为 **0**；裸 `except:` 为 **0** |

---

## 4. 全量架构重构需求清单（`ARCH-01` ～ `ARCH-28`）

本清单整合原 `FR-01`～`FR-18` 的有效需求，补齐冷启动、主数据与同步族边界、公司画像退场收口与 Phase 2 护栏、万行垂直域拆分、配置/去硬编码/去特殊处理、外部原生运行时、部署多进程边界、API 契约一致性、依赖与磁盘治理及自动化门禁等深层需求。

### 主题 A：冷启动性能与运行时装配

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-01** | 新增 | `main.py` 顶层导入全仓（API+调度+Telegram+DataManager）；`database/operations.py` import 即 `auto_initialize=True` 建引擎跑 DDL；`source_factory.py`（2,652 行）顶层导入全部 11 个数据源及其重型库（`akshare`/`yfinance`/`baostock`/`pytdx`/`pandas`）。 | 彻底消除模块 import 期 I/O、建库、建连与重型三方库级联副作用；各入口只导入自身所需子系统。 | 1. 移除 `database/operations.py`、`data_manager.py`、`scheduler/tasks.py`、`scheduler/scheduler.py` 模块级自动初始化；<br>2. `main.py` 按子命令延迟导入（`api` 不拉 `scheduler`/`telethon`，`scheduler` 不拉 `fastapi`）；<br>3. `DataSourceFactory` 按源名映射延迟导入具体源类。 |
| **ARCH-02** | 新增 | `main.py api` 与 `main.py full` 先执行 `data_manager.initialize()`，uvicorn 进入 `api/app.py` `lifespan()` 后**重复执行第二次**；`DataManager.initialize()` 无幂等保护，导致 4 个研究库及期货/外汇/商品存储全量重建并二次写入；且 `main.py` 退出 `finally` 未统一调用 `data_manager.close()`，与 `api/app.py` 关闭链不对称。 | 建立显式 **Runtime / Composition Root**，区分 `ApiRuntime`（纯只读）、`SchedulerRuntime`、`CliRuntime`、`WorkerRuntime` 四类最小装配视图；所有初始化严格幂等且提供对称统一的优雅关闭契约。 | 1. 引入轻量 `runtime/bootstrap.py` 统一管理启停生命周期与依赖注入，取代隐式全局单例；<br>2. 为过渡期 `DataManager.initialize()` 立刻加幂等锁与模式参数（`readonly_api` vs `full_sync`），消除双初始化；<br>3. `main.py` 与 `api/app.py` 共享同一 `Runtime.close()` 关闭链，确保 DB 引擎、数据源、LLM 协调器与 Telegram 连接一致释放。 |
| **ARCH-03** | 新增 | `DataSourceFactory.initialize()` 启动期串行初始化 **11 个**启用的 `source × region` 实例，其中 **6 个在启动期直接发起实时联网探活或登录**（`pytdx_a_stock` IP 探测最长 8s + 拉日线、`pytdxdata_a_stock` 启动池 + 探针、`baostock_a_stock` 同步登录最长 30s、`akshare_a_stock` 与 `akshare_hk_stock` 重复探活两次、`yfinance_hk_stock` 直连 5s + 网关 10s 探测），另 5 个（含新接入 `hkex_official`）做本地初始化；纯只读 API 与本地命令均被外部网络阻塞。 | **读面与外部行情源启动彻底解耦**：纯 API/只读查询/本地研究任务启动期零外部网络请求；需要行情源的同步路径支持按需懒初始化或带总预算的后台并发预热。 | 1. 拆分“源配置注册（纯内存、毫秒级）”与“源连接激活（按需首次使用或独立健康检查触发）”；<br>2. 同一底层源（如 AkShare）跨市场共享连接探活状态，禁止重复探活；<br>3. 失败源按源级熔断降级，不阻塞整体应用启动。 |
| **ARCH-04** | 新增 | 1. `ResearchStorageManager.initialize()` 每次启动对 `research.db`/`financials.db`/`valuation.db`/`interests.db` 四库串行执行 2,131 行静态 `_create_tables` + 375 行 `_migrate_tables` + 旧公告清理检查，**且 `_create_tables` 不按目标库过滤，导致 `financials.db`/`valuation.db`/`interests.db` 被混建大量非所属空表**（仅 `research.db` 执行了事后 `_drop_*_tables`）；<br>2. 启动期对期货/外汇/商品库执行主数据 upsert 写库；<br>3. `api/routes.py` 的 `_backtest_*_store()` 在**每次 HTTP 请求**中重复执行 `store.initialize()`。 | 1. 启动期先实现按库精准过滤建表 + `schema_meta` 版本号快速短路（物理模块拆解与存量空表维护清理衔接至 `ARCH-12`）；<br>2. 进程启动期默认不做主数据写入；<br>3. HTTP 请求热路径零 DDL / 零建表调用。 | 1. Stage 0 为各 SQLite 库引入统一 `schema_meta(version, migrated_at)` 短路检查，并按目标库过滤建表语句，立刻阻止跨库混建与重复扫描；<br>2. 将期货/外汇/商品启动期 seed 同步移出 `ApiRuntime`，仅由显式初始化命令或定时主数据任务触发；<br>3. 回测只读 Store 改为 `ApiRuntime` 启动装配一次、全程只读复用。 |

### 主题 B：单一权威执行链、主数据与基础边界、共享原语

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-05** | FR-01 / B1 / B2 / C7 | 缺口检测/修复存在 CLI、API、DataManager、Scheduler、2 个独立脚本及 Telegram `create_subprocess_exec` 多条互不等价链；日更/指定日补数/回补参数与 universe 语义未形成单一合同。 | 建立唯一行情维护应用服务（`QuoteMaintenanceService` / `GapRepairService`），统一 `daily` / `target_date` / `range` / `historical` / `gap_repair` 命令合同；彻底移除 Telegram 生产 subprocess 旁路。 | 1. 从 `DataManager` 抽出权威命令服务，共用 canonical 标识、权威日历、权威主数据 universe、源路由、保存验证与结构化报告；<br>2. `scripts/find_gap_and_repair.py`、`smart_fill_gaps.py`、`audit_tdx_factors.py` 改为薄参数适配器；<br>3. Telegram 改为统一调度/应用服务调用，纳入互斥与 `db_workload_context("task")`。 |
| **ARCH-06** | FR-02 / A5 | 生产模块仍存在 **8 处反向 import `scripts/`**（`data_manager.py` 4 处、`financial_disclosure_incremental_sync.py` 1 处、`financial_statement_maintenance_repair.py` 3 处），脚本改动会直接污染日更与对账。 | 生产代码对 `scripts/`、`tests/`、`openspec/` 的反向依赖归零，并通过 CI 静态门禁永久锁死。 | 将被生产调用的覆盖率审计、manifest 构造、回填函数迁入 `research/` 对应正式服务模块（如 `research/financial_coverage.py`），原脚本改为薄封装或随退场删除。 |
| **ARCH-07** | FR-03 / C1 | `base_source.py`、`listed_broker_dealer_scope.py`、`announcement_assets/models.py`、`company_profile/operations.py` 等多处各自规范化证券代码，存在 `.SSE/.SH`、`.BSE/.BJ`、`.HKEX/.HK` 混用与静默空查风险。 | 建立唯一结构化证券标识 `InstrumentKey(symbol, exchange, market)` 与边界编解码器，兼容既有 `.SH/.SZ/.BJ/.HK/.US` 数据库主键而不做全库迁移。 | 升级 `utils/code_utils.py` 为唯一 canonical 身份与各上游别名 renderer（TDX/BaoStock/Tencent/AkShare/Yahoo/CNInfo），全仓替换为单一入口并配全市场表驱动契约测试。 |
| **ARCH-08** | FR-04 / C4（核心已于 12/29 归档） | `define-equity-trading-calendar-status` 与 `HKEXOfficialCalendarSource` 已落地并归档（`f660d84f`、`6cd6f673`），A 股/港股写路径已执行三态 Fail-Closed 准入；但 [scheduler/tasks.py](../../scheduler/tasks.py)（5580/5608 行）与 `utils/date_utils.py` 仍残留非股票分支的 `DateUtils.is_trading_day` 启发式回退，且股票/期货/外汇/商品尚缺统一接口形状。 | **收口剩余边界**：建立跨市场统一 `CalendarPort` 协议形状（保留股票/期货/外汇/商品各自业务规则），彻底清除调度与写入路径中残留的启发式假期回退；启发式仅限展示或明确降级诊断。 | 在已归档的 `utils/equity_trading_calendar.py` 之上定义窄 `CalendarPort` 协议并适配四域日历服务；清理 `scheduler/tasks.py` 残留 `DateUtils.is_trading_day` 回退，复用三态阻塞报告语义。 |
| **ARCH-09** | FR-11 / C2 / C3 / C6 / C8 / C10 | 四个 `*StorageManager` 与 `AnnouncementAssetRepository` 重复连接/WAL/timeout/只读 URI 逻辑；`proxy_patch_bootstrap.py` 与 `proxy_patch_runtime.py` 两份安装器且在 5 处顶层重复调用；API 与数据源两个类同名 `RateLimiter`；各域日期解析参差不齐。 | 只抽取经证实语义一致（≥2 真实调用方）的窄技术原语，不建万能基类或强制统一客户端。 | 1. 抽窄 `SqliteStoreHelper`（连接、WAL、`busy_timeout`、只读 URI、`schema_meta`、协调写门）；<br>2. 代理补丁提炼唯一纯安装核心，保留轻量早期入口避免提前拉入重依赖；<br>3. 重命名 API 限流器消除 `RateLimiter` 撞名；<br>4. 统一代理/TLS/CA/超时配置入口供 `aiohttp`/`requests`/`httpx` 共用；<br>5. 复用严格基础日期解析器，保留带金融语义（报告期/可得日/交易日）的薄边界函数。 |
| **ARCH-25** | 原 W2 / B4 / B5 / B8 | 1. 主数据治理既有独立任务，又在日更内部隐式调用 `DataManager._maybe_sync_instrument_master_before_daily_update`，副作用与失败语义挂在行情日更名下，各入口 universe 治理边界未显式收口；<br>2. 财务（7 job）、股东（3 job）、行业（5 job）、估值（6 job）仍残留过期 `*_shadow_sync` 命名，缺乏统一同步模式与报告合同。 | 1. 确立股票/指数/港股主数据治理为全市场 universe 唯一权威 owner；行情命令将主数据刷新显式声明为前置步骤与独立报告字段，不在入口隐式夹带；<br>2. 确立统一 `SyncMode` 枚举（`incremental` / `backfill` / `reconcile` / `rebuild` / `audit`）与结构化 `ExecutionResult` 契约，规范同步域语义边界（在保持现行 `job_id` 兼容前提下以元数据与文档消除 `shadow` 误导，新建任务严禁沿用旧命名）。 | 1. 复用并完善 `instrument_master_governance.py` 作为唯一 universe owner，将日更前置主数据刷新显式化为可观测阶段结果；<br>2. 在 `ARCH-05`/`ARCH-10`/`ARCH-14` 迁移过程中统一引入 `SyncMode` 与标准报告投影字段，不建设通用 ingestion 引擎。 |

### 主题 C：核心巨石拆分与垂直域轻量化

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-10** | FR-06 | `data_manager.py` 经 `ARCH-17` 减重后仍达 **38,776 行、432 方法、70 个超 100 行**，横跨全部业务域，是全仓最大耦合源；研究只读查询仍在 `DataManager` 中反复包装 `research/query_service.py`。 | 按域渐进搬空业务实现，将 `DataManager` 收敛为极薄兼容门面（仅转发并登记退场期限），最终随调用方归零而退出或只留极简装配。 | 按“先大头、先高频”分批纵切：公司行为与复权（48.9%）→ 研究只读查询（直连 `ResearchQueryService` 与各域 `ReadService`）→ 行情维护与缺口 → 研究各域同步（财务/估值/DCF/行业/股东/券商风控/期货/外汇/商品）→ 公告资产装配；每批净删旧实现并锁低 CI 棘轮。 |
| **ARCH-11** | FR-10 / B3 / D2 | 公司行为与复权占 `DataManager` 类体 **48.9%（18,896 行）**，外加 `data_sources/cninfo_*` **12 个文件（14,037 行，含 `cninfo_corporate_action_llm.py` 3,699 行）**及 15+ 个调度 job，阶段边界隐含在方法名与 job 名中。 | 显式建立 `Observation → Resolution(LLM/Rule) → Review → Canonical Selection/Promotion → Factor Rebuild/Read` 权威状态流与独立应用服务包；**严格以 `triage-announcement-only-xdxr-candidates` 及 12/30 落地的官方参考价复权因子与股东收益回测模式（`13e0d6bb`/`13e1d833`）为双重等价基线**，保持 TDX/CNInfo/Canonical 表语义与查询口径 100% 一致。 | 新建公司行为领域子包，Provider 仅保留上游公告/TDX 协议解析；同步拆分 `cninfo_corporate_action_llm.py` 中的协议/解析/决议编排；调度 job 退化为阶段触发器。 |
| **ARCH-12** | FR-07 | `research/storage.py` 15,300 行、232 方法，单类跨 `research.db`/`financials.db`/`valuation.db`/`interests.db` 四库；`_create_tables` 单方法 2,131 行且跨库混建空表。 | 保留多库隔离、连接路由 scope 与写协调器，按库与表 owner 拆分为窄 Repository（financial、valuation、industry、shareholder、interests、ingestion 等）与按库隔离的独立 Schema/Migration Owner。 | 依托既有 `FinancialStatementStorageRepository` 范式逐域外迁，拆出按库隔离的建表/迁移模块并接入 `ARCH-04` 版本短路与存量非所属空表安全核验清理；`ResearchStorageManager` 过渡期仅聚合委托并登记退出清单。 |
| **ARCH-13** | FR-16 | `database/operations.py` 两天净增 +441 行达 **10,239 行、167 方法、28 个超 100 行**（已破万行），单类承担 `quotes.db` 全部主数据、三态日历、日线行情、复权因子与公司行为操作。 | 按表族拆分为窄 Quote Repositories（`InstrumentRepository`、`DailyQuoteRepository`、`CalendarRepository`、`CorporateActionQuoteRepository`、`WatermarkRepository`），共享连接与 workload 上下文管理。 | 与 `ARCH-05`/`ARCH-11` 同步按表族拆出，原 `DatabaseOperations` 仅保留过渡聚合委托，新服务只注入所需窄 Repository。 |
| **ARCH-14** | FR-08 / A3 | `scheduler/tasks.py` 经 `ARCH-17` 清理后仍达 **14,136 行（`ScheduledTasks` 108 方法 + 64 个类外函数）**，混杂参数解析、千行回补循环与报告排版；`utils/task_manager/handlers.py` 3,798 行 / 72 方法。 | 按域拆为轻量 task adapter（`quotes`、`master`、`corporate_actions`、`financials`、`research`、`market_data`、`operations`）与独立 `ReportProjector`；同步按命令域拆分 Telegram handlers。 | 1. 业务循环全部先进入应用服务，绝不机械搬进 adapter；<br>2. 类外 64 个模块级函数一并纳入迁移清单；<br>3. 为 87 个活跃/手工 job 建立分类元数据（`prod_daily` / `prod_weekly` / `manual_ops` / `retired`），不改变活跃 `job_id` 与调度表。 |
| **ARCH-15** | FR-09 | `api/routes.py` **5,061 行 / 150 函数**、`api/models.py` **2,970 行**，大量路由直调 `data_manager.get_research_*` 且混入回测 Store 直连逻辑。 | 按业务域拆分路由模块与 Pydantic 模型（`quotes`、`instruments`、`corporate_actions`、`financials`、`research`、`backtest_data`、`market_data`、`system`）；回测 Store 收口为正式 `BacktestQueryService`。 | 路由函数只负责参数校验、鉴权、调只读 `QueryService`/受控 `CommandService` 和响应映射；`api/routes.py` 仅留 router 装配与兼容导出，零破坏现有 URL/字段/状态码契约。 |
| **ARCH-16** | 新增 | 除五大核心文件外，6 个保留型垂直域单文件已超 4,000 行：`special_commodity_market_data.py`（10,969 行）、`futures_market_data.py`（10,098 行）、`announcement_assets/repository.py`（5,329 行 / 118 方法）、`official_futures.py`（4,499 行）、`professional_dcf.py`（4,142 行）、`fx_market_data.py`（4,011 行）；另有次级膨胀热点 `data_sources/source_factory.py`（2,652 行）。 | 将上述 6 个超 4,000 行单文件按 §3.2 标准骨架拆分为域子包或按职责拆分的窄模块（`storage` / `providers/` / `governance` / `service` / `read_service`）；同步将 `source_factory.py` 纳入观察并在 `ARCH-03`/`ARCH-07`/`ARCH-08` 中瘦身。 | 保留包级 `__init__.py` 兼容导出平滑过渡；先拆 `special_commodity` 与 `futures` 两大万行文件，复用 `ARCH-09` 的 `SqliteStoreHelper`，同步修复期货基线测试（`FUT-QUALITY-001`/`FUT-CALENDAR-002`）；将 `announcement_assets/repository.py` 按表族与生命周期职责拆分。 |

### 主题 D：公司画像保留文件轻量化与 Phase 2 架构护栏

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-17** | 新增（双代退场已于 12/29 归档） | 2026-12-29 归档的 `retire-legacy-business-profile-architecture` 已完成旧代退场（`business_profile_*.py` 46→0、`company_profile/` 58→28、全仓纯生产代码净减 ~9.8 万行）。但现存保留模块中仍有 6 个超 1,500 行（`work_infra.py` 3,170 行、`workpaper_review.py` 2,724 行、`reads.py` 2,679 行、`workpaper.py` 2,268 行、`batch_service.py` 2,263 行、`operations.py` 1,743 行），且 [`company_profile_annual_update_requirements.md`](company_profile_annual_update_requirements.md)（Phase 2 年度滚动更新需求 v2）即将启动实施。 | **进入后置轻量化与 Phase 2 架构防膨胀阶段**：<br>1. 拆分 `work_infra.py`、`workpaper_review.py`、`reads.py` 等保留超标文件至合规体量；<br>2. 确立 Phase 2 硬护栏：新能力（1:1 快照 + 1:N 逻辑视图、6 模式路由、跨期对账器、只读索引扩展与差异 API）**严禁**回流至 `data_manager.py` / `scheduler/tasks.py` / `api/routes.py`，且不继续堆胖 `work_infra.py` 与 `reads.py`；继续 100% 保护 5,275 家 Phase 1 V3 JSON、只读索引与官方 PDF。 | 1. 优先将 `work_infra.py`（3,170 行）按“存储/仓储、工作队列、共享资产注册”拆为 2–3 个高内聚窄模块，将 `reads.py` 按“只读索引层、查询投影层、计划/导出层”拆分；<br>2. Phase 2 新增逻辑按 §3.2 骨架落入 `research/company_profile/` 独立子模块（如 `change_triage.py`、`reconciliation.py`、`logical_view.py`）与 `api/company_profile_routes.py`。 |

### 主题 E：强类型配置体系、杜绝硬编码与消除特殊处理

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-18** | 新增 | 生产代码中仍散落 **72 处**硬编码交易所列表、30+ 处硬编码 `data/*.db`、5 处违例 `/tmp`、**18 处**生产代码级股票代码字面量（基准指数映射/源探活/个股特判）；配置访问散落 **86 次 `.get_nested(` 与 460 次 `config.get(`**、`futures_config`/`fx_config` 重复镜像合并与 28 个命名不统一的环境变量；`database_backup_config.databases` 显式清单遗漏 `interests.db`。 | 建立**强类型、单一真源、启动 Fail-Fast 校验**的分域配置体系；全仓业务与基础设施变量可配置化，生产代码零硬编码；密钥与普通配置严格分离；备份配置显式覆盖全部生产库并清晰区分衍生索引与资产目录。 | 1. 基于 Pydantic/dataclass 为全部 14 份主分文件配置（`00_sys.json`～`13_llm.json`）及保留的策略/目录 JSON 建强类型 Schema，启动即校验类型/必填项/路径合法性，逐步替代散落 `.get_nested`/`config.get` 与重复镜像桥；<br>2. 统一环境变量规范为 `QUOTE_<DOMAIN>_<KEY>`，通过映射层兼容历史变量并输出弃用告警；<br>3. 5 处 `/tmp` 硬编码随 Stage 0 门禁（`ARCH-23`）先行清零，其余默认交易所、生产探活标的、超时/重试/批大小在 Stage 1/3 收口至配置与策略表；<br>4. `04_database.json` 显式补列 `interests.db`，并下线遗留 `backup_config` / `DataManager.backup_data`。 |
| **ARCH-19** | 新增 | 控制流中散落多处业务特判：`main.py` 的 `company_profile_only=True`；`api/app.py` 与 `api/middleware.py` 通过 `"annual-report" in path` 截获异常与鉴权；`scheduler/scheduler.py` 硬编码导入 `is_retired_operator_entry` 过滤特定任务；少数通用模块内写死个股代码分支（如 `cninfo_non_xdxr_announcements.py`）。 | **架构骨架零业务特判**：启动、API 异常处理、鉴权、调度加载均由标准声明式协议驱动；市场制度差异（A 股/港股/双柜台/期货夜盘）与人工例外名单全部数据化、配置化。 | 1. 以 `ARCH-02` 的运行时视图能力集（`required_capabilities`）替代 `company_profile_only` 特例；<br>2. API 路由通过显式 `RouteErrorProfile` / 依赖注入声明错误模型与权限 Scope，删除字符串路径匹配；<br>3. 任务生命周期状态（`active` / `manual_only` / `retired`）成为 `JobConfig` 一等字段，调度器不再导入业务模块做特判；<br>4. 生产个股例外/映射移出代码硬编码，转入受控配置文件或治理表。 |

### 主题 F：并发隔离、原生运行时与部署边界、安全契约、资源治理与自动化护栏

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-20** | FR-18 扩展 | 阶段性变更 `isolate-long-tasks-from-api-event-loop`、`accelerate-financial-readiness-queries`、`cut-financial-reconciliation-read-amplification` 虽已归档，但 30 个自动调度任务中**仅 4 个切入 worker 事件循环**（另含 1 个手工批任务 `company_profile_annual_batch_sync`），**剩余 26 个仍在主循环运行**；`api/routes.py` 仍有 5 处直调 `data_manager.run_*` 长任务运行在 FastAPI 上下文；四种长任务执行机制缺乏统一分工边界。 | 完成全链路长任务隔离闭环：剩余 26 个自动任务逐批审计放量至 worker loop；API 侧 5 处长任务入口全部收敛；确立“轻量 I/O 主循环 / 同步重任务 worker loop / 原生重型库受控子进程”三层统一执行模型。 | 1. 将 `api/routes.py` 中 5 处数据生产触发端点（特殊商品同步 4 处、期货官方日历回填 1 处）收敛至统一调度/异步作业提交入口；<br>2. 按写库冲突矩阵逐批审计剩余 26 个自动任务并切换 `run_on_main_loop=false`，落地检查点取消契约；<br>3. 持续监控财务对账与大批量任务期间主循环延迟与 GIL 争用，超 SLO 时按既定预案升级独立调度进程隔离。 |
| **ARCH-21** | 新增 | `_factor_cache`、`_dcf_run_cache`、`RateLimitMiddleware.request_counts` 等进程内状态缺少容量上限与主动淘汰；轻查询路径不必要构造 `pandas.DataFrame`；跨库 `attach_quotes_db` 存在锁传导风险；临时产物清理依赖人工。 | 实现**有界内存与低开销运行**：全部进程内缓存具备容量上限与 TTL+LRU 淘汰、热点查询轻量化、SQLite 连接与写锁协调一致、临时产物统一落 `QuoteBak` 并自动回收。 | 1. 为所有进程内缓存施加显式最大条目/字节上限与定期过期清扫；<br>2. 轻量 API 列表查询直接流式字典投影，减少无必要 `pandas` 拷贝；<br>3. 统一 SQLite `busy_timeout` 与 finally-close 工厂；<br>4. 强制临时产物落 `data/QuoteBak` 且单任务成功即清理，严控 LLM/外部 API 配额与成本台账。 |
| **ARCH-22** | 新增 | 鉴权割裂且写面裸奔：`AnnualReportTrustedIdentityMiddleware` 与 `QUOTE_COMPANY_PROFILE_TASK_TOKEN` 两套鉴权并存，而 **`api/routes.py` 15 个真实写/审核/触发 `@router.post` 端点零认证裸奔**（另有 1 个空壳桩 `POST /data/validate`）；默认 `cors_origins: ["*"]`；`utils/tgbot.py` 存在 1 处裸 `except:`；`/health` 永远静态返回 `"healthy"`。 | 建立统一、最小权限、可审计的安全与鲁棒性边界；提供真实反映依赖状态的健康探针；保障优雅停机零半写。 | 1. 建立统一 FastAPI 声明式认证与 Scope 鉴权依赖，**通过可配置灰度开关与过渡窗口**覆盖全部 15 个写/审核/触发 POST 端点及敏感资产端点（保留既有凭据环境变量与存量只读端点兼容）；<br>2. CORS 白名单纳入环境配置；<br>3. `utils/tgbot.py` 1 处裸 `except:` 随 Stage 0 门禁（`ARCH-23`）先行清零，本项补齐动态 SQL 标识符全量静态白名单审计；<br>4. 拆分 `GET /health/live`（进程存活）与 `GET /health/ready`（核心库可读、挂载可写、调度器存活）；<br>5. 落实 `SIGTERM` 优雅停机与任务中断幂等重跑验证。 |
| **ARCH-23** | FR-15 / FR-17 升级 | `database/operations.py` 仅在 12/29–12/30 两天合法业务合入中即无例外登记净增 +441 行并破万行；`.github/workflows/test.yml` 仍监听 `main/develop` 而非当前 `master`；单测基线存在既有红灯/挂起（`test_models`、`test_operations`、`test_change_watermarks`、期货 7 项）。 | 将架构规范代码化为 **自动化适应度测试（Architecture Fitness Tests）** 并接入本地 `Makefile` 与 CI；**以 `HEAD=b9365521` 作为新棘轮基准水位**，在公司画像 Phase 2 编码大规模启动前封堵核心文件回弹。 | 1. 立即修复 `.github/workflows/test.yml` 分支指向 `master` 并建立快速离线门禁通道；<br>2. 同步清零现存 5 处 `/tmp` 硬编码与 1 处 `utils/tgbot.py` 裸 `except:`，确保上线 5 项强制静态门禁当日即可全绿：① 禁止新增生产 import `scripts/`（现有 8 处白名单只减不增）；② 层间依赖方向校验；③ 受控大文件行数棘轮（以 `b9365521` 锁高，允许减少、禁止无 §9.2 例外上涨）；④ 生产代码零 `/tmp` 硬编码与零裸 `except:`；⑤ 冷启动导入时间与重型库导入集合预算；<br>3. 修复既有单测基线红灯，固化“金融黄金不变量契约测试集”。 |
| **ARCH-24** | FR-05 / FR-12 / FR-13 / FR-14 | W1 与 `implementation_plan.md` 清理已归档、8 个旧框架草案已删、`AGENTS.md`/`docs/README.md` 索引指针已随 v1.2 切换至本文；但仍残留根目录 6 个现场 `test_*.py`、空 `CLAUDE.md`、5 个历史 `.worktrees/`、50 个 `scripts/dev_validation` 及待归零兼容入口。 | 保持清晰干净的仓库卫生与文档生命周期：代码、脚本、OpenSpec、worktree 与文档均有明确 owner 与退场时点。 | 1. Stage 0 清理根目录 6 个 `test_*.py`、空 `CLAUDE.md` 与已完成的 5 个历史 `.worktrees/`；<br>2. 兼容别名按 `production / operator / migration / compatibility / obsolete` 生命周期经历一个 deprecation 周期后归零删除；<br>3. 后续每完成一项 `ARCH-*` 同步更新 §9.1 进度矩阵与 current 文档。 |
| **ARCH-26** | 新增 | 1. 12/29 已通过 `research/document_processing/pdf/native_worker.py` 统一 5 条业务线的 PDF 原生 worker 生命周期，但浏览器侧 `nodriver`（24 处）+ `pyvirtualdisplay`/Xvfb（5 处）与 GPU `PaddleOCR` 仍缺少跨模块统一的并发上限、僵尸回收与临时目录治理；<br>2. `07_api.json` `workers=1`、`main.py full` 单进程混跑 API+Scheduler+Telegram 与 `00_sys.json` `single_instance`/`persistent_pids` 边界未明，误增 `workers` 将导致重复调度与内存状态分裂。 | 1. 复用已验证的 `pdf/native_worker.py` 与 `nodriver_session.py` 双底座，抽象统一 `NativeRuntimeSupervisor` 规范 Headed Chrome / Xvfb / PDFium / GPU OCR 的并发信号量、超时强杀、僵尸回收与 `QuoteBak` 临时 profile 清理；<br>2. 明确部署拓扑契约：**支持单进程 `full` 与双进程（只读 `api` + 独立 `scheduler`）两种官方模式**，启动校验禁止 `full`/`scheduler` 模式以 `workers > 1` 启动。 | 1. 在既有 `pdf/native_worker.py` + `nodriver_session.py` 上提炼共享监管原语（不重复造轮子），统一接入 CNInfo/DCE 浏览器与 PDF OCR；<br>2. 启动器增加拓扑校验，完善双进程分离运行手册与 PID/锁管理。 |
| **ARCH-27** | 新增 | 1. API 存在 3 套互不兼容错误格式（FastAPI 默认 `{"detail"}`、`ErrorHandlingMiddleware` `{"error","error_code","timestamp","details"}`、`annual_report_error.v1`）；<br>2. `api/app.py` 声明 `version="1.2.0"`，而 `/` 与 `/health` 硬编码返回 `"1.0.0"`；<br>3. `POST /data/validate`（`api/routes.py:5021`）为未实现空壳桩端点。 | 在**不破坏存量消费方契约**前提下收敛 API 元数据与错误规范：版本号单一来源、错误信封清晰收口、空壳端点明确处置。 | 1. 保留现有 `annual_report_error.v1` 兼容契约，其余普通与新增路由统一收口至单一标准错误信封与错误码枚举；<br>2. `api/app.py`、`/`、`/health` 共享单一应用版本常量；<br>3. 盘点 `POST /data/validate` 调用方：无消费方则经弃用公告期下线，有需求则接入真实 `DataValidator` 服务，杜绝静默返回假 0 结果。 |
| **ARCH-28** | 新增 | 1. `requirements.txt` 混装核心、GB 级 OCR（`paddlepaddle`/`paddleocr`）、浏览器（`nodriver`/`pyvirtualdisplay`）、开发测试工具及 3 个零引用幽灵依赖（`redis`、`prometheus-client`、`asyncio-throttle`）；<br>2. `config/01_log.json` 生产对 `Scheduler`/`TelegramBot`/`TaskManager`/`Report` 开 `DEBUG`，**且仍残留 3 个已被 `ARCH-17` 物理删除的 `research.business_profile_*` 模块的悬空死配置**；`performance_monitoring` 因 `utils/performance_utils.py` 被注释而成为死配置；`scheduler/monitor.py` 启动硬 `sleep(min_wait_time)` 拖慢启动；<br>3. 缺少生产磁盘全生命周期容量管控（7 库 WAL 膨胀、4.44 GB JSON + 年报 PDF、`data/checkpoints/`、`data/runtime/` 与备份空间余量）。 | 实现**依赖按角色轻量化、生产日志监控真实有效、磁盘存储长期可控**：瘦身部署依赖、清除悬空死配置与过度 DEBUG、建立生产目录容量巡检与 WAL/检查点自动回收机制。 | 1. 拆分依赖清单为 `core` / `ocr` / `browser` / `dev` 分组（或 `pyproject.toml` extras），移除零引用幽灵依赖；<br>2. `01_log.json` 立刻删除 3 个已删模块的悬空配置并将生产默认调回 `INFO`；将 `scheduler/monitor.py` 改为异步后台启动（去除阻塞主启动流的硬 sleep）并决策修复或下线 `performance_utils` 死配置；<br>3. 建立 SQLite WAL 周期 checkpoint/受控 VACUUM、过期 `checkpoints/` 与 `runtime/` 自动清理及备份前磁盘空间警戒与告警闭环。 |

---

## 5. 核心重构方法论与落地思路

所有重构实施必须严格采用以下六大工程方法，避免“大爆炸重写”或“拆而不收”：

### 5.1 绞杀者模式（Strangler Fig）+ 棘轮防回弹
针对 `DataManager`（38.8K 行）等巨石，按五步循环逐域推进：
1. **建新域服务**：在目标域子包内建立无全局门面依赖的 `Service` / `ReadService` / `Repository`；
2. **临时库等价验证**：用冻结 fixture 与临时 SQLite 库（置于 `data/QuoteBak`）证明新旧路径在写入行数、业务 key、watermark、金融口径、异常与报告上 100% 等价；
3. **旧门面改薄转发**：删除旧大文件中的真实实现代码，只保留不超过 15 行的薄转发壳（CI 行数棘轮同步锁低上限）；
4. **调用方迁移**：将 API、Scheduler、CLI、Telegram 与脚本迁移至新服务，登记替代映射与最晚清理阶段；
5. **归零清理**：静态扫描确认零引用且经一个完整生产观测周期后删除旧转发方法。

### 5.2 按业务域纵切，而非按技术层横切
禁止“先造数月通用平台再迁业务”。每个 OpenSpec change 只围绕**一个稳定业务域或横切瓶颈**交付端到端可运行闭环，做到单切片独立验证、独立上线、独立回滚。

### 5.3 读写分离装配与按需懒激活
将进程启动拆分为两个严格阶段：
- **Phase A（秒级同步装配）**：加载并 Fail-Fast 校验强类型配置 → 打开所需最小存储连接（按 `schema_meta` 短路跳过全表扫描，只读面以 `mode=ro` 打开）→ 装配路由/任务注册表 → 立刻对外就绪；
- **Phase B（按需懒激活）**：具体外部行情源联网、重型三方库导入、浏览器/OCR 子进程、主数据 seed 写入与监控轮询均延后至首次业务调用或独立后台/定时触发。

### 5.4 “先断引用、再抽原语、后整批退场”的旧代清理法
已在 `ARCH-17` 成功验证的方法论：全仓 AST + 脚本 + `__init__` 引用扫描 → 先断壳/导出再删首批孤岛 → 抽离极少真共用原语切断耦合桥 → 二次零引用核验后整批退役，后续兼容门面与遗留脚本退场继续沿用该纪律。

### 5.5 策略表与配置注册表替代特判分支
不同市场、资产、路由错误协议与任务生命周期的差异，全部抽象为数据化 `Policy` / `Registry` 字段与配置项，保持启动、路由、鉴权与调度核心骨架领域中立。

### 5.6 金融黄金契约测试护航（Golden Financial Invariant Suite）
将复权因子一致性（含官方参考价与股东收益回测口径）、财务 PIT `available_at` 截断无未来函数、交易日历三态准入与调休日判定、退市/停牌股票池时点过滤、Canonical 证券代码多别名归一固化为独立离线契约测试集，任何架构切片合并前必须 100% 通过。

---

## 6. 生产环境零中断保障与切换治理

Quote 承载持续运行的自动化采集、对账、回补与量化研究 API 服务，**生产稳定性优先级永远高于代码整理本身**。

### 6.1 十二条不可违背的生产硬不变量

1. **采集零中断**：重构期间不得停止、漏跑或无故延迟任何已启用的自动定时采集与维护任务；
2. **调度契约不变**：`config/05_scheduler.json` 中既有活跃 `job_id`、触发时间、启用集合、依赖 DAG、`max_instances` 与通知契约不得因重构发生非预期变化；
3. **对外契约平滑兼容**：既有只读 REST API 路径/状态码/响应字段、CLI 命令与 Telegram 运维命令保持 100% 向后兼容；涉及写端点补齐统一认证、错误信封收敛或空壳端点下线时，必须经配置化开关与过渡期公告平滑切换，禁止突发破坏既有调用方；
4. **存储与核心数据零破坏**：不合并数据库，不修改现有数据库路径、canonical 表名、业务主键与历史业务数据行；`ARCH-04`/`ARCH-12` 对非所属空表的清理须以“在线备份 + `COUNT(*)==0` + 零查询引用”为刚性前置；
5. **金融口径零漂移**：复权因子（含官方参考价与股东收益回测口径）、交易日历三态准入、财务可得日、退市生命周期与回测时点语义保持严格等价；
6. **禁止生产库试写**：所有开发、单测与等价验证必须在临时库（统一置于 `data/QuoteBak`）或冻结副本上完成，严禁对生产库做试验性写入；
7. **禁止迁移期双写**：同一业务数据同一时间只允许一个权威 writer 写入；
8. **单巨石单写者锁**：触碰同一核心大文件（`data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`database/operations.py`、`api/routes.py`）的重构 change，同一时间只允许 1 个处于 active 实施状态；
9. **不隐式开启付费调用**：任何重构不得改变 LLM/付费数据源的手动授权边界或自动开启定时付费调用；
10. **受控临时产物**：开发与运行临时文件、浏览器 profile、测试库全部遵守 `TMPDIR=/home/python/Quote/data/QuoteBak` 且任务完成自动回收，禁止向 `/tmp` 或仓库根泄漏；
11. **独立可回滚**：每个合并到主干的切片必须具备独立、原子、可分钟级恢复的回滚点；
12. **既有资产保护**：严禁误删官方年报 PDF、已交付 5,275 家 V3 公司画像 JSON、受保护生产证据及他人既有未提交改动。

### 6.2 生产切换四步 SOP 与回滚红线

每个涉及生产写路径、启动装配或调度路径的重构切片上线时，必须依次执行：

1. **上线前准入（Pre-Flight）**：
   - 全量通过离线单测、架构适应度门禁与金融黄金契约测试；
   - 临时库读写等价测试证明输出行数、业务 key、watermark 与报告字段一致；
   - 执行 no-write / dry-run 启动解析验证：确认 100% 活跃启用与手工 job 唯一解析至目标 callable，且纯 API 启动零外网请求。
2. **安全窗口切换（Cutover）**：
   - 切换前通过 `/status` 与 `GET /api/v1/system/worker-runs` 确认受影响任务均处于空闲态；
   - 选择非高峰调度窗口平滑重启，核查冷启动时长、`/health/ready` 探针状态及零启动异常。
3. **首个自然周期观测（Post-Cutover Observation）**：
   - 观察至少 1 个自然日/周的定时调度与正常 API 请求；
   - 核对写入行数、watermark 推进、Telegram 任务报告、API P95 延迟、`sys.log`/`task.log`/`access.log` 错误率与内存/磁盘水位。
4. **明确回滚触发红线（Rollback Criteria）**：
   - 若出现：① 写入数据缺失/重复/口径偏差；② 自动任务失败率异常或超时卡死；③ 启动失败或 API 可用性/P95 劣化超阈值；④ `SQLITE_BUSY` 持续报错或内存/僵尸进程异常增长——**必须在下一个调度窗口前立即回退到上一已验证提交/绑定**，保留日志与快照在隔离环境复盘，严禁在线盲改。

### 6.3 与 OpenSpec 及公司画像 Phase 2 的协同规则（2026-12-30 同步）

截至 2026-12-30（`HEAD=b9365521`），`openspec/changes/` 已实现**零历史积压清空**：

- **已完成归档（12/28–12/30 共 94 项）**：含 W1 文档整理、`isolate-long-tasks-from-api-event-loop`、`accelerate-financial-readiness-queries`、`cut-financial-reconciliation-read-amplification`、`retire-legacy-business-profile-architecture`（`ARCH-17` 双代退场，释放 `data_manager.py`/`scheduler/tasks.py` 写锁）、`define-equity-trading-calendar-status`（`ARCH-08` 三态核心）与 `backfill-core-index-constituent-history`；
- **已清理退役的旧框架草案（8 项）**：2026 年 8 月基于旧 `framework_refactoring_program.md`（W2–W9）生成且长期为 `0%` 实施的 8 个旧 OpenSpec 目录已于 `b9365521` 删除，彻底消除口径混淆；
- **与公司画像 Phase 2 的协同顺序**：[`company_profile_annual_update_requirements.md`](company_profile_annual_update_requirements.md)（v2）已定稿。建议**优先在 Phase 2 编码大规模启动前落地 Stage 0（尤其是 `ARCH-23` CI 适应度门禁与 `ARCH-01`～`04` 冷启动优化）**；Phase 2 开发过程中严禁再向 `data_manager.py` / `scheduler/tasks.py` / `api/routes.py` 写入公司画像业务逻辑，并须配合 `ARCH-17` 后续拆窄 `work_infra.py` 与 `reads.py`；
- **已立项就绪的新总纲重构 OpenSpec（12 项，覆盖 `ARCH-01` ～ `ARCH-28`）**：按 Stage 0A→4B 依赖顺序与 §6.1 #8 单核心文件单写者锁分解为 12 个独立可回滚 change（详见 §9.1），实施时必须按前置依赖严格串行推进、禁止并行争夺同一受控核心文件写锁，每完成一项即归档并同步更新 §9.1/§9.2 动态台账。

---

## 7. 分阶段实施路线图（高收益优先、全需求闭环）

本路线图覆盖全部 **`ARCH-01` ～ `ARCH-28`**，按投入产出比、生产风险与 §6.1 #8 单写者锁顺序分阶段推进：

### Stage 0：CI 硬门禁 + 冷启动快赢 + 仓库卫生止血（当前最佳窗口，立即启动）
- **覆盖需求**：`ARCH-23`（含清零 5 处 `/tmp` 与 1 处裸 `except:`）、`ARCH-01`、`ARCH-02`、`ARCH-03`、`ARCH-04`、部分 `ARCH-24`（卫生清理）、部分 `ARCH-28`（悬空日志去噪与启动去 sleep）
- **执行顺序（遵守 §6.1 #8 单写者锁）**：
  1. **Phase 0A（基础设施与门禁先行，先于 Phase 2 大规模编码）**：修复 `.github/workflows/test.yml` 监听 `master`、清零 5 处 `/tmp` 与 1 处 `utils/tgbot.py` 裸 `except:`、以 `HEAD=b9365521` 为水位上线 5 项架构适应度静态门禁、修复既有单测基线红灯、清理根目录 6 个 `test_*.py` / 空 `CLAUDE.md` / 5 个历史 `.worktrees/`、清理 `01_log.json` 中 3 个已删模块的悬空 `DEBUG` 配置并恢复生产 `INFO` 级别。
  2. **Phase 0B（冷启动改造，`ARCH-17` 写锁已释放可直接实施）**：修复 `DataManager.initialize()` 双初始化与缺失幂等保护；建立 `ApiRuntime`（只读零联网、零主数据写库）与 `main.py` 按子命令懒导入；解除 `DatabaseOperations` import 期 `auto_initialize=True`；统一 `main.py` 与 `api/app.py` 关闭链；`ResearchStorageManager` 引入 `schema_meta` 短路并按库过滤建表；消除 `api/routes.py` 请求期 `store.initialize()` 与 `scheduler/monitor.py` 阻塞启动的硬 sleep。
- **退出门槛**：`main.py --help` `<0.5s`；纯 API 冷启动 `<2s` 且不依赖外网；CI 5 项架构门禁全绿生效（零 `/tmp`、零裸 `except:`）；5 大核心文件停止净增长。
- **生产风险**：极低（零业务口径变更）。

### Stage 1：消除最高生产风险单链与基础边界（核心正确性收口）
- **覆盖需求**：`ARCH-05`、`ARCH-06`、`ARCH-07`、`ARCH-08`（三态核心已归档，余跨市场 `CalendarPort` 接口与非股票启发式清理）、`ARCH-09`、`ARCH-25`、部分 `ARCH-18`（备份清单补全与高危硬编码收口）
- **关键动作**：
  1. 抽出 `QuoteMaintenanceService` 与 `GapRepairService`，彻底移除 Telegram `create_subprocess_exec` 生产旁路，脚本退化为薄 CLI 适配。
  2. 迁出全部 8 处生产模块反向依赖 `scripts/` 的代码，CI 反向依赖白名单归零。
  3. 升级 `utils/code_utils.py` 统一 Canonical `InstrumentKey`；确立主数据治理为权威 universe owner 并显式化日更前置主数据步骤；在已归档 `utils/equity_trading_calendar.py` 基础上补齐跨市场 `CalendarPort` 统一接口并清除 `scheduler/tasks.py` 残留非股票启发式回退。
  4. 抽取经验证的窄原语（`SqliteStoreHelper`、单一代理安装核、消除 `RateLimiter` 撞名）；建立统一 `SyncMode` 合同；补全 `interests.db` 显式备份清单并下线旧单库备份入口。
- **退出门槛**：缺口/日更/补数多入口写入 100% 等价；Telegram 零生产 subprocess；生产 import `scripts/` 为 0；所有写路径零启发式日历调用。
- **生产风险**：中（严格走临时库等价测试 + 单写者窗口切换）。

### Stage 2：拆解最大核心巨石与存储所有权回归（结构减重主战役）
- **覆盖需求**：`ARCH-10`、`ARCH-11`、`ARCH-12`、`ARCH-13`
- **关键动作**：
  1. **优先搬空 `DataManager` 最大两块**：① 以 `triage-announcement-only-xdxr-candidates` 及 12/30 官方参考价/股东收益复权模式为双重基线，迁出公司行为与复权（18,896 行 / 48.9%）并同步拆分 `cninfo_corporate_action_llm.py`（3,699 行），建立显式状态流应用服务；② 迁出全部研究只读查询直连 `ResearchQueryService` 与各域 `ReadService`。两项完成后 `DataManager` 体积立减过半。
  2. 逐域迁出 `DataManager` 其余同步与公告资产编排，`DataManager` 退化为薄转发门面。
  3. 拆分 `ResearchStorageManager`（15,300 行）为按库/表归属的窄 Repositories 与按库隔离的独立 Schema Owner，并在维护窗口安全清理存量非所属空表；同步拆分已破万行的 `database/operations.py`（10,239 行）为窄 Quote Repositories。
- **退出门槛**：`DataManager` 净业务行数缩减 ≥80%；`research/storage.py` 与 `database/operations.py` 完成窄仓储拆分且四库与 `quotes.db` 事务/并发/口径 100% 等价。
- **生产风险**：中高（单核心文件单写者串行推进，每域独立上线观察）。

### Stage 3：垂直域超重单文件轻量化 + 强类型配置与去特例化 + 依赖/磁盘/原生运行时治理
- **覆盖需求**：`ARCH-16`、`ARCH-17`（保留超标文件拆分与 Phase 2 护栏）、`ARCH-18`（全量强类型配置）、`ARCH-19`、`ARCH-26`、`ARCH-28`（依赖分层与磁盘容量治理）
- **关键动作**：
  1. 按 §3.2 骨架拆分 6 个超 4,000 行保留型文件（`special_commodity_market_data.py` 10,969 行、`futures_market_data.py` 10,098 行、`announcement_assets/repository.py` 5,329 行、`official_futures.py` 4,499 行、`professional_dcf.py` 4,142 行、`fx_market_data.py` 4,011 行），并拆窄公司画像保留超标文件（`work_infra.py` 3,170 行、`workpaper_review.py` 2,724 行、`reads.py` 2,679 行）及观测瘦身 `source_factory.py`（2,652 行）。
  2. 全面切换强类型配置 Schema 与启动 Fail-Fast 校验，清理散落 `.get_nested`/`config.get`、72 处硬编码交易所列表、生产个股特判与架构骨架特判（`company_profile_only`、路径字符串特判、调度退役特判）。
  3. 基于已沉淀的 `pdf/native_worker.py` 与 `nodriver_session.py` 落地 `NativeRuntimeSupervisor`（Chrome/Xvfb/PDFium/OCR 并发上限与僵尸回收）、明确双进程分离部署与多 worker 启动校验、完成依赖分层去幽灵依赖及生产目录/WAL 磁盘容量治理闭环。
- **退出门槛**：生产活跃代码无未登记超 1,500 行巨石；配置 100% 强类型校验；架构骨架零业务特判；外部浏览器/OCR 进程零泄漏。
- **生产风险**：中（每域独立回归验证，不触碰历史业务数据）。

### Stage 4：入口适配器全面瘦身 + 安全/契约/并发隔离终期闭环与历史退场
- **覆盖需求**：`ARCH-14`、`ARCH-15`、`ARCH-20`、`ARCH-21`、`ARCH-22`、`ARCH-24`（终期清理）、`ARCH-27`
- **关键动作**：
  1. 按域拆分 `scheduler/tasks.py`（含 64 个类外函数）、`utils/task_manager/handlers.py`、`api/routes.py` 与 `api/models.py`，报告格式化独立成 `ReportProjector`。
  2. 完成 API 侧 5 处长任务入口收敛及剩余 26 个自动调度任务逐批 worker 隔离放量；为所有进程内缓存落实有界 LRU/TTL。
  3. 落地统一声明式认证/Scope 鉴权（经灰度开关覆盖 15 个写/审核/触发 POST 端点）、CORS 环境白名单、真实 `/health/live` 与 `/health/ready` 探针、统一标准错误信封（兼容 `annual_report_error.v1`）、统一单一版本号并合规处置空壳 `POST /data/validate`。
  4. 删除所有调用归零的过渡兼容门面与遗留别名；完成 OpenSpec 归档与 §9.1 矩阵结项。
- **退出门槛**：全部 12 项质量硬标准达标；全仓无未登记兼容壳；生产连续两个完整周调度周期零回归告警；本文转入结项验收记录，长期由 `project_development_governance.md` + CI 适应度门禁持续守护。

---

## 8. 附录：新旧需求编号对照映射表

| 本文权威需求 ID | 对应原总纲 FR / 工作流 | 关系说明 |
|---|---|---|
| `ARCH-01` ～ `ARCH-04` | **新增（原文档缺失）** | 专门补齐冷启动慢、import 副作用、双 `initialize()`、11 源中 6 源联网阻塞、跨库混建空表与请求期 DDL 问题 |
| `ARCH-05` | 原 FR-01 / W3 | 继承并细化行情维护与缺口修复唯一执行链，消除 Telegram subprocess 旁路 |
| `ARCH-06` | 原 FR-02 / W3 / W8 | 继承，并将生产反向 import `scripts/` 的 CI 拦截前置至 Stage 0 |
| `ARCH-07` | 原 FR-03 / W2 | 继承 Canonical `InstrumentKey` 与边界编解码要求 |
| `ARCH-08` | 原 FR-04 / W2 | A 股/港股三态准入与 HKEX 官方日历已于 12/29 归档落地，余跨市场 `CalendarPort` 与残留非股票启发式清理 |
| `ARCH-09` | 原 FR-11 / W2–W6 | 继承克制的共享原语抽取原则（≥2 真实调用方），补齐代理安装单核与 `RateLimiter` 去重 |
| `ARCH-10` | 原 FR-06 / W4 | 继承 `DataManager` 按域搬空与薄转发退场目标，按体积权重优先搬出公司行为（48.9%）与研究只读 |
| `ARCH-11` | 原 FR-10 / W6 | 继承公司行为与复权显式状态流重构（含 `cninfo_corporate_action_llm.py` 拆分、XD/XR 分流与官方参考价/股东收益双重等价基线） |
| `ARCH-12` | 原 FR-07 / W5 | 继承 `ResearchStorageManager` 按库/表 owner 拆窄仓储，补入按库隔离建表与存量非所属空表清理 |
| `ARCH-13` | 原 FR-16 / W2–W3 | 升级为明确的 `database/operations.py`（已破万行至 10,239 行）按表族拆 Quote Repositories 需求 |
| `ARCH-14` | 原 FR-08 / W7 | 继承 `scheduler/tasks.py`（含 64 个类外函数）按域拆适配器，并纳入 `utils/task_manager/handlers.py` |
| `ARCH-15` | 原 FR-09 / W9 | 继承 `api/routes.py` 按域拆分与回测 `BacktestQueryService` 收口，并纳入 `api/models.py` 拆分 |
| `ARCH-16` | **新增** | 将 6 个超 4,000 行保留型垂直域单文件（特殊商品/期货/公告资产仓储/官方期货源/DCF/外汇）纳入拆分，并观测瘦身 `source_factory.py` |
| `ARCH-17` | **新增（深化原 D1）** | 双代退场已于 12/29 归档（净减 ~9.8 万行），现承接 `work_infra.py` 等保留超标文件拆分与 Phase 2 年度更新架构护栏 |
| `ARCH-18` | **新增** | 建立强类型配置 Schema、启动 Fail-Fast、全仓变量可配置化与零硬编码治理（含 `interests.db` 显式备份补全） |
| `ARCH-19` | **新增** | 彻底消除架构骨架层业务特判，推进市场/业务差异策略化、注册表化 |
| `ARCH-20` | 原 FR-18（扩展） | 承接已归档 FR-18 基础，聚焦剩余 26 个自动任务 worker 放量与 API 5 处长任务入口收敛 |
| `ARCH-21` | **新增** | 治理进程内有界缓存（LRU/TTL）、热点内存开销、SQLite 连接关闭纪律与 `QuoteBak` 临时产物自动回收 |
| `ARCH-22` | **新增** | 统一 API 认证鉴权（灰度加固 15 个裸奔写/触发 POST 端点）、收紧 CORS、动态 SQL 白名单审计、区分 `live`/`ready` 探针 |
| `ARCH-23` | 原 FR-15 / FR-17（升级） | 将纸面约束升级为 5 项自动化 CI 适应度门禁（以 `b9365521` 为棘轮基准，同步清零 5 处 `/tmp` 与 1 处裸 `except:`），修复 CI 分支指向 `master` 与测试基线 |
| `ARCH-24` | 原 FR-05 / FR-12 / FR-13 / FR-14 / W1 / W8 | 承接已归档 W1 与已完成索引切换，聚焦剩余根目录脚本、空 `CLAUDE.md`、5 个历史 `.worktrees/` 与终期兼容退场 |
| `ARCH-25` | 原 W2 / B4 / B5 / B8 | 补回主数据治理 universe 权威 owner、消除日更隐式刷主数据副作用与多域 `SyncMode` / 过期 `shadow` 语义收口 |
| `ARCH-26` | **新增** | 复用 `pdf/native_worker.py` + `nodriver_session.py` 建设外部重型原生运行时统一监管、双进程分离部署与多 worker 安全约束 |
| `ARCH-27` | **新增** | API 错误响应信封兼容收口、单一应用版本号来源与 `POST /data/validate` 空壳桩端点合规处置 |
| `ARCH-28` | **新增** | 依赖按角色分层与清零幽灵依赖、清理 `01_log.json` 已删模块悬空 `DEBUG` 与监控死配置（含去除监控启动硬 sleep）、磁盘容量全生命周期管控 |

---

## 9. 动态治理台账

> 维护要求：每次关联 OpenSpec change 立项、进入实施、完成或归档时同步更新 §9.1；每次因紧急业务确需向受控大文件新增业务代码前，必须先在 §9.2 登记例外，未登记增长视为 CI/Review 阻塞项。

### 9.1 重构需求进度与 OpenSpec 绑定矩阵

> 注：本表 `archived` 仅表示离线代码实现、CI 架构适应度门禁与 OpenSpec 归档均已完成；生产环境静默窗口切换、`audit_log -> enforce` 一周灰度观测以及连续两个完整周生产调度周期验收，均按 §6.2 与 `docs/operations/` 运维手册执行。

状态枚举：`planned`（已规划未建 change）、`ready`（change 就绪未开工）、`active`（正在实施）、`partial`（核心切片已归档，仍有明确余项待续）、`blocked`（阻塞）、`completed`（全部代码与观测验收完成）、`archived`（全范围已归档关闭）。

| 需求 ID | 阶段 | 简要主题 | 绑定 OpenSpec Change（当前/历史归档） | 当前状态 |
|---|---|---|---|---|
| `ARCH-01` | Stage 0 | 消除 import 副作用与按命令懒导入 | `archive/2026-12-30-optimize-cold-startup-and-runtime-bootstrap`（Stage 0B） | **`archived`** |
| `ARCH-02` | Stage 0 | 显式组合根、双 `initialize()` 去重与统一关闭链 | `archive/2026-12-30-optimize-cold-startup-and-runtime-bootstrap`（Stage 0B） | **`archived`** |
| `ARCH-03` | Stage 0 | 数据源启动去阻塞（读面零联网 + 按需懒激活） | `archive/2026-12-30-optimize-cold-startup-and-runtime-bootstrap`（Stage 0B） | **`archived`** |
| `ARCH-04` | Stage 0 | SQLite 版本短路、按库精准建表与请求热路径零 DDL | `archive/2026-12-30-optimize-cold-startup-and-runtime-bootstrap`（Stage 0B） | **`archived`** |
| `ARCH-05` | Stage 1 | 行情维护与缺口唯一执行链 + 去 Telegram subprocess | `archive/2026-12-30-unify-quote-maintenance-chain-and-decouple-scripts`（Stage 1B） | **`archived`** |
| `ARCH-06` | Stage 1 | 消除 8 处生产反向 import `scripts/` | `archive/2026-12-30-unify-quote-maintenance-chain-and-decouple-scripts`（Stage 1B，CI `scripts/` 白名单已清零为 `[]`） | **`archived`** |
| `ARCH-07` | Stage 1 | 唯一 Canonical `InstrumentKey` 与边界编解码 | `archive/2026-12-30-unify-core-domain-primitives-and-governance-contracts`（Stage 1A） | **`archived`** |
| `ARCH-08` | Stage 1 | 股票交易日历三态准入（已落地）+ 跨市场 `CalendarPort` 与残留启发式清理 | `archive/2026-12-29-define-equity-trading-calendar-status`（核心）；`archive/2026-12-30-unify-core-domain-primitives-and-governance-contracts`（Stage 1A 跨市场 `CalendarPort` 与残留启发式清零） | **`archived`** |
| `ARCH-09` | Stage 1 | 窄共享原语收敛（`SqliteStoreHelper`/代理单核/限流去撞名） | `archive/2026-12-30-unify-core-domain-primitives-and-governance-contracts`（Stage 1A） | **`archived`** |
| `ARCH-10` | Stage 2 | `DataManager` 按域搬空与薄门面退场 | `archive/2026-12-31-extract-corporate-actions-domain-and-state-flow`（Stage 2A）；`archive/2026-12-31-decompose-data-manager-into-domain-services`（Stage 2B，`data_manager.py` 较 `b9365521` `38,776 -> 4,042` 行，净减 89.6%，薄门面 AST 防回流门禁锁定） | **`archived`** |
| `ARCH-11` | Stage 2 | 公司行为与复权状态流显式化（含 CNInfo LLM 拆分与参考价/股东收益基线） | `archive/2026-12-31-extract-corporate-actions-domain-and-state-flow`（Stage 2A：`corporate_actions/` 28 模块 + `cninfo_corporate_action_llm.py` `3,699 -> 265` 行拆分） | **`archived`** |
| `ARCH-12` | Stage 2 | `ResearchStorageManager` 按库/表拆窄仓储与独立迁移 | `archive/2026-12-31-split-research-and-quote-storage-repositories`（Stage 2C：`research/storage.py` `15,287 -> 1,681` 行，净减 89.0%，4 库独立 Schema Owner + 11 窄仓储 + 三重门禁空表清理工具） | **`archived`** |
| `ARCH-13` | Stage 2 | `database/operations.py`（10,239 行）按表族拆 Quote Repositories | `archive/2026-12-31-split-research-and-quote-storage-repositories`（Stage 2C：`database/operations.py` `10,233 -> 797` 行，净减 92.2%，5 大表族窄 Quote 仓储 + 双异步池隔离，§9.2 历史补记已核销） | **`archived`** |
| `ARCH-14` | Stage 4 | `scheduler/tasks.py` 与 `handlers.py` 按域拆薄适配器 | `archive/2026-12-31-decompose-scheduler-telegram-and-api-adapters`（Stage 4A：`scheduler/tasks.py` `14,019 -> 299` 行 + `scheduler/adapters/` + `scheduler/report_projector.py` + `research/futures/reporting.py` + 89 项任务分类元数据；`utils/task_manager/handlers.py` `3,759 -> 35` 行，Gate-2 跨层白名单清零为 `[]`） | **`archived`** |
| `ARCH-15` | Stage 4 | `api/routes.py` 与 `api/models.py` 按域拆路由/模型 | `archive/2026-12-31-decompose-scheduler-telegram-and-api-adapters`（Stage 4A：`api/routes.py` `5,045 -> 125` 行 + `api/models.py` `2,970 -> 74` 行 + `api/routers/`/`api/schemas/` + `research/backtest_query_service.py`，157 路径 / 141 Schema OpenAPI 0-diff） | **`archived`** |
| `ARCH-16` | Stage 3 | 6 个超 4,000 行保留型垂直域单文件拆分子包（含观测 `source_factory.py`） | `archive/2026-12-31-modularize-oversized-vertical-domain-modules`（Stage 3A：全部 6 个 >4,000L 单文件 + `source_factory.py` 拆分为 ≤1,306L 子包并移出白名单） | **`archived`** |
| `ARCH-17` | Stage 3 | 公司画像双代退场（已归档，净减 ~9.8 万行）+ `work_infra.py`（3,170 行）等保留大文件拆分与 Phase 2 架构护栏 | `archive/2026-12-29-retire-legacy-business-profile-architecture`（双代退场）；`archive/2026-12-31-modularize-oversized-vertical-domain-modules`（Stage 3A：6 个 >1,500L 保留模块全部拆至 ≤1,306L + Phase 2 防回流 AST 门禁锁定） | **`archived`** |
| `ARCH-18` | Stage 1/3 | 强类型配置 Schema、零硬编码与备份显式补全 | `archive/2026-12-30-unify-core-domain-primitives-and-governance-contracts`（Stage 1A `interests.db` 备份清单补全与旧单库备份退场）；`archive/2026-12-31-introduce-typed-config-and-remove-hardcoded-special-cases`（Stage 3B：`config/schemas/` 8 模块 Pydantic v2 强类型配置 + `config-check` + 零 `data/*.db`/零股票代码硬编码 AST 门禁） | **`archived`** |
| `ARCH-19` | Stage 3 | 消除架构骨架业务特判与制度差异策略化 | `archive/2026-12-31-introduce-typed-config-and-remove-hardcoded-special-cases`（Stage 3B：移除 `company_profile_only`、`api/app.py`/`middleware.py` 路径特判、`scheduler.py` 硬编码导入，升级为声明式 `RuntimeCapabilities`/`QuoteAPIRoute`/`lifecycle_state` 与框架纯净度 AST 门禁） | **`archived`** |
| `ARCH-20` | Stage 4 | 剩余 26 个自动任务 worker 放量 + API 5 处长任务收敛 | `archive/2026-12-31-complete-concurrency-security-api-contracts-and-sunset`（Stage 4B：全部 30/30 自动任务迁入 worker loop + `yield_checkpoint` + `submit_managed_job` + 5 处 API 长任务受控提交 + 优雅停机 + `docs/operations/worker_isolation_write_conflict_matrix.md`） | **`archived`** |
| `ARCH-21` | Stage 4 | 有界内存缓存、热点轻量化与临时产物自动回收 | `archive/2026-12-31-complete-concurrency-security-api-contracts-and-sunset`（Stage 4B：`utils/bounded_cache.py` 统一有界 LRU+TTL 改造 `_factor_cache`/`_dcf_run_cache`/`RateLimitMiddleware` + QuoteBak 自动清理校验） | **`archived`** |
| `ARCH-22` | Stage 4 | 统一认证/Scope 鉴权（灰度加固 15 个写端点）、CORS 与真实探针 | `archive/2026-12-31-complete-concurrency-security-api-contracts-and-sunset`（Stage 4B：`api/security.py` `audit_log`→`enforce` 覆盖 15+2 POST 端点 + CORS 白名单 + 动态 SQL 白名单 AST 门禁 + `/health/live` & `/health/ready` 真实探针） | **`archived`** |
| `ARCH-23` | Stage 0 | 5 项 CI 架构适应度门禁（以 `b9365521` 为棘轮基线）、修复 CI 分支与测试基线 | `archive/2026-12-30-establish-architecture-fitness-gates-and-repo-hygiene`（Stage 0A） | **`archived`** |
| `ARCH-24` | Stage 0/4 | 仓库卫生清理与终期兼容入口退场（原 W1 已归档、索引已切至本文） | `archive/2026-12-30-establish-architecture-fitness-gates-and-repo-hygiene`（Stage 0A 卫生）；`archive/2026-12-31-complete-concurrency-security-api-contracts-and-sunset`（Stage 4B：`docs/operations/stage4b_sunset_audit.md` 全量 AST 调用盘点 + 清理 11 个零引用 `scripts/dev_validation/` 一次性脚本，28/28 项全部结项） | **`archived`** |
| `ARCH-25` | Stage 1 | 主数据 universe 权威边界、去日更隐式刷主数据与 `SyncMode` 收敛 | `archive/2026-12-30-unify-core-domain-primitives-and-governance-contracts`（Stage 1A） | **`archived`** |
| `ARCH-26` | Stage 3 | 复用 `pdf/native_worker` + `nodriver_session` 建原生运行时监管 + 双进程/多 worker 边界 | `archive/2026-12-31-harden-native-runtime-dependencies-and-storage-lifecycle`（Stage 3C：`utils/native_runtime_supervisor.py` 统一监管 + `validate_deployment_topology` 多 worker 强校验 + 双进程角色锁分离 + `docs/operations/deployment_topology_runbook.md`） | **`archived`** |
| `ARCH-27` | Stage 4 | API 错误信封收敛、单一版本号与 `POST /data/validate` 处置 | `archive/2026-12-31-complete-concurrency-security-api-contracts-and-sunset`（Stage 4B：`api/errors.py` 单一 `APP_VERSION="1.2.0"` + `quote_api_error.v1` 兼容保留 `annual_report_error.v1` + `POST /data/validate` 接入真实 `DataValidator` 校验） | **`archived`** |
| `ARCH-28` | Stage 0/3 | 依赖分层去幽灵依赖、悬空日志/监控修正与磁盘容量全生命周期治理 | `archive/2026-12-30-establish-architecture-fitness-gates-and-repo-hygiene`（Stage 0A 日志）；`archive/2026-12-30-optimize-cold-startup-and-runtime-bootstrap`（Stage 0B 监控去 sleep）；`archive/2026-12-31-harden-native-runtime-dependencies-and-storage-lifecycle`（Stage 3C：`requirements/*.txt` + `pyproject.toml` 分层去幽灵依赖 + 退役 `performance_utils`/`performance_monitoring` + `utils/storage_lifecycle.py` 非阻塞 WAL/磁盘/TTL 治理） | **`archived`** |

### 9.2 移动目标例外登记表

受控核心文件默认执行“新增业务行数为零 + CI 行数棘轮只减不增”。**自 `HEAD=b9365521` 起锁定新的 CI 棘轮基线水位**（`data_manager.py` 38,776、`research/storage.py` 15,300、`scheduler/tasks.py` 14,136、`database/operations.py` 10,239、`api/routes.py` 5,061）。确因紧急生产修复或未迁移域业务需要临时向受控大文件新增业务代码的，必须在修改前在此表登记，并在对应目标阶段核销：

| 登记日期 | 受控核心文件 | 例外业务原因 | 预估净增行数 | 替代 Owner 与目标 Change | 最晚清理阶段 | 复核状态 |
|---|---|---|---:|---|---|---|
| 2026-12-29/30（历史补记） | `database/operations.py` | Stage 0 CI 棘轮上线前落地已归档三态日历准入（`f660d84f`）及官方参考价/股东收益复权模式（`13e0d6bb`/`13e1d833`） | +441 | `CalendarRepository` / `CorporateActionQuoteRepository`（`ARCH-13`） | Stage 2 | **已核销**（Stage 2C 拆出 `database/repositories/`，`database/operations.py` 降至 797 行） |
| — | *当前无新批准未核销例外* | — | 0 | — | — | — |
