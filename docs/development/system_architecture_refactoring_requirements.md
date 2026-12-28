# Quote 系统架构重构需求总纲

> **文档状态**：`current` / **唯一权威重构需求纲领**
>
> **编制日期**：2026-12-28
>
> **适用对象**：项目负责人、人工开发者及所有参与 Quote 仓库开发的 AI 代理
>
> **权威效力与替代关系**：
> - 自本文发布之日起，本文取代历史文档 [`framework_refactoring_program.md`](framework_refactoring_program.md)（2026-08-18）及 [`framework_audit_and_improvement_plan.md`](framework_audit_and_improvement_plan.md)（2026-08-17），成为后续 Quote 系统架构重构的**唯一权威需求总纲**。
> - 历史文档保留于仓库作为背景参考与历史基线，不追溯改写，不再作为新立项或验收依据。
> - 本文与长期治理规则 [`project_development_governance.md`](project_development_governance.md) 协同生效；所有后续系统重构类 OpenSpec change 必须绑定本文需求编号（`ARCH-01` ～ `ARCH-24`），并遵循本文定义的生产不变量、实施方法与验收标准。

---

## 1. 背景与现状基线（2026-12-28 实测）

Quote 已从早期单库行情下载脚本演进为覆盖 **A 股 / 港股 / 美股行情、证券主数据、权威交易日历、公司行为与复权治理、财务 PIT、估值与 DCF、行业分类、股东、公告与年报资产、全 A 股 LLM 公司画像、商品期货、外汇、特殊商品** 的本地优先量化投研数据平台。

功能持续高速交付的同时，应用架构治理长期滞后：2026 年 8 月确立的 W1–W9 改造计划因前置阻塞与缺乏自动化门禁，除 W1 文档整理停留在 `12/19`、后期补立项的 FR-18 事件循环隔离完成 `17/21` 外，**W2–W9 全部停留在 0%**，核心文件不减反增。

### 1.1 代码库体量实测基线（2026-08 vs 2026-12）

| 维度 / 核心对象 | 2026-08 基线 | 2026-12 当前实测 | 净变化 | 关键结构事实 |
|---|---:|---:|---:|---|
| 生产 Python 总量（不含 `tests/`） | ~330,000 行 | **433,525 行** | **+103,525 行 (+31%)** | `research/` 达 246 文件 / 256,556 行；`tests/` 达 547 文件 / 285,866 行 |
| `data_manager.py` | 38,439 行 / 433 方法 | **39,856 行 / 438 方法** | **+1,417 行** | 73 方法 >100 行；公司行为/复权占 **47.2%**（18,715 行），研究占 18.8%，行情/主数据/缺口仅占 15.6% |
| `research/storage.py` | 14,190 行 / 247 方法 | **15,300 行 / 232 方法** | **+1,110 行** | 36 方法 >100 行；`_create_tables` 单方法 2,131 行，`_migrate_tables` 375 行 |
| `scheduler/tasks.py` | 13,414 行 / 111 方法 | **14,803 行 / 115 方法** | **+1,389 行** | 另有 66 个模块级函数（12 个 >100 行）；`05_scheduler.json` 含 94 job（启用 67 / 自动运行 30 / 手工 42） |
| `database/operations.py` | 9,716 行 / 158 方法 | **9,798 行 / 162 方法** | **+82 行** | 27 方法 >100 行，单类承担 `quotes.db` 全部主数据、日历、行情、复权与公司行为 CRUD |
| `api/routes.py` + `api/models.py` | 4,827 行（路由） | **5,039 行路由 + 2,962 行模型** | **+212 行（路由）** | 虽已拆出公告资产与公司画像两个独立路由文件，主路由仍集中 150 个函数 |
| 公司画像双代并存 | 46 文件 / 37,260 行 | **104 文件 / 127,611 行** | **+90,351 行** | `business_profile_*.py`（46 文件 / 46,215 行）+ `company_profile/`（58 文件 / 81,396 行）占全仓 **29.4%**，含 15,039 行的遗留规则巨石 `core_evidence_selection.py` |
| 非受控万行级垂直域单文件 | 局部存在 | **7 个超 4,000 行巨石** | 持续膨胀 | `special_commodity_market_data.py`（10,969 行）、`futures_market_data.py`（10,098 行）、`direct_reading.py`（5,901 行）、`stage5_provider.py`（5,195 行）、`official_futures.py`（4,499 行）、`professional_dcf.py`（4,142 行）、`fx_market_data.py`（4,011 行） |
| Telegram 交互与运维入口 | — | **`utils/task_manager/handlers.py` 3,798 行** | — | 单类 72 方法（11 个 >100 行），且仍含 3 处 `create_subprocess_exec` 脚本旁路 |
| 仓库与流程积压 | 89 未归档 | **19 个在途 OpenSpec + 5 个 `.worktrees/`** | 已归档 82 项 | 另有根目录 6 个现场 `test_*.py`、空 `CLAUDE.md`、54 个 `scripts/dev_validation` 脚本、`.github/workflows/test.yml` 分支指向旧 `main/develop` 而非 `master` |

### 1.2 透过表象看到的五大深层结构根因

过去的问题清单多聚焦于“文件大、重复多”，但更深层地看，**现有几乎所有痛点都源于以下五个共同母因**：

1. **隐式全局单例（Service Locator）泛滥与组合根（Composition Root）缺失**：  
   模块顶层直接实例化 `config_manager`、`db_manager`、`database_operations`（`auto_initialize=True`）、`data_manager`、`scheduled_tasks`、`task_scheduler`，全仓各处直接 `from data_manager import data_manager`。这同时导致：① import 期不可控副作用与极慢冷启动；② 模块边界被彻底击穿；③ 单元测试必须 mock 半个系统；④ `DataManager` 被迫成为全局依赖垃圾桶。
2. **数据读面（Query Plane）与数据生产面（Ingestion/Control Plane）混装**：  
   Quote 既承担低延迟只读研究/回测 API，又承担重 I/O、多外部源、长耗时的定时同步与重建任务。两面共用同一套 `DataManager.initialize()` 启动路径、部分共享事件循环甚至在 HTTP 请求热路径做建表检查，造成“只读 API 启动也要串行连 10 个行情源并写主数据”“长对账任务阻塞 API/Bot”等结构性冲突。
3. **纵向业务切片“只建不收”，共享原语未回流、退役路径未清理**：  
   多轮 OpenSpec 切片高效交付了局部业务，但新路线落地后，旧路线（如 46 个 `business_profile_*`、M4/Stage4/Stage5 规则文件、旧备份/旧缺口脚本）因存在极细的底层工具耦合而整片滞留，造成“新旧同堂、认知爆炸”。
4. **策略/配置与控制流混写，导致硬编码与特例补丁蔓延**：  
   全仓检出 85 处硬编码交易所列表 `['SSE', 'SZSE', ...]`、30+ 处硬编码 `data/*.db`、5 处违例 `/tmp` 路径、90+ 处散落探测/回放股票代码、28 个命名不统一的环境变量、41 个散落 `get_nested` 路径；同时出现 `company_profile_only=True`、`"annual-report" in path` 特例异常/鉴权、`scheduler.py` 业务退役特判等控制流补丁。
5. **治理停留在纸面软约束，缺少自动化适应度门禁（Fitness Functions）**：  
   缺少 CI 反向依赖拦截、核心文件行数棘轮、冷启动预算检测与绿灯测试基线，导致业务迭代期架构债务必然复发；且原 W1–W9 将繁琐的文档/归档工作作为强前置，阻塞了高价值代码切片启动。

---

## 2. 必须保留的存量成熟资产与重构边界

**重构不是推倒重来，而是面向长期演进的结构收口与能力提纯。** 以下存量设计已经过长期生产验证，属于 Quote 的核心工程优势，**重构过程中必须完整保留并持续强化**：

### 2.1 十大必须保留的成熟架构优势

| 序号 | 成熟资产 | 现状位置与价值 | 重构中的保护要求 |
|---|---|---|---|
| 1 | **按数据域物理隔离的多 SQLite + WAL 存储布局** | `quotes.db`、`research.db`、`financials.db`、`valuation.db`、`interests.db`、`futures.db`、`fx.db` 独立隔离，写锁互不干扰、单库故障隔离、备份粒度清晰 | **绝不合并数据库**，不改变数据库文件路径、canonical 表结构与核心业务主键 |
| 2 | **API / Task 双异步连接池与 NullPool Worker-Safe 设计** | `database/connection.py` 隔离 `api_async_engine`（连接池）与 `task_async_engine`（`nullpool`，每次 checkout 绑定使用方事件循环），防止任务占满 API 连接 | 完整保留双 workload 语义与 `db_workload_context` 隔离边界 |
| 3 | **长任务 Worker 事件循环隔离与协作取消机制（FR-18）** | `utils/worker_context.py` + `scheduler/scheduler.py` 实现独立线程事件循环、Telethon 主循环 marshalling、`/stop`、心跳与 `yield_checkpoint` | 保留并扩大覆盖面，补齐剩余重任务放量与 API 长任务收敛 |
| 4 | **配置驱动的调度器与任务依赖 DAG** | `config/05_scheduler.json` + `scheduler/dependencies.py` 支持声明式定时、手动任务、`max_instances`、上下游依赖执行与 Telegram 运维管理 | 保留 APScheduler、所有现有 `job_id`、调度时间、DAG 依赖及启用状态集合 |
| 5 | **统一公共 LLM 双池路由网关** | `utils/llm/` 具备双池路由、加权分发、自适应拥塞控制、RPM 配额与预算上限管控 | 保持唯一公共 LLM 调用出口地位，禁止任何模块绕过网关直连模型 HTTP |
| 6 | **共享 HTTP/TLS 传输层与自适应源退避** | `utils/http_transport.py`（源级 CA/TLS 校验、重试）与 `utils/adaptive_throttle.py`（429/限流自适应冷却） | 保留并推广为统一配置入口，不强行合并异步 `aiohttp` / 同步 `requests` / LLM `httpx` |
| 7 | **严谨的金融时间语义与权威治理体系** | 财务 PIT 可得日、`AdjustmentEngine` + Canonical 三源复权因子选择/晋升、多数据源主备路由与降级容错、港股/A 股/期货官方主数据治理 | **最高优先级不变量**：重构不得改变复权、交易日、可得日、退市生命周期与回测时点口径 |
| 8 | **Phase 1 公司画像 LLM-led 主链与衍生只读索引范式** | 5,275/5,275 全覆盖 V3 JSON 作为唯一事实源，`company_profile_read_index.sqlite3`（WAL）作为毫秒级可重建只读索引，子进程 GPU OCR 隔离 | 完整保留 5,275 家成果与“事实源 + 可重建衍生索引”优秀模式，并将其推广为全站存储范式 |
| 9 | **已收敛的统一公告获取与共享年报资产服务** | `research/announcements/` + 已瘦身的 `research/announcement_assets/`（含独立路由 `api/announcement_asset_routes.py`） | 保持单一公告获取与共享年报资产 owner，不再新增平行公告下载器 |
| 10 | **统一在线 SQLite 备份与 OpenSpec 契约文化** | `scheduler/database_backup.py`（限速分片在线备份 + 完整性校验 + 留存轮转）及完善的单元/契约测试积累 | 保留统一在线备份引擎（补全 `interests.db` 显式清单），清理旧单库备份遗留方法 |

### 2.2 明确的非目标（防过度工程红线）

- **不拆分微服务**，不引入消息队列（Kafka/RabbitMQ）、分布式注册中心或独立网关服务；继续保持单机本地优先的**清晰模块化单体**；
- **不合并现有 SQLite 数据库**，不强行将研究域同步 `sqlite3` 改写为全仓 ORM；
- **不强行统一不同协议与并发模型的客户端**（`aiohttp` / `requests` / `httpx` 按场景共存，只统一配置与治理语义）；
- **不建设空泛的“通用平台框架”**（如全局血缘平台、通用 Ingestion SDK、Schema Registry、全平台数据质量评分系统）；任何共享抽象必须满足“**至少 2 个当前真实生产调用方语义一致且抽取后可删除真实重复代码**”；
- **不改变既有对外功能、业务数据口径与投资研究语义**；所有对外 API 契约、CLI 命令、Telegram 命令和定时任务行为默认保持向后兼容；
- **不以行数达标为目的进行机械拆文件**，禁止制造大量只有一两个薄函数的碎片文件。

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
│  HttpTlsConfig | AdaptiveThrottle | LlmGateway | PdfArtifacts | Logging │
│  WorkerContext & yield_checkpoint | ExecutionResult & ReportProjector   │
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
  ├── repository.py      # 所属库/表的纯 SQL/ORM 持久化与 schema/migration owner
  ├── providers/         # 上游数据源协议与原始字段解析（source-specific，不拥有写库权）
  ├── read_service.py    # 本地只读查询与输出投影（供 API/研究/回测复用，无联网写库）
  ├── service.py         # 权威应用命令服务（唯一写入 owner、编排、幂等、水位更新）
  └── state_machine.py   # （仅多阶段域需要，如公司行为、公司画像）显式状态流转定义
```

### 3.3 重构后系统的 12 项质量硬标准

以下 12 项标准覆盖系统的整体性、完整性、复用性、可扩展性、轻量化、可配置性、易读性、易操作性、去硬编码、去特殊处理、去多余路径及性能/安全/鲁棒性/资源效率，全部转化为可验证约束：

| # | 质量维度 | 核心架构要求 | 明确禁止的反模式 | 量化/可验证验收标准 |
|---|---|---|---|---|
| 1 | **整体性** | 五层单向依赖、显式组合根装配、模块边界严格按业务能力与数据所有权划分 | 生产代码 import `scripts/`；域服务 import 全局 `data_manager`；循环依赖靠函数内临时 import 掩盖 | 架构依赖测试（CI）100% 通过；0 处生产→脚本反向依赖 |
| 2 | **完整性** | 全业务域、全数据生命周期（采集→校验→幂等写→水位日志→只读读→备份恢复）纳入统一架构视图，明确“权威事实源 / 可重建衍生索引 / 可清理临时态”三层归属 | 存在未登记的第二查询链（如请求内裸建 Store）或漏进备份清单的生产库（如 `interests.db`） | 全域 100% 生产表、API 端点、调度 job、备份对象在架构清单与代码中一一对应 |
| 3 | **通用模块可调用性** | 8 大跨域原语（配置、证券标识、交易日历端口、SQLite 连接助手、HTTP/TLS 配置、LLM 网关、PDF/OCR 资产提取、协作取消与任务报告）独立封装、窄接口、无全局门面寄生 | 调用单个共享能力（如代码规范化、PDF 解析、LLM 调用）时隐式拉起 `DataManager` 或初始化无关数据库 | 任意共享原语可独立 import 并零副作用运行；单测无需构造 `DataManager` |
| 4 | **后续功能易于扩展性** | 遵循开闭原则：新增数据源只需实现 Provider 并注册配置；新增业务域/API/调度任务只需新增域子包与注册表条目（如支持公司画像 Phase 2 增量演进与行业增强） | 新增一个业务能力必须修改 `data_manager.py` / `api/routes.py` / `scheduler/tasks.py` 主干代码 | 新增典型域或数据源对既有核心控制文件修改行数为 0（注册表声明除外） |
| 5 | **代码文件轻量化** | 生产 Python 文件职责单一、体量可控；巨石按业务与角色内聚拆分，同步反对过度碎片化 | 放任 5,000～40,000 行巨石继续增长，或把小逻辑拆成数十个仅 20 行的琐碎文件 | 生产模块目标 **≤800 行**、警戒线 **1,200 行**、硬上限 **1,500 行**；单类 **≤30 方法**；单函数 **≤80 行**；历史大文件纳入 CI 棘轮只减不增 |
| 6 | **变量可配置性** | 所有环境差异、路径、超时、重试、并发度、批大小、缓存上限、限流阈值、功能开关全部纳入强类型配置 Schema；统一 `QUOTE_*` 环境变量覆盖层；启动 Fail-Fast 校验 | 业务代码散落 `get_nested("a.b.c", 魔数)`；同一配置在两个文件重复定义并靠运行期深合并告警；密钥混入 JSON 模板 | 全部配置由强类型模型承载；启动前一键校验配置合法性；密钥 100% 经 `.env`/环境变量注入 |
| 7 | **杜绝硬编码** | 消灭代码内硬编码路径（含 `/tmp` 与 `data/*.db`）、交易所默认列表、探测/回放股票代码、固定 URL/超时/批大小与魔术字符串 | 在业务函数默认参数写死 `['SSE', 'SZSE', 'BSE']`、写死 `/tmp/py-yfinance`、在通用模块写死特定样本代码如 `300750.SZ` | 静态扫描生产代码 `/tmp` 硬编码为 **0**；非文档/非测试路径样本标的硬编码为 **0**；数据库路径 100% 来自配置 |
| 8 | **杜绝特殊处理** | 通用控制流（启动、路由异常、中间件鉴权、调度加载）保持领域无关；不同市场/资产/业务的真实制度差异通过 **Policy / Registry / 配置声明** 表达 | `main.py` 写死 `company_profile_only=True`；`api/app.py` 用 `"annual-report" in path` 截获异常；`scheduler.py` 硬编码导入特定业务退役名单 | 启动、调度、API 骨架零特定业务名字符串特判；新老业务遵循同一注册/错误/鉴权协议 |
| 9 | **杜绝多路径冗余** | **单一权威执行链 + 唯一写入 owner**；明确区分并保护**正当冗余**（多源主备容错与降级、LLM 多池路由、多份在线备份）与清除**有害冗余**（同一业务动作多套互不等价的实现） | 同一缺口修复逻辑在脚本、DataManager、Scheduler 各写一套；Telegram subprocess 绕过调度；两代画像与旧规则文件共存 | 同一业务动作从 CLI/API/Scheduler/Telegram 触发全部汇聚至同一应用服务，产出等价写入与报告 |
| 10 | **易读性** | 模块命名准确反映现行职责；多阶段复杂流程有显式状态机模块；清除所有零调用死代码、历史阶段性实验文件与过期注释 | 生产域任务仍叫 `*_shadow_sync`；两个无关类同名 `RateLimiter`；15,000 行退役规则文件仍留在主包顶层导出 | 无已确认零调用僵尸模块；核心多阶段域（公司行为/财务/画像）均有单一可读状态流入口 |
| 11 | **易操作性与可观测性** | 多入口参数一致且支持 `dry_run`；统一结构化 `ExecutionResult`；全链路贯通 `request_id`/`run_id` 日志上下文；提供真实 `liveness` 与 `readiness` 探针 | `/health` 永远静态返回 `"healthy"` 掩盖故障；不同入口参数格式与错误码互不兼容；任务卡死无心跳或无法 `/stop` | 全任务支持统一状态查询、进度心跳与可预期停止；API 提供区分存活与依赖就绪的探针 |
| 12 | **性能、安全、鲁棒性与资源高效** | **性能**：毫秒级 CLI 启动、秒级只读 API 冷启动、热路径零 DDL、财务对账低读放大；**资源**：进程内缓存全部有界 LRU/TTL、控制 WAL 体积与临时文件自动回收；**安全与鲁棒**：统一声明式认证/Scope 鉴权、收紧 CORS、Fail-Closed 金融日历、长任务与高危原生库隔离、优雅停机零半写 | API 启动串行连 10 个行情源并跑 2 次初始化；HTTP 请求内调 `store.initialize()`；`_factor_cache`/`_dcf_run_cache` 无容量上限；两套割裂鉴权并存；默认 `CORS ["*"]` 开放写接口；裸 `except:` 吞异常 | `main.py --help` **<0.5s**；纯 API 冷启动 **<2s**（零外部网络依赖）；API 长任务期间健康/读接口 **P95 <500ms**；无界内存缓存清零；裸 `except:` 为 **0** |

---

## 4. 全量架构重构需求清单（`ARCH-01` ～ `ARCH-24`）

本清单整合原 `FR-01`～`FR-18` 的有效需求，并补齐冷启动、公司画像双代退场、万行垂直域拆分、配置与去硬编码、去特殊处理、资源安全与自动化门禁等深层需求。

### 主题 A：冷启动性能与运行时装配（新增最高性价比专项）

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-01** | 新增 | `main.py` 顶层导入全仓（API+调度+Telegram+DataManager）；`database/operations.py` import 即 `auto_initialize=True` 建引擎跑 DDL；`source_factory.py` 顶层导入全部 10 个数据源及其重型库（`akshare`/`yfinance`/`baostock`/`pytdx`/`pandas`）。 | 彻底消除模块 import 期 I/O、建库、建连与重型三方库级联副作用；各入口只导入自身所需子系统。 | 1. 移除 `database/operations.py`、`data_manager.py`、`scheduler/tasks.py`、`scheduler/scheduler.py` 模块级自动初始化；<br>2. `main.py` 按子命令延迟导入（`api` 不拉 `scheduler`/`telethon`，`scheduler` 不拉 `fastapi`）；<br>3. `DataSourceFactory` 按源名映射延迟导入具体源类。 |
| **ARCH-02** | 新增 | `main.py api` 与 `main.py full` 先执行 `data_manager.initialize()`，uvicorn 进入 `api/app.py` `lifespan()` 后**重复执行第二次**；`DataManager.initialize()` 无幂等保护，导致 4 个研究库及期货/外汇/商品存储全量重建并二次写入。 | 建立显式 **Runtime / Composition Root**，区分 `ApiRuntime`（纯只读）、`SchedulerRuntime`、`CliRuntime`、`WorkerRuntime` 四类最小装配视图；所有初始化严格幂等且支持优雅关闭。 | 1. 引入轻量 `runtime/bootstrap.py` 统一管理生命周期与依赖注入，取代隐式全局单例；<br>2. 为过渡期 `DataManager.initialize()` 立刻加幂等锁与模式参数（`readonly_api` vs `full_sync`），消除双初始化。 |
| **ARCH-03** | 新增 | `DataSourceFactory.initialize()` 启动期对 10 个启用的 `source × region` 串行联网探活/登录（TDX IP 探测最长 8s、Baostock 登录最长 30s、AkShare 重复探活两次、Yahoo 直连+网关二次探测），导致纯只读 API 和离线本地命令均被外部网络卡死。 | **读面与外部行情源启动彻底解耦**：纯 API/只读查询/本地研究任务启动期零外部网络请求；需要行情源的同步路径支持按需懒初始化或带总预算的后台并发预热。 | 1. 拆分“源配置注册（纯内存、毫秒级）”与“源连接激活（按需首次使用或独立健康检查触发）”；<br>2. 同一底层源（如 AkShare）跨市场共享连接探活状态，禁止重复探活；<br>3. 失败源按源级熔断降级，不阻塞整体应用启动。 |
| **ARCH-04** | 新增 | 每次启动对 `research.db`/`financials.db`/`valuation.db`/`interests.db` 串行执行 2,131 行建表 + 375 行迁移 + 旧公告清理检查；启动期对期货/外汇/商品库执行主数据 upsert 写库；`api/routes.py` 的 `_backtest_*_store()` 在**每次 HTTP 请求**中重复执行 `store.initialize()`。 | Schema 迁移实现版本号快速短路（版本匹配即 O(1) 跳过全表扫描）；进程启动期默认不做主数据写入；HTTP 请求热路径零 DDL / 零建表调用。 | 1. 为各 SQLite 库引入统一 `schema_meta(version, migrated_at)` 短路检查；<br>2. 将期货/外汇/商品启动期 seed 同步移出 `ApiRuntime`，仅由显式初始化命令或定时主数据任务触发；<br>3. 回测只读 Store 改为 `ApiRuntime` 启动装配一次、全程只读复用。 |

### 主题 B：单一权威执行链、依赖方向与共享原语

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-05** | FR-01 / B1 / B2 / C7 | 缺口检测/修复存在 CLI、API、DataManager、Scheduler、2 个独立脚本及 Telegram `create_subprocess_exec` 多条互不等价链；日更/指定日补数/回补参数与 universe 语义未形成单一合同。 | 建立唯一行情维护应用服务（`QuoteMaintenanceService` / `GapRepairService`），统一 `daily` / `target_date` / `range` / `historical` / `gap_repair` 命令合同；彻底移除 Telegram 生产 subprocess 旁路。 | 1. 从 `DataManager` 抽出权威命令服务，共用 canonical 标识、权威日历、源路由、保存验证与结构化报告；<br>2. `scripts/find_gap_and_repair.py`、`smart_fill_gaps.py`、`audit_tdx_factors.py` 改为薄参数适配器；<br>3. Telegram 改为统一调度/应用服务调用，纳入互斥与 `db_workload_context("task")`。 |
| **ARCH-06** | FR-02 / A5 | 生产模块存在 **8 处反向 import `scripts/`**（`data_manager.py` 4 处、`financial_disclosure_incremental_sync.py` 1 处、`financial_statement_maintenance_repair.py` 3 处），脚本改动会直接污染日更与对账。 | 生产代码对 `scripts/`、`tests/`、`openspec/` 的反向依赖归零，并通过 CI 静态门禁永久锁死。 | 将被生产调用的覆盖率审计、manifest 构造、回填函数迁入 `research/` 对应正式服务模块（如 `research/financial_coverage.py`），原脚本改为薄封装或随退场删除。 |
| **ARCH-07** | FR-03 / C1 | `base_source.py`、`listed_broker_dealer_scope.py`、`announcement_assets/models.py`、`company_profile/operations.py`、`business_profile_llm.py` 等至少 6+ 处各自规范化证券代码，存在 `.SSE/.SH`、`.BSE/.BJ`、`.HKEX/.HK` 混用与静默空查风险。 | 建立唯一结构化证券标识 `InstrumentKey(symbol, exchange, market)` 与边界编解码器，兼容既有 `.SH/.SZ/.BJ/.HK/.US` 数据库主键而不做全库迁移。 | 升级 `utils/code_utils.py` 为唯一 canonical 身份与各上游别名 renderer（TDX/BaoStock/Tencent/AkShare/Yahoo/CNInfo），全仓替换为单一入口并配全市场表驱动契约测试。 |
| **ARCH-08** | FR-04 / C4 | `utils/date_utils.py` 的 `DateUtils.is_trading_day` 与 `scheduler/tasks.py` 仍可回退到 `holidays` 包启发式判断，调休日或交易所临时休市易造假缺口或误写入。 | 落地股票交易日历**三态语义**（明确休市 / 日历缺项 / 读取失败），写入、缺口与日更决策只读权威库日历并严格 **Fail-Closed**，禁止启发式参与生产写入。 | 结合在途 `define-equity-trading-calendar-status`，定义统一 `CalendarPort` 接口形状（保留股票/期货/外汇/商品各自业务规则），移除写路径对启发式日历的回退；启发式仅限展示或明确降级诊断。 |
| **ARCH-09** | FR-11 / C2 / C3 / C6 / C8 / C10 | 四个 `*StorageManager` 与 `AnnouncementAssetRepository` 重复连接/WAL/timeout/只读 URI 逻辑；`proxy_patch_bootstrap.py` 与 `proxy_patch_runtime.py` 两份安装器且在 5 处顶层重复调用；API 与数据源两个类同名 `RateLimiter`；各域日期解析参差不齐。 | 只抽取经证实语义一致（≥2 真实调用方）的窄技术原语，不建万能基类或强制统一客户端。 | 1. 抽窄 `SqliteStoreHelper`（连接、WAL、`busy_timeout`、只读 URI、`schema_meta`、协调写门）；<br>2. 代理补丁提炼唯一纯安装核心，保留轻量入口避免提前拉入重依赖；<br>3. 重命名 API 限流器消除 `RateLimiter` 撞名；<br>4. 统一代理/TLS/CA/超时配置入口供 `aiohttp`/`requests`/`httpx` 共用；<br>5. 复用严格基础日期解析器，保留带金融语义（报告期/可得日/交易日）的薄边界函数。 |

### 主题 C：核心巨石拆分与垂直域轻量化

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-10** | FR-06 | `data_manager.py` 39,856 行、438 方法、73 个超 100 行，横跨全部业务域，是全仓最大耦合源。 | 按域渐进搬空业务实现，将 `DataManager` 收敛为极薄的兼容门面（仅转发并标明退场期限），最终随调用方迁移归零而退出或只留极简行情装配。 | 按“先易后难、先大头后长尾”分批纵切：公司行为与复权（47.2%）→ 研究只读查询 → 行情维护与缺口 → 研究各域同步 → 公告资产装配；每批迁出必须净删旧实现并挂 CI 行数棘轮。 |
| **ARCH-11** | FR-10 / B3 / D2 | 公司行为与复权占 `DataManager` **18,715 行（47.2%）**，外加 `data_sources/cninfo_*` 11 个文件及 15+ 个调度 job，阶段状态流隐含在函数名与 job 名中，新老开发者难以迅速确认 canonical 因子口径。 | 显式建立 `Observation → Resolution(LLM/Rule) → Review → Canonical Selection/Promotion → Factor Rebuild/Read` 权威状态流与独立应用服务包；保持现有 TDX/CNInfo/Canonical 表语义与查询口径 100% 等价。 | 新建 `corporate_actions/`（或 `research/corporate_actions/`）域包，Provider 仅保留上游公告/TDX 协议解析，状态流与应用服务接管千行编排方法，调度 job 退化为阶段触发器。 |
| **ARCH-12** | FR-07 | `research/storage.py` 15,300 行、232 方法，单类跨 `research.db`/`financials.db`/`valuation.db`/`interests.db` 四库；`_create_tables` 单方法 2,131 行。 | 保留多库隔离、连接路由 scope 与写协调器，按库与表 owner 拆分为窄 Repository（financial、valuation、industry、shareholder、interests、ingestion 等）与独立 Schema/Migration Owner。 | 依托已有的 `FinancialStatementStorageRepository` 范式逐域外迁，拆出独立建表/迁移模块并接入 `ARCH-04` 版本短路；`ResearchStorageManager` 过渡期仅聚合委托，旧方法登记退出清单。 |
| **ARCH-13** | FR-16 | `database/operations.py` 9,798 行、162 方法，单类承担 `quotes.db` 全部主数据、日线行情、交易日历、复权因子与公司行为操作，此前未纳入拆分清单。 | 按表族拆分为窄 Quote Repositories（`InstrumentRepository`、`DailyQuoteRepository`、`CalendarRepository`、`CorporateActionQuoteRepository`、`WatermarkRepository`），共享连接与 workload 上下文管理。 | 与 `ARCH-05`/`ARCH-11` 同步按表族拆出，原 `DatabaseOperations` 仅保留过渡聚合委托，新服务只注入所需窄 Repository，消除巨型类认知负担。 |
| **ARCH-14** | FR-08 / A3 | `scheduler/tasks.py` 14,803 行（`ScheduledTasks` 类 9,951 行 + 66 个类外函数），混杂参数解析、千行回补循环与 Telegram 报告排版；`utils/task_manager/handlers.py` 3,798 行 / 72 方法。 | 按域拆为轻量 task adapter（`quotes`、`master`、`corporate_actions`、`financials`、`research`、`market_data`、`operations`）与独立 `ReportProjector`；同步按命令域拆分 Telegram handlers。 | 1. 业务循环全部先进入应用服务，绝不机械搬进 adapter；<br>2. 类外模块级任务函数一并纳入迁移清单；<br>3. 为 94 个 job 建立统一分类元数据（`prod_daily` / `prod_weekly` / `manual_ops` / `retired`），不改 `job_id` 与调度表。 |
| **ARCH-15** | FR-09 | `api/routes.py` 5,039 行 / 150 函数、`api/models.py` 2,962 行，大量路由直调 `data_manager.get_research_*` 且混入回测 Store 直连逻辑。 | 按业务域拆分路由模块与 Pydantic 模型（`quotes`、`instruments`、`corporate_actions`、`financials`、`research`、`backtest_data`、`market_data`、`system`）；回测 Store 收口为正式 `BacktestQueryService`。 | 路由函数只负责参数校验、鉴权、调只读 `QueryService`/受控 `CommandService` 和响应映射；`api/routes.py` 仅留 router 装配与兼容导出，零破坏现有 URL/字段/状态码契约。 |
| **ARCH-16** | 新增 | 除五大核心文件外，垂直域单文件已集体膨胀为巨石：`special_commodity_market_data.py`（10,969 行）、`futures_market_data.py`（10,098 行）、`fx_market_data.py`（4,011 行）、`official_futures.py`（4,499 行）、`professional_dcf.py`（4,142 行），将存储、10+ 个上游 provider、治理、同步全塞单文件。 | 将上述超重单文件按 §3.2 标准骨架拆分为域子包（`storage` / `providers/` / `governance` / `service` / `read_service`），彻底分离协议解析、存储读写与业务编排。 | 保留包级 `__init__.py` 兼容导出平滑过渡，先拆 `special_commodity` 与 `futures` 两大万行文件，复用 `ARCH-09` 的 `SqliteStoreHelper`，同步修复期货基线测试（`FUT-QUALITY-001`/`FUT-CALENDAR-002`）。 |

### 主题 D：公司画像双代架构收口与全仓减负（新增专项）

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-17** | 新增（深化原 D1） | `business_profile_*.py`（46 文件 / 46,215 行）与 `company_profile/`（58 文件 / 81,396 行）双代共存，占全仓 **29.4%**。经 AST 依赖分析：虽已进入 Phase 1 结项状态，但现行主链仍借用 3 个旧文件（`business_profile_pdf_artifacts.py`、`business_profile_async_production.py`、`business_profile_production_operations.py`）和 `stage5_provider.py` 中的少量基础设施符号，把 30+ 个旧文件及 15,039 行的无 LLM 规则巨石 `core_evidence_selection.py` 连带拖入可达链。 | 完成公司画像双代收口，净清理 **~65–70 个过时文件（约 8.5–9.5 万行代码）**，收敛为约 15–18 个精简清晰的 Phase 1 权威模块，为 Phase 2 年度滚动增量更新奠定轻盈底座；**严格保护** 5,275 家已审 V3 JSON、`company_profile_read_index.sqlite3`、官方 PDF 与历史库表行。 | 分三步零风险退场：<br>**Step 1（立即删死代码）**：删除经 AST 证实零生产可达的 23 个文件（`business_profile_*` 10 个 / 5,256 行 + `company_profile/` 13 个 / 19,178 行，含 `shadow_batch*`、实验切片、benchmark）；<br>**Step 2（抽离共用原语切断耦合桥）**：将 `business_profile_pdf_artifacts.py` 归位为共享 PDF/OCR 资产模块；从 `async_production`、`production_operations`、`stage5_provider` 抽离 5–8 个真在用工具（工作仓、共享资产注册、网关适配器）；确认老 `/business-profile` 兼容端点处置方案；<br>**Step 3（整批退役旧代并拆分现行大文件）**：整批删除其余约 33 个旧 `business_profile_*`、15,039 行 `core_evidence_selection.py`、`stage5*`/`m4_*`/`stage4_*` 以及已退役的 5 个旧调度壳方法；拆分 `direct_reading.py`（5,901 行）等现行偏大文件。 |

### 主题 E：强类型配置体系、杜绝硬编码与消除特殊处理

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-18** | 新增 | 生产代码中散落 85 处硬编码交易所列表、30+ 处硬编码 `data/*.db`、5 处违例 `/tmp`、90+ 处探测/回放股票代码；`config_manager` 含 41 个散落 `get_nested` 魔术路径、`futures_config`/`fx_config` 重复镜像合并逻辑与 28 个命名不统一的环境变量；`database_backup_config.databases` 显式清单遗漏 `interests.db`。 | 建立**强类型、单一真源、启动 Fail-Fast 校验**的分域配置体系；全仓业务与基础设施变量可配置化，生产代码零硬编码；密钥与普通配置严格分离；备份配置显式覆盖全部生产库并清晰区分衍生索引与资产目录。 | 1. 基于 Pydantic/dataclass 为全部 14 份分文件配置建强类型 Schema，启动即校验类型/必填项/路径合法性，废弃散落 `get_nested` 与重复镜像桥；<br>2. 统一环境变量规范为 `QUOTE_<DOMAIN>_<KEY>`，通过映射层兼容历史变量并输出弃用告警；<br>3. 清理全部 `/tmp` 硬编码（统一走 `TMPDIR`/`QuoteBak`）、收口默认交易所/探测标的/超时/重试/批大小到配置与策略表；<br>4. `04_database.json` 显式补列 `interests.db`，并下线遗留 `backup_config` / `DataManager.backup_data`。 |
| **ARCH-19** | 新增 | 控制流中散落多处业务特判：`main.py` 的 `company_profile_only=True`；`api/app.py` 与 `api/middleware.py` 通过 `"annual-report" in path` 截获异常与鉴权；`scheduler/scheduler.py` 硬编码导入 `is_retired_operator_entry` 过滤特定任务；各域在通用循环内写特定标的/市场特判。 | **架构骨架零业务特判**：启动、API 异常处理、鉴权、调度加载均由标准声明式协议驱动；市场制度差异（A 股/港股/双柜台/期货夜盘）全部数据化、策略化。 | 1. 以 `ARCH-02` 的运行时视图能力集（`required_capabilities`）替代 `company_profile_only` 特例；<br>2. API 路由通过显式 `RouteErrorProfile` / 依赖注入声明错误模型与权限 Scope，删除字符串路径匹配；<br>3. 任务生命周期状态（`active` / `manual_only` / `retired`）成为 `JobConfig` 一等字段，调度器不再导入业务模块做特判；<br>4. 清理通用模块内残留的特定公司回放硬编码。 |

### 主题 F：并发性能、资源效率、安全鲁棒性与自动化护栏

| 需求 ID | 原映射 | 现状痛点与实测证据 | 重构目标与具体要求 | 解决思路与实施要点 |
|---|---|---|---|---|
| **ARCH-20** | FR-18 扩展 | 30 个自动调度任务仅 5 个切入 worker 事件循环，且生产实测回放与停机安全验证尚未收尾；`api/routes.py` 仍有 5 处直调 `data_manager.run_*` 长任务运行在 FastAPI 上下文；财务对账存在读放大与长耗时风险；四种长任务执行机制缺乏统一边界。 | 完成长任务执行隔离全链路闭环：调度重任务全面审计放量、API 触发长任务收敛、财务对账读放大消除；明确三层执行分工（轻量主循环 / 同步重任务 worker loop / 高危原生库受控子进程）。 | 1. 优先闭环 `isolate-long-tasks-from-api-event-loop` 剩余观测验收与 `accelerate-financial-readiness-queries` / `cut-financial-reconciliation-read-amplification`；<br>2. 将 `api/routes.py` 中 5 处数据生产触发端点改为提交至统一调度/异步作业管理器，禁止在 HTTP 请求上下文直接跑重同步；<br>3. 逐批审计剩余 25 个自动任务并切换 `run_on_main_loop=false`。 |
| **ARCH-21** | 新增 | `_factor_cache`、`_dcf_run_cache`、`RateLimitMiddleware.request_counts` 等进程内状态缺少容量上限与主动淘汰；轻查询路径不必要构造 `pandas.DataFrame`；跨库 `attach_quotes_db` 锁传导风险；临时产物清理依赖人工。 | 全面实现**有界资源使用与低开销运行**：所有进程内缓存有界可控、SQLite 连接与 WAL 体积受控、CPU/内存热点按需轻量化、临时目录与外部配额全程可观测可回收。 | 1. 为全部进程内缓存统一施加最大条目/字节上限与 TTL+LRU 淘汰，定期清理过期限流桶；<br>2. 轻量 API 列表查询直接流式字典投影，减少无必要 `pandas` 拷贝；<br>3. 统一 SQLite `busy_timeout`、WAL 自动 checkpoint 阈值与 finally-close 工厂；<br>4. 所有临时产出强制走 `QuoteBak` 且单任务成功即清理，严控 LLM/外部 API 配额预算。 |
| **ARCH-22** | 新增 | 鉴权割裂：`api/middleware.py` 的 `AnnualReportTrustedIdentityMiddleware` 与 `api/company_profile_routes.py` 的 `QUOTE_COMPANY_PROFILE_TASK_TOKEN` 各行其是，而其他管理/写入类 API 缺乏统一认证边界；默认 `cors_origins: ["*"]`；`utils/tgbot.py` 存在裸 `except:`；`/health` 永远静态返回 `"healthy"`。 | 建立统一、最小权限、可审计的安全与鲁棒性边界；提供真实反映系统健康状态的探针；保障崩溃隔离与优雅停机零数据损坏。 | 1. 统一 FastAPI 声明式认证与 Scope 鉴权依赖，覆盖所有写操作、任务触发与敏感资产端点，保留现有凭据环境变量兼容；<br>2. CORS 白名单与管理端点保护纳入环境配置；<br>3. 清除裸 `except:`，审计动态 SQL 标识符全部走静态白名单；<br>4. 拆分 `GET /health/live`（进程存活）与 `GET /health/ready`（核心库可读、磁盘/挂载可写、调度器存活）；<br>5. 保持 PDFium/PaddleOCR 等原生库子进程隔离，落实 `SIGTERM` 优雅停机与幂等重跑测试。 |
| **ARCH-23** | FR-15 / FR-17 升级 | 过去 4 个月核心文件在零例外登记下净增 4,210 行；`.github/workflows/test.yml` 监听 `main/develop` 而非当前 `master`；现有单测存在基线失败/挂起（`test_models`、`test_operations`、`test_change_watermarks`、期货 7 项）。 | 把架构约束编码为 **自动化适应度测试（Architecture Fitness Tests）** 并接入本地 `Makefile` 与 CI；修复既有测试基线破窗，杜绝架构回退。 | 1. 立即修复 CI 分支触发与离线快速测试通道；<br>2. 上线 5 项强制静态门禁：① 禁止新增生产 import `scripts/`（现有 8 处白名单只减不增）；② 层间依赖方向校验；③ 受控大文件行数棘轮（允许减少、禁止无登记上涨）；④ 禁止 `/tmp` 硬编码与裸 `except:`；⑤ 冷启动导入时间与重型库导入集合预算；<br>3. 优先修复既有基线红灯，建立“核心金融不变量黄金测试集”作为所有重构切片的必过门禁。 |
| **ARCH-24** | FR-05 / FR-12 / FR-13 / FR-14 | 根目录遗留 6 个现场 `test_*.py` 与空 `CLAUDE.md`；仓库挂着 5 个长期未清的 `.worktrees/`；19 个在途 OpenSpec 中有 6 项仅差最终观测验收；210 KB `implementation_plan.md` 与大量阶段性文档未收尾。 | 保持清晰干净的仓库卫生与文档生命周期：代码、脚本、OpenSpec、worktree、文档均有明确 owner 与退场时点。 | 1. 按 `production / operator / migration / compatibility / obsolete` 生命周期清理根目录 `test_*.py`、空 `CLAUDE.md`、废弃 `.worktrees/` 与已替代的兼容别名（经历一个 deprecation 周期后删除）；<br>2. 优先收尾 6 项临近完工的在途 OpenSpec change，解除交叉耦合；<br>3. 文档清理不再阻塞代码重构，改为随各域切片完成同步合并/退场并维护 `docs/README.md` 唯一索引。 |

---

## 5. 核心重构方法论与落地思路

为确保 43 万行在运行生产系统平稳演进、不陷入“大爆炸重写”或“拆而不收”陷阱，所有重构实施必须严格采用以下六大工程方法：

### 5.1 绞杀者模式（Strangler Fig）+ 棘轮防回弹
针对 `DataManager`（39.8K 行）等巨石，严禁一次性重写，固定按五步循环逐域推进：
1. **建新域服务**：在目标域子包内建立无全局门面依赖的 `Service` / `ReadService` / `Repository`；
2. **临时库等价验证**：使用冻结 fixture 与临时 SQLite 数据库证明新旧路径在写入行数、业务 key、watermark、金融口径、异常与报告上 100% 等价；
3. **旧门面改薄转发**：删除旧大文件中的真实实现代码，只保留不超过 15 行的薄转发壳（触发 CI 行数棘轮立刻锁低上限）；
4. **调用方迁移**：将 API 路由、Scheduler adapter、CLI、Telegram 与脚本迁移至新服务，为旧转发方法登记替代映射与退场阶段；
5. **归零清理**：静态扫描确认旧转发方法零引用且经过一个稳定生产观测周期后直接删除。

### 5.2 按业务域纵切，而非按技术层横切
禁止“先花两个月抽象一套全局 Repository 框架再迁移业务”。每个重构 OpenSpec change 只围绕**一个稳定业务域或一个横切瓶颈**形成从入口到存储的完整可运行闭环，做到**单个切片即可独立验证、独立上线、独立回滚**。

### 5.3 读写分离装配与按需懒激活
针对冷启动慢问题，将进程启动拆分为两个严格阶段：
- **Phase A（同步秒级装配）**：仅加载并校验强类型配置 → 打开所需只读/核心连接（按 `schema_meta` 短路跳过全表迁移）→ 装配路由或调度注册表 → 服务立刻对外就绪；
- **Phase B（按需懒激活）**：具体外部行情源、重型三方库、PDF OCR 子进程、主数据 seed 写入均推迟到首次业务调用或明确调度窗口触发，彻底消除“无关外部网络故障拖垮本地 API 启动”。

### 5.4 “先抽共用原语、再整批退场”的旧代清理法
针对公司画像双代等“新链借用旧链极少工具函数导致整片死代码删不掉”的顽疾，坚持 **先 AST 依赖扫描 → 先删零可达孤岛 → 抽离 5–8 个真共用原语 → 整批删除旧代文件** 的严谨顺序，绝不盲删破坏生产，也绝不因少量耦合而永久背负十万行历史包袱。

### 5.5 策略表与配置注册表替代特判分支
凡遇到“只有某个市场/某个接口/某个任务需要特殊行为”时，严禁在公共流程中加 `if job_id == ...` 或 `if "xxx" in path`，而是抽象为数据化的 `Policy` / `Registry` 字段（如交易所规则表、路由错误模型声明、任务生命周期状态枚举），让核心框架保持领域中立。

### 5.6 金融黄金契约测试护航（Golden Financial Invariant Suite）
将 Quote 最核心且最怕回归的金融语义（前/后复权因子一致性、财务 PIT `available_at` 截断无未来函数、交易日历三态与调休日判定、退市/停牌股票池时点过滤、Canonical 证券代码多别名归一）固化为独立离线契约测试套件，任何架构切片合并前必须 100% 通过。

---

## 6. 生产环境零中断保障与切换治理

Quote 承载持续运行的自动化采集、对账、回补与量化研究 API 服务，**生产稳定性优先级永远高于代码整理本身**。

### 6.1 十二条不可违背的生产硬不变量

1. **采集零中断**：重构期间不得停止、漏跑或无故延迟任何已启用的自动定时采集与维护任务；
2. **调度契约不变**：`config/05_scheduler.json` 中既有 `job_id`、触发时间、启用集合、依赖 DAG、`max_instances` 与通知契约不得因重构发生非预期变化；
3. **对外接口兼容**：REST API 路径/状态码/响应字段/错误语义、CLI 命令参数、Telegram 命令交互默认保持完全兼容；
4. **存储与数据兼容**：不合并数据库，不修改现有数据库路径、表名、业务主键与历史数据行；
5. **金融口径零漂移**：复权因子、交易日历、财务可得日、退市生命周期与回测时点语义保持严格等价；
6. **禁止生产库试写**：所有重构开发、单测与等价比对必须在临时库（统一置于 `data/QuoteBak`）或冻结副本上完成，严禁直接对生产库做试验性写入；
7. **禁止迁移期双写**：同一业务数据同一时间只允许一个权威 writer 写入；
8. **单巨石单写者锁**：触碰同一核心大文件（`data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`database/operations.py`、`api/routes.py`）的重构 change，同一时间只允许 1 个处于 active 实施状态；
9. **不隐式开启付费调用**：任何重构不得改变 LLM/付费数据源的手动授权边界或自动开启定时付费调用；
10. **受控临时产物**：开发与运行临时文件、备份与中间测试库全部遵守 `TMPDIR=/home/python/Quote/data/QuoteBak` 且完成后清理，不向 `/tmp` 或仓库根泄漏；
11. **独立可回滚**：每个合并到主干的切片必须具备独立、原子、可分钟级恢复的回滚点；
12. **保留既有资产保护**：严禁误删官方年报 PDF、已交付 5,275 家 V3 公司画像 JSON、受保护生产证据及他人既有未提交改动。

### 6.2 生产切换四步 SOP 与回滚红线

每个涉及生产写路径或启动/调度路径的重构切片上线时，必须依次执行：

1. **上线前准入（Pre-Flight）**：
   - 全量通过离线单测、架构适应度门禁与金融黄金契约测试；
   - 临时库读写等价测试显示新旧实现输出行数、业务 key、watermark 与报告字段一致；
   - 执行 no-write / dry-run 启动解析验证：确认 100% 启用及手工 job 可唯一解析到目标 callable，且纯 API 启动零外网请求。
2. **安全窗口切换（Cutover）**：
   - 切换前通过 `/status` 与 `GET /api/v1/system/worker-runs` 确认受影响任务均处于空闲态；
   - 选择非高峰调度窗口平滑重启服务，核查启动日志时长、`/health/ready` 探针状态及零错误告警。
3. **首个自然周期观测（Post-Cutover Observation）**：
   - 观察至少 1 个自然日/周的定时调度与正常 API 请求；
   - 核对写入行数、watermark 推进、Telegram 任务报告、API P95 延迟、`sys.log`/`task.log`/`access.log` 错误率与内存驻留水位。
4. **明确回滚触发红线（Rollback Criteria）**：
   - 若出现：① 写入数据缺失/重复/口径偏差；② 自动任务失败率异常或超时卡死；③ 启动失败或 API 可用性/P95 劣化超阈值；④ `SQLITE_BUSY` 持续报错或内存持续爬升——**必须在下一个调度窗口前立即回退到上一已验证绑定/提交**，保留日志与现场快照在隔离环境复盘，严禁在线热修补盲猜。

### 6.3 与现有 19 个在途 OpenSpec Change 的协同规则

- **优先收口临近完工的 6 项在途变更**（`align-cninfo-llm-businesses-with-dual-pool`、`backfill-financial-fact-lineage`、`unify-cninfo-access-modes`、`prioritize-a-share-official-stock-master-sources`、`backfill-core-index-constituent-history`、`isolate-long-tasks-from-api-event-loop`），避免并行改同一文件产生合并冲突；
- 涉及财务读放大（`accelerate-financial-readiness-queries`、`cut-financial-reconciliation-read-amplification`）与交易日历三态（`define-equity-trading-calendar-status`）的在途变更直接并入本文对应主题统筹推进，不另建平行重构单；
- 原 W2–W9 8 个尚未启动（`0%`）的框架 OpenSpec change，后续激活前须按本文 `ARCH-01`～`ARCH-24` 重新对齐范围与验收口径（特别是新增的启动优化、画像双代清理、万行单文件拆分与 CI 门禁前置），不再沿用旧的强串行阻塞顺序。

---

## 7. 分阶段实施路线图（打破旧阻塞、高收益优先）

本路线图彻底打破原方案“必须等 W1 文档全部扫尾才能动代码”的僵局，按 **“先快赢止血与建护栏 → 再消最高生产风险 → 再拆最大核心巨石 → 最后域内全面轻量化与收官”** 五个阶段稳步推进：

### Stage 0：冷启动快赢 + CI 硬门禁 + 临近在途收口（立即启动，见效最快）
- **覆盖需求**：`ARCH-01`、`ARCH-02`、`ARCH-03`、`ARCH-04`、`ARCH-23`、部分 `ARCH-24`
- **关键动作**：
  1. 修复 `DataManager.initialize()` 双初始化与缺失幂等保护；建立 `ApiRuntime`（只读零联网、零主数据写入）与 `main.py` 按子命令懒导入；解除 `DatabaseOperations` import 期 `auto_initialize=True`；为 `ResearchStorageManager` 加 `schema_meta` 版本短路；消除 `api/routes.py` 请求期 `store.initialize()`。
  2. 立刻修复 CI 分支指向 `master` 并上线 5 项架构适应度静态门禁（反向 import 阻断、层依赖校验、核心文件行数棘轮、禁 `/tmp` 与裸 `except:`、冷启动预算检测），同步修复既有单测基线红灯。
  3. 收口 6 项仅差观测验收的在途 OpenSpec change，清理 5 个历史 `.worktrees/` 与根目录 6 个现场 `test_*.py`。
- **退出门槛**：`main.py --help` `<0.5s`；纯 API 冷启动 `<2s` 且不依赖外网；CI 架构门禁全绿生效；5 大核心文件停止增长。
- **生产风险**：极低（零业务口径变更）。

### Stage 1：消除最高生产风险单链与基础边界（核心正确性收口）
- **覆盖需求**：`ARCH-05`、`ARCH-06`、`ARCH-07`、`ARCH-08`、`ARCH-09`、`ARCH-18`（高危项）
- **关键动作**：
  1. 抽出 `QuoteMaintenanceService` 与 `GapRepairService`，彻底移除 Telegram `create_subprocess_exec` 生产旁路，脚本退化为薄 CLI 适配。
  2. 迁出全部 8 处生产模块反向依赖 `scripts/` 的代码，CI 反向依赖白名单归零。
  3. 升级 `utils/code_utils.py` 统一 Canonical `InstrumentKey`；落地 `define-equity-trading-calendar-status` 三态日历并封杀启发式写路径。
  4. 抽取经验证的窄原语（`SqliteStoreHelper`、单一代理安装核、消除 `RateLimiter` 撞名）；补全 `interests.db` 显式备份清单并下线旧单库备份入口。
- **退出门槛**：缺口/日更/补数多入口写入 100% 等价；Telegram 零生产 subprocess；生产 import `scripts/` 为 0；股票写路径零启发式日历调用。
- **生产风险**：中（严格走临时库等价测试 + 单写者窗口切换）。

### Stage 2：拆解最大核心巨石与存储所有权回归（结构减重主战役）
- **覆盖需求**：`ARCH-10`、`ARCH-11`、`ARCH-12`、`ARCH-13`、`ARCH-20`（财务对账性能）
- **关键动作**：
  1. **优先搬空 `DataManager` 最大两块**：① 迁出公司行为与复权（18,715 行 / 47.2%）建立显式状态流应用服务；② 迁出全部研究只读查询（`get_research_*`）到窄 `ReadService`。两项完成后 `DataManager` 体积立减过半。
  2. 逐域迁出 `DataManager` 其余同步与公告资产编排，`DataManager` 退化为薄转发门面。
  3. 拆分 `ResearchStorageManager`（15,300 行，含 2,131 行建表逻辑）为按库/表归属的窄 Repositories；同步拆分 `database/operations.py`（9,798 行）为 Quote Repositories。
  4. 协同闭环财务就绪查询索引与对账读放大优化。
- **退出门槛**：`DataManager` 净业务行数缩减 ≥80%；`research/storage.py` 与 `database/operations.py` 完成窄仓储拆分且四库事务/并发/口径 100% 等价。
- **生产风险**：中高（单核心文件单写者串行推进，每域独立上线观察）。

### Stage 3：公司画像双代退场 + 万行垂直域轻量化 + 配置与去特例化
- **覆盖需求**：`ARCH-16`、`ARCH-17`、`ARCH-18`、`ARCH-19`
- **关键动作**：
  1. 执行公司画像三步退场：删 23 个零可达死文件 → 抽离 PDF/OCR 资产与 5–8 个共用原语切断耦合桥 → 整批退役其余旧 `business_profile_*` 及 15,039 行 `core_evidence_selection.py` 等老规则文件，拆分 `direct_reading.py`（5,901 行）。
  2. 按 §3.2 标准骨架拆分 `special_commodity_market_data.py`（10,969 行）、`futures_market_data.py`（10,098 行）、`fx_market_data.py`（4,011 行）、`official_futures.py`（4,499 行）、`professional_dcf.py`（4,142 行）。
  3. 全面切换强类型配置 Schema 与启动 Fail-Fast 校验，清理全部硬编码交易所列表、散落库路径、样本标的与架构级特判分支（`company_profile_only`、路径字符串特判、退役特判）。
- **退出门槛**：全仓净减代码 ≥8 万行；生产代码无超 1,500 行新增/活跃巨石；5,275 家公司画像查询与任务 100% 回归通过；硬编码与控制流特判清零。
- **生产风险**：中（先以静态依赖分析与只读回归护航，历史数据零触碰）。

### Stage 4：入口适配器全面瘦身 + 安全/资源/隔离终期闭环与历史退场
- **覆盖需求**：`ARCH-14`、`ARCH-15`、`ARCH-20`（全量放量）、`ARCH-21`、`ARCH-22`、`ARCH-24`
- **关键动作**：
  1. 按域拆分 `scheduler/tasks.py`（含 66 个类外函数）、`utils/task_manager/handlers.py`、`api/routes.py` 与 `api/models.py`，报告格式化独立成投影器。
  2. 完成 API 侧 5 处长任务入口收敛及剩余自动调度任务 worker 隔离放量；落地统一声明式认证/Scope 鉴权、CORS 白名单配置、真实 `/health/live` 与 `/health/ready` 探针、全量进程内有界缓存（LRU/TTL）。
  3. 删除所有调用归零的过渡兼容门面方法与遗留入口；收尾剩余文档合并、`implementation_plan.md` 归档处置与 OpenSpec 归档。
- **退出门槛**：全部 12 项质量硬标准达标；全仓无未登记兼容壳；生产连续两个完整周调度周期零回归告警；本文转入结项验收记录，长期由 `project_development_governance.md` + CI 适应度门禁持续守护。

---

## 8. 附录：新旧需求编号对照映射表

为保证与既有 OpenSpec 工件和历史文档的可追溯衔接，建立如下映射关系：

| 本文权威需求 ID | 对应原总纲 FR / 工作流 | 关系说明 |
|---|---|---|
| `ARCH-01` ～ `ARCH-04` | **新增（原文档缺失）** | 专门补齐应用冷启动慢、import 副作用、双 `initialize()`、串行联网阻塞与请求期 DDL 问题 |
| `ARCH-05` | 原 FR-01 / W3 | 继承并细化行情维护与缺口修复唯一执行链，消除 Telegram subprocess 旁路 |
| `ARCH-06` | 原 FR-02 / W3 / W8 | 继承，并将生产反向 import `scripts/` 的 CI 拦截前置至 Stage 0 |
| `ARCH-07` | 原 FR-03 / W2 | 继承 Canonical `InstrumentKey` 与边界编解码要求 |
| `ARCH-08` | 原 FR-04 / W2 | 继承并结合在途 `define-equity-trading-calendar-status` 升级为三态 Fail-Closed 语义 |
| `ARCH-09` | 原 FR-11 / W2–W6 | 继承克制的共享原语抽取原则（≥2 真实调用方），补齐代理安装单核与 `RateLimiter` 去重 |
| `ARCH-10` | 原 FR-06 / W4 | 继承 `DataManager` 按域搬空与薄转发退场目标，调整为按体积权重优先搬出公司行为与研究只读 |
| `ARCH-11` | 原 FR-10 / W6 | 继承公司行为与复权显式状态流重构，并提升为 `DataManager` 减重头号切片（47.2% 体积） |
| `ARCH-12` | 原 FR-07 / W5 | 继承 `ResearchStorageManager` 按库/表 owner 拆窄仓储与独立迁移 owner |
| `ARCH-13` | 原 FR-16 / W2–W3 | 升级为明确的 `database/operations.py` 按表族拆 Quote Repositories 需求 |
| `ARCH-14` | 原 FR-08 / W7 | 继承 `scheduler/tasks.py`（含类外函数）按域拆适配器，并纳入 `utils/task_manager/handlers.py` |
| `ARCH-15` | 原 FR-09 / W9 | 继承 `api/routes.py` 按域拆分与回测 QueryService 收口，并纳入 `api/models.py` 拆分 |
| `ARCH-16` | **新增** | 将 5 个未受控的万行/超重垂直域单文件（特殊商品/期货/外汇/官方期货源/DCF）纳入标准化域子包重构 |
| `ARCH-17` | **新增（深化原 D1）** | 针对 2026-08 后爆发的 104 文件 / 12.7 万行公司画像双代并存问题，制定三步零风险退场方案 |
| `ARCH-18` | **新增** | 建立强类型配置 Schema、启动 Fail-Fast、全仓变量可配置化与零硬编码治理 |
| `ARCH-19` | **新增** | 彻底消除架构骨架层业务特判，推进制度差异策略化、注册表化 |
| `ARCH-20` | 原 FR-18（扩展） | 继承事件循环隔离并闭环剩余调度任务放量、API 5 处长任务收敛及财务对账读放大优化 |
| `ARCH-21` | **新增** | 系统化治理进程内缓存上限、热点内存开销、SQLite WAL/连接生命周期与临时产物自动回收 |
| `ARCH-22` | **新增** | 统一割裂 API 认证鉴权、收紧默认 CORS、清零裸 `except:`、区分 `live`/`ready` 真实健康探针 |
| `ARCH-23` | 原 FR-15 / FR-17（升级） | 将纸面约束升级为 5 项自动化 CI 适应度门禁，修复 CI 分支失配与单测基线破窗 |
| `ARCH-24` | 原 FR-05 / FR-12 / FR-13 / FR-14 / W1 / W8 | 解除 W1 对代码重构的前置阻塞，转为持续同步收口与终期退场治理 |
