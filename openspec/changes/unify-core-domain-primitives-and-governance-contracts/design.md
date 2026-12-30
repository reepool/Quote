## Context

完成 Stage 0 的门禁与冷启动改造后，进入 Stage 1 核心正确性收口。在拆解 `QuoteMaintenanceService`（Stage 1B）与三大核心巨石（Stage 2）之前，必须先消除全仓横切的契约碎片：多套不统一的证券代码转换、残留启发式交易日历、重复的 SQLite/代理/限流原语、日更隐式夹带主数据写库、缺少统一的 `SyncMode`/`ExecutionResult` 结构以及遗漏 `interests.db` 的生产备份清单。本变更严格遵守《开发与架构治理总纲》§4 复用准入规则（只收敛 ≥2 个真实调用方且语义一致的窄原语，不建万能抽象层）。

## Goals / Non-Goals

**Goals:**
- 建立全仓唯一 `InstrumentKey` 与各上游别名编解码器，保持库内 `.SH/.SZ/.BJ/.HK/.US` 主键 100% 兼容；
- 在已归档 `utils/equity_trading_calendar.py` 之上建立 `CalendarPort` 协议适配四域日历，清零 `scheduler/tasks.py` 等写/调度路径残留 `DateUtils.is_trading_day` 启发式调用；
- 收敛 `SqliteStoreHelper`、单一代理补丁安装核、无撞名限流器、统一 HTTP/TLS 配置入口与基础日期解析；
- 确立 `instrument_master_governance.py` 为唯一 universe owner，显式化日更前置主数据步骤，定义共享 `SyncMode` 与 `ExecutionResult` 契约；
- 显式补全 `config/04_database.json` 的 `interests.db` 备份配置并下线遗留 `DataManager.backup_data`。

**Non-Goals:**
- 不改变任何生产 SQLite 数据库主键格式或迁移历史数据；
- 不合并 `aiohttp`/`requests`/`httpx` 三类客户端，不合并 API 限流、数据源 pacing 与 LLM RPM 三套算法；
- 不修改既有活跃 `job_id`（含 4 个 `*_shadow_sync` 历史任务 ID），不改变调度时间与参数语义；
- 不抽离 `QuoteMaintenanceService`/`GapRepairService`（由 Stage 1B 基于本变更契约实施）。

## Decisions

1. **`InstrumentKey` 兼容渐进切换策略**：
   - *方案选择*：在 `utils/code_utils.py` 中新增不可变 `dataclass(frozen=True) InstrumentKey` 与 `CodeCodec` 注册表，既有 `CodeConverter` 方法内部直接委托给 `InstrumentKey`（并修正现有 `CodeConverter.is_valid_instrument_format` 漏掉 `BSE`/字母港美股代码等边界缺陷），逐一将 `base_source.py`、`listed_broker_dealer_scope.py`、`announcement_assets/models.py`、`company_profile/operations.py` 切到统一入口。
   - *备选对比*：直接删除 `CodeConverter` 会迫使上百个单测同时改名；委托过渡兼顾零回归与单一真源。
2. **`CalendarPort` 采用结构化 `typing.Protocol` 而非继承基类**：
   - *方案选择*：定义 `utils/calendar_port.py`（`Protocol` + `CalendarDayStatus` 轻量只读 DTO），股票域薄适配 `utils/equity_trading_calendar.py`，期货/外汇/特殊商品域各自薄适配自身现有权威日历服务，互不侵入业务规则；`scheduler/tasks.py:5580,5608` 彻底移除 `DateUtils.is_trading_day` 回退，遇到 `unknown` 或冲突时输出结构化阻塞报告。
   - *备选对比*：构建“统一跨市场日历计算引擎”会混淆股票三态准入、期货夜盘/节假日与大宗商品发布日历的根本语义差异，直接违背治理总纲 §4。
3. **代理补丁单核保留轻量早期引导入口**：
   - *方案选择*：将纯安装逻辑收敛在 `utils/_proxy_patch_core.py`（零业务/重依赖导入，内置进程级幂等标记），`proxy_patch_bootstrap.py`（根目录轻量早期入口）与 `utils/proxy_patch_runtime.py`（运行时状态与控制）共用该核心，移除 5 处重复顶层安装逻辑的冗余副作用。
4. **`SqliteStoreHelper` 仅封装连接/WAL/只读/写门四件事**：
   - *方案选择*：新建 `utils/sqlite_store_helper.py` 仅提供连接上下文管理器（强制 `finally: conn.close()`）、WAL & `busy_timeout` 初始化、只读 URI 构造、`schema_meta` 读写与可注入写协调锁；绝不封装通用 CRUD 或 ORM 查询构建器。
5. **`DataManager.backup_data` 零调用核验后直接退场**：
   - *方案选择*：全仓扫描确认 `backup_data` 仅剩 CLI `main.py backup` 或测试引用后，将 `main.py backup` 统一转发至 `scheduler/database_backup.py`，删除 `DataManager.backup_data` 与旧 `backup_config`，彻底消除双套备份实现。

## Risks / Trade-offs

- `[A 股 BSE 代码后缀在历史库中同时出现 .BJ 与 .BSE 的历史边界]` → 通过表驱动契约测试覆盖全市场真实样本（含 `quotes.db` 与 `research.db` 现存 `BSE`/`.BJ`、`HKEX`/`.HK`、`SSE`/`.SH`、`SZSE`/`.SZ`、`NASDAQ`/`NYSE` 编码现状），确保往返渲染与现行库主键 100% 字节一致。
- `[清理 scheduler/tasks.py:5580,5608 的 DateUtils 启发式后，若非股票日历数据偶发缺失会从静默跳过变为显式阻塞报告]` → 这正是 `ARCH-08` 预期消除静默漏更的安全行为；通过临时库与当前生产日历覆盖率离线预检确认所有启用市场日历数据就绪后再切换。
- `[补列 interests.db 至在线备份清单会略微增加周备份总耗时与磁盘占用]` → `interests.db` 体积小，且 `database_backup.py` 已内置限速分片与空间余量检查，风险极低。

## Migration Plan

1. **Pre-Flight**：确认 Stage 0B 门禁与冷启动指标全绿；离线核查 `quotes.db`/期货/外汇/商品日历当前覆盖情况与 `interests.db` 文件大小。
2. **分批实施**：
   - Slice 1：`InstrumentKey` + 全市场表驱动契约测试 + 全仓规范化入口替换；
   - Slice 2：`CalendarPort` 四域薄适配 + 清理 `scheduler/tasks.py` 残留 `DateUtils.is_trading_day`；
   - Slice 3：`SqliteStoreHelper` + 代理补丁单核 + `RateLimiter` 去撞名 + 传输/日期原语收敛；
   - Slice 4：主数据前置步骤显式化 + `SyncMode`/`ExecutionResult` 契约 + 4 个 `*_shadow_sync` 元数据规范化；
   - Slice 5：`04_database.json` 补列 `interests.db` + `main.py backup` 收口至 `scheduler/database_backup.py` + 删除 `DataManager.backup_data`。
3. **生产切换 SOP（§6.2）**：临时库验证备份与日更报告等价性；非高峰窗口切换后观测 1 个自然日调度周期与 1 次在线备份干跑/真实运行。
4. **回滚路径**：各切片互不修改表结构与既有主键，出现回归可直接按提交 `git revert` 并在 `<1 分钟` 内恢复。

## Open Questions

- 无阻塞性待决项；`CodeConverter` 过渡委托壳的最终退场计入 Stage 4B 兼容清理清单。
