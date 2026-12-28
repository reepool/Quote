# 证券主数据同步与治理

## 背景

2026-05-21 的本地排查发现，`quotes.db` 中 `600355.SH` 仍被标记为 `status=active,is_active=1,source=akshare,updated_at=2026-04-09 21:46:05.599604`，而该股实际已在 2026 年 4 月退市；同时 BSE 本地活跃股票数量为 300 只，低于当时公开当前列表约 314 只。这说明只依赖历史缓存会让股票数据字典滞后，进而影响日更股票池。

2026-06-02 已新开 OpenSpec `add-hkex-instrument-master-sync`，准备建设港股专用主数据系统。港股主数据的定位与 A 股主数据一致：它不是单个港股研究模块的内部实现，而是未来所有港股行情、研究、公司信息、财务、披露、估值、风险与事件模块解析当前 universe 的统一基础设施。

## 通用治理层

主数据新鲜度现在由 `DataManager.ensure_instrument_master_fresh()` 统一治理。该入口包装现有 `sync_instrument_master()`，只负责判断是否需要同步、是否复用本地新鲜状态、历史任务是否跳过、失败后是否继续，以及把结果写入报告；A 股股票主数据的实际源优先级和 upsert 规则仍只在 `sync_instrument_master()` 与 `DataSourceFactory.get_instrument_list()` 中维护。

普通行情日更、研究同步、财务同步和当前快照类任务都应通过这个共享治理入口后再读取 `instruments.is_active` 股票池。行情日更保留 `instrument_master_sync` 报告字段作为兼容字段，同时也会产生同一份 `instrument_master_governance` 结果；研究和财务维护任务使用 `instrument_master_governance` 报告段。最终架构不再保留一套行情专用主数据前置逻辑和另一套研究/财务主数据逻辑。

普通 A 股行情日更接受上游主数据或行情源对新股存在 T+1/T+2 滞后，但不接受标的进入本地主表后首个交易日行情永久缺失。`data_config.daily_update_catchup` 控制小窗口追补：本地无行情的新股从 `max(listed_date, target_date - new_instrument_catchup_days)` 抓到目标日，已有行情但短期落后的标的从 `max(latest_quote_date, target_date - short_gap_catchup_days)` 抓到目标日；窗口截断、缺少上市日和样例会进入日更报告。超过窗口的大缺口仍由 `/backfill` 或 `find_gap_and_repair` 处理，避免普通日更退化成无界历史补数。

历史缺口修复和区间回补现在使用 `data_config.repair_universe_governance` 做本地主数据生命周期过滤。该过滤不是上游主数据强制刷新：默认只读取本地 `instruments`、指数生命周期证据和本地最新行情日期，在 `detect_data_gaps()`、`fill_data_gaps()`、`find_gap_and_repair`、月度完整性检查和 `daily_data_backfill_range` 发起行情源请求前排除或裁剪无效窗口。典型跳过包括 `calculation_terminated/inactive/stale_no_quote/metadata_only` 指数、请求区间完全晚于 `delisted_date` 的品种、以及本地指数行情长期陈旧且命中 stale-no-quote 策略的停编候选。A 股指数优先使用 `index_lifecycle_evidence.last_quote_date` 作为终端行情边界；若缺少最终行情日但有官方 `effective_date`，可用 `index_lifecycle_effective_date` 作为较弱边界；只有缺少可用生命周期边界时，才允许 `index_lifecycle_stale_no_quote_fallback` 或 `index_delisted_after_last_quote_fallback` 这类降级兜底。报告会额外给出 `clip_reason_distribution`、`degraded_fallback_count` 和 warning，避免把启发式兜底误读为正式主数据证据。HKEX `status=suspended,trading_status=0` 的长期停牌股会按本地最新行情日裁剪历史窗口；若请求区间完全晚于最新行情日，则以 `hkex_suspended_after_last_quote` 计入生命周期跳过，不再把停牌后的无交易状态计为可修复缺口。HKEX active/tradable 但缺少 `listed_date` 的当前标的，会用本地首个行情日作为保守检测起点并标记 `hkex_missing_listed_date_local_first_quote`，避免把上市前或入库前窗口算成缺口；若同时没有任何本地行情，则以 `hkex_missing_listed_date_no_local_quote` 跳过并等待日更/主数据补齐上市边界。该规则不改写主数据上市日，后续仍应优先补充官方上市日期。报告会把这些计入 `repair_universe`，与 source empty、timeout、失败跳表分开。本地完全没有行情记录的 active 指数不会被直接判定为停编；`find_gap_and_repair` 会先允许有限探测，指数连续无数据失败超过 `max_index_no_data_failures_per_instrument`、其他标的超过 `max_no_data_failures_per_instrument` 后，只在本次任务内跳过同标的后续 gap，并写入 `gap_skip_list` 做 TTL 降噪。

历史任务默认仍保持 `skip_for_backfill` 语义，不会因为启用 repair universe 过滤而刷新 `exchange_official`、BaoStock、CNIndex 或 CSIndex 当前主数据。周度 `find_gap_and_repair` 例外：由于 HKEX 停牌/复牌状态直接决定是否应检测行情缺口，该任务会在检测前仅对 `hkex_instrument` scope 执行 HKEX lifecycle 前置治理，不触发 A 股全市场刷新。如果运维人员要在其他历史修复场景刷新当前主数据，必须显式传入 `force_current_master_refresh=true`，并可用 `current_master_refresh_scopes` 限定到如 `a_share_index` 或 `hkex_instrument` 的单一治理 scope；报告会标记这是 operator-requested historical repair refresh。绕过生命周期过滤只允许 `override_lifecycle_filter=true` 且带明确 `instrument_ids` 或小范围 `repair_universe_limit`，用于取证式修复，避免再次触发全市场无界源请求。

### 模块化治理目标

当前主数据治理已经从单一 `ensure_instrument_master_fresh()` 入口扩展为模块化编排。`instrument_master_governance.py` 提供统一的 `MasterGovernanceRequirement`、policy registry 和 orchestrator；`DataManager.run_master_governance_for_job()` 根据 `data_config.master_governance.job_requirements` 或旧配置 fallback，把业务任务的主数据前置需求分发给对应 policy。

目标模型：

- **治理能力层**：每类主数据治理作为独立 policy，例如 `a_share_stock`、`a_share_index`、`hkex_instrument`，后续可扩展 `fund`、`bond` 等；每个 policy 统一返回 `GovernanceResult`，包含 scope、action、freshness、写入统计、active 统计、warnings/errors 和证据摘要。
- **编排层**：业务任务声明自己需要哪些主数据 scope，以及该 scope 支持的治理策略；A 股 stock/index 支持 `force_refresh`、`freshness_gated`、`audit_only`、`skip_for_backfill`，HKEX 支持 `audit_only`、`safe_write`、`lifecycle_write`、`skip_for_backfill`。编排器按 scope-specific mode 能力矩阵校验，避免把 HKEX 生命周期写入模式藏在 `options.mode` 或把 A 股强制刷新语义误套到 HKEX。
- **任务层**：Telegram/Scheduler 只保留少量手工运维入口，例如 A 股股票主数据治理、A 股指数主数据治理、HKEX 主数据治理；业务模块内部不通过“执行另一个 scheduler job”来完成前置治理，而是调用编排器。

不建议把所有治理能力都简单变成相互依赖的 scheduler job。Scheduler job 适合作为运维入口，但业务前置治理需要结构化返回值、失败继续策略、历史语义保护和可测试的调用链。直接用任务名代理真实主数据需求，容易再次造成 `force_refresh_job_names/current_job_names` 这类列表难以解释的问题。

OpenSpec `modularize-instrument-master-governance` 的第一阶段实现保持旧接口兼容：`ensure_instrument_master_fresh()` 仍可被旧调用方使用，但内部通过模块化编排器执行；`daily_data_update` 已声明 `a_share_stock` 与 `a_share_index` requirements；HKEX 当前 universe resolver 和手工 HKEX/指数治理任务也复用同一 policy contract。后续新增基金、债券等主数据治理时，应新增 policy 和 per-job requirement，而不是继续扩展任务名列表。

需要区分两个概念：

- **前置治理**：任务开始前调用 `run_master_governance_for_job()` 或兼容入口 `ensure_instrument_master_fresh()`。如果本地主数据仍在 `freshness_threshold_hours` 内，且 requirement 没有强制刷新要求，治理结果可以是 `action=reused_fresh_master`，不会重复请求上游。
- **强制刷新**：新配置中 requirement 使用 `mode=force_refresh` 时会跳过本地新鲜状态复用并执行实际主数据同步。旧配置中任务名命中 `instrument_master_governance.force_refresh_job_names` 时，会通过 legacy fallback 转换为相同语义。

因此，`force_refresh_job_names` 不是“哪些任务有主数据前置”的列表，而是“哪些已接入前置治理的当前任务必须强制拉取上游主数据”的策略列表。当前默认包含：

- `daily_data_update`：A 股行情主日更，直接决定当晚行情抓取的 current/tradable universe，强制刷新主数据的成本相对行情下载较小。
- `industry_standard_sync`：当前申万 membership 基础维护任务，需要在申万 source file 未变化时先获得最新 current universe，再用缓存分类历史补写新股 membership。

其他已接入治理的当前任务默认采用 freshness-gated 策略：主数据过期、缺少 freshness 或 freshness 检查失败时会刷新；主数据仍新鲜时复用本地状态。

## 日更行为

`DataManager.update_daily_data()` 在普通 A 股日更前会先执行共享主数据治理：

- 同步范围默认是 `SSE`、`SZSE`、`BSE` 的 `stock` 主数据。
- 行情日更命中 `force_refresh_job_names`，默认每次当前日更都跳过 freshness 复用并按 `exchange_official -> BaoStock -> AkShare` 拉取 A 股股票主数据。
- 同步完成后，日更重新从数据库读取 active instruments，再开始行情抓取。
- 当前日更读取会要求 `tradable_only=True`，因此 `is_active=1` 但 `trading_status=0` 的停牌品种不会进入当日日更抓取；历史区间回补仍使用原 active universe 语义。
- 当前退市或停用的 instrument 只改变主数据状态，不删除历史行情。
- 历史回补默认跳过当前主数据同步，避免用今天的股票状态改写历史回补语义；报告中会记录 `historical_backfill_current_master_sync_skipped`。`daily_data_update` 的午夜后前一日重试例外：例如 2026-06-16 00:18 手工重跑 `/run daily_data_update 2026-06-15`，仍按当前日更重试处理并强制运行 A 股股票和指数主数据治理；更早日期才按历史回补跳过。

A 股主数据没有独立自动 cron 任务；自动触发主要来自 `daily_data_update` 的前置治理和已接入治理的研究/财务/当前快照任务。`config/05_scheduler.json` 中 `daily_data_update` 为周一至周五 `20:00` 运行，当前默认强制刷新 A 股主数据；若后续从 `force_refresh_job_names` 移除该任务，则是否真实刷新会回到 `freshness_threshold_hours` 控制。需要单独验证股票主数据时，使用 manual-only 任务 `/run a_share_stock_master_sync`；它只运行 `a_share_stock` 治理，不下载日更行情，也不触发指数治理。HKEX 主数据有独立 `hkex_instrument_master_sync` 任务，但当前配置同样为 `manual_only=true`。

`daily_data_update.parameters.instrument_types` 当前显式配置为 `["stock", "index"]`。这意味着日更任务会先运行 A 股股票主数据治理，再在读取 active universe 前运行指数主数据治理；手工回补或专项测试如果只传 `["stock"]`，指数治理不会触发。

指数治理会在行情抓取前处理 CNIndex 无行情代码的 metadata-only 身份。官方列表中没有 6 位纯数字 `深交所行情代码`、但有 `.CNI`/CNI 编码的指数，只保留主数据身份，不进入普通日更行情池；本地旧库中同源、同 6 位代码的错误行情型 key（如 `005125.SZ`、`005126.SZ`、`006125.SZ`）以及非 6 位 `.SZ` key（如 `39926401.SZ`）会被标记为 `status=metadata_only,is_active=0,trading_status=0`。这类标记不是停编结论，只是“没有有效交易所行情代码，不能日更空抓”的 eligibility 结论。

若日志中仍出现大量无行情 CNIndex 代码在普通日更中反复请求行情，应优先确认三点：

1. 当次 `daily_data_update` 是否实际执行了 `a_share_index` 前置治理，而不是被误判为普通历史回补。
2. `daily_data_update.parameters.instrument_types` 是否包含 `index`。
3. 这些代码在 `instruments` 中是否仍为 `active`；治理成功后应转为 `metadata_only`，并从 `tradable_only=True` 的日更 universe 排除。

非交易日如果需要单独验证指数治理，不应强行跑 `daily_data_update` 去请求周末行情；使用 manual-only 任务 `/run index_master_governance_sync`。该任务通过 `a_share_index` policy contract 调用底层 `DataManager.sync_index_master()`，刷新官方指数清单、公告证据和生命周期状态，不下载日更行情。

## 自动任务策略

当前自动任务按主数据策略分三类：

| 策略 | 任务 | 说明 |
|---|---|---|
| 强制刷新 | `daily_data_update`, `industry_standard_sync` | 每次当前任务都真实刷新 A 股主数据，再读取 current universe |
| 前置治理，freshness-gated | `shareholder_incremental_sync`, `financial_disclosure_incremental_sync`, `financial_disclosure_reconciliation_sync`, `valuation_input_sync`, 以及已接入治理的研究/财务/当前快照任务 | 主数据过期时自动刷新；新鲜时复用本地状态 |
| 跳过或无主数据依赖 | `valuation_history_rebuild`, 历史回补、监控、缓存、备份、交易日历、申万指数分析等 | 历史语义或非股票 universe 任务不应强制刷新主数据 |

模块化配置位于 `config/03_data.json` 的 `data_config.master_governance`；兼容配置位于 `data_config.instrument_master_governance` 和 `data_config.instrument_master_sync`。新式 `job_requirements` 存在时优先生效；缺失时才回退到旧任务名列表，并继承同步配置中的超时、新鲜度阈值、历史回补 skip、失败继续和 pytdx 诊断开关。

## A 股指数治理边界

当前 A 股 `sync_instrument_master()` 仍只负责 `stock` 主数据，不能被视为指数生命周期权威来源。指数与股票不同：指数可能被终止计算发布、停发、调整发布渠道或保留在指数列表但停止日线发布，这些状态不应简单映射为股票意义上的 `delisted`。

指数治理实现对应 OpenSpec `add-index-master-governance`，作为独立的 A 股指数主数据治理模块运行：

- 国证指数网作为深证/国证/CNI 指数官方主源，覆盖指数列表、详情、公告和官方日线。
- 中证指数官网作为中证/SSE/跨市场指数官方主源，覆盖指数搜索列表、基础信息、官方日线和生命周期证据。
- BaoStock/AkShare 保留为指数行情 fallback 和差异诊断，不单独决定终止计算发布状态。
- 普通指数日更要求行情源覆盖请求区间内最后一个交易日；官方源返回非空但最新行情日仍早于该交易日时，视为 stale 结果并继续 fallback。覆盖判断使用交易日历，不直接使用原始 `end_date`。同一进程内同一官方源、交易所、品种类型和目标交易日连续 stale 达到 `routing.daily_behavior.*.index.stale_source_circuit_breaker_threshold` 后，会临时熔断该源并在本轮后续请求直接走 fallback，避免 CNIndex/CSIndex 批量晚更新时重复空耗。熔断打开后每隔 `stale_source_circuit_breaker_probe_every` 个跳过品种探测一次官方源；探测已覆盖目标交易日则关闭熔断。HTTP 403/429 与源不可用（例如 pytdx 连接健康探针失败）共用 `transport_error_circuit_breaker_threshold`，达到阈值后同样跳过该源，不在日更主循环 sleep。全市场循环结束后，`data_config.daily_update_unresolved_retry` 会对仍为 `empty_unresolved` 的代码按配置源再请求一次（默认 `sources=["primary"]`，忽略本轮熔断）；源此时已恢复 T-day 则可挽回覆盖，否则保持 warning。
- 日更在请求指数行情前先按生命周期状态过滤 `calculation_terminated`、`inactive`、配置跳过的 `stale_no_quote` 指数。
- 历史指数行情保留，不删除、不 forward-fill 终止日后的数据。

完整规范契约见 `openspec/specs/index-master-governance/spec.md` 与 `openspec/specs/a-share-official-stock-master-sources/spec.md`。

## A 股股票数据源优先级

- `exchange_official` 是 A 股股票主数据主源，按交易所解析上交所、深交所、北交所的官方当前股票列表。配置入口是 `data_sources_config.exchange_official`，路由入口是 `routing.instrument_list.a_stock = ["exchange_official", "baostock", "akshare"]`。
- `BaoStock` 是第一备源和交叉校验源。官方源不可用或不可解析时，BaoStock 可以接管当前列表；官方源已成功时，BaoStock 只允许补充非生命周期字段和提供差异诊断，不能把官方 current list 缺失的代码并集补入 active universe。
- `AkShare` 是第二备源和候选发现源。官方源和 BaoStock 都不可用时，AkShare 可以接管当前列表；接管结果在报告中标为 `source_authority=akshare_fallback`，不具备退市日期和生命周期终局权威。
- `pytdx` 只做当前列表差异诊断，不写入 `listed_date`、`delisted_date`、`status` 或最终 `is_active`。2026-05-21 实测 SSE/BSE 返回 0、SZSE 覆盖不完整，因此默认关闭 `pytdx_validation_enabled`，只在人工诊断时显式开启。

官方源主导后，报告会展示 `source_authority`：

- `official`：官方源提供完整 current list。
- `official_with_fallback_fields`：官方源确认生命周期，BaoStock/AkShare 仅补充行业、板块、上市日等非终局字段。
- `baostock_fallback`：官方源失败或不可用，BaoStock 接管。
- `akshare_fallback`：官方源和 BaoStock 均失败，AkShare 接管。
- `degraded`：所有源不可用或返回不可采信数据。

官方 current list 缺失不能单独写退市；只有官方终止上市、摘牌、退市公告或等价终局证据才允许写 `status=delisted,is_active=0,trading_status=0,delisted_date`。当前列表缺失但无终局证据的标的会进入 `instrument_master_discrepancies`，作为待复核候选。

## 沪深终止上市核对

SSE终止名单请求仅取 `STOCK_TYPE=1,8`，解析时继续排除B股类型2，优先按 `A_STOCK_CODE` 确认证券；不能仅凭共用的 `COMPANY_CODE` 判为A股。`LIST_DATE` 属于证券类别对应的上市日，A/B股共用公司代码时不可混用。沪深真实终止名单请求均经过现有rate limiter，本地fixture不占额度。终止名单parser版本为 `.terminal.v2`。

每次实际股票主数据刷新都会读取沪深官方终止上市名单：SZSE使用 `1793_ssgs/tab2` 的终止上市XLSX，SSE使用 `COMPANY_STATUS=3` 的官方JSON及实际分页；不再依赖“退市××／××退”简称。XLSX的字符串代码也可能被表读取器推断为整数，例如000016变为16，provider负责恢复六位代码，fixture保留原始单元格并经过完整读取链。

`instrument_master_delisting.AShareDelistingReconciler` 只核对本地本任务A股身份；同公告B股／债券不导入也不连带停用。已审核code lineage用于区分前身与当前主体，历史同码终态不能覆盖现主体。空表、缺板块、缺页只使来源降级，不直接确认退市；独立有效终态正记录仍可用于其明确对象。当前名单归一化发生拒绝行时同样降低覆盖状态，保留原始／成功／拒绝／重复行数及最多20条拒绝样例，并经 `source_diagnostics.official_current_list_coverage` 展示；合法重复行仅去重，不作为解析失败。覆盖不完整时不产生名单消失候选或对应缺失差异记录。

终止名单未覆盖的已知候选才复用现有官方公告获取与附件读取：按市场关键词有界扫描，沪深默认每关键词最多2页，BSE沿用下述既有页数配置；每轮最多5个PDF、单PDF最多2MB及前10页。标题仅用于发现；正文必须明确终止事件所属的股票类别及正式决定／已完成事实，共同代码栏不能把B股或债券事件传播到A股。实际摘牌日与公告日、收到决定日分开；预计／暂定日期、实际日期另行公告或以后续公告为准的表述保持待核，不能写成终态或正式未来计划。明确已完成但日期未知的材料仍可确认空日期终态，不能用预计值补日。已有日期或主体冲突保留原状态并报告，不批量猜测修订。

`delisting_reconciliation` 报告保留来源覆盖、确认／实际停用／日期补足／待核／未来生效／冲突／来源错误／写入失败及有限样例。来源返回partial／failed、不完整或抛出异常时保留降级；其他已取得的可靠正证据仍可使用。current仍报active与有效终态相矛盾时，终态优先且报告冲突；日期／身份冲突则保持原生命周期。每个冲突在原差异表保存 `a_share_terminal_conflict`，包含既有生命周期、双方日期及来源URL／公告ID／hash等引用；报告仅保留最多20个 `conflict_samples`，不截断完整证据保存。股票与指数同时治理时，报告从stock child保留这组明细。

未来计划唯一保存于现有差异表，reason为 `a_share_terminal_future_effective`；成功应用时同一生命周期事务写状态、受保护证据及 `a_share_terminal_future_applied`。过期计划仍保留身份／日期冲突检查及原plan_key，但不能单独作为写入依据；新证据核验一致后，在该事务闭合对应旧计划。公告parser当前版本为 `official_stock_terminal_body.v3`，恢复非当前版本的公告计划时同样需要重新核验，不能沿用旧的日期／证券范围判断；结构化交易所名单不受这一版本限制。按交易所的 `a_share_terminal_verification` 保存实际核验及失败／未决。fresh gate先读生产scope/mode的未闭合计划与最新核验，生效日优先于48小时fresh窗口；重启后仍能恢复，读取或JSON失败不能被当作空集合。audit记录不建立生产fresh基线，也不闭合生产计划。

`audit_only` 的只读约束贯穿policy、source factory名单缓存及metadata，不只是跳过最后的退市writer。普通fallback缓存同样不能凭BaoStock单独的outDate先写终态或将未知历史退市行伪造为active。

### 已有退市日期的受控更正

普通治理仍拒绝覆盖不同的已有退市日。经明确审核的历史日期纠错通过同一入口 `DatabaseOperations.mark_instrument_delisted(..., date_correction=...)` 执行；不能直接SQL覆盖，不能在普通同步自动打开此参数。

`date_correction` 必须包含 `expected_delisted_date`、`expected_listed_date`、`reason`、`reference`，并传入同证券/交易所/类型/上市日相符的正式终止名单evidence和source。只允许已退市A股、非空旧日、已生效且晚于上市日的新日；writer核URL/hash/parser/观察时间及预期旧值，再以条件UPDATE防止并发覆盖。日期、受保护证据和差异表 `reason=a_share_terminal_date_corrected` 的before/after记录原子提交，失败整笔回滚；同reference及相同前后日期可幂等复跑，内容冲突则拒绝。不创建第二个writer或新表。

2026-11-16固定26项清理的来源、预览与验收见 [受控清理证据](../../openspec/changes/archive/2026-11-16-correct-a-share-terminal-evidence-and-dates/verification.md)。000003.SZ与000004.SZ的原始未决项已由用户于2026-11-16确认本地上市日，后续人工审核记录见下文；定向audit不能替代全市场生产freshness核验。

### 人工确认上市日期差异

用户于2026-11-16明确确认：000003.SZ/PT金田A上市日采用1991-07-03，000004.SZ/国华退采用1991-01-14。原始SZSE终止名单分别记1991-01-14、1990-12-01；两侧退市日一致。本次保留两条本地上市日，在现有 `instrument_master_metadata.metadata_json` 的 `metadata.a_share_listing_date_review` 中保存 `status=approved`、审核人/时间/reference/理由、证券身份、采纳日、来源日和对应退市日。

审核仅覆盖该身份、来源、上市日差异及退市日组成的具体记录，后续任一项变化仍按原规则报告冲突；原始官方证据保留，普通metadata刷新保留审核记录。年报成功判断保持原规则。持久记录及验证见[人工审核回执](../../openspec/changes/archive/2026-11-16-correct-a-share-terminal-evidence-and-dates/manual-listing-date-review.json)。

## BSE 退市确认

### 北交所当前名单的 HTTPS 兼容处理

**适用范围**：仅 `AShareOfficialStockMasterSource._load_bse_payload()` 获取北交所当前证券名单的首屏和后续分页，包括通过 `bse.current_list_url` 配置的同一业务请求。沪深当前名单、沪深终止上市名单、HKEX、行情、公告及其他 HTTP 请求不传入该专用上下文；共享 `ClientSession` / `TCPConnector` 的默认 TLS 配置不变。本修复不改变主数据源优先级、解析口径、调度、报告降级规则或生命周期写入 owner。

**症状与诊断（2026-12-20）**：日常报告自 2026-12-16 起记录 BSE 官方列表未提供有效名单，回退 AkShare 后出现 `official_current_list_complete=false` 与 `official current-list coverage not verified`。同机对照中，自有 aiohttp 实现返回 HTTP 403，AkShare 1.20.82 的 `stock_info_bj_name_code()` 则通过 `akshare.utils.http.post -> requests -> urllib3` 访问同一个官方接口。requests 首次 POST 收到 307 及服务器下发的会话 Cookie，自动携带 Cookie 重发后取得真实名单。AkShare 的该函数没有北交所专用的浏览器、验证码或 Cookie 解算逻辑；本项目已配置的代理补丁 hook 域名也不包含 `bse.cn`。

对照排除了已测的 HTTP 表单正文、User-Agent、Accept/Accept-Encoding、Content-Type/Length、Connection 请求头和目标服务器 IP 差异。仅复制 Cookie 到默认 aiohttp 也不能恢复。urllib 标准库出现过 HTTP 200 的短 JavaScript 校验页及同地址重定向，因此 **HTTP 200 不等于名单有效**，必须继续检查可解析的证券记录、分页和完整性。

**实现**：`_get_bse_ssl_context()` 在第一次真实 BSE 名单请求时懒创建并缓存 urllib3 的 `create_urllib3_context()`，调用 `load_default_certs()` 加载系统信任证书，再声明 ALPN `http/1.1`。`_load_bse_payload()` 仅通过该业务请求的 `ssl=` 参数使用专用上下文，全部分页复用该上下文；本地 `current_list_file` 快照路径不创建它。仍由现有 `_http_request()` 管理会话与重试，aiohttp 负责正常重定向和 Cookie。新增直接依赖 `urllib3>=2.0,<3.0`，不需要安装浏览器或升级现有环境。

**安全边界**：保持 `CERT_REQUIRED`、主机名验证和系统 CA，最低 TLS 版本不降低。不使用 `ssl=False`、手工关闭证书验证、写死临时 Cookie或全局修改 SSL 默认值。后续库升级应复核实际标准上下文和兼容结果，不把一轮实测当作永久可用承诺。

**定位证据与限制**：现场环境为 aiohttp 3.12.15、requests 2.32.5、urllib3 2.5.0。在本轮检查的可观测配置中，aiohttp 默认上下文与 urllib3 标准上下文的差异是 `OP_NO_TICKET` 和 `post_handshake_auth`。单变量两轮、第二轮反向顺序验证中，aiohttp 默认两次403；单独设置 `OP_NO_TICKET`、单独开启 `post_handshake_auth`、同时对齐及 urllib3 标准上下文均两次返回有效名单。生产实现按已批准方案整体复用标准上下文，不硬编码某个单项调参方案。TLS 已建立后才收到 HTTP 403，不能将其描述为证书错误或握手失败；也不能据此推断服务器具体访问控制规则、该规则上线日期，或声称网站实际要求客户端证书。

**验证与验收**：

- 单测使用两页内联响应，核验首屏/分页使用同一已验证的 urllib3 上下文；同时核验 SSE、SZSE 和无关 POST 不收到专用 `ssl` 参数，既有本地快照及会话重建行为保持不变。
- 现场独立兼容测试取得18页、360条、360个不重复代码，且项目原解析器的证券代码/简称逐条匹配；这是当次观测值，不是程序写死的名单数量。默认配置在扫描前后均为403，3个新会话及项目原User-Agent/DNS/超时配置对照均成功。
- 修改后必须以实际官方适配器和 `DataSourceFactory` 的 `force_refresh=True, enrich_from_backup_sources=False, persist=False` 路径做只读验证，确认选择 `exchange_official`、`source_authority=official` 和官方完整性标记正常；不以测试之名执行全市场主数据/退市写入，也不凭传输测试宣称所有生命周期证据已核验。
- 修复后真实适配器/工厂只读验收已通过：`exchange_official` 返回360条、360个不重复代码，`source_authority=official`、`official_current_list_complete=true`、拒绝/重复记录均为0、无备源接管及warning/error；共享connector默认SSL设置保持不变。174项聚焦回归通过。该验收没有写入生产主数据或执行退市治理，因此不追改历史报告，也不将其称为全市场生命周期验收。
- 聚焦回归：`tests/unit/test_a_share_official_stock_master.py`、`test_instrument_master_sync.py`、`test_master_governance_orchestration.py` 及 `test_data_sources/test_source_factory_routing.py`。开发命令必须经 `scripts/quote_dev_env.sh`，临时结果只放在 `data/QuoteBak`，不依赖临时脚本作为生产实现。

**生效与回退**：已运行进程不会因文件变更自动替换已导入类；应在经授权的正常发布/重启窗口加载。若需回退，仅撤销本次适配器、测试、依赖声明和本文档变更，不修改业务配置或数据库。未来再次被拒绝时保留明确失败/降级，不关闭完整性和退市保护。

北交所当前上市名单使用 BSE 官方 `nqxxController/nqxxCnzq.do` 当前列表口径。2026-05-26 现场验证显示，`xxfcbj[]=2` 返回当前 BSE 上市股票 `315` 只，且包含停牌未退市股票：名单中 `xxtpbz=T` 的 `920058.BJ`、`920305.BJ` 仍在当前列表内；已公告终止上市并摘牌的 `920680.BJ` 不在当前列表中。因此，BSE 当前名单“消失”可以作为退市候选信号，但不能单独作为正式退市依据。

`DataManager.sync_instrument_master()` 在 BSE 主数据刷新后会执行二次确认：

- 保留 `bse_delisting_check_enabled` 开关、`bse_delisting_scan_days` 窗口及 `bse_delisting_scan_max_pages` 页数上界（默认30页）；沪深补充扫描默认每个关键词2页。扫描触及上界或来源部分失败时显式报告覆盖不足，保留独立有效正证据。关闭时不扫描或写终态，并显式报告未核验。旧 `bse_delisting` 计数／样例字段继续提供，新明细位于 `delisting_reconciliation`。
- 用本地刷新前 active BSE 股票集合减去本次 BSE 当前名单，得到候选。
- 通过现有 CNInfo 公告扫描器按市场级入口扫描 `column=neeq, plate=bj`，不逐股抓取。
- 标题匹配后必须读取有界正文，确认对应股票和实际摘牌日或明确已完成事实，再通过同一个reconciler及生命周期owner写终态；不得直接把 `published_at` 当作退市日。
- “可能被终止上市”“拟终止上市”“退市风险警示”“事先告知书”等只作为风险或待确认事项，不反写正式退市状态。
- 若当前名单消失但未找到终局公告，报告中的 `bse_delisting.unconfirmed_count` 和样例会提示人工或后续周度复核，不会直接误杀。

该逻辑补齐 BSE 无 BaoStock `outDate/status` 的缺口，并确保停牌不会被误判为退市。

现有 `DataSourceFactory.get_instrument_list(force_refresh=True)` 会按 `instrument_list.a_stock = ["exchange_official", "baostock", "akshare"]` 路由获取数据。官方源正常返回时，BaoStock/AkShare 不再把官方列表缺失的 instrument 并集补入 active universe，只补充非生命周期字段并记录 fallback-only discrepancy；官方源失败或返回不可采信列表时，才按 BaoStock、AkShare 顺序接管，并在报告中降级 source authority。

## Upsert 防线

数据库写入保留既有 `delisted_date`，并按上海业务日规范化已生效状态。已确认 `delisted` 的三字段必须保持 `delisted / false / 0`；即使准确日期未知，普通官方或备源current行也不能自动复活。普通metadata刷新保留 `metadata.a_share_terminal_evidence` 及已有reviewed lineage。正式writer拒绝未来日期提前停用、空日期清除已有日期和未核实的日期冲突；终态、必要证据与计划闭合由同一 `quotes.db` 事务提交。其他auto-deactivated／HKEX受控复活仍遵循其现有独立合同。

`scripts/fix_delisted_status.py` 保留兼容路径及Step 3主板／科创板诊断；退市写入只转发 `DataManager.sync_instrument_master(audit_only=...)`，不再有独立ORM修复循环。删除该兼容入口须另行更新仍有效的规范合同。

2026-11-15交付的来源、受控修复、回归及清理证据见[归档验收记录](../../openspec/changes/archive/2026-11-15-fix-a-share-terminal-delisting-governance/verification.json)，归档后的7项缺陷复核和修复见[后续审核记录](../../openspec/changes/archive/2026-11-15-fix-a-share-terminal-delisting-governance/post-archive-review.md)。

## 交易规格字段：lot_size / tick_size

`instruments` 表含可空字段 `lot_size`（每手股数 board lot）与 `tick_size`（最小价位），由主数据同步填充，供量化侧计算手数/最低佣金/整手约束：

- **迁移**：字段通过 `database/migrations/003_add_lot_tick_size.sql` 加列；`scripts/apply_migration_003.py` 幂等应用（先 `PRAGMA table_info` 判断），全新库由 `create_all` 自动建列。
- **A 股**（`a_share_stock_master_sync`）：`lot_size=100`、`tick_size=0.01`（常量，写入主数据 dict）。
- **港股**（`hkex_instrument_master_sync`）：`lot_size` 由官方证券名单的 board lot 解析回填（`_parse_board_lot`，如 `00001.HK→500`、`00003.HK→1000`）；`tick_size` 港股为随价格分档的价位表、非单一标量，暂为 `null`。
- **透传链路**：源解析层产出字段后，`save_instruments_batch` 会写入任何属于 `InstrumentDB` 列的键；港股 `safe_write/lifecycle_write` 路径额外需在 `DataManager._filter_hkex_safe_write_rows` 的字段白名单中放行 `lot_size/tick_size`（否则会在写库前被收窄逻辑丢弃）。
- **回填与更新**：属性随每次主数据同步 upsert，退市/被 `excluded`/非规范双柜台证券可能保持 `null`。首次回填需手工 `/run` 一次对应主数据同步；之后自动跟随主数据刷新（港股 board lot 变化会被捕获）。

## 报告

日更 JSON 报告包含 `instrument_master_sync`：

- 总体状态、耗时、数据源优先级。
- 分市场同步前后总数、活跃数、停用数。
- 新增和停用品种样例。
- A 股股票显示 `source_authority`、选中源、fallback 原因、metadata/discrepancy 写入数量；HKEX 专项治理没有 A 股式单一 `source_authority`，日报 `source=` 会从 `source_usage` 展示实际参与的官方来源，例如 `hkex_securities_list+hkexnews_active_list+hkexnews_delisted_list`。
- pytdx 差异诊断。
- warnings/errors。

Telegram 日更报告会渲染“证券主数据同步”段落；即使行情更新成功，主数据同步警告也会暴露给操作员。

研究、财务和快照维护任务的结构化结果包含 `instrument_master_governance`：

- `status/action/reason` 表示已同步、复用新鲜本地状态、按历史语义跳过、按市场策略跳过、warning 或 error。
- `summary` 展示新增、停用、活跃合计和 source authority 分布。
- `warnings/errors` 保留 BSE fallback-only、unsupported market、失败继续等治理诊断。

Telegram 维护报告会独立渲染“证券主数据治理”段落，避免把业务任务成功误解为主数据来源完全权威。

## HKEX 边界与新需求

已归档的 A 股同步只覆盖 `SSE/SZSE/BSE`。2026-05-21 只读检查显示，HKEX 本地 `stock` 主数据为 `active=3022`、`inactive=1604`；直接调用 AkShare `stock_hk_spot_em` 当前列表返回约 `4641` 条。2026-06-02 复核显示本地 HKEX `stock` 为 `active=3020`、`inactive=1606`，active 行的 `updated_at` 仍主要停留在 2026-04-09，最近更新来自 `auto_deactivated_zombie` 等行情可得性清理，不是完整主数据刷新。

这些差异不应直接套用 A 股规则：

- AkShare 港股 spot 列表覆盖范围较宽，样例中包含旧代码、债券/RMB 柜台等非普通股票。
- 本地 HKEX inactive 多数来自 `auto_deactivated_no_data` 与 `auto_deactivated_zombie`，属于历史行情可得性/品种类型混杂问题，不等同于交易所正式退市日期。
- 港股没有 BaoStock 这种可提供统一 `outDate/status` 的主源；HKEX 主数据必须独立定义普通股票过滤、代码/柜台映射、退市/停牌来源、以及是否允许 AkShare/yfinance 重新激活自动封禁品种。

新 OpenSpec 的目标是新增 HKEX 专用策略，而不是把 `HKEX` 直接加入 A 股 `sync_instrument_master()`：

- 官方 HKEX / HKEXnews 清单、退市和停牌证据作为生命周期权威来源。
- AkShare / 东方财富作为高速候选发现、字段补充和差异预警来源，不单独决定 `active/delisted`。
- yfinance 和本地行情缺口只作为行情可得性诊断，不作为正式退市证据。
- 港股 product scope 必须先分类：普通股、REIT、ETF、债券、窝轮、牛熊证、inline warrant、旧代码、Trading Only Securities、人民币柜台、临时柜台、Stock Connect 特殊代码区和其他预留/过渡区等。
- `auto_deactivated_no_data` / `auto_deactivated_zombie` 只代表行情不可得，不等同退市。
- 第一阶段默认 `audit_only`，先输出官方源、本地库、AkShare/东方财富之间的差异和样例；确认口径后再进入 safe write 和 lifecycle write。

港股研究模块的默认规则：

- 所有 HKEX 当前 universe 研究任务必须先经过共享 HKEX 主数据治理，再读取本地 active instruments。
- 各研究域不得各自抓一份港股代码表作为自己的业务股票池。
- 如果 HKEX 主数据治理降级但业务任务按配置继续运行，研究 readiness 和任务报告必须暴露降级原因。

## HKEX 实现入口

HKEX 主数据已通过 `DataManager.sync_hkex_instrument_master()` 接入共享治理入口：

- `audit_only`：只读取本地 `instruments`、官方/补充源快照和行情可得性，输出差异，不写 `instruments`、metadata 或 lifecycle 字段。
- `safe_write`：只写官方 in-scope 新标的和安全范围内存量标的的非破坏性基础字段、`instrument_master_metadata` 和 `instrument_master_discrepancies`；不会退市、停牌或重新激活。
- `lifecycle_write`：在 `safe_write` 基础上，只有官方 active/suspended/delisted 证据通过后，才调用 `mark_instrument_active()`、`mark_instrument_suspended()` 或 `mark_instrument_delisted()`。

写入门控由 `HKEXSourceEvidencePolicy` 统一输出：

- 主 active 源 `ListOfSecurities.xlsx` 可用且无源错误时，才允许 `safe_write` 和 reactivation 写入。
- 如果主源不可用但 HKEXnews active JSON 可用，系统会报告 `active_fallback_used=True`；该 fallback 可用于 audit 差异判断，但不允许直接 safe-write 或 reactivation。
- delisting 写入要求 delisted 证据源可用且存在确认行。
- suspension 写入要求 PDF parser 或人工 review 回灌产生结构化 suspended 行。

辅助表：

- `instrument_master_metadata`：保存 HKEX product type、research scope、双柜台 canonical 映射、官方源 URL、parser version 和 snapshot hash。
- `instrument_master_discrepancies`：保存每次同步中需要人工复核的差异样本。

人工复核回灌：

- `manual_review_file` 默认是 `data/hkex_manual_review.json`，可配置为 JSON 或 CSV；文件不存在时按空 review 处理。
- 推荐字段：`instrument_id`/`code`、`action`、`effective_date`、`reason`、`evidence_url`、`reviewed_by`。
- `action=delisted/suspended/active` 会被解析成经过人工确认的生命周期证据；这用于处理普通证券中“本地 active、官方 active 不存在、官方 inactive JSON 也未覆盖”的历史差异。
- HKEX 非研究证券不进入人工复核链路，直接在产品分类层排除。当前按 HKEX Stock Code Allocation Plan 的官方区间与官方子类别排除：
  - 临时柜台：`02900-02999`、`08551-08600`、`82900-82999`。
  - Trading Only / Nasdaq-Amex Pilot：官方子类别 `Trading Only Securities`，以及 `04330-04399`。
  - 人民币柜台：`80000-89999` 以及 `Trading Currency=CNY/RMB` 或 `RMB Counter=Y`。
  - 衍生品与结构化产品：`10000-29999` Derivative Warrants、`47000-48999` Inline Warrants、`49500-69999` CBBCs、SPAC Warrants。
  - 特殊/过渡/非普通证券区：Stock Connect 特殊代码区、专业投资者债券/政府债/票据、专业优先股、HDR、受限证券、Leveraged and Inverse Products、预留或 future-use 区间。
- 不按证券简称里的 `RTS`、`-500` 等后缀做临时代码判断，避免误伤有连续行情的正式代码，例如 `00290.HK`、`08239.HK`。
- 上述 excluded 产品不允许作为 `safe_write` 新标的写入 `instruments`；已历史落库的 excluded 产品应在 `instrument_master_metadata.research_scope='exclude'` 留痕，并在 `instruments` 中标为 `status='excluded', is_active=0, trading_status=0`，让港股日更和区间回补直接跳过。
- `safe_write` 和 `lifecycle_write` 写入 metadata 后，会把官方分类为 `research_scope='exclude'` 的历史落库标的批量标为不可用；该处理只改主数据可用性，不删除历史行情。
- 在 `audit_only` 下仍只报告；在 `lifecycle_write` 下才会根据该证据改写状态。
- API：
  - `GET /instruments/hkex/master/review-required`：现场运行 `audit_only`，返回当前待复核样本。
  - `GET /instruments/hkex/master/manual-review`：返回已回灌的 review 记录。
  - `POST /instruments/hkex/master/manual-review`：追加一条 review 结论；可设置 `run_audit_after=true` 立即复核 audit-only 结果。
- Telegram：
  - `/hkex_review pending [limit]`：查看当前待复核样本。
  - `/hkex_review list [limit]`：查看已回灌记录。
  - `/hkex_review 08888.HK delisted 2026-05-30 已确认退市 evidence=https://...`：追加一条 reviewed lifecycle evidence。

手工主数据任务：

- `config/05_scheduler.json` 中的 `a_share_stock_master_sync` 是 `manual_only=true`，没有自动运行时间。
- Telegram 可用 `/run a_share_stock_master_sync` 手工触发，默认参数为 `exchanges=["SSE","SZSE","BSE"], timeout_sec=180`；该任务按 `exchange_official -> BaoStock -> AkShare` 路由强制刷新 A 股股票主数据，生成 source authority 与市场明细报告，不请求股票或指数行情。
- `config/05_scheduler.json` 中的 `hkex_instrument_master_sync` 是 `manual_only=true`，没有自动运行时间。
- Telegram 可用 `/run hkex_instrument_master_sync` 手工触发，默认参数为 `mode=lifecycle_write, timeout_sec=120`；会写入安全新增/metadata 候选，并按官方/人工证据写退市、复牌、停牌生命周期字段。标题扫描会额外请求 HKEXnews，所以超时从 60 提到 120。
- `lifecycle_write` 是更高权限模式，会先执行 `safe_write` 能做的安全写入，再按官方/人工证据改写退市、复牌和停牌状态；它不是和 `safe_write` 并列同时打开的第二个开关。
- `config/03_data.json` 的 `hk_daily_data_update` 前置 HKEX governance 已切到 `lifecycle_write`；港股日更读取 universe 前会先用 HKEX 官方证据修正 active/suspended/delisted 状态。
- 本地直接调用可用：

```bash
/home/python/miniconda3/envs/Quote/bin/python -c 'exec("""import asyncio
from scheduler.tasks import scheduled_tasks
async def main():
    ok = await scheduled_tasks.hkex_instrument_master_sync(mode="lifecycle_write", timeout_sec=120)
    print({"success": ok})
asyncio.run(main())
""")'
```

- 独立 `hkex_instrument_master_sync` 仍为 `manual_only=true`，没有自动 cron；自动写入来自港股日更前置治理，不通过调度器另启一个 cron 任务。
- `lifecycle_write` 上线前已在复制库运行 `scripts/dev_validation/validate_hkex_lifecycle_write_on_copy.py`。通过条件是：source evidence policy 全部满足、`review_required=0`、停牌样本来自结构化 PDF/人工证据、复活样本在主 active 源中、退市样本在官方 delisted 源中、excluded 产品同步后无 active/tradable 残留、日更读取 `tradable_only=True` 可跳过 `trading_status=0` 标的。

当前生产配置的官方源：

- 主 active 源：HKEX `ListOfSecurities.xlsx`，来自 HKEX Securities Lists 的 Full List of Securities。
- 辅 active 源：HKEXnews `activestock_sehk_e.json`。
- delisted 源：HKEXnews `inactivestock_sehk_e.json`。
- suspension 源：HKEXnews prolonged suspension monthly PDF（Main Board / GEM）。抽字走共享 PDF profile（默认 `pdfium_native`，可用 `pdf_profile` 或 `QUOTE_PDF_ENGINE_PROFILE` 回滚到 `pypdf_native`）。行解析按 `Link to HKEXnews` 切块，再用括号代码和日期确认公司，兼容 pypdf / pdfium 的空白差异。主板和创业板分开记账：只有成功且非空的一侧会叠加名单。解析 0 行或抓取失败时视为该市场停牌源不可用：报告 warning，且不会用失败一侧去清本地长停牌。`source_usage` 按 `hkexnews_suspension_report:Main Board` / `:GEM` 分开计数；Telegram「可复活」只统计过完跳过门后会写库的名字。`mark_instrument_suspended` 会把主板/创业板写入 `instruments.market`。safe_write 插入官方停牌行时直接写 `status=suspended,trading_status=0`。治理 warning/error 时港股日更仍拉行情，沿用库内生命周期，Telegram 会标明这一点。上市/退市同时出现的约 250 条冲突继续只进 review，不自动写生命周期。
- 短暂停牌源：同一套 `AnnouncementAcquisitionService` + `hkexnews` provider 扫描 HKEXnews 标题分类 `Trading Halt` / `Suspension` / `Resumption`。分类看 headline category / `[Trading Halt]` / `[Resumption]` 标签，不看自由文本标题。按 `published_at` 取每只股票最新事件：停牌/停牌中写入 `hkexnews_trading_halt`，真实复牌写入 `hkexnews_trading_resumption`（`status=active,trading_status=1`）。标题写明未来 resume/commence 日期时，复牌日未到保持 `suspended/trading_status=0` 并保留复牌证据。标题仍是 continued/still suspended、没有 `RESUMPTION OF TRADING` / 履行复牌指引等复牌动作词的，即使被扫进 Resumption 分类也按停牌处理。本地仍是 `status=suspended` 且官方最新证据已是 active 时，`mark_instrument_active` 会恢复 `status=active,trading_status=1`。空的停牌快照仍视为源不可用，不会据此批量复活。本地 source 仍是 `hkexnews_suspension_report` 的长停牌，只有该名字所属市场的月报本轮成功且非空，才允许仅因“不在该侧名单”而复活；市场未知时要两侧都成功。若同一次扫描拿到更晚的复牌公告，复牌日期覆盖月报 `as at` / `Posted on` 日期。短暂停牌快照在场但对应市场 PDF 失败时，不得只靠上市名单把这些 PDF 名字写回可交易。公告扫描失败或不完整时，safe-write 不得覆盖已有 `trading_status=0`。AkShare / 东财只做补充诊断，不是生命周期权威。
- HKEXnews 标题搜索按官方 Load More 协议分页：同一窗口用更大的 `rowRange` 继续取，并消费 `hasNextPage` / `hasNextRow` / `recordCnt`。`max_pages` 用尽仍有下一页时 `is_complete=false`，不得把残缺扫描当成“没有事件”。
- 退市写入只依赖 delisted 证据门控，不再要求本轮 official active 快照非空。官方退市记录优先于停复牌扫描残留的 active 行；若同一代码同时出现在证券主列表/HKEXnews active 和退市列表，进入人工复核而不是自动退市或自动恢复。active / safe-write / reactivation 仍使用 active 源门控。
- 交易安排/产品停运行写入顶层 `lifecycle_evidence_at`。当前不可交易窗口内，证券主列表、HKEXnews active 或更早的复牌证据不得把 `trading_status` 清回 1。人工复核 `action=active` 优先于产品停运；后续正式复牌或已到期的 `expected_resume_date` 可以结束停运。窗口过期后资格快照不再出行动，才允许 listing 行恢复。`mark_instrument_untradable` 只按合并后的 official active 行写入，已被复牌、人工 `active` 或到期恢复覆盖的旧资格行不再回写。
- 交易资格源：同一套接口再扫 `Trading Arrangements` / `Capital Reorganisation` / `Listing by Introduction` / `Privatisation/Withdrawal` / `CIS`。分类仍看 headline category，表格词只看标题、不看 SHORT/LONG 栏目名。撤回上市只认已经停止买卖的标题（last day of dealings / cessation of dealing / 已决定 cancellation of listing），拟私有化、月度更新、预案失效、NEEQ 摘牌不写。CIS 只落到基金/ETF 代码；只终止 USD/RMB 柜台时不写剩余 HKD 柜台，且柜台终止必须带已到期的生效日。HKEXnews 一条公告常把正股、票据和份额写在同一个 `STOCK_CODE` 里：撤回上市若夹带票据/窝轮或标题写 notes，不写正股。时间窗从标题里的生效日/复牌日读取：并股已生效且没有未来复牌日的不写；介绍上市空窗、ETF 停买/终止才写 `status=active,trading_status=0`，source 为 `hkexnews_trading_arrangement` 或 `hkexnews_product_cessation`。带明确复牌/开盘日的交易安排到期后不再出资格行，safe-write 会把 `trading_status` 写回 1。没有复牌日的产品停运（ETF/CIS 终止、已确认撤回上市）会保留 `source=hkexnews_product_cessation` 和 `trading_status=0`，不因公告滚出 8 个月回看窗口而恢复；人工 `active`、后续正式复牌或已到期复牌日可以结束该状态。港股日更 yfinance 备源不接受 expected day `volume` 为空或 0 的平移 K 线，且不把这种拒绝计入 stale circuit breaker。
- PDF 文本解析只接受同时带括号代码和日期的公司块；复牌条件行（如 `1. Approval...`）和前言说明不会被当成停牌代码。
- HKEXnews delisted JSON 若不提供真实退市日期，系统只写 `status=delisted,is_active=0,trading_status=0`，不再用同步日伪造 `delisted_date`；精确退市日后续应从 HKEX 交易安排公告或公司公告补录。

研究模块应通过 `DataManager.resolve_hkex_current_universe()` 获取港股当前研究 universe。该 resolver 会复用共享 governance，优先按 metadata 过滤普通股/REIT/ETF 和 canonical counter；metadata 不可用时允许降级回退到本地 active instruments，并在 `readiness='degraded'` 和 warnings 中暴露原因。

## 验证记录

2026-06-04 HKEX lifecycle-write 复制库 gate 验证：

- 使用 `scripts/dev_validation/validate_hkex_lifecycle_write_on_copy.py` 从 `data/quotes.db` 复制到 `/tmp/hkex_lifecycle_validation_20260604_pass2.db` 后运行 `mode=lifecycle_write`，生产库未执行 lifecycle 写入。
- 结果文件：`/tmp/hkex_lifecycle_validation_20260604_pass2.json`，`validation.status=pass`，`blockers=[]`。
- source usage：`hkex_securities_list=17749`、`hkexnews_active_list=18217`、`hkexnews_delisted_list=864`、`hkexnews_suspension_report=12`。
- source evidence policy 全部通过：`safe_write_allowed=true`、`reactivation_write_allowed=true`、`delisting_write_allowed=true`、`suspension_write_allowed=true`，`source_error_count=0`。
- 复制库运行前：HKEX `total=4649`、`active=2948`、`tradable_stock=2948`，`excluded_active_or_tradable=0`。
- 复制库运行后：HKEX `total=4649`、`active=3034`、`tradable_stock=2960`，状态分布为 `active=2960`、`suspended=74`、`delisted=113`、`excluded=1435`、`auto_deactivated_no_data=46`、`auto_deactivated_zombie=21`；`excluded_active_or_tradable=0`。
- lifecycle diff 合计 `282`：`suspended=74`、`delisted=113`、`reactivated=53`、`excluded=42`。这些变化只发生在复制库，用于证明 gate 规则和写入路径符合预期。
- 本次 gate 前发现并修复三个上线风险：PDF parser 曾把说明文字数字误解析为停牌代码；HKEXnews active fallback 曾覆盖主源 XLSX 的产品分类字段；metadata 标为 exclude 的历史落库标的曾未同步改写 `instruments.status/trading_status`。
- 当前生产配置已切到 lifecycle：`config/05_scheduler.json` 的手工任务为 `mode=lifecycle_write`，`config/03_data.json` 的自动 HKEX governance 也为 `mode=lifecycle_write`。

2026-06-16 HKEX 生产手工 lifecycle-write 复核：

- Telegram 报告状态 `success`，`mode=lifecycle_write`，`warnings=0`，`errors=0`，`review_required=0`。
- source usage：`hkex_securities_list=17885`、`hkexnews_active_list=18035`、`hkexnews_delisted_list=864`、`hkexnews_suspension_report=12`。
- 报告口径：`active_count=3038`，`safe_write候选=2841`，`可复活候选=41`，`可停牌候选=74`，`官方停牌证据=74`。
- 本地库复核：HKEX stock 状态分布为 `active=2964`、`suspended=74`、`delisted=113`、`excluded=1435`、`auto_deactivated_no_data=46`、`auto_deactivated_zombie=21`；`instrument_master_metadata` 最新更新时间为 `2026-06-16T08:07:00+08:00`。

2026-06-03 HKEX live audit-only 验证：

- 使用生产配置官方 URL 只读验证，未写入生命周期字段或辅助表。
- source usage：`hkex_securities_list=17671`、`hkexnews_active_list=17838`、`hkexnews_delisted_list=864`。
- 合并后官方 active `17854`，official delisted 原始 `864`，按 instrument_id 去重后 `781`。
- 本地 HKEX stock：`total=4626, active=3020, inactive=1606`。
- 决策计数：`insert_candidates=13419`、`metadata_update_candidates=3019`、`reactivation_candidates=1416`、`delisting_candidates=359`、`review_required=1`。这些是原始官方全证券差异，不等于可写入研究 universe。
- safe-write 仍按 `allowed_product_types=["ordinary_equity","reit","etf"]`、canonical counter 和产品分类过滤；报告会输出 `safe_write_preview_count` 和允许生命周期候选数，防止把债券/窝轮/牛熊证误读为研究股票池。
- safe-write 产品分类会排除 HKEX 官方临时代码区间；这类代码不应进入研究 active universe。
- 行情诊断只读输出：`no_local_quote_count=1314`、`stale_local_quote_count=1611`、`mutation_candidates=[]`。

2026-06-02 HKEX audit-only 开发验证：

- 使用 fixture 官方/补充源对当前 `data/quotes.db` 只读验证，未写入生命周期字段。
- 本地 HKEX stock：`total=4626, active=3020, inactive=1606`，`source_counts={"akshare": 4626}`。
- fixture 源计数：`hkex_securities_list=8`、`hkexnews_active_list=4`、`hkexnews_delisted_list=2`、`akshare_hk_spot_em=5`、`eastmoney_hk_profile=4`；补充源按 instrument_id 去重后 `supplemental=5`。
- 决策计数：`insert_candidates=2`、`metadata_update_candidates=5`、`reactivation_candidates=1`、`suspension_candidates=0`、`delisting_candidates=2`、`review_required=3015`。由于官方 fixture 是小样例，`review_required` 高是预期现象。
- 行情诊断只读输出：`no_local_quote_count=1314`、`stale_local_quote_count=1611`、`mutation_candidates=[]`。

2026-05-21 实施验证：

- `sqlite3 data/quotes.db` 只读确认：`600355.SH|600355|*ST精伦|SSE|stock|active|1|||akshare|2026-04-09 21:46:05.599604`。
- `sqlite3 data/quotes.db` 只读确认：`BSE stock active=300`，`SSE stock active=2307/inactive=3`，`SZSE stock active=2883/inactive=5`。
- 手动执行 `DataManager.sync_instrument_master(['SSE','SZSE','BSE'])` 后，`600355.SH` 更新为 `status=delisted,is_active=0,delisted_date=2026-04-27,source=baostock`；BSE active 从 300 更新到 314，新增 `920011.BJ`、`920012.BJ`、`920200.BJ` 等 14 只。
- 同次实测显示 pytdx 当前列表不适合作为主源：SSE=0、BSE=0、SZSE=1494 且覆盖不完整。
- HKEX 只读检查：本地 `active=3022,inactive=1604`；AkShare 当前列表探测返回 `4641` 条。该差异需要单独的 HKEX 清洗/主数据设计，不纳入本次 A 股同步。
- 聚焦单测覆盖 BaoStock 过期 `outDate` 停用、AkShare 备用源接管、pytdx 只诊断不写库、历史回补 skip、日更报告 `instrument_master_sync` 渲染。
