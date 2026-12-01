# 公司画像开发团队交接说明：多源 LLM 指标格式兼容性与任务侧超时/队列约束

- **日期**：2026-12-01
- **适用对象**：公司画像（`research/company_profile/`）开发与审核团队
- **关联变更**：`openspec/changes/optimize-llm-dual-pool-and-execution-constraints`
- **边界说明**：为避免与公司画像团队并行开发冲突，本轮公共 LLM 网关优化**未修改** `research/company_profile/` 下业务代码；下文梳理需要画像侧协同评估与优化的两类问题及具体代码位置、实测证据与非降级改造建议。

---

## 一、核心问题 1：`workpaper.py` 单指标格式错误触发整条事实隔离（跨模型兼容性瓶颈）

### 1.1 现象与实测证据

在对 2025 年报（`600100.SH` 同方股份，完整冻结证据包 20,339 字符）进行同题多模型对比实测时，观察到以下现象：

| 来源 | 模型 | 原文与业务语义准确度 | 被隔离事实数 | 实际原因（摘自 `standardization_notes`） |
| --- | --- | --- | --- | --- |
| `deepseek:deepseek-flash` | `deepseek-flash` | 34/34 事实，7/7 核心数字全命中 | 0 | 全部指标严格按无千分位纯小数串输出 |
| `scorpio:deepseek-flash` | `deepseek-v4-flash` | 正文叙述与多数数字准确 | **6 条**（`ps-001`、`sm-001`~`sm-005`） | 仅单条事实内 1~2 个指标触发 `Value error, metric values must be decimal strings`，导致 **5 条核心分部收入/毛利事实被整条丢弃** |
| `zai:glm-5.3-flash` | `glm-5.3-flash` | 38/40 事实，语义覆盖完整 | **3 条格式隔离**（`rm-f1`、`cu-f1`、`cu-f2`）+ 2 条源绑定隔离（`sm-f3`、`dr-f1`） | 3 条触发 `metric values must be decimal strings` 或 `metric qualifier must match original raw value`；另 2 条为真实源数字校验失败（`narrative number is absent from cited source`） |

**实测日志原文摘录**：
- `scorpio:deepseek-flash`：
  - `指标格式隔离：事实sm-001未作为结论采用；metrics.4: Value error, metric values must be decimal strings; metrics.7: Value error, metric values must be decimal strings；原内容保留在模型回执。`
  - `指标格式隔离：事实sm-002未作为结论采用；metrics.5: Value error, metric values must be decimal strings；原内容保留在模型回执。`
  - `sm-003`、`sm-004`、`sm-005` 均因 `metrics.5` 单一指标格式不符而被整条剔除（同条事实内的 `metrics.0`~`metrics.4` 收入/成本/毛利率均为合法精确小数）。
- `zai:glm-5.3-flash`：
  - `指标格式隔离：事实rm-f1未作为结论采用；metrics.0: Value error, metric values must be decimal strings; metrics.1: Value error, metric values must be decimal strings; metrics.2: Value error, metric qualifier must match original raw value；原内容保留在模型回执。`
  - `指标格式隔离：事实cu-f1未作为结论采用；metrics.0: Value error, metric qualifier must match original raw value; metrics.1: Value error, metric qualifier must match original raw value；原内容保留在模型回执。`

### 1.2 代码根因定位

1. **整条事实级隔离而非单指标级降级**：
   - `research/company_profile/workpaper.py:1522-1543`（`normalize_workpaper_draft`）：对 `element["facts"]` 逐条调用 `WorkpaperFact.model_validate(fact, ...)`，只要 `metrics` 列表中**任意一个** `WorkpaperMetric` 抛 `ValidationError`，便将**整条 `fact`** 从 `kept` 剔除并写入 `rejected`（`指标格式隔离：事实{fid}未作为结论采用`）。
   - 在一张包含 6~8 个指标的分部财务事实中（收入、成本、毛利率、收入同比、成本同比、毛利率同比变动），模型只要在其中 1 个同比百分点指标或千分位格式上写法略有偏差，就会连带销毁其余 5~7 个完全正确的核心收入/毛利指标及业务叙述。
2. **已有 `v3` 千分位规范化策略尚未默认开启**：
   - `research/company_profile/workpaper_metric_format.py:13-16` 已定义 `GROUPED_DECIMAL_METRIC_FORMAT_POLICY`（`v3.grouped-decimal`），可在与 `raw_value` 一致的前提下安全去除三位千分位逗号。
   - 但 `research/company_profile/workpaper_llm.py:85`（`workpaper_processing_identity`）当前默认仍为 `RAW_NULL_METRIC_FORMAT_POLICY`（`v2`），未启用 `v3`，导致带千分位逗号的 `value` 仍直接触发 `metric values must be decimal strings`。
3. **局部格式保护覆盖面窄于多模型输出分布**：
   - `research/company_profile/workpaper.py:273-316`（`WorkpaperMetric.preserve_source_qualifier`）仅对特定正则（如 `raw_value` 以 `增加/减少` 开头且以 `个百分点` 结尾且 `unit in {"百分点", "个百分点"}`）做 `value=None` 降级保留；当模型在 `raw_value="约10亿元"` 时未主动把 `qualifier` 改为 `"approximate"`（仍留默认值 `"exact"`），line 279-280 直接抛 `ValueError("metric qualifier must match original raw value")`。
   - 当 `value` 带 `%` 后缀、前导 `+` 号、方向文字或 `"不适用"`/`"-"` 等非小数串时，line 352-355 直接抛 `ValueError("metric values must be decimal strings")`。

### 1.3 非降级优化建议（严格保持“零猜测、零编造、源核必过”底线）

> 以下建议完全沿用团队在 `workpaper_metric_format.py` 中确立的安全原则：**不猜测符号/单位/金额、不静默删除指标掩盖错误叙述、保留 `raw_value` 与来源引用、下游 `_check_fact_source` 与独立源审查照常执行**。

1. **立即启用 `v3` 策略**：评估在 `workpaper_llm.py:85` 将默认 `METRIC_FORMAT_FLAG` 升级为 `GROUPED_DECIMAL_METRIC_FORMAT_POLICY`（或新建 `v4` 版本化策略，不改历史冻结口径）。
2. **扩展 `workpaper_metric_format.py`（建议新增 `v4` 策略），对“纯机械格式偏差”做单指标级 `value=None` 保留**：
   - **情形 A（`qualifier` 漏标）**：`raw_value` 以 `近`/`约`/`超`/`突破` 开头且模型留 `qualifier="exact"` 时，若未篡改数值方向/量级，可在预规范化阶段将 `qualifier` 校准为原文对应的 `"approximate"`/`"greater_than"`，并将 `value` 置为 `None`（附 `uncertainty_reason="程序说明：原文含近似/阈值限定，保留原文与限定词，未作精确数值标准化。"`），不直接报废整条事实。
   - **情形 B（纯格式装饰）**：当 `value` 含有与 `raw_value` 一致的千分位逗号、前导 `+`、或重复单位后缀（如 `value="12.5%"` 且 `unit="%"` 且 `raw_value="12.5%"`）时，仅做可逆去装饰或回退该单指标为 `value=None` + 程序说明。
   - **情形 C（非数值原文表达）**：当 `raw_value` 本身是方向性文字/不可比标记（如 `"减少3.84个百分点"`、`unit="%"`、`"不适用"`、`"-"`、`"扭亏为盈"`）而模型将原文抄进 `value` 时，将该**单指标**置为 `value=None` + `uncertainty_reason` + 写入 `standardization_notes`，而不是因为这 1 个指标拖垮同事实内其余 5 个有效收入/成本指标。
3. **严格区分“格式问题”与“实质错误”**：
   - 必须**继续整条隔离**的情形：`narrative number is absent from cited source`（如 `zai` 的 `sm-f3`、`dr-f1`）、`unit` 与 `source_unit` 发生量级偷换（如万元改亿元）、`value` 与 `raw_value` 数值或正负号实质冲突、引用不存在的 `evidence_id`。
   - 这样既不放松任何真实性防线，又能将 `scorpio:deepseek-flash` 与 `zai:glm-5.3-flash` 在多指标分部事实上的有效保留率显著提升至接近官方 DeepSeek 水平。

---

## 二、核心问题 2：公共 LLM 网关双池与长超时升级后，画像侧需同步对齐的约束清单

公共网关本轮已落地（见 `config/13_llm.json` 与 `utils/llm/`）：
- **双池分流**：
  - `shared_semantic`（逻辑路由 `semantic_extraction`、`corporate_action_title_classification`）：以低成本高性价比的 `scorpio:deepseek-flash`（3 上游聚合，RPM=30、hard_max_concurrency=60、attempt_timeout=420s、`min_output_tokens=32768`、`max_retries=2`）、`zai:glm-5.3-flash` 与官方 `deepseek:deepseek-flash` 组成；移除慢速高价的 `scorpio:grok-4.7`。
  - `workpaper_review`（逻辑路由 `workpaper_review`）：专用于独立源审查与深推理核验，以 `scorpio:grok-4.7`（`reasoning_effort="high"`）为主，故障转移到 `deepseek:deepseek-flash` / `scorpio:deepseek-flash`（排除不适合严格审查的 `zai:glm-5.3-flash`）。
- **网关侧约束同步放宽**：
  - 所有 LLM profile 的 `attempt_timeout_seconds`、`timeout_seconds`、`queue_timeout_seconds` 均已拉长；
  - `LlmProfile` 新增 `min_output_tokens`（`scorpio:deepseek` 设为 `32768`，自动兜底防止严上限上游截断）并修复 `disable_thinking` 从 JSON 加载；
  - `DEFAULT_FAILOVER_CODES`、`pool.failover.on` 与 `pool._health_failure` 纳入 `response_truncated`；
  - `LlmRunBudget` 单次开发未定价输出上限由 `16_384` 提升至 `32_768`；
  - 共享 `httpx.AsyncClient` 连接池由 `max(...)` 改为按 provider resource 聚合 `sum(...)`，防止高并发多源时触发 `httpx.PoolTimeout`。

但代码中**仍存在多处画像业务侧自持的超时、预算、并发与输出上限约束**，若不协同调整，会在网关放行之前提前截断长任务：

| 序号 | 代码位置 | 当前约束 | 对新 LLM 双池/长超时的影响 | 建议调整方向 |
| --- | --- | --- | --- | --- |
| 1 | `research/company_profile/operations.py:141`<br>`research/business_profile_async_production.py:67, 3771`<br>`scheduler/tasks.py:8842` | `DEFAULT_MAX_ELAPSED_SECONDS = 300.0`<br>`StageBudget.max_elapsed_seconds = 300.0` | **低于单次 LLM `attempt_timeout_seconds=420s` / `480s`**；单只公司或单阶段极易在 LLM 返回前即判定 `budget_exhausted` 停止领任务 | 提高默认值（建议单任务/阶段至少 `>= 1800s`，批量任务按 `items * 预估耗时 / concurrency` 计算），避免默认 300s 误杀 |
| 2 | `research/company_profile/operations.py:2104-2153` | `max_elapsed_seconds -= time.monotonic() - entry_started`（把全市场候选注册表加载、共享资产准备等前置耗时直接从 LLM 执行预算中扣减） | 全市场注册表加载与本地 PDF 准备可能耗时数十秒甚至数分钟，直接挤占后续 LLM 阶段的可用时间窗，导致未入队即报 `entry budget exhausted before enqueue` 或阶段提前耗尽 | 将 **前置准备耗时（registry / PDF download / PDF parse）** 与 **LLM 执行阶段超时预算** 分开计量，或在入队前仅对准备阶段设独立上限，不直接扣减 LLM 单次/阶段超时 |
| 3 | `research/company_profile/operations.py:1717-1759` | `StageBudget(max_concurrency=1)` 且 `for stage in WORK_STAGES` 串行逐阶段 drain | 开发期小批量可控；但进入大批量自动处理（数十/数百/数千家公司）时，PDF 解析（受 `orchestration.resource_limits.document_parse <= 8` 限制）若与 LLM 阶段耦合在同一单任务预算中，慢 PDF 会直接阻塞 LLM 吞吐并拉高排队超时风险 | 批量生产阶段建议采用 `utils/llm/orchestration/pipeline.py` 的阶段解耦流水线（下载/解析与 LLM 提取/审查分离排队），避免 PDF 解析占用 LLM 并发槽和阶段超时配额 |
| 4 | `research/company_profile/workpaper_llm.py:91-92, 506, 586` | `workpaper_max_output_tokens = 12_000`、选章节 `max_output_tokens = 2500`、`logical_request_timeout_seconds = 620` | 网关已在 `scorpio:deepseek` 上通过 `min_output_tokens=32768` 自动向上兜底，但调用侧若仍只传 `logical_request_timeout_seconds=620`，在 `scorpio:deepseek`（420s attempt）+ 故障转移 1 次时预算偏紧（620s/2=310s < 420s） | 建议将画像默认 `logical_request_timeout_seconds` 提升至 `1200`~`1500s`（审查 `1800s`），并将选章节/抽取的显式 `max_output_tokens` 按需放宽（网关预算已支持 `32768`） |
| 5 | `research/company_profile/task_entry.py:44-49, 287-312` | 冻结单源计划会 `replace(config, profiles=profiles, routes={}, pools={})`、固定 `max_retries=1`、写死 `max_output_tokens=12000`、`review_max_output_tokens=16384`、单计划上限 `seconds <= 12600` / `physical_requests <= 96` | 单源冻结验证卡可继续保持隔离；但面向后续扩量批量处理时，若继续清空 `routes={}/pools={}` 将无法享受双池加权负载均衡与跨源 `response_truncated`/超时故障转移 | 保留单源冻结卡路径不动；为下一阶段多公司批量卡新增“逻辑路由模式”支持：抽取/选章节走 `semantic_extraction`（`shared_semantic` 池），独立源审查走 `workpaper_review`（`workpaper_review` 池），并同步放开单批次 `seconds` 与 `physical_requests` 上限 |
| 6 | `research/company_profile/reading_budget.py:63-125` | `_profile_payloads` 与 `request_bounds` 直接以 `request.max_output_tokens` 计算预占单元，未叠加 `profile.min_output_tokens` | 若 `scorpio:deepseek` 实际发送 `max(request.max_output_tokens, 32768)`，预检估算的 `reservation_units` 可能低于实际 `LlmRunBudget` 预留量，导致预检通过而真实发送时预算不足 | 在 `_profile_payloads` / `_meter_payload` 构建 payload 时同步传入 `effective_max_output_tokens = max(request.max_output_tokens, profile.min_output_tokens)`，使预检与网关真实发送口径完全一致 |

---

## 三、推荐接入顺序（面向画像团队）

1. **第一步（收益最大、风险最低）**：在 `workpaper_metric_format.py` 与 `workpaper_llm.py` 中启用 `v3` 并评估单指标级 `v4` 非降级格式保留策略，消除 `scorpio:deepseek-flash` 与 `zai:glm-5.3-flash` 的整条分部事实误隔离。
2. **第二步（防误杀长请求）**：同步调高 `operations.py` / `StageBudget` 的 `DEFAULT_MAX_ELAPSED_SECONDS` 并拆分前置准备（注册表/PDF 解析）与 LLM 执行的超时计时；同步对齐 `reading_budget.py` 与 `min_output_tokens`。
3. **第三步（切入双池批量路由）**：进入多公司批量阶段时，将抽取/选章节接入逻辑 profile `semantic_extraction`，将独立源审查接入逻辑 profile `workpaper_review`，自动获得成本最优权重、32K 防截断兜底与跨源故障转移能力。
