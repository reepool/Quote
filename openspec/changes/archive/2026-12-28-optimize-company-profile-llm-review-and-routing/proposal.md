## Why

在 6.GX 六份年报源核诊断中，自动流程仍未通过实效门槛（4 个明确错误仅处置 2/4、4 个“不适用”未确证扩义 0/4 收窄），同时伴随 263 万保守 token 账本与约 36 分钟业务耗时。逐回执排查与历史对比（6.GU/6.GV/6.GX 及实时探活）表明，模型本身与既有负载均衡通道并无永久故障，瓶颈由四类可验证、可修复的提示词、上下文架构与网关记账/熔断缺陷叠加所致：

1. **提示词精简退化**：当前 `v18.stage-bound` + `v10` 审稿指令丢失了旧版两条通用原则（披露项“不适用”不等同于未发生重大变化；原文 `近/约/超/突破` 等近似限定词不得静默标准化为 `exact`），导致 4/4 未确证扩义及 `约64%→64%` 指标限定漏检。
2. **单次巨石审稿导致长上下文注意力衰减与超高思考耗时**：单次初核将 ~10 万字符全文、44–78 条事实、71–98 个指标和 1.2 万字符指令打包进一次请求，导致单次 `grok-4.7 high` 消耗 3.7 万–4.8 万 reasoning tokens（4.5–6.7 分钟/次），仍漏检紧邻跨页引用（`oi-n03` p50 vs p51）与局部近似限定（`F-OD-02/metric[4]`）；同时全文包含相邻页反而诱发模型对未绑定页引用缺失“脑补放行”。
3. **缺少极窄的纯字面一致性预检提示**：正文或绑定原文显式含 `约64%` 而对应指标为 `qualifier="exact"`、或绑定原文仅含“不适用”而正文扩写“未发生重大变化”等纯字面矛盾，全部依赖 LLM 在百条指标中肉眼排查，浪费模型注意力。
4. **临时 503 在本地被放大（虚假烧账 + 固定冷却期）与跨阶段缓存未命中**：`workpaper_review` 池内 `scorpio:chatgpt-sol` 在 6.GU（9/9）、6.GV（12/13）及当前探活均正常，6.GX 遭遇的是上游约 36 分钟临时 503 波动；负载均衡自动 failover 至 `grok-4.7` 正常工作，但 `LlmRunBudget` 将 6 次 1 秒失败、0 推理的 HTTP 503 当成 `unknown_reserved` 永久扣减 **160.8 万保守 token 预留（占 263 万总账本 61.1%）**，且固定 `open_seconds=60` 在 5 分钟长耗时任务下每次都会重置探测；此外 `source_text` 位于动态 JSON 内导致跨阶段 `cached_tokens` 几乎为 0（仅命中模型固定前缀）。

## What Changes

本变更严格遵循“质量第一（保持配置的 `high`/`xhigh` 推理强度不降档）”、不新建平行流水线、不增加第三审/多模型投票循环、不新增公司/行业词表、不放宽原 95%/99% 验收门槛、不触碰现有 119 家 / 601 文件研究库的前提下，沿现有唯一业务 owner（`research/company_profile/` 与 `utils/llm/`）引入显式版本化的修复与优化能力：

- **恢复丢失的两条通用语义原则并解耦抽取/审稿版本（`v11` 与 `v19` 正交可选，完整继承 `v10` / `v18`）**：
  - `v11`（`section_guide_version`）用于新首读/抽取，补回“披露项勾选‘不适用’≠经济无变化”与“保留 `近/约/超/突破/左右/以上` 近似限定词”；
  - `v19`（`workpaper_review_policy`）用于聚焦源核，通过 `CompanyProfileTaskPlan.v2` 新增向后兼容的可选字段 `workpaper_review_policy` 独立启用，使 `review_batch` 可在不改变原 `v10` 草稿 `section_guide_version` 的前提下直接对 6.GX 冻结草稿运行 `v19` 对照复验；
  - 通过集中版本集合 helper 覆盖 `workpaper.py`、`workpaper_llm.py`、`workpaper_review.py`、`workpaper_delivery.py` 与 `runtime.py` 全部白名单校验，完整继承 `v10`/`v18` 的表格列不确定性框架、释义页索引、局部主体/指标限用与唯一 ID 绑定，杜绝版本号漏列或静默降级。
- **事实锚定分片聚焦审稿（Fact-Anchored Focused Review）与下游投递/续跑兼容**：在新版本 `v19` 审稿模式下，严格保持 `high`/`xhigh` 推理强度，统一采用无特例分支的两步初核契约（始终执行 $K \ge 1$ 个证据锚定分片 + 1 次完整包宏观核查），并确定性聚合为原有 `WorkpaperQualityReview` 契约：
  1. **证据聚焦事实/指标核查分片**（每片默认 8–12 条事实，小稿如 7 条事实自动为 $K=1$ 片，**仅提供该片事实自身绑定的 `evidence_ids` 原文**与有界紧凑释义，严格排除未引用相邻业务页），从结构上阻断跨页脑补放行，将单次审稿上下文由 ~10 万字降至 ~0.5–1.5 万字；
  2. **轻量宏观主干漏项核查**（面向完整选定 `SectionPacket` 与剔除 `metrics[]` 的极简事实摘要，全稿模式专核三问与主要收入构成遗漏及 `limitations` 矛盾，`enrich` 模式仅核 `targeted_reading.targets` 与 `limitations`）。
  下游仍保持“**至多一次合并修订（接收完整 `SectionPacket` 以便补绑跨页引文）+ 一次自身终核（接收完整 `SectionPacket`）**”闭环；同步更新 `workpaper_delivery.py`、`workpaper_source_requests.py`、`workpaper_review.py`（动态 `call_ids` 与按 `request_id` 索引的阶段原子续跑）、`reads.py`（多模型 `review_models`）、`runtime.py` 与 `task_entry.py`（分片请求预算基线）。
- **扩展纯字面一致性预检提示（仅作为不可信技术信号，不替 LLM 裁决）**：沿现有 `source_validation_feedback` 通道新增两类公司无关、纯字面确定性诊断信号（`metric_qualifier_mismatch` 与 `disclosure_na_expansion_risk`），只高亮给审稿模型重点核验，程序严禁自动删句、猜测数值/限定或覆盖语义判断。
- **跨阶段稳定前缀布局（真正可命中的 Prompt Cache 前缀）**：在 `utils/llm/client.py` 新增默认关闭、向后兼容的 `schema_instruction_position` 选项，并在 `stage5_provider.py` 的 `v11`/`v19` 请求中将**跨阶段字节完全一致的静态安全/JSON 系统提示 + 不可变 `report`/`source_text`** 放在 token 0 前缀位置，将随阶段变化的 `compact_schema_instruction(model_schema)`、阶段指令与可变载荷放在末尾 `user` 消息——同时完整保留网关全量 `validate_data` 与 `max_schema_repair_attempts=1`，确保同审核池同模型下的“宏观核查 → 自身终核”与同源重试真正命中上游 KV 前缀缓存（不承诺跨模型池的 `repair` 共享缓存）。
- **网关 503 零推理账本结算、熔断指数退避与最小必要遥测**：
  1. 在 `utils/llm/budget.py` 与 `utils/llm/client.py` 中区分“明确前置拒绝（HTTP `429`/`503`）且 0 流式正文/0 思考输出”的 `http_rejected_no_inference` 与“超时/断流/模糊 5xx 未知 usage”的 `unknown_reserved`，不再让 1 秒 503 永久扣减 25 万+ 保守 token 预留（仍计入 `physical_requests`、`LogicalRecoveryPolicy` 恢复上限与完整审计记录）；
  2. 在 `utils/llm/orchestration/pool.py` 中为连续 `half_open` 探测失败增加有界指数冷却退避（如 `open_seconds` 翻倍至上限 `300s`，一旦恢复立即重置），减少持续抖动期无效 503 探测，保留既有负载均衡与自动恢复；
  3. 在 `LlmUsage` 与预算快照中向后兼容地保留 `cached_tokens` 与 `reasoning_tokens`（用于直接观测前缀缓存命中与分片后思考量变化），不新增费用单价推算或新预检平台。

### Non-Goals

- **严禁降低推理质量**：不得降低 `reasoning_effort`（继续保持 `high`/`xhigh`）或开启 `disable_thinking`。
- **不新增费用推算或池替换/预检接口**：当前不需要通过单价或 `cost_in_usd_ticks` 推算实际成本，也不替换现有正常的 `workpaper_review` 双模型负载均衡成员或新增池探测接口。
- 不修改主研究库（119 家 / 601 文件）、不回算历史 6.GU/6.GV/6.GX 成绩、不降低正式 95%/99%/18/19 门槛。
- 不授权本变更内自动发起新的 20 家 / 100 家扩批或启用生产权限；任何真实模型复验须在离线闭环通过后另获明确预算与外传授权。
- 不新增公司特例词表、开放语义正则改写器、第三方审核平台或第三轮模型投票机制。
- 不向 `data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py` 新增业务逻辑。

## Capabilities

### New Capabilities
- `company-profile-focused-source-review`: 定义公司画像新版本（`v11` / `v19`）的通用语义原则恢复与 `v10`/`v18` 完整继承、事实锚定分片聚焦审稿（含宏观主干漏项分离、全包修订/终核闭环、下游投递/只读投影/预算兼容）、纯字面一致性预检提示（`metric_qualifier_mismatch`、`disclosure_na_expansion_risk`）、跨阶段稳定前缀缓存布局，以及离线回归与有界对照复验合同。

### Modified Capabilities
- `common-llm-gateway`: 补充前推前 0 推理 HTTP 拒绝（如快速 503）的保守账本结算分类、连续 `half_open` 失败的有界指数熔断冷却退避，以及 `LlmUsage`/账本对 `cached_tokens`、`reasoning_tokens` 的向后兼容透传。

## Impact

- **受影响业务模块（沿现有唯一 owner，无第二条路径）**：
  - `research/company_profile/workpaper.py`（`v19` 版本常量与集中兼容判定、纯字面预检辅助函数）
  - `research/company_profile/workpaper_llm.py`（`v11` 抽取/选章指令与处理身份定义）
  - `research/company_profile/workpaper_review.py`（`v19` 审稿指令、事实锚定分片聚焦审稿与宏观核查编排、动态 `call_ids` 回执收集、聚合与续跑边界）
  - `research/company_profile/workpaper_delivery.py`、`workpaper_source_requests.py`、`reads.py`、`runtime.py`（`v19` 白名单接入、分片 `calls` 统一校验与多模型 `review_models` 汇总，旧单次调用完全不变）
  - `research/company_profile/stage5_provider.py`（`v11`/`v19` 稳定前缀消息组装与末尾阶段 schema 放置）
  - `research/company_profile/task_entry.py` & `research/company_profile/reading_budget.py`（新增可选 `workpaper_review_policy` 字段解耦 `v10` 草稿的 `v19` 复核、分片物理请求预算基线校准，旧默认保持不变）
- **受影响公共网关模块**：
  - `utils/llm/models.py`（`LlmUsage` 可选 `cached_tokens`/`reasoning_tokens` 解析；`LlmRequest` 可选 `schema_instruction_position` 默认 `"prefix"`）
  - `utils/llm/budget.py` & `utils/llm/client.py`（支持 `schema_instruction_position="tail_user"` 保持全量 schema 校验与修复；传入 `status_code` 到 `settle`、0 推理快速 HTTP 拒绝结算与遥测汇总）
  - `utils/llm/orchestration/pool.py`（连续 `half_open` 探测失败的有界指数冷却退避）
- **生产不变量**：旧默认 `processing_identity`、旧 `v10`/`v18` 历史回放与 hash 血缘、主研究 API 读取投影（119 家 / 601 文件）、共享 `config/13_llm.json` 及日常行情/调度/财报采集链全部零影响。
