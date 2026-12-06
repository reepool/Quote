## Why

在 6.GX 六份年报源核诊断中，自动流程仍未通过实效门槛（4 个明确错误仅处置 2/4、4 个“不适用”未确证扩义 0/4 收窄），同时伴随 263 万保守 token 账本、36 分钟墙钟耗时与 `unknown` 费用。逐回执排查表明，瓶颈并非单一“模型理解上限”，而是四类可验证、可修复的 LLM 提示词、上下文架构与路由记账缺陷叠加所致：

1. **提示词精简退化**：当前 `v18.stage-bound` + `v10` 审稿指令丢失了旧版两条通用原则（披露项“不适用”不等同于未发生重大变化；原文 `近/约/超/突破` 等近似限定词不得静默标准化为 `exact`），导致 4/4 未确证扩义及 `约64%→64%` 指标限定漏检。
2. **单次巨石审稿导致长上下文注意力衰减与超高思考耗时**：单次初核将 ~10 万字符全文、44–78 条事实、71–98 个指标和 1.2 万字符指令打包进一次请求，导致单次 `grok-4.7 high` 消耗 3.7 万–4.8 万 reasoning tokens（4.5–6.7 分钟/次），仍漏检紧邻跨页引用（`oi-n03` p50 vs p51）与局部近似限定（`F-OD-02/metric[4]`）。
3. **缺少极窄的纯字面一致性预检提示**：正文或绑定原文显式含 `约64%` 而对应指标为 `qualifier="exact"`、或绑定原文仅含“不适用”而正文扩写“未发生重大变化”等纯字面矛盾，全部依赖 LLM 在百条指标中肉眼排查，浪费模型注意力。
4. **审核池单点塌缩、503 虚假烧账与缓存未命中**：`workpaper_review` 池内 `scorpio:chatgpt-sol` 6/6 快速返回 HTTP 503（0.6–2.4s），使实际审稿 100% 塌缩至单一 `grok-4.7`，且 `LlmRunBudget` 将快速 503 当成未知 usage 永久扣减 **160.8 万保守 token 预留（占 263 万总账本 61.1%）**；同时 `source_text` 位于动态 JSON 内导致跨阶段 `cached_tokens` 仅 1,152，且缺少渠道单价/厂商诊断费用字段映射导致费用持续 `unknown`。

## What Changes

本变更在不新建平行流水线、不增加第三审/多模型投票循环、不新增公司/行业词表、不放宽原 95%/99% 验收门槛且不触碰现有 119 家 / 601 文件研究库的前提下，沿现有唯一业务 owner（`research/company_profile/` 与 `utils/llm/`）引入显式版本化的修复与优化能力：

- **恢复丢失的两条通用语义原则（新显式版本 `v11` / `v19`）**：在抽取与源核指令中显式补回“披露项勾选‘不适用’≠经济无变化”与“保留 `近/约/超/突破/左右` 近似/边界限定词，不得静默标为 `exact`”，并在压缩输出指令中避免弱化非 `exact` 指标的限定显式性。
- **事实锚定分片聚焦审稿（Fact-Anchored Focused Review）**：在新版本审稿模式下，将原单次 10 万字巨石初核拆解为同一源核阶段内的两类低负载子任务，并确定性聚合为原有 `WorkpaperSubjectReviewResponse` / `WorkpaperQualityReview` 契约：
  1. **证据聚焦事实/指标核查分片**（每片 8–12 条事实，**仅提供该片事实自身绑定的 `evidence_ids` 原文**与必要紧凑释义），从结构上阻断“因读到未绑定页而脑补放行引用缺失”的幻觉，并把单次审稿上下文由 ~10 万字降至 ~0.5–1.5 万字；
  2. **轻量宏观主干漏项核查**（面向选定章节与极简事实摘要索引，专核主营/产品/赚钱机制重大遗漏，不受百条细碎指标干扰）。
  仍严格保留“至多一次合并修订 + 自身终核”闭环，不引入第三审或循环至一致。
- **扩展纯字面一致性预检提示（仅作为不可信技术信号，不替 LLM 裁决）**：沿现有 `source_validation_feedback` 通道新增两类公司无关、纯字面确定性诊断信号（`metric_qualifier_mismatch` 与 `disclosure_na_expansion_risk`），只高亮给审稿模型重点核验，程序严禁自动删句、猜测数值/限定或覆盖语义判断。
- **跨阶段稳定前缀布局（Prompt Cache 友好）**：在 `workpaper_review.py` / `stage5_provider.py` 的新版本消息组装中将不可变 `source_text`（与静态报告元数据）置于固定前缀消息位置，提升初核/宏观核查/修订/终核间的上游缓存命中率。
- **网关 503 零推理失败账本结算、审核池健康治理与费用/思考遥测**：
  1. 在 `utils/llm/budget.py` 与 `utils/llm/client.py` 中区分“明确到达模型前被 HTTP 503/429/5xx 拒绝且 0 流式输出”的 `http_rejected_no_inference` 与“超时/断流未知 usage”的 `unknown_reserved`，不再让 1 秒 503 永久占用 25 万+ 保守 token 预留（仍计入物理请求数、恢复上限与审计记录）；
  2. 增强 `workpaper_review` 池成员健康与熔断可观测性，支持在真实运行预检阶段检测并拦截 100% 503 失效成员，报告实际审核模型异构度，防止静默塌缩为单模型；
  3. 在 `LlmUsage` 与预算快照中向后兼容地保留 `cached_tokens`、`reasoning_tokens` 及供应商诊断字段 `provider_cost_usd_ticks`，并支持冻结人民币单价表与诊断 USD 字段分列展示（不伪造人民币总额）。

### Non-Goals

- 不修改主研究库（119 家 / 601 文件）、不回算历史 6.GU/6.GV/6.GX 成绩、不降低正式 95%/99%/18/19 门槛。
- 不授权本变更内自动发起新的 20 家 / 100 家扩批或启用生产权限；任何真实模型复验须在离线闭环通过后另获明确预算与外传授权。
- 不新增公司特例词表、开放语义正则改写器、第三方审核平台或第三轮模型投票机制。
- 不向 `data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py` 新增业务逻辑。

## Capabilities

### New Capabilities
- `company-profile-focused-source-review`: 定义公司画像新版本（`v11` / `v19`）的通用语义原则恢复、事实锚定分片聚焦审稿（含宏观主干漏项分离与确定性结果聚合）、纯字面一致性预检提示（`metric_qualifier_mismatch`、`disclosure_na_expansion_risk`）、跨阶段稳定前缀缓存布局，以及离线回归与有界对照复验合同。

### Modified Capabilities
- `common-llm-gateway`: 补充前推前 HTTP 拒绝（如 0 推理快速 503）的保守账本结算分类、审核池成员健康与异构度可观测性要求，以及 `LlmUsage`/账本对 `cached_tokens`、`reasoning_tokens`、`provider_cost_usd_ticks` 的向后兼容透传。

## Impact

- **受影响业务模块（沿现有唯一 owner，无第二条路径）**：
  - `research/company_profile/workpaper.py`（版本常量、可选预检诊断字段兼容、lineage 辅助）
  - `research/company_profile/workpaper_llm.py`（`v11` 抽取/选章指令与处理身份定义）
  - `research/company_profile/workpaper_review.py`（`v19` 审稿指令、事实锚定分片聚焦审稿编排与聚合、纯字面预检信号构造、分片 calls/receipts 归属）
  - `research/company_profile/stage5_provider.py`（稳定前缀消息组装与新版本 purpose/schema 接线）
  - `research/company_profile/task_entry.py` & `research/company_profile/reading_budget.py`（新版本 identity 透传与预算/恢复口径对齐，旧默认保持不变）
- **受影响公共网关模块**：
  - `utils/llm/models.py`（`LlmUsage` 可选遥测字段兼容扩展）
  - `utils/llm/budget.py`（快速 HTTP 拒绝零推理结算状态、诊断遥测记录与账本统计）
  - `utils/llm/client.py` & `utils/llm/orchestration/pool.py`（传入 HTTP 状态码/流式字节判据到 `settle`、池健康状态摘要与连续失败保护）
  - `config/13_llm.json`（仅在明确验证与授权后调整失效成员权重或补充冻结价格表，离线实现阶段默认不改共享配置）
- **生产不变量**：旧默认 `processing_identity`、旧 `v10`/`v18` 历史回放与 hash 血缘、主研究 API 读取投影（119 家 / 601 文件）与日常行情/调度/财报采集链全部零影响。
