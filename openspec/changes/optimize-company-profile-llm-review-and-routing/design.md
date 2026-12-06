## Context

在 `restore-company-profile-llm-led-generalization` 路线下的 6.GX 阶段实效诊断中（见 `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-review-effect-and-stage-decision-20261206/result.md`），六家已见公司（`000626.SZ`、`600926.SH`、`300308.SZ`、`603882.SH`、`300413.SZ`、`000157.SZ`）的原初核稿经修复 `v10` 接线后完成了 6/6 源核链，24/24 正控核心含义保留且 18/18 采纳修订全部有源、零新错，但仍未通过实效门槛：

- 4 个明确错误仅处置 2/4（漏检杭州 `oi-n03` 相邻页 p51 缺失自身引用、中际 `F-OD-02/metrics[4]` `约64% → 64% exact`）；
- 4 个“不适用”未确证扩义 0/4 收窄（`MC03`、`MC-F2`、`mc-n2`、`MC-N1` 全部原样放行）；
- 24 次物理请求消耗 2,632,631 保守账本、业务墙钟 ~35 分 54 秒、费用 `unknown`。

对 24 份原始回执与现行源码（`workpaper_review.py`、`workpaper_llm.py`、`workpaper.py`、`stage5_provider.py`、`utils/llm/budget.py`、`utils/llm/client.py`、`config/13_llm.json`）逐项核查后，确认上述问题由四项明确的技术根因共同造成：

1. **提示词精简退化**：6.GG/6.GM/6.GW 演进中，`v10`/`v18` 的 `evidence_review` 路径覆盖了旧 `REVIEW_INSTRUCTIONS`（第 164–166 行）与 `WORKPAPER_COMPACT_CORE_INSTRUCTIONS`（第 118、121 行），丢失了“勾选‘不适用’≠未发生重大变化”与“保留 `近/约/超/突破` 近似限定”两条通用规则。
2. **单次全量巨石审稿注意力过载**：单次初核同时传入 ~100K 字符全文、44–78 条事实、71–98 个指标和 12K 指令（51K–63K input tokens），迫使 `grok-4.7 high` 单次消耗 37K–48K reasoning tokens（275–402 秒），且全文中存在的相邻页内容（如 p51）反而诱发模型“脑补放行”未绑定页的引用缺失（`oi-n03`）。
3. **纯字面确定性信号缺失**：同一条 fact 正文与原文均含 `约64%` 而 `metrics[4]` 为 `64% exact`，或绑定原文仅含“不适用”而正文扩写“未发生重大变化”，目前完全无本地预检提示。
4. **网关记账、缓存与路由缺陷**：`scorpio:chatgpt-sol` 6/6 在 0.6–2.4s 内 HTTP 503，但 `LlmRunBudget` 对 0 推理快速 503 按 `unknown_reserved` 永久扣减 1,608,155 tokens（占总账本 61.1%）；`source_text` 嵌在动态 JSON 内部导致跨阶段 `cached_tokens` 仅 1,152；`LlmUsage` 未透传 `cached_tokens`、`reasoning_tokens` 和 `cost_in_usd_ticks`。

## Goals / Non-Goals

**Goals:**
- **G1（语义口径完整）**：引入显式版本 `v11`（section guide）/ `v19`（focused source review），在不增加公司词表或行业规则的前提下，在抽取与源核两端恢复“不适用≠无变化”和“近似/边界限定词保真”两条通用原则。
- **G2（审稿聚焦提准降耗）**：在 `workpaper_review.py` 现有唯一 owner 内，将单次 100K 字符巨石初核拆解为“证据锚定事实/指标分片核查（仅喂该片自身绑定 `evidence_ids` 与必要释义）+ 1 次轻量宏观主干漏项核查”，确定性聚合为原有 `WorkpaperSubjectReviewResponse` / `WorkpaperQualityReview` 契约，不增加第三审或投票循环。
- **G3（确定性辅助、不越权裁决）**：在 `_source_validation_feedback` 中增加纯字面、公司无关的 `metric_qualifier_mismatch` 与 `disclosure_na_expansion_risk` 两种不可信技术提示，辅助审稿模型聚焦高风险点，严禁程序改写正文或替代语义裁决。
- **G4（跨阶段缓存与网关记账修正）**：将不可变 `source_text` 固定为跨阶段前缀以提升上游 Prompt Cache 命中；在 `utils/llm/budget.py` 与 `client.py` 中对 0 推理快速 HTTP 拒绝释放虚假 token 预留（保留物理次数与恢复上限），并补充池异构度与 `cached_tokens`/`reasoning_tokens`/`provider_cost_usd_ticks` 遥测。
- **G5（严格生产与历史不变量）**：旧默认身份、`v10`/`v18` 历史回放与 hash、主库 119 家 / 601 文件及所有历史成绩零改动；四个受控核心大文件（`data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py`）零新增业务逻辑。

**Non-Goals:**
- 不新增公司特例正则、词表或程序语义裁决器。
- 不新增第三轮审稿、多模型投票或循环修复直至意见一致。
- 不在未获单独用户预算授权前发起任何真实模型调用或 20/100 家扩批。
- 不直接修改共享生产配置 `config/13_llm.json` 的启用状态或默认路由（仅提供预检诊断能力，实际池成员替换需明确运维/用户确认）。

## Decisions

### Decision 1: 显式版本化 `v11` / `v19`，完全隔离旧身份与历史回放
- **选择**：新增显式常量：
  - `FOCUSED_REVIEW_SECTION_GUIDE_VERSION = "company_profile_section_guide.2026-12-06.focused-review.v11"`（`workpaper_llm.py`）
  - `WORKPAPER_FOCUSED_REVIEW_POLICY = "company_profile_workpaper_review.v19.focused-source-review"`（`workpaper.py` / `workpaper_review.py`）
  - 通过 `workpaper_processing_identity(..., focused_review=True)` 及现有 `CompanyProfileTaskPlan.v2` 显式 opt-in；默认不切换历史入口。
- **理由**：符合项目 OpenSpec/验收要求——所有历史 `v8`/`v9`/`v10`、`v15`–`v18` 回放与 hash 验证保持字节级兼容，且新旧版本可在冻结样本上做严格对照。
- **备选方案**：直接就地修改 `v10`/`v18` 字符串。拒绝原因：会破坏既有回归测试与历史 wire hash 追溯，且混淆 6.GX 历史基线归因。

### Decision 2: 单阶段内“证据锚定分片 + 轻量宏观核查”，确定性聚合进现有 `WorkpaperQualityReview`
- **选择**：在 `review_workpaper`（`workpaper_review.py`）的 initial review 步骤内，当 `review_policy == WORKPAPER_FOCUSED_REVIEW_POLICY` 时执行两类聚焦调用（同属 initial review 阶段，不改变后续“至多 1 次合并 repair + 1 次 own-final verify”闭环）：
  1. **Evidence-Anchored Shards**：按确定性顺序（element 顺序 → fact 顺序）将草稿 facts 按 `focused_review_shard_size`（默认 `10` 条，可配置 `6..15`）切分为 $K$ 片。
     - **关键隔离设计**：每片构造子集 `SectionPacket`，**只包含该片 facts 实际引用的 `evidence_ids`**，外加本报告已选包中的紧凑释义/定义片段（按 `section_path` 含“释义/定义”且字符数有界识别，避免跨页业务正文渗入）。**严禁将未被引用的业务相邻页塞入该片**。
     - **直接收益**：对于 `600926.SH/oi-n03`（正文提“客服中心”，但仅绑 `source-0046/p50`，“客服中心”实际在 `source-0047/p51`），聚焦分片里根本不存在 p51，模型无法通过全局上下文脑补放行，必检出自身引用不足；同时单片输入从 ~100K chars 降为 ~5K–15K chars，显著抑制长上下文注意力衰减与过度 reasoning。
     - 每片沿用现有 `WorkpaperSubjectReviewResponse`（不含 `source_requests`），只审该片 `facts` 与 `fact_hashes`，并携带该片相关的 `source_validation_feedback`。
     - 分片之间在现有网关并发配额内可有限并发（或受 `LlmRunBudget` 约束），每片使用唯一 `request_id`：`{work_id}:workpaper:review:shard-{i:02d}`。
  2. **Macro Core-Omission Check**：仅在完整首读/全稿复核（且未禁用宏观核查）时执行 1 次轻量调用（`request_id = f"{work_id}:workpaper:review:macro"`）：
     - 输入为完整选定 `source_text` + 极简 `draft_summary`（仅每条 fact 的 `fact_id`、`element`、`period`、`subject_scope`、`text` 摘要与 `limitations`，**剔除全部 `metrics[]` 与 `fact_hashes`**）。
     - 职责仅限：① 识别三问（主营/产品服务/赚钱机制）与主要收入构成的重大遗漏（`possible_omission`）；② 校验草稿 `limitations` 是否与所选原文矛盾；③ 可选产出 `source_requests` / `source_request_outcomes`。禁止在宏观核查中重复对已有单条 fact 的细碎指标做全量重审。
  3. **确定性聚合与 fail-closed**：
     - 校验 $\bigsqcup_{i=1}^{K} \text{shard}_i.\text{reviewed\_fact\_ids} == \text{all\_fact\_ids}$ 且无重复无遗漏；
     - 对各片 findings 自动加确定性前缀（如 `S01:`、`M:`）防止 `finding_id` 冲突；
     - 所有分片与宏观调用均以独立真实 `WorkpaperModelCall` 写入 `WorkpaperQualityReview.calls`（通过统一 helper 汇总 usage，绝不重复计费或伪造合并回执）；
     - 任意分片失败即整链 fail-closed 为 `incomplete`/`failed`，绝不放行未审分片。
- **物理请求数与预算对齐**：对 40–70 条事实的报告，初核由 1 次大调用变为 4–7 次小分片 + 1 次宏观（共 ~5–8 次逻辑调用，后续仍为至多 1 次 repair + 1 次 verify，合计 ~7–10 次逻辑调用）。`WorkpaperModelCall.purpose` 继续复用 `review_profile_workpaper`（通过 `request_id` 后缀 `:shard-01`/`:macro` 区分，或增加向后兼容的可选元数据），并对齐 `reading_budget.py` / `task_entry.py` 的单公司请求上限（现有 `max_requests` 在 `company_profile_workpaper_development.2026-11-11` 已达 `192`，单股计划预算仅需在新建计划中按分片数合理配置，如 20–24 物理请求）。
- **备选方案**：
  - *备选 A：保持单次 100K 全量审稿，只改提示词*。拒绝原因：6.GX 已证明 100K+78 facts+98 metrics 单次调用存在严重长上下文注意力衰减与 400s/48K reasoning 耗时，且全文包含相邻页会天然掩盖跨页引用缺失。
  - *备选 B：引入第三轮审稿或双模型投票*。拒绝原因：违反产品需求 §3.2.6 明确禁令，且无法消除单次长上下文瓶颈。

### Decision 3: 窄确定性字面预检信号只走现有 `source_validation_feedback`（零改写、零词表）
- **选择**：在 `workpaper.py` 新增纯函数 `collect_literal_consistency_advisories(paper) -> list[dict]`，由 `workpaper_review.py` 的 `_source_validation_feedback(paper)` 在 `v19` 下汇总进现有的 `source_validation_feedback` 字段（仍显式声明 `trust: "untrusted_program_diagnostics_not_source_evidence"`）：
  1. **`metric_qualifier_mismatch`**：
     - 触发条件（全部满足）：`metric.qualifier == "exact"` 且 `metric.raw_value` 不以 `近/约/超/超过/突破` 开头；且在同一 `fact.text` 或其绑定的 `evidence_ids` 原文片段中，该指标数值字面（支持千分位与 `%`）紧邻前/后窗口（如前 4 字或后 3 字内）出现 `约|近|超|超过|突破|左右|以上`。
     - 输出：`{"kind": "metric_qualifier_mismatch", "fact_id": ..., "metric_index": idx, "raw_value": ..., "matched_excerpt": ...}`。
  2. **`disclosure_na_expansion_risk`**：
     - 触发条件（全部满足）：`fact.text` 含有 `未发生重大变化|未发生重大调整|无重大变化` 等强否定扩写子句；且其绑定 `evidence_ids` 原文含 `不适用`，且原文去空白后**不包含**该强否定字面短语。
     - 输出：`{"kind": "disclosure_na_expansion_risk", "fact_id": ..., "evidence_ids": [...], "reason": ...}`。
- **边界保护**：
  - 仅作为给审稿模型的“复核焦点提示”，绝不触发本地拒绝、绝不修改 `fact.text` 或 `metric.qualifier`；
  - 若某报告原文确实明确写着“报告期内公司业务未发生重大变化”或精确写了“64%”，均不触发该提示，误报率极低；即便偶有边界误报，审稿 LLM 查原文后可直接忽略。

### Decision 4: 跨阶段稳定前缀消息布局以激活 Prompt Caching
- **选择**：在 `stage5_provider.py` 的 `workpaper_request` 中，当调用属于 `v11`/`v19` 且 payload 含 `source_text` 时，将消息拆为稳定前缀 + 可变后缀：
  - `messages[0]` (`system`)：静态 schema 与阶段规则；
  - `messages[1]` (`user`)：静态不可变上下文（`report` + `source_text`，带显式 untrusted data 边框），在 macro review、repair、final verify 间**字节级完全一致**；
  - `messages[2]` (`user`)：本阶段可变载荷（`draft_summary` / `repair_targets` / `repaired_facts` / `findings` / `fact_hashes`）。
  - 同时确认 `_validate_untrusted_input`（`utils/llm/client.py`）对多条 `user` 消息的 untrusted-data 校验完整通过。
- **理由**：当前把 `source_text` 和可变 `draft`/`repair_targets` 混装在单个 `json.dumps(payload, sort_keys=True)` 中，键名排序导致 `draft`/`findings` 插在 `source_text` 前面，使跨阶段缓存命中仅 1,152 tokens（仅命中 system prompt 开头）。将 `source_text` 提前到独立固定前缀消息后，repair 与 final verify 可直接命中 macro/前序请求的整块原文缓存（预期节省 50%+ 输入成本与首字延迟）。

### Decision 5: `LlmRunBudget` 区分 0 推理快速 HTTP 拒绝与未知 usage 失败，并补齐遥测
- **选择**：
  1. **扩展 `LlmRunBudget.settle(...)` 签名**（向后兼容新增可选关键字参数 `status_code: int | None = None`），由 `utils/llm/client.py` 传入 `response.status_code`。
  2. **严格判定 0 推理快速 HTTP 拒绝**：仅当 `status == "http_failure"`、`status_code` 为非 2xx（如 `429/500/502/503/504`）、`usage is None`、且 `stream_summary` 为空或 `content_chars == 0 and reasoning_chars == 0` 时：
     - 记 `usage_status = "http_rejected_no_inference"`、`http_status_code = status_code`、`charged_tokens = 0`；
     - `charged_cost_cny` 记 `"0"`（避免单次 503 污染整组已定价账本，但若后续成功调用无单价仍按既有规则保持 `"unknown"`）；
     - **物理请求计数 `physical_requests` 与 `LogicalRecoveryPolicy` 恢复计数不变**，保留完整审计记录与防死循环硬保护。
     - 任何超时、连接中断、取消或已产生部分流输出的无 usage 失败，一律维持原 `usage_status = "unknown_reserved"` 全额保守预留。
  3. **扩展 `LlmUsage` 与预算快照遥测**：
     - `LlmUsage` 新增向后兼容可选字段：`cached_tokens: Optional[int] = None`、`reasoning_tokens: Optional[int] = None`、`provider_cost_usd_ticks: Optional[int] = None`，由 `LlmUsage.from_mapping` 解析 OpenAI/Grok/DeepSeek/GLM 常见嵌套键（`prompt_tokens_details.cached_tokens`、`completion_tokens_details.reasoning_tokens`、`cost_in_usd_ticks`）。
     - `LlmRunBudget.snapshot()` 保留原有全部键不变，新增诊断聚合字段：`reported_cached_tokens`、`reported_reasoning_tokens`、`provider_cost_usd_ticks_total`、`http_rejected_no_inference_count`、`pool_source_summary`（按 `source_label` 汇总尝试/成功/失败码），严禁将 USD ticks 估算换算为 `charged_cost_cny`。
  4. **池健康与异构度可见性**：
     - 复用 `utils/llm/orchestration/pool.py` 既有熔断器（`failure_threshold=3`、`open_seconds=60`），在池健康快照与运行摘要中暴露各成员熔断状态、成功次数与有效异构模型数；
     - 新增只读/有界预检辅助入口（仅在明确授权的联网预检调用），帮助在真实批量发送前暴露持续 503 成员（如 `scorpio:chatgpt-sol`），由用户决策调整池配置或替换成员，不静默修改共享 `config/13_llm.json`。

## Risks / Trade-offs

- **[Risk 1] 分片审稿增加单公司逻辑请求次数（由 1 次初核变为 5–8 次分片+宏观），可能触碰旧计划过低的 `max_requests` 或增大恢复上限压力**
  → **Mitigation**：仅在显式 `v19` 身份下启用分片；小稿（≤ `focused_review_shard_size` 条事实）自动退化为 1 片；单片上下文缩小 6–15 倍，单次耗时与失败率更低；在 `v19` 任务计划验证中提供明确的分片请求预算估算公式（`ceil(facts/shard_size) + 1 + 2`），不修改旧计划默认值。
- **[Risk 2] 分片只给自身绑定 `evidence_ids` 时，若事实依赖同一报告中另一处的紧凑术语/主体释义，可能引发“伪缺失引用”误报**
  → **Mitigation**：每片自动附带当前已选 `SectionPacket` 中的紧凑释义/定义片段（按标题路径含“释义/定义”且总量有界），同时 `EVIDENCE_REVIEW_INSTRUCTIONS` 明确区分“需要补引释义”与“核心内容实质错误”，并允许通过原有 `correct` 补齐缺失引用后由 `repair` 结合完整 packet 修正。
- **[Risk 3] 宏观核查剔除 `metrics[]` 后，是否会漏掉“只体现在数字表里的主要收入构成遗漏”？**
  → **Mitigation**：宏观核查仍接收完整选定 `source_text`（包含全部收入构成表）以及每条 fact 的完整 `text`（或核心摘要），因此仍能对照原文收入表检查主要板块是否已覆盖，同时不再被 90+ 条细碎 JSON metric 对象分散注意力。
- **[Risk 4] 某些非标准中转网关在返回 HTTP 503 前是否可能已发生实际计费？**
  → **Mitigation**：严格要求四重条件同时成立（明确非 2xx HTTP 状态码 + `usage is None` + 0 流式输出字符 + 0 思考字符），且保留 `reserved_input_tokens`/`reserved_output_tokens` 与 `http_rejected_no_inference_count` 审计痕迹；超时/断流/部分流输出一律仍走保守 `unknown_reserved`。
- **[Risk 5] 离线测试通过不代表真实模型实效自动通过**
  → **Mitigation**：严格遵循项目 A/B 流程，本变更先完成零调用离线闭环与回归，将真实 6 报告对照复验单列为需明确用户预算授权的独立收尾门槛，不把离线验证宣称为 99% 质量通过。

## Migration Plan

1. **阶段 1（离线零调用开发与回归）**：按纵向切片依次完成：① 网关 `LlmUsage`/503 结算/池遥测 → ② `v11`/`v19` 提示词恢复 + 纯字面预检信号 → ③ 证据锚定分片聚焦审稿 + 宏观核查 + 确定性聚合 → ④ 跨阶段稳定前缀布局与任务入口接线 → ⑤ 完整离线单测、fake-transport 纵向闭环（覆盖 6.GX 代表性真实草稿结构与负例）及旧身份兼容回归。全程 0 真实调用、0 共享配置修改、0 主库写入。
2. **阶段 2（审核池健康核验，需用户授权）**：在获准联网环境对 `workpaper_review` 池做有界预检，确认 `scorpio:chatgpt-sol` 是否恢复或需替换为可用异构审核模型，并确认是否补充冻结单价。
3. **阶段 3（有界对照复验，需单独用户预算授权）**：在隔离 `QuoteBak` 根复用 6.GX 完全相同的六份原始输入运行一次 `v19` 对照评估，直接量化比较：4 明确错误处置率（基线 2/4）、4 未确证扩义收窄率（基线 0/4）、24 正控保留率（基线 24/24）、缓存命中率、思考 token、总账本与总耗时。
4. **回滚策略**：全部能力由显式 `v11`/`v19` 身份开关控制，任何时候切回 `v10`/`v18` 默认身份即可零成本回退；主库 119 家 / 601 文件全程只读不写。

## Open Questions

1. **异构审核池替补成员选择**：若 `scorpio:chatgpt-sol` 在后续联调中仍持续 503，应将 `workpaper_review` 第二审核成员切换为哪一个可用渠道/模型（例如启用已配置但当前 `enabled=false` 的 `scorpio:gemini` 通道，或引入其他高阶推理模型）？这需要在进入阶段 2 实测前由用户确认。
2. **聚焦分片审稿下的 `reasoning_effort` 档位**：当单片审稿上下文从 100K chars 降到 ~10K chars 后，是否保持 `grok-4.7` `high` 作为默认对照，还是在后续对照实验中测试 `medium` 以进一步压缩 36 分钟耗时？（本变更实现阶段默认保持配置中的 `high` 不降档，待 6 样本质量达标后再评估降档提速。）
3. **渠道单价配置**：是否希望为 `scorpio:grok-4.7` / `scorpio:deepseek-v4-flash` / `zai:glm-5.3-flash` 补充冻结人民币估算单价到预算价格表，还是继续以 `charged_cost_cny="unknown"` + 诊断字段 `provider_cost_usd_ticks` 分列报告？
