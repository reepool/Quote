## Context

在 `restore-company-profile-llm-led-generalization` 路线下的 6.GX 阶段实效诊断中（见 `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-review-effect-and-stage-decision-20261206/result.md`），六家已见公司（`000626.SZ`、`600926.SH`、`300308.SZ`、`603882.SH`、`300413.SZ`、`000157.SZ`）的原初核稿经修复 `v10` 接线后完成了 6/6 源核链，24/24 正控核心含义保留且 18/18 采纳修订全部有源、零新错，但仍未通过实效门槛：

- 4 个明确错误仅处置 2/4（漏检杭州 `oi-n03` 相邻页 p51 缺失自身引用、中际 `F-OD-02/metrics[4]` `约64% → 64% exact`）；
- 4 个“不适用”未确证扩义 0/4 收窄（`MC03`、`MC-F2`、`mc-n2`、`MC-N1` 全部原样放行）；
- 24 次物理请求消耗 2,632,631 保守账本、业务墙钟 ~35 分 54 秒。

进一步对照 6.GU、6.GV、6.GX 三轮历史回执、实时连通探活及源码核查，确认了四项精准的技术根因：

1. **提示词精简退化**：6.GG/6.GM/6.GW 演进中，`v10`/`v18` 的 `evidence_review` 路径覆盖了旧 `REVIEW_INSTRUCTIONS`（第 164–166 行）与 `WORKPAPER_COMPACT_CORE_INSTRUCTIONS`（第 118、121 行），丢失了“勾选‘不适用’≠未发生重大变化”与“保留 `近/约/超/突破` 近似限定”两条通用规则。
2. **单次全量巨石审稿注意力过载**：单次初核同时传入 ~100K 字符全文、44–78 条事实、71–98 个指标和 12K 指令（51K–63K input tokens），迫使 `grok-4.7 high` 单次消耗 37K–48K reasoning tokens（275–402 秒），且全文中存在的相邻页内容（如 p51）反而诱发模型“脑补放行”未绑定页的引用缺失（`oi-n03`）。
3. **纯字面确定性信号缺失**：同一条 fact 正文与原文均含 `约64%` 而 `metrics[4]` 为 `64% exact`，或绑定原文仅含“不适用”而正文扩写“未发生重大变化”，目前完全无本地预检提示。
4. **临时 503 在本地被放大与缓存未命中**：历史归档（6.GU 9/9 成功、6.GV 12/13 成功含 16.7 万字符大包）与实时探活（`gpt-6.2-sol` 45K token 8.85s 200 OK、`grok-4.7` 3.20s 200 OK）均证明双模型负载均衡池本身健康，6.GX 的 6/6 503 是上游 36 分钟时段性不可用；但本地网关在自动 failover 后存在两个真实放大缺陷：① `LlmRunBudget` 将 1 秒 0 推理 HTTP 503 永久扣减 **1,608,155 tokens（占总账本 61.1%）**，批量一大极易假性烧干预算；② 熔断器固定 `open_seconds=60` 短于单次 300s 审稿耗时，导致持续波动期间每轮都重复撞 503。同时 `source_text` 嵌在动态 JSON 内部导致跨阶段 Prompt Cache 几乎未命中。

## Goals / Non-Goals

**Goals:**
- **G1（语义口径完整与严格继承）**：引入显式版本 `v11`（section guide）/ `v19`（focused source review），在不增加公司词表或行业规则的前提下，在抽取与源核两端恢复“不适用≠无变化”和“近似/边界限定词保真”两条通用原则，并通过集中版本集合完整继承 `v10`/`v18` 全部能力。
- **G2（审稿聚焦提准降耗、不降推理强度）**：严格遵守既有规范（保持配置的 `high`/`xhigh` 推理强度不降档），在 `workpaper_review.py` 现有唯一 owner 内将单次 100K 字符巨石初核拆解为“证据锚定事实/指标分片核查（仅喂该片自身绑定 `evidence_ids` 与紧凑释义）+ 1 次轻量宏观主干漏项核查”；合并修订与自身终核仍接收完整 `SectionPacket` 以支持跨页引用补绑；同步适配下游投递、只读摘要、回执收集与预算上限。
- **G3（确定性辅助、不越权裁决）**：在 `_source_validation_feedback` 中增加纯字面、公司无关的 `metric_qualifier_mismatch` 与 `disclosure_na_expansion_risk` 两种不可信技术提示，辅助审稿模型聚焦高风险点，严禁程序改写正文或替代语义裁决。
- **G4（跨阶段缓存与网关 503/熔断修正）**：将不可变 `source_text` 固定为跨阶段前缀以提升上游 Prompt Cache 命中；在 `utils/llm/budget.py` 与 `client.py` 中对 0 推理快速 HTTP 拒绝释放虚假 token 预留（保留物理次数与恢复上限）；在 `utils/llm/orchestration/pool.py` 为连续 `half_open` 探测失败增加有界指数冷却退避；在 `LlmUsage`/账本中透传 `cached_tokens` 与 `reasoning_tokens`。
- **G5（严格生产与历史不变量）**：旧默认身份、`v10`/`v18` 历史回放与 hash、主库 119 家 / 601 文件、共享 `config/13_llm.json` 及所有历史成绩零改动；四个受控核心大文件（`data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py`）零新增业务逻辑。

**Non-Goals:**
- **严禁降低 `reasoning_effort` 或开启 `disable_thinking`**（遵守既有主规范 `company-profile-output-budget-and-format`）。
- **不做费用单价推算或 `provider_cost_usd_ticks` 计费映射**（当前不需要）。
- **不替换现有 `workpaper_review` 负载均衡池成员，也不新建池健康预检接口**。
- 不新增公司特例正则、词表或程序语义裁决器；不新增第三轮审稿或投票循环。
- 不在未获单独用户预算授权前发起任何真实模型批量复验或 20/100 家扩批。

## Decisions

### Decision 1: 显式版本化 `v11` / `v19`、正交解耦审稿策略与历史草稿指南，并集中管理全部白名单
- **选择**：新增显式常量：
  - `FOCUSED_REVIEW_SECTION_GUIDE_VERSION = "company_profile_section_guide.2026-12-06.focused-review.v11"`（`workpaper_llm.py`，用于新首读/抽取）
  - `WORKPAPER_FOCUSED_REVIEW_POLICY = "company_profile_workpaper_review.v19.focused-source-review"`（`workpaper.py` / `workpaper_review.py`，用于聚焦源核）
  - **正交解耦**：在 `CompanyProfileTaskPlan.v2`（`task_entry.py`）新增向后兼容的可选字段 `workpaper_review_policy`（为 `None` 时序列化省略，旧计划 hash 不变），允许 `review_batch` 在不触犯 `task_section_guide_version`（要求 `section_guide_version == 原草稿 generation.section_guide_version`，如 6.GX 冻结草稿为 `v10`）的前提下显式启用 `v19` 聚焦审稿；新 `first_read`/`run` 可同时组合 `v11` + `v19`。
  - **全量白名单集中防回归**：抽取集中常量集合/helper（如 `STAGE_BOUND_REVIEW_POLICIES`、`EVIDENCE_REVIEW_SECTION_GUIDES`、`TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDES`），替换散落在 `workpaper.py`（含 `CompanyProfileWorkpaper` L1452 模型校验器）、`workpaper_llm.py`、`workpaper_review.py`（含 `_inherit_current_review_guards` L1100）、`workpaper_delivery.py` 与 `runtime.py`（L519/L702 `TaskService` 策略白名单）的全部硬编码判断，确保 `v11`/`v19` 100% 继承 `v10`/`v18` 全部能力且绝不被拒或静默降级为 `v17`。
- **理由**：彻底打通 6.GX 冻结 `v10` 草稿的 `v19` 对照复验路径，避免重演 6.GW 的版本漏列缺陷，同时保持旧版本回放字节级一致。

### Decision 2: 单阶段内统一“$K \ge 1$ 证据锚定分片 + 1 次宏观核查”，完整包闭环修订/终核，统一适配下游投影与阶段原子续跑
- **选择**：在 `review_workpaper`（`workpaper_review.py`）的 initial review 步骤内，当 `review_policy == WORKPAPER_FOCUSED_REVIEW_POLICY` 时，**统一执行**两类聚焦调用（无“小稿跳过 macro”特例分支，严格保持配置中的 `high`/`xhigh` 推理强度）：
  1. **Evidence-Anchored Shards（$K \ge 1$）**：按确定性顺序（element → fact）将草稿 facts 按 `focused_review_shard_size`（默认 `10` 条；小稿如 7 条事实自动生成 $K=1$ 片）切分为 $K$ 片，每片 `request_id = f"{work_id}:workpaper:review:shard-{i:02d}"`。
     - **隔离原则**：每片构造子集 `SectionPacket`，**只包含该片 facts 实际引用的 `evidence_ids`**，外加已选包中的紧凑释义/定义片段（按 `section_path` 含“释义/定义”且字符数有界识别），**严禁将未被引用的业务相邻页塞入该片**（包括 7 条事实的远大 `000626.SZ`，确保 `RM-N4` 漏引 `p12` 同样受益于未绑定页隔离）。
     - 每片只审该片 `facts` 与 `fact_hashes`，并携带该片相关的 `source_validation_feedback`。
  2. **Macro Core-Omission Check（始终 1 次）**：执行 1 次轻量调用（`request_id = f"{work_id}:workpaper:review:macro"`）：
     - 输入为**完整选定 `SectionPacket`** + 极简 `draft_summary`（每条 fact 的 `fact_id`、`element`、`period`、`subject_scope`、`text` 与 `limitations`，**剔除全部 `metrics[]` 与 `fact_hashes`**）。
     - 职责：全稿模式（`first_read`/`review_batch`/`run`）核查三问与主要收入构成重大遗漏；`enrich` 模式仅对照 `targeted_reading.targets` 核查补读目标；两种模式均核查 `limitations` 矛盾及可选 `source_requests` / `source_request_outcomes`。
  3. **完整包修订与终核闭环**：
     - 确定性聚合全部 $K$ 片与宏观核查结果（校验 $\bigsqcup \text{reviewed\_fact\_ids} == \text{all\_fact\_ids}$ 无漏无重，为 `finding_id` 添加确定性前缀 `S01:`/`M:`）；
     - 后续**至多一次合并修订（`repair_profile_workpaper`）**与**一次自身终核（`verify_profile_workpaper_repair`）**必须接收**完整选定 `SectionPacket`**——这样初核隔离分片抓出的相邻页缺失引用（如 `oi-n03` 漏绑 `p51`、`RM-N4` 漏绑 `p12`）在修订阶段能从完整包中找到对应页并正确补绑。
  4. **下游兼容、动态回执与阶段原子续跑契约**：
     - **动态 `call_ids`**：`review_workpaper` 收集 `receipts` 时必须动态纳入全部 `:shard-01..K`、`:macro`、`:repair`、`:repair-verify` ID，杜绝静默丢回执。
     - **统一 `calls` 校验 helper**：在 `workpaper.py` / `workpaper_review.py` 提供共享只读校验函数，供 `workpaper_delivery.py`、`workpaper_source_requests.py` 和 `workpaper_review.py` 调用：
       - 对旧策略（`<= v18`）：保持原有单条 `review_profile_workpaper` 覆盖全包 `section_ids`/`physical_pages` 的严格逻辑不变；
       - 对 `v19` 分片策略：由于始终存在全包 `macro` 调用，校验契约零特例分支——要求 `macro` 调用 `accepted/stop` 覆盖全包 `section_ids`/`physical_pages`，且全部 `shard` 调用均 `accepted/stop` 并覆盖每条 `checked_fact_id` 的自身引用页；任一分片或宏观失败即整链 fail-closed 为 `incomplete`/`failed`。
     - **阶段原子续跑（杜绝 `prior_by_purpose` 覆盖）**：`v19` 初核若任一分片/宏观未完成，`plan_review_follow_up` 返回整段重审初核（`review_saved_draft`），不拼接半截分片；若全部初核分片 + 宏观已完成而仅 `repair`/`verify` 失败，`plan_review_follow_up` 与 `prepare_review_recovery` 按精确 `request_id` 集合索引保留全部初核回执（绝不使用单键 `prior_by_purpose` 字典覆盖）。
     - **多模型归属汇总**：`reads.py` 的 `workpaper_summary` 仿照 `extraction_models` 新增可选 `review_models`（按实际成功分片/宏观审核调用去重保序列出），避免负载均衡多模型审稿只报第一片模型。
     - **预算上限对齐**：`task_entry.py` 为 `v19` 计划提供分片物理请求估算基线（`ceil(facts / shard_size) + 1 + 2 + headroom`），避免 78 条事实的报告因旧 12 请求小上限被提前截断。

### Decision 3: 窄确定性字面预检信号只走现有 `source_validation_feedback`（零改写、零词表）
- **选择**：在 `workpaper.py` 新增纯函数 `collect_literal_consistency_advisories(paper) -> list[dict]`，由 `workpaper_review.py` 的 `_source_validation_feedback(paper)` 在 `v19` 下汇总进现有的 `source_validation_feedback`（显式标记 `trust: "untrusted_program_diagnostics_not_source_evidence"`）：
  1. **`metric_qualifier_mismatch`**：
     - 触发条件：`metric.qualifier == "exact"` 且 `metric.raw_value` 不以 `近/约/超/超过/突破` 开头；同一 `fact.text` 或其绑定 `evidence_ids` 原文片段中，该指标数值+单位字面紧邻窗口出现 `约|近|超|超过|突破|左右|以上`；且同 `fact.text` 中不存在不带近似词的同名精确字面（防止同句双数字误报）。
  2. **`disclosure_na_expansion_risk`**：
     - 触发条件：`fact.text` 含 `未发生重大变化|未发生重大调整|无重大变化` 子句；其绑定 `evidence_ids` 原文含 `不适用` 且原文去空白后不含该强否定字面。
- **边界保护**：仅作给审稿 LLM 的复核焦点提示，绝不触发本地拒绝或修改原字段。

### Decision 4: token-0 真正可命中的跨阶段稳定前缀布局（保留全量网关 schema 校验与修复）
- **选择**：
  1. 在 `utils/llm/models.py` 的 `LlmRequest` 新增向后兼容可选字段 `schema_instruction_position: Literal["prefix", "tail_user"] = "prefix"`；当为 `"tail_user"` 时，`utils/llm/client.py` 的 `_build_payload` 不在 0 号位插入随阶段变化的 `compact_schema_instruction(schema)`，而是将其拼接在末尾 `user` 消息开头（绝不在 `user` 后追加 `system` 消息），同时继续完整执行 `response_format={"type":"json_object"}`、`validate_data(data, schema)` 与 `max_schema_repair_attempts=1`。
  2. 在 `stage5_provider.py` 的 `workpaper_request` 中，当调用属于 `v11`/`v19` 全包阶段（`macro`、`repair`、`verify`）且含 `source_text` 时，启用 `schema_instruction_position="tail_user"` 并组织为：
     - `messages[0]` (`system`, `is_safety_instruction=True`)：跨阶段字节完全一致的静态安全与 JSON-only 指令；
     - `messages[1]` (`user`)：不可变 `report` + `source_text`（含明确 untrusted data 边框）；
     - `messages[2]` (`user`)：本阶段专属 `compact_schema_instruction(model_schema)` + 阶段规则 + 可变载荷（`draft_summary` / `repair_targets` / `candidates` / `initial_findings`）。
- **理由与诚实边界**：上游 Prefix KV Cache 必须从 token 0 逐 token 匹配；若 schema 留在 `messages[0]`，则 macro 与 final verify 因 schema 不同必然 0% 缓存命中。采用 `tail_user` 后，同审核池同模型下的 `macro` → `final verify`（及同源重试）从 token 0 到 `source_text` 末尾 100% 字节一致，真正激活缓存且零削弱校验；`repair` 走抽取池（不同模型），不承诺跨池命中缓存；旧版本默认 `"prefix"`，历史 wire hash 零改动。

### Decision 5: `LlmRunBudget` 0 推理快速 HTTP 拒绝结算 + 熔断有界指数退避 + 最小遥测
- **选择**：
  1. **0 推理快速 HTTP 拒绝释放 token 预留**：
     - 扩展 `LlmRunBudget.settle(..., status_code: int | None = None)`，由 `utils/llm/client.py` 传入 `response.status_code`。
     - 仅当四重条件同时成立（`status == "http_failure"` + 明确前置拒绝 `status_code in {429, 503}` + `usage is None` + `stream_summary` 为空或 0 正文/0 思考字符）时，标记 `usage_status = "http_rejected_no_inference"`、`http_status_code = status_code`、`charged_tokens = 0`、`charged_cost_cny = "0"`（不影响同账本内其他无单价成功调用维持 `cost_status="unknown"`；模糊 `500`/`502`/`504` 继续保留保守预留）。
     - `physical_requests` 与 `LogicalRecoveryPolicy` 恢复上限照常计数，防止异常通道死循环；超时、断流、取消或已有流式输出的无 usage 失败继续保持 `unknown_reserved` 全额预留。
  2. **连续 `half_open` 探测失败的有界指数熔断冷却**：
     - 在 `utils/llm/orchestration/pool.py` 的成员状态中记录 `half_open_failures`（初始 0）：普通达到 `failure_threshold` 首次打开仍用 `open_seconds`（60s）；若 `half_open` 探测再次失败，则 `half_open_failures += 1`，冷却时间按 `min(open_seconds * (2 ** half_open_failures), max(open_seconds, 300))` 增长（60s → 120s → 240s → 300s）；一旦成功恢复立即归零。
     - 不新增外部预检接口、不修改 `config/13_llm.json` 现有双模型负载均衡配置。
  3. **最小必要遥测**：
     - `LlmUsage` 仅向后兼容新增 `cached_tokens: Optional[int] = None` 与 `reasoning_tokens: Optional[int] = None`；`LlmRunBudget.snapshot()` 补充 `reported_cached_tokens`、`reported_reasoning_tokens`、`http_rejected_no_inference_count` 与按 `source_label` 的尝试/成功/失败摘要。不新增费用单价估算或 USD ticks 转换。

## Risks / Trade-offs

- **[Risk 1] 分片审稿增加单公司逻辑请求数（由 1 次初核变为 ~5–9 次分片+宏观）**
  → **Mitigation**：仅在显式 `v19` 下启用；小稿（≤ 10 条事实）仅 1 片 + 1 宏观共 2 次极小调用；单片上下文缩小 6–15 倍，单次耗时、reasoning 膨胀与截断风险大幅降低；同时校准 `v19` 计划的 `physical_requests` 基线并在网关池内支持合法并发。
- **[Risk 2] 分片只给自身绑定 `evidence_ids` 时，事实若依赖同报告紧凑释义可能引发误报**
  → **Mitigation**：每片自动附带当前已选包中的紧凑释义/定义片段（按标题路径与字符上限有界过滤）；即便因缺少业务页引文被标 `correct`，合并修订阶段会收到完整 `SectionPacket`，可直接补绑正确 `evidence_id` 而非删句。
- **[Risk 3] 多分片 `calls` 破坏既有只读投递或历史续跑路径**
  → **Mitigation**：通过统一 helper 区分 `v19` 分片合同与旧版单次合同，并针对 `project_workpaper_delivery`、`source_checked_fact_hashes`、`plan_review_follow_up`、`reads.py` 补全专项正反例与旧版回归测试。
- **[Risk 4] 离线工程验证通过不代表真实模型实效自动通过**
  → **Mitigation**：严格区分离线零调用门禁与需用户明确预算授权的真实 6 报告对照复验，不把离线验证宣称为 99% 质量通过。

## Migration Plan

1. **阶段 1（离线零调用开发与回归）**：按纵向切片依次完成：① 网关 0 推理 503 结算、有界指数熔断退避与 `cached_tokens`/`reasoning_tokens` 遥测 → ② `v11`/`v19` 提示词恢复、集中版本继承与纯字面预检信号 → ③ 证据锚定分片聚焦审稿、轻量宏观核查、完整包修订/终核与下游投递/只读投影适配 → ④ 跨阶段稳定前缀布局与任务预算对齐 → ⑤ 完整离线单测、fake-transport 纵向闭环及旧 `v10`/`v18` 回归。全程 0 真实调用、0 共享配置修改、0 主库写入。
2. **阶段 2（有界真实对照复验，需单独用户预算授权）**：在隔离 `QuoteBak` 根复用 6.GX 完全相同的六份原始输入运行一次 `v19` 对照评估（继续使用现有双模型负载均衡池与 `high`/`xhigh` 推理强度），并列比较：4 明确错误处置率（基线 2/4）、4 未确证扩义收窄率（基线 0/4）、24 正控保留率（基线 24/24）、`cached_tokens` 命中、`reasoning_tokens`、真实账本（含 503 释放统计）与总耗时。
3. **回滚策略**：全部能力由显式 `v11`/`v19` 身份开关控制，任何时候切回 `v10`/`v18` 默认身份即可零成本回退；主库 119 家 / 601 文件全程只读不写。
