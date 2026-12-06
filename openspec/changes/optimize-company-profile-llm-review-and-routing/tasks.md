## 1. 网关 503 零推理记账、有界指数熔断退避与最小遥测

- [x] 1.1 在 `utils/llm/models.py` 的 `LlmUsage` 中向后兼容新增可选字段 `cached_tokens`、`reasoning_tokens`（解析 `prompt_tokens_details.cached_tokens` 与 `completion_tokens_details.reasoning_tokens`，不引入费用/单价推算）；在 `LlmRequest` 新增可选字段 `schema_instruction_position: Literal["prefix", "tail_user"] = "prefix"`
- [x] 1.2 在 `utils/llm/client.py` 的 `_build_payload` 中支持 `schema_instruction_position="tail_user"`（将 `compact_schema_instruction(schema)` 置于末尾 `user` 消息开头而不破坏 token-0 前缀、不在 `user` 后插 `system` 消息，完整保留 `validate_data` 与 `max_schema_repair_attempts=1`），并在 `LlmRunBudget.settle(...)` 透传 `status_code`：仅在“明确前置拒绝 HTTP 状态码（`429`/`503`）+ `usage is None` + 零流式正文/思考字符”同时满足时标记 `usage_status="http_rejected_no_inference"`、`charged_tokens=0`、`charged_cost_cny="0"`，保留 `physical_requests`、`LogicalRecoveryPolicy` 恢复计数、完整审计字段及无单价成功调用的 `cost_status="unknown"`；模糊 `500`/`502`/`504` 与超时/断流/部分流输出继续保持 `unknown_reserved`
- [x] 1.3 在 `LlmRunBudget.snapshot()` 中保留原有全部字段兼容，补充诊断聚合字段 `reported_cached_tokens`、`reported_reasoning_tokens`、`http_rejected_no_inference_count` 与按 `source_label` 汇总的尝试/成功/失败摘要
- [x] 1.4 在 `utils/llm/orchestration/pool.py` 为连续 `half_open` 探测失败增加有界指数冷却退避（如 `open_seconds` 按 `2^n` 翻倍至上限 `300s`，一旦成功立即重置回基础 `open_seconds`），不改动共享 `config/13_llm.json` 现有负载均衡配置
- [x] 1.5 新增网关单元测试（零网络、fake transport），覆盖 `schema_instruction_position="tail_user"` 前缀保真与全量 schema 校验/修复、快速 HTTP 503 释放 token 预留、流中断保留 `unknown_reserved`、`LlmUsage` 缓存/思考 token 透传，以及 `half_open` 连续失败指数退避与成功重置

## 2. 版本化语义原则恢复、v10/v18 集中继承与纯字面预检提示（v11 / v19）

- [x] 2.1 在 `research/company_profile/workpaper.py`（含 `CompanyProfileWorkpaper` 模型校验器）、`workpaper_llm.py`、`workpaper_review.py`（含 `_inherit_current_review_guards`）、`workpaper_delivery.py` 与 `runtime.py`（`TaskService` 允许策略集合）定义显式版本身份 `FOCUSED_REVIEW_SECTION_GUIDE_VERSION`（`v11`）与 `WORKPAPER_FOCUSED_REVIEW_POLICY`（`v19`），并抽离集中策略/指南集合 helper，确保 `v11`/`v19` 100% 继承 `v10`/`v18` 全部能力且绝不被拒或静默降级为 `v17`，同时保持旧默认与 `v8`–`v10`/`v15`–`v18` 字节级兼容
- [x] 2.2 在 `v11`/`v19` 抽取、初核、修订和终核指令中显式补回两条通用语义原则：① 披露项勾选“不适用”不等同于未发生重大变化/事件，不得扩义；② 保留 `近/约/超/超过/突破/左右/以上` 近似/边界限定词于 `raw_value` 与 `qualifier`，压缩输出规则明确非 `exact` 限定不得省略；严禁降低 `reasoning_effort`
- [x] 2.3 在 `research/company_profile/workpaper.py` 实现纯函数 `collect_literal_consistency_advisories(paper)`，检测 `metric_qualifier_mismatch`（含同句无近似精确值防误报保护）与 `disclosure_na_expansion_risk`，并在 `workpaper_review.py` 的 `_source_validation_feedback` 中以 `untrusted_program_diagnostics_not_source_evidence` 形式注入 `v19` 审稿输入，严禁程序改写正文、变更 `qualifier` 或替代 LLM 裁决
- [x] 2.4 新增单元测试覆盖 `v11`/`v19` 提示词内容与 `v10`/`v18` 全量继承断言、旧版本兼容断言，以及 `metric_qualifier_mismatch` / `disclosure_na_expansion_risk` 正反例（含 `F-OD-02/metrics[4]`、`MC03`/`MC-F2`/`mc-n2`/`MC-N1` 脱敏结构及合法精确值、同句双数字、原文明示无变化负例）

## 3. 事实锚定分片聚焦审稿、完整包修订/终核与下游投递兼容

- [x] 3.1 在 `research/company_profile/workpaper_review.py` 实现确定性草稿分片器（默认 `focused_review_shard_size=10`，小稿 `<= 10` 条自动为 $K=1$ 片）与子集 `SectionPacket` 构造器：每片仅包含该片事实实际绑定的 `evidence_ids` 及有界紧凑释义片段，严格排除未被引用的其他业务页（含小稿如 7 条事实）
- [x] 3.2 实现始终执行的轻量宏观主干漏项核查（`request_id = f"{work_id}:workpaper:review:macro"`）：发送完整选定 `SectionPacket` + 剔除 `metrics[]` 的极简草稿摘要与 `limitations`，全稿模式核查三问与主要收入构成遗漏，`enrich` 模式仅核查 `targeted_reading.targets`，均校验 `limitations` 矛盾及可选 `source_requests` / `source_request_outcomes`
- [x] 3.3 实现分片与宏观核查结果的确定性聚合器：校验全部草稿 `fact_id` 被分片 `reviewed_fact_ids` 恰好覆盖一次（无漏无重），对各片 `finding_id` 添加确定性前缀并保留 `metric_limit`/`subject_scope_limit` 精确 hash/索引绑定；确保后续单次合并修订（`repair_profile_workpaper`）与自身终核（`verify_profile_workpaper_repair`）接收**完整选定 `SectionPacket`** 以支持补绑跨页引文，不引入第三审循环
- [x] 3.4 扩展 `review_workpaper` 的动态 `call_ids` 回执收集以覆盖全部 `:shard-01..K`/`:macro`/`:repair`/`:repair-verify` 调用，确保所有分片与宏观调用以独立真实 `WorkpaperModelCall` 写入 `WorkpaperQualityReview.calls`（无重复计费），任意分片失败即 fail-closed 为 `incomplete`/`failed`
- [x] 3.5 更新下游只读投影与阶段原子续跑校验（`workpaper_delivery.py` `project_workpaper_delivery`、`workpaper_source_requests.py` `source_checked_fact_hashes`/`validated_source_request_outcomes`、`workpaper_review.py` `plan_review_follow_up`/`prepare_review_recovery`/`_inherit_current_review_guards` 按精确 `request_id` 索引多分片初核回执、初核不全整段重审、杜绝 `prior_by_purpose` 覆盖、`reads.py` `workpaper_summary` 新增多模型 `review_models` 汇总），通过统一 helper 兼容 `v19` 分片初核集合且保持旧单次策略行为完全不变
- [x] 3.6 在 `research/company_profile/task_entry.py` 与 `http_tasks.py` 中新增向后兼容的可选字段 `workpaper_review_policy`（解耦 `v19` 复核与原 `v10` 草稿的 `section_guide_version`、`None` 时序列化省略保旧 hash），接入 `v11`/`v19` 计划选项并按 `ceil(facts / shard_size) + 1 + 2 + headroom` 对齐 `v19` 单公司 `physical_requests` 预算校验（经核 `reading_budget.py` 仅服务旧 `ReportSemanticRequestV3`，无需修改）

## 4. 跨阶段稳定前缀缓存布局与离线纵向验收

- [x] 4.1 在 `research/company_profile/stage5_provider.py` 的 `workpaper_request` 中为 `v11`/`v19` 全包阶段启用 `schema_instruction_position="tail_user"` 稳定前缀结构（固定 `messages[0]` 安全/JSON 指令 → 固定 `messages[1]` `report`+`source_text` untrusted user 前缀 → `messages[2]` 阶段 schema + 阶段指令 + 可变载荷），验证 macro 与 final verify 的 `messages[0..1]` 字节级一致、`_validate_untrusted_input` 与全量网关 schema 校验完整通过，且旧版本 wire 保持不变
- [x] 4.2 构建离线 fake-transport 端到端纵向测试（在 `QuoteBak` 临时目录执行并清理）：覆盖在原 `v10` 冻结草稿结构上通过 `CompanyProfileTaskPlan.v2` 显式启用 `workpaper_review_policy=v19` → `TaskService`（含 `runtime.py` 白名单）→ `v19` 分片初核（验证 `oi-n03` 跨页未绑定源被隔离排除、7 条事实小稿同样执行 `1 片 + 1 宏观`、`F-OD-02` 近似词提示进入对应分片）→ 宏观核查 → 完整包单次合并修订（验证 `oi-n03` 补绑 `p51`）→ 自身终核 → writer → `project_workpaper_delivery` / query / export / fresh 一致性（含多模型 `review_models`），以及初核完成后 `repair` 失败按 `request_id` 续跑、单分片失败 fail-closed 与旧 `v10`/`v18` 回归
- [x] 4.3 运行定向 `pytest`、Ruff 静态检查及 `openspec validate optimize-company-profile-llm-review-and-routing --strict`，核对主库 119 家 / 601 文件、既有工作区未提交改动与共享 `config/13_llm.json` 零修改

## 5. 有界真实对照复验与阶段裁决（需用户另行明确授权，离线阶段不执行）

- [ ] 5.1 获用户明确预算与外传授权后，在隔离 `QuoteBak` 根复用 6.GX 冻结六份原始输入运行一次 `v19` 对照复验（使用现有双模型负载均衡池与 `high`/`xhigh` 推理强度，不写主库 119/601、不改旧 6.GX 分数），并列报告 4 明确错误、4 未确证扩义、24 正控、实际审核模型分布、`cached_tokens` / `reasoning_tokens`、503 预留释放后的真实账本与耗时对比，给出是否重开前瞻 20 家验收的阶段裁决
