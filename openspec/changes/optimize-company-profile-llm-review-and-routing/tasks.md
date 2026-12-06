## 1. 网关 503 零推理记账、遥测与审核池健康可观测性

- [ ] 1.1 在 `utils/llm/models.py` 的 `LlmUsage` 中向后兼容新增可选字段 `cached_tokens`、`reasoning_tokens`、`provider_cost_usd_ticks`，并在 `LlmUsage.from_mapping` 中解析 `prompt_tokens_details.cached_tokens`、`completion_tokens_details.reasoning_tokens` 与 `cost_in_usd_ticks`
- [ ] 1.2 在 `utils/llm/budget.py` 的 `LlmRunBudget.settle(...)` 与 `utils/llm/client.py` 中透传 `status_code`；仅在“明确非 2xx HTTP 状态码 + `usage is None` + 零流式正文/思考字符”四重条件同时满足时标记 `usage_status="http_rejected_no_inference"` 并释放保守 token 预留（`charged_tokens=0`），保留 `physical_requests`、`LogicalRecoveryPolicy` 恢复计数与完整审计字段；超时/断流/部分流输出继续保持 `unknown_reserved`
- [ ] 1.3 在 `LlmRunBudget.snapshot()` 中保留原有全部字段兼容，补充诊断聚合字段 `reported_cached_tokens`、`reported_reasoning_tokens`、`provider_cost_usd_ticks_total`、`http_rejected_no_inference_count` 与 `pool_source_summary`，确保 `charged_cost_cny` 仍严格绑定冻结人民币单价且绝不将 USD ticks 估算为人民币
- [ ] 1.4 在 `utils/llm/orchestration/pool.py` / `utils/llm/client.py` 补充池成员健康、熔断状态与有效异构模型数摘要接口，并提供显式调用、非侵入式的池成员健康预检辅助函数（不在 import 或离线单测触发，不修改共享 `config/13_llm.json`）
- [ ] 1.5 新增网关单元测试（零网络、fake transport），覆盖快速 HTTP 503 释放预留、流中断保留 `unknown_reserved`、`LlmUsage` 细节/USD ticks 透传、熔断后跳过失效成员与异构度统计

## 2. 版本化语义原则恢复与纯字面一致性预检提示（v11 / v19）

- [ ] 2.1 在 `research/company_profile/workpaper.py`、`workpaper_llm.py`、`workpaper_review.py` 定义显式版本身份 `FOCUSED_REVIEW_SECTION_GUIDE_VERSION`（`v11`）与 `WORKPAPER_FOCUSED_REVIEW_POLICY`（`v19`），通过 `workpaper_processing_identity(..., focused_review=True)` 显式启用，确保旧默认与 `v8`/`v9`/`v10`、`v15`–`v18` 字节级兼容
- [ ] 2.2 在 `v11`/`v19` 抽取、初核、修订和终核指令中显式补回两条通用语义原则：① 披露项勾选“不适用”不等同于未发生重大变化/事件，不得扩义；② 保留 `近/约/超/超过/突破/左右/以上` 近似/边界限定词于 `raw_value` 与 `qualifier`，压缩输出规则明确非 `exact` 限定不得省略
- [ ] 2.3 在 `research/company_profile/workpaper.py` 实现纯函数 `collect_literal_consistency_advisories(paper)`，检测 `metric_qualifier_mismatch`（正文或绑定原文含近似/边界词而指标为 `qualifier="exact"` 且裸 `raw_value`）与 `disclosure_na_expansion_risk`（绑定原文仅含“不适用”且无强否定字面而正文断言“未发生重大变化/调整”），并在 `workpaper_review.py` 的 `_source_validation_feedback` 中以 `untrusted_program_diagnostics_not_source_evidence` 形式注入 `v19` 审稿输入，严禁程序改写正文、变更 `qualifier` 或替代 LLM 裁决
- [ ] 2.4 新增单元测试覆盖 `v11`/`v19` 提示词内容断言、旧版本兼容断言，以及 `metric_qualifier_mismatch` 和 `disclosure_na_expansion_risk` 的正反例（含 6.GX 脱敏结构用例：`F-OD-02/metrics[4]`、`MC03`/`MC-F2`/`mc-n2`/`MC-N1`，以及合法精确值和原文明确写“未发生重大变化”的负例）

## 3. 事实锚定分片聚焦审稿与轻量宏观核查

- [ ] 3.1 在 `research/company_profile/workpaper_review.py` 实现确定性草稿分片器（默认 `focused_review_shard_size=10`，小稿 ≤ 阈值退化为 1 片）和子集 `SectionPacket` 构造器：每片仅包含该片事实实际绑定的 `evidence_ids` 及有界紧凑释义片段，严格排除未被引用的其他业务页（阻断跨页脑补放行）
- [ ] 3.2 实现轻量宏观主干漏项核查（`request_id = f"{work_id}:workpaper:review:macro"`）：发送完整选定 `source_text` + 剔除 `metrics[]` 的极简草稿摘要与 `limitations`，专责识别主营/产品/赚钱机制重大遗漏、校验 `limitations` 矛盾及可选 `source_requests` / `source_request_outcomes`
- [ ] 3.3 实现分片与宏观核查结果的确定性聚合器：校验全部草稿 `fact_id` 被分片 `reviewed_fact_ids` 恰好覆盖一次（无漏无重），对各片 `finding_id` 添加确定性前缀并保留 `metric_limit`/`subject_scope_limit` 精确 hash/索引绑定，沿用至多一次合并修订（`repair_profile_workpaper`）和一次自身终核（`verify_profile_workpaper_repair`），不引入第三审循环
- [ ] 3.4 保证所有分片、宏观、修订与终核调用以独立真实 `WorkpaperModelCall` 写入 `WorkpaperQualityReview.calls`（统一汇总 usage 无重复计数），并确保任意分片失败时整链 fail-closed 记为 `incomplete`/`failed` 且不晋升未审事实
- [ ] 3.5 在 `research/company_profile/task_entry.py`、`reading_budget.py` 与 `http_tasks.py` 中接入显式 `v11`/`v19` 计划选项及分片请求数预算校准，保持旧 `v1`/`v2` 默认计划行为不变

## 4. 跨阶段稳定前缀缓存布局与离线纵向验收

- [ ] 4.1 在 `research/company_profile/stage5_provider.py` 的 `workpaper_request` 中为 `v11`/`v19` 启用稳定前缀消息结构（静态 system 规则 → 不可变 `report`+`source_text` untrusted user 前缀 → 阶段可变 user 载荷），验证 `utils/llm/client.py` 的 `_validate_untrusted_input` 完整通过且旧版本 wire 保持不变
- [ ] 4.2 构建离线 fake-transport 端到端纵向测试（在 `QuoteBak` 临时目录执行并清理）：覆盖 `CompanyProfileTaskPlan.v2` → `TaskService` → `v19` 分片初核（验证 `oi-n03` 跨页未绑定源被隔离排除、`F-OD-02` 近似词提示进入对应分片）→ 宏观核查 → 单次合并修订 → 自身终核 → writer → query/export/fresh 一致性，以及单分片失败 fail-closed 与旧 `v10`/`v18` 回归
- [ ] 4.3 运行定向 `pytest`、Ruff 静态检查及 `openspec validate optimize-company-profile-llm-review-and-routing --strict`，核对主库 119 家 / 601 文件、既有工作区未提交改动与共享 `config/13_llm.json` 零修改

## 5. 有界真实对照复验与阶段裁决（需用户另行明确授权，离线阶段不执行）

- [ ] 5.1 获用户明确联网预检授权后，运行审核池成员健康预检，确认 `scorpio:chatgpt-sol` 可用性或由用户决定替换异构审核成员及是否配置冻结单价
- [ ] 5.2 获用户明确预算与外传授权后，在隔离 `QuoteBak` 根复用 6.GX 冻结六份原始输入运行一次 `v19` 对照复验（不写主库 119/601、不改旧 6.GX 分数），并列报告 4 明确错误、4 未确证扩义、24 正控、实际异构模型、缓存命中率、reasoning tokens、真实账本与耗时对比，给出是否重开前瞻 20 家验收的阶段裁决
