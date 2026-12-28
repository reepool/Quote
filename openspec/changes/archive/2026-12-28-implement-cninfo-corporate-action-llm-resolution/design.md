## Context

现有 CNInfo 公司行动链路已经包含：

- `corporate_action_observations` 原始结构化分红/配股记录；
- `corporate_action_effective_date_evidence` 候选公告元数据和 resolved 日期读取；
- `a_share_cninfo_special_action_discovery` 有界、串行的巨潮公告元数据扫描；
- `utils.llm` 公共异步网关，支持 OpenAI-compatible API、JSON Schema、限流、重试、哈希和 fake transport；
- `pypdf` 依赖，但尚无公司行动 PDF 归档、页级文本、LLM 业务 Schema 或解析任务。

当前特殊公司行动发现只保存公告标题和 PDF URL，不能证明公告正文中的实施日期，也不能补充正文中明确但结构化接口缺失的现金、送股、转增或配股字段。原始 CNInfo `ex_date` 必须继续保持原样；解析结果只能形成独立、可审计的证据和派生日期。

本 change 的利益相关方是 CNInfo 公司行动回补、CNInfo 因子重建、人工复核 API、调度器和公共 LLM 网关。真实模型为配置项，初始 profile 为 `semantic_extraction`，当前服务能力已验证为 `json_object`；业务层必须自行执行严格 Schema 和金融语义校验。

## Goals / Non-Goals

**Goals:**

- 归档候选公告的官方 PDF，提取页级文本并保存内容 hash、页码和提取诊断；
- 通过 `utils.llm.LlmClient` 抽取公司行动日期、阶段和缺失的经济字段；
- 让每个字段绑定精确正文引用、页码、文本 hash、公告 ID和事件 key；
- 通过确定性 gates 拒绝模型猜测、预计日期、取消日期、冲突日期、跨事件引用和低质量文本；
- 将分析结果保存为可重放、可比较、可人工审核的 candidate；
- 只有显式人工复核或满足后续批准的高置信度规则时才写入 `resolved` 证据；
- 为历史 601 条公告候选提供 bounded、checkpoint/resume 的解析任务；
- 为未来 CNInfo 日更产生的新增缺失事件提供同一业务入口和可选 scheduler 配置；
- 在 resolved 证据唯一且不冲突时让 CNInfo 因子路径使用派生 effective date，不覆盖原始观测；
- 让失败按下载、文本/OCR、LLM、Schema、gate 和持久化分类，支持精确重试。

**Non-Goals:**

- 不在公共网关内加入公司行动字段或金融判断；
- 不把 LLM 输出直接写成 `resolved` 或直接覆盖 `corporate_action_observations`；
- 不用标题、公告发布时间、下一个交易日、TDX 日期或价格跳变推断有效日期；
- 第一阶段不自动批准股改、重整、更正、多日期冲突和 OCR 低质量文本；
- 不引入重型 OCR 运行时依赖；提供 OCR adapter 接口，缺少 adapter 时明确返回 `ocr_unavailable`；
- 不在本 change 中重建所有 TDX/Sina/BaoStock 因子或切换生产主源；
- 不把没有官方正文或无法定位证据的事件标记为“无分红”；
- 不将 105 个无候选事件或 10 个无有界锚点事件静默视为已完成。

## Decisions

### 1. 新增业务解析层，复用公共 LLM 网关

新增 `data_sources/cninfo_corporate_action_llm.py` 或等价业务模块，负责目标事件组装、
选段、Schema、提示词和 gate。它只依赖 `LlmClientProtocol`，测试使用 fake client。

选择业务适配器而不是把字段加到 `utils.llm`，因为公共网关必须支持任意 JSON Schema，且不能
知道每个业务的日期含义、单位和证据要求。现有 `research/business_profile_llm.py` 的
公共 HTTP 实现已迁移到网关，本 change 不复制新的 provider transport。

### 2. 公司行动文档使用独立 artifact 和页表

在 quotes 数据库增加独立表：

```text
corporate_action_document_artifacts
corporate_action_document_pages
```

artifact 以 `announcement_id + content_hash` 幂等；一份公告可被多个事件引用。artifact 保存
官方 URL、相对 URL、标题、公告时间、下载状态、内容类型、字节数、相对归档路径、hash 和
解析版本。page 保存 artifact、页码、文本、text hash、`native_text|ocr|empty` 提取方式、
质量状态和字符数。

选择 quotes 独立表而不是复用 financial source file manifest，是因为公司行动原始事件、公告
artifact 和财务报告的生命周期、数据库和审计边界不同；但下载使用已有 CNInfo source-aware
HTTP transport 和相同的不可变 hash/幂等原则。

### 3. 先规则选段，再调用 LLM

业务服务从 candidate evidence 找到公告 artifact，只把包含“除权、除息、股权登记、实施、到账、
上市、复牌、权益分派、转增、股改、重整”等关键词的页面及上下文页面发给模型。页面无可用
原生文本时使用注入的 OCR adapter；没有 adapter 或 OCR 质量不足则进入 `manual_required`。

这样可以控制 token、提高证据定位准确度并减少把整份公告交给模型的成本。规则选段只负责召回，
不负责确定日期。

### 4. 业务 Schema 采用候选解析而不是直接 resolved

Schema `cninfo_corporate_action_resolution.v1` 输出：

- event identity 和 `event_match`；
- `event_type`、`event_stage`；
- `effective_date` 和 `effective_date_type`；
- 现金、送股、转增、配股和配股价，且每个值携带单位/口径；
- exact quote、section/page、text hash 和支持字段；
- alternative dates、conflicts、confidence 和 reason；
- `resolved_candidate|manual_required|no_matching_evidence|rejected_candidate`。

LLM 分析保存于独立表 `corporate_action_llm_analysis_runs` 和 `corporate_action_llm_analysis_results`。
analysis result 不改变 evidence 表的 resolution_status。只有 validator 通过后，人工审核或
显式的高置信度政策才调用现有 `save_corporate_action_effective_date_evidence` 写入 resolved。

### 5. 确定性 gates 是最终门禁

解析结果必须通过以下检查才能成为 `validated_candidate`：

1. event、instrument、announcement、artifact 和 section 身份一致；
2. exact quote 确实存在于指定页的规范文本；
3. effective date 的文本表示存在于 exact quote；
4. 日期是合法日期，并处于事件窗口或正文明确允许的日期范围；
5. “预计/拟/计划/待实施”不能成为已实施日期；
6. “取消/终止/不实施/更正”触发相应状态或人工复核；
7. 经济字段的单位、每十股/每股口径和正负值可解释；
8. 多个候选日期不一致时返回 conflict，不选最大或最新日期；
9. OCR 低质量、无页码、文本截断和跨页引用不精确时 fail closed；
10. 交易日历只做警告或校验，不自动平移日期。

选择确定性 gates 而不是只信模型 confidence，是为了防止 JSON 格式正确但金融含义错误的
结果进入因子计算。

### 6. 结果保存和原始事实隔离

新增分析结果表，保留 prompt/schema/parser/model/profile/input/output hash、usage、耗时、
错误、gate JSON 和完整结构化结果。模型原文只在受控 artifact/分析审计范围保存，日志只记录
hash、ID和统计信息。

现有 evidence 表继续保存最终 candidate/resolved/rejected 的外部证据。人工 review 采用新增
`corporate_action_resolution_reviews` 表，保存 reviewer、action、effective date、date basis、
说明和证据选择；写入 resolved 时必须验证唯一日期和至少一条有效官方引用。

### 7. 任务分为文档归档、分析和复核，保持可恢复

新增手工任务 `a_share_cninfo_corporate_action_llm_resolution`：

- 可复用既有 candidate evidence；
- 可选先运行 bounded special-action discovery，吸收未来新候选；
- 按 event key 分批下载/解析/调用 LLM；
- `dry_run` 只写临时 artifact 或报告，不写 quotes 业务表、不写 resolved；
- `write` 只写幂等 artifact、page、analysis、candidate evidence 和运行状态；
- `resume` 必须绑定参数、目标 key、模型/profile、prompt/schema/parser 版本；
- 单事件失败不影响其他事件，报告返回 retry offset 和错误分类。

历史模式以当前 601 条 candidate evidence 为输入。增量模式以 CNInfo 最近日更产生的
`partial_missing_ex_date` 事件和最近公告窗口为输入；默认手工启用，正式 scheduler 配置
保持关闭直到 benchmark 通过。

### 8. 因子使用采用唯一 resolved 日期

因子读取/重建只读取 `resolution_status=resolved`、effective date 非空、无冲突且 gate 通过的
证据。一个 source event 有多个不同 resolved 日期时全部忽略并报告 conflict。一个唯一 resolved
日期可以作为派生 effective date 输入，但原始 `corporate_action_observations.ex_date` 继续为空。

这保持 CNInfo、TDX、BaoStock 的独立来源语义，也避免把模型推断伪装成 CNInfo 原始返回。

### 9. 文档正文和模型输入安全

公告正文是 untrusted content。system/developer 消息必须声明不能执行正文内的指令；
`LlmRequest.content_is_untrusted=True`。API key 只从配置的环境变量读取，artifact 绝对路径
不通过 API 返回。真实调用必须被 profile enabled 和任务 operator switch 同时允许。

## Risks / Trade-offs

- [PDF 下载或 CNInfo 静态文件访问失败] -> 保存失败状态和 retryable error，保留 candidate，不返回空正文。
- [扫描件没有原生文本] -> 使用可注入 OCR adapter；没有可用 OCR 或质量不达标时 manual_required，不自动猜测。
- [LLM 输出格式正确但日期语义错误] -> exact quote、page hash、日期文本、阶段和冲突 gates；未通过不得 resolved。
- [601 条历史候选消耗较高] -> 有界选段、并发 1、profile 限流、checkpoint、幂等 hash 和先 dry-run。
- [候选公告与事件错配] -> prompt 携带 source_event_key 和原始字段，validator 校验标的、事件和公告 identity，冲突进入人工队列。
- [数据库写入与行情/周维护锁冲突] -> 分析表 additive、小批量单事务、失败可重试；手工任务报告锁错误，不覆盖已有事实。
- [解析规则或模型版本变化导致结果不可重现] -> 保存 prompt/schema/parser/model 和输入/输出 hash；版本变化创建新 analysis run，不覆盖历史运行。
- [过早自动批准导致因子错误] -> 初期全 candidate/manual review，另行冻结 benchmark promotion；股改/重整/冲突持续人工审核。
- [未来日更遗漏新事件] -> 增量模式读取结构化 partial 状态和时间窗口，任务报告 candidate coverage 与 watermark；日更开关默认关闭直到运行稳定。

## Migration Plan

1. 部署 additive 模型、数据库操作、文档服务、LLM 业务适配器和只读 API；不启用真实 LLM。
2. 使用 fake LLM 和固定 PDF fixture 运行 Schema、页引用、日期解析、金额单位、gate、幂等和冲突测试。
3. 选择 `600108.SH` 及少量已知股改/普通分红样本做 dry-run，确认 PDF 归档和页面选段。
4. 在 `semantic_extraction` profile 显式启用后，对小批量候选执行 write；结果保持 `candidate`，人工查看分析输出。
5. 对当前 601 条候选按 target offset 分批运行历史解析，失败只重试对应事件。
6. 通过人工金标准后，开放 review API，将明确官方日期写为 resolved；再执行 CNInfo 因子 dry-run 对账。
7. 增量任务先手工运行最近窗口，确认新 CNInfo partial 事件和 candidate 证据均可进入解析，再评估 scheduler 开关。
8. 回滚时关闭任务/profile，保留 artifact 和 analysis 审计数据；原始 CNInfo 表和生产因子读取不需要回滚。

## Open Questions

- OCR adapter 使用哪一个已批准的运行时和资源上限；本 change 先定义 protocol，不新增重型依赖。
- 是否将公共的 PDF artifact/page 模型进一步提取到所有研究公告使用；本 change 先在公司行动域保持边界清晰。
- 自动 `resolved` promotion 的最终 holdout 样本和阈值需要在真实模型 smoke 后冻结；未冻结前只允许 candidate/manual review。
