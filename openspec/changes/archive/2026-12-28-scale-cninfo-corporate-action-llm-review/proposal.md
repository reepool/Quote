## Why

CNInfo 公司行动公告解析已经能够稳定调用 LLM 并执行确定性证据门禁，但真实试运行暴露出两类规模化阻碍：OpenAI-compatible 供应商未按当前 `max_tokens` 参数约束 Grok 输出，单事件产生过高 token 和长尾耗时；同时单位、事件类型和多日期语义等机器可修正问题被统一归入 `manual_required`，现有审核接口又不能纠正并批准这类结果。若不先治理，历史批量解析会产生不必要成本，并把大量技术性失败转嫁给人工。

## What Changes

- 扩展公共 LLM profile，使输出 token 参数名可按供应商显式配置为 `max_tokens` 或 `max_completion_tokens`，并对供应商 usage 超出调用预算形成可观测 warning。
- 收紧 CNInfo 公司行动结构化 Schema，规范经济字段单位、证据数量、替代日期类型和文本长度，减少冗长或不可校验输出。
- 在业务校验前增加确定性规范化，并将 gate 失败划分为 `machine_rework`、`quick_review` 和 `deep_review`，不再把格式、单位和兼容映射问题直接交给人工。
- 修正合法股改混合分配事件的类型兼容规则，并区分“不同语义日期”与“同一有效日期冲突”，保持日期必须出现在官方精确引用中的硬门禁。
- 增加面向批量操作的审核队列 API，返回原始 CNInfo 字段、模型候选、失败 gate、官方精确引用、公告定位和风险分层。
- 扩展显式审核操作，允许 reviewer 对 `manual_required` 提交受控字段纠正；纠正结果必须重新经过同一 Schema、官方引用和确定性 gate，全部硬门禁通过后才能写入 resolved evidence。
- 增加有界批量审核接口，只允许对 quick-review 项逐项验证并返回成功/失败明细；deep-review 项不得被无证据批量放行。
- 增加任务和 API 统计，报告各分层数量、gate signature、token/耗时分布和审核吞吐，为全量运行前的成本与质量门禁提供依据。

## Capabilities

### New Capabilities

- `cninfo-corporate-action-review-operations`: CNInfo 公司行动机器返工分流、审核卡片、人工纠错、批量审核和审核质量控制。

### Modified Capabilities

- `common-llm-gateway`: 增加供应商可配置的输出 token 参数和 usage 预算偏差诊断。

## Impact

- 影响 `utils/llm` profile/payload/response warning、`config/11_llm.json` 和公共网关文档。
- 影响 `data_sources/cninfo_corporate_action_llm.py` 的 Schema、规范化、gate 和 review tier 分类。
- 影响 `DataManager`、数据库查询操作、公司行动 API 路由、scheduler 报告和相关测试。
- 数据变更保持 additive；人工纠正保存在 review lineage，不覆盖 `corporate_action_observations`，不改变 TDX、BaoStock 或现有生产复权因子读取路径。
- 不自动批准缺少官方精确引用、多日期同义冲突、OCR 低质量、更正/取消或无法确定实施日期的事件。
