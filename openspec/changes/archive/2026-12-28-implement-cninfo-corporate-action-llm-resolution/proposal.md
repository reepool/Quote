## Why

CNInfo 结构化公司行动数据已经完成沪深历史回补，但仍有一批包含真实分红、送转、股改或重整经济内容的记录缺少 `ex_date` 或其他关键实施信息。现有公告发现任务只能保存标题和链接，无法读取官方公告正文、判断日期语义或补充缺失的分红派息字段，导致这些事件不能进入 CNInfo 独立复权因子路径。

公共 `utils.llm` 网关已经具备 OpenAI-compatible 调用、可变 JSON Schema、限流、重试、哈希 lineage 和 fake transport。现在需要在业务层接入公告文档归档、页级文本、公司行动专用结构化 Schema、确定性证据校验、人工复核和受控历史/增量任务，形成可重复运行的解析闭环。

## What Changes

- 为 CNInfo 特殊公司行动候选公告建立不可变 PDF artifact 和页级文本/OCR 记录，复用现有公告元数据和受控 HTTP transport。
- 通过公共 `utils.llm.LlmClient` 增加公司行动专用请求 Schema、提示词和响应校验，抽取事件类型、实施状态、有效日期、现金分红、送股、转增、配股等缺失字段。
- 保存模型请求/响应 hash、模型/profile、prompt/schema/parser 版本、页码、文本 hash、原文引用和确定性 gate 结果，保证每条结论可审计。
- 增加分析结果与复核状态存储，不覆盖 `corporate_action_observations` 原始 CNInfo 记录，不把 `candidate` 或未通过 gate 的结果用于因子计算。
- 增加历史候选批量解析和未来新增候选的手工 scheduler 任务，支持 dry-run、限流、checkpoint、resume、定向标的和失败分类。
- 增加只读查询及显式复核写入接口，允许将有唯一官方正文证据的结果标记为 `resolved`，并让 CNInfo 因子路径使用 resolved effective date。
- 为高置信度自动确认建立冻结样本、人工金标准和质量门禁；第一阶段只生成候选并进入复核，不自动批准有歧义、冲突、OCR 低质量或股改/重整复杂事件。
- 保持 TDX、BaoStock、Sina 和 CNInfo 原始事件表相互隔离；不改变现有生产复权因子读取路径或自动切换主源。

## Capabilities

### New Capabilities

- `cninfo-corporate-action-document-resolution`: CNInfo 公司行动公告归档、页级文本、LLM 结构化分析、证据校验、人工复核和历史/增量运行。

### Modified Capabilities

本 change 不修改基础 capability 文件；现有特殊公司行动候选发现保持兼容，正文解析结果通过
新增 capability 扩展其证据链和后续因子使用边界。

## Impact

- 影响 `data_sources/cninfo_special_action_resolution.py`、CNInfo 公告/文档服务、`DataManager`、scheduler、API 路由、数据库模型和操作层。
- 新增 quotes 数据库的公司行动文档、页级文本、LLM 分析和复核表；迁移必须是 additive 且幂等，不重写现有公司行动或因子表。
- 依赖已落地的 `utils.llm` 公共网关和现有 `pypdf`；OCR 作为可选、受限能力，缺少 OCR 依赖时必须标记失败而不是返回空正文。
- 任务默认关闭或手工运行，真实 LLM 调用必须由显式配置和 operator switch 启用；API Key 不进入代码、配置或日志。
- 现有 CNInfo 结构化回补、特殊公告元数据发现、TDX XDXR、BaoStock 因子和生产因子读取保持兼容。
