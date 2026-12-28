## Why

CNInfo 历史事项中有一批股权分置改革、重组补偿、债转股和定向股份安排。它们只对特定股东生效，不能把公告中的每 10 股送转数直接套用全体股东分红送转公式，导致已有公告和 LLM 结果被过度拦截并反复重跑。

## What Changes

- 新增 CNInfo 专用的非对称公司行动识别与旁路核准阶段。
- 仅在已落库的 CNInfo 原始观察、公告候选、归档证据和既有 LLM 结果足够完整时，按既有 CNInfo 事件记录写入人工审核通过结果。
- 对非对称事件保留原始 CNInfo 经济字段，不重新套用全体股东送转公式。
- 将处理方式、受益范围、采用的有效日期和证据来源写入审核血缘，原始 CNInfo 观察保持不可变。
- 旁路阶段默认只读本地 CNInfo 数据表，不下载公告、不运行 OCR、不调用 LLM。
- 对普通分红、受益范围不明确、日期缺失、取消/修订或没有可用既有分析的事项继续保持待处理。

## Capabilities

### New Capabilities

- `cninfo-asymmetric-corporate-action-resolution`: Defines deterministic eligibility, CNInfo-only passthrough review, audit lineage, and no-network execution guarantees for asymmetric corporate actions.

### Modified Capabilities

## Impact

- `data_manager.py` 的 CNInfo resolution governance workflow and review orchestration.
- CNInfo governance helpers and database review-bundle writes.
- Unit tests for classification, eligibility, idempotency, and no-download/no-LLM behavior.
- Existing CNInfo observation, announcement, document, analysis, review, and resolved-term tables; raw observations remain unchanged.
