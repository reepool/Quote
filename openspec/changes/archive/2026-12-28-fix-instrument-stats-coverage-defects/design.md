## Context

三项缺陷均已在 `docs/development/quote_api_data_confirmation_response.md` A2/A3/A6 中根因定位并对当前活跃服务实测复现：

- `InstrumentResponse.status`（`api/models.py`）为 Pydantic 枚举，只允许 `active/inactive/suspended`；`instruments.status` 实际库内值有 8 种，任何响应行命中枚举外的值即在 FastAPI 响应序列化阶段抛 `ValidationError` → 500。
- `/stats` 路由（`api/routes.py: get_data_statistics`）用 `stats.get('instruments_count', 0)` 等**扁平键**读取 `database/operations.py: get_database_statistics()` 的返回值，但该函数实际返回**嵌套结构**（`stats['instruments']['total']`、`stats['daily_quotes']['total']` 等，与 `/system/status` 使用的是同一份返回值，已验证嵌套结构本身有正确数据）。
- `/quotes/coverage`（`database/operations.py: get_daily_coverage`）的 `listed_count` 隐含要求 `listed_date IS NOT NULL`（`listed_date <= as_of` 对 NULL 恒假），但 `quoted_count` 不做此约束，直接统计当日有行情的证券数。港股当前 `listed_date` 大面积为 NULL，导致跨市场查询时分子分母基准不一致，比值失真甚至 >1。

## Goals / Non-Goals

**Goals：**
- 三项均为纯代码修复，可在不获取新数据的前提下解除。
- 不改变任何现有成功查询路径的返回结果与默认参数。

**Non-Goals：**
- 不回填港股 `listed_date`（数据获取类工作，本 change 不涉及）。
- 不改变 `/quotes/daily` 默认排序方向（A4，已通过文档澄清解决，不涉及代码改动，见下方说明）。
- 不处理 A1/B1-B7（历史数据回补、公司行为采集、财务 vintage、ST 状态历史等均为数据获取/架构改造类，推至下一步单独立项）。

## Decisions

1. **A2 状态枚举：直接扩展 `InstrumentStatusEnum`，不改为自由字符串。**
   保留强类型契约（枚举比自由 `str` 更利于消费方做穷举处理），新增 `DELISTED / EXCLUDED / AUTO_DEACTIVATED_NO_DATA / AUTO_DEACTIVATED_ZOMBIE / CALCULATION_TERMINATED`（`SUSPENDED` 已存在）。这是新增枚举值，向后兼容——已有的 `active/inactive/suspended` 查询结果不受影响。

2. **A2 type 归一化：在查询路径统一转小写比较，不改变存储值大小写。**
   `get_instruments_with_filters` 收到 `instrument_type` 参数时 `.lower()` 归一化后再过滤；不改变 `InstrumentDB.type` 列的实际存储值（本就是小写），只影响查询侧的匹配容错。

3. **A3 字段映射：直接改写 `/stats` 路由读取逻辑，对齐 `get_database_statistics()` 真实返回结构。**
   不改动 `get_database_statistics()`（`/system/status` 依赖同一函数且行为正确，改动函数签名风险更高）；只改路由侧的字段提取，从嵌套路径正确读值。

4. **A6 覆盖率口径：`quoted_count` 增加与 `listed_count` 一致的 `listed_date IS NOT NULL` 约束，并新增字段暴露被排除的数量。**
   - `quoted_count`（主指标）现在只统计 `listed_date IS NOT NULL` 且当日有行情的证券，与 `listed_count` 同源，保证 `coverage_ratio` 理论上限为 `1.0`（`listed_date` 已知证券的全集下，有行情的不可能超过已上市的）。
   - 新增 `unknown_listed_date_quoted_count` 字段：当日有行情但 `listed_date` 为 NULL 的证券数——不隐藏这部分信息，只是不让它污染主比值。
   - 这是新增字段 + 修正内部计算，`coverage_ratio` 数值本身会变化（原先失真的 >1 值会变为合理范围），但字段结构只增不减，符合"新增响应字段"的兼容性要求（该端点本身是本轮新增，无历史消费方依赖旧的失真数值）。

## Risks / Trade-offs

- **[A6 数值变化]** `coverage_ratio` 的实际数值会变（从失真值变为正确值）→ 这是修复的直接目的，非风险；但需在文档中明确标注计算口径变化的时间点，避免消费方误以为是数据变化。
- **[A2 枚举扩展遗漏未来新状态]** 若未来 `instruments.status` 出现新的枚举外字符串，仍会 500 → 已通过覆盖当前全部已知值降低概率；长期更彻底方案是把 `status` 字段降级为自由字符串，但那样会牺牲强类型契约，本次不做该取舍，留作后续观察是否需要。

## Migration Plan

无数据迁移。三处代码修复独立可回滚（各自是局部函数改动）。上线后建议对 `/instruments?is_active=false`、`/stats`、`/quotes/coverage`（不传 exchange）做冒烟验证。
