## Why

量化平台《数据方确认清单（Quote System API 1.1.0）》M0 实测发现三个可直接修复的缺陷（已用真实 HTTP 请求 + 真实数据库核实根因，见 `docs/development/quote_api_data_confirmation_response.md` A2/A3/A6）：`/instruments` 状态过滤永远 500、`/stats` 全零、`/quotes/coverage` 跨市场比值失真。三项均为纯代码修复，不需要新增数据采集，应尽快解除。

## What Changes

- **A2**：`InstrumentResponse.status` 枚举补全库内实际使用的全部状态值（`delisted`/`excluded`/`auto_deactivated_no_data`/`auto_deactivated_zombie`/`suspended`/`calculation_terminated`），消除任何命中非活跃证券即 500 的问题；`/instruments` 的 `type` 过滤增加大小写归一化。
- **A3**：修复 `/stats` 路由的字段提取逻辑，使其正确读取 `get_database_statistics()` 实际返回的嵌套结构（此前读取的扁平键从不存在，全部静默落空值）。
- **A6**：修正 `/quotes/coverage` 的 `quoted_count` 统计口径，使其与 `listed_count` 使用同一基准（均只统计 `listed_date` 已知的证券），避免跨市场汇总时港股 `listed_date` 缺失导致比值 >1；新增 `unknown_listed_date_quoted_count` 字段透明暴露被排除在外的"有行情但上市日期未知"证券数，不隐藏信息。

三项均为新增枚举值/修正内部计算逻辑/新增响应字段，不改变任何现有成功查询路径的返回结果结构或默认参数。

## Capabilities

### New Capabilities
（无）

### Modified Capabilities
- `quote-api-query-semantics`：`/instruments` 状态枚举与类型过滤修复；`/quotes/coverage` 统计口径修正。

## Impact

- 受影响代码：`api/models.py`（`InstrumentStatusEnum`、`DailyCoverageItem`/`DailyCoverageResponse`）、`api/routes.py`（`get_instruments` 的 `type` 归一化）、`database/operations.py`（`get_instruments_with_filters` 大小写处理、`get_daily_coverage` 计算口径）、`api/routes.py`（`get_data_statistics`/`/stats` 字段提取）。
- 受影响数据：无写入变更，只读查询逻辑修正。
- 测试/文档：新增单测覆盖三处修复；更新 `docs/api/restful_api.md` 与确认回执文档标注为已修复。
