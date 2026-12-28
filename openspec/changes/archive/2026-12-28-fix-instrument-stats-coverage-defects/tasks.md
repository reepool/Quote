## 1. A2 — /instruments 状态过滤 500 修复

- [x] 1.1 `api/models.py` 的 `InstrumentStatusEnum` 补全 `delisted/excluded/auto_deactivated_no_data/auto_deactivated_zombie/calculation_terminated`（`active/inactive/suspended` 已有）
- [x] 1.2 `database/operations.py` 的 `get_instruments_with_filters`（及其他按 `instrument_type` 过滤处）对 `instrument_type` 做 `.lower()` 归一化
- [x] 1.3 单测：`status=delisted`、`is_active=false`、`type=STOCK`（大写）均不 500 且返回预期数据

## 2. A3 — /stats 字段映射修复

- [x] 2.1 `api/routes.py` 的 `get_data_statistics` 改为按 `get_database_statistics()` 实际嵌套结构读取（`stats['instruments']['total']` 等）
- [x] 2.2 单测：mock `get_database_statistics()` 返回真实嵌套结构，断言 `/stats` 响应字段非零/非空

## 3. A6 — /quotes/coverage 统计口径修正

- [x] 3.1 `database/operations.py` 的 `get_daily_coverage`：`quoted_count` 查询增加 `InstrumentDB.listed_date IS NOT NULL` 约束
- [x] 3.2 新增 `unknown_listed_date_quoted_count` 统计（`listed_date IS NULL` 但当日有行情的证券数）
- [x] 3.3 `api/models.py` 的 `DailyCoverageItem` 新增 `unknown_listed_date_quoted_count` 字段
- [x] 3.4 单测：跨市场（含 NULL listed_date 证券）场景 `coverage_ratio <= 1.0`；单市场场景数值与修复前一致（无回归）

## 4. 验证与文档

- [x] 4.1 `pytest` 全绿；对三处修复分别用真实运行服务做冒烟验证
- [x] 4.2 更新 `docs/api/restful_api.md` 的 `/instruments`、`/stats`、`/quotes/coverage` 章节
- [x] 4.3 更新 `docs/development/quote_api_data_confirmation_response.md` 的 A2/A3/A6 结论为"已修复"
- [x] 4.4 `openspec validate fix-instrument-stats-coverage-defects --strict` 通过
