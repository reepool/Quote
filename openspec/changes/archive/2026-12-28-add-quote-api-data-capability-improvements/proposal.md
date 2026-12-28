## Why

量化平台团队提交了 13 项 Quote System API 数据能力改进需求（REQ-01~13），用以解除其登记的多项 known_bias。勘察发现其中多项对应的数据**已存在于本库**（财务可得日已有 `data_available_date`、行业变更已有 `industry_classification_history`），只是未通过只读契约暴露；另有若干为纯语义澄清（当前 `/quotes/daily` 的 OpenAPI 200 响应是空 `{}`）。本 change 以「只读、向后兼容、不改现有默认行为」为前提，交付其中可实现的一批（B 中等档），把「数据已有、只差暴露」和「低成本澄清」的价值先兑现。

> 注: 实施验证阶段发现 REQ-02（公司行为明细）的前提不成立——生产复权因子表 `adjustment_factors` 的现金分红/送转/配股拆解列全部为 0（仅存合成 factor），唯一有明细的 TDX 审计表覆盖极小（约 1921 行）。故 REQ-02 由本 change 撤下，列入 Non-goals，待明细采集单独立项。

## What Changes

- **REQ-04**：为 `/api/v1/quotes/daily` 补全 200 响应 Schema（填掉 OpenAPI 中的空 `{}`），并契约化复权因子公式、停牌行、`pre_close`、`volume/amount` 单位、时区、`adjust` 取值语义。
- **REQ-11.1**：在 `/api/v1/quotes/daily` 真正落实 `limit`/`offset` 分页（当前声明未生效），并契约化排序稳定性、`start_date`/`end_date` 双端包含、CSV 编码/精度语义。
- **REQ-01.1**：为 `/api/v1/quotes/daily` 新增可选参数 `include_delisted`（默认 `false`，保持兼容）以取回退市证券历史日 K；在 `/api/v1/instruments` 透出 `delisted_after`/`delisted_before` 过滤。
- **REQ-01.3**：新增只读端点 `/api/v1/quotes/coverage`，按交易日返回当日上市证券数 vs 库内有行情证券数，供量化幸存者偏差残余。
- **REQ-12**：为 `instruments` 增加可空字段 `lot_size`/`tick_size`（新增字段，不改现有默认），从港股主数据填充；文档标明期货 `contract_multiplier` 字段名。
- **REQ-13**：新增按 `fx_series`/`fx_observations` 模式的无风险利率序列（表 + provider + 调度 + 只读端点 `/api/v1/research/risk-free-rate`）。
- **REQ-07.2**：为行业归属提供 `as_of_date` 时点查询（基于已有 `industry_classification_history`），响应透出 `effective_date`/`expiry_date` 区间。
- **契约澄清（文档 + 元数据）**：REQ-03.1（财务披露口径/单版本/`data_available_date`/`publish_date` 空值占比）、REQ-07.1（行业当前态语义）、REQ-09.1/09.3（估值 as_of 点为 PIT 计算、percentile 时点性 + 重述 caveat）、REQ-06.3（`batch_id`/`updated_at` 语义）。

不改任何现有端点默认参数值或默认响应结构；所有改进以新增端点、新增可选参数、新增响应字段方式提供。变更后 bump FastAPI `info.version` 触发对方契约指纹重验。

**Non-goals（本 change 暂缓，日后单独立项）**：REQ-02（公司行为明细——生产因子表未存现金分红/送转/配股拆解，需新增明细采集后单独立项）、REQ-05（ST 状态历史）、REQ-08（宽基指数历史成分）、REQ-10（涨跌停字段）、REQ-03.2（财务 vintage 留痕，历史修订回溯不可行）、REQ-09.2（前瞻指标 vintage）、REQ-01.2（退市股历史大规模回补）、REQ-06.2（全库变更日志/单调 revision_seq）、REQ-11.2（Parquet/Arrow 批量导出）。

## Capabilities

### New Capabilities
- `quote-daily-coverage-api`: 只读端点，按交易日返回上市证券数与有行情证券数，量化退市历史覆盖率。
- `risk-free-rate-series`: 无风险利率（国债到期收益率/SHIBOR）只读时间序列，套用 FX series/observations 模式，供绩效口径。

### Modified Capabilities
- `quote-api-query-semantics`: 补全 `/quotes/daily` 200 响应 Schema 与复权/停牌/pre_close/单位/时区/adjust 语义；落实 `limit`/`offset` 分页与分页语义；新增可选参数 `include_delisted` 与 delisted 过滤；契约化 `batch_id`/`updated_at` 语义。
- `research-data-engine`: 行业归属新增 `as_of_date` 时点查询并透出 `effective_date`/`expiry_date` 区间；契约化财务披露口径（单版本 + `data_available_date`）、估值 as_of 点 PIT 计算与 percentile 时点性及重述 caveat。
- `instrument-master-sync`: 证券主数据新增可选字段 `lot_size`/`tick_size` 并从港股主数据填充。

## Impact

- **API 代码**：`api/routes.py`（`get_daily_quotes` 补 response schema + 落实分页 + `include_delisted`；`/instruments` 透出 delisted 过滤；新增 coverage / risk-free-rate / 行业 as_of 端点）、`api/models.py`（新增 coverage、risk-free-rate 响应模型，`InstrumentResponse` 加 `lot_size`/`tick_size`）、`api/app.py`（bump `version`）。
- **数据访问**：`database/operations.py`（覆盖率聚合、delisted 过滤）、`database/models.py`（`InstrumentDB` 加 `lot_size`/`tick_size`）+ 新增 migration `.sql`（无 Alembic，`create_all` 不改已存表）。
- **研究域**：`research/storage.py`（无风险利率 series/observations DDL；行业 `as_of_date` 查询）、`research/query_service.py`（行业 as_of、元数据封装复用 `_build_source_status`）、`research/providers/`（无风险利率 provider）、`scheduler/tasks.py`（无风险利率 `*_sync`）、`data_sources/hkex_instrument_master.py`（填充 lot_size/tick_size）。
- **数据**：`instruments` 新增两列；新增无风险利率两张表；不删除或重写任何历史行情/财务行。
- **文档/测试**：更新 API 文档与 spec；新增 `tests/unit/test_api/`、`tests/unit/test_research/` 单测；重点回归验证现有端点默认行为未变。
