## 1. 阶段1 — 契约澄清（零行为变更优先）

- [x] 1.1 为 `get_daily_quotes`（`api/routes.py`）补 `responses={200: ...}` OpenAPI schema，引用 `DailyQuoteResponse` 字段，填掉空 `{}`；不加 `response_model` 以保留 csv/streaming 分支
- [x] 1.2 在 `get_daily_quotes` 落实 `limit`/`offset`：固定 `(instrument_id, time)` 排序后切片；`limit=None` 时保持全量（默认不变）
- [x] 1.3 在端点 description/docstring + API 文档写明 REQ-04 语义：复权公式（据 `utils/adjustment.py`）、`tradestatus` 取值、`pre_close` 除权后参考价、`volume/amount` 单位与币种、Asia/Shanghai 时区、`adjust` 三值定义
- [x] 1.4 文档写明 REQ-11.1：排序稳定性、`limit=None`、`start/end_date` 双端包含、CSV content-type/编码/精度
- [x] 1.5 文档写明 REQ-06.3：`batch_id`/`updated_at` 语义与一致性范围
- [x] 1.6 写只读体检脚本（`scripts/check_quote_api_data_quality.py`）统计 `pre_close` 缺失率、`publish_date` 空值率，将结果写入文档（REQ-04.3 / REQ-03.1）。（2026-12-28 实测：`daily_quotes.pre_close` 缺失 `16,362/31,904,931 = 0.0513%`；`financial_core_facts_hot.publish_date` 空值 `82.1808%`、`financial_facts.publish_date` 空值 `3.6226%`，而两表 `data_available_date` 空值率均为 `0.0000%`；已写入 `docs/api/restful_api.md`、`docs/financial_data_system.md` 与 `docs/development/research_data_engine_execution.md`。）
- [x] 1.7 research 文档写明 REQ-03.1/07.1/09.1/09.3：财务单版本+`data_available_date`、行业当前态、估值 as_of 为 PIT（据 `valuation_service.py`）+ 重述 caveat、percentile 时点性。（2026-12-28 已补齐 `docs/financial_data_system.md` 与 `docs/development/research_data_engine_execution.md` §1.1。）
- [x] 1.8 bump `api/app.py` FastAPI `version`；`pytest` 相关 API 契约测试通过

## 2. 阶段2 — 暴露已有数据 / 新只读端点

> REQ-02（公司行为明细）经验证撤下: 生产因子表未存现金/送转/配股拆解, 改列 Non-goals。

- [x] 2.1 在 `get_daily_quotes` 接入可选 `include_delisted`（默认 false）；`/instruments` 路由透出 `delisted_after`/`delisted_before`（`InstrumentQueryRequest` 已定义）
- [x] 2.2 `api/routes.py` 新增 `GET /api/v1/quotes/coverage`；`database/operations.py` 加按日聚合 listed vs quoted 计数
- [x] 2.3 `database/models.py` 的 `InstrumentDB` 加可空 `lot_size`/`tick_size`；新增幂等 migration `database/migrations/003_add_lot_tick_size.sql`（先 `PRAGMA table_info` 判断）
- [x] 2.4 `InstrumentResponse` 加 `lot_size`/`tick_size`；`data_sources/hkex_instrument_master.py` 填充；文档标明期货 `contract_multiplier` 字段名
- [x] 2.5 阶段2 单测（coverage/include_delisted/lot_tick）；回归验证 `include_delisted` 未传时结果与改动前一致；bump version

## 3. 阶段3 — 中等新建（套现成模式）

- [x] 3.1 `research/storage.py` 加 `risk_free_rate_series` + `risk_free_rate_observations` DDL（仿 `fx_series`/`fx_observations`，含 rate_type/frequency/timezone/source_profile/revision_id）
- [x] 3.2 新增无风险利率 provider（akshare 国债10Y到期收益率优先，SHIBOR 次之），走既有 RateLimiter + shadow_mode
- [x] 3.3 `scheduler/tasks.py` 加 `risk_free_rate_sync` + 调度配置
- [x] 3.4 `api/routes.py` 新增 `GET /api/v1/research/risk-free-rate`（series_id + start/end），无数据返回空序列；`api/models.py` 加响应模型
- [x] 3.5 `research/query_service.get_industry_membership` 加可选 `as_of_date`：命中时查 `industry_classification_history`，推导 `effective_date`/`expiry_date` 区间；不传时保持现状
- [x] 3.6 行业端点透出 `as_of_date` 参数与区间字段
- [x] 3.7 阶段3 单测（risk-free-rate 端点、行业 as_of 前后归属差异）；bump version

## 4. 验证与归档

- [x] 4.1 `pytest` 全绿；重点回归：现有端点默认行为未变（`include_delisted` 未传、`adjust` 默认）。（2026-12-28：`test_quote_capability_improvements.py`、`test_industry_membership_as_of.py`、`test_risk_free_rate.py`、`test_data_consumption_contract.py`、`test_quote_query_semantics.py`、`test_check_quote_api_data_quality.py` 全部通过。）
- [x] 4.2 端到端驱动新端点（httpx / 在线 `127.0.0.1:8000` 只读验证，注：REQ-02 公司行为明细已按前言撤下至 Non-goals）：`/quotes/coverage` 返回 `2261/2268`、退市股 `600001.SH` `include_delisted=true` 返回历史日线、`risk-free-rate` 返回 `china_treasury_10y` 序列、`000001.SZ` `industry/as-of` 在 `1991-04-03`（`440101`）与 `2021-07-30`（`480301`）改版前后返回不同行业及区间。
- [x] 4.3 确认 `003_add_lot_tick_size.sql` 在现有 `data/quotes.db` 上幂等可应用。（2026-12-28：`scripts/apply_migration_003.py` 在 `data/quotes.db` 上返回 `added=0` 无副作用，在临时库上 `first=2 / second=0` 幂等通过。）
- [x] 4.4 访问 `/openapi.json` 确认 `/quotes/daily` 200 不再空 `{}`、新端点已渲染、`version` 已变。（2026-12-28：静态 `app.openapi()` 与在线 `http://127.0.0.1:8000/openapi.json` 均验证 `version=1.2.0`、`/quotes/daily` 200 含 `application/json` Schema、全部新端点已渲染。）
- [x] 4.5 `openspec validate add-quote-api-data-capability-improvements --strict` 通过；完成后 `openspec archive`。
