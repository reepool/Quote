## Context

Quote System 现状（勘察确认）：
- 核心行情用 SQLAlchemy ORM（`database/models.py` + `data/quotes.db`），API 为 FastAPI（`api/routes.py` + `api/models.py`，前缀 `/api/v1`），OpenAPI 由 FastAPI 自动生成。
- `get_daily_quotes`（`api/routes.py:2650`）**未声明 `response_model`**，手工返回 `JSONResponse`/`StreamingResponse`（csv 分支）→ OpenAPI 200 响应为空 `{}`；`limit/offset` 在 `QuoteQueryRequest` 声明但 handler 未真正应用。
- 公司行为数据**已存**于 `AdjustmentFactorDB`（`database/models.py:243-279`：`ex_date/dividend/bonus_shares/rights_shares/rights_price/event_type`）。
- 退市股行情存于同一 `daily_quotes` 表；`include_delisted` 仅声明在未接线的 `BatchDownloadRequest`。
- 研究域用 `research/storage.py` 内联 DDL 的多 SQLite 库；估值 `build_history_snapshots` 已按 `data_available_date <= as_of_date` 做 PIT（`valuation_service.py:727-738`）；行业变更留痕在 `industry_classification_history`（`research/storage.py:10580`）。
- FX 域 `fx_series`/`fx_observations`（`research/fx_market_data.py`）是 series/observations 现成模板。
- 无 Alembic；「迁移」是 `database/migrations/*.sql` 手工应用。数据源采「抽象基类 → 注册表 → 具体 provider → APScheduler `*_sync`」模式。

约束（量化平台 §5）：只读、向后兼容、不改现有端点默认值/默认响应结构；改 OpenAPI 须 bump `info.version`；新端点响应带 `source`/`data_as_of`/`updated_at`。

## Goals / Non-Goals

**Goals:**
- 以新增端点/可选参数/字段方式交付 B 中等档需求，零破坏、零现有默认变更。
- 优先把「数据已有、只差暴露」和「低成本澄清」的价值兑现。
- 复用现有模式（AdjustmentFactor 表、FX series/observations、query_service 元数据封装、providers 注册表）。

**Non-Goals:**
- 不做 REQ-05/08/10（净新增 + 强源端依赖）、REQ-03.2/09.2（vintage 留痕，回溯不可行）、REQ-01.2（大规模回补）、REQ-06.2（全库变更日志）、REQ-11.2（Parquet 导出）。
- 不改 `factor` 语义、不改 `adjust` 默认、不删除/重写历史数据。

## Decisions

1. **REQ-04 响应 Schema：用 `responses={200: {...}}` 显式声明，不强加 `response_model`。**
   `get_daily_quotes` 需支持 json/csv/pandas 多返回形态，强加 `response_model` 会破坏 streaming/csv 分支。改为在装饰器用 `responses=` 提供 200 的 JSON schema（引用一个文档用 `DailyQuoteResponse` 或等价 schema），既填掉空 `{}` 又不改运行时行为。备选（强加 response_model）被否，因会改变 csv/streaming 行为。

2. **REQ-11.1 分页：在 handler 内对已 `filtered_data` 应用 `offset:offset+limit` 切片，默认不变。**
   `limit`/`offset` 已在 `QuoteQueryRequest` 默认（`limit` 现默认 None → 全量）。仅当调用方显式传 `limit` 时才切片，`limit=None` 保持「全量返回」现状 → 不改默认行为。排序在切片前固定为 `(instrument_id, time)` 保证稳定分页。

3. **REQ-02 公司行为端点：只读暴露现有列，缺失日期字段返回 null 并文档化。**
   新端点 `GET /api/v1/instruments/{instrument_id}/corporate-actions`。字段映射 `event_type→action_type`、`dividend→cash_dividend_per_share`、`bonus_shares`/`rights_shares`/`rights_price`。`record_date`/`pay_date`/`announcement_date` 当前不采集 → 响应含这些键但为 null，spec/文档显式声明「当前不可得」。bonus 与 transfer 未分离 → 用 `event_type` + `bonus_shares` 表达并注明。不新增采集。

4. **REQ-01.1 include_delisted：新增可选参数，默认 false = 现状。**
   在 `get_daily_quotes` 的标的解析/过滤路径接入：默认不改（按现有 active 语义）；`include_delisted=true` 时不因 `is_active=False`/`status='delisted'` 排除。按 `instrument_id` 精确查询本就应能取到（文档澄清）。`/instruments` 透出 `InstrumentQueryRequest` 已定义的 `delisted_after/before`。

5. **REQ-12 主数据字段：新增可空列 + 手写幂等 migration。**
   `InstrumentDB` 加 `lot_size`（Integer）/`tick_size`（Float）可空列；新增 `database/migrations/003_add_lot_tick_size.sql`（`ALTER TABLE ... ADD COLUMN`，SQLite 幂等靠先查 pragma）。港股主数据（`hkex_instrument_master.py`）填充；A 股留空由平台默认 100 处理。`InstrumentResponse` 加两字段（可空）。

6. **REQ-13 无风险利率：套 FX series/observations 模式，独立表 + provider + sync + 端点。**
   在 `research/storage.py` 加 `risk_free_rate_series` + `risk_free_rate_observations`（仿 `fx_series`/`fx_observations`，含 `source_profile/rate_type/frequency/timezone` 与 `revision_id`）。provider 从 akshare 国债到期收益率/SHIBOR 拉取；`scheduler/tasks.py` 加 `risk_free_rate_sync`。端点 `GET /api/v1/research/risk-free-rate?series_id=&start=&end=`。

7. **REQ-07.2 行业 as_of：在已有 history 表上做时点查询，不改 membership 写入。**
   `query_service.get_industry_membership` 加可选 `as_of_date`：命中时改查 `industry_classification_history`（按 `official_start_date <= as_of_date` 取最近一条），响应透出 `effective_date`/`expiry_date`（expiry 由下一条 start 推导，末条为 null）。不传 `as_of_date` 时保持现有当前态行为。

8. **契约澄清（REQ-03.1/07.1/09.1/09.3/06.3）落在 spec + 端点 description，并随响应补齐 `data_as_of`/`source` 元数据（复用 `query_service._build_source_status`）。** 附一次性只读体检统计（`publish_date` 空值率、`pre_close` 缺失率）随文档给出。

## Risks / Trade-offs

- **[分页切片改动可能影响现有调用者]** → 仅在显式传 `limit` 时切片，`limit=None` 与旧行为逐字节一致；加回归测试对比改动前后 `include_delisted` 未传/`adjust` 默认的响应。
- **[SQLite ALTER 在已存 30xx 库上的幂等性]** → migration 先 `PRAGMA table_info` 判断列是否已存在再 ADD；提供可重复运行脚本。
- **[akshare 无风险利率源不稳定/字段漂移]** → provider 走既有 RateLimiter + 失败降级；shadow_mode 先行；端点在无数据时返回空序列而非报错。缺数据不阻塞其他能力。
- **[响应 schema 与实际手工 JSON 不一致]** → 用现有 `DailyQuoteResponse` 字段作为 schema 来源并加一条契约测试断言实际响应键 ⊆ schema 键。
- **[公司行为端点被误当作完整现金流真相]** → spec 显式声明来源为 factor 事件表、缺 record/pay/announcement 日期、bonus/transfer 未分离，避免下游误用。

## Migration Plan

1. 阶段 1（纯澄清 + 分页 + 响应 schema）：无数据迁移，只改 API 层 + 文档，bump version。
2. 阶段 2：应用 `003_add_lot_tick_size.sql`（幂等）；上线新端点；港股主数据下次 sync 填充 lot/tick。
3. 阶段 3：`create_tables` 建无风险利率两表（新表，幂等）；行业 as_of 为纯读路径，无迁移。
- 回滚：新端点/参数/列均为增量，回滚即移除；历史数据不受影响。

## Open Questions

- REQ-13 无风险利率优先口径：国债 10Y 到期收益率 vs SHIBOR —— 默认先做国债 10Y（DCF 已引用 `risk_free_rate_rmb_10y`），SHIBOR 作为第二 series，后续按需加。
