# RESTful API 接口文档（与当前代码一致）

本文档以 `api/app.py`、`api/routers/`、`api/schemas/` 及薄装配入口 `api/routes.py` 为准，描述当前可用接口、路径与参数要求。

API info 版本由 `api/errors.py` 中单一常量 `APP_VERSION = "1.2.0"` 提供（`/`, `/health`, `/health/live`, `/health/ready` 统一返回），URL 前缀仍为 `/api/v1`。本版调整了复权行情的 `volume` 兼容别名、单期财务默认视图和利率默认分页，迁移方式见各节。

2026-11-09 消费方反馈的逐项处理结果见[回复文档](../后端数据问题与改造需求_20261109_回复.md)。本文描述已实现的代码合同，服务实际发布状态以部署记录及运行中的 `/openapi.json` 为准；本次开发未部署或重启服务。

## 基础信息

### 启动服务
```bash
python main.py api --host 0.0.0.0 --port 8000
```

### 基础 URL
```
http://localhost:8000/api/v1
```

注意：`/api/v1` 本身没有根路由，直接访问会返回 404。

### 在线文档
- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`
- OpenAPI JSON: `http://localhost:8000/openapi.json`

### 返回格式说明
当前实现未统一为单一 envelope（如 `success/data/message`）。部分接口直接返回列表/对象，部分返回 `{"success": true, ...}` 风格的 JSON。请参考各接口示例。

以下只读接口会拒绝未声明的 query 字段：`quotes/daily`、`quotes/latest`、`quotes/coverage`、单期及历史 `financial-statements`、`technical/summary`、`valuation/relative`、`research/risk-free-rate`、`research/financials/pit/cross-section`。未知字段优先返回 `422 unknown_query_parameter`，列出全部字段；已声明字段的类型、范围或新增参数组合错误返回 `422 invalid_query_parameter`。错误包含 `error_code/message/field/hint/detail`，多项错误另有 `errors`，保留旧 `detail` 和原 HTTP 状态码。

例如 coverage 的 `?limit=3` 即使没有日期，也先报未知字段 422；仅缺日期时仍为 `400 missing_date_range`。daily 的 `adjust=bad` 为 422，technical/summary 原有手工校验的非法 adjust 仍为 400。财务 `include_snapshot=false` 为未知字段，`include_local_core=false` 合法。其他接口及年报错误格式沿用各自合同。

### 统一错误信封（`ARCH-27`）
- **非年报路由**：统一返回 `quote_api_error.v1` 错误信封（由 `api/errors.py` 的 `build_standard_error_payload()` 构造），包含 `schema_version`（`"quote_api_error.v1"`）、`error_code`（规范枚举 `ApiErrorCode` 或既有业务码）、`message`、`detail`（完整保留兼容结构）、`timestamp`（UTC ISO-8601）和 `details`；中间件（如限流 429、并发保护 503、未捕获 500/404/403/422）额外兼容保留顶层 `error` 字段。
- **年报资产路由**：保持独立 `annual_report_error.v1` 合同（由 `api/route_profiles.py` 声明式绑定，含 `schema_version/error_code/message/retryable/details`）。

### 写/审核/触发 POST 端点统一鉴权（`ARCH-22`）
以下 **17 个**写/审/触 POST 端点均通过 `api/security.py` 的 `require_scopes(...)` 统一鉴权，**只读 GET 端点不受影响**：
- **15 个核心写/审/触 POST 端点**：`POST /api/v1/data/update`、`POST /api/v1/data/download/historical`、`POST /api/v1/gaps/fill`、`POST /api/v1/research/valuation/dcf/assumptions/refresh`（`write`）；`POST /api/v1/instruments/hkex/master/manual-review`、`POST /api/v1/corporate-actions/resolution-reviews`、`POST /api/v1/corporate-actions/resolution-reviews/asymmetric-override`、`POST /api/v1/corporate-actions/resolution-reviews/batch`、`POST /api/v1/research/commodities/policy-candidates/review`、`POST /api/v1/research/commodities/policy-candidates/{candidate_id}/review`（`review`）；`POST /api/v1/research/commodities/series-catalog-sync`、`POST /api/v1/research/commodities/policy-discovery`、`POST /api/v1/research/commodities/price-sync`、`POST /api/v1/research/commodities/calendar-governance`、`POST /api/v1/research/futures/calendar/official-backfill`（`sync`）。
- **新增纳管 2 个端点**：`POST /api/v1/data/validate`（`write`）和 `POST /api/v1/research/tasks/runs/{run_id}/cancel`（`sync`）。
- **控制模式**：由 `config/07_api.json` 的 `api_config.auth.enforcement_mode` 控制（支持环境变量 `QUOTE_API_AUTH_ENFORCEMENT_MODE` 覆盖），默认为 `audit_log`（灰度观测、记录审计日志不阻断），切换为 `enforce` 后未认证/越权返回 `401`/`403`（非法取值 fail-closed 为 `enforce`）。
- **凭证方式**：支持 `Authorization: Bearer <token>`、`X-API-Key`、`X-Quote-Task-Token`，以及在 `allow_trusted_identity_headers=true` 时接受受信任身份头。令牌严格通过环境变量（默认 `QUOTE_API_AUTH_TOKENS`、`QUOTE_COMPANY_PROFILE_TASK_TOKEN` 及 `official_announcement_assets.permissions.principals` 中配置的 `token_env`）注入。

### 长耗时同步路由的异步托管模式
以下 5 个长耗时同步 POST 路由支持传入 query 参数 `async_run=true` 提交至托管 worker 运行（立即返回 `run_id` 与状态快照），避免阻塞 HTTP 连接：
- `POST /api/v1/research/commodities/series-catalog-sync`
- `POST /api/v1/research/commodities/policy-discovery`
- `POST /api/v1/research/commodities/price-sync`
- `POST /api/v1/research/commodities/calendar-governance`
- `POST /api/v1/research/futures/calendar/official-backfill`

配套运行态接口：
- `GET /api/v1/research/tasks/runs/{run_id}`：查询托管任务状态、阶段与结果（不存在返回 404）。
- `POST /api/v1/research/tasks/runs/{run_id}/cancel`：请求取消运行中的托管任务（需 `sync` scope）。

---

## 健康检查与系统状态

### GET /
应用根路径，返回 `message`、`version`（`APP_VERSION = "1.2.0"`）、`docs`、`status`。

### GET /health
应用根路径健康检查（不带 `/api/v1` 前缀），返回 `status`、`timestamp`、`version`（`APP_VERSION = "1.2.0"`）。

### GET /health/live
进程存活探针（Liveness probe），确认 FastAPI 进程可响应；返回 HTTP `200`（`{"status": "alive", "version": "1.2.0", "timestamp": ...}`）。

### GET /health/ready
就绪探针（Readiness probe），执行真实依赖校验：
- `database_quotes`：以 SQLite `mode=ro` 只读打开 `quotes.db` 并执行 `SELECT 1`。
- `database_research`：以 SQLite `mode=ro` 只读打开 `research.db` 并执行 `SELECT 1`。
- `quotebak_storage`：验证 `TMPDIR` / `data/QuoteBak` 目录存在且可创建临时文件并写入。
- `scheduler`：纯只读 `API_READONLY` 模式下标记为 `skipped_readonly_api`（`required: false`）；`FULL` / `SCHEDULER` 模式下检查调度器运行状态。

全部必需项正常返回 HTTP `200`（`status: "ready"`, `version: "1.2.0"`）；任一必需项异常返回 HTTP `503`（`status: "degraded"`），并在 `checks` 中逐项指明降级原因。

### GET /api/v1/health
返回系统状态（与 `SystemStatusResponse` 结构一致）。

### GET /api/v1/system/status
返回系统状态详情（与 `SystemStatusResponse` 结构一致）。

增量水位补充字段：
- `change_watermarks.enabled`：全局 changelog emission 开关。
- `change_watermarks.domains` / `datasets`：P0 域和数据集开关。
- `change_watermarks.latest_by_domain`：各域最新 `sequence_id`。
- `change_watermarks.total_change_rows`：quote DB 内 changelog 明细行数。

---

## 交易品种（Instruments）

### GET /api/v1/instruments
查询交易品种列表，支持过滤与分页。

常用参数：
- `exchange`、`type`（大小写不敏感，`STOCK`/`stock` 等效）、`industry`、`sector`、`market`、`status`
- `is_active`、`is_st`、`trading_status`
- `listed_after`、`listed_before`
- `delisted_after`、`delisted_before`（按退市日期过滤，用于构造退市证券资产池）
- `limit`、`offset`、`sort_by`、`sort_order`

`status` 取值（`InstrumentStatusEnum`）：`active`、`inactive`、`suspended`、`delisted`、`excluded`、`auto_deactivated_no_data`、`auto_deactivated_zombie`、`calculation_terminated`、`metadata_only`。此前枚举缺失后 6 个真实状态值，导致查询命中即 500（已修复）。

响应字段补充（`InstrumentResponse`）：
- `lot_size`：每手股数（board lot）。A 股固定 `100`；港股由官方证券名单的 board lot 回填（如 `00001.HK` 为 `500`）；未知或不适用时为 `null`。
- `tick_size`：最小价位。A 股为 `0.01`；港股为随价格分档的价位表、无法用单一标量表达，暂为 `null`。
- 这两个字段由主数据同步任务填充（A 股 `a_share_stock_master_sync`、港股 `hkex_instrument_master_sync`），退市/被排除/非规范证券可能为 `null`。

### GET /api/v1/instruments/{instrument_id}
按 `instrument_id` 查询单个品种信息。

### GET /api/v1/instruments/symbol/{symbol}
按 `symbol` 查询单个品种信息。

---

## 行情数据（Quotes）

### GET /api/v1/quotes/daily
查询日线行情数据。

必填参数：
- `start_date` (datetime)
- `end_date` (datetime)

二选一参数：
- `instrument_id` 或 `symbol`

查询语义：
- `symbol` 会先解析为一个首选品种，再只返回该品种的行情；当股票和指数共用代码时，默认优先股票。例如 `symbol=000001` 返回 `000001.SZ` 平安银行，不混入 `000001.SH` 上证综合指数。
- 需要精确查询股票、指数、ETF 等指定品种时，请使用 `instrument_id`，例如 `000001.SH`。

可选参数：
- `return_format`: `pandas`（默认）、`json`、`csv`
- `adjust`: `qfq`（前复权，默认）、`hfq`（后复权）、`none`（不复权）
- `include_delisted`: 是否允许取回已退市证券的历史行情，默认 `false`。默认行为不变；按 `instrument_id` 精确查询本就不受 active 状态限制。
- `tradestatus`、`is_complete`、`min_volume`、`min_quality_score`
- `include_suspended`：是否包含停牌，默认 `false`；仅查停牌须同时传 `tradestatus=0&include_suspended=true`
- `include_quality`、`include_metadata`
- `limit`、`offset`

复权说明：
- 系统存储的是**非复权原始数据**，复权由 `AdjustmentEngine` 根据复权因子表实时计算
- 仅**股票**类品种支持复权，指数/ETF 不存在除权概念，即使传入 `adjust=qfq` 也会返回原始数据
- 前复权以查询范围内最新交易日为基准（价格=原始价格），历史价格向下调整使得价格序列连续
- 后复权以上市首日为基准，价格按除权事件累乘放大，反映真实持股收益
- 复权因子公式：后复权价 = 原始价 × `cumulative_factor(t)`；前复权价 = 原始价 × `cumulative_factor(t)/cumulative_factor(latest)`
- `open/high/low/close/pre_close/change` 使用同一价格乘数，原始来源参考价及涨跌额保留为 `raw_pre_close/raw_change`。`pct_change_pct` 保留来源百分数，`pct_change_ratio=pct_change_pct/100`；旧 `pct_change` 为兼容百分数字段。
- 单日 qfq 查询以该日为锚，复权价格可能等于原价；分页使用完整查询区间的同一锚点。技术摘要使用复权收盘价之间的收益率，与这里的来源参考价收益率在除权日可能不同。

分页与语义：
- 显式传入 `limit` 时，按稳定的 `time` 升序返回 `offset` 之后至多 `limit` 行；不传 `limit` 时返回全量（默认行为不变）。
- `start_date`/`end_date` 双端包含。
- `volume_raw` 为实际成交股数，旧 `volume` 现为其弃用兼容别名；需要原复权成交量的客户端改用 `volume_adj`。`amount` 为实际成交币种金额，复权不改变它和 `volume_raw`，`stats` 成交量也聚合原始股数。
- `currency` 和顶层 `units` 声明价格、金额、股数、百分数及小数比例的单位（例如 A 股价格 `CNY/share`、港股金额 `HKD`）；`price_basis/volume_basis/return_basis` 声明口径。CSV 同样包含新投影列；单位表见 JSON/OpenAPI。
- `tradestatus`：`1`=正常交易，`0`=停牌；`pre_close` 在除权日为除权调整后的参考价。只读体检脚本 `scripts/check_quote_api_data_quality.py`（2026-12-28 实测）显示全库 `daily_quotes.pre_close` 缺失率为 `0.0513%`（`16,362 / 31,904,931`：SSE `0.0904%`、SZSE `0.0616%`、BSE `0.0454%`、HKEX `0.0004%`）。
- pytdx/Tencent 不提供的换手率以 `turnover=null` 返回；其历史占位 0 仅在读投影中归一，并记录缺失原因、将质量分上限设为 0.9。其他来源的真实 0 保留。质量归一及所有过滤先于统计、分页，`include_quality=false` 只隐藏质量字段，不绕过 `min_quality_score`。
- 无论换手率是否可用，未知或非有限质量分均保守返回 `quality_score=0` 并标注缺失原因，不由响应模型补成满分。

响应结构（200，`DailyQuotesEnvelopeResponse`）：
- `data`：日线行情行数组，行字段见 `DailyQuoteResponse`（`time/open/high/low/close/volume/amount/turnover/pre_close/change/pct_change/tradestatus/factor/adjustment_type/source/batch_id`）。
- `total_records`、`pagination`（`{limit, offset, total_available, returned_records}`）、`include_delisted`、`instrument_delisted`、`adjust`、`filters`、`stats`、`quality_summary`。
- OpenAPI (`/openapi.json`) 已为该端点补全 200 响应 Schema（此前为空对象）。

示例：
```bash
# 查询前复权数据（默认）
curl "http://localhost:8000/api/v1/quotes/daily?symbol=600519&start_date=2025-01-01&end_date=2025-12-31&adjust=qfq"

# 查询不复权原始数据
curl "http://localhost:8000/api/v1/quotes/daily?symbol=600519&start_date=2025-01-01&end_date=2025-12-31&adjust=none"

# 查询后复权数据
curl "http://localhost:8000/api/v1/quotes/daily?symbol=600519&start_date=2025-01-01&end_date=2025-12-31&adjust=hfq"

# 查询指数数据（指数无复权概念，adjust 参数被忽略）
curl "http://localhost:8000/api/v1/quotes/daily?instrument_id=000001.SH&start_date=2024-01-01&end_date=2024-01-31&return_format=json"
```

### GET /api/v1/changes/latest
查询本地已观测变更日志的最新水位。

可选参数：
- `domain`：如 `quotes`、`adjustment_factor`
- `dataset`：如 `daily_quotes`、`adjustment_factors`

语义：
- 返回当前过滤条件下的 `latest_sequence`。
- 无匹配变更时返回 `latest_sequence=0`、`is_empty=true`。
- 水位是本地平台实际拉取、标准化、比较后发现的变化，不代表免费上游源提供完整 CDC。

示例：
```bash
curl "http://localhost:8000/api/v1/changes/latest?domain=quotes&dataset=daily_quotes"
```

### GET /api/v1/changes
按水位分页查询本地已观测变更记录。

可选参数：
- `since_sequence`：返回 `sequence_id > since_sequence` 的记录，默认 `0`
- `domain`、`dataset`
- `instrument_id`、`series_id`
- `start_date`、`end_date`
- `limit`：省略时使用 `database_config.change_watermark.default_limit`，当前默认 `1000`；传入值会按 `database_config.change_watermark.max_limit` 裁剪，当前默认最大 `5000`

水位读取依赖数据库成功响应；数据库不可用或查询失败时端点返回 HTTP `500`，不会伪装成 `latest_sequence=0` 的空水位。调用方只有在成功响应后才能推进本地 checkpoint。

响应字段：
- `changes`：只包含变化键和元数据，不返回完整行情行
- `latest_sequence`：当前过滤条件下的最新水位
- `latest_returned_sequence` / `next_sequence`：本页续拉水位
- `has_more`：是否还有后续页

说明：
- `quotes` 域表示 raw 日行情行变化。
- `adjustment_factor` 域表示复权因子变化；`adjust=none` 消费者可只关注 raw quote，qfq/hfq 消费者需要同时关注复权因子。
- 现有 `/quotes/daily` 是补拉完整数据的接口，默认行为不变。
- 如果 `database_config.change_watermark.enabled=false` 或对应 domain/dataset 被关闭，源表仍会写入，但不会新增 changelog 或推进水位。

示例：
```bash
curl "http://localhost:8000/api/v1/changes?domain=quotes&dataset=daily_quotes&since_sequence=123&limit=1000"
curl "http://localhost:8000/api/v1/changes?domain=adjustment_factor&dataset=adjustment_factors&since_sequence=123"
```

### GET /api/v1/quotes/daily/changes
日行情变更查询便捷端点，等价于 `domain=quotes&dataset=daily_quotes` 的过滤视图。

示例：
```bash
curl "http://localhost:8000/api/v1/quotes/daily/changes?since_sequence=123&instrument_id=000001.SZ"
```

### GET /api/v1/quotes/latest
获取指定品种的最新日线行情，保持列表返回。它是已落库 EOD 数据，不是实时行情。

查询语义：
- 优先从最近 5 天取 `time` 最大记录，窗口为空时回退至该品种库内最新记录。
- `instrument_ids` 支持数据库后缀和标准交易所后缀；例如 `000001.SZSE` 会归一化查询为 `000001.SZ`，`600000.SSE` 会归一化查询为 `600000.SH`。
- 每项返回 `quote_type=eod`、`is_intraday=false`、带市场时区的 `as_of`（bar 日期标签）、`computed_at`（计算时刻），并保留 `created_at/updated_at`。`staleness_trading_days` 按日历和已结束交易时段计算，日历证据不足时为 null 并给出 `staleness_reason`。
- `symbol` 可回退到证券主数据；缺失换手率/质量及单位沿用 daily 语义。存在 `batch_id` 但无持久出处证据时 `batch_id_kind=unknown`，不会根据字符串外观猜测。

必填参数：
- `instrument_ids`（可重复参数）

示例：
```bash
curl "http://localhost:8000/api/v1/quotes/latest?instrument_ids=000001.SZSE&instrument_ids=600000.SSE"
```

### GET /api/v1/quotes/coverage
行情覆盖率自查：给定交易日，返回当日"已上市且未退市的证券数"与"库内有行情的证券数"，用于量化退市历史覆盖缺口（幸存者偏差残余）。只读聚合，不写库。

参数：
- `date`（单日，与 `start_date`/`end_date` 二选一）
- `start_date`、`end_date`（区间，双端包含，上限 366 天，逐日返回）
- `exchange`（可选过滤）
- `instrument_type`（默认 `stock`）

返回：`{total, items:[{date, exchange, instrument_type, listed_count, quoted_count, unknown_listed_date_quoted_count, coverage_ratio}]}`。

计算口径：`listed_count` 与 `quoted_count` 统一要求 `listed_date` 已知（非 NULL），保证 `coverage_ratio = quoted_count / listed_count` 理论上限为 `1.0`；当日有行情但 `listed_date` 未知的证券数单独计入 `unknown_listed_date_quoted_count`，不计入主比值，但不隐藏。

说明：跨市场（尤其含港股，`listed_date` 大面积为空）查询时，`unknown_listed_date_quoted_count` 可能较大，此时该市场的覆盖率不具代表性；建议用 `exchange` 过滤按单市场查询以获得可比数值。港股当前 `coverage_ratio` 因 `listed_date` 全字段缺失而恒为 `null`（`listed_count=0`），需先补齐港股主数据 `listed_date` 字段。

示例：
```bash
curl "http://localhost:8000/api/v1/quotes/coverage?date=2024-06-03&exchange=SSE"
```

---

## 数据管理（Data Management）

### POST /api/v1/data/update
启动每日数据更新后台任务。

请求体：`QuoteQueryRequest`（当前实现要求 `start_date`、`end_date`）

注意：当前实现读取 `start_date` 作为目标日期，并未从模型中支持 `exchanges` 字段。

示例：
```bash
curl -X POST "http://localhost:8000/api/v1/data/update" \
  -H "Content-Type: application/json" \
  -d '{"start_date":"2024-10-01T00:00:00","end_date":"2024-10-02T00:00:00"}'
```

### POST /api/v1/data/download/historical
启动历史数据下载后台任务。

请求体：`BatchDownloadRequest`

示例：
```bash
curl -X POST "http://localhost:8000/api/v1/data/download/historical" \
  -H "Content-Type: application/json" \
  -d '{
    "exchanges": ["SSE", "SZSE"],
    "start_date": "2024-01-01",
    "end_date": "2024-12-31",
    "precise_mode": true,
    "resume": true,
    "quality_threshold": 0.7
  }'
```

### GET /api/v1/data/download/progress
获取历史下载任务进度。返回当前的下载批次、处理品种数、成功率、预估剩余时间等进度详情（`DownloadProgressResponse`）。

## 数据缺口（Data Gaps）

### GET /api/v1/gaps
查询缺口数据（不会修复，只返回缺口列表）。

**必填参数**：
- `start_date` (date, YYYY-MM-DD)
- `end_date` (date, YYYY-MM-DD)

**可选参数**：
- `exchange` (string): 交易所代码，如 `SSE`/`SZSE`
- `instrument_id` (string): 品种代码，如 `300708.SZSE`（内部会转换为数据库格式）
- `severity` (string): 严重度过滤，`low`/`medium`/`high`/`critical`
- `gap_type` (string): 缺口类型过滤（如 `missing_data`）

**示例**：
```bash
curl "http://localhost:8000/api/v1/gaps?exchange=SSE&start_date=2025-01-01&end_date=2025-01-31"
```

### POST /api/v1/gaps/fill
启动缺口修复后台任务（异步执行，接口立即返回）。

请求体：`DataGapFillRequest`

**参数说明（常用）**：
- `exchange` (string, 可选): 指定交易所，未指定则默认 A 股交易所
- `severity_filter` (list, 可选): 严重度过滤，不传则不过滤
- `instrument_ids` (list, 可选): 指定品种列表
- `gap_type_filter` (list, 可选): 缺口类型过滤
- `max_gap_days` (int, 可选): 最大缺口天数过滤
- `dry_run` (bool, 可选): 试运行模式，不写入数据库

**说明**：
- 未传 `start_date` 时，系统默认“上市日期至今”范围执行缺口检测与修复。
- 未传 `exchange` 时，默认修复 A 股交易所。

**示例**：
```bash
curl -X POST "http://localhost:8000/api/v1/gaps/fill" \
  -H "Content-Type: application/json" \
  -d '{
    "exchange": "SSE",
    "severity_filter": ["high", "critical"],
    "dry_run": false
  }'
```

### GET /api/v1/gaps/report
返回缺口质量报告（当前实现为简化占位返回，字段为空/默认值）。

---

## 研究域（Research）

研究域接口统一使用 `/api/v1/research` 前缀。已落到本地 `research.db` 的标准化快照或物化结果原则上都应提供 API 读路径；未开放模块会返回明确的 gated/disabled 原因。

### GET /api/v1/research/company/annual-profiles

只读当前研究根中可用的年报画像目录，不调用模型或修改数据。底层由 `<output_root>/company_profile_read_index.sqlite3`（SQLite WAL 衍生索引，JSON 为唯一事实源，写入即同步）提供毫秒级查询。返回 `total` 及按股票排序的 `profiles`；每项包含报告身份、首读/后续工作ID、`visible_fact_count`、`visible_metric_count`、事实分级计数 `fact_states`、各轮实际 `origin/review_status`，以及缺项/建议补充的要素和条数。具体正文、原因、来源及模型仍由下方单股接口读取；补读计划沿既有 POST 接口生成。

支持可选查询参数（不传参数时保持全量兼容返回）：
- `instrument_id`：按证券代码过滤（自动兼容标准数据库格式）
- `exchange`：按交易所过滤（如 `SH`、`SZ`、`BJ`）
- `review_status`：按复核状态过滤（如 `completed`、`not_reviewed`）
- `fiscal_year`：按报告财年过滤（如 `2025`）
- `latest_only`：布尔值（默认 `false`），是否只看最新报告期
- `as_of`：历史观察日，格式 `YYYY-MM-DD`
- `change_tier`、`freshness_status`、`listing_risk_status`、`audit_opinion_type`：按演进、时效、上市风险和审计结论筛选
- `include_delisted`：布尔值（默认 `true`），是否纳入退市证券
- `limit` / `offset`：分页参数（`limit >= 1`，`offset >= 0`；非法值返回 `422`）

历史 `as_of` 的上市风险缺少当时证据时返回 `listing_risk_status=unknown`，当前 ST 标志、证券简称和当前状态不回填历史。已知且不晚于 `as_of` 的退市日期仍可判定 `delisted`。

可读数量含待核/限用，不含隔离、仅源参考或重复对象的隐藏正文/指标；空数据返回 `200`、`state=idle,total=0,profiles=[]`。配置的研究根失效返回 `503`。

```bash
curl "http://127.0.0.1:8000/api/v1/research/company/annual-profiles?fiscal_year=2025&limit=20&offset=0"
curl http://127.0.0.1:8000/api/v1/research/company/600104.SH/annual-profile
```

### POST /api/v1/research/company/annual-profiles/query

按明确股票清单一次读取多份完整年报画像，只读本地（经只读索引 O(1) 定位目标文件），不调用模型、下载、排队或写文件。正文 `{"instrument_ids":["002027.SZ","601111.SH","601881.SH"]}`，每次 1–100 项，沿原证券代码转换兼容 `SZSE/SSE` 后缀，去重后保持请求顺序；空清单、空白ID、超过 100 项或多余字段返回 `422`，不把空清单当全市场查询。

返回 `requested_instrument_ids`、`delivered`、完整 `profiles`、`missing_instrument_ids` 及每个缺失股票的 `missing[].reason=annual_report_profile_not_found`。`profiles` 逐项与单股详情相同，保首读/精读/复核后继、实际模型、来源、`information_gaps`、`suggested_acquisitions` 及局部隐藏事实。混合找到/缺失时 `state=partial`，全找到为 `found`、全缺失为 `not_found`，均 `200`。未找到只表示当前研究根无可读年报画像，不能据此判断未披露；单股接口 `404` 和目录契约不变。

```bash
curl -X POST http://127.0.0.1:8000/api/v1/research/company/annual-profiles/query \
  -H 'Content-Type: application/json' \
  -d '{"instrument_ids":["002027.SZ","601111.SH","601881.SH"]}'
```

### GET /api/v1/research/company/{instrument_id}/annual-profile

读取年报画像服务保存的研究内容，不同于 `/profile` 公司档案快照。只读本地，经 `company_profile_read_index.sqlite3` O(1) 定位对应 JSON 读回，不触发 LLM、下载或生产写入；尚无年报画像返回 `404`。

生产研究根通过 API 进程环境变量 `QUOTE_COMPANY_PROFILE_RESEARCH_ROOT=/home/python/Quote/data/research/company_profile_research_v1_20261123` 指定（截至 2026-12-28 Phase 1 结项包含 5,278 家已审公司，2025 有效 A 股年报 5,275/5,275 = 100.00% 覆盖；总览见 [Phase 1 结项总结](../development/company_profile_phase1_summary.md)）。未设置环境变量时回退至默认根 `data/research/company_profile_common_core`；配置路径不存在或为空时返回 `503`，不静默切换目录。

查询可传 `fiscal_year`（财年）、`as_of`（历史观察日）、`work_id`（读取工作 ID）和 `include_evolution`（默认 `false`）。

- `facts`：分级事实，以`reading_work_id + fact_id`共同定位。隔离、仅源参考和重复对象保状态/原因但`fact=null`，待核/保真限用不冒充正式接受。
- `information_gaps`：要素、原状态、缺项或不确定原因及所属读取批次；`suggested_acquisitions`是复核提出的补充建议，不是已经取得的事实。
- `readings`：各轮实际章节/原页、未读或后置范围、来源Evidence、模型及审核状态。事实的Evidence编号在其所属读取批次内解析。
- `readings[].review_follow_up`：复核执行接续状态。`planned`指出下一阶段及可复用的成功请求编号/hash；`not_needed`表示审核执行已完成（可以仍有补充缺项）；`blocked`说明需先检查合同、源或历史回执。它不包含原始响应/未采纳修订正文，不代表已还原原稿、已授权或已开始调用。
- `supplemental_reading_work_ids`提示同一要素已有补读内容，`follow_up_state=supplemented_not_fully_reassessed`不等于所有缺项已解决。没有发现缺项也不等于全文完整；`full_report_completeness`和跨轮自动消歧均为`not_assessed`。

> **旧路由退场说明（ARCH-17）**：历史遗留端点 `/api/v1/research/company/{instrument_id}/business-profile`、`/business-profile/history`、`/commodity-exposures` 与 `/api/v1/research/company-profiles/review-queue` 已正式进入日落（deprecated）状态，不再写入或读取旧 `business_profile_*` 治理表；当前仅通过 `research/company_profile/legacy_context_fallback.py` 返回结构兼容的空上下文（含 `deprecation_notice` 与 `replacement_endpoint`），用于保持 DCF 响应字段 `business_profile_context` 平滑兼容。所有新调用方请统一迁移至上方 `/annual-profiles` 与 `/{instrument_id}/annual-profile` 端点。

同报告补读追加展示，不覆盖首读、不自动将跨轮冲突结论合并成确定答案；新报告不会承接旧报告的补读链。当前仍为研究用途，生产权限不因GET或有内容而改变。

### POST /api/v1/research/company/{instrument_id}/annual-profile/enrichment-plan

为指定股票和具体缺项生成精读计划，**只规划，不启动模型**。`base_work_id`可省略，默认绑定当前同报告读取链的末端；明确请求ID和问题，重复ID/相同问题复用已保存的计划，不允许同ID改问另一件事。

```json
{
  "request_id": "600104-products-read-2",
  "targets": [
    {"element": "products_services", "question": "补读零部件板块的具体产品子类及用途，未找到则说明范围。"}
  ]
}
```

返回`state=planned, execution_started=false, action=enrich, enrichment_plan=...`，计划含报告身份、原工作ID及内容hash。基础要素名沿既有八要素（如`business_structure`、`products_services`、`scale_and_mix`），也可指定既有供应链或`company_features`，不创建公司专属字段。

受授权的内部调用方将原样计划交给已配置provider、复核profile及有限执行预算的原`CompanyProfileTaskService.execute("enrich", instrument_ids=("600104.SH",), enrichment_plan=plan, ...)`。入口只排入/处理这一家公司，按目录选章、取原文和复核，保存独立后继记录；原画像失败不清空、批量首读不自动等待补读。第三次及以后用新的request_id和问题，仍各有界，不自动循环或续旧额度。计划不是外传/付费或生产授权，HTTP端当前不直接执行付费精读。

### POST /api/v1/research/company/{instrument_id}/annual-profile/review-plan

为已有阅读生成复核接续计划，**只规划、不排队、不调用模型**，无需重选章或重抽画像。请求如下，`reading_work_id`省略时选当前同报告读取链的末端：

```json
{"request_id": "review-follow-up-1", "reading_work_id": "已有阅读工作ID"}
```

返回报告身份、`reading_work_id`、当前`workpaper_sha256`及`review_follow_up`。下一阶段为`review_profile_workpaper`（补初核）、`repair_profile_workpaper`（复用初核，合并修订后再核）或`verify_profile_workpaper_repair`（复用初核/修订，只补终核）。`max_new_logical_requests`是该链最多还需的逻辑阶段数提示，不含物理重试，也不是新增预算授权。

仅原JSON、sha256、身份和类型检查完整的成功回执列为可复用；历史未知、损坏回执或合同问题返回`blocked`，不通过重复已成功阶段掩盖问题。已完成但留开放意见返回`not_needed`，不因可选缺项自动重跑；其他报告/不属于当前读取链的工作ID返回422。读取与计划不会修改原稿、采纳候选或清除独立使用限制。

实际执行仍由受授权内部调用方沿原TaskService和现有review seed/resume路径完成，须先校验原稿/原文/内容hash、保留当前独立使用决定，并获得新的有限模型/外传/写入授权。HTTP端不直接发起付费复核，旧窗口不会因计划自动恢复，生产权限不变。

6.EJ提供内部用例`await service.execute_review_recovery(plan, knowledge_cutoff="YYYY-MM-DD", max_elapsed_seconds=...)`，`plan`为上述API完整返回对象；服务实例须已显式配置provider、审核策略、有限预算和写入许可。每个操作使用独立TaskService实例，不在同一实例并发执行。该方法沿原队列只处理计划股票，验证原保存JSON/原稿hash并复用成功阶段，不重新选章或抽取；同request_id已保存结果返回`already_processed`，不重新消耗调用。过期/跨报告/blocked计划发送前拒绝，新恢复窗须有新明确授权。

6.EL支持批量先交待核稿：内部构造`workpaper_processing_identity(real=True, review=True, review_profile="已授权profile", defer_review=True)`后，原`service.execute("run", ...)`只执行选章/抽取及持久交付，不发送初核/修订/终核。该身份写入`workpaper_review_execution=deferred`，详情和目录对应reading显示`review_execution=deferred`、`review_status=not_reviewed`，可继续使用上述POST生成初核计划；原默认内联行为和旧记录形状不变。

内部`await service.execute_review_batch(plans, knowledge_cutoff="YYYY-MM-DD", max_elapsed_seconds=...)`接收显式有限清单（一股一份上述完整计划），在现有有限预算内串行调用原逐股接续，不在HTTP端启动付费任务。返回每项request/股票、工作ID、执行state和独立review_status；两次相邻不同公司的同通道同因新失败暂停余项，余项为deferred并列入remaining_request_ids。completed仅表示清单处理结束，不表示全部复核通过或正式可用。以相同清单在新实例接续，已持久request返回already_processed且不重复调用，也不把它们的旧失败当新失败再次挡住余项；若需重试已失败项须新计划/有限授权，不自动生成新ID或额度。blocked/skipped计划不发送、不自动补修。复核清单暂停不会阻止独立执行的延后复核首读；已有控制暂停、源校验、预算和生产边界继续适用。

原导出还提供`annual_profiles.md`：从同一`annual_profiles.json`安全年度投影渲染当前多轮画像，保缺项/实际模型/来源及限用；原`profiles.md`和单股Markdown仍是所选单轮底稿。合并人读版不发模型、不另行语义归并，不把已替代或隔离正文恢复为当前结论。日常命令见[使用说明](../development/company_profile_task_usage.md)。

6.EO将这两阶段接入原应用函数`research.company_profile.operations.execute_published_task`，也可在已配置的服务上调用`service.execute`。以下是**内部调用**，HTTP仍只提供查询/计划；6.EQ另支持原job通过`--execution-plan-file`显式构造已授权依赖，完整用法见[首读与独立复核命令](../development/company_profile_task_usage.md)，没有文件时不自动选择付费模型。内部`dependencies`仍须由受授权调用方显式提供storage、provider、processing_identity、execution_budget、output_root和checkpoint_root；身份须为启用源复核的章节底稿，真实模型须有显式有限执行预算，每次使用独立服务实例。

```python
first = await execute_published_task(
    action="first_read", instrument_ids=["600000.SH", "600099.SH"],
    knowledge_cutoff="2026-11-21", max_items=2,
    token_budget=approved_tokens, max_elapsed_seconds=approved_seconds,
    **first_read_dependencies,
)
# 由上述API或原ReadService取得并保存完整计划，再独立提交复核。
review = await execute_published_task(
    action="review_batch", review_plans=saved_plans,
    knowledge_cutoff="2026-11-21",
    token_budget=approved_tokens, max_elapsed_seconds=approved_seconds,
    **review_dependencies,
)
```

`first_read`强制延后复核，仅入队并处理明确清单中的工作ID，不加载全市场候选或处理其他待办；同身份重提沿原checkpoint复用，`max_items`仍是本次处理上限。旧`run/resume`默认行为不变。`review_batch`不重新选章/抽取，若同时给instrument_ids必须与保存计划的股票集合相同；以同清单重提只接未执行项。两动作保发布停止与原源/计划约束，first_read拒绝活动first-expansion模式及补读/复核接续身份；动作本身不授予新外传、额度或生产权限。

接续期间继续提供父稿，不提前公开还原出的旧错项；完成后写独立后继。年报API/annual_profiles导出保留历史阅读，旧事实显示`state=superseded, fact=null`及`superseded_by_review_work_id`，只计后继普通内容；旧缺项/建议以`active=false`标历史，当前缺项仍可见。`review_recovery`给出父work/hash，不输出独立审核原始记录。原模型状态、原稿和原单次query/export兼容读取不改；模型终核不自动解除已有source_only/withheld/duplicate限制，修改过的事实不继承旧hash上的独核通过。

### GET /api/v1/research/company/{instrument_id}/financial-indicators

读取本地财务摘要/关键指标快照。当前接口对应 `financial_summaries`，只读本地库，不在请求时访问外部财务源。

路径参数：
- `instrument_id`：数据库格式代码，如 `600000.SH`、`000001.SZ`

可选参数：
- `include_snapshot`：是否返回完整摘要 JSON，默认 `true`

当前边界：
- 该接口是财务摘要基线，不等价于完整三大报表。
- 如果目标交易所配置为 optional-empty，可能返回结构化空占位。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-indicators"
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-indicators?include_snapshot=false"
```

### GET /api/v1/research/company/{instrument_id}/financial-statements

读取本地单期财务。默认 `view=summary`，直接读取权威本地事实和指标的标量列，不读取或解码完整事实、指标详情及原始报表 JSON。未显式请求诊断的默认单期响应小于 8192 UTF-8 字节；这不是所有接口或 MCP 工具的通用大小上限。

路径参数：
- `instrument_id`：数据库格式代码，如 `600000.SH`、`000001.SZ`

可选参数：
- `view`：`summary`（默认）或 `full`；迁移旧完整响应请显式传 `view=full`
- `fields`：逗号分隔的规范核心字段、`indicators.<key>`、`ratios.<key>`，如 `revenue,net_income,ratios.gross_margin`；未知字段返回 422
- `include_statements`：完整视图默认包含原始报表，显式 `false` 可关闭；summary 或 fields 投影与显式 `true` 冲突，返回 422 并提示修正
- `requested_canonical_facts/profile/mapping_version/include_local_core/include_industry_facts/allow_remote_extension`：沿用现有服务分层选择及诊断语义，远程扩展默认不启用

主要字段：
- `report_period`、`publish_date`、`fiscal_year`、`fiscal_quarter`
- `revenue`、`net_income`、`operating_cf`
- `total_assets`、`total_liabilities`、`equity`
- `source`、`source_mode`、`data_as_of`
- `indicators`、`ratios`、`units`；仅 full 且没有 fields 时展开完整 `facts` 和指标详情，按 include_statements 返回 `statements`

当前边界：
- `fields` 优先于 full 展开，只保留请求的业务值和身份、报告期、可得日、来源及单位等必要元数据；HTTP 不补回未请求字段的 null 默认值。`requested_canonical_facts` 不是 fields 的别名。
- 标准 bundle 缺失而既有分层来源有规范值时，摘要/fields 沿用该来源 owner 已选择的值；已有本地标量（包括明确的 null）不会被原始明细覆盖。远程授权条件不变。
- `ratios` 为小数比例；原财务百分比语义指标已是小数比例，直接沿用，不再除以 100。流动/速动比率仍为倍数，每股值保持原单位。显式 `service_layers` 诊断不在默认摘要大小承诺内。
- 多期读取使用 `/financial-statements/history`；底层 source manifest、hot/cold tier 和 readiness 仍由现有同步 owner 负责。
- 官方结构化 `SSE/CNInfo/BSE` 源默认仍 disabled；在 live probe 和小样本 backfill 通过前，实际生产链路仍以 AkShare fallback 为主。
- 仓库级财务 readiness 已提供 REST endpoint，也仍可通过 `scripts/research_financial_statements_rollout_validation.py` 做离线/调度前验证。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements"
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements?view=full"
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements?view=full&include_statements=false"
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements?fields=revenue,net_income"
```

### GET /api/v1/research/company/{instrument_id}/financial-statements/history

读取公司多报告期财务报表历史。默认只读本地 `financials.db`，不在请求时触发远程补数。

历史接口保留 `view=full`、`include_statements=false` 的默认行为；可显式传 `view=summary` 或与单期相同的 `fields` 投影。fields 优先于 full，禁止同时显式要求原始报表；报告期选择和原有分层/远程授权不变。

可选参数：
- `period_window`：报告期窗口模式，当前支持 `latest`
- `rolling_quarters`：最近报告期数量，默认 `12`
- `report_periods`：逗号分隔的显式报告期列表
- `include_statements`：是否包含原始报表详情，默认 `false`
- `requested_canonical_facts`：逗号分隔的 canonical 字段，用于 L1/L3 分层读取
- `profile`、`mapping_version`：字段映射 profile 与版本
- `include_local_core`：是否附加 L1 本地核心字段诊断
- `include_industry_facts`：是否附加 L1.5 行业专项字段诊断
- `allow_remote_extension`：是否显式允许 L3 东财远程扩展，默认 `false`

时点性（PIT）口径说明：
- 财务事实按 `(instrument_id, [statement_type,] report_period)` 单版本存储，**后续重述会覆盖同一报告期的旧值**（不保留完整修订 vintage）。
- `data_available_date` 记录该值对市场首次可见的时间；`publish_date` 为披露日。只读体检脚本 `scripts/check_quote_api_data_quality.py`（2026-12-28 实测）显示：`financial_core_facts_hot` 中 `publish_date` 空值率为 `82.1808%`（`54,347 / 66,131`）、`financial_facts` 中 `publish_date` 空值率为 `3.6226%`（`2,396 / 66,141`），而两表 `data_available_date` 空值率均为 **`0.0000%`**；消费侧做 PIT 过滤必须以 `data_available_date` 为准，不应直接依赖 `publish_date`。
- 因此当前口径为"披露时点已知（disclosure-only）"，对"重述"不成立——量化侧应据此登记 `FUNDAMENTAL_REVISION_BIAS`。完整 vintage 留痕（REQ-03.2）为暂缓项，且历史修订无法回溯回补，只能前向积累。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements/history?period_window=latest&rolling_quarters=12&include_statements=false"
curl "http://localhost:8000/api/v1/research/company/600000.SH/financial-statements/history?report_periods=2026-03-31,2025-12-31&include_local_core=true"
```

### GET /api/v1/research/company/{instrument_id}/valuation/history

读取本地估值历史。当前接口对应 `valuation_history`，只读本地库。

可选参数：
- `start_date`：开始日期
- `end_date`：结束日期
- `limit`：最大返回点数，默认 `120`
- `include_details`：是否返回估值细节，默认 `true`

当前边界：
- `pe_ratio / pb_ratio / ps_ratio` 仍作为兼容字段保留，其中 `pe_ratio` 优先映射 `pe_ttm`、缺失时回退 `pe_static`，`pb_ratio` 映射 `pb_mrq`，`ps_ratio` 优先映射 `ps_ttm`、缺失时回退 `ps_static`。
- 当前估值历史已拆分 `pe_static / pe_ttm / pe_forward / pb_mrq / ps_static / ps_ttm / ps_forward`；`include_details=true` 时返回每个指标的 numerator、denominator、报告期和可得日。
- `market_cap` 为总市值，`float_market_cap` 为流通市值；两者来自本地收盘价和已落库 `valuation_inputs`，读取接口不会同步请求 CNInfo/AkShare。
- `pe_forward / ps_forward` 在 analyst forecast 输入未启用或缺失时返回空值，并在 details 中给出 explicit unavailable 状态和原因。

时点性（PIT）口径说明：
- 每个 `as_of_date` 点的估值**严格只使用当时可知的财务**（构建逻辑按 `data_available_date <= as_of_date` 过滤 `valuation_service._eligible_financial_facts`），即对"披露时点"是 point-in-time 计算。
- **重述 caveat**：因财务只保留最新修订版本（见 `/financial-statements/history`），PIT 正确性仅对披露时点成立、对重述不成立。
- `pe_forward / ps_forward` 无历史预测 vintage，属 display-only（REQ-09.2 暂缓）。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/valuation/history?limit=120"
```

### GET /api/v1/research/company/{instrument_id}/valuation/relative

读取本地相对估值。当前默认使用 authoritative 申万二级同行分组，分组字段由 `valuation.relative.benchmark_field` 配置解析，默认 `sw_l2_code`。

当前字段包括：
- `metric_variants`：本次参与 benchmark 的估值口径，默认 `pe_ttm / pb_mrq / ps_ttm`，并保留兼容字段统计。
- `benchmark_summary`：逐指标返回 valid peer count、mean、median、p25、p75、percentile rank、相对中位数溢价/折价。
- `diagnostics.metric_exclusions`：逐指标列出因缺失、非有限/非正数、可用明细中的无效分母、不可用口径或显式阈值被排除的同行样本。没有分母明细时只核可见倍数。
- 每个指标的全部比较统计使用同一有效同行集合，另有 `peer_raw_mean/raw_peer_count` 保留有限原始值（包括负值）的对照。主体倍数无效时，排名和相对溢价为 null，并说明原因。
- 主体与 `peers` 中无法用 JSON 表达的非有限数值返回 null，指标诊断保留排除原因；有限负数仍作为原始对照保留，不改写历史数据。
- 可选 `max_pe/max_pb` 必须为有限正数，只作用于对应指标族；省略时不额外启用固定高值阈值。响应回显 policy，阈值参与 `parameter_hash`，统计算法版本为 `relative_valuation.v2`。主要比较值为有效样本中位数和分位数，不承诺均值落在四分位区间。
- `subject_valuation`、`peers`：保留静态、TTM、forward/MRQ 指标字段，便于调用方明确选择口径。

当前边界：
- `pe_forward / ps_forward` 无 forecast 输入时不会参与有效同行统计，只通过空值和 diagnostics 暴露缺失原因。
- 当 `valuation.relative.require_authoritative=true` 时，不使用 reference-only 行业归属降级生成同行分组。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/valuation/relative"
curl "http://localhost:8000/api/v1/research/company/600000.SH/valuation/relative?max_pe=100&max_pb=20"
```

### GET /api/v1/research/company/{instrument_id}/technical/summary

读取技术摘要，`adjust=qfq|hfq|none` 默认 qfq。`pct_change_1d` 继续表示小数收益率，新增同值 `pct_change_ratio`，`units` 声明比例单位；`return_basis` 以实际使用的价格为准。原始收盘价收益标记为 `raw_close_to_close`，复权收盘价收益标记为 `adjusted_close_to_close`。

### GET /api/v1/research/financials/pit/cross-section

必填 `as_of`，支持已有 `report_period/exchange/fields/limit/offset`。先按严格可得日选择每个品种最新可知报告期，再做质量过滤；最新期不合格即排除该票，不用更旧报表替代。

新增 `available_at_quality` 逗号白名单（`exact/exact_event/statutory_deadline/delayed_estimate`，未知值 422）、`exclude_unverified`（排除 attribution_quality=unverified）、`exclude_discrepancy`（排除 share_validation=discrepancy），均默认不过滤，组合取交集。

`total` 是过滤后总数。原 `stats` 继续描述返回页；新增 `filter_stats` 描述分页前整个选定横截面的过滤前后数量、排除数量及三类质量分布，跨页相同，也不受 fields 投影影响。原 listed-only 股票池和 strict 更正防护不变。

PIT 六项旧百分数字段（毛利率、营业利润率、净利率、ROE、ROA、资产负债率）保留并标记弃用，新增 `<field>_pct` 百分数别名及 `ratios.<field>` 小数比例，后者只除以 100 一次。`units` 声明实际字段单位；财务接口的原比例字段不要按 PIT 百分数再转换。

### GET /api/v1/research/company/{instrument_id}/valuation/percentile

读取单个品种在过去 N 个季度窗口内的估值历史分位。接口现场基于本地 `valuation_history` 序列计算，不持久化全市场分位矩阵。

可选参数：
- `as_of_date`：估值日期，默认使用最新可得日
- `quarters`：历史窗口季度数，默认 `12`
- `metrics`：逗号分隔的估值口径，默认 `pe_ttm,pb_mrq,ps_ttm`
- `min_points`：最小有效样本数，默认 `60`
- `negative_policy`：负值估值处理策略，支持 `flag/include/exclude`，默认 `flag`
- `include_series`：是否返回样本序列，默认 `false`

当前边界：
- `negative_policy=flag` 会保留负值样本并返回负值/零值计数，调用方不能把负 PE 静默解释为普通低估。
- `negative_policy=exclude` 且当前值本身被排除时，对应指标返回 `current_value_excluded`，分位为 `null`。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600519.SH/valuation/percentile?as_of_date=2026-05-29&quarters=12&metrics=pe_ttm,pb_mrq,ps_ttm&min_points=60&negative_policy=flag"
```

### GET /api/v1/research/company/{instrument_id}/valuation/dcf

按需计算专业 DCF。当前默认走 `ProfessionalDcfEngine`，普通非金融公司支持 `nonfinancial_fcff.v1`；稳定低杠杆且 FCFE 输入齐全的非金融公司支持 `nonfinancial_fcfe.v1`；公用事业/基础设施和 REIT/类 REIT 支持轻量 DDM/FCFE 分派模型；银行支持 `bank_residual_income.v1`，直接估算股权价值并输出 implied P/B；证券公司支持 `broker_excess_capital.v1`，使用归一化 ROE residual income + excess capital 直接估算股权价值；资源周期行业支持 `cyclical_fcff_midcycle.v1`，使用 mid-cycle operating margin 避免直接外推高点利润。保险、地产 NAV、控股公司、高研发/亏损/短上市等 profile 已注册 guardrail，未实现完整模型时返回结构化 unavailable/partial，不静默套用通用 FCFF。

可选参数：
- `growth_rate`、`discount_rate`、`terminal_growth`、`projection_years`：估值假设覆盖。
- `model_profile`：显式指定模型 profile；显式指定会绕过自动推荐，但仍返回 readiness/warning。
- `model_strategy`：`auto / industry / characteristic / compare`。
- `valuation_date`：估值日期；财务事实必须满足 `data_available_date <= valuation_date`。
- `scenario_set`：当前支持 `standard / downside_only`；其他值返回 `invalid_parameters`。
- `terminal_method`：当前支持 `gordon_growth / perpetual_growth`；exit multiple 仍属后续扩展。
- `cash_flow_model`：`fcff / fcfe`。显式 `fcfe` 在 `operating_cf / net_debt_change / capex` 等输入足够时实算 FCFE；输入不足时返回结构化 unavailable/partial，不会伪装为成功 FCFF。
- `include_forecast_rows`、`include_sensitivity`、`include_lineage`：控制输出明细；关闭时会在 warnings/diagnostics 中记录 suppression。
- `include_model_comparison`：强制返回模型对比诊断；比较结果包含行业候选和公司特性候选的 result object，未实现模型以 unavailable/partial 结果表达。
- `include_workbook`：请求投行级 xlsx workbook artifact metadata；当前由本地 `DcfWorkbookBuilder` 生成 stdlib OOXML 工作簿，返回 `workbook_available / workbook_artifact_id / download_path / generated_at / expires_at / sheets / warnings`。
- `workbook_style`：覆盖 workbook 输出样式标识。
- `research_mode`：允许研究模式 partial 输出；生产默认缺关键字段时 fail closed。

主要输出：
- `model_profile / recommended_model / model_suitability_candidates / score_gap / selection_policy`
- `selected_cash_flow_model / cash_flow_model_selection`
- `assumptions`：WACC、无风险利率、ERP、债务成本、FX、行业 beta、商品价格假设及 lineage。
- `forecast_rows / scenarios / sensitivity`
- 银行模型额外返回 `implied_pb / financial_model_diagnostics / ddm_cross_check`，且 `enterprise_value=null`。
- 证券模型额外返回 `implied_pb / normalized_roe / excess_capital / broker_model_diagnostics`，且 `enterprise_value=null`。
- 周期模型额外返回 `cyclical_model_diagnostics`，包含 reported/normalized operating margin、mid-cycle cap/floor 和周期输入可得性。
- `readiness / diagnostics / warnings / lineage`
- `workbook`：仅在 `include_workbook=true` 时返回。artifact 默认写入 `data/reports/dcf_workbooks`，不写入 `valuation_history`。
- `cache_info`：进程内 bounded run cache 命中与 key/hash 摘要，包含 `cache_hit / cache_key / input_hash / parameter_hash / cached_at / expires_at / entry_count / invalidation_policy`。缓存身份包含标的、财务 bundle hash、最新收盘价和参数覆盖，输入或参数变化会自动失效。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600519.SH/valuation/dcf?valuation_date=2026-04-18&model_strategy=auto&include_forecast_rows=true&include_sensitivity=true"
curl "http://localhost:8000/api/v1/research/company/688001.SH/valuation/dcf?model_strategy=compare&include_model_comparison=true&research_mode=true"
```

### GET /api/v1/research/valuation/dcf/workbooks/{artifact_id}

下载 `include_workbook=true` 返回的 DCF xlsx artifact。接口只允许读取配置报告目录内、以 `dcf_` 开头的 artifact id，避免路径穿越。

示例：
```bash
curl -OJ "http://localhost:8000/api/v1/research/valuation/dcf/workbooks/dcf_600519_SH_20260605_abcd1234"
```

### GET /api/v1/research/company/{instrument_id}/valuation/dcf/readiness

读取单公司专业 DCF profile readiness。接口只读本地标的、财务 bundle 和本地假设，不在请求时补远程数据。

主要字段：
- `ready`
- `profiles[].model_profile`
- `profiles[].implementation_status`
- `profiles[].ready`
- `profiles[].missing_fields`
- `profiles[].blockers`
- `coverage_diagnostics`

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600519.SH/valuation/dcf/readiness"
```

### GET /api/v1/research/company/{instrument_id}/valuation/dcf/input-gaps

读取某个模型 profile 的输入缺口。默认 profile 为 `nonfinancial_fcff.v1`。

可选参数：
- `model_profile`：如 `nonfinancial_fcff.v1`、`bank_residual_income.v1`、`cyclical_fcff_midcycle.v1`。

输出会列出缺失字段、requiredness、候选主源、fallback 源、是否可刷新和风险说明。当前 refresh eligibility 只做显式诊断，不自动触发远程请求。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600519.SH/valuation/dcf/input-gaps?model_profile=nonfinancial_fcff.v1"
```

### GET /api/v1/research/valuation/dcf/model-profiles

读取 DCF 模型 profile 注册表，包括 required/optional fields、company types 和 implementation status。

示例：
```bash
curl "http://localhost:8000/api/v1/research/valuation/dcf/model-profiles"
```

### GET /api/v1/research/valuation/dcf/assumptions

读取本地 DCF 假设和 source registry。当前包括 A 股/RMB 10 年期国债收益率、美股/USD 10 年期美债收益率、港股/HKD 10 年期港债或外汇基金票据收益率、ERP、债务成本、FX、行业 beta 和商品价格假设。

可选参数：
- `market`：默认 `SSE`
- `currency`：默认 `CNY`

示例：
```bash
curl "http://localhost:8000/api/v1/research/valuation/dcf/assumptions?market=SSE&currency=CNY"
```

### POST /api/v1/research/valuation/dcf/assumptions/refresh

显式刷新 DCF 假设的入口。当前实现为本地优先 source policy/diagnostics：不会在 DCF 计算函数内部隐式联网；未配置远程 adapter 的 source 会返回 `unsupported`。

可选参数：
- `source_profile`：默认 `manual_config`，也可传 `china_bond_10y / us_treasury_10y / hk_gov_bond_or_efn_10y / all`
- `timeout_seconds`：显式超时秒数
- `dry_run`：默认 `true`

示例：
```bash
curl -X POST "http://localhost:8000/api/v1/research/valuation/dcf/assumptions/refresh?source_profile=china_bond_10y&timeout_seconds=10&dry_run=true"
```

### GET /api/v1/research/valuation/readiness

读取估值域 readiness 与 rollout blockers。

当前字段包括：
- `module_enabled`
- `target_instrument_count`
- `valuation_history_total`
- `metric_coverage`
- `exchange_coverage`
- `relative_valuation`
- `financial_statements`
- `blockers`

下一阶段会补充：
- source/parser distribution
- 更细粒度 valuation rollout 操作建议

示例：
```bash
curl "http://localhost:8000/api/v1/research/valuation/readiness"
```

### GET /api/v1/research/financial-statements/readiness

读取财务报表仓库 readiness 与 rollout blockers。

当前字段包括：
- `expected_report_periods`
- `readiness.gaps.period_coverage`
- `readiness.gaps.core_facts`
- `readiness.gaps.source_files`
- `readiness.gaps.tier_coverage`
- `readiness.blockers`

示例：
```bash
curl "http://localhost:8000/api/v1/research/financial-statements/readiness"
```

### GET /api/v1/research/company/{instrument_id}/beta

按需实时计算 benchmark-aware Beta。该接口只读取本地行情、本地复权因子和本地申万行业指数数据；不会预计算入库，也不会在读取时访问外部数据源。

可选参数：
- `benchmark_family`：基准族，默认 `market_default`。可选值：
  - `market_default`：按股票交易所/板块规则选择默认基准
  - `market_broad`：返回配置的宽基基准，当前包括沪深300、中证500、中证1000
  - `board`：返回板块/交易所基准，例如上证综指、深证成指、创业板指、科创50、北证50
  - `industry_sw_l2`：使用 authoritative 申万二级行业指数
  - `custom`：使用 `benchmark_instrument_id` 指定的自定义基准
  - `all`：一次返回 `market_default`、`board`、`market_broad`、`industry_sw_l2` 的去重基准结果
- `benchmark_instrument_id`：显式基准标的 ID，例如 `000300.SH`。传入后按该基准计算，不再自动替换为默认基准。
- `window_days`：Beta 窗口天数。未传入时返回配置默认窗口 `60 / 120 / 252`；传入时只计算指定 n 天窗口。
- `as_of_date`：计算截止日期，格式 `YYYY-MM-DD`。未传入时使用最新本地行情日期。
- `include_details`：是否返回 `diagnostics`，默认 `true`。

当前计算口径：
- 股票收益率默认使用本地 `qfq` 前复权 close。
- 指数基准默认使用不复权 price-index close。
- 先对齐股票与基准的共同价格日期，再分别用相邻共同日期的收盘价计算收益率，使每对收益率对应相同的区间。
- 申万二级行业 Beta 只使用 authoritative `industry_memberships` 映射出的行业指数，不使用 reference-only 行业字段。
- 若基准行情缺失、样本不足、基准收益方差为 0 或行业映射缺失，结果返回 `status=unavailable` 和结构化 `missing_reason`。

常用示例：
```bash
# 1. 默认 market_default 基准，返回默认 60/120/252 三个窗口
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta"

# 2. 指定 180 天窗口，仍使用 market_default 基准
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta?window_days=180"

# 3. 指定沪深300为自定义基准，并指定计算截止日期
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta?benchmark_family=custom&benchmark_instrument_id=000300.SH&window_days=252&as_of_date=2026-05-29"

# 4. 返回所有配置的宽基 Beta，默认窗口 60/120/252 都会计算
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta?benchmark_family=market_broad"

# 5. 一次返回默认、板块、宽基和行业基准的去重结果
curl "http://localhost:8000/api/v1/research/company/300708.SZ/beta?benchmark_family=all&window_days=252"

# 6. 板块/交易所基准，例如创业板股票会映射到创业板指
curl "http://localhost:8000/api/v1/research/company/300750.SZ/beta?benchmark_family=board&window_days=120"

# 7. authoritative 申万二级行业 Beta
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta?benchmark_family=industry_sw_l2&window_days=252"

# 8. 关闭诊断字段，减少响应体
curl "http://localhost:8000/api/v1/research/company/600000.SH/beta?window_days=60&include_details=false"
```

响应字段要点：
- `items[].beta`：Beta 值；不可用时为 `null`
- `items[].benchmark_family / benchmark_instrument_id / benchmark_name`：实际使用的基准
- `items[].alpha`：日频单因子回归截距，不应直接年化为稳定超额收益
- `items[].residual_volatility`：残差年化波动率
- `items[].tracking_error`：股票相对基准的主动波动
- `items[].standard_error_beta / t_stat_beta / p_value_beta`：Beta 标准误、t 统计量和显著性 p 值；当前 p 值为无新增依赖的正态近似双尾 p 值
- `items[].quality_flag`：`high / medium / low / unavailable`，基于 R²、p 值和样本数的简化质量标记
- `items[].interpretation_flags`：解释性标记，例如 `low_explanatory_power`、`beta_not_statistically_significant`、`active_risk_dominates`、`unstable_across_windows`
- `items[].window_days / observation_count / min_observation_count / window_start / window_end`：窗口与样本信息
- `items[].stock_adjustment / benchmark_adjustment`：收益率口径
- `items[].diagnostics`：本地行情行数、收益率行数、对齐观测数、基准选择规则、p 值方法和跨窗口 Beta 差异等计算诊断

### GET /api/v1/research/company/{instrument_id}/shareholders

读取本地股东摘要快照。当前 `shareholders` 已按 `paid_high_availability` gate 开放，接口只读取本地 `shareholder_snapshots`，不会在请求时访问外部数据源。

路径参数：
- `instrument_id`：数据库格式代码，如 `600115.SH`、`000001.SZ`

可选参数：
- `include_snapshot`：是否返回完整 snapshot 明细，默认 `true`；设为 `false` 时只返回轻量摘要字段

主要字段：
- `holder_count`、`holder_count_report_date`
- `top_holders_report_date`、`top_holders_count`、`top_holders_total_ratio`
- `control_owner_name`、`control_owner_ratio`
- `source`、`source_mode`、`data_as_of`
- `snapshot`：可选明细，包含 `top_holders`、`ownership_clues`、`scope_sources` 等

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600115.SH/shareholders"
curl "http://localhost:8000/api/v1/research/company/600115.SH/shareholders?include_snapshot=false"
```

### GET /api/v1/research/shareholders/readiness

读取股东域 rollout readiness 与 API gate 状态。当前用于确认周更后本地快照是否仍满足正式读取要求。

主要字段：
- `module_enabled`
- `delivery_mode`
- `snapshot_api_enabled`
- `target_instrument_count`
- `snapshot_total`
- `scope_counts`
- `exchange_coverage`
- `blockers`
- `ready_for_paid_high_availability_rollout`

示例：
```bash
curl "http://localhost:8000/api/v1/research/shareholders/readiness"
```

当前配置状态：
- `shareholders.enabled = true`
- `delivery_mode = paid_high_availability`
- `snapshot_api_requires_mode = paid_high_availability`
- `shareholder_shadow_sync` 仅作为 Telegram `/run shareholder_shadow_sync` 手工全量刷新入口，不再常驻周六定时运行
- `shareholder_reconciliation_sync` 每周六 `12:30` 做全量读取 + changed-only 复核，只补写变化、缺失或 required scope 不完整标的
- `shareholder_incremental_sync` 每日 `06:30` 做 CNInfo 公告驱动增量检查，有变化才重写本地股东快照；公告先到而 data20 结构化数据未更新时进入 5 个自然日 pending recheck，且同一批公告不会滚动延长

股东信息更新任务：

| 任务 | 触发方式 | 对 API 数据的影响 |
|---|---|---|
| `shareholder_incremental_sync` | 每日 `06:30` / `/run` | 按公告候选定向刷新，变化或缺口才更新 `shareholder_snapshots` |
| `shareholder_reconciliation_sync` | 周六 `12:30` / `/run` | 全量读取后做 changed-only 复核，补足静默变化或历史缺口 |
| `shareholder_shadow_sync` | 仅 `/run` | 手工全量刷新 `shareholder_snapshots` |

### GET /api/v1/research/company/{instrument_id}/industry/as-of

时点化行业归属：给定历史日期，返回当日**生效**的行业归属及其区间，用于历史行业中性化去偏。基于官方分类变更留痕 `industry_classification_history` 推导，不改变既有当前态查询（若存在 `/industry` 当前态端点，其行为不变）。

必填参数：
- `as_of_date`（`YYYY-MM-DD`，返回当日生效的行业归属）

可选参数：
- `taxonomy_system`：行业体系过滤
- `include_snapshot`：是否包含官方分类详情，默认 `true`

返回字段：`instrument_id / official_industry_code / as_of_date / effective_date / expiry_date（下一次变更日，NULL=至今） / source / classification`。

边界：该日期早于该证券任何已知分类时返回 `404`（不做当前态回退）。

示例：
```bash
curl "http://localhost:8000/api/v1/research/company/600000.SH/industry/as-of?as_of_date=2021-03-15"
```

### GET /api/v1/research/risk-free-rate

按日期查询无风险利率序列（当前提供 `china_treasury_10y` 中国 10 年期国债到期收益率）。数据存于独立的 `data/interests.db`（利率产品专用库，便于未来扩展 SHIBOR/LPR/回购/美债等），由 `risk_free_rate_sync` 任务采集，消费端只读。

参数：
- `series_id`（必填，如 `china_treasury_10y`）
- `start_date`、`end_date`（可选，双端包含）
- `order=desc|asc`，默认 `desc`
- `limit` 默认 `100`，范围 `1–2000`；`offset` 默认 `0`

先按序列、日期和原有最新修订槽选择，再排序分页；同日用 `source_profile`、`revision_id` 升序稳定排序。`total` 仍为本页条数，新增 `returned_records/total_available/first_date/last_date/truncated/next_offset`；日期边界描述过滤后整个区间，无数据返回空序列。遍历历史需固定筛选条件并按 `next_offset` 续取；迁移旧升序全历史读取请显式 `order=asc` 并循环翻页。

每条 observation 包含 `source_profile`、`revision_kind`、`data_as_of_quality`。`series.last_observation_date` 为库内该序列最新观察日期，不受请求日期过滤影响；`data_as_of` 为真实成功抓取时间，缺历史证据时保持 null、标记 `unknown_historical`，不会用观察日期或当前请求时间补造。同步仅在全部非空观测写入成功后推进 series 时间，失败或空抓取保留前次成功时间。

`revision_id=latest` 是覆盖槽，对应 `revision_kind=overwrite_slot`，不承诺历史 vintage。利率值的单位继续为 `percent_annual`。上述 HTTP 默认分页不影响 DCF 等内部调用原有无界、按估值时点截取的读取合同。

### GET /api/v1/research/risk-free-rate/series
列出所有已定义的无风险利率序列。

示例：
```bash
curl "http://localhost:8000/api/v1/research/risk-free-rate/series"
curl "http://localhost:8000/api/v1/research/risk-free-rate?series_id=china_treasury_10y&start_date=2026-01-01&end_date=2026-07-11"
curl "http://localhost:8000/api/v1/research/risk-free-rate?series_id=china_treasury_10y&order=asc&limit=2000&offset=0"
```

---

## 交易日历（Calendar）

### GET /api/v1/calendar/trading
查询交易日历（返回每一天是否为交易日）。

**必填参数**：
- `exchange` (string): 交易所代码，如 `SSE`/`SZSE`
- `start_date` (date, YYYY-MM-DD)
- `end_date` (date, YYYY-MM-DD)

**可选参数**：
- `include_weekends` (bool): 是否包含周末，默认 false
- `session_type` (string): 交易时段类型（目前仅回填到响应中，不影响逻辑）

**返回说明**：
返回一个日期列表，每条包含该日期是否为交易日。

**示例**：
```bash
curl "http://localhost:8000/api/v1/calendar/trading?exchange=SSE&start_date=2025-01-01&end_date=2025-01-10"
```

### GET /api/v1/calendar/trading/next
获取指定日期之后的下一个交易日。

**必填参数**：
- `exchange` (string)
- `date` (date, YYYY-MM-DD)

**示例**：
```bash
curl "http://localhost:8000/api/v1/calendar/trading/next?exchange=SSE&date=2025-01-10"
```

### GET /api/v1/calendar/trading/previous
获取指定日期之前的上一个交易日。

**必填参数**：
- `exchange` (string)
- `date` (date, YYYY-MM-DD)

**示例**：
```bash
curl "http://localhost:8000/api/v1/calendar/trading/previous?exchange=SSE&date=2025-01-10"
```

---

## 统计与验证

### GET /api/v1/stats
返回数据库与数据质量统计摘要（与 `DataStatsResponse` 结构一致），包括品种数、行情数、按交易所/类型/行业分布、行情与交易日历日期范围等。

数据来源：`instruments_count`/`quotes_count`/`trading_days_count`/`instruments_by_exchange`/`instruments_by_type` 与 `/api/v1/system/status` 共用同一底层聚合（`get_database_statistics()`）；`instruments_by_industry`、`quotes_date_range`、`trading_calendar_range` 为补充查询。`data_quality_summary`/`gap_summary` 当前为占位默认值（未接入缺口聚合），如需真实缺口统计请使用 `/api/v1/gaps/report`。

### POST /api/v1/data/validate
启动数据质量验证并返回实测验证结果（`DataValidationResponse`，需 `require_scopes("write")` 鉴权）。当前实现已对目标交易所与日期范围内的日线行情执行真实 `DataValidator.validate_quote_data()` 校验（不再返回全零占位结果）。

**请求体**：
```json
{
  "exchange": "SSE",
  "start_date": "2024-01-01",
  "end_date": "2024-12-31",
  "validation_type": "completeness",
  "strict_mode": false
}
```

---

## 补充端点索引

以下端点按应用 `api.app.app.openapi()` 导出的操作补齐。类型、枚举、数值边界和响应模型的完整定义见服务的 `/openapi.json` 或 `/docs`。路径变量放在 URL 中，查询参数放在问号后，JSON 请求体按表中模型提交。生产可用性取决于部署版本和运行配置。

### 系统与交易品种

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/instruments/hkex/master/manual-review` | **查询** `limit` integer，默认 100 | 查询已保存的港股主数据人工复核证据 |
| `POST /api/v1/instruments/hkex/master/manual-review` | **请求体** `application/json`（必填） `HKEXManualReviewRequest`（`instrument_id`（必填） string；`action`（必填） string；`effective_date` date；`reason` string，默认 ""；`evidence_url` string，默认 ""；`reviewed_by` string，默认 ""；`run_audit_after` boolean，默认 false） | 追加港股上市状态人工复核结论 |
| `GET /api/v1/instruments/hkex/master/review-required` | **查询** `limit` integer，默认 20 | 运行港股主数据只审计流程并返回待复核样本 |
| `GET /api/v1/system/worker-runs` | — | 查看调度 worker 当前任务的 run_id、阶段、进度与耗时 |

### 回测时点数据

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/backtest-data/capabilities` | **查询** `market` string；`start_date` date；`end_date` date；`strict_pit` boolean，默认 true | 查询回测数据目录、路由选择及指定市场和区间的本地就绪状态 |
| `GET /api/v1/corporate-actions/canonical` | **查询** `instrument_id` string；`start_date` date；`end_date` date；`action_type` string；`ready_only` boolean，默认 false；`known_at` string；`limit` integer，默认 100；`offset` integer，默认 0；`cursor` string | 读取标准公司行动，支持知识截止时点及增量游标 |
| `GET /api/v1/indices/{instrument_id}/constituents` | **路径** `instrument_id`（必填） string<br>**查询** `as_of_date`（必填） date；`known_at` string；`strict` boolean，默认 true；`limit` integer，默认 1000；`offset` integer，默认 0 | 按生效日和知识截止时间查询指数成分 |
| `GET /api/v1/instruments/{instrument_id}/market-state` | **路径** `instrument_id`（必填） string<br>**查询** `effective_date`（必填） date；`known_at`（必填） string；`strict` boolean，默认 true | 按生效日和知识截止时间解析证券市场状态 |
| `GET /api/v1/instruments/{instrument_id}/price-limits` | **路径** `instrument_id`（必填） string<br>**查询** `trade_date`（必填） date；`known_at`（必填） string；`strict` boolean，默认 true | 按交易日和知识截止时间解析涨跌停规则 |
| `GET /api/v1/research/company/{instrument_id}/financial-facts/as-of` | **路径** `instrument_id`（必填） string<br>**查询** `known_at`（必填） string；`report_period` date；`fact_name` string；`period_semantic` string；`strict` boolean，默认 true；`availability_policy` string，默认 "strict"；`limit` integer，默认 1000；`offset` integer，默认 0 | 按知识截止时间读取可见的财务事实及修订 |

历史查询应传入带时区的 `known_at`，例如 `2026-02-02T16:00:00+08:00`。指数成分查询默认 `strict=true`，缺少该参数时返回 `status=unavailable`。

指数快照的有效期和证券停牌区间均先取截止时点可见的最新修订，再判断生效日是否落在区间内。起始日计入，截止日不计入。公司行动同样先选每个事件的最新可见修订，再按生效日期、类型和 `ready_only` 筛选。若已撤销回测资格，`ready_only=true` 不会返回曾经合格的旧版。

### 公司行动与复权因子

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/corporate-actions/adjustment-factor-canonical` | **查询** `instrument_id` string；`series_version` string；`start_date` date；`end_date` date；`limit` integer，默认 100；`offset` integer，默认 0 | 按序列版本读取标准复权因子 |
| `GET /api/v1/corporate-actions/adjustment-factor-decisions` | **查询** `series_version` string；`instrument_id` string；`confidence` string；`limit` integer，默认 100；`offset` integer，默认 0 | 查询复权因子选择或回退决策 |
| `GET /api/v1/corporate-actions/adjustment-factor-observations` | **查询** `instrument_id` string；`source` string；`source_profile` string；`start_date` date；`end_date` date；`limit` integer，默认 100；`offset` integer，默认 0 | 分页读取复权因子源观测 |
| `GET /api/v1/corporate-actions/adjustment-factor-quality` | **查询** `series_version` string | 查询标准复权因子质量与覆盖状态 |
| `GET /api/v1/corporate-actions/document-artifacts` | **查询** `announcement_id` string；`content_hash` string；`source_event_key` string；`limit` integer，默认 100；`offset` integer，默认 0 | 查询官方文档存证与页级提取记录 |
| `GET /api/v1/corporate-actions/effective-date-evidence` | **查询** `instrument_id` string；`source_event_key` string；`source_profile` string；`evidence_source` string；`resolution_status` string；`limit` integer，默认 100；`offset` integer，默认 0 | 读取候选和已解析的生效日证据 |
| `GET /api/v1/corporate-actions/llm-analyses` | **查询** `instrument_id` string；`source_event_key` string；`validation_status` string；`limit` integer，默认 100；`offset` integer，默认 0 | 读取公司行动模型分析候选及确定性校验结果 |
| `GET /api/v1/corporate-actions/official-coverage` | **查询** `instrument_id` string；`source_profile` string；`coverage_status` string；`limit` integer，默认 100；`offset` integer，默认 0 | 查询证券级巨潮公司行动历史完整性 |
| `GET /api/v1/corporate-actions/official-observations` | **查询** `instrument_id` string；`source` string，默认 "cninfo"；`source_profile` string；`action_type` string；`quality_status` string；`include_inactive` boolean，默认 false；`start_date` date；`end_date` date；`limit` integer，默认 100；`offset` integer，默认 0 | 分页读取官方公司行动源观测及解析状态 |
| `GET /api/v1/corporate-actions/resolution-review-queue` | **查询** `instrument_id` string；`validation_status` string；`review_tier` string；`failed_gate` string；`gate_signature` string；`source_profile` string；`action_type` string；`event_type` string；`reviewed_state` string；`include_machine_rework` boolean，默认 false；`limit` integer，默认 100；`offset` integer，默认 0 | 查询待审核公司行动及对应的最新证据卡片 |
| `GET /api/v1/corporate-actions/resolution-reviews` | **查询** `source_event_key` string；`decision` string；`limit` integer，默认 100；`offset` integer，默认 0 | 读取公司行动人工审核记录 |
| `POST /api/v1/corporate-actions/resolution-reviews` | **请求体** `application/json`（必填） 必填 `instrument_id`、`source_event_key`、`analysis_id`、`decision`、`reviewer`。按决策可附 `evidence_key`、`notes`、`acknowledge_archived_context` 等。详见 [审核服务](../../corporate_actions/review_service.py) | 按已保存证据审核一条公司行动候选 |
| `POST /api/v1/corporate-actions/resolution-reviews/asymmetric-override` | **请求体** `application/json`（必填） 提交 `instrument_id`、`source_event_key`、`reviewer`、`effective_date`、`date_basis` 及相应官方证据。可按覆盖类型提供 `announcement_id`、`notes`、`factor_effect`、`factor_reference`、`approval_classification`、`operator_attestation`。详见 [覆盖校验](../../corporate_actions/asymmetric_review.py) | 用已保存证据提交巨潮非对称事项人工覆盖 |
| `POST /api/v1/corporate-actions/resolution-reviews/batch` | **请求体** `application/json`（必填） 必填 `items`（1–100 条单项审核对象），可选顶层 `reviewer` 作为默认审核人 | 批量审核 1–100 条快速复核候选并逐条返回结果 |
| `GET /api/v1/corporate-actions/resolution-states` | **查询** `instrument_id` string；`source_event_key` string；`resolution_state` string；`is_terminal` boolean；`factor_blocking` boolean；`next_action` string；`current_only` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 读取巨潮公司行动事件的治理与解析状态 |
| `GET /api/v1/corporate-actions/resolved-terms` | **查询** `instrument_id` string；`source_event_key` string；`active_only` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 读取对运营有效的公司行动已解析条款 |
| `GET /api/v1/corporate-actions/xdxr` | **查询** `instrument_id` string；`start_date` date；`end_date` date；`validation_result` string；`limit` integer，默认 100；`offset` integer，默认 0 | 分页读取通达信除权除息审计事件 |

### 共享年报资产

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `DELETE /api/v1/research/annual-report-asset-requests/{asset_request_id}` | **路径** `asset_request_id`（必填） string | 撤销当前凭据主体的年报资产请求 |
| `GET /api/v1/research/annual-report-asset-requests/{asset_request_id}` | **路径** `asset_request_id`（必填） string | 读取当前凭据主体可见的年报资产请求状态 |
| `GET /api/v1/research/annual-report-assets/readiness` | **查询** `operator` boolean，默认 false | 查询共享年报资产的运行就绪状态 |
| `GET /api/v1/research/annual-report-assets/{asset_id}/content` | **路径** `asset_id`（必填） string | 流式读取已落地的指定年报资产内容 |
| `GET /api/v1/research/company/{instrument_id}/annual-reports` | **路径** `instrument_id`（必填） string<br>**查询** `fiscal_year` integer；`source` string；`source_announcement_id` string；`filing_id` string；`integrity` unchecked、valid、missing、unreadable、not_pdf、size_mismatch、hash_mismatch、quarantined；`acquisition_status` metadata_only、success、failed、adopted、candidate_verified、candidate_rejected、candidate_verification_failed；`effective_state` current、provisional、ambiguous、blocked、withdrawn、superseded、historical；`asset_availability` local_valid、metadata_only、missing、ambiguous、corrupt、superseded、blocked；`availability` local_valid、metadata_only、missing、ambiguous、corrupt、superseded、blocked；`limit` integer，默认 100；`offset` integer，默认 0 | 按证券列出已知年报披露及资产元数据 |
| `GET /api/v1/research/company/{instrument_id}/annual-reports/effective` | **路径** `instrument_id`（必填） string<br>**查询** `fiscal_year` integer；`knowledge_cutoff` string | 按财年查询指定知识截止时点的有效年报 |
| `POST /api/v1/research/company/{instrument_id}/annual-reports/ensure` | **路径** `instrument_id`（必填） string<br>**请求头** `Idempotency-Key`<br>**请求体** `application/json`（必填） `AnnualReportEnsureRequestModel`（`fiscal_year` integer；`source` string；`source_announcement_id` string；`filing_id` string；`attachment_id` string；`expected_content_hash` string；`observation_version` string；`allow_network` boolean，默认 false；`integrity_level` metadata、size、hash，默认 "hash"；`wait_seconds` number；`consumer` null；`knowledge_cutoff` string） | 取得已有共享年报资产或创建受控资产请求，允许时可联网补齐 |

### 公司研究、画像与技术指标

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/company-profiles/review-queue` | **查询** `instrument_id` string；`record_type` string；`limit` integer，默认 200 | 旧画像复核队列兼容入口，返回旧结构及迁移通知 |
| `GET /api/v1/research/company/annual-profile-tasks` | **请求头** `authorization` string | 查看已安装的年报画像任务窗口和运行状态 |
| `POST /api/v1/research/company/annual-profile-tasks` | **请求头** `authorization` string<br>**请求体** `application/json`（必填） `CompanyProfileHttpTaskRequest`（`schema_version` company_profile_http_task_request.v1，默认 "company_profile_http_task_request.v1"；`request_id`（必填） string；`action`（必填） first_read、review_batch、enrich、run；`instrument_ids`（必填） string[]；`targets` EnrichmentTarget[]） | 在已配置并获授权的有限任务窗口中提交一次画像任务，受理返回 202 |
| `GET /api/v1/research/company/annual-profile-tasks/{task_id}` | **路径** `task_id`（必填） string<br>**请求头** `authorization` string | 读取指定画像任务的状态 |
| `GET /api/v1/research/company/annual-profile-tasks/{task_id}/result` | **路径** `task_id`（必填） string<br>**请求头** `authorization` string | 读取指定画像任务已生成的结果 |
| `GET /api/v1/research/company/{instrument_id}/analyst-coverage` | **路径** `instrument_id`（必填） string<br>**查询** `include_details` boolean，默认 true | 获取研究域分析师覆盖与一致预期。 |
| `GET /api/v1/research/company/{instrument_id}/annual-profile/diff` | **路径** `instrument_id`（必填） string<br>**查询** `from_fiscal_year` integer；`to_fiscal_year` integer；`from_work_id` string；`to_work_id` string | 只读查询持久化的跨年或同年修订差异账本 |
| `GET /api/v1/research/company/{instrument_id}/annual-profile/history` | **路径** `instrument_id`（必填） string<br>**查询** `as_of` string | 只读查询已保存的跨财年及同财年修订时间轴 |
| `GET /api/v1/research/company/{instrument_id}/business-profile` | **路径** `instrument_id`（必填） string<br>**查询** `as_of_date` date；`include_candidates` boolean，默认 false | 旧业务画像兼容入口，返回旧结构及迁移通知 |
| `GET /api/v1/research/company/{instrument_id}/business-profile/history` | **路径** `instrument_id`（必填） string<br>**查询** `limit` integer，默认 5000 | 旧业务画像历史兼容入口，返回旧结构及迁移通知 |
| `GET /api/v1/research/company/{instrument_id}/commodity-exposures` | **路径** `instrument_id`（必填） string<br>**查询** `as_of_date` date；`include_candidates` boolean，默认 false | 旧公司商品暴露兼容入口，返回旧结构及迁移通知 |
| `GET /api/v1/research/company/{instrument_id}/events` | **路径** `instrument_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`event_types` string[]；`limit` integer，默认 50；`include_details` boolean，默认 true | 获取研究域事件/情绪列表。 |
| `GET /api/v1/research/company/{instrument_id}/futures-exposure` | **路径** `instrument_id`（必填） string | 查询公司级商品期货暴露映射。 |
| `GET /api/v1/research/company/{instrument_id}/industry` | **路径** `instrument_id`（必填） string<br>**查询** `include_snapshot` boolean，默认 true | 获取研究域行业归属快照。 |
| `GET /api/v1/research/company/{instrument_id}/overview` | **路径** `instrument_id`（必填） string<br>**查询** `include_profile_snapshot` boolean，默认 false；`include_industry_snapshot` boolean，默认 false；`include_financial_snapshot` boolean，默认 false | 获取研究域公司概览。 |
| `GET /api/v1/research/company/{instrument_id}/profile` | **路径** `instrument_id`（必填） string<br>**查询** `include_snapshot` boolean，默认 true；`as_of_date` date | 获取研究域公司档案快照。 |
| `GET /api/v1/research/company/{instrument_id}/research-reports` | **路径** `instrument_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`limit` integer，默认 20；`include_details` boolean，默认 true | 获取研究域研报元数据。 |
| `GET /api/v1/research/company/{instrument_id}/risk` | **路径** `instrument_id`（必填） string<br>**查询** `include_details` boolean，默认 true | 获取研究域风险快照。 |
| `GET /api/v1/research/company/{instrument_id}/technical/indicators` | **路径** `instrument_id`（必填） string<br>**查询** `adjust` string，默认 "qfq"；`start_date` date-time；`end_date` date-time；`limit` integer，默认 120 | 获取研究域技术指标时间序列。 |
| `GET /api/v1/research/technical/readiness` | — | 读取技术指标最新快照缓存 rollout readiness。 |

### 财务时点数据与行业切片

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/financials/pit/changes` | **查询** `cursor` integer；`limit` integer，默认 2000 | 追加型变更流：sequence_id 单调游标，重放幂等。 |
| `GET /api/v1/research/financials/pit/coverage` | **查询** `report_period` string | 覆盖自检：实际/应有（生命周期推导）/缺口 + 质量分布 + 完整期标记。 |
| `GET /api/v1/research/financials/pit/panel` | **查询** `report_period` string；`instrument_id` string；`available_at_lte` string；`limit` integer，默认 2000；`offset` integer，默认 0 | 面板原始行分页访问，供客户端整缓存后离线装配（双源拼接依赖此端点）。 |
| `GET /api/v1/research/industries/as-of` | **查询** `as_of`（必填） string；`taxonomy_system` string；`exchange` string；`limit` integer，默认 2000；`offset` integer，默认 0 | 批量时点行业归属：每票 as_of 当日生效分类；当日无生效分类不返回。 |

### 行业研究

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/industry/component-sets` | **查询** `taxonomy_system` string；`taxonomy_version` string；`industry_code` string；`sw_index_code` string；`max_age_days` integer；`include_symbols` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 读取研究域标准行业成分集缓存。 |
| `GET /api/v1/research/industry/index-analysis` | **查询** `taxonomy_system` string；`taxonomy_version` string；`sw_index_code` string；`index_type` string；`trade_date` date；`start_date` date；`end_date` date；`include_payload` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 读取申万行业指数分析日度数据。 |
| `GET /api/v1/research/industry/index-analysis/{sw_index_code}/latest` | **路径** `sw_index_code`（必填） string<br>**查询** `taxonomy_system` string；`taxonomy_version` string；`include_payload` boolean，默认 true | 读取单个申万指数代码的最新行业指数分析数据。 |
| `GET /api/v1/research/industry/official-mapping-backlog` | **查询** `taxonomy_system` string；`taxonomy_version` string；`source` string；`source_mode` string；`max_age_days` integer；`include_mapping` boolean，默认 true；`override_candidate_ready_only` boolean，默认 false；`limit` integer，默认 100；`offset` integer，默认 0 | 列出 strict Shenwan 未映射 official code backlog。 |
| `GET /api/v1/research/industry/official-mapping-override-candidates` | **查询** `taxonomy_system` string；`taxonomy_version` string；`source` string；`source_mode` string；`max_age_days` integer；`include_mapping` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 导出已达到人工核验阈值的 official-code override 候选集合。 |
| `GET /api/v1/research/industry/official-mapping-override-review` | **查询** `taxonomy_system` string；`taxonomy_version` string；`source` string；`source_mode` string；`max_age_days` integer；`include_mapping` boolean，默认 true；`attention_only` boolean，默认 false；`review_status` string[] | 聚合 official override 的配置、候选与生效状态。 |
| `GET /api/v1/research/industry/official-mappings` | **查询** `taxonomy_system` string；`taxonomy_version` string；`mapping_status` string；`source` string；`source_mode` string；`max_age_days` integer；`include_mapping` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 列出 official Shenwan six-digit code 映射缓存。 |
| `GET /api/v1/research/industry/official-mappings/{official_industry_code}` | **路径** `official_industry_code`（必填） string<br>**查询** `taxonomy_system` string；`taxonomy_version` string；`include_mapping` boolean，默认 true | 读取单条 official Shenwan six-digit code 映射缓存。 |
| `GET /api/v1/research/industry/standard-readiness` | **查询** `taxonomy_system` string；`taxonomy_version` string | 读取 strict Shenwan 标准层与相对估值 rollout readiness。 |
| `GET /api/v1/research/industry/taxonomy` | **查询** `taxonomy_system` string；`taxonomy_version` string；`industry_level` integer；`parent_code` string；`industry_code` string；`sw_index_code` string；`active_only` boolean，默认 true；`limit` integer，默认 100；`offset` integer，默认 0 | 读取研究域标准行业 taxonomy。 |
| `GET /api/v1/research/industry/taxonomy/{industry_code}/index-analysis/latest` | **路径** `industry_code`（必填） string<br>**查询** `taxonomy_system` string；`taxonomy_version` string；`include_payload` boolean，默认 true | 通过 taxonomy 节点显式 index alias 读取最新申万指数分析 benchmark。 |

### 特殊商品与政策

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `POST /api/v1/research/commodities/calendar-governance` | **查询** `scope_id` string；`series_ids` string；`start_date`（必填） string；`end_date`（必填） string；`dry_run` boolean，默认 false；`async_run` boolean，默认 false | 执行特殊商品观测日/发布期治理。 |
| `GET /api/v1/research/commodities/diagnostics` | **查询** `target_currency` string；`max_fx_lag_days` integer | 读取特殊商品本地诊断和可选 FX 依赖状态。 |
| `GET /api/v1/research/commodities/dictionary` | — | 读取特殊商品数据字典和序列元数据。 |
| `GET /api/v1/research/commodities/indicators` | **查询** `category` string；`series_id` string；`start_date` string；`end_date` string | 读取本地产业指标，当前无已治理序列时返回空集合。 |
| `GET /api/v1/research/commodities/observations` | **查询** `series_id`（必填） string；`start_date` string；`end_date` string | 读取特殊商品本地观测值。 |
| `GET /api/v1/research/commodities/policy-candidates` | **查询** `review_status` string | 读取本地政策解析候选，不触发远程发现。 |
| `POST /api/v1/research/commodities/policy-candidates/review` | **查询** `candidate_ref`（必填） string；`decision`（必填） string；`reviewer` string，默认 "api_operator"；`notes` string，默认 ""；`promote` boolean，默认 true | 使用短审核码完成候选审核，可一步批准并正式提升。 |
| `POST /api/v1/research/commodities/policy-candidates/{candidate_id}/review` | **路径** `candidate_id`（必填） string<br>**查询** `decision`（必填） string；`reviewer` string，默认 "api_operator"；`notes` string，默认 "" | 审核政策候选；批准不会绕过正式政策事件 validator。 |
| `POST /api/v1/research/commodities/policy-discovery` | **查询** `adapter_id` string，默认 "ndrc"；`start_date` string；`end_date` string；`dry_run` boolean，默认 true；`async_run` boolean，默认 false | 执行官方政策目录发现，默认 dry-run。 |
| `GET /api/v1/research/commodities/policy-events` | **查询** `commodity_id` string | 读取特殊商品政策/长协事件。 |
| `POST /api/v1/research/commodities/price-sync` | **查询** `scope_id` string；`venues` string；`categories` string；`commodity_ids` string；`series_ids` string；`frequencies` string；`start_date` string；`end_date` string；`dry_run` boolean，默认 false；`async_run` boolean，默认 false | 执行特殊商品价格同步。 |
| `GET /api/v1/research/commodities/series` | **查询** `active_only` boolean，默认 true | 读取特殊商品序列元数据。 |
| `GET /api/v1/research/commodities/series-candidates` | **查询** `rollout_state` string；`category` string | 读取扩品候选及上线状态，不触发远程探测。 |
| `POST /api/v1/research/commodities/series-catalog-sync` | **查询** `dry_run` boolean，默认 true；`async_run` boolean，默认 false | 同步配置化扩品候选目录，默认 dry-run。 |
| `GET /api/v1/research/commodities/source-documents` | **查询** `source_profile` string | 读取本地官方文档证据，不触发远程发现。 |

### 期货研究

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/futures/calendar` | **查询** `exchange` string；`instrument_id` string；`start_date` date；`end_date` date；`trading_only` boolean，默认 false | 查询本地商品期货交易日历。 |
| `GET /api/v1/research/futures/calendar/evidence` | **查询** `exchange` string；`parse_status` string；`review_status` string，默认 "review_required"；`limit` integer，默认 100 | 查询商品期货交易日历公告证据和人工复核项。 |
| `POST /api/v1/research/futures/calendar/official-backfill` | **查询** `scope_id` string；`exchange` string；`categories` string；`instrument_ids` string；`series_ids` string；`series_types` string；`start_date` date；`end_date` date；`dry_run` boolean，默认 false；`max_days` integer；`async_run` boolean，默认 false | 执行官方商品期货交易日历回填，不下载行情价格。 |
| `GET /api/v1/research/futures/contracts` | **查询** `instrument_id` string；`exchange` string；`contract_month` string；`active_only` boolean，默认 true | 查询真实期货合约主数据。 |
| `GET /api/v1/research/futures/contracts/{contract_id}/prices` | **路径** `contract_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`limit` integer | 查询真实期货合约日 K，不替换为连续序列。 |
| `GET /api/v1/research/futures/dictionary` | — | 查询商品期货本地数据字典，不触发远程同步。 |
| `GET /api/v1/research/futures/instruments` | **查询** `active_only` boolean，默认 true | 查询本地商品期货标的和连续序列注册表。 |
| `GET /api/v1/research/futures/instruments/{instrument_id}` | **路径** `instrument_id`（必填） string | 查询单个商品期货根品种的主数据、序列和合约。 |
| `GET /api/v1/research/futures/prices` | **查询** `instrument_id`（必填） string；`series_type` string；`source_profile` string；`start_date` date；`end_date` date；`limit` integer；`include_lineage` boolean，默认 false | 按商品根品种查询默认研究日 K，默认主力连续，不触发远程同步。 |
| `GET /api/v1/research/futures/readiness` | **查询** `scope_id` string；`exchange` string；`categories` string；`instrument_ids` string；`series_ids` string；`series_types` string | 读取商品期货行情数据域 readiness。 |
| `GET /api/v1/research/futures/series` | **查询** `instrument_id` string；`series_type` string；`source_profile` string；`active_only` boolean，默认 true | 查询商品期货研究序列清单。 |
| `GET /api/v1/research/futures/source-manifests` | **查询** `enabled_only` boolean，默认 false | 查询商品期货来源 manifest。 |
| `GET /api/v1/research/futures/spreads` | **查询** `active_only` boolean，默认 true | 查询商品期货价差定义。 |
| `GET /api/v1/research/futures/spreads/{spread_id}/values` | **路径** `spread_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`limit` integer | 查询商品期货价差时序。 |
| `GET /api/v1/research/futures/target-dates` | **查询** `exchange` string；`instrument_id` string；`start_date` date；`end_date` date；`purpose` string，默认 "api"；`dry_run` boolean，默认 true | 解析商品期货 governed target trading dates，不触发 provider 请求。 |
| `GET /api/v1/research/futures/trading-day-governance` | **查询** `exchange` string；`start_date` date；`end_date` date | 查询商品期货交易日治理准备度。 |
| `GET /api/v1/research/futures/{series_id}/cycle-diagnostics` | **路径** `series_id`（必填） string<br>**查询** `as_of_date` date | 查询本地商品期货周期诊断。 |
| `GET /api/v1/research/futures/{series_id}/mapping` | **路径** `series_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`limit` integer | 查询连续期货序列对应真实合约的映射。 |
| `GET /api/v1/research/futures/{series_id}/prices` | **路径** `series_id`（必填） string<br>**查询** `start_date` date；`end_date` date；`limit` integer | 查询本地商品期货价格序列，不触发远程同步。 |

### 外汇研究

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/fx/convert` | **查询** `from_currency`（必填） string；`to_currency`（必填） string；`date` string；`amount` number，默认 1.0；`max_lag_days` integer | 使用本地外汇数据进行币种换算。 |
| `GET /api/v1/research/fx/dictionary` | — | 读取外汇数据字典、来源和派生规则。 |
| `GET /api/v1/research/fx/index-observations` | **查询** `series_id`（必填） string；`start_date` string；`end_date` string；`limit` integer | 读取本地外汇指数观测值。 |
| `GET /api/v1/research/fx/indices` | **查询** `index_id` string | 读取外汇指数元数据。 |
| `GET /api/v1/research/fx/rates` | **查询** `series_id`（必填） string；`start_date` string；`end_date` string；`limit` integer | 读取本地外汇观测值。 |
| `GET /api/v1/research/fx/readiness` | **查询** `as_of_date` string | 读取外汇数据域 readiness。 |
| `GET /api/v1/research/fx/series` | **查询** `active_only` boolean，默认 true | 读取外汇序列元数据。 |

### 研究数据就绪与任务

| 方法与完整路径 | 参数与请求体 | 用途 |
|---|---|---|
| `GET /api/v1/research/metadata/readiness` | — | 读取研究元数据 rollout readiness。 |
| `GET /api/v1/research/tasks/runs/{run_id}` | **路径** `run_id`（必填） string | Query status of a managed research sync run by ``run_id``. |
| `POST /api/v1/research/tasks/runs/{run_id}/cancel` | **路径** `run_id`（必填） string | Request cancellation of a managed research sync run by ``run_id``. |

`/api/v1/research/company/annual-profile-tasks` 及其状态、结果接口使用部署设置的专用 Bearer 凭据。未配置凭据时任务接口返回 `503`，凭据无效返回 `401`。共享年报 `ensure` 请求须在 `fiscal_year` 和 `source` 加精确披露 ID 两种选择方式中选一种。

回测财务事实先以 `known_at` 确定每份披露文件最新可见的解析修订及当时有效的更正关系，再按报告期、事实、上下文、单位、维度和期间语义选取最新可见事实修订。严格模式排除无法裁决的冲突及未知期间语义，分页在修订选择后执行。

## 当前未实现（文档中曾出现）

以下接口在当前代码中不存在，列在这里供迁移旧客户端时核对。
- `GET /api/v1/status`
- `GET /api/v1/quotes/{instrument_id}`
- `GET /api/v1/quotes/batch`
- `GET /api/v1/indicators/{instrument_id}`
## 特殊商品审核与候选验收示例

### 审核特殊商品政策候选

```http
POST /api/v1/research/commodities/policy-candidates/{candidate_id}/review?decision=approved&reviewer=operator&notes=verified
```

推荐使用无需完整主键的短码接口：

```http
POST /api/v1/research/commodities/policy-candidates/review?candidate_ref=93acac0c&decision=approved&reviewer=operator&notes=verified&promote=true
```

`GET /api/v1/research/commodities/policy-candidates` 会返回 `review_code`、文号和标题。批准默认在同一请求中通过统一 validator 幂等提升正式事件；拒绝状态会持久保留，重复发现不再提示。

### 验收特殊商品扩品候选

`POST /api/v1/research/commodities/series-catalog-sync`（详见上文鉴权与 `async_run=true` 托管模式说明）。

候选验收复用生产 provider 和治理 adapter，但不会直接创建正式序列或加入日更。短窗口 write 可一次完成 metadata/short gate；全量 gate 必须以前一次短窗口 write 成功为前置。
