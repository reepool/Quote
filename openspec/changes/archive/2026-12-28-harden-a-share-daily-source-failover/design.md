## Context

A 股日更权威链仍是 `scheduler.tasks.daily_data_update` → `DataManager.update_daily_data` → `DataSourceFactory.get_daily_data` → `DatabaseOperations.save_daily_quotes`。指数路由为 `SSE index = csindex -> baostock -> akshare`、`SZSE index = cnindex -> baostock -> akshare`。

现有 `stale_source_circuit_breaker_threshold` 会在连续 T-1 后整源跳过，但没有半开探测，也没有 HTTP 403/429 熔断。CSIndex 403 时每个 symbol 仍会先打官方源；CNIndex 被 earlier stale 熔断后，后续品种（如 `399691`）即使官方源已有 T-day 也不会再试。`integrity_stats.samples` 已预留但未写入，Telegram 看不到失败代码。

## Goals / Non-Goals

**Goals:**

- 对指数日更的 HTTP 403/429 做源级熔断，后续品种直接 fallback。
- 为 stale 熔断和 403 熔断增加按跳过次数的半开探测；探测成功则关闭熔断。
- 把 `empty_unresolved` 的有界 samples 写入报告并展示到 Telegram。
- 保持 fallback 成功仍算该品种更新成功。

**Non-Goals:**

- 不把 `utils/adaptive_throttle.py` 的 sleep/cooldown 接到 CSIndex/CNIndex 日更路径。
- 不在日更主循环里对每个 403 做退避等待。
- 不改 job 调度、存储 schema、公开 API，也不新建平行日更循环。
- 不把空结果当成 403 证据。

## Decisions

### 1. Reuse the existing per-run source breaker, do not sleep in the daily loop

403/429 熔断复用 stale 熔断的 key：`(exchange, instrument_type, source_name, expected_trading_day)`。达到阈值后跳过该源并走后续 fallback。这会减少坏夜的无效 HTTP，而不是拉长日更。

备选：把 CSIndex 接入 `AdaptiveSourceThrottle`。否决，因为 5–120 秒 cooldown 会显著拖慢 6000+ 品种日更。

### 2. Half-open by skipped-symbol count, not wall-clock sleep

配置 `stale_source_circuit_breaker_probe_every` 和 `transport_error_circuit_breaker_probe_every`。熔断打开后每跳过 N 个品种允许一次官方源探测。探测拿到目标交易日覆盖则关闭熔断并清计数；仍 stale 或仍 403 则保持熔断。`probe_every=0` 表示不探测，行为与当前 stale 熔断相同。

备选：按墙钟每 2 分钟探测。否定，因为日更是串行循环，墙钟 sleep 会拖慢任务；按品种计数不引入等待。

### 3. Count 403/429 since last coverage success

HTTP 403/429 增加 transport 计数；该源成功覆盖目标交易日后清零。空结果和 stale 不清零 403 计数，以免 403 与 empty 交错时永远达不到阈值。只把 403/429 当限流信号，不把超时、解析失败或空 payload 当熔断证据。

### 4. Keep samples local to the existing integrity_stats payload

`empty_unresolved` 时写入最多 10 条 sample：`instrument_id`、`symbol`、`exchange`、`category`、以及诊断里的 `skipped_sources`。Telegram 增加与行情追补同风格的有界摘要，仅在存在未覆盖/样例时渲染。

## Risks / Trade-offs

- 半开探测会多打少量官方源请求。阈值 10–20 时，坏夜仍远少于当前“每只都打”或“熔断后永远不打”。
- 探测恰好命中仍 403 的窗口会再失败一次。这是可接受的单次探测成本。
- 股票路由默认关闭 403 熔断和半开，避免误伤 pytdx/BaoStock 股票主链。
- 报告 samples 有界，不能列出全部失败代码；完整列表仍在 `task.log`。

## Migration Plan

1. 扩展 SourceFactory 熔断状态、403 判定和半开过滤。
2. 在 DataManager 日更写入 `integrity_stats.samples`。
3. 在报告引擎和 Telegram 模板中渲染完整性摘要。
4. 更新 `config/03_data.json` 与配置文档。
5. 运行定向单元测试。

回滚只需还原代码和配置，无 schema 迁移。

## Open Questions

- 指数 stale 探测间隔默认 20、403 探测间隔默认 10，可按生产 403 密度再调，不作为本 change 阻塞项。
