## Why

A 股日更在官方指数源短暂 403 或只返回 T-1 时，会把整批请求继续打向已经失败的源，或把后续品种永远跳过官方源。2026-08-27 日更因此把 4 只仍可从官方源取得 T-day 的指数计为 `empty_unresolved`，而报告里的 `integrity_stats.samples` 一直为空，Telegram 看不到失败代码。

## What Changes

- 对日线路由增加 **HTTP 403/429 源级熔断**：同一进程、同一交易所、同一品种类型、同一数据源、同一目标交易日连续限流失败达到阈值后，后续品种直接走 fallback，**不在日更主循环里 sleep 退避**。
- 为已有 **stale 熔断**和新增 **403 熔断**增加 **半开探测**：每隔 N 个被跳过的品种试一次官方源；若已覆盖目标交易日则关闭熔断，后续恢复官方主源。
- 在日更 `integrity_stats.samples` 写入有界失败样例，并在 Telegram 每日更新报告中展示未覆盖计数和样例代码。
- 不改变权威写入链、不新增平行日更循环、不接入会拉长日更的请求级 pacing sleep。

## Capabilities

### New Capabilities

- `a-share-daily-source-failover`: 定义 A 股日更官方源 403 熔断、stale/403 半开探测，以及完整性失败样例的报告合同。

### Modified Capabilities

- `data-source-routing`: 日线路由在源级熔断打开后应跳过该源，并按配置做半开探测，而不是无限重试或永久跳过。
- `scheduler`: 每日更新报告在存在未覆盖/失败时必须展示完整性计数和代表性 samples。

## Impact

- 代码：`data_sources/source_factory.py`、`data_manager.py`、`utils/report/engine.py`、`config/03_data.json`、`config/09_report.json`、`docs/configuration/config_file.md`。
- 测试：SourceFactory 路由熔断、DataManager 完整性 samples、Telegram 日更报告渲染。
- 不改变 scheduler job id、存储格式、公开 API，也不把 CNInfo 的 `AdaptiveSourceThrottle` sleep 套到 CSIndex/CNIndex 日更路径。
