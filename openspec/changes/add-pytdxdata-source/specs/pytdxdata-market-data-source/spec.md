## ADDED Requirements

### Requirement: Unadjusted A-share daily bars with exact-share volume semantics
`PytdxDataSource` SHALL provide unadjusted daily OHLCV bars for `SSE`, `SZSE`, and `BSE` stocks by calling `pytdxdata` with `KlinePeriod.DAY` and `Adjust.NONE`. The source SHALL NOT store server-side forward-adjusted or backward-adjusted prices. Because `pytdxdata` daily bars already report `vol` in shares (exact to odd lots across SSE main, STAR, SZSE main, ChiNext, and BSE), the source SHALL map `volume = int(round(float(bar.vol)))` without multiplying by 100. Each normalized quote dict SHALL match Quote's standard 17-field daily schema: `time`, `instrument_id`, `open`, `high`, `low`, `close`, `volume`, `amount` (yuan), `turnover` (`None`), `pre_close`, `change`, `pct_change`, `tradestatus` (`1 if volume > 0 else 0`), `factor` (`1.0`), `adjustment_type` (`"none"`), `source` (`"pytdxdata"`), and `created_at` (Shanghai timestamp via `get_shanghai_time()`).

#### Scenario: Main board, STAR board, and BSE daily bars preserve exact-share volume
- **WHEN** `get_daily_data` receives `pytdxdata` daily bars with `vol=40113772.0` for `600000.SH`, `vol=34668432.0` for `688981.SH`, and `vol=1424316.0` for `920002.BJ`
- **THEN** the returned quote records SHALL have `volume` equal to `40113772`, `34668432`, and `1424316` respectively (never multiplied by 100)
- **AND** every record SHALL carry `factor=1.0`, `adjustment_type="none"`, `turnover=None`, and `source="pytdxdata"`

#### Scenario: Zero-volume suspended bar sets tradestatus to 0
- **WHEN** a returned daily bar has `vol=0.0`
- **THEN** the normalized quote record SHALL have `volume=0` and `tradestatus=0`

#### Scenario: Read-side quality projection recognizes pytdxdata missing turnover
- **WHEN** daily rows with `source="pytdxdata"` and `turnover=None` pass through `research.quote_read_semantics.normalize_quote_quality`
- **THEN** `turnover` SHALL be classified as `source_unavailable` via `MISSING_TURNOVER_SOURCES`, matching `pytdx` and `tencent`

### Requirement: Bounded count-based fetching with holiday-tolerant pre_close derivation
`PytdxDataSource.get_daily_data` SHALL fetch daily bars using `count=` requests rather than `pytdxdata` `start_date`/`end_date` range mode, SHALL discard placeholder bars with invalid dates (`year <= 1990`) or non-finite OHLC prices, SHALL deduplicate by trading date, and SHALL sort ascending. To compute `pre_close`, `change`, and `pct_change` across long market holidays (up to 11 calendar days), the fetch count SHALL include a lookback buffer covering at least 15 calendar days before `start_date`, derive `pre_close` from the immediately preceding valid bar, and filter returned rows strictly to `[start_date, end_date]`. For an instrument's first trading day with no earlier bar, `pre_close` SHALL be `None`.

#### Scenario: Single-day window after a long holiday derives pre_close accurately
- **WHEN** `get_daily_data` is called for a single-day window `[2026-02-24, 2026-02-24]` following an 11-calendar-day holiday gap from `2026-02-13`
- **THEN** the source SHALL request enough bars to include `2026-02-13`
- **AND** the returned list SHALL contain only `2026-02-24` with `pre_close` equal to the `2026-02-13` close and derived `change`/`pct_change`

#### Scenario: Placeholder bar with year=0 is discarded without crashing
- **WHEN** `pytdxdata` returns a bar record containing `year=0` alongside valid daily bars
- **THEN** the source SHALL skip the invalid record and return all valid bars within `[start_date, end_date]`

#### Scenario: IPO first day does not fabricate pre_close
- **WHEN** no valid bar exists before `start_date` in the fetched history
- **THEN** the earliest returned bar SHALL set `pre_close=None`, `change=0.0`, and `pct_change=0.0`

### Requirement: Batch daily retrieval uses pipelining for short windows with per-instrument fault isolation
`PytdxDataSource.get_daily_data_batch` SHALL support batched daily retrieval for multiple instruments. For short windows suitable for single-request pipelining, it SHALL invoke `pytdxdata`'s multi-symbol `get_bars(symbols, ...)` in bounded chunks and group the returned flat `list[SecurityBar]` using an explicit request map (`pytdx_symbol -> instrument_id`) back to each requested `instrument_id`; if a batch call fails or the window requires deep historical fetching, it SHALL fall back to per-instrument retrieval without aborting the remaining instruments.

#### Scenario: Flat multi-symbol bar list is grouped by symbol accurately
- **WHEN** `get_daily_data_batch` receives a flat `list[SecurityBar]` containing interleaved bars with `symbol="sh600000"` and `symbol="sz000001"`
- **THEN** the source SHALL group and derive `pre_close`/`change`/`pct_change` independently per `instrument_id` without mixing closes across symbols

#### Scenario: One failing symbol does not abort the batch
- **WHEN** `get_daily_data_batch` is called with 3 valid instruments and 1 symbol whose conversion or fetch raises a data-level error
- **THEN** the source SHALL still return normalized daily quotes for the 3 valid instruments and log the error for the failing symbol

### Requirement: Latest daily snapshot follows the same unadjusted and share-unit contract
`PytdxDataSource.get_latest_daily_data` SHALL fetch the latest 2 daily bars (`count=2`, `Adjust.NONE`), derive `pre_close`/`change`/`pct_change` from the second-to-last bar when present, and return the newest normalized quote dict, or `{}` when no valid bar is returned.

#### Scenario: Latest daily bar includes derived change fields
- **WHEN** `get_latest_daily_data` receives 2 valid daily bars for `600000.SH`
- **THEN** it SHALL return the newest bar dict with `pre_close` equal to the prior bar's close and `volume` in exact shares

#### Scenario: Unknown or empty symbol returns empty dict
- **WHEN** `get_latest_daily_data` receives an empty bar list or unparseable `instrument_id`
- **THEN** it SHALL return `{}`

### Requirement: XDXR events and audit adjustment factors normalize units to Quote's per-10-shares contract
`PytdxDataSource.get_xdxr_events` SHALL fetch raw corporate action events via `td.get_xdxr(psym)`, retain only `category == 1` events, and normalize unit-scaled fields according to `pytdxdata`'s parser contract: multiply `fenhong`, `songzhuangu`, and `peigu` by `10.0` (per-share to Quote's per-10-shares schema) while keeping `peigujia` (yuan per share) and `suogu` unscaled (`×1.0`), emitting Quote's standard XDXR dict schema (`date`, `category`, `fenhong`, `songzhuangu`, `peigu`, `peigujia`, `suogu`, `instrument_id`). `PytdxDataSource.get_adjustment_factors` SHALL reuse `TdxFactorEngine` with the normalized events and `pre_close_overrides` without duplicating factor formulas and without performing network I/O inside synchronous `TdxFactorEngine` callbacks: any event dates missing from `pre_close_overrides` SHALL be prefetched asynchronously before passing a pure in-memory synchronous adapter to `TdxFactorEngine.compute_factors(...)`. Returned audit factor records SHALL be tagged with `source="pytdxdata_xdxr"` while preserving `TdxFactorEngine`'s existing default `"tdx_xdxr"` for `TdxSource`.

#### Scenario: Per-share dividend, bonus, and rights fields are normalized while peigujia stays unscaled
- **WHEN** `pytdxdata.get_xdxr("sh600519")` returns a `category=1` event on `2026-12-18` with `fenhong=25.6`, `songzhuangu=0.5`, `peigu=0.2`, `peigujia=10.0`, `suogu=0.0` and `pre_close_overrides` provides `1512.0`
- **THEN** `get_xdxr_events("600519.SH")` SHALL emit `fenhong=256.0`, `songzhuangu=5.0`, `peigu=2.0`, `peigujia=10.0`, `suogu=0.0`
- **AND** `get_adjustment_factors` SHALL compute the identical factor as `TdxSource` and tag each returned record with `source="pytdxdata_xdxr"`

#### Scenario: Missing pre_close overrides are prefetched asynchronously without blocking the event loop
- **WHEN** `await source.get_adjustment_factors("600519.SH", "600519", start, end, pre_close_overrides=None)` runs inside an active `asyncio` event loop
- **THEN** the source SHALL prefetch required daily bars asynchronously before invoking synchronous `TdxFactorEngine.compute_factors(...)` with an in-memory adapter
- **AND** SHALL NOT call `asyncio.run()` or perform network I/O inside `TdxFactorEngine`

#### Scenario: Non-dividend XDXR categories are excluded
- **WHEN** `pytdxdata.get_xdxr` returns both `category=1` (除权除息) and `category=5` (股本变化) records
- **THEN** `get_xdxr_events` SHALL return only `category == 1` records

### Requirement: Auxiliary instrument list handles market protocol limits cleanly
`PytdxDataSource.get_instrument_list` SHALL fetch stock codes for `SSE` and `SZSE` via `td.get_universe` filtered by A-share stock prefixes, and SHALL return `[]` immediately for `BSE` without hanging or raising because the TDX security-list protocol does not support market 2.

#### Scenario: BSE instrument list returns empty without error
- **WHEN** `get_instrument_list("BSE")` is called
- **THEN** the source SHALL return `[]` without raising an exception

### Requirement: Failure diagnostics integrate cleanly with DataSourceFactory circuit breakers
`PytdxDataSource` SHALL distinguish transport/pool failures from healthy empty data. Pool initialization failure, connection outage, or transport timeout SHALL raise `ConnectionError` so `DataSourceFactory` triggers its transport circuit breaker and falls back to the next configured source. When a target instrument returns empty bars on a healthy pool (verified via a liquid probe symbol), the source SHALL return `[]` and populate `last_fetch_diagnostic = {'connection_unhealthy': False, 'reason': 'empty_on_healthy_connection'}` without tripping the transport breaker.

#### Scenario: Healthy empty delisted symbol does not trip the circuit breaker
- **WHEN** `get_daily_data` returns `[]` for a delisted stock while the runtime health probe returns valid daily bars
- **THEN** the source SHALL return `[]` with `last_fetch_diagnostic['connection_unhealthy'] is False`

#### Scenario: Runtime outage raises ConnectionError for failover
- **WHEN** `pytdxdata` fails to connect or all pool hosts time out during `initialize` or `get_daily_data`
- **THEN** the source SHALL raise `ConnectionError` so `DataSourceFactory` can skip or fail over to remaining sources

### Requirement: Coexistence configuration defaults to disabled without altering existing pytdx routes
`DataSourceFactory` SHALL support creating `pytdxdata` instances from `data_sources_config.pytdxdata`, and `config/03_data.json` SHALL define `data_sources_config.pytdxdata` with `enabled: false` by default. `DataSourceFactory._find_source_by_base_name(base_name)` SHALL match exact source base names (e.g., via `_source_base_name(source) == base_name` or `name == base_name or name.startswith(f"{base_name}_")`) so registering `pytdxdata_a_stock` NEVER collides with lookups for `"pytdx"`. Existing `pytdx` configuration, `routing.daily`, `routing.instrument_list`, `routing.calendar`, and `routing.factor` SHALL remain unchanged until explicitly enabled by operator configuration.

#### Scenario: Lookup for pytdx never returns pytdxdata_a_stock
- **WHEN** `pytdxdata_a_stock` is registered in `DataSourceFactory.sources` and `pytdx_a_stock` is absent
- **THEN** `factory._find_source_by_base_name("pytdx")` SHALL return `None`
- **AND** `factory._find_source_by_base_name("pytdxdata")` SHALL return `pytdxdata_a_stock`

#### Scenario: Disabled pytdxdata does not disturb existing initialization
- **WHEN** `config/03_data.json` has `data_sources_config.pytdxdata.enabled = false`
- **THEN** `DataSourceFactory.initialize()` SHALL NOT initialize `pytdxdata` and SHALL preserve all existing `pytdx` and backup routes unchanged

#### Scenario: Enabled pytdxdata registers cleanly in DataSourceFactory
- **WHEN** `data_sources_config.pytdxdata.enabled = true` and initialization succeeds
- **THEN** `DataSourceFactory` SHALL register `pytdxdata_a_stock` and resolve it whenever configured in a route
