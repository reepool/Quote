## ADDED Requirements

### Requirement: Managed PytdxDataRuntime lifecycle and controlled pool sharing
`data_sources/pytdxdata_client.py` SHALL provide a `PytdxDataRuntime` class that owns the lifecycle (`start`, `close`, `health_check`, `reconnect`) of a single configured `pytdxdata.TdxData` client instance. `PytdxDataRuntime` SHALL expose a controlled `get_client()` accessor (raising `ConnectionError` if not started) and `PytdxDataSource` SHALL accept an optional injected `runtime` parameter so multiple regional sources or future domain adapters (such as HK/US quotes, research F10/`gpcw`/industry/board providers, or intraday feeds) can share one connection pool instead of spawning duplicate `TdxData` instances.

#### Scenario: Uninitialized runtime rejects client access cleanly
- **WHEN** `runtime.get_client()` is called before `await runtime.start()` or after `await runtime.close()`
- **THEN** `PytdxDataRuntime` SHALL raise `ConnectionError`

#### Scenario: Reconnect closes previous pool before starting a fresh client
- **WHEN** `await runtime.reconnect()` is invoked on an existing runtime
- **THEN** it SHALL best-effort close the previous `TdxData` instance, start a fresh instance, and return `True` only if the health probe succeeds

### Requirement: Controlled cache directory and in-memory daily-bar freshness governance
`PytdxDataRuntime` SHALL configure `PYPYTDX_DATA_CACHE_DIR` explicitly from Quote configuration (defaulting to a workspace-managed path such as `data/runtime/pytdxdata`, or `TMPDIR`/test directory during development and tests) and SHALL NOT write probe or decimal caches to an uncontrolled user home directory when configured. Unless `enable_disk_cache` is explicitly set to `true`, `PytdxDataRuntime` SHALL construct `TdxData(cache_dir=None, ...)` so daily market-data ingestion never reads stale SQLite TTL-cached bars. Because `pytdxdata` still retains an in-memory daily kline cache with TTL until 00:30 next day even when `cache_dir=None`, `PytdxDataRuntime` SHALL expose `invalidate_cache(category, market=None, code=None)` and callers fetching current-day daily bars (`end_date.date() >= shanghai_today`) or latest daily bars SHALL invalidate cached `"kline"` entries beforehand so intraday partial bars never mask post-close closing bars.

#### Scenario: Default ingestion mode disables disk data cache while isolating probe cache dir
- **WHEN** `PytdxDataRuntime` is constructed with `cache_dir="/tmp/quote-test-pytdxdata"` and `enable_disk_cache=False`
- **THEN** `PYPYTDX_DATA_CACHE_DIR` SHALL point to the configured directory
- **AND** `TdxData` SHALL be instantiated with `cache_dir=None`

#### Scenario: Post-close daily fetch invalidates stale in-memory kline cache
- **WHEN** `get_daily_data` or `get_latest_daily_data` is called with `end_date` on or after the current Shanghai date after an earlier intraday fetch cached `"kline"` in memory
- **THEN** the source SHALL call `runtime.invalidate_cache("kline", ...)` before `get_bars` so fresh closing bars are fetched from the server

#### Scenario: Explicit disk cache opt-in passes configured cache directory to TdxData
- **WHEN** `PytdxDataRuntime` is constructed with `cache_dir="/path/to/cache"` and `enable_disk_cache=True`
- **THEN** `TdxData` SHALL be instantiated with `cache_dir="/path/to/cache"`

### Requirement: Extensible canonical multi-market symbol translation
`data_sources/pytdxdata_client.py` SHALL provide deterministic forward symbol translation (`to_pytdxdata_symbol`) mapping Quote canonical `instrument_id` values to `pytdxdata` string symbols aligned with `pytdxdata.symbols` formatting rules (2-letter prefixes without colon, >2-letter prefixes with colon). The mapping SHALL support A-share suffixes (`.SH` → `sh`, `.SZ` → `sz`, `.BJ` → `bj`) and SHALL define extensible market adapters for future expansion (`.HK` main board → `hk` with 5-digit zero-padding and explicit GEM slot `hk_gem:`, `.US`/`.NASDAQ`/`.NYSE` → `us`, and domestic futures exchange aliases `cffex:`, `shf:`, `dl`, `zz`, `gz`), while enforcing an `allowed_exchanges` guard so Phase 1 callers reject unenabled markets explicitly with `ValueError`. Reverse translation (`from_pytdxdata_symbol`) SHALL cover bijective markets (`sh`→`.SH`, `sz`→`.SZ`, `bj`→`.BJ`, `hk`/`hk_gem:`→`.HK`) and SHALL NOT guess between ambiguous multi-exchange suffixes such as `.NASDAQ` vs `.NYSE`.

#### Scenario: A-share canonical IDs translate with exact exchange prefixes
- **WHEN** `to_pytdxdata_symbol` is called with `"600000.SH"`, `"000001.SZ"`, and `"920002.BJ"`
- **THEN** it SHALL return `"sh600000"`, `"sz000001"`, and `"bj920002"`

#### Scenario: Future HKEX symbol rule zero-pads to 5 digits when allowed
- **WHEN** `to_pytdxdata_symbol("0700.HK", allowed_exchanges={"HKEX"})` is called
- **THEN** it SHALL return `"hk00700"`

#### Scenario: Disallowed market is rejected at the Phase 1 boundary
- **WHEN** `to_pytdxdata_symbol("00700.HK", allowed_exchanges={"SSE", "SZSE", "BSE"})` is called
- **THEN** it SHALL raise `ValueError` indicating the exchange is not enabled

### Requirement: Health verification validates real parseable daily bars over live network
`PytdxDataRuntime.health_check` SHALL invalidate cached `"kline"` entries for the probe symbols before probing, then request recent daily bars (`count=2`, `Adjust.NONE`) on liquid A-share probe symbols (`sh600000`, falling back to `sz000001`) and assert that at least one bar has a valid date (`year > 1990`) and finite OHLC prices. TCP connectivity alone or a stale in-memory cache hit SHALL NOT be treated as healthy.

#### Scenario: Subsequent health checks bypass in-memory cache
- **WHEN** `await runtime.health_check()` is called a second time in the same trading day
- **THEN** it SHALL invalidate the probe symbol's `"kline"` cache before calling `get_bars` so a disconnected pool is detected immediately

#### Scenario: Empty or unparseable probe response marks runtime unhealthy
- **WHEN** both `sh600000` and `sz000001` return empty lists or bars with `year=0` / `NaN` prices
- **THEN** `await runtime.health_check()` SHALL return `False`
- **AND** `await runtime.start()` SHALL raise `ConnectionError`

### Requirement: Dependency smoke check and read-only version tracking cover pytdxdata independently
`scripts/dependency_smoke.py` SHALL expose a `pytdxdata` package smoke case (`--package pytdxdata`) that initializes `PytdxDataRuntime` against a temporary cache directory under `data/QuoteBak`, verifies live daily bars and XDXR retrieval, and closes cleanly. Running `--package pytdx` or other packages SHALL remain unaffected. `utils/market_dependency_versions.py` SHALL register `pytdxdata` in `DEFAULT_MARKET_DEPENDENCIES` for read-only PyPI version tracking without adding it to `auto_upgrade_packages` during the observation period.

#### Scenario: Smoke CLI lists and isolates pytdxdata case
- **WHEN** `scripts/dependency_smoke.py --list-cases --package pytdxdata` is executed
- **THEN** it SHALL report the `pytdxdata` smoke case without running other dependency checks

#### Scenario: Dependency version tracker includes pytdxdata
- **WHEN** `utils.market_dependency_versions.DEFAULT_MARKET_DEPENDENCIES` is inspected
- **THEN** it SHALL include an entry for `pytdxdata` matching distribution `"pytdxdata"`
