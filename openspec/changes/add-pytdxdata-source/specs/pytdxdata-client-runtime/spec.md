## ADDED Requirements

### Requirement: Managed PytdxDataRuntime lifecycle and controlled pool sharing
`data_sources/pytdxdata_client.py` SHALL provide a `PytdxDataRuntime` class that owns the lifecycle (`start`, `close`, `health_check`, `reconnect`) of a single configured `pytdxdata.TdxData` client instance. `PytdxDataRuntime` SHALL expose a controlled `get_client()` accessor (raising `ConnectionError` if not started) so both `PytdxDataSource` and future domain adapters (such as HK/US quotes, research F10/`gpcw`/industry/board providers, or intraday feeds) can reuse one shared connection pool instead of spawning ad-hoc `TdxData` instances.

#### Scenario: Uninitialized runtime rejects client access cleanly
- **WHEN** `runtime.get_client()` is called before `await runtime.start()` or after `await runtime.close()`
- **THEN** `PytdxDataRuntime` SHALL raise `ConnectionError`

#### Scenario: Reconnect closes previous pool before starting a fresh client
- **WHEN** `await runtime.reconnect()` is invoked on an existing runtime
- **THEN** it SHALL best-effort close the previous `TdxData` instance, start a fresh instance, and return `True` only if the health probe succeeds

### Requirement: Controlled cache and host-probe directory governance
`PytdxDataRuntime` SHALL configure `PYPYTDX_DATA_CACHE_DIR` explicitly from Quote configuration (defaulting to a workspace-managed path such as `data/runtime/pytdxdata`, or `TMPDIR`/test directory during development and tests) and SHALL NOT write probe or decimal caches to an uncontrolled user home directory when configured. Unless `enable_disk_cache` is explicitly set to `true`, `PytdxDataRuntime` SHALL construct `TdxData(cache_dir=None, ...)` so daily market-data ingestion never reads stale SQLite TTL-cached bars.

#### Scenario: Default ingestion mode disables disk data cache while isolating probe cache dir
- **WHEN** `PytdxDataRuntime` is constructed with `cache_dir="/tmp/quote-test-pytdxdata"` and `enable_disk_cache=False`
- **THEN** `PYPYTDX_DATA_CACHE_DIR` SHALL point to the configured directory
- **AND** `TdxData` SHALL be instantiated with `cache_dir=None`

#### Scenario: Explicit disk cache opt-in passes configured cache directory to TdxData
- **WHEN** `PytdxDataRuntime` is constructed with `cache_dir="/path/to/cache"` and `enable_disk_cache=True`
- **THEN** `TdxData` SHALL be instantiated with `cache_dir="/path/to/cache"`

### Requirement: Extensible canonical multi-market symbol translation
`data_sources/pytdxdata_client.py` SHALL provide deterministic symbol translation functions mapping Quote canonical `instrument_id` values to `pytdxdata` string symbols aligned with `pytdxdata.symbols`. The mapping SHALL support A-share suffixes (`.SH` → `sh`, `.SZ` → `sz`, `.BJ` → `bj`) and SHALL define extensible market adapters for future expansion (`.HK` main board → `hk` with 5-digit zero-padding and explicit GEM slot `hk_gem:`, `.US`/`.NASDAQ`/`.NYSE` → `us`, and domestic futures exchange aliases `cffex:`, `shf:`, `dl`, `zz`, `gz`), while enforcing an `allowed_exchanges` guard so Phase 1 callers reject unenabled markets explicitly with `ValueError`.

#### Scenario: A-share canonical IDs translate with exact exchange prefixes
- **WHEN** `to_pytdxdata_symbol` is called with `"600000.SH"`, `"000001.SZ"`, and `"920002.BJ"`
- **THEN** it SHALL return `"sh600000"`, `"sz000001"`, and `"bj920002"`

#### Scenario: Future HKEX symbol rule zero-pads to 5 digits when allowed
- **WHEN** `to_pytdxdata_symbol("0700.HK", allowed_exchanges={"HKEX"})` is called
- **THEN** it SHALL return `"hk00700"`

#### Scenario: Disallowed market is rejected at the Phase 1 boundary
- **WHEN** `to_pytdxdata_symbol("00700.HK", allowed_exchanges={"SSE", "SZSE", "BSE"})` is called
- **THEN** it SHALL raise `ValueError` indicating the exchange is not enabled

### Requirement: Health verification validates real parseable daily bars
`PytdxDataRuntime.health_check` SHALL verify pool health by requesting recent daily bars (`count=2`, `Adjust.NONE`) on liquid A-share probe symbols (`sh600000`, falling back to `sz000001`) and asserting that at least one bar has a valid date (`year > 1990`) and finite OHLC prices. TCP connectivity alone SHALL NOT be treated as healthy.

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
