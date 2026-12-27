## 1. Pre-Implementation Verification & Dependency Setup

- [ ] 1.1 Verify `pytdxdata 1.0.1` XDXR field units (`fenhong`, `songzhuangu`, `peigu`, `peigujia`, `suogu`) against live `pytdx` on real A-share samples covering cash dividend, bonus/transfer shares, rights issue, and reverse split, and record exact scaling rules for `normalize_xdxr_record()`.
- [ ] 1.2 Pin `pytdxdata==1.0.1` in `requirements.txt` (without optional `pandas`/`polars`/`uvloop` extras) and confirm installation in Quote's Python 3.11 environment using `scripts/quote_dev_env.sh`.

## 2. Shared Runtime & Protocol Normalization Boundary (`data_sources/pytdxdata_client.py`)

- [ ] 2.1 Implement canonical multi-market symbol translation (`to_pytdxdata_symbol` / `from_pytdxdata_symbol`) supporting `SSE` (`.SH` → `sh`), `SZSE` (`.SZ` → `sz`), `BSE` (`.BJ` → `bj`), and extensible `HKEX` (`.HK` → 5-digit `hk`) / US / futures slots gated by `allowed_exchanges`.
- [ ] 2.2 Implement `PytdxDataRuntime` managing a single `pytdxdata.TdxData` lifecycle (`start`, `close`, `health_check`, `reconnect`, `get_client`), explicit `PYPYTDX_DATA_CACHE_DIR` isolation, and `enable_disk_cache=False` default (`cache_dir=None`).
- [ ] 2.3 Implement protocol-level sanitization helpers: valid daily bar filtering (`year > 1990`, finite OHLC), exact-share `vol` conversion (`×1`, never `×100`), `pre_close`/`change`/`pct_change` derivation with holiday-tolerant lookback, and `normalize_xdxr_record()` (converting per-share fields to Quote's per-10-shares schema).

## 3. Quote Market Data Source Implementation (`data_sources/pytdxdata_source.py`)

- [ ] 3.1 Implement `PytdxDataSource(BaseDataSource)` delegating pool lifecycle to `PytdxDataRuntime`, exposing `supported_exchanges = ['SSE', 'SZSE', 'BSE']`, `health_check`, `_reconnect`, `close`, and `last_fetch_diagnostic`.
- [ ] 3.2 Implement `get_daily_data` and `get_latest_daily_data` using `KlinePeriod.DAY`, `Adjust.NONE`, and `count=` bounded fetching with ≥15 calendar-day lookback, date deduplication/sorting, `turnover=None`, `tradestatus`, and transport-error (`ConnectionError`) vs healthy-empty classification.
- [ ] 3.3 Implement `get_daily_data_batch` using multi-symbol `get_bars(symbols, ...)` pipelining for short windows with automatic fallback to per-instrument retrieval and fault isolation.
- [ ] 3.4 Implement `get_xdxr_events` (`category == 1` normalized to per-10-shares) and `get_adjustment_factors` reusing `TdxFactorEngine` via a thin adapter (prioritizing `pre_close_overrides`, never duplicating factor formulas).
- [ ] 3.5 Implement auxiliary `get_instrument_list` (`SSE`/`SZSE` via `get_universe` filtered by stock prefixes; immediate `[]` for `BSE`).

## 4. Factory, Configuration, Read Semantics & Smoke Wiring

- [ ] 4.1 Wire `pytdxdata` creation in `data_sources/source_factory.py` (`_create_source_instance`) and export `pytdxdata_client` / `pytdxdata_source` in `data_sources/__init__.py`.
- [ ] 4.2 Register `DataSourceAdjustment.PYTDXDATA` in `data_sources/adjustment_config.py` and add `"pytdxdata"` to `MISSING_TURNOVER_SOURCES` in `research/quote_read_semantics.py`.
- [ ] 4.3 Add `data_sources_config.pytdxdata` in `config/03_data.json` with `enabled: false` and `cache_dir: "data/runtime/pytdxdata"` (leaving `pytdx` and all existing routes untouched), and document the section in `docs/configuration/config_file.md`.
- [ ] 4.4 Add `--package pytdxdata` live smoke case to `scripts/dependency_smoke.py` using `data/QuoteBak/dependency-smoke/pytdxdata` as cache dir.

## 5. Offline Unit Tests, Live Reconciliation & Verification

- [ ] 5.1 Add offline unit tests in `tests/unit/test_data_sources/test_pytdxdata_source.py` covering symbol translation & market gating, exact-share `vol×1`, `year=0` placeholder filtering, holiday `pre_close` lookback & IPO `pre_close=None`, batch fault isolation, XDXR unit normalization & `TdxFactorEngine` factor parity, cache directory governance, healthy-empty vs `ConnectionError` diagnostics, and `DataSourceFactory` disabled/enabled registration.
- [ ] 5.2 Run offline pytest suite (`test_pytdxdata_source.py`, `test_tdx_source.py`, `test_source_factory.py`, `test_source_factory_routing.py`) and `flake8` under `scripts/quote_dev_env.sh`.
- [ ] 5.3 Run live reconciliation in the authorized network environment: `scripts/dependency_smoke.py --package pytdxdata`, plus 20-stock cross-check (SSE main/STAR, SZSE main/ChiNext, BSE `920xxx`) comparing daily OHLCV/amount against `pytdx`/`tencent`/`baostock` and XDXR/factors against `pytdx` (factor relative error `< 1e-4`), then clean up any temporary `QuoteBak` artifacts.
