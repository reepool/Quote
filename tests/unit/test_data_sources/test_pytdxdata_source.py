"""pytdxdata 共享运行时与数据源离线单元测试 (不发起真实网络请求)。"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from data_sources.adjustment_config import AdjustmentConfig
from data_sources.base_source import RateLimitConfig
from data_sources.pytdxdata_client import (
    DEFAULT_CACHE_DIR,
    PytdxDataRuntime,
    convert_bars_to_quotes,
    from_pytdxdata_symbol,
    normalize_xdxr_record,
    to_pytdxdata_symbol,
)
from data_sources.pytdxdata_source import PytdxDataSource
from data_sources.source_factory import DataSourceFactory
from research.quote_read_semantics import normalize_quote_quality
from utils.date_utils import get_shanghai_time
from utils.market_dependency_versions import DEFAULT_MARKET_DEPENDENCIES


@pytest.fixture(autouse=True)
def disable_pytdxdata_background_network(monkeypatch):
    monkeypatch.setenv("PYPYTDX_DATA_DISABLE_PROBE", "1")
    monkeypatch.setenv("PYPYTDX_DATA_DISABLE_DECIMAL_SYNC", "1")


def _bar(
    year: int,
    month: int,
    day: int,
    *,
    open_: float = 10.0,
    high: float = 10.5,
    low: float = 9.8,
    close: float = 10.2,
    vol: float = 40113772.0,
    amount: float = 438503616.0,
    symbol: str = "sh600000",
) -> SimpleNamespace:
    return SimpleNamespace(
        year=year,
        month=month,
        day=day,
        open=open_,
        high=high,
        low=low,
        close=close,
        vol=vol,
        amount=amount,
        symbol=symbol,
    )


class _FakeCache:
    def __init__(self) -> None:
        self.invalidations: list[tuple[str, int | None, str | None]] = []

    async def invalidate(
        self,
        category: str,
        *,
        market: int | None = None,
        code: str | None = None,
    ) -> int:
        self.invalidations.append((category, market, code))
        return 1


class _FakeTdxDataClient:
    def __init__(
        self,
        *,
        bars_by_symbol: dict | None = None,
        xdxr_by_symbol: dict | None = None,
        universe_by_market: dict | None = None,
        bars_error: Exception | None = None,
        fail_on_call_index: int | None = None,
        **init_kwargs,
    ) -> None:
        self.init_kwargs = init_kwargs
        self._cache = _FakeCache()
        self.started = False
        self.closed = False
        self.bars_calls: list[tuple] = []
        self.bars_by_symbol = bars_by_symbol or {}
        self.xdxr_by_symbol = xdxr_by_symbol or {}
        self.universe_by_market = universe_by_market or {}
        self.bars_error = bars_error
        self.fail_on_call_index = fail_on_call_index

    async def start(self) -> None:
        self.started = True

    async def close(self) -> None:
        self.closed = True

    async def get_bars(self, symbols, period, *, count=800, adjust=None, **_kwargs):
        call_idx = len(self.bars_calls)
        self.bars_calls.append((symbols, period, count, adjust))
        if self.bars_error is not None:
            raise self.bars_error
        if self.fail_on_call_index is not None and call_idx >= self.fail_on_call_index:
            raise ConnectionError("simulated pool disconnect")
        if isinstance(symbols, str):
            val = self.bars_by_symbol.get(symbols, [])
            if isinstance(val, Exception):
                raise val
            return list(val)
        flat: list = []
        for sym in symbols:
            val = self.bars_by_symbol.get(sym, [])
            if isinstance(val, Exception):
                raise val
            flat.extend(val)
        return flat

    async def get_xdxr(self, symbol: str):
        val = self.xdxr_by_symbol.get(symbol, [])
        if isinstance(val, Exception):
            raise val
        return list(val)

    async def get_universe(self, market: str):
        return list(self.universe_by_market.get(market, []))


class TestSymbolTranslation:
    def test_a_share_forward_and_bijective_reverse(self):
        assert to_pytdxdata_symbol("600000.SH", allowed_exchanges={"SSE", "SZSE", "BSE"}) == "sh600000"
        assert to_pytdxdata_symbol("000001.SZ", allowed_exchanges={"SSE", "SZSE", "BSE"}) == "sz000001"
        assert to_pytdxdata_symbol("920002.BJ", allowed_exchanges={"SSE", "SZSE", "BSE"}) == "bj920002"

        assert from_pytdxdata_symbol("sh600000") == "600000.SH"
        assert from_pytdxdata_symbol("sz000001") == "000001.SZ"
        assert from_pytdxdata_symbol("bj920002") == "920002.BJ"

    def test_extensible_hk_us_and_futures_prefixes_and_gating(self):
        assert to_pytdxdata_symbol("0700.HK", allowed_exchanges={"HKEX"}) == "hk00700"
        assert to_pytdxdata_symbol("08001.HK", allowed_exchanges={"HKEX"}, hk_gem=True) == "hk_gem:08001"
        assert from_pytdxdata_symbol("hk00700") == "00700.HK"
        assert from_pytdxdata_symbol("hk_gem:08001") == "08001.HK"

        assert to_pytdxdata_symbol("AAPL.US", allowed_exchanges={"US"}) == "usAAPL"
        assert to_pytdxdata_symbol("AAPL.NASDAQ", allowed_exchanges={"NASDAQ"}) == "usAAPL"
        assert to_pytdxdata_symbol("IFL0.CFFEX", allowed_exchanges={"CFFEX"}) == "cffex:IFL0"
        assert to_pytdxdata_symbol("AU0.SHFE", allowed_exchanges={"SHFE"}) == "shf:AU0"
        assert to_pytdxdata_symbol("M2605.DCE", allowed_exchanges={"DCE"}) == "dlM2605"
        assert to_pytdxdata_symbol("AP0.ZCE", allowed_exchanges={"ZCE"}) == "zzAP0"
        assert to_pytdxdata_symbol("SI0.GFEX", allowed_exchanges={"GFEX"}) == "gzSI0"

        with pytest.raises(ValueError, match="交易所未启用"):
            to_pytdxdata_symbol("00700.HK", allowed_exchanges={"SSE", "SZSE", "BSE"})

        # 非双射市场拒绝盲猜反向映射
        with pytest.raises(ValueError):
            from_pytdxdata_symbol("usAAPL")
        with pytest.raises(ValueError):
            from_pytdxdata_symbol("cffex:IFL0")


class TestDailyConversionAndReadSemantics:
    def test_exact_share_volume_and_17_field_contract(self):
        bars = [
            _bar(2026, 12, 24, close=10.80, vol=35000011.0, symbol="sh600000"),
            _bar(2026, 12, 25, open_=10.83, high=11.0, low=10.81, close=10.90, vol=40113772.0, amount=438503616.0),
        ]
        quotes = convert_bars_to_quotes(
            bars,
            "600000.SH",
            datetime(2026, 12, 25),
            datetime(2026, 12, 25),
        )
        assert len(quotes) == 1
        q = quotes[0]
        expected_keys = {
            "time", "instrument_id", "open", "high", "low", "close",
            "volume", "amount", "turnover", "pre_close", "change", "pct_change",
            "tradestatus", "factor", "adjustment_type", "source", "created_at",
        }
        assert set(q.keys()) == expected_keys
        assert q["volume"] == 40113772  # 精确股数 ×1，绝不 ×100
        assert q["pre_close"] == 10.80
        assert q["change"] == 0.1
        assert q["turnover"] is None
        assert q["tradestatus"] == 1
        assert q["factor"] == 1.0
        assert q["adjustment_type"] == "none"
        assert q["source"] == "pytdxdata"

        projected = normalize_quote_quality(q)
        assert projected["turnover"] is None
        assert projected["missing_reason"]["turnover"] == "source_unavailable"

    def test_star_bse_zero_vol_placeholder_holiday_and_ipo(self):
        # 科创板与北交所均保持精确股数 ×1，同时过滤 year=0 与 NaN 脏记录
        bars = [
            _bar(0, 1, 1, close=10.0),
            _bar(2026, 2, 13, close=100.0, vol=34668432.0, symbol="sh688981"),
            _bar(2026, 2, 24, open_=101.0, high=102.0, low=100.0, close=102.0, vol=0.0, symbol="sh688981"),
            _bar(2026, 2, 25, close=float("nan"), symbol="sh688981"),
        ]
        quotes = convert_bars_to_quotes(
            bars,
            "688981.SH",
            datetime(2026, 2, 24),
            datetime(2026, 2, 25),
        )
        assert len(quotes) == 1
        assert quotes[0]["time"] == datetime(2026, 2, 24)
        assert quotes[0]["pre_close"] == 100.0  # 跨 11 天春节长假正确推算
        assert quotes[0]["volume"] == 0
        assert quotes[0]["tradestatus"] == 0

        # IPO 首日无更早 bar -> pre_close=None
        ipo = convert_bars_to_quotes(
            [_bar(2026, 12, 25, close=43.88, vol=1424316.0, symbol="bj920002")],
            "920002.BJ",
            datetime(2026, 12, 25),
            datetime(2026, 12, 25),
        )
        assert len(ipo) == 1
        assert ipo[0]["volume"] == 1424316
        assert ipo[0]["pre_close"] is None
        assert ipo[0]["change"] == 0.0
        assert ipo[0]["pct_change"] == 0.0


class TestRuntimeLifecycleAndCacheGovernance:
    @pytest.mark.asyncio
    async def test_cache_dir_isolation_and_disk_cache_toggle(self, tmp_path):
        created: list[_FakeTdxDataClient] = []

        def factory(**kwargs):
            client = _FakeTdxDataClient(
                bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]},
                **kwargs,
            )
            created.append(client)
            return client

        cache_path = tmp_path / "pytdxdata_cache"
        runtime = PytdxDataRuntime(
            cache_dir=cache_path,
            enable_disk_cache=False,
            client_factory=factory,
        )
        with pytest.raises(ConnectionError):
            runtime.get_client()

        await runtime.start()
        assert os.environ["PYPYTDX_DATA_CACHE_DIR"] == str(cache_path.resolve())
        assert created[0].init_kwargs["cache_dir"] is None  # 默认关闭磁盘缓存

        # 健康检查前已失效探针 kline 缓存
        assert ("kline", 1, "600000") in created[0]._cache.invalidations

        assert await runtime.reconnect() is True
        assert created[0].closed is True
        assert len(created) == 2
        await runtime.close()
        assert created[1].closed is True

        # 显式开启磁盘缓存时透传 cache_dir
        runtime_disk = PytdxDataRuntime(
            cache_dir=cache_path,
            enable_disk_cache=True,
            client_factory=factory,
        )
        await runtime_disk.start()
        assert created[2].init_kwargs["cache_dir"] == str(cache_path.resolve())
        await runtime_disk.close()

    @pytest.mark.asyncio
    async def test_start_raises_connection_error_on_invalid_probe_bars(self, tmp_path):
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(0, 1, 1, close=10.0)],
                "sz000001": [_bar(2026, 12, 25, close=float("nan"), symbol="sz000001")],
            }
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "bad_probe",
            client_factory=lambda **_kw: client,
        )
        with pytest.raises(ConnectionError):
            await runtime.start()
        assert runtime.is_started is False
        assert client.closed is True

    @pytest.mark.asyncio
    async def test_health_check_bypasses_memory_cache_and_detects_outage(self, tmp_path):
        client = _FakeTdxDataClient(
            bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]},
            fail_on_call_index=1,  # 首次 start 探针成功，后续探针失败
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "hc_cache",
            client_factory=lambda **_kw: client,
        )
        await runtime.start()
        assert await runtime.health_check() is False
        # 至少对探针标的做过多次失效
        assert client._cache.invalidations.count(("kline", 1, "600000")) >= 2
        await runtime.close()

    @pytest.mark.asyncio
    async def test_shared_injected_runtime_not_closed_by_source(self, tmp_path):
        client = _FakeTdxDataClient(bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]})
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "shared_cache",
            client_factory=lambda **_kw: client,
        )
        await runtime.start()
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()
        await source.close()
        assert source.is_initialized is False
        assert client.closed is False  # 共享运行时不被单个 source 误关
        await runtime.close()
        assert client.closed is True

    @pytest.mark.asyncio
    async def test_close_resets_initialized_and_empty_cache_dir_falls_back_to_default(self, tmp_path):
        source_empty_cfg = PytdxDataSource(
            "pytdxdata_a_stock",
            RateLimitConfig(),
            config={"cache_dir": ""},
        )
        assert source_empty_cfg.runtime.cache_dir is not None
        assert str(source_empty_cfg.runtime.cache_dir) == DEFAULT_CACHE_DIR

        created: list[_FakeTdxDataClient] = []

        def factory(**kwargs):
            client = _FakeTdxDataClient(
                bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]},
                **kwargs,
            )
            created.append(client)
            return client

        runtime = PytdxDataRuntime(cache_dir=tmp_path / "reinit", client_factory=factory)
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        source._owns_runtime = True
        await source.initialize()
        await source.close()
        assert source.is_initialized is False
        assert runtime.is_started is False

        # 关闭后再次 initialize 应重新启动运行时
        await source.initialize()
        assert source.is_initialized is True
        assert runtime.is_started is True
        assert len(created) == 2
        await source.close()


class TestPytdxDataSourceOperations:
    @pytest.mark.asyncio
    async def test_current_day_fetch_invalidates_kline_cache_and_latest_returns_newest(self, tmp_path):
        today = get_shanghai_time()
        yesterday = today - timedelta(days=1)
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [
                    _bar(yesterday.year, yesterday.month, yesterday.day, close=10.5, vol=100000.0),
                    _bar(today.year, today.month, today.day, close=10.9, vol=200000.0),
                ]
            }
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "cur_cache",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()

        prev_inv = len(client._cache.invalidations)
        rows = await source.get_daily_data("600000.SH", "600000", yesterday, today)
        assert len(client._cache.invalidations) > prev_inv
        assert rows[-1]["close"] == 10.9

        latest = await source.get_latest_daily_data("600000.SH", "600000")
        assert latest["close"] == 10.9
        assert latest["volume"] == 200000
        assert await source.get_latest_daily_data("BAD_ID", "BAD") == {}
        await source.close()

    @pytest.mark.asyncio
    async def test_batch_flat_list_grouping_and_fault_isolation(self, tmp_path):
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [
                    _bar(2026, 12, 24, close=10.0, symbol="sh600000"),
                    _bar(2026, 12, 25, close=11.0, symbol="sh600000"),
                ],
                "sz000001": [
                    _bar(2026, 12, 24, close=20.0, symbol="sz000001"),
                    _bar(2026, 12, 25, close=21.0, symbol="sz000001"),
                ],
            }
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "batch_cache",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()

        quotes = await source.get_daily_data_batch(
            [
                {"instrument_id": "600000.SH", "symbol": "600000"},
                {"instrument_id": "000001.SZ", "symbol": "000001"},
                {"instrument_id": "00700.HK", "symbol": "00700"},  # 未启用市场应隔离跳过
            ],
            datetime(2026, 12, 25),
            datetime(2026, 12, 25),
        )
        by_id = {q["instrument_id"]: q for q in quotes}
        assert set(by_id.keys()) == {"600000.SH", "000001.SZ"}
        assert by_id["600000.SH"]["pre_close"] == 10.0
        assert by_id["000001.SZ"]["pre_close"] == 20.0

        # 动态 supported_exchanges 门控生效
        source.supported_exchanges = ["SSE"]
        sz_rejected = await source.get_daily_data(
            "000001.SZ", "000001", datetime(2026, 12, 25), datetime(2026, 12, 25)
        )
        assert sz_rejected == []
        assert source.last_fetch_diagnostic["reason"] == "unsupported_instrument_id"
        await source.close()

    @pytest.mark.asyncio
    async def test_batch_dead_pool_raises_in_both_pipelined_and_sequential_paths(self, tmp_path):
        # 1) 短期流水线路径遇传输断连且池不健康 -> 直接抛 ConnectionError
        dead_client = _FakeTdxDataClient(
            bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]},
            fail_on_call_index=1,
        )
        runtime_pipe = PytdxDataRuntime(
            cache_dir=tmp_path / "pipe_dead",
            client_factory=lambda **_kw: dead_client,
        )
        source_pipe = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime_pipe)
        await source_pipe.initialize()
        with pytest.raises(ConnectionError):
            await source_pipe.get_daily_data_batch(
                [
                    {"instrument_id": "600000.SH", "symbol": "600000"},
                    {"instrument_id": "000001.SZ", "symbol": "000001"},
                ],
                datetime(2026, 12, 20),
                datetime(2026, 12, 25),
            )
        await source_pipe.close()

        # 2) 长窗口逐只路径 (count > 60) 遇死池 -> 同样快速上抛 ConnectionError，不盲试剩余标的
        dead_seq_client = _FakeTdxDataClient(
            bars_by_symbol={"sh600000": [_bar(2026, 12, 25)]},
            fail_on_call_index=1,
        )
        runtime_seq = PytdxDataRuntime(
            cache_dir=tmp_path / "seq_dead",
            client_factory=lambda **_kw: dead_seq_client,
        )
        source_seq = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime_seq)
        await source_seq.initialize()
        with pytest.raises(ConnectionError):
            await source_seq.get_daily_data_batch(
                [
                    {"instrument_id": "600000.SH", "symbol": "600000"},
                    {"instrument_id": "000001.SZ", "symbol": "000001"},
                    {"instrument_id": "920002.BJ", "symbol": "920002"},
                ],
                datetime(2025, 1, 1),
                datetime(2026, 12, 25),
            )
        await source_seq.close()

        # 3) 池健康时单只数据级异常仍被隔离，其余 2 只正常返回
        healthy_iso_client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25, close=11.0, symbol="sh600000")],
                "sz000001": [_bar(2026, 12, 25, close=21.0, symbol="sz000001")],
                "bj920002": ValueError("corrupted frame for single stock"),
            }
        )
        runtime_iso = PytdxDataRuntime(
            cache_dir=tmp_path / "iso_healthy",
            client_factory=lambda **_kw: healthy_iso_client,
        )
        source_iso = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime_iso)
        await source_iso.initialize()
        iso_rows = await source_iso.get_daily_data_batch(
            [
                {"instrument_id": "600000.SH", "symbol": "600000"},
                {"instrument_id": "000001.SZ", "symbol": "000001"},
                {"instrument_id": "920002.BJ", "symbol": "920002"},
            ],
            datetime(2026, 12, 25),
            datetime(2026, 12, 25),
        )
        assert {row["instrument_id"] for row in iso_rows} == {"600000.SH", "000001.SZ"}
        await source_iso.close()

    @pytest.mark.asyncio
    async def test_xdxr_normalization_and_async_prefetch_factor_engine(self, tmp_path):
        raw_xdxr = [
            SimpleNamespace(
                year=2026, month=12, day=18, category=1,
                fenhong=25.6, songzhuangu=0.5, peigu=0.2, peigujia=10.0, suogu=0.0,
            ),
            SimpleNamespace(
                year=2026, month=12, day=19, category=5,
                fenhong=0.0, songzhuangu=0.0, peigu=0.0, peigujia=0.0, suogu=0.0,
            ),
        ]
        normalized = normalize_xdxr_record(raw_xdxr[0], "600519.SH")
        assert normalized is not None
        assert normalized["fenhong"] == 256.0
        assert normalized["songzhuangu"] == 5.0
        assert normalized["peigu"] == 2.0
        assert normalized["peigujia"] == 10.0
        assert normalized["suogu"] == 0.0
        assert normalize_xdxr_record(raw_xdxr[1], "600519.SH") is None

        # 实测运行事件循环内无 pre_close_overrides 时异步预取日线，不阻塞也不触发 asyncio.run 报错
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25)],
                "sh600519": [
                    _bar(2026, 12, 17, close=1512.0, symbol="sh600519"),
                    _bar(2026, 12, 18, close=1490.0, symbol="sh600519"),
                ],
            },
            xdxr_by_symbol={
                "sh600519": [
                    SimpleNamespace(
                        year=2026, month=12, day=18, category=1,
                        fenhong=25.6, songzhuangu=0.0, peigu=0.0, peigujia=0.0, suogu=0.0,
                    )
                ]
            },
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "xdxr_cache",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()

        factors_prefetched = await source.get_adjustment_factors(
            "600519.SH",
            "600519",
            datetime(2026, 1, 1),
            datetime(2026, 12, 31),
            pre_close_overrides=None,
        )
        assert len(factors_prefetched) == 1
        assert factors_prefetched[0]["pre_close"] == 1512.0
        assert factors_prefetched[0]["factor"] == round(1512.0 / (1512.0 - 25.6), 6)
        assert factors_prefetched[0]["source"] == "pytdxdata_xdxr"

        # 提供 pre_close_overrides 时也能精确计算
        factors_override = await source.get_adjustment_factors(
            "600519.SH",
            "600519",
            datetime(2026, 1, 1),
            datetime(2026, 12, 31),
            pre_close_overrides={date(2026, 12, 18): 1512.0},
        )
        assert factors_override[0]["factor"] == factors_prefetched[0]["factor"]
        await source.close()

    @pytest.mark.asyncio
    async def test_adjustment_factors_prefetch_over_800_bars_preserves_recent_events(self, tmp_path):
        """回归验证: 多年窗口 >800 根预取日线必须倒序翻页，不能丢弃近期除权日。"""
        base_day = datetime(2021, 1, 4)
        many_bars = []
        for idx in range(950):
            dt = base_day + timedelta(days=idx)
            many_bars.append(
                _bar(dt.year, dt.month, dt.day, close=100.0 + idx * 0.1, symbol="sh600519")
            )
        early_ev_dt = base_day + timedelta(days=60)
        recent_ev_dt = base_day + timedelta(days=920)
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25)],
                "sh600519": many_bars,
            },
            xdxr_by_symbol={
                "sh600519": [
                    SimpleNamespace(
                        year=early_ev_dt.year, month=early_ev_dt.month, day=early_ev_dt.day,
                        category=1, fenhong=1.0, songzhuangu=0.0, peigu=0.0, peigujia=0.0, suogu=0.0,
                    ),
                    SimpleNamespace(
                        year=recent_ev_dt.year, month=recent_ev_dt.month, day=recent_ev_dt.day,
                        category=1, fenhong=2.0, songzhuangu=0.0, peigu=0.0, peigujia=0.0, suogu=0.0,
                    ),
                ]
            },
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "long_xdxr_cache",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()

        factors = await source.get_adjustment_factors(
            "600519.SH",
            "600519",
            base_day,
            base_day + timedelta(days=950),
            pre_close_overrides=None,
        )
        assert [row["ex_date"].date() for row in factors] == [
            early_ev_dt.date(),
            recent_ev_dt.date(),
        ]
        assert all(row["source"] == "pytdxdata_xdxr" for row in factors)
        await source.close()

    @pytest.mark.asyncio
    async def test_adjustment_factors_survives_long_suspension_before_ex_date(self, tmp_path):
        """除权日前停牌 >35 天时，左边界不截断，仍能取到停牌前收盘价且不覆盖日线诊断。"""
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25)],
                "sh600519": [
                    _bar(2026, 9, 1, close=1500.0, symbol="sh600519"),  # 停牌前 60 天
                    _bar(2026, 11, 10, close=1480.0, symbol="sh600519"),
                ],
            },
            xdxr_by_symbol={
                "sh600519": [
                    SimpleNamespace(
                        year=2026, month=11, day=10, category=1,
                        fenhong=20.0, songzhuangu=0.0, peigu=0.0, peigujia=0.0, suogu=0.0,
                    )
                ]
            },
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "susp_xdxr",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()
        source.last_fetch_diagnostic = {"connection_unhealthy": False, "reason": "sentinel"}

        factors = await source.get_adjustment_factors(
            "600519.SH",
            "600519",
            datetime(2026, 1, 1),
            datetime(2026, 12, 31),
            pre_close_overrides={date(2026, 11, 10): float("nan")},  # NaN 不应算有效覆盖
        )
        assert len(factors) == 1
        assert factors[0]["pre_close"] == 1500.0
        assert factors[0]["factor"] == round(1500.0 / (1500.0 - 20.0), 6)
        assert source.last_fetch_diagnostic == {"connection_unhealthy": False, "reason": "sentinel"}
        await source.close()

    @pytest.mark.asyncio
    async def test_healthy_empty_vs_transport_error_and_bse_list(self, tmp_path):
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25)],
                "sh600001": [],  # 退市空数据
                "sh600002": TimeoutError("socket timed out"),
                "sh600003": [_bar(0, 1, 1, close=10.0, symbol="sh600003")] * 60,
            },
            universe_by_market={
                "sh": [
                    SimpleNamespace(code="600000", name="浦发银行"),
                    SimpleNamespace(code="000001", name="上证指数"),  # 非股票前缀应滤掉
                ]
            },
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "diag_cache",
            client_factory=lambda **_kw: client,
        )
        source = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await source.initialize()

        empty_rows = await source.get_daily_data(
            "600001.SH", "600001", datetime(2026, 12, 1), datetime(2026, 12, 25)
        )
        assert empty_rows == []
        assert source.last_fetch_diagnostic["connection_unhealthy"] is False
        assert source.last_fetch_diagnostic["reason"] == "empty_on_healthy_connection"

        # 全 year=0 占位数据不无限扩容，且在池健康时记录不可解析诊断
        calls_before = len(client.bars_calls)
        placeholder_rows = await source.get_daily_data(
            "600003.SH", "600003", datetime(2026, 12, 1), datetime(2026, 12, 25)
        )
        assert placeholder_rows == []
        assert source.last_fetch_diagnostic["connection_unhealthy"] is False
        assert source.last_fetch_diagnostic["reason"] == "unparseable_on_healthy_connection"
        # 仅一次拉取 + 一次健康探针，未循环扩容至 12000
        assert len(client.bars_calls) - calls_before == 2

        with pytest.raises(ConnectionError):
            await source.get_daily_data(
                "600002.SH", "600002", datetime(2026, 12, 1), datetime(2026, 12, 25)
            )
        assert source.last_fetch_diagnostic["connection_unhealthy"] is True

        assert await source.get_instrument_list("BSE") == []
        assert await source.get_instrument_list("SSE", instrument_types=["index"]) == []
        sse_list = await source.get_instrument_list("SSE")
        assert [row["instrument_id"] for row in sse_list] == ["600000.SH"]
        await source.close()


class TestFactoryAndConfigWiring:
    def test_find_source_by_base_name_prevents_pytdx_prefix_collision(self):
        factory = DataSourceFactory(Mock())
        dummy_pytdxdata = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig())
        factory.sources["pytdxdata_a_stock"] = dummy_pytdxdata

        assert factory._find_source_by_base_name("pytdx") is None
        assert factory._find_source_by_base_name("pytdxdata") is dummy_pytdxdata

    @pytest.mark.asyncio
    async def test_factory_disabled_and_enabled_registration(self, monkeypatch, tmp_path):
        async def fake_init(self):
            self.is_initialized = True

        monkeypatch.setattr(PytdxDataSource, "_initialize_impl", fake_init)

        # 1) enabled=False 不注册
        cfg_off = {
            "data_sources": {"a_stock": {"enabled": True}},
            "data_sources_config": {
                "pytdxdata": {
                    "enabled": False,
                    "exchanges_supported": ["a_stock"],
                    "cache_dir": str(tmp_path / "off"),
                },
            },
            "routing": {},
        }
        factory_off = DataSourceFactory(Mock())
        factory_off.config = SimpleNamespace(get=lambda k, d=None: cfg_off.get(k, d))
        await factory_off.initialize()
        assert "pytdxdata_a_stock" not in factory_off.sources

        # 2) enabled=True 注册为 pytdxdata_a_stock
        cfg_on = {
            "data_sources": {"a_stock": {"enabled": True}},
            "data_sources_config": {
                "pytdxdata": {
                    "enabled": True,
                    "exchanges_supported": ["a_stock"],
                    "cache_dir": str(tmp_path / "on"),
                },
            },
            "routing": {},
        }
        factory_on = DataSourceFactory(Mock())
        factory_on.config = SimpleNamespace(get=lambda k, d=None: cfg_on.get(k, d))
        await factory_on.initialize()
        assert "pytdxdata_a_stock" in factory_on.sources
        assert factory_on._find_source_by_base_name("pytdx") is None
        assert factory_on._find_source_by_base_name("pytdxdata") is factory_on.sources["pytdxdata_a_stock"]

    @pytest.mark.asyncio
    async def test_factory_daily_failover_and_healthy_empty_breaker_contract(self, tmp_path):
        client = _FakeTdxDataClient(
            bars_by_symbol={
                "sh600000": [_bar(2026, 12, 25)],
                "sh600001": [],  # 退市空返回（池健康）
                "sh600002": TimeoutError("socket timed out"),  # 传输失败 -> ConnectionError -> 切换备源
            }
        )
        runtime = PytdxDataRuntime(
            cache_dir=tmp_path / "factory_failover",
            client_factory=lambda **_kw: client,
        )
        pytdxdata_src = PytdxDataSource("pytdxdata_a_stock", RateLimitConfig(), runtime=runtime)
        await pytdxdata_src.initialize()

        backup_quote = {
            "time": datetime(2026, 12, 25),
            "instrument_id": "600002.SH",
            "open": 10.0,
            "high": 10.5,
            "low": 9.8,
            "close": 10.2,
            "volume": 100000,
            "amount": 1000000.0,
            "source": "tencent",
        }

        class _FakeBackup:
            name = "tencent_a_stock"
            supported_exchanges = ["SSE", "SZSE", "BSE"]

            async def get_daily_data(self, instrument_id, symbol, start_date, end_date, *_a, **_kw):
                return [backup_quote] if instrument_id == "600002.SH" else []

        class _FakeDb:
            async def get_trading_days(self, exchange, start_date, end_date, is_trading_day=True):
                return [date(2026, 12, 25)]

        factory = DataSourceFactory(_FakeDb())
        factory.routing = {
            "daily": {"SSE": {"stock": ["pytdxdata", "tencent"]}},
            "daily_behavior": {
                "default": {
                    "stock": {
                        "require_end_date_coverage": True,
                        "transport_error_circuit_breaker_threshold": 1,
                    }
                }
            },
        }
        backup = _FakeBackup()
        factory.sources = {"pytdxdata_a_stock": pytdxdata_src, "tencent_a_stock": backup}
        factory.source_instances_by_region = {
            "a_stock": {"pytdxdata": pytdxdata_src, "tencent": backup}
        }

        # 1) 健康空返回不应触发传输熔断器
        empty_res = await factory.get_daily_data(
            "SSE", "600001.SH", "600001", datetime(2026, 12, 25), datetime(2026, 12, 25)
        )
        assert empty_res == []
        assert factory.daily_transport_error_breakers == set()

        # 2) 传输超时抛 ConnectionError -> 自动切至备源并打开传输熔断器
        failover_res = await factory.get_daily_data(
            "SSE", "600002.SH", "600002", datetime(2026, 12, 25), datetime(2026, 12, 25)
        )
        assert len(failover_res) == 1
        assert failover_res[0]["source"] == "tencent"
        assert factory.last_daily_data_diagnostic["transport_error"] is True
        assert ("SSE", "stock", "pytdxdata_a_stock", date(2026, 12, 25)) in factory.daily_transport_error_breakers
        await pytdxdata_src.close()

    def test_adjustment_config_and_dependency_registration(self):
        adj = AdjustmentConfig.get_adjustment_config("pytdxdata")
        assert adj.get("type") == "none"

        names = {item["name"]: item["distribution"] for item in DEFAULT_MARKET_DEPENDENCIES}
        assert names.get("pytdxdata") == "pytdxdata"

        import scripts.dependency_smoke as smoke
        assert "pytdxdata" in smoke.CASES
        assert smoke.main(["--list-cases", "--package", "pytdxdata"]) == 0

        with open("config/03_data.json", encoding="utf-8") as fh:
            cfg = json.load(fh)
        pytdxdata_cfg = cfg["data_sources_config"]["pytdxdata"]
        assert pytdxdata_cfg["enabled"] is True
        assert pytdxdata_cfg["cache_dir"] == "data/runtime/pytdxdata"
        assert pytdxdata_cfg["enable_disk_cache"] is False

        daily = cfg["routing"]["daily"]
        assert daily["SSE"]["stock"] == ["pytdx", "pytdxdata", "tencent", "baostock", "akshare"]
        assert daily["SZSE"]["stock"] == ["pytdx", "pytdxdata", "tencent", "baostock", "akshare"]
        assert daily["BSE"]["stock"] == ["pytdx", "pytdxdata", "tencent", "akshare"]
        for section in ("instrument_list", "calendar", "factor"):
            assert "pytdxdata" not in json.dumps(cfg["routing"].get(section, {}))
        assert "pytdxdata" not in json.dumps(daily["SSE"]["index"])
        assert "pytdxdata" not in json.dumps(daily["SZSE"]["index"])
        assert "pytdxdata" not in json.dumps(daily["BSE"]["index"])
        assert "pytdxdata" not in json.dumps(daily["HKEX"])
