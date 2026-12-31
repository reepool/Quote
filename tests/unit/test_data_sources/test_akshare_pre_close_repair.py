"""Offline unit tests for AkShare pre_close derivation and router OHLC coverage check."""

from __future__ import annotations

import math
from datetime import datetime
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from data_sources.akshare_source import AkShareSource
from data_sources.source_factory import DataSourceFactory


def _make_akshare() -> AkShareSource:
    return AkShareSource("akshare_hk_stock")


def _make_factory_for_hkex():
    db_ops = Mock()
    db_ops.get_trading_days = AsyncMock(return_value=[datetime(2026, 12, 31).date()])
    factory = DataSourceFactory(db_ops)
    factory.config = Mock()
    factory.config.get = Mock(return_value={})

    akshare = Mock()
    akshare.name = "akshare_hk_stock"
    akshare.supported_exchanges = ["HKEX"]
    akshare.instrument_types_supported = ["stock"]
    akshare.get_daily_data = AsyncMock(return_value=[])

    yfinance = Mock()
    yfinance.name = "yfinance_hk_stock"
    yfinance.supported_exchanges = ["HKEX"]
    yfinance.instrument_types_supported = ["stock"]
    yfinance.get_daily_data = AsyncMock(return_value=[])

    factory.sources = {
        "akshare_hk_stock": akshare,
        "yfinance_hk_stock": yfinance,
    }
    factory.region_sources = {"hk_stock": [akshare, yfinance]}
    factory.source_instances_by_region = {
        "hk_stock": {"akshare": akshare, "yfinance": yfinance}
    }
    factory.routing = {
        "daily": {"HKEX": {"stock": ["akshare", "yfinance"]}},
        "daily_behavior": {
            "default": {
                "stock": {
                    "skip_backup_on_empty_short_range": False,
                    "require_end_date_coverage": True,
                    "stale_source_circuit_breaker_threshold": 1,
                }
            }
        },
        "instrument_list": {"hk_stock": ["akshare"]},
        "calendar": {"hk_stock": ["akshare"]},
    }
    return factory, akshare, yfinance


@pytest.mark.unit
class TestAkShareEnhanceQuoteData:
    def test_derives_pre_close_and_change_from_change_amount_when_no_prev_close(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 30),
            "instrument_id": "03415.HK",
            "open": 74.12,
            "high": 74.14,
            "low": 73.9,
            "close": 74.0,
            "volume": 12540,
            "amount": 928656.0,
        }
        row = pd.Series({"change_amount": -0.12, "change_pct": -0.16, "turnover_rate": 0.05})

        enhanced = src._enhance_quote_data(quote, row, previous_close=None)

        assert enhanced["pre_close"] == 74.12
        assert enhanced["change"] == -0.12
        assert enhanced["pct_change"] == -0.16
        assert enhanced["turnover"] == 0.05
        assert enhanced["source"] == "akshare"

    def test_uses_previous_close_and_rounds_floating_point_noise(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 31),
            "instrument_id": "00700.HK",
            "open": 10.1,
            "high": 10.3,
            "low": 10.0,
            "close": 10.3,
            "volume": 1000,
            "amount": 10200.0,
        }
        row = pd.Series({"change_amount": 0.99, "change_pct": 1.98})

        enhanced = src._enhance_quote_data(quote, row, previous_close=10.1)

        assert enhanced["pre_close"] == 10.1
        assert enhanced["change"] == 0.2
        assert enhanced["pct_change"] == 1.98

    def test_respects_explicit_change_when_already_provided(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 31),
            "instrument_id": "600000.SH",
            "open": 10.0,
            "high": 10.5,
            "low": 9.9,
            "close": 10.2,
            "change": 0.15,
            "volume": 1000,
            "amount": 10200.0,
        }
        row = pd.Series({"change_amount": 0.2, "change_pct": 1.5})

        enhanced = src._enhance_quote_data(quote, row, previous_close=10.0)
        assert enhanced["pre_close"] == 10.0
        assert enhanced["change"] == 0.15

        enhanced_no_prev = src._enhance_quote_data(quote, row, previous_close=None)
        assert enhanced_no_prev["pre_close"] == 10.0
        assert enhanced_no_prev["change"] == 0.15

    def test_missing_or_invalid_change_amount_falls_back_safely(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 30),
            "instrument_id": "03415.HK",
            "open": 10.0,
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "volume": 0,
            "amount": 0.0,
        }

        for row in (
            pd.Series({}),
            pd.Series({"change_amount": float("nan")}),
            pd.Series({"change_amount": float("inf")}),
            pd.Series({"change_amount": "bad"}),
        ):
            enhanced = src._enhance_quote_data(quote, row, previous_close=0.0)
            assert enhanced["pre_close"] == 0.0
            assert enhanced["change"] == 0.0
            assert enhanced["pct_change"] == 0.0

    def test_negative_derived_pre_close_falls_back_to_zero(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 30),
            "instrument_id": "03415.HK",
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": 1.0,
            "volume": 100,
            "amount": 100.0,
        }
        row = pd.Series({"change_amount": 2.5})

        enhanced = src._enhance_quote_data(quote, row, previous_close=None)

        assert enhanced["pre_close"] == 0.0
        assert enhanced["change"] == 2.5
        assert enhanced["pct_change"] == 0.0

    def test_pct_change_computed_from_derived_pre_close_when_change_pct_missing(self):
        src = _make_akshare()
        quote = {
            "time": datetime(2026, 12, 30),
            "instrument_id": "03415.HK",
            "open": 10.5,
            "high": 10.5,
            "low": 10.5,
            "close": 10.5,
            "volume": 100,
            "amount": 1050.0,
        }
        row = pd.Series({"change_amount": 0.5, "change_pct": float("nan")})

        enhanced = src._enhance_quote_data(quote, row, previous_close=None)

        assert enhanced["pre_close"] == 10.0
        assert enhanced["change"] == 0.5
        assert math.isclose(enhanced["pct_change"], 5.0, abs_tol=1e-9)


@pytest.mark.unit
class TestSourceRouterCoverageOhlcGuard:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "bad_ohlc",
        [
            {"open": 0.0, "high": 10.0, "low": 9.0, "close": 9.5},
            {"open": 10.0, "high": 9.0, "low": 9.5, "close": 9.8},
            {"open": 10.0, "high": 10.2, "low": 9.8, "close": 10.5},
            {"open": 9.5, "high": 10.2, "low": 9.8, "close": 10.0},
            {"open": float("nan"), "high": 10.2, "low": 9.8, "close": 10.0},
        ],
    )
    async def test_invalid_ohlc_on_expected_date_triggers_fallback_without_stale_breaker(
        self, bad_ohlc
    ):
        factory, akshare, yfinance = _make_factory_for_hkex()
        prev_day = datetime(2026, 12, 30)
        target_day = datetime(2026, 12, 31)
        valid_backup = [
            {
                "instrument_id": "03415.HK",
                "time": target_day,
                "open": 74.0,
                "high": 74.2,
                "low": 73.9,
                "close": 74.1,
                "volume": 5000,
            }
        ]
        akshare.get_daily_data.return_value = [
            {
                "instrument_id": "03415.HK",
                "time": prev_day,
                "open": 74.12,
                "high": 74.14,
                "low": 73.9,
                "close": 74.0,
                "volume": 12540,
            },
            {
                "instrument_id": "03415.HK",
                "time": target_day,
                "volume": 100,
                **bad_ohlc,
            },
        ]
        yfinance.get_daily_data.return_value = valid_backup

        result = await factory.get_daily_data(
            "HKEX",
            "03415.HK",
            "03415",
            prev_day,
            target_day,
            instrument_type="stock",
        )

        assert result == valid_backup
        yfinance.get_daily_data.assert_awaited_once()
        assert factory.last_daily_data_diagnostic["stale_source"] is False
        assert factory.daily_stale_source_breakers == set()

    @pytest.mark.asyncio
    async def test_valid_zero_volume_hk_bar_still_passes_coverage(self):
        factory, akshare, yfinance = _make_factory_for_hkex()
        target_day = datetime(2026, 12, 31)
        flat_zero_vol = [
            {
                "instrument_id": "03488.HK",
                "time": target_day,
                "open": 16.8,
                "high": 16.8,
                "low": 16.8,
                "close": 16.8,
                "volume": 0,
            }
        ]
        akshare.get_daily_data.return_value = flat_zero_vol

        result = await factory.get_daily_data(
            "HKEX",
            "03488.HK",
            "03488",
            datetime(2026, 12, 30),
            target_day,
            instrument_type="stock",
        )

        assert result == flat_zero_vol
        yfinance.get_daily_data.assert_not_awaited()
