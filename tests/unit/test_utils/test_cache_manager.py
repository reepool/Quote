"""Offline contracts for the in-memory cache and its public wrappers."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from utils import cache as cache_module
from utils.cache import CacheManager, QuoteCache, SimpleCache


@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(now=100.0)
    monkeypatch.setattr(cache_module, "time", SimpleNamespace(time=lambda: clock.now))
    return clock


@pytest.mark.asyncio
async def test_simple_cache_evicts_least_recently_used_keys(clock):
    cache = SimpleCache(max_size=2)
    await cache.set("first", 1)
    await cache.set("second", 2)
    assert await cache.get("first") == 1

    await cache.set("third", 3)
    assert await cache.get("second") is None
    assert await cache.exists("first")
    assert await cache.exists("third")

    await cache.set("first", 11)
    await cache.set("fourth", 4)
    assert await cache.get("first") == 11
    assert not await cache.exists("third")
    assert (await cache.get_stats())["total_entries"] == 2


@pytest.mark.asyncio
async def test_simple_cache_read_preserves_expiry_and_counts_expired_misses(clock):
    cache = SimpleCache(default_ttl=10)
    assert (await cache.get_stats())["hit_rate"] == 0.0
    await cache.set("short", 123, ttl=5)
    await cache.set("default", None)
    clock.now += 4
    assert await cache.get("short") == 123
    assert await cache.get("default", default="absent") is None
    assert await cache.exists("short")
    assert await cache.get("missing", default="absent") == "absent"

    clock.now += 2
    stats = await cache.get_stats()
    assert stats["active_entries"] == stats["expired_entries"] == 1
    assert await cache.get("short", default="expired") == "expired"
    assert not await cache.exists("short")
    assert (await cache.get_stats())["hit_rate"] == 0.5
    assert await cache.delete("default") is True
    assert await cache.delete("default") is False


@pytest.mark.asyncio
async def test_simple_cache_cleans_expired_before_evicting_live_key(clock):
    cache = SimpleCache(max_size=2, default_ttl=20)
    await cache.set("live", [1])
    await cache.set("expired", [2], ttl=1)
    clock.now += 2
    await cache.set("new", [3])
    assert await cache.get("live") == [1]
    assert await cache.get("new") == [3]
    assert not await cache.exists("expired")
    await cache.clear()
    assert (await cache.get_stats())["total_entries"] == 0


@pytest.mark.asyncio
async def test_quote_cache_queries_distinct_ranges_and_invalidates_instrument_entries(clock):
    cache = QuoteCache()
    start = datetime(2025, 4, 1)
    end = datetime(2025, 4, 2)
    symbol = "000001"
    instrument = "000001.SZ"
    quotes = [{"close": 12.5}]
    await cache.set_daily_quotes(instrument, start, end, quotes)
    await cache.set_latest_quote(instrument, quotes[0], ttl=1)
    await cache.set_instrument_info(symbol=symbol, data={"symbol": symbol})
    await cache.set_instrument_info(instrument_id=instrument, data={"instrument_id": instrument})
    await cache.set_trading_calendar("SZSE", 2025, [start.date()])

    assert await cache.get_daily_quotes(instrument, start, end) == quotes
    assert await cache.get_daily_quotes(instrument, start, start) is None
    assert await cache.get_latest_quote(instrument) == quotes[0]
    assert await cache.get_instrument_info(symbol=symbol) == {"symbol": symbol}
    assert await cache.get_instrument_info(instrument_id=instrument) == {"instrument_id": instrument}
    assert await cache.get_trading_calendar("SZSE", 2025) == [start.date()]
    assert await cache.get_trading_calendar("SSE", 2025) is None

    await cache.invalidate_instrument_cache(symbol=symbol, instrument_id=instrument)
    assert await cache.get_instrument_info(symbol=symbol) is None
    assert await cache.get_instrument_info(instrument_id=instrument) is None
    clock.now += 2
    await cache.clear_expired_data()
    assert await cache.get_latest_quote(instrument) is None
    assert (await cache.get_cache_stats())["active_entries"] == 2


@pytest.mark.asyncio
async def test_cache_manager_disable_clears_both_caches_and_bypasses_decoration():
    manager = CacheManager()
    loader = AsyncMock(side_effect=lambda key: key.upper())

    @manager.cache_decorator("instrument")
    async def load(key):
        return await loader(key)

    assert await load("quote") == await load("quote") == "QUOTE"
    assert loader.await_count == 1
    await manager.quote_cache.set_latest_quote("000001.SZ", {"close": 12.5})
    enabled = await manager.get_overall_stats()
    assert enabled["cache_enabled"] is True
    assert enabled["quote_cache"]["active_entries"] == 1
    assert enabled["general_cache"]["hit_rate"] == 0.5

    await manager.disable_cache()
    disabled = await manager.get_overall_stats()
    assert disabled["cache_enabled"] is False
    assert disabled["quote_cache"]["active_entries"] == 0
    assert disabled["general_cache"]["active_entries"] == 0

    @manager.cache_decorator("disabled")
    async def load_uncached(key):
        return await loader(key)

    assert await load_uncached("quote") == await load_uncached("quote") == "QUOTE"
    assert loader.await_count == 3
    await manager.enable_cache()
    assert (await manager.get_overall_stats())["cache_enabled"] is True
