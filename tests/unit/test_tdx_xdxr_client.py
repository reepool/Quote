from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


def _event():
    return {'category': 1, 'year': 2026, 'month': 6, 'day': 1,
            'fenhong': 2.0, 'songzhuangu': 0, 'peigu': 0, 'peigujia': 0}


@pytest.mark.asyncio
async def test_reads_xdxr_and_derives_only_from_local_close():
    from data_sources.tdx_xdxr_client import TdxXdxrClient

    class Api:
        def connect(self, *_args, **_kw): return self
        def disconnect(self): pass
        def get_xdxr_info(self, market, code):
            assert (market, code) == (1, '600519')
            return [_event()]
        def get_security_bars(self, *_args): pytest.fail('must not query daily bars')

    async with TdxXdxrClient(hosts=[('a', 7709)], api_factory=Api) as client:
        await client.prepare_exchange('SSE')
        rows = await client.get_xdxr_events('600519.SH')
        assert rows[0]['date'] == datetime(2026, 6, 1)
        args = ('600519.SH', '600519', datetime(2026, 1, 1), datetime(2026, 12, 31))
        assert await client.get_adjustment_factors(*args, events=rows) == []
        factors = await client.get_adjustment_factors(*args, pre_close_overrides={date(2026, 6, 1): 10}, events=rows)
        assert factors[0]['pre_close'] == 10
        assert factors[0]['factor'] > 1


@pytest.mark.asyncio
async def test_failed_request_is_not_empty_and_failover_is_checked():
    from data_sources.tdx_xdxr_client import TdxXdxrClient

    closed = []
    class Api:
        def connect(self, host, *_args, **_kw): self.host = host; return self
        def disconnect(self): closed.append(self.host)
        def get_xdxr_info(self, market, code):
            if code == '600519': return [_event()]
            if code == '600001' or self.host == 'a': return None
            return []

    async with TdxXdxrClient(hosts=[('a', 7709), ('b', 7709)], api_factory=Api) as client:
        await client.prepare_exchange('SSE')
        assert await client.get_xdxr_events('600002.SH') == []
        with pytest.raises(ConnectionError):
            await client.get_xdxr_events('600001.SH')
    assert set(closed) == {'a', 'b'}


@pytest.mark.asyncio
async def test_weekly_manager_continues_other_markets_after_probe_failure():
    from data_manager import DataManager

    async def prepare(exchange):
        if exchange == 'BSE': raise ConnectionError('BSE XDXR not confirmed')

    calls = []
    async def events(iid):
        calls.append(iid)
        if iid == '600002.SH': raise ConnectionError('transport failure')
        return []

    symbols = [{'instrument_id': f'{code}.SH', 'symbol': code} for code in ('600001', '600002')]
    write = AsyncMock()
    manager = SimpleNamespace(db_ops=SimpleNamespace(
        get_repair_universe_instruments=AsyncMock(return_value=symbols),
        upsert_corporate_action_instrument_status=write),
        filter_repair_universe=AsyncMock(return_value=(symbols, {})),
        _date_from_any=lambda x: x)
    client = SimpleNamespace(prepare_exchange=prepare, get_xdxr_events=events)
    r = await DataManager.backfill_tdx_xdxr_history(manager, exchanges=['BSE','SSE'], xdxr_client=client, derive_factors=False)
    assert r['status'] == 'partial' and r['totals']['processed_instruments'] == 1
    assert 'BSE XDXR not confirmed' in r['by_exchange']['BSE']['error']
    assert calls == ['600001.SH','600002.SH']
    assert [c.args[0]['instrument_id'] for c in write.await_args_list] == ['600001.SH']
    assert write.await_args.args[0]['coverage_status'] == 'complete_no_events'


def test_strict_hq_api_inherits_compatible_handshake():
    from data_sources.tdx_compat import CompatibleTdxHqAPI
    from data_sources.tdx_xdxr_client import _StrictHqApi

    assert issubclass(_StrictHqApi, CompatibleTdxHqAPI)

