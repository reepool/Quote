from datetime import date, datetime
from types import SimpleNamespace

import pytest


def test_xdxr_parser_distinguishes_truncation_from_valid_empty():
    from data_sources.tdx_xdxr_client import StrictXdXrInfo
    from pytdx.parser.get_xdxr_info import GetXdXrInfo

    assert GetXdXrInfo(None).parseResponse(bytes(10)) == []
    parser = StrictXdXrInfo(None)
    assert parser.parseResponse(bytes(11)) == []
    with pytest.raises(ValueError):
        parser.parseResponse(bytes(10))
    with pytest.raises(ValueError):
        parser.parseResponse(bytes(9) + b'\x01\x00')


@pytest.mark.asyncio
async def test_connect_cleanup_error_does_not_prevent_failover():
    from data_sources.tdx_xdxr_client import TdxXdxrClient
    calls = []
    class Api:
        def connect(self, host, *_a, **_kw):
            self.host = host
            calls.append(host)
            if host == 'first':
                def shutdown(_): raise OSError('not connected')
                self.client = SimpleNamespace(shutdown=shutdown, close=lambda: calls.append('socket closed'))
                raise OSError('connection failed')
            return self
        def disconnect(self):
            if self.host == 'first': raise RuntimeError('disconnect failed')
        def get_xdxr_info(self, *_a):
            return [{'category': 1, 'year': 2026, 'month': 6, 'day': 1}]
    async with TdxXdxrClient(hosts=[('first', 7709), ('second', 7709)], api_factory=Api) as x:
        await x.prepare_exchange('SSE')
    assert calls == ['first', 'socket closed', 'second']


@pytest.mark.asyncio
async def test_factor_gap_never_emits_a_false_cumulative_or_refetches():
    from data_sources.tdx_xdxr_client import TdxXdxrClient
    events = [{'date': datetime(2026, 6, day), 'category': 1, 'fenhong': 10.0} for day in (1, 2)]
    def no_network(): pytest.fail('factor derivation must not refetch XDXR')
    async with TdxXdxrClient(api_factory=no_network) as x:
        rows = await x.get_adjustment_factors('600519.SH', '600519', datetime(2026, 1, 1),
                                              datetime(2026, 12, 31), {date(2026, 6, 2): 10}, events=events)
    assert len(rows) == 1 and rows[0]['factor'] == pytest.approx(10 / 9)
    assert 'cumulative_factor' not in rows[0]
    assert rows[0]['preserve_cumulative_factor'] is True
