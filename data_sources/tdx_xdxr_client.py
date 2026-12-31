"""Independent pytdx corporate-action transport for the weekly reference job."""
from __future__ import annotations

import asyncio
import threading
from collections.abc import Mapping
from datetime import datetime
from types import SimpleNamespace

from pytdx.parser.get_xdxr_info import GetXdXrInfo

from .tdx_compat import CompatibleTdxHqAPI as TdxHq_API
from .tdx_factor_engine import TdxFactorEngine
from .tdx_source import _parse_instrument_id, close_tdx_socket

# These HQ endpoints are already in the legacy pool. Qualification below is
# XDXR-only; neither pool changes the other's health or selected hosts.
XDXR_HOSTS = (('101.35.121.35', 7709), ('101.33.225.16', 7709))
EXCHANGE_BY_MARKET = {1: 'SSE', 0: 'SZSE', 2: 'BSE'}


def _load_xdxr_probe_symbols() -> dict[str, str]:
    from utils.config_manager import config_manager

    provider = config_manager.get_settings().data_sources.get_provider('pytdx')
    if provider and provider.xdxr_probe_symbols:
        return {str(k).upper(): str(v) for k, v in provider.xdxr_probe_symbols.items()}
    return {}


PROBE_SYMBOLS: dict[str, str] = _load_xdxr_probe_symbols()


class StrictXdXrInfo(GetXdXrInfo):
    def parseResponse(self, body_buf):
        # pytdx 1.72 treats a short body as [], indistinguishable from no events.
        if len(body_buf) < 11:
            raise ValueError('truncated XDXR header')
        count = int.from_bytes(body_buf[9:11], 'little')
        if len(body_buf) < 11 + 29 * count:
            raise ValueError('truncated XDXR record list')
        return super().parseResponse(body_buf)


class _StrictHqApi(TdxHq_API):
    def get_xdxr_info(self, market, code):
        parser = StrictXdXrInfo(self.client, lock=self.lock)
        parser.setParams(market, code)
        return parser.call_api()


def _disconnect(api):
    try:
        api.disconnect()
    except Exception:
        close_tdx_socket(api)


class TdxXdxrClient:
    """Reuse one serial socket per market, with bounded failover and strict errors."""

    def __init__(self, hosts=XDXR_HOSTS, *, timeout=3.0, api_factory=None):
        self._hosts = tuple(hosts)
        self._timeout = timeout
        self._api_factory = api_factory or (lambda: _StrictHqApi(raise_exception=True, auto_retry=False))
        self._pool = {}
        self._lock = threading.Lock()
        self._closed = False
        self._engine = TdxFactorEngine()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await asyncio.to_thread(self._close)

    def _close(self):
        with self._lock:
            self._closed = True
            for host, api in self._pool.values():
                _disconnect(api)
            self._pool.clear()

    @staticmethod
    def _events(raw, instrument_id):
        if not isinstance(raw, list):
            raise ValueError('invalid XDXR response; expected a list')
        events = []
        for row in raw:
            if not isinstance(row, Mapping) or not isinstance(row.get('category'), int):
                raise ValueError('invalid XDXR record')
            if row['category'] == 1:
                events.append({
                    **{k: row.get(k, 0.0) for k in ('fenhong', 'songzhuangu', 'peigu', 'peigujia', 'suogu')},
                    'date': datetime(row['year'], row['month'], row['day']),
                    'category': 1, 'instrument_id': instrument_id,
                })
        return events

    def _fetch(self, instrument_id, *, require_event=False):
        market, code = _parse_instrument_id(instrument_id)
        probe_map = _load_xdxr_probe_symbols() or PROBE_SYMBOLS
        probe = probe_map[EXCHANGE_BY_MARKET[market]]
        _, probe_code = _parse_instrument_id(probe)
        with self._lock:
            if self._closed:
                raise ConnectionError('XDXR client is closed')
            current = self._pool.pop(market, None)
            hosts = (current[0],) + tuple(h for h in self._hosts if h != current[0]) if current else self._hosts
            errors = []
            for host in hosts:
                api = current[1] if current and host == current[0] else self._api_factory()
                try:
                    if not current or host != current[0]:
                        if not api.connect(*host, time_out=self._timeout):
                            raise ConnectionError('connection refused')
                        # Verify the exact market also when failing over.
                        raw_probe = api.get_xdxr_info(market, probe_code)
                        if not self._events(raw_probe, probe):
                            raise ValueError('known XDXR probe has no events')
                        raw = raw_probe if code == probe_code else api.get_xdxr_info(market, code)
                    else:
                        raw = api.get_xdxr_info(market, code)
                    events = self._events(raw, instrument_id)
                    if require_event and not events:
                        raise ValueError('known XDXR probe has no events')
                except Exception as exc:
                    _disconnect(api)
                    errors.append(f'{host[0]}:{host[1]} {type(exc).__name__}: {exc}')
                    continue
                self._pool[market] = (host, api)
                return raw, events
            raise ConnectionError(f'{EXCHANGE_BY_MARKET[market]} XDXR unavailable: {"; ".join(errors)}')

    async def prepare_exchange(self, exchange):
        probe_map = _load_xdxr_probe_symbols() or PROBE_SYMBOLS
        await asyncio.to_thread(self._fetch, probe_map[exchange], require_event=True)

    async def get_xdxr_events(self, instrument_id):
        _, events = await asyncio.to_thread(self._fetch, instrument_id)
        return events

    async def get_adjustment_factors(self, instrument_id, symbol, start_date, end_date,
                                     pre_close_overrides=None, *, events):
        if not pre_close_overrides:
            return []
        market, code = _parse_instrument_id(instrument_id)
        # Use the same snapshot as raw persistence and never request TDX bars.
        raw = [dict(row, year=row['date'].year, month=row['date'].month, day=row['date'].day)
               for row in events]
        evidence = SimpleNamespace(get_xdxr_info=lambda *_: raw, get_security_bars=lambda *_: [])
        factors = self._engine.compute_factors(evidence, market, code, instrument_id,
                                              start_date, end_date, pre_close_overrides)
        expected = {r['date'].date() for r in events if start_date.date() <= r['date'].date() <= end_date.date()}
        missing = expected - {r['ex_date'].date() for r in factors}
        if missing:
            first_gap = min(missing)
            for row in factors:
                if row['ex_date'].date() > first_gap:
                    row.pop('cumulative_factor')
                    row['preserve_cumulative_factor'] = True
                    row['validation_result'] = 'pending_cumulative_missing_pre_close'
        return factors
