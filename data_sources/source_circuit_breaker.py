"""Circuit-breaker, stale-source tracking, and diagnostics helpers for DataSourceFactory."""

from __future__ import annotations

import asyncio
import socket
import urllib.error
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence

from utils import ds_logger

from .base_source import BaseDataSource
from .source_registry import is_requests_transport_error


class _SourceCircuitBreakerMixin:
    """Stale/transport circuit breakers, response evaluation, and health tracking."""

    def _daily_route_int(
        self,
        exchange: str,
        instrument_type: str,
        key: str,
        default: int,
    ) -> int:
        """Return a non-negative integer daily-behavior setting."""
        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        raw_value = route_cfg.get(key, default)
        try:
            return max(0, int(raw_value))
        except (TypeError, ValueError):
            return max(0, int(default))

    def _daily_stale_breaker_threshold(self, exchange: str, instrument_type: str) -> int:
        """Return per-run stale-source breaker threshold; 0 disables the breaker."""
        default = 3 if (instrument_type or 'stock').lower() == 'index' else 0
        return self._daily_route_int(
            exchange,
            instrument_type,
            'stale_source_circuit_breaker_threshold',
            default,
        )

    def _daily_transport_error_breaker_threshold(
        self,
        exchange: str,
        instrument_type: str,
    ) -> int:
        """Return per-run source-unavailable breaker threshold; 0 disables it."""
        default = 3 if (instrument_type or 'stock').lower() == 'index' else 0
        return self._daily_route_int(
            exchange,
            instrument_type,
            'transport_error_circuit_breaker_threshold',
            default,
        )

    def _daily_breaker_probe_every(
        self,
        exchange: str,
        instrument_type: str,
        kind: str,
    ) -> int:
        """Return skip-count interval for a half-open probe; 0 disables probing."""
        key = (
            'stale_source_circuit_breaker_probe_every'
            if kind == 'stale'
            else 'transport_error_circuit_breaker_probe_every'
        )
        return self._daily_route_int(exchange, instrument_type, key, 0)

    @staticmethod
    def _is_daily_http_throttle_error(exc: BaseException) -> bool:
        """Return True for HTTP 403/429 anti-crawl failures."""
        status = getattr(exc, 'code', None)
        if status is None:
            status = getattr(exc, 'status', None)
        try:
            status_int = int(status)
        except (TypeError, ValueError):
            status_int = None
        if status_int in (403, 429):
            return True
        text = str(exc).lower()
        return (
            'http error 403' in text
            or 'http error 429' in text
            or ('403' in text and 'forbidden' in text)
            or 'too many requests' in text
            or 'status code: 403' in text
            or 'status_code=403' in text
        )

    @staticmethod
    def _is_daily_source_unavailable_error(exc: BaseException) -> bool:
        """Return True when a source cannot serve quotes due to transport/timeout/5xx outages."""
        visited: set[int] = set()
        queue: List[BaseException] = [exc]
        unavailable_markers = (
            'connection refused',
            'connection reset',
            'timed out',
            'read timeout',
            'connect timeout',
            'handshake operation timed out',
            'remote end closed connection',
            'no address associated with hostname',
            'name or service not known',
            'temporary failure in name resolution',
            'nodename nor servname provided',
            'getaddrinfo failed',
            'bad gateway',
            'service unavailable',
            'gateway timeout',
            'http error 502',
            'http error 503',
            'http error 504',
        )

        while queue:
            current = queue.pop(0)
            obj_id = id(current)
            if obj_id in visited:
                continue
            visited.add(obj_id)

            if isinstance(current, urllib.error.HTTPError):
                if getattr(current, 'code', None) in (502, 503, 504):
                    return True
                continue

            if isinstance(
                current,
                (
                    ConnectionError,
                    TimeoutError,
                    asyncio.TimeoutError,
                    socket.gaierror,
                ),
            ) or is_requests_transport_error(current):
                return True

            if isinstance(current, urllib.error.URLError):
                reason = getattr(current, 'reason', None)
                if isinstance(reason, BaseException):
                    queue.append(reason)
                elif reason is not None:
                    reason_lower = str(reason).lower()
                    if any(marker in reason_lower for marker in unavailable_markers):
                        return True

            status = getattr(current, 'code', None)
            if status is None:
                status = getattr(current, 'status', None)
            try:
                status_int = int(status)
            except (TypeError, ValueError):
                status_int = None
            if status_int in (502, 503, 504):
                return True

            text = str(current)
            lowered = text.lower()
            if '无法连接任何服务器' in text or any(
                marker in lowered for marker in unavailable_markers
            ):
                return True

            cause = getattr(current, '__cause__', None)
            if isinstance(cause, BaseException):
                queue.append(cause)

        return False

    def _daily_stale_breaker_key(
        self,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
    ) -> tuple[str, str, str, date]:
        return (
            exchange.upper(),
            (instrument_type or 'stock').lower(),
            str(source_name),
            expected_date,
        )

    def _record_daily_source_coverage_success(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: Optional[date],
    ) -> None:
        if expected_date is None:
            return
        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        self.daily_stale_source_counts.pop(key, None)
        self.daily_stale_source_breakers.discard(key)
        self.daily_transport_error_counts.pop(key, None)
        self.daily_transport_error_breakers.discard(key)
        self.daily_breaker_skip_counts.pop(key, None)

    def _record_daily_source_stale_result(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
        symbol: str,
        latest_date: date,
    ) -> None:
        threshold = self._daily_stale_breaker_threshold(exchange, instrument_type)
        if threshold <= 0:
            return

        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        count = self.daily_stale_source_counts.get(key, 0) + 1
        self.daily_stale_source_counts[key] = count
        if count >= threshold and key not in self.daily_stale_source_breakers:
            self.daily_stale_source_breakers.add(key)
            ds_logger.warning(
                "[DataSourceFactory] Circuit breaker opened for stale %s daily source %s "
                "on %s/%s expected_trading_day=%s after %s consecutive stale results; "
                "latest=%s last_symbol=%s",
                instrument_type,
                source_name,
                exchange,
                instrument_type,
                expected_date,
                count,
                latest_date,
                symbol,
            )

    def _record_daily_source_transport_error(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        expected_date: date,
        symbol: str,
        error: BaseException,
    ) -> None:
        threshold = self._daily_transport_error_breaker_threshold(exchange, instrument_type)
        if threshold <= 0:
            return

        key = self._daily_stale_breaker_key(exchange, instrument_type, source_name, expected_date)
        count = self.daily_transport_error_counts.get(key, 0) + 1
        self.daily_transport_error_counts[key] = count
        if count >= threshold and key not in self.daily_transport_error_breakers:
            self.daily_transport_error_breakers.add(key)
            ds_logger.warning(
                "[DataSourceFactory] Circuit breaker opened for unavailable %s daily source %s "
                "on %s/%s expected_trading_day=%s after %s consecutive source failures; "
                "last_error=%s last_symbol=%s",
                instrument_type,
                source_name,
                exchange,
                instrument_type,
                expected_date,
                count,
                error,
                symbol,
            )

    async def _maybe_record_daily_transport_error(
        self,
        *,
        exchange: str,
        instrument_type: str,
        source_name: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
        error: BaseException,
    ) -> None:
        if not (
            self._is_daily_http_throttle_error(error)
            or self._is_daily_source_unavailable_error(error)
        ):
            return
        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return
        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["transport_error"] = True
            if self._is_daily_source_unavailable_error(error):
                self.last_daily_data_diagnostic["source_unavailable"] = True
        self._record_daily_source_transport_error(
            exchange=exchange,
            instrument_type=instrument_type,
            source_name=source_name,
            expected_date=expected_date,
            symbol=symbol,
            error=error,
        )

    async def _maybe_record_daily_source_unavailable_from_fetch(
        self,
        *,
        source: Any,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
    ) -> None:
        diagnostic = getattr(source, 'last_fetch_diagnostic', None)
        if not isinstance(diagnostic, dict) or not diagnostic.get('connection_unhealthy'):
            return
        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return
        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["source_unavailable"] = True
        reason = str(diagnostic.get('reason') or 'connection_unhealthy')
        self._record_daily_source_transport_error(
            exchange=exchange,
            instrument_type=instrument_type,
            source_name=getattr(source, 'name', type(source).__name__),
            expected_date=expected_date,
            symbol=symbol,
            error=RuntimeError(reason),
        )

    def _breaker_probe_is_due(self, skip_count: int, probe_every: int) -> bool:
        return probe_every > 0 and skip_count % probe_every == 0

    async def _filter_daily_source_chain_for_stale_breaker(
        self,
        source_chain: List[BaseDataSource],
        *,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        symbol: str,
    ) -> List[BaseDataSource]:
        stale_threshold = self._daily_stale_breaker_threshold(exchange, instrument_type)
        transport_threshold = self._daily_transport_error_breaker_threshold(
            exchange, instrument_type
        )
        if (stale_threshold <= 0 and transport_threshold <= 0) or not source_chain:
            return source_chain

        expected_date = await self._get_expected_daily_coverage_date(exchange, start_date, end_date)
        if expected_date is None:
            return source_chain

        stale_probe_every = self._daily_breaker_probe_every(
            exchange, instrument_type, 'stale'
        )
        transport_probe_every = self._daily_breaker_probe_every(
            exchange, instrument_type, 'transport'
        )
        filtered: List[BaseDataSource] = []
        skipped: List[str] = []
        probed: List[str] = []
        for source in source_chain:
            source_name = getattr(source, 'name', type(source).__name__)
            key = self._daily_stale_breaker_key(
                exchange,
                instrument_type,
                source_name,
                expected_date,
            )
            stale_open = stale_threshold > 0 and key in self.daily_stale_source_breakers
            transport_open = (
                transport_threshold > 0 and key in self.daily_transport_error_breakers
            )
            if not stale_open and not transport_open:
                filtered.append(source)
                continue

            skip_count = self.daily_breaker_skip_counts.get(key, 0) + 1
            self.daily_breaker_skip_counts[key] = skip_count
            due = False
            if stale_open and self._breaker_probe_is_due(skip_count, stale_probe_every):
                due = True
            if transport_open and self._breaker_probe_is_due(
                skip_count, transport_probe_every
            ):
                due = True
            if due:
                filtered.append(source)
                probed.append(source_name)
                continue
            skipped.append(source_name)

        if isinstance(self.last_daily_data_diagnostic, dict):
            self.last_daily_data_diagnostic["skipped_sources"] = skipped
            self.last_daily_data_diagnostic["probed_sources"] = probed

        if skipped:
            ds_logger.info(
                "[DataSourceFactory] Skipping daily source(s) for %s/%s %s expected_trading_day=%s: %s",
                exchange,
                instrument_type,
                symbol,
                expected_date,
                ", ".join(skipped),
            )
        if probed:
            ds_logger.info(
                "[DataSourceFactory] Half-open probe of daily source(s) for %s/%s %s expected_trading_day=%s: %s",
                exchange,
                instrument_type,
                symbol,
                expected_date,
                ", ".join(probed),
            )
        return filtered

    async def _maybe_record_stale_from_calendar_rejected_data(
        self,
        raw_data: List[Dict[str, Any]],
        *,
        exchange: str,
        instrument_type: str,
        start_date: datetime,
        end_date: datetime,
        source_name: str,
        symbol: str,
    ) -> None:
        """Detect stale responses even when calendar gating rejects every raw bar."""
        route_cfg = self._get_daily_route_config(exchange, instrument_type)
        require_end_date_coverage = bool(
            route_cfg.get(
                "require_end_date_coverage",
                (instrument_type or "stock").lower() == "index",
            )
        )
        if not require_end_date_coverage or not end_date or not raw_data:
            return

        expected_date = await self._get_expected_daily_coverage_date(
            exchange, start_date, end_date
        )
        if expected_date is None:
            return

        raw_dates = [
            self._quote_date(
                item.get("time") if item.get("time") is not None else item.get("date")
            )
            for item in raw_data
        ]
        raw_dates = [item for item in raw_dates if item is not None]
        if not raw_dates:
            return

        latest_date = max(raw_dates)
        if latest_date < expected_date:
            ds_logger.warning(
                "[DataSourceFactory] Stale %s data from %s for %s "
                "(all raw bars rejected by calendar gate): latest=%s < expected_trading_day=%s; "
                "trying fallback",
                instrument_type,
                source_name,
                symbol,
                latest_date,
                expected_date,
            )
            self.last_daily_data_diagnostic["stale_source"] = True
            self._record_daily_source_stale_result(
                exchange=exchange,
                instrument_type=instrument_type,
                source_name=source_name,
                expected_date=expected_date,
                symbol=symbol,
                latest_date=latest_date,
            )

    async def _evaluate_daily_source_response(
        self,
        data: List[Dict[str, Any]],
        *,
        source: BaseDataSource,
        exchange: str,
        instrument_id: str,
        symbol: str,
        start_date: datetime,
        end_date: datetime,
        instrument_type: str,
        is_backup: bool,
    ) -> Optional[List[Dict[str, Any]]]:
        """Apply calendar gate, quality checks, coverage checks, and breaker hooks."""
        if not data:
            self.last_daily_data_diagnostic["empty"] = True
            if is_backup:
                ds_logger.warning(
                    f"[DataSourceFactory] Empty data from backup {source.name} for {symbol}"
                )
            else:
                ds_logger.warning(
                    f"[DataSourceFactory] Empty data from {source.name} for {symbol}"
                )
            await self._maybe_record_daily_source_unavailable_from_fetch(
                source=source,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                symbol=symbol,
            )
            return None

        admitted = await self._drop_non_trading_day_daily_quotes(
            data,
            exchange=exchange,
            start_date=start_date,
            end_date=end_date,
            symbol=symbol,
            instrument_type=instrument_type,
        )
        if not admitted:
            await self._maybe_record_stale_from_calendar_rejected_data(
                data,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
            if is_backup:
                ds_logger.warning(
                    f"[DataSourceFactory] Invalid data from backup {source.name}"
                )
            else:
                ds_logger.warning(
                    f"[DataSourceFactory] Validation failed from {source.name} for {symbol}"
                )
            return None

        if (
            self._validate_daily_data(admitted, instrument_id, symbol)
            and await self._validate_daily_date_coverage(
                admitted,
                exchange=exchange,
                instrument_type=instrument_type,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
            and await self._validate_yfinance_tradable_volume(
                admitted,
                exchange=exchange,
                start_date=start_date,
                end_date=end_date,
                source_name=source.name,
                symbol=symbol,
            )
        ):
            if is_backup:
                ds_logger.info(
                    f"[DataSourceFactory] Got data from backup {source.name}: {len(admitted)} quotes"
                )
            else:
                ds_logger.debug(
                    f"[DataSourceFactory] Got data from {source.name}: {len(admitted)} quotes"
                )
            return admitted

        if is_backup:
            ds_logger.warning(
                f"[DataSourceFactory] Invalid data from backup {source.name}"
            )
        else:
            ds_logger.warning(
                f"[DataSourceFactory] Validation failed from {source.name} for {symbol}"
            )
        return None

    @staticmethod
    def _summarize_instrument_source_usage(instruments: List[Dict[str, Any]]) -> Dict[str, int]:
        usage: Dict[str, int] = {}
        for instrument in instruments or []:
            source = str(instrument.get('source') or 'unknown')
            usage[source] = usage.get(source, 0) + 1
        return usage

    def get_last_instrument_list_diagnostics(
        self,
        exchange: str,
        instrument_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return dict(
            self.last_instrument_list_diagnostics.get(
                (str(exchange or '').upper(), tuple(sorted(instrument_types or []))),
                {},
            )
        )

    async def assess_data_quality(self, exchange: str, instrument_id: str,
                                 start_date: date, end_date: date) -> Dict[str, Any]:
        """评估数据质量"""
        return await self.db_ops.assess_data_quality(instrument_id, start_date, end_date)

    async def health_check_all(self) -> Dict[str, bool]:
        """检查所有数据源健康状态"""
        health_status = {}
        get_settings = getattr(self.config, "get_settings", None)
        if callable(get_settings):
            timeout_seconds = get_settings().data_sources.health_check_timeout_sec
        else:
            timeout_seconds = self.config.get_nested(
                'data_sources_config.health_check_timeout_sec', 10
            )

        async def check_source(name: str, source: BaseDataSource) -> tuple[str, bool]:
            try:
                is_healthy = await asyncio.wait_for(
                    source.health_check(), timeout=timeout_seconds
                )
                ds_logger.info(f"[DataSourceFactory] Health check {name}: {'OK' if is_healthy else 'FAILED'}")
                return name, is_healthy
            except asyncio.TimeoutError:
                ds_logger.error(
                    f"[DataSourceFactory] Health check timed out for {name} "
                    f"after {timeout_seconds}s"
                )
                return name, False
            except Exception as e:
                ds_logger.error(f"[DataSourceFactory] Health check failed for {name}: {e}")
                return name, False

        if not self.sources:
            return {}

        tasks = [check_source(name, source) for name, source in self.sources.items()]
        results = await asyncio.gather(*tasks)
        
        for name, is_healthy in results:
            health_status[name] = is_healthy

        return health_status
