"""Core OfficialFuturesMarketDataProvider aggregator."""

from __future__ import annotations

import asyncio
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

import requests

from research.futures_market_data import (
    FuturesBar,
    FuturesContinuousMapping,
    FuturesContract,
    FuturesContractBar,
    FuturesSeries,
    infer_contract_month,
    make_futures_contract_id,
)
from research.providers.official_futures_pkg.common import (
    OFFICIAL_FUTURES_PARSER_VERSION,
    OfficialFuturesContractBar,
    OfficialFuturesDailyProbeResult,
    OfficialFuturesSourceUnavailable,
    _bar_quality_flag,
    _compact_date,
    _contract_variety,
    _date_key,
    _hash_payload,
    _is_official_closed_response,
    _official_daily_url,
    _sanitize_official_futures_error_text,
    _select_main_contract,
    _series_exchange,
    _series_variety,
    _source_interface_for_exchange,
    _today_key,
    classify_official_futures_failure,
    logger,
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.dce_browser import DceOfficialBrowserClient
from research.providers.official_futures_pkg.exchange_czce import OfficialFuturesCzceMixin
from research.providers.official_futures_pkg.exchange_dce import OfficialFuturesDceMixin
from research.providers.official_futures_pkg.exchange_generic_specs import (
    OfficialFuturesGenericSpecsMixin,
)
from research.providers.official_futures_pkg.exchange_gfex import OfficialFuturesGfexMixin
from research.providers.official_futures_pkg.exchange_shfe_ine import OfficialFuturesShfeIneMixin
from research.providers.official_futures_pkg.html_helpers import (
    _handle_safeline_js_challenge,
    _looks_like_waf_challenge,
)
from utils.config_manager import ResearchConfig
from utils.http_transport import HttpTlsConfig, create_requests_session, request_get, request_post


class OfficialFuturesMarketDataProvider(
    OfficialFuturesShfeIneMixin,
    OfficialFuturesDceMixin,
    OfficialFuturesCzceMixin,
    OfficialFuturesGfexMixin,
    OfficialFuturesGenericSpecsMixin,
):
    """Fetch and normalize first-hand domestic futures exchange daily bars."""

    source_name = "exchange_official"
    parser_version = OFFICIAL_FUTURES_PARSER_VERSION
    supported_exchanges = {"SHFE", "INE", "DCE", "CZCE", "GFEX"}

    DEFAULT_HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0 Safari/537.36"
        )
    }
    GFEX_AJAX_HEADERS = {
        **DEFAULT_HEADERS,
        "Referer": "http://www.gfex.com.cn/gfex/rihq/hqsj_tjsj.shtml",
        "Origin": "http://www.gfex.com.cn",
        "X-Requested-With": "XMLHttpRequest",
    }
    GFEX_PRODUCT_PAGE_HEADERS = {
        **DEFAULT_HEADERS,
        "Referer": "http://www.gfex.com.cn/gfex/sspz/redirect_firstChannel.shtml",
    }
    GFEX_LISTED_PRODUCTS_PAGE = "http://www.gfex.com.cn/gfex/sspzb/sspz.shtml"
    DCE_LISTED_PRODUCTS_PAGE = "http://www.dce.com.cn/"
    GENERIC_LISTED_PRODUCTS_PAGES = {
        "SHFE": "https://www.shfe.com.cn/products/futures/",
        "INE": "https://www.ine.cn/products/",
        "CZCE": "https://www.czce.com.cn/cn/jysj/pz/H770302index_1.htm",
    }

    def __init__(self, research_config: ResearchConfig):
        self.research_config = research_config
        self.module_cfg = research_config.modules.get("commodity_market_data", {})
        self.source_cfg = self.module_cfg.get("sources", {}).get("exchange_official", {})
        self.timeout_seconds = float(self.source_cfg.get("timeout_seconds", 20))
        self.retry_attempts = max(1, int(self.source_cfg.get("retry_attempts", 2)))
        self.retry_backoff_seconds = max(0.0, float(self.source_cfg.get("retry_backoff_seconds", 0.5)))
        self.request_interval_seconds = max(0.0, float(self.source_cfg.get("request_interval_seconds", 0.0)))
        interval_by_exchange = self.source_cfg.get("request_interval_seconds_by_exchange", {})
        self.request_interval_seconds_by_exchange = {
            str(exchange).upper(): max(0.0, float(value))
            for exchange, value in interval_by_exchange.items()
            if str(exchange).strip()
        } if isinstance(interval_by_exchange, Mapping) else {}
        challenge_retry_attempts = self.source_cfg.get("challenge_retry_attempts_by_exchange", {})
        self.challenge_retry_attempts_by_exchange = {
            str(exchange).upper(): max(0, int(value))
            for exchange, value in challenge_retry_attempts.items()
            if str(exchange).strip()
        } if isinstance(challenge_retry_attempts, Mapping) else {}
        challenge_backoff = self.source_cfg.get("challenge_backoff_seconds_by_exchange", {})
        self.challenge_backoff_seconds_by_exchange = {
            str(exchange).upper(): max(0.0, float(value))
            for exchange, value in challenge_backoff.items()
            if str(exchange).strip()
        } if isinstance(challenge_backoff, Mapping) else {}
        rate_limit_retry_attempts = self.source_cfg.get("rate_limit_retry_attempts_by_exchange", {})
        self.rate_limit_retry_attempts_by_exchange = {
            str(exchange).upper(): max(0, int(value))
            for exchange, value in rate_limit_retry_attempts.items()
            if str(exchange).strip()
        } if isinstance(rate_limit_retry_attempts, Mapping) else {}
        rate_limit_backoff = self.source_cfg.get("rate_limit_backoff_seconds_by_exchange", {})
        self.rate_limit_backoff_seconds_by_exchange = {
            str(exchange).upper(): max(0.0, float(value))
            for exchange, value in rate_limit_backoff.items()
            if str(exchange).strip()
        } if isinstance(rate_limit_backoff, Mapping) else {}
        batch_pause_every = self.source_cfg.get("batch_pause_every_requests_by_exchange", {})
        self.batch_pause_every_requests_by_exchange = {
            str(exchange).upper(): max(0, int(value))
            for exchange, value in batch_pause_every.items()
            if str(exchange).strip()
        } if isinstance(batch_pause_every, Mapping) else {}
        batch_pause_seconds = self.source_cfg.get("batch_pause_seconds_by_exchange", {})
        self.batch_pause_seconds_by_exchange = {
            str(exchange).upper(): max(0.0, float(value))
            for exchange, value in batch_pause_seconds.items()
            if str(exchange).strip()
        } if isinstance(batch_pause_seconds, Mapping) else {}
        self.dce_browser_cfg = self.source_cfg.get("dce_browser", {}) if isinstance(self.source_cfg.get("dce_browser", {}), dict) else {}
        self.dce_browser_enabled = bool(self.dce_browser_cfg.get("enabled", True))
        self.enabled_exchanges = {
            str(item).upper()
            for item in self.source_cfg.get("enabled_exchanges", sorted(self.supported_exchanges))
        }
        self.tls_config = HttpTlsConfig(source_name=self.source_name)
        self._last_request_started_at = 0.0
        self._request_counts_by_exchange: Dict[str, int] = {}
        self._metrics: Dict[str, Dict[str, float]] = {}
        self._dce_day_quotes_payload_cache: Dict[str, Any] = {}
        self._dce_browser_client: Optional[DceOfficialBrowserClient] = None
        self._product_page_browser_client: Optional[DceOfficialBrowserClient] = None
        self._dce_executor: Optional[ThreadPoolExecutor] = None
        self._root_symbol_exchange_map: Optional[Dict[str, str]] = None

    def supports_series(self, series: FuturesSeries) -> bool:
        exchange = _series_exchange(series)
        return exchange in self.supported_exchanges and exchange in self.enabled_exchanges

    async def fetch_daily_bars(
        self,
        series: FuturesSeries,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
    ) -> List[FuturesBar]:
        return await asyncio.to_thread(
            self._fetch_daily_bars_sync,
            series,
            start_date,
            end_date,
            mode,
        )

    async def fetch_daily_artifacts(
        self,
        series: FuturesSeries,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: str = "direct",
    ) -> Dict[str, List[Any]]:
        return await asyncio.to_thread(
            self._fetch_daily_artifacts_sync,
            series,
            start_date,
            end_date,
            mode,
        )

    async def fetch_exchange_contract_bars(
        self,
        exchange: str,
        trade_date: str,
        *,
        mode: str = "direct",
    ) -> List[OfficialFuturesContractBar]:
        """Fetch parsed official contract rows once for an exchange/date."""
        if str(exchange or "").upper() == "DCE" and self.dce_browser_enabled:
            loop = asyncio.get_running_loop()
            executor = self._get_dce_executor()
            return await loop.run_in_executor(
                executor,
                lambda: self._fetch_exchange_contract_bars_sync(exchange, trade_date, mode),
            )
        return await asyncio.to_thread(
            self._fetch_exchange_contract_bars_sync,
            exchange,
            trade_date,
            mode,
        )

    def fetch_exchange_contract_bars_sync(
        self,
        exchange: str,
        trade_date: str,
        *,
        mode: str = "direct",
    ) -> List[OfficialFuturesContractBar]:
        """Synchronous variant for CLI diagnostics and backfill preflight."""
        if str(exchange or "").upper() == "DCE" and self.dce_browser_enabled:
            future = self._get_dce_executor().submit(
                self._fetch_exchange_contract_bars_sync,
                exchange,
                trade_date,
                mode,
            )
            return future.result()
        return self._fetch_exchange_contract_bars_sync(exchange, trade_date, mode)

    def build_series_artifacts_from_contract_rows(
        self,
        series: FuturesSeries,
        rows: Sequence[OfficialFuturesContractBar],
        *,
        mode: str = "direct",
    ) -> Dict[str, List[Any]]:
        """Build storage artifacts for one series from pre-fetched exchange rows."""
        if mode != "direct":
            raise OfficialFuturesSourceUnavailable(f"official futures source supports direct mode only: {mode}")
        exchange = _series_exchange(series)
        if not self.supports_series(series):
            raise OfficialFuturesSourceUnavailable(f"official futures source unsupported or disabled for {exchange}")
        variety = _series_variety(series)
        series_rows = [
            row for row in rows
            if row.exchange.upper() == exchange and row.variety.upper() == variety.upper()
        ]
        return self._build_storage_artifacts(series, series_rows, mode=mode)

    def _fetch_exchange_contract_bars_sync(
        self,
        exchange: str,
        trade_date: str,
        mode: str,
    ) -> List[OfficialFuturesContractBar]:
        if mode != "direct":
            raise OfficialFuturesSourceUnavailable(f"official futures source supports direct mode only: {mode}")
        exchange_key = str(exchange or "").upper()
        if exchange_key not in self.supported_exchanges or exchange_key not in self.enabled_exchanges:
            raise OfficialFuturesSourceUnavailable(f"official futures source unsupported or disabled for {exchange_key}")
        session = create_requests_session(tls_config=self.tls_config, headers=self.DEFAULT_HEADERS)
        return self._fetch_exchange_contract_bars(session, exchange_key, _date_key(trade_date))

    def _fetch_daily_bars_sync(
        self,
        series: FuturesSeries,
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
    ) -> List[FuturesBar]:
        if mode != "direct":
            raise OfficialFuturesSourceUnavailable(f"official futures source supports direct mode only: {mode}")
        exchange = _series_exchange(series)
        if not self.supports_series(series):
            raise OfficialFuturesSourceUnavailable(f"official futures source unsupported or disabled for {exchange}")
        variety = _series_variety(series)
        start = _date_key(start_date or end_date or _today_key())
        end = _date_key(end_date or start_date or start)
        if start > end:
            raise ValueError("start_date must be earlier than or equal to end_date")
        rows: List[OfficialFuturesContractBar] = []
        session = create_requests_session(tls_config=self.tls_config, headers=self.DEFAULT_HEADERS)
        current = date.fromisoformat(start)
        end_date_obj = date.fromisoformat(end)
        while current <= end_date_obj:
            day_key = current.isoformat()
            rows.extend(self._fetch_exchange_contract_bars(session, exchange, day_key, variety=variety))
            current += timedelta(days=1)
        bars = self._build_storage_artifacts(series, rows, mode=mode)["series_bars"]
        if not bars:
            raise OfficialFuturesSourceUnavailable(
                f"official futures source returned no usable bars for {series.series_id} {start}-{end}"
            )
        return bars

    def _fetch_daily_artifacts_sync(
        self,
        series: FuturesSeries,
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
    ) -> Dict[str, List[Any]]:
        if mode != "direct":
            raise OfficialFuturesSourceUnavailable(f"official futures source supports direct mode only: {mode}")
        exchange = _series_exchange(series)
        if not self.supports_series(series):
            raise OfficialFuturesSourceUnavailable(f"official futures source unsupported or disabled for {exchange}")
        variety = _series_variety(series)
        start = _date_key(start_date or end_date or _today_key())
        end = _date_key(end_date or start_date or start)
        if start > end:
            raise ValueError("start_date must be earlier than or equal to end_date")
        rows: List[OfficialFuturesContractBar] = []
        session = create_requests_session(tls_config=self.tls_config, headers=self.DEFAULT_HEADERS)
        current = date.fromisoformat(start)
        end_date_obj = date.fromisoformat(end)
        while current <= end_date_obj:
            day_key = current.isoformat()
            rows.extend(self._fetch_exchange_contract_bars(session, exchange, day_key, variety=variety))
            current += timedelta(days=1)
        artifacts = self._build_storage_artifacts(series, rows, mode=mode)
        if not artifacts["series_bars"]:
            raise OfficialFuturesSourceUnavailable(
                f"official futures source returned no usable bars for {series.series_id} {start}-{end}"
            )
        return artifacts

    def _fetch_exchange_contract_bars(
        self,
        session: requests.Session,
        exchange: str,
        trade_date: str,
        *,
        variety: Optional[str] = None,
    ) -> List[OfficialFuturesContractBar]:
        payload = self._request_exchange_payload(session, exchange, trade_date)
        if exchange == "SHFE":
            rows = self._parse_shfe_payload(payload, trade_date=trade_date, exchange="SHFE")
        elif exchange == "INE":
            rows = self._parse_shfe_payload(payload, trade_date=trade_date, exchange="INE")
        elif exchange == "DCE":
            rows = self._parse_dce_payload(payload, trade_date=trade_date)
        elif exchange == "CZCE":
            rows = self._parse_czce_text(str(payload), trade_date=trade_date)
        elif exchange == "GFEX":
            rows = self._parse_gfex_payload(payload, trade_date=trade_date)
        else:
            raise OfficialFuturesSourceUnavailable(f"unsupported official exchange: {exchange}")
        if variety:
            rows = [row for row in rows if row.variety.upper() == variety.upper()]
        rows = [row for row in rows if str(row.exchange or "").upper() == str(exchange or "").upper()]
        return rows

    def probe_exchange_trading_day(self, exchange: str, trade_date: str) -> OfficialFuturesDailyProbeResult:
        """Classify an exchange/date through the official daily market-data endpoint.

        This is intentionally exchange-level. It lets calendar governance verify
        a trading day once and later reuse the same source interface for all
        varieties without issuing per-series duplicate requests.
        """
        if str(exchange or "").upper() == "DCE" and self.dce_browser_enabled:
            future = self._get_dce_executor().submit(
                self._probe_exchange_trading_day,
                exchange,
                trade_date,
            )
            return future.result()
        return self._probe_exchange_trading_day(exchange, trade_date)

    def _probe_exchange_trading_day(
        self,
        exchange: str,
        trade_date: str,
    ) -> OfficialFuturesDailyProbeResult:
        exchange_key = str(exchange or "").upper()
        day_key = _date_key(trade_date)
        if exchange_key not in self.supported_exchanges or exchange_key not in self.enabled_exchanges:
            return OfficialFuturesDailyProbeResult(
                exchange=exchange_key,
                trade_date=day_key,
                status="unresolved",
                is_trading_day=None,
                row_count=0,
                source_interface=_source_interface_for_exchange(exchange_key),
                evidence_url=_official_daily_url(exchange_key, day_key),
                parser_version=self.parser_version,
                failure_reason=f"official futures source unsupported or disabled for {exchange_key}",
            )
        session = create_requests_session(tls_config=self.tls_config, headers=self.DEFAULT_HEADERS)
        try:
            payload = self._request_exchange_payload(session, exchange_key, day_key)
            rows = self._parse_exchange_payload(exchange_key, payload, trade_date=day_key)
            row_count = len(rows)
            if row_count == 0:
                return OfficialFuturesDailyProbeResult(
                    exchange=exchange_key,
                    trade_date=day_key,
                    status="unresolved",
                    is_trading_day=None,
                    row_count=0,
                    source_interface=_source_interface_for_exchange(exchange_key),
                    evidence_url=_official_daily_url(exchange_key, day_key),
                    parser_version=self.parser_version,
                    payload_hash=_hash_payload(payload),
                    failure_reason="official daily endpoint returned no contract rows",
                    metadata={
                        "classification_rule": "official_empty_payload_unresolved",
                    },
                )
            return OfficialFuturesDailyProbeResult(
                exchange=exchange_key,
                trade_date=day_key,
                status="trading",
                is_trading_day=True,
                row_count=row_count,
                source_interface=_source_interface_for_exchange(exchange_key),
                evidence_url=_official_daily_url(exchange_key, day_key),
                parser_version=self.parser_version,
                payload_hash=_hash_payload(payload),
                metadata={"classification_rule": "official_daily_rows"},
            )
        except OfficialFuturesSourceUnavailable as exc:
            classification = classify_official_futures_failure(exc)
            if _is_official_closed_response(exc):
                return OfficialFuturesDailyProbeResult(
                    exchange=exchange_key,
                    trade_date=day_key,
                    status="unresolved",
                    is_trading_day=None,
                    row_count=0,
                    source_interface=_source_interface_for_exchange(exchange_key),
                    evidence_url=_official_daily_url(exchange_key, day_key),
                    parser_version=self.parser_version,
                    failure_reason=str(exc),
                    metadata={
                        "classification_rule": "official_no_report_unresolved",
                        "failure_category": classification.category,
                        "is_retryable": classification.is_retryable,
                        "suspected_local_ip_risk_control": classification.suspected_local_ip_risk_control,
                    },
                )
            return OfficialFuturesDailyProbeResult(
                exchange=exchange_key,
                trade_date=day_key,
                status="unresolved",
                is_trading_day=None,
                row_count=0,
                source_interface=_source_interface_for_exchange(exchange_key),
                evidence_url=_official_daily_url(exchange_key, day_key),
                parser_version=self.parser_version,
                failure_reason=str(exc),
                metadata={
                    "failure_category": classification.category,
                    "failure_summary": classification.summary,
                    "is_retryable": classification.is_retryable,
                    "suspected_local_ip_risk_control": classification.suspected_local_ip_risk_control,
                },
            )

    def _parse_exchange_payload(
        self,
        exchange: str,
        payload: Any,
        *,
        trade_date: str,
    ) -> List[OfficialFuturesContractBar]:
        if exchange == "SHFE":
            return self._parse_shfe_payload(payload, trade_date=trade_date, exchange="SHFE")
        if exchange == "INE":
            return self._parse_shfe_payload(payload, trade_date=trade_date, exchange="INE")
        if exchange == "DCE":
            return self._parse_dce_payload(payload, trade_date=trade_date)
        if exchange == "CZCE":
            return self._parse_czce_text(str(payload), trade_date=trade_date)
        if exchange == "GFEX":
            return self._parse_gfex_payload(payload, trade_date=trade_date)
        raise OfficialFuturesSourceUnavailable(f"unsupported official exchange: {exchange}")

    def _request_exchange_payload(
        self,
        session: requests.Session,
        exchange: str,
        trade_date: str,
    ) -> Any:
        exchange = str(exchange or "").upper()
        if exchange == "DCE" and self.dce_browser_enabled:
            day_key = _date_key(trade_date)
            if day_key in self._dce_day_quotes_payload_cache:
                self._increment_metric(exchange, "dce_payload_cache_hit_count", 1)
                return self._dce_day_quotes_payload_cache[day_key]
            self._wait_for_request_slot(exchange)
            self._increment_metric(exchange, "dce_payload_request_count", 1)
            try:
                payload = self._get_dce_browser_client().fetch_day_quotes_payload(
                    _compact_date(day_key)
                )
            except Exception as exc:
                raise OfficialFuturesSourceUnavailable(
                    f"official DCE request failed for {day_key}: {exc}"
                ) from exc
            self._dce_day_quotes_payload_cache[day_key] = payload
            return payload

        last_error: Optional[Exception] = None
        challenge_retry_limit = self._challenge_retry_attempts_for_exchange(exchange)
        rate_limit_retry_limit = self._rate_limit_retry_attempts_for_exchange(exchange)
        max_attempts = self.retry_attempts + challenge_retry_limit + rate_limit_retry_limit + 1
        generic_failures = 0
        challenge_retries = 0
        rate_limit_retries = 0
        for attempt in range(1, max_attempts + 1):
            self._wait_for_request_slot(exchange)
            try:
                if exchange == "SHFE":
                    response = resolve_facade_attr("request_get", request_get)(
                        f"https://www.shfe.com.cn/data/tradedata/future/dailydata/kx{_compact_date(trade_date)}.dat",
                        session=session,
                        tls_config=self.tls_config,
                        timeout=self.timeout_seconds,
                    )
                    response.raise_for_status()
                    return response.json()
                if exchange == "INE":
                    response = resolve_facade_attr("request_get", request_get)(
                        f"https://www.ine.cn/data/tradedata/future/dailydata/kx{_compact_date(trade_date)}.dat",
                        session=session,
                        tls_config=self.tls_config,
                        timeout=self.timeout_seconds,
                    )
                    response.raise_for_status()
                    return response.json()
                if exchange == "DCE":
                    return self._request_dce_payload_direct(session, trade_date)
                if exchange == "CZCE":
                    day = _compact_date(trade_date)
                    response = resolve_facade_attr("request_get", request_get)(
                        f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{day[:4]}/{day}/FutureDataDaily.txt",
                        session=session,
                        tls_config=self.tls_config,
                        timeout=self.timeout_seconds,
                    )
                    response.raise_for_status()
                    response.encoding = response.apparent_encoding or response.encoding
                    return response.text
                if exchange == "GFEX":
                    with create_requests_session(
                        tls_config=self.tls_config,
                        headers=self.GFEX_AJAX_HEADERS,
                    ) as gfex_session:
                        response = resolve_facade_attr("request_post", request_post)(
                            "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadList",
                            session=gfex_session,
                            tls_config=self.tls_config,
                            data={"trade_date": _compact_date(trade_date), "trade_type": "0", "variety": ""},
                            headers=self.GFEX_AJAX_HEADERS,
                            timeout=self.timeout_seconds,
                        )
                    if self._is_challenge_response(response):
                        self._increment_metric(exchange, "challenge_count", 1)
                        logger.warning(
                            "[OfficialFutures] challenge response exchange=%s trade_date=%s attempt=%s http_status=%s content_type=%s",
                            exchange,
                            trade_date,
                            attempt,
                            getattr(response, "status_code", None),
                            (getattr(response, "headers", {}) or {}).get("content-type", ""),
                        )
                        raise OfficialFuturesSourceUnavailable(
                            "gfex_html_challenge "
                            f"http_status={getattr(response, 'status_code', None)} "
                            f"content_type={(getattr(response, 'headers', {}) or {}).get('content-type', '')}"
                        )
                    response.raise_for_status()
                    return response.json()
                raise OfficialFuturesSourceUnavailable(f"unsupported official exchange: {exchange}")
            except Exception as exc:
                last_error = exc
                classification = classify_official_futures_failure(exc)
                if not classification.is_retryable:
                    if classification.category == "dce_anti_bot_challenge":
                        raise
                    raise OfficialFuturesSourceUnavailable(
                        f"official {exchange} no report for {trade_date}: {exc}"
                    ) from exc
                if self._is_retryable_challenge(exc):
                    if challenge_retries >= challenge_retry_limit:
                        break
                    challenge_retries += 1
                    backoff = self._challenge_backoff_for_exchange(exchange)
                    if backoff > 0:
                        self._increment_metric(exchange, "challenge_backoff_count", 1)
                        self._increment_metric(exchange, "challenge_backoff_seconds", backoff * challenge_retries)
                        logger.warning(
                            "[OfficialFutures] challenge retry backoff exchange=%s trade_date=%s attempt=%s next_attempt=%s sleep_seconds=%s error=%s",
                            exchange,
                            trade_date,
                            attempt,
                            attempt + 1,
                            backoff * challenge_retries,
                            exc,
                        )
                        time.sleep(backoff * challenge_retries)
                    continue
                if self._is_retryable_rate_limit(exc):
                    if rate_limit_retries >= rate_limit_retry_limit:
                        break
                    rate_limit_retries += 1
                    backoff = self._rate_limit_backoff_for_exchange(exchange)
                    if backoff > 0:
                        sleep_seconds = backoff * rate_limit_retries
                        self._increment_metric(exchange, "rate_limit_count", 1)
                        self._increment_metric(exchange, "rate_limit_backoff_seconds", sleep_seconds)
                        logger.warning(
                            "[OfficialFutures] rate-limit retry backoff exchange=%s trade_date=%s attempt=%s next_attempt=%s sleep_seconds=%s error=%s",
                            exchange,
                            trade_date,
                            attempt,
                            attempt + 1,
                            sleep_seconds,
                            exc,
                        )
                        time.sleep(sleep_seconds)
                    continue
                generic_failures += 1
                if generic_failures >= self.retry_attempts:
                    break
                if self.retry_backoff_seconds > 0:
                    self._increment_metric(exchange, "retry_backoff_count", 1)
                    self._increment_metric(exchange, "retry_backoff_seconds", self.retry_backoff_seconds * generic_failures)
                    logger.warning(
                        "[OfficialFutures] request retry backoff exchange=%s trade_date=%s attempt=%s next_attempt=%s sleep_seconds=%s error=%s",
                        exchange,
                        trade_date,
                        attempt,
                        attempt + 1,
                        self.retry_backoff_seconds * generic_failures,
                        exc,
                    )
                    time.sleep(self.retry_backoff_seconds * generic_failures)
        logger.warning(
            "[OfficialFutures] request failed exchange=%s trade_date=%s attempts=%s error=%s",
            exchange,
            trade_date,
            max_attempts,
            last_error,
        )
        raise OfficialFuturesSourceUnavailable(
            f"official {exchange} request failed for {trade_date}: {last_error}"
        )

    def _get_dce_browser_client(self) -> "DceOfficialBrowserClient":
        if self._dce_browser_client is None:
            self._dce_browser_client = resolve_facade_attr("DceOfficialBrowserClient", DceOfficialBrowserClient)(self.dce_browser_cfg)
            set_metric_callback = getattr(self._dce_browser_client, "set_metric_callback", None)
            if callable(set_metric_callback):
                set_metric_callback(
                    lambda key, value: self._increment_metric("DCE", key, value)
                )
        return self._dce_browser_client

    def _get_product_page_browser_client(self) -> "DceOfficialBrowserClient":
        """Return a browser that does not depend on DCE challenge readiness."""
        if self._product_page_browser_client is None:
            self._product_page_browser_client = resolve_facade_attr("DceOfficialBrowserClient", DceOfficialBrowserClient)(
                {
                    **self.dce_browser_cfg,
                    "max_proxy_leases": 0,
                    "direct_attempts": 1,
                }
            )
        return self._product_page_browser_client

    def _get_dce_executor(self) -> ThreadPoolExecutor:
        if self._dce_executor is None:
            self._dce_executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="dce-official-provider",
            )
        return self._dce_executor

    def close(self) -> None:
        if self._product_page_browser_client is not None:
            self._product_page_browser_client.close()
            self._product_page_browser_client = None
        if self._dce_executor is not None:
            if self._dce_browser_client is not None:
                future = self._dce_executor.submit(self._dce_browser_client.close)
                future.result(timeout=self.timeout_seconds + 30)
                self._dce_browser_client = None
            self._dce_executor.shutdown(wait=True, cancel_futures=False)
            self._dce_executor = None
        elif self._dce_browser_client is not None:
            self._dce_browser_client.close()
            self._dce_browser_client = None

    def snapshot_metrics(self) -> Dict[str, Dict[str, float]]:
        return {exchange: dict(values) for exchange, values in self._metrics.items()}

    def _increment_metric(self, exchange: str, key: str, value: float) -> None:
        exchange_key = str(exchange or "").upper()
        metrics = self._metrics.setdefault(exchange_key, {})
        metrics[key] = metrics.get(key, 0.0) + value

    def _construct_main_series_bars(
        self,
        series: FuturesSeries,
        rows: Sequence[OfficialFuturesContractBar],
        *,
        mode: str,
    ) -> List[FuturesBar]:
        return self._build_storage_artifacts(series, rows, mode=mode)["series_bars"]

    def _build_storage_artifacts(
        self,
        series: FuturesSeries,
        rows: Sequence[OfficialFuturesContractBar],
        *,
        mode: str,
    ) -> Dict[str, List[Any]]:
        by_date: Dict[str, List[OfficialFuturesContractBar]] = {}
        for row in rows:
            by_date.setdefault(row.trade_date, []).append(row)
        bars: List[FuturesBar] = []
        contracts_by_id: Dict[str, FuturesContract] = {}
        contract_bars: List[FuturesContractBar] = []
        mappings: List[FuturesContinuousMapping] = []
        for row in rows:
            contract_id = make_futures_contract_id(series.instrument_id, row.contract)
            quality = _bar_quality_flag(row)
            contracts_by_id[contract_id] = FuturesContract(
                contract_id=contract_id,
                instrument_id=series.instrument_id,
                exchange=row.exchange,
                exchange_contract_code=row.contract,
                contract_month=infer_contract_month(
                    row.contract,
                    exchange=row.exchange,
                    trade_date=row.trade_date,
                ),
                delivery_month=infer_contract_month(
                    row.contract,
                    exchange=row.exchange,
                    trade_date=row.trade_date,
                ),
                currency=series.currency or "CNY",
                unit=series.unit,
                active=True,
                source=self.source_name,
                quality_flag=quality,
                metadata={"variety": row.variety, "warnings": row.warnings},
            )
            contract_bars.append(
                FuturesContractBar(
                    contract_id=contract_id,
                    instrument_id=series.instrument_id,
                    trade_date=row.trade_date,
                    open=row.open,
                    high=row.high,
                    low=row.low,
                    close=row.close,
                    settlement=row.settlement,
                    volume=row.volume,
                    open_interest=row.open_interest,
                    amount=row.amount,
                    currency=series.currency or "CNY",
                    unit=series.unit,
                    source=self.source_name,
                    source_mode=mode,
                    source_profile="exchange_official",
                    source_interface=row.source_interface,
                    parser_version=self.parser_version,
                    quality_flag=quality,
                    raw_payload_hash=_hash_payload(
                        {
                            "contract_id": contract_id,
                            "trade_date": row.trade_date,
                            "raw": row.raw_payload,
                        }
                    ),
                    metadata={"exchange_contract_code": row.contract, "variety": row.variety, "warnings": row.warnings},
                )
            )
        for trade_date, date_rows in sorted(by_date.items()):
            selected = _select_main_contract(date_rows)
            selected_contract_id = make_futures_contract_id(series.instrument_id, selected.contract)
            metadata = {
                "underlying_contract": selected.contract,
                "underlying_contract_id": selected_contract_id,
                "variety": selected.variety,
                "exchange": selected.exchange,
                "construction_method": "official_open_interest_main",
                "construction_version": "futures_continuous_mapping.v1",
                "selection_open_interest": selected.open_interest,
                "selection_volume": selected.volume,
                "warnings": selected.warnings,
                "raw_payload": selected.raw_payload,
            }
            quality = _bar_quality_flag(selected)
            bars.append(
                FuturesBar(
                    series_id=series.series_id,
                    trade_date=trade_date,
                    open=selected.open,
                    high=selected.high,
                    low=selected.low,
                    close=selected.close,
                    settlement=selected.settlement,
                    volume=selected.volume,
                    open_interest=selected.open_interest,
                    amount=selected.amount,
                    currency=series.currency or "CNY",
                    unit=series.unit,
                    source=self.source_name,
                    source_mode=mode,
                    source_profile="exchange_official",
                    source_interface=selected.source_interface,
                    parser_version=self.parser_version,
                    quality_flag=quality,
                    raw_payload_hash=_hash_payload(
                        {
                            "series_id": series.series_id,
                            "trade_date": trade_date,
                            "selected_contract": selected.contract,
                            "raw": selected.raw_payload,
                        }
                    ),
                    metadata=metadata,
                )
            )
            mappings.append(
                FuturesContinuousMapping(
                    series_id=series.series_id,
                    trade_date=trade_date,
                    contract_id=selected_contract_id,
                    exchange_contract_code=selected.contract,
                    instrument_id=series.instrument_id,
                    construction_method="official_open_interest_main",
                    construction_version="futures_continuous_mapping.v1",
                    selection_open_interest=selected.open_interest,
                    selection_volume=selected.volume,
                    source_profile="exchange_official",
                    quality_flag=quality,
                    metadata={"exchange": selected.exchange, "variety": selected.variety},
                )
            )
        return {
            "contracts": list(contracts_by_id.values()),
            "contract_bars": contract_bars,
            "mappings": mappings,
            "series_bars": bars,
        }

    def _request_interval_for_exchange(self, exchange: str) -> float:
        return self.request_interval_seconds_by_exchange.get(
            str(exchange or "").upper(),
            self.request_interval_seconds,
        )

    def _challenge_retry_attempts_for_exchange(self, exchange: str) -> int:
        return self.challenge_retry_attempts_by_exchange.get(str(exchange or "").upper(), 0)

    def _challenge_backoff_for_exchange(self, exchange: str) -> float:
        return self.challenge_backoff_seconds_by_exchange.get(str(exchange or "").upper(), 0.0)

    def _rate_limit_retry_attempts_for_exchange(self, exchange: str) -> int:
        return self.rate_limit_retry_attempts_by_exchange.get(str(exchange or "").upper(), 0)

    def _rate_limit_backoff_for_exchange(self, exchange: str) -> float:
        return self.rate_limit_backoff_seconds_by_exchange.get(str(exchange or "").upper(), 0.0)

    def _wait_for_request_slot(self, exchange: str) -> None:
        exchange_key = str(exchange or "").upper()
        interval = self._request_interval_for_exchange(exchange_key)
        if interval <= 0:
            self._last_request_started_at = time.monotonic()
        else:
            now = time.monotonic()
            elapsed = now - self._last_request_started_at
            if self._last_request_started_at > 0 and elapsed < interval:
                time.sleep(interval - elapsed)
            self._last_request_started_at = time.monotonic()
        count = self._request_counts_by_exchange.get(exchange_key, 0) + 1
        self._request_counts_by_exchange[exchange_key] = count
        pause_every = self.batch_pause_every_requests_by_exchange.get(exchange_key, 0)
        pause_seconds = self.batch_pause_seconds_by_exchange.get(exchange_key, 0.0)
        if pause_every > 0 and pause_seconds > 0 and count > 1 and (count - 1) % pause_every == 0:
            self._increment_metric(exchange_key, "batch_pause_count", 1)
            self._increment_metric(exchange_key, "batch_pause_seconds", pause_seconds)
            logger.info(
                "[OfficialFutures] batch pause exchange=%s request_count=%s pause_seconds=%s",
                exchange_key,
                count - 1,
                pause_seconds,
            )
            time.sleep(pause_seconds)
            self._last_request_started_at = time.monotonic()

    @staticmethod
    def _is_challenge_response(response: requests.Response) -> bool:
        headers = getattr(response, "headers", {}) or {}
        content_type = headers.get("content-type", "").lower()
        if getattr(response, "status_code", None) == 567:
            return True
        if "html" not in content_type:
            return False
        text = getattr(response, "text", "") or ""
        return text.lstrip().startswith("<!doctype html") or "<html" in text[:200].lower()

    @staticmethod
    def _is_retryable_challenge(exc: Exception) -> bool:
        text = str(exc).lower()
        return "gfex_html_challenge" in text or "http_status=567" in text

    @staticmethod
    def _is_retryable_rate_limit(exc: Exception) -> bool:
        text = str(exc).lower()
        return "访问过于频繁" in text or "too frequent" in text or "rate limit" in text
