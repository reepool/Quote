"""Browser-assisted DCE official API client (nodriver + proxy lease routing)."""

from __future__ import annotations

import asyncio
import json
import os
import time
from http.cookies import SimpleCookie
from typing import Any, Callable, Dict, List, Mapping, Optional

from research.providers.dce_browser_proxy import DceBrowserProxyForwarder
from research.providers.nodriver_session import (
    reclaim_nodriver_user_data_dir,
    start_nodriver_with_reclaim,
)
from research.providers.official_futures_pkg.common import (
    OfficialFuturesSourceUnavailable,
    _compact_date,
    _default_dce_chrome_path,
    _sanitize_official_futures_error_text,
    _truncate_route_error_detail,
    classify_official_futures_failure,
    logger,
    resolve_facade_attr,
)
from research.providers.official_futures_pkg.html_helpers import (
    _looks_like_transient_challenge_shell,
    _looks_like_waf_challenge,
)
from utils.native_runtime_supervisor import (
    NativeResourcePool,
    get_native_runtime_supervisor,
)
from utils.proxy_patch_runtime import AkshareProxyLease, acquire_akshare_proxy_lease


class DceOfficialBrowserClient:
    """Browser-assisted DCE official API client.

    DCE's public JSON endpoints are protected by a JavaScript challenge that
    attaches a dynamic token to in-page fetch calls. Static HTTP clients and
    headless browser modes currently fail in live probes, so this client keeps
    the browser requirement isolated from the normal parser/storage layer.
    """

    base_url = "http://www.dce.com.cn"
    bootstrap_page = "http://www.dce.com.cn/dce/channel/list/168.html"

    def __init__(self, config: Optional[Mapping[str, Any]] = None):
        cfg = dict(config or {})
        self.bootstrap_page = str(cfg.get("bootstrap_page") or self.bootstrap_page)
        self.browser_executable_path = str(
            cfg.get("browser_executable_path")
            or os.environ.get("QUOTE_DCE_CHROME_PATH")
            or resolve_facade_attr("_default_dce_chrome_path", _default_dce_chrome_path)()
            or ""
        ).strip()
        self.headless = bool(cfg.get("headless", False))
        self.settle_seconds = max(0.0, float(cfg.get("settle_seconds", 0)))
        self.readiness_timeout_seconds = max(
            0.0,
            float(cfg.get("readiness_timeout_seconds", 45)),
        )
        self.readiness_poll_seconds = max(
            0.1,
            float(cfg.get("readiness_poll_seconds", 3)),
        )
        self.business_readiness_timeout_seconds = max(
            0.0,
            float(cfg.get("business_readiness_timeout_seconds", 0)),
        )
        self.page_settle_seconds = max(0.0, float(cfg.get("page_settle_seconds", min(self.settle_seconds, 2.0))))
        self.page_challenge_settle_seconds = max(
            0.0,
            float(cfg.get("page_challenge_settle_seconds", max(self.settle_seconds, 10.0))),
        )
        self.page_challenge_poll_attempts = max(1, int(cfg.get("page_challenge_poll_attempts", 3)))
        self.timeout_seconds = max(1.0, float(cfg.get("timeout_seconds", 30)))
        self.retry_attempts = max(1, int(cfg.get("retry_attempts", 3)))
        self.retry_backoff_seconds = max(0.0, float(cfg.get("retry_backoff_seconds", 2)))
        self.direct_attempts = max(1, int(cfg.get("direct_attempts", 1)))
        self.max_proxy_leases = max(0, int(cfg.get("max_proxy_leases", 0)))
        self.max_total_proxy_leases = max(
            self.max_proxy_leases,
            int(cfg.get("max_total_proxy_leases", self.max_proxy_leases)),
        )
        self.session_request_retry_attempts = max(
            0,
            int(cfg.get("session_request_retry_attempts", 0)),
        )
        self.business_request_interval_seconds = max(
            0.0,
            float(cfg.get("business_request_interval_seconds", 0)),
        )
        self.proxy_auth_timeout_seconds = max(1.0, float(cfg.get("proxy_auth_timeout_seconds", 5)))
        self.browser_start_timeout_seconds = max(
            1.0,
            float(cfg.get("browser_start_timeout_seconds", self.timeout_seconds)),
        )
        self.browser_start_retry_attempts = max(
            0,
            int(cfg.get("browser_start_retry_attempts", 2)),
        )
        self.navigation_timeout_seconds = max(
            1.0,
            float(cfg.get("navigation_timeout_seconds", self.timeout_seconds)),
        )
        self.evaluate_timeout_seconds = max(
            1.0,
            float(cfg.get("evaluate_timeout_seconds", self.timeout_seconds)),
        )
        self.virtual_display = cfg.get("virtual_display", "auto")
        self.display_size = tuple(cfg.get("display_size") or (1920, 1080))
        self.xvfb_retries = max(1, int(cfg.get("xvfb_retries", 3)))
        self.xvfb_disable_displayfd = bool(cfg.get("xvfb_disable_displayfd", True))
        self.xvfb_extra_args = list(cfg.get("xvfb_extra_args") or [])
        self.browser_args = list(
            cfg.get("browser_args")
            or ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu", "--window-size=1920,1080"]
        )
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._browser: Any = None
        self._page: Any = None
        self._display: Any = None
        self._supervisor = get_native_runtime_supervisor()
        self._browser_slot_cm: Any = None
        self._active_user_data_dir: Optional[str] = None
        self._proxy_forwarder: Optional[DceBrowserProxyForwarder] = None
        self._pending_proxy_lease: Optional[AkshareProxyLease] = None
        self._route_kind = ""
        self._session_ready = False
        self._direct_attempts_used = 0
        self._proxy_leases_used = 0
        self._recovery_proxy_leases_used = 0
        self._last_business_request_completed_at: Optional[float] = None
        self._circuit_error = ""
        self._last_route_error_summary = ""
        self._metric_callback: Optional[Callable[[str, float], None]] = None

    def set_metric_callback(self, callback: Callable[[str, float], None]) -> None:
        self._metric_callback = callback

    def fetch_day_quotes_payload(self, trade_date: str) -> Mapping[str, Any]:
        body = {
            "varietyId": "all",
            "tradeDate": _compact_date(trade_date),
            "tradeType": "0",
            "contractId": "",
            "lang": None,
            "optionSeries": "",
            "statisticsType": 0,
        }
        return self._run(
            self._request_business_api(
                "POST",
                "/dcereport/publicweb/dailystat/dayQuotes",
                body,
            )
        )

    def fetch_contract_info_payload(self) -> Mapping[str, Any]:
        body = {
            "lang": "zh",
            "tradeType": "1",
            "varietyId": "all",
        }
        return self._run(
            self._request_business_api(
                "POST",
                "/dcereport/publicweb/tradepara/contractInfo",
                body,
            )
        )

    def fetch_page_html(self, url: str) -> str:
        """Fetch a DCE official page after the site challenge has run in Chrome."""
        return self._run(self._page_html_with_routes(url))

    def fetch_unprotected_page_html(self, url: str) -> str:
        """Fetch a non-DCE page without running DCE readiness probes."""
        return self._run(self._unprotected_page_html(url))

    def close(self) -> None:
        if self._loop is None:
            return
        try:
            self._run(self._stop())
        finally:
            self._loop.close()
            self._loop = None
            self._browser = None
            self._page = None
            self._display = None
            self._proxy_forwarder = None

    def _metric(self, key: str, value: float = 1.0) -> None:
        if self._metric_callback is not None:
            self._metric_callback(key, value)

    def _run(self, coro: Any) -> Any:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            coro.close()
            raise OfficialFuturesSourceUnavailable(
                "DCE official browser client must be called from a worker thread outside the running asyncio loop"
            )
        if self._loop is None:
            self._loop = asyncio.new_event_loop()
        return self._loop.run_until_complete(coro)

    async def _ensure_started(
        self,
        *,
        require_dce_readiness: bool = True,
        initial_url: Optional[str] = None,
    ) -> None:
        if self._page is not None:
            return
        try:
            import nodriver  # noqa: F401 - presence check; the shared helper owns startup
        except Exception as exc:  # pragma: no cover - optional dependency path
            raise OfficialFuturesSourceUnavailable(
                "DCE official browser client requires optional dependency nodriver"
            ) from exc
        self._acquire_browser_slot()
        try:
            self._start_virtual_display_if_needed()
        except BaseException:
            self._release_browser_slot()
            raise
        kwargs: Dict[str, Any] = {
            "headless": self.headless,
            "browser_args": list(self.browser_args),
            "sandbox": False,
            "no_sandbox": True,
            "lang": "zh-CN",
        }
        if self._proxy_forwarder is not None:
            kwargs["browser_args"].append(
                f"--proxy-server={self._proxy_forwarder.browser_proxy_url}"
            )
            if (
                self._pending_proxy_lease is not None
                and self._is_usable_browser_user_agent(
                    self._pending_proxy_lease.user_agent
                )
            ):
                kwargs["browser_args"].append(
                    f"--user-agent={self._pending_proxy_lease.user_agent}"
                )
        if self.browser_executable_path:
            kwargs["browser_executable_path"] = self.browser_executable_path
        try:
            logger.info(
                "[OfficialFutures] DCE browser start bootstrap=%s chrome=%s headless=%s "
                "virtual_display=%s display=%s browser_args=%s",
                self.bootstrap_page,
                self.browser_executable_path or "auto",
                self.headless,
                self.virtual_display,
                os.environ.get("DISPLAY") or "",
                self.browser_args,
            )
            # nodriver's DevTools connect loop has a fixed ~3s budget that is not
            # exposed via config; under momentary load Chrome can outlive it, so
            # startup goes through the shared reclaim-and-retry helper.
            self._browser, self._active_user_data_dir = (
                await start_nodriver_with_reclaim(
                    start_timeout_seconds=self.browser_start_timeout_seconds,
                    retry_attempts=self.browser_start_retry_attempts,
                    retry_backoff_seconds=self.retry_backoff_seconds,
                    user_data_dir_prefix="uc_dce_",
                    start_logger=logger,
                    log_prefix="[OfficialFutures] DCE",
                    **kwargs,
                )
            )
            if self._pending_proxy_lease is not None and self._pending_proxy_lease.cookie:
                self._page = await asyncio.wait_for(
                    self._browser.get("about:blank"),
                    timeout=self.navigation_timeout_seconds,
                )
                await self._install_proxy_lease_cookies(
                    self._page,
                    self._pending_proxy_lease.cookie,
                )
            self._page = await asyncio.wait_for(
                self._browser.get(initial_url or self.bootstrap_page),
                timeout=self.navigation_timeout_seconds,
            )
            if self.settle_seconds > 0:
                await asyncio.wait_for(
                    self._page.sleep(self.settle_seconds),
                    timeout=self.navigation_timeout_seconds,
                )
        except asyncio.TimeoutError as exc:
            self._metric("dce_browser_timeout_count")
            await self._stop()
            raise OfficialFuturesSourceUnavailable(
                "official DCE browser startup/navigation timed out"
            ) from exc
        except Exception as exc:
            await self._stop()
            raise OfficialFuturesSourceUnavailable(
                "official DCE browser session failed; install real Chrome or set "
                "QUOTE_DCE_CHROME_PATH/browser_executable_path: "
                f"{type(exc).__name__}: {exc!r}"
            ) from exc
        if require_dce_readiness:
            try:
                await self._wait_until_ready()
            except Exception:
                await self._stop()
                raise

    async def _install_proxy_lease_cookies(self, page: Any, cookie_header: str) -> None:
        try:
            from nodriver import cdp
        except Exception as exc:  # pragma: no cover - loaded with nodriver above
            raise OfficialFuturesSourceUnavailable(
                "DCE official browser could not load CDP cookie support"
            ) from exc
        cookies = SimpleCookie()
        cookies.load(str(cookie_header or ""))
        if not cookies:
            raise OfficialFuturesSourceUnavailable(
                "DCE proxy authorization returned unparseable cookie data"
            )
        for morsel in cookies.values():
            await asyncio.wait_for(
                page.send(
                    cdp.network.set_cookie(
                        name=morsel.key,
                        value=morsel.value,
                        url=self.base_url,
                    )
                ),
                timeout=self.evaluate_timeout_seconds,
            )

    @staticmethod
    def _is_usable_browser_user_agent(value: str) -> bool:
        user_agent = str(value or "").strip()
        return len(user_agent) >= 20 and any(
            marker in user_agent.lower()
            for marker in ("mozilla/", "chrome/", "safari/", "edge/")
        )

    async def _wait_until_ready(self) -> None:
        """Wait for DCE's browser challenge to finish before calling business APIs."""
        started = time.monotonic()
        deadline = started + self.readiness_timeout_seconds
        attempt = 0
        challenge_seen = False
        post_challenge_nav_retries = 0
        max_post_challenge_nav_retries = 2
        last_error = ""
        while True:
            attempt += 1
            try:
                remaining = max(0.1, deadline - time.monotonic())
                await self._api_once(
                    "GET",
                    "/dcereport/publicweb/maxTradeDate",
                    evaluate_timeout_seconds=min(self.evaluate_timeout_seconds, remaining),
                )
                logger.info(
                    "[OfficialFutures] DCE browser challenge ready attempts=%s elapsed_seconds=%.1f",
                    attempt,
                    time.monotonic() - started,
                )
                return
            except Exception as exc:
                last_error = str(exc)
                last_error_lower = last_error.lower()
                if self._requires_immediate_route_rotation(exc):
                    raise
                classification = classify_official_futures_failure(exc)
                if "target navigated or closed" in last_error_lower:
                    if (
                        not challenge_seen
                        or post_challenge_nav_retries >= max_post_challenge_nav_retries
                    ):
                        raise
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise
                    post_challenge_nav_retries += 1
                    sleep_seconds = min(self.readiness_poll_seconds, remaining)
                    logger.info(
                        "[OfficialFutures] DCE browser readiness target navigated after challenge; "
                        "retrying attempt=%s retry=%s/%s sleep_seconds=%.1f error=%s",
                        attempt,
                        post_challenge_nav_retries,
                        max_post_challenge_nav_retries,
                        sleep_seconds,
                        last_error,
                    )
                    await asyncio.sleep(sleep_seconds)
                    continue
                if (
                    classification.category == "dce_anti_bot_challenge"
                    or "http 412" in last_error_lower
                ):
                    challenge_seen = True
                challenge_pending = (
                    classification.category == "dce_anti_bot_challenge"
                    or classification.category == "timeout"
                    or self._is_in_page_fetch_failure(status=-1, text=last_error)
                )
                if not challenge_pending:
                    logger.warning(
                        "[OfficialFutures] DCE browser readiness probe failed with non-challenge error; "
                        "continuing with requested API path error=%s",
                        exc,
                    )
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if classification.category == "timeout":
                        raise OfficialFuturesSourceUnavailable(
                            "official DCE browser readiness timed out within "
                            f"{self.readiness_timeout_seconds:.1f}s"
                        ) from exc
                    raise OfficialFuturesSourceUnavailable(
                        "official DCE browser challenge did not become ready within "
                        f"{self.readiness_timeout_seconds:.1f}s: {last_error}"
                    ) from exc
                sleep_seconds = min(self.readiness_poll_seconds, remaining)
                logger.info(
                    "[OfficialFutures] DCE browser challenge pending attempt=%s "
                    "sleep_seconds=%.1f error=%s",
                    attempt,
                    sleep_seconds,
                    last_error,
                )
                await asyncio.sleep(sleep_seconds)

    async def _request_business_api(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        if self._circuit_error:
            self._metric("dce_circuit_break_hit_count")
            raise OfficialFuturesSourceUnavailable(self._circuit_error)
        await self._wait_for_business_request_slot()
        if self._session_ready:
            try:
                payload = await self._api_once(method, path, body)
                self._record_business_request_success()
                return payload
            except Exception as exc:
                if not self._is_route_failure(exc):
                    raise
                self._last_route_error_summary = self._safe_route_error_summary(exc)
                if self._route_kind == "proxy":
                    if not self._requires_immediate_route_rotation(exc):
                        recovered = await self._retry_validated_proxy_session(
                            method,
                            path,
                            body,
                        )
                        if recovered is not None:
                            self._record_business_request_success()
                            return recovered
                    self._metric("dce_proxy_failure_count")
                    if self._can_acquire_proxy_lease():
                        self._metric("dce_proxy_rotation_count")
                else:
                    self._metric("dce_direct_failure_count")
                await self._stop()
                self._session_ready = False
        while True:
            route = await self._next_route()
            if route is None:
                suffix = (
                    f"; last_error={self._last_route_error_summary}"
                    if self._last_route_error_summary
                    else ""
                )
                self._open_circuit(
                    "official DCE anti-bot challenge routes exhausted after bounded "
                    f"browser/proxy attempts{suffix}"
                )
                raise OfficialFuturesSourceUnavailable(self._circuit_error)
            try:
                await self._ensure_started()
                payload = await self._wait_for_business_api(method, path, body)
                self._session_ready = True
                if self._route_kind == "proxy":
                    self._metric("dce_proxy_success_count")
                self._record_business_request_success()
                return payload
            except Exception as exc:
                if not self._is_route_failure(exc):
                    await self._stop()
                    raise
                self._last_route_error_summary = self._safe_route_error_summary(exc)
                if self._route_kind == "proxy":
                    self._metric("dce_proxy_failure_count")
                    if self._can_acquire_proxy_lease():
                        self._metric("dce_proxy_rotation_count")
                else:
                    self._metric("dce_direct_failure_count")
                await self._stop()
                self._session_ready = False
                logger.warning(
                    "[OfficialFutures] DCE browser route failed route=%s error_type=%s error=%s",
                    self._route_kind or "direct",
                    type(exc).__name__,
                    _truncate_route_error_detail(exc, limit=300),
                )

    async def _retry_validated_proxy_session(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]],
    ) -> Optional[Mapping[str, Any]]:
        for attempt in range(1, self.session_request_retry_attempts + 1):
            try:
                self._session_ready = False
                self._page = await asyncio.wait_for(
                    self._browser.get(self.bootstrap_page),
                    timeout=self.navigation_timeout_seconds,
                )
                if self.settle_seconds > 0:
                    await asyncio.wait_for(
                        self._page.sleep(self.settle_seconds),
                        timeout=self.navigation_timeout_seconds,
                    )
                await self._wait_until_ready()
                payload = await self._wait_for_business_api(method, path, body)
                self._session_ready = True
                logger.info(
                    "[OfficialFutures] DCE validated proxy session recovered attempt=%s path=%s",
                    attempt,
                    path,
                )
                return payload
            except Exception as exc:
                if not self._is_route_failure(exc):
                    raise
                self._last_route_error_summary = self._safe_route_error_summary(exc)
                logger.warning(
                    "[OfficialFutures] DCE validated proxy session recovery failed "
                    "attempt=%s/%s error_type=%s",
                    attempt,
                    self.session_request_retry_attempts,
                    type(exc).__name__,
                )
        return None

    async def _wait_for_business_request_slot(self) -> None:
        if self._last_business_request_completed_at is None:
            return
        elapsed = time.monotonic() - self._last_business_request_completed_at
        wait_seconds = self.business_request_interval_seconds - elapsed
        if wait_seconds > 0:
            await asyncio.sleep(wait_seconds)

    def _record_business_request_success(self) -> None:
        self._last_business_request_completed_at = time.monotonic()
        self._recovery_proxy_leases_used = 0

    async def _wait_for_business_api(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]],
    ) -> Mapping[str, Any]:
        deadline = time.monotonic() + self.business_readiness_timeout_seconds
        while True:
            try:
                return await self._api_once(method, path, body)
            except Exception as exc:
                if not self._is_route_failure(exc):
                    raise
                if self._requires_immediate_route_rotation(exc):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                sleep_seconds = min(self.readiness_poll_seconds, remaining)
                logger.info(
                    "[OfficialFutures] DCE business readiness pending route=%s "
                    "path=%s sleep_seconds=%.1f error=%s",
                    self._route_kind or "direct",
                    path,
                    sleep_seconds,
                    self._safe_route_error_summary(exc),
                )
                await asyncio.sleep(sleep_seconds)

    async def _next_route(self) -> Optional[str]:
        if self._direct_attempts_used < self.direct_attempts:
            self._direct_attempts_used += 1
            self._route_kind = "direct"
            self._pending_proxy_lease = None
            return self._route_kind
        while self._can_acquire_proxy_lease():
            self._proxy_leases_used += 1
            self._recovery_proxy_leases_used += 1
            try:
                lease = resolve_facade_attr("acquire_akshare_proxy_lease", acquire_akshare_proxy_lease)(timeout=self.proxy_auth_timeout_seconds)
                self._pending_proxy_lease = lease
                self._proxy_forwarder = resolve_facade_attr("DceBrowserProxyForwarder", DceBrowserProxyForwarder)(
                    lease.proxy_url,
                    socket_timeout_seconds=self.timeout_seconds,
                )
                self._proxy_forwarder.start()
                self._route_kind = "proxy"
                self._metric("dce_proxy_lease_count")
                return self._route_kind
            except Exception as exc:
                self._pending_proxy_lease = None
                if self._proxy_forwarder is not None:
                    self._proxy_forwarder.stop()
                    self._proxy_forwarder = None
                self._metric("dce_proxy_failure_count")
                logger.warning(
                    "[OfficialFutures] DCE proxy lease unavailable attempt=%s/%s error_type=%s",
                    self._recovery_proxy_leases_used,
                    self.max_proxy_leases,
                    type(exc).__name__,
                )
        return None

    def _can_acquire_proxy_lease(self) -> bool:
        return (
            self._recovery_proxy_leases_used < self.max_proxy_leases
            and self._proxy_leases_used < self.max_total_proxy_leases
        )

    def _open_circuit(self, reason: str) -> None:
        self._circuit_error = str(reason)
        self._metric("dce_circuit_break_count")

    @staticmethod
    def _safe_route_error_summary(exc: Exception) -> str:
        text = str(exc).lower()
        if DceOfficialBrowserClient._is_proxy_authorization_failure(exc):
            status = "403" if "http 403" in text or "ip expired" in text else "407"
            return f"proxy authorization expired (HTTP {status})"
        if DceOfficialBrowserClient._is_proxy_route_rate_limit_failure(exc):
            return "proxy route rate limited"
        if "browser challenge did not become ready" in text:
            return "browser challenge did not become ready"
        if "failed to fetch" in text or "networkerror" in text:
            return "browser in-page fetch failed"
        if "timed out" in text or "timeout" in text:
            return "browser operation timed out"
        if "http 412" in text or "anti-bot challenge" in text:
            return "DCE returned HTTP 412 anti-bot challenge"
        if "non-json payload" in text:
            return "DCE returned non-JSON payload"
        if "http 639" in text:
            return "proxy route returned HTTP 639"
        detail = _truncate_route_error_detail(exc)
        if detail:
            return f"{type(exc).__name__} route failure: {detail}"
        return f"{type(exc).__name__} route failure"

    @staticmethod
    def _is_route_failure(exc: Exception) -> bool:
        if isinstance(exc, asyncio.TimeoutError):
            return True
        text = str(exc).lower()
        if "business failure" in text:
            return False
        if "requires optional dependency" in text or "needs pyvirtualdisplay" in text:
            return False
        return any(
            marker in text
            for marker in (
                "anti-bot challenge",
                "challenge did not become ready",
                "http 412",
                "http 407",
                "http 639",
                "proxy authorization expired",
                "authorization is out of time",
                "ip expired",
                "request too frequent",
                "proxy route rate limited",
                "访问过于频繁",
                "请求过于频繁",
                "failed to fetch",
                "networkerror",
                "timed out",
                "timeout",
                "non-json payload",
                "browser session failed",
                "browser startup/navigation",
                "target navigated or closed",
            )
        )

    @staticmethod
    def _is_proxy_authorization_failure(exc: Any) -> bool:
        text = str(exc or "").lower()
        return (
            "http 407" in text
            or "proxy authorization expired" in text
            or "authorization is out of time" in text
            or "ip expired" in text
        )

    @staticmethod
    def _is_proxy_route_rate_limit_failure(exc: Any) -> bool:
        text = str(exc or "").lower()
        return (
            "request too frequent" in text
            or "proxy route rate limited" in text
            or "访问过于频繁" in text
            or "请求过于频繁" in text
        )

    @classmethod
    def _requires_immediate_route_rotation(cls, exc: Any) -> bool:
        return (
            cls._is_proxy_authorization_failure(exc)
            or cls._is_proxy_route_rate_limit_failure(exc)
        )

    async def _api(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]] = None,
        *,
        allow_session_restart: bool = True,
        max_attempts: Optional[int] = None,
    ) -> Mapping[str, Any]:
        if allow_session_restart is False:
            return await self._api_once(method, path, body)
        return await self._request_business_api(method, path, body)

    async def _api_once(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]] = None,
        *,
        evaluate_timeout_seconds: Optional[float] = None,
    ) -> Mapping[str, Any]:
        body_js = json.dumps(body, ensure_ascii=False) if body is not None else "null"
        script = f"""
        (async () => {{
          const opt = {{ method: {method!r}, credentials: 'include' }};
          const body = {body_js};
          if (body !== null) {{
            opt.headers = {{ 'Content-Type': 'application/json' }};
            opt.body = JSON.stringify(body);
          }}
          try {{
            const r = await fetch({path!r}, opt);
            const text = await r.text();
            return JSON.stringify({{status: r.status, ok: r.ok, text}});
          }} catch (e) {{
            return JSON.stringify({{status: -1, ok: false, text: String(e)}});
          }}
        }})()
        """
        await self._ensure_started()
        try:
            raw_result = await asyncio.wait_for(
                self._page.evaluate(script, await_promise=True, return_by_value=True),
                timeout=(
                    self.evaluate_timeout_seconds
                    if evaluate_timeout_seconds is None
                    else max(0.1, float(evaluate_timeout_seconds))
                ),
            )
        except asyncio.TimeoutError as exc:
            self._metric("dce_browser_timeout_count")
            raise OfficialFuturesSourceUnavailable(
                f"official DCE {path} browser evaluation timed out"
            ) from exc
        response = json.loads(raw_result if isinstance(raw_result, str) else str(raw_result))
        text = str(response.get("text") or "")
        status = int(response.get("status") or -1)
        if status == 200:
            try:
                payload = json.loads(text)
            except json.JSONDecodeError as exc:
                raise OfficialFuturesSourceUnavailable(
                    f"official DCE {path} returned non-JSON payload: {text[:200]}"
                ) from exc
            if payload.get("success") is True:
                return payload
            raise OfficialFuturesSourceUnavailable(
                f"official DCE {path} business failure: {payload.get('msg') or payload.get('code')}"
            )
        last_error = f"HTTP {status}: {text[:200]}"
        if status == 412:
            self._metric("challenge_count")
            raise OfficialFuturesSourceUnavailable(
                f"official DCE {path} anti-bot challenge: {last_error}"
            )
        if status == 407 or self._is_proxy_authorization_failure(text):
            self._metric("dce_proxy_expired_count")
            failure_status = status if status > 0 else 407
            raise OfficialFuturesSourceUnavailable(
                f"official DCE {path} proxy authorization expired: HTTP {failure_status}"
            )
        if self._is_proxy_route_rate_limit_failure(text):
            self._metric("dce_route_rate_limit_count")
            raise OfficialFuturesSourceUnavailable(
                f"official DCE {path} proxy route rate limited"
            )
        if self._is_in_page_fetch_failure(status=status, text=text):
            self._metric("challenge_count")
        raise OfficialFuturesSourceUnavailable(f"official DCE {path} request failed: {last_error}")

    @staticmethod
    def _is_in_page_fetch_failure(*, status: int, text: str) -> bool:
        text_lower = str(text or "").lower()
        return status == -1 and (
            "failed to fetch" in text_lower
            or "typeerror" in text_lower
            or "networkerror" in text_lower
        )

    async def _page_html_with_routes(self, url: str) -> str:
        contract_info_body = {
            "lang": "zh",
            "tradeType": "1",
            "varietyId": "all",
        }
        while True:
            if not self._session_ready:
                await self._request_business_api(
                    "POST",
                    "/dcereport/publicweb/tradepara/contractInfo",
                    contract_info_body,
                )
            try:
                return await self._page_html(url)
            except Exception as exc:
                if not self._is_route_failure(exc):
                    raise
                if self._route_kind == "proxy":
                    self._metric("dce_proxy_rotation_count")
                await self._stop()
                self._session_ready = False

    async def _unprotected_page_html(self, url: str) -> str:
        await self._ensure_started(
            require_dce_readiness=False,
            initial_url="about:blank",
        )
        return await self._page_html(url)

    async def _page_html(self, url: str) -> str:
        await self._ensure_started()
        last_error = ""
        for attempt in range(1, self.retry_attempts + 1):
            try:
                self._page = await asyncio.wait_for(
                    self._browser.get(str(url)),
                    timeout=self.navigation_timeout_seconds,
                )
                for poll_attempt in range(1, self.page_challenge_poll_attempts + 1):
                    sleep_seconds = (
                        self.page_settle_seconds
                        if poll_attempt == 1
                        else self.page_challenge_settle_seconds
                    )
                    if sleep_seconds > 0:
                        await asyncio.wait_for(
                            self._page.sleep(sleep_seconds),
                            timeout=self.navigation_timeout_seconds,
                        )
                    raw_result = await asyncio.wait_for(
                        self._page.evaluate(
                            "document.documentElement ? document.documentElement.outerHTML : ''",
                            return_by_value=True,
                        ),
                        timeout=self.evaluate_timeout_seconds,
                    )
                    html = str(raw_result or "")
                    if not html.strip():
                        last_error = "empty page html"
                        continue
                    if _looks_like_transient_challenge_shell(html):
                        last_error = "transient WAF/challenge shell"
                        logger.info(
                            "[OfficialFutures] browser page still in challenge shell url=%s attempt=%s poll=%s html_len=%s",
                            url,
                            attempt,
                            poll_attempt,
                            len(html),
                        )
                        continue
                    if "<html" in html[:500].lower() or html.strip():
                        return html
            except asyncio.TimeoutError:
                self._metric("dce_browser_timeout_count")
                last_error = "browser page operation timed out"
            except Exception as exc:
                last_error = str(exc)
            if attempt < self.retry_attempts and self.retry_backoff_seconds > 0:
                await self._page.sleep(self.retry_backoff_seconds)
        raise OfficialFuturesSourceUnavailable(f"official DCE page html request failed url={url}: {last_error}")

    async def _stop(self) -> None:
        if self._browser is not None:
            try:
                self._browser.stop()
            except Exception:
                logger.debug("[OfficialFutures] DCE browser stop failed", exc_info=True)
        self._browser = None
        self._page = None
        if self._display is not None:
            self._supervisor.stop_virtual_display(
                self._display,
                log_prefix="[OfficialFutures] DCE",
            )
        self._display = None
        self._release_browser_slot()
        if self._proxy_forwarder is not None:
            self._proxy_forwarder.stop()
        self._proxy_forwarder = None
        self._pending_proxy_lease = None
        self._session_ready = False
        user_data_dir = self._active_user_data_dir
        self._active_user_data_dir = None
        if user_data_dir:
            stragglers = reclaim_nodriver_user_data_dir(user_data_dir)
            if stragglers:
                logger.warning(
                    "[OfficialFutures] DCE browser stop reclaimed %s stray processes for %s",
                    stragglers,
                    user_data_dir,
                )

    def _acquire_browser_slot(self) -> None:
        if self._browser_slot_cm is not None:
            return
        slot_cm = self._supervisor.acquire_slot(NativeResourcePool.BROWSER)
        slot_cm.__enter__()
        self._browser_slot_cm = slot_cm

    def _release_browser_slot(self) -> None:
        slot_cm = self._browser_slot_cm
        self._browser_slot_cm = None
        if slot_cm is not None:
            slot_cm.__exit__(None, None, None)

    def _start_virtual_display_if_needed(self) -> None:
        if self._display is not None:
            return
        use_display = self.virtual_display
        if str(use_display).lower() == "auto":
            use_display = not bool(os.environ.get("DISPLAY"))
        if not use_display:
            return
        try:
            logger.info(
                "[OfficialFutures] DCE virtual display start size=%s retries=%s "
                "disable_displayfd=%s extra_args=%s",
                self.display_size,
                self.xvfb_retries,
                self.xvfb_disable_displayfd,
                self.xvfb_extra_args,
            )
            self._display = self._supervisor.start_virtual_display(
                visible=False,
                size=self.display_size,
                retries=self.xvfb_retries,
                extra_args=self.xvfb_extra_args,
                disable_displayfd=self.xvfb_disable_displayfd,
                log_prefix="[OfficialFutures] DCE",
            )
            logger.info(
                "[OfficialFutures] DCE virtual display started display=%s",
                getattr(self._display, "new_display_var", os.environ.get("DISPLAY")),
            )
        except ImportError as exc:  # pragma: no cover - optional dependency path
            raise OfficialFuturesSourceUnavailable(
                "DCE official browser client needs pyvirtualdisplay when no DISPLAY is available"
            ) from exc
        except Exception as exc:
            logger.warning(
                "[OfficialFutures] DCE virtual display start failed size=%s retries=%s "
                "disable_displayfd=%s error=%s",
                self.display_size,
                self.xvfb_retries,
                self.xvfb_disable_displayfd,
                exc,
            )
            self._display = None
            raise
