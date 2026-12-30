"""
Runtime helpers for akshare_proxy_patch integration.

Patch installers must run before importing the target library. Keep this module
lightweight: it reads JSON config directly and intentionally avoids importing
the global config manager.
"""

from __future__ import annotations

import importlib
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional
from urllib.parse import urlsplit

from proxy_patch_bootstrap import (
    ProxyPatchState,
    _AKSHARE_STATE,
    _YFINANCE_STATE,
    _install_patch,
    get_akshare_proxy_patch_state,
    get_yfinance_proxy_patch_state,
    install_akshare_proxy_patch as _bootstrap_install_akshare_proxy_patch,
    install_yfinance_proxy_patch as _bootstrap_install_yfinance_proxy_patch,
    uninstall_yfinance_proxy_patch,
)


_logger = logging.getLogger("proxy_patch_runtime")


class ProxyResponseRejectedError(RuntimeError):
    """All acquired proxy exits returned a response rejected by the caller."""


@dataclass(frozen=True)
class AkshareProxyLease:
    """One short-lived proxy authorization response with credential-safe repr."""

    proxy_url: str = field(repr=False)
    user_agent: str
    cookie: str = field(default="", repr=False)

    @property
    def endpoint(self) -> str:
        parsed = urlsplit(self.proxy_url)
        if not parsed.hostname or not parsed.port:
            return "unknown"
        return f"{parsed.hostname}:{parsed.port}"


def install_akshare_proxy_patch(*, required: bool = False) -> ProxyPatchState:
    """Install akshare proxy patch using data_sources_config.akshare.proxy_patch."""
    return _bootstrap_install_akshare_proxy_patch(
        required=required,
        config=_load_proxy_patch_config("akshare"),
    )


def install_yfinance_proxy_patch(
    *, required: bool = False, force: bool = False
) -> ProxyPatchState:
    """Install yfinance proxy patch using data_sources_config.yfinance.proxy_patch."""
    config = _load_proxy_patch_config("yfinance")
    akshare_config = _load_proxy_patch_config("akshare")
    config.setdefault("gateway", akshare_config.get("gateway", "101.201.173.125"))
    config.setdefault("auth_token", akshare_config.get("auth_token", ""))
    config.setdefault("retry", akshare_config.get("retry", 30))
    return _bootstrap_install_yfinance_proxy_patch(
        required=required,
        force=force,
        config=config,
    )


def request_with_akshare_proxy(
    method: str,
    url: str,
    *,
    attempts: int = 3,
    timeout: float = 15.0,
    headers: Optional[Mapping[str, str]] = None,
    accept_response: Optional[Callable[[Any], bool]] = None,
    warning_logger: Optional[Any] = None,
    **kwargs: Any,
) -> Any:
    """Request one URL through freshly authorized proxy exits.

    This is an explicit fallback for source adapters that must inspect HTTP 200
    response bodies before deciding whether an exit is usable. It does not
    replace the normal domain hook and never logs credentials or proxy URLs.
    """
    config = _load_proxy_patch_config("akshare")
    gateway = str(config.get("gateway") or "").strip()
    auth_token = str(config.get("auth_token") or "").strip()
    if not config.get("enabled", False) or not gateway or not auth_token:
        raise RuntimeError("akshare proxy fallback is not fully configured")

    import requests

    try:
        proxy_patch = importlib.import_module("akshare_proxy_patch")
        patch_version = str(getattr(proxy_patch, "__version__", "0.5.0"))
    except ImportError:
        patch_version = "0.5.0"
    session_class = getattr(requests, "_OriginalSession", requests.Session)
    auth_url = f"http://{gateway}:47001/api/akshare-auth"
    last_error: Optional[Exception] = None
    for attempt in range(1, max(1, int(attempts)) + 1):
        try:
            with session_class() as session:
                auth_response = session.get(
                    auth_url,
                    params={"token": auth_token, "version": patch_version},
                    timeout=(1.5, 5.0),
                )
                auth_response.raise_for_status()
                auth_payload = auth_response.json()
                proxy_url = str(auth_payload.get("proxy") or "").strip()
                user_agent = str(auth_payload.get("ua") or "").strip()
                if not proxy_url or not user_agent:
                    raise RuntimeError("proxy authorization returned incomplete data")
                request_headers = dict(headers or {})
                request_headers["User-Agent"] = user_agent
                cookie = str(auth_payload.get("cookie") or "").strip()
                if cookie:
                    request_headers["Cookie"] = cookie
                response = session.request(
                    method.upper(),
                    url,
                    headers=request_headers,
                    proxies={"http": proxy_url, "https": proxy_url},
                    timeout=timeout,
                    **kwargs,
                )
                response.raise_for_status()
                if accept_response is not None and not accept_response(response):
                    raise ProxyResponseRejectedError(
                        "proxy exit returned a rejected response body"
                    )
                return response
        except Exception as exc:
            last_error = exc
            (warning_logger or _logger).warning(
                "akshare proxy fallback attempt failed attempt=%s/%s url_host=%s error_type=%s",
                attempt,
                max(1, int(attempts)),
                url.split("/", 3)[2] if "://" in url else "unknown",
                type(exc).__name__,
            )
    if isinstance(last_error, ProxyResponseRejectedError):
        raise ProxyResponseRejectedError(
            "akshare proxy exits returned rejected response bodies"
        ) from last_error
    raise RuntimeError("akshare proxy fallback exhausted") from last_error


def acquire_akshare_proxy_lease(*, timeout: float = 5.0) -> AkshareProxyLease:
    """Acquire a fresh proxy lease without using the patch package's TTL cache."""
    config = _load_proxy_patch_config("akshare")
    gateway = str(config.get("gateway") or "").strip()
    auth_token = str(config.get("auth_token") or "").strip()
    if not config.get("enabled", False) or not gateway or not auth_token:
        raise RuntimeError("akshare proxy fallback is not fully configured")

    import requests

    try:
        proxy_patch = importlib.import_module("akshare_proxy_patch")
        patch_version = str(getattr(proxy_patch, "__version__", "0.5.0"))
    except ImportError:
        patch_version = "0.5.0"
    session_class = getattr(requests, "_OriginalSession", requests.Session)
    auth_url = f"http://{gateway}:47001/api/akshare-auth"
    with session_class() as session:
        response = session.get(
            auth_url,
            params={"token": auth_token, "version": patch_version},
            timeout=(min(1.5, timeout), max(1.5, timeout)),
        )
        response.raise_for_status()
        payload = response.json()

    proxy_url = str(payload.get("proxy") or "").strip()
    user_agent = str(payload.get("ua") or "").strip()
    parsed = urlsplit(proxy_url)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or not parsed.port
        or not user_agent
    ):
        raise RuntimeError("proxy authorization returned incomplete data")
    return AkshareProxyLease(
        proxy_url=proxy_url,
        user_agent=user_agent,
        cookie=str(payload.get("cookie") or "").strip(),
    )


def _load_proxy_patch_config(source_name: str) -> Dict[str, Any]:
    config_path = Path(__file__).resolve().parent.parent / "config" / "03_data.json"
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            data_config = json.load(f)
    except Exception as exc:
        _logger.warning("Failed to read proxy patch config: %s", exc)
        return {}

    data_sources_cfg = data_config.get("data_sources_config", {}) or {}
    source_cfg = data_sources_cfg.get(source_name, {}) or {}
    return dict(source_cfg.get("proxy_patch", {}) or {})
