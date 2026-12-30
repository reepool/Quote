"""Shared HTTP/TLS helpers for project-owned upstream requests."""

from __future__ import annotations

import hashlib
import ssl
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, Mapping, Optional, Tuple, Union

import certifi
import requests

from .logging_manager import dm_logger


VerifySetting = Union[bool, str]

SOURCE_DEFAULT_EXTRA_CA_CERT_PATHS = {
    "akshare_swsresearch_index_analysis": "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt",
    "swsresearch": "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt",
    "swsresearch_index_analysis_direct": "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt",
}


@dataclass(frozen=True)
class HttpTlsConfig:
    """TLS options for a self-managed upstream request path."""

    source_name: Optional[str] = None
    extra_ca_cert_path: Optional[str] = None
    allow_insecure: bool = False


@dataclass(frozen=True)
class HttpTransportConfig:
    """Client-agnostic proxy/TLS/CA/timeout/header options (requests, httpx, aiohttp)."""

    source_name: Optional[str] = None
    tls: Optional[HttpTlsConfig] = None
    timeout_seconds: Optional[float] = None
    connect_timeout_seconds: Optional[float] = None
    read_timeout_seconds: Optional[float] = None
    proxy_url: Optional[str] = None
    proxies: Optional[Mapping[str, str]] = None
    headers: Optional[Mapping[str, str]] = None

    def __post_init__(self) -> None:
        if self.proxies is not None:
            normalized_proxies = {
                str(k).strip(): str(v).strip()
                for k, v in self.proxies.items()
                if str(k).strip() and str(v).strip()
            }
            object.__setattr__(self, "proxies", MappingProxyType(normalized_proxies))
        if self.headers is not None:
            normalized_headers = {str(k): str(v) for k, v in self.headers.items()}
            object.__setattr__(self, "headers", MappingProxyType(normalized_headers))


def resolve_project_relative_path(path_value: str) -> Path:
    """Resolve a path from cwd first, then from the repository root."""
    path = Path(path_value).expanduser()
    if path.is_absolute():
        return path
    cwd_path = Path.cwd() / path
    if cwd_path.exists():
        return cwd_path
    return Path(__file__).resolve().parents[1] / path


def build_ca_bundle_with_extra_certificate(extra_certificate_path: Optional[str]) -> VerifySetting:
    """Return a requests verify setting that keeps certifi plus one extra CA cert."""
    if not extra_certificate_path:
        return True

    extra_path = resolve_project_relative_path(extra_certificate_path)
    if not extra_path.exists():
        dm_logger.warning("[HTTPTransport] Extra CA certificate not found: %s", extra_path)
        return True

    certifi_path = Path(certifi.where())
    bundle_key = hashlib.sha256(
        f"{certifi_path}:{certifi_path.stat().st_mtime_ns}:"
        f"{extra_path}:{extra_path.stat().st_mtime_ns}".encode("utf-8")
    ).hexdigest()[:16]
    bundle_path = Path(tempfile.gettempdir()) / f"quote_ca_bundle_{bundle_key}.pem"
    if bundle_path.exists():
        return str(bundle_path)

    certifi_content = certifi_path.read_text(encoding="utf-8")
    extra_content = extra_path.read_text(encoding="utf-8").strip()
    bundle_path.write_text(
        certifi_content.rstrip() + "\n\n" + extra_content + "\n",
        encoding="utf-8",
    )
    return str(bundle_path)


def tls_config_from_source_config(
    source_name: str,
    source_config: Optional[Mapping[str, Any]],
    *,
    extra_ca_cert_path: Optional[str] = None,
    allow_insecure: Optional[bool] = None,
) -> HttpTlsConfig:
    """Build TLS config from a source config dict plus provider-local overrides."""
    source_tls = {}
    if isinstance(source_config, Mapping):
        tls_value = source_config.get("tls") or {}
        if isinstance(tls_value, Mapping):
            source_tls = dict(tls_value)

    return HttpTlsConfig(
        source_name=source_name,
        extra_ca_cert_path=extra_ca_cert_path
        or source_tls.get("extra_ca_cert_path"),
        allow_insecure=bool(
            source_tls.get("allow_insecure", False)
            if allow_insecure is None
            else allow_insecure
        ),
    )


def resolve_requests_verify(tls_config: Optional[HttpTlsConfig] = None) -> VerifySetting:
    """Resolve the requests ``verify`` value for a source."""
    if tls_config is not None and tls_config.allow_insecure:
        dm_logger.warning(
            "[HTTPTransport] Insecure TLS verification disabled for source=%s",
            tls_config.source_name or "unknown",
        )
        return False
    if tls_config is None:
        return True
    extra_ca_cert_path = tls_config.extra_ca_cert_path
    if not extra_ca_cert_path and tls_config.source_name:
        extra_ca_cert_path = SOURCE_DEFAULT_EXTRA_CA_CERT_PATHS.get(
            tls_config.source_name
        )
    return build_ca_bundle_with_extra_certificate(extra_ca_cert_path)


def create_requests_session(
    *,
    tls_config: Optional[HttpTlsConfig] = None,
    headers: Optional[Mapping[str, str]] = None,
) -> requests.Session:
    """Create a requests session with a project TLS policy attached."""
    session = requests.Session()
    if headers:
        session.headers.update(dict(headers))
    session.verify = resolve_requests_verify(tls_config)
    return session


def request_get(
    url: str,
    *,
    tls_config: Optional[HttpTlsConfig] = None,
    session: Optional[requests.Session] = None,
    **kwargs: Any,
) -> requests.Response:
    """GET using the shared TLS policy unless the caller provides a session."""
    verify = resolve_requests_verify(tls_config)
    if session is not None:
        previous_verify = session.verify
        session.verify = verify
        try:
            return session.get(url, **kwargs)
        finally:
            session.verify = previous_verify
    return requests.get(url, verify=verify, **kwargs)


def request_post(
    url: str,
    *,
    tls_config: Optional[HttpTlsConfig] = None,
    session: Optional[requests.Session] = None,
    **kwargs: Any,
) -> requests.Response:
    """POST using the shared TLS policy unless the caller provides a session."""
    verify = resolve_requests_verify(tls_config)
    if session is not None:
        previous_verify = session.verify
        session.verify = verify
        try:
            return session.post(url, **kwargs)
        finally:
            session.verify = previous_verify
    return requests.post(url, verify=verify, **kwargs)


def create_ssl_context(tls_config: Optional[HttpTlsConfig] = None) -> Optional[ssl.SSLContext]:
    """Create a urllib-compatible SSL context for the configured TLS policy."""
    verify = resolve_requests_verify(tls_config)
    if verify is True:
        return None
    if verify is False:
        context = ssl._create_unverified_context()
        return context
    return ssl.create_default_context(cafile=str(verify))


def _coerce_optional_float(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    return float(value)


def _first_present(mapping: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def transport_config_from_source_config(
    source_name: str,
    source_config: Optional[Mapping[str, Any]],
    *,
    extra_ca_cert_path: Optional[str] = None,
    allow_insecure: Optional[bool] = None,
    timeout_seconds: Optional[float] = None,
    connect_timeout_seconds: Optional[float] = None,
    read_timeout_seconds: Optional[float] = None,
    proxy_url: Optional[str] = None,
    proxies: Optional[Mapping[str, str]] = None,
    headers: Optional[Mapping[str, str]] = None,
) -> HttpTransportConfig:
    """Build client-agnostic transport config from a source config dict plus overrides."""
    cfg = source_config if isinstance(source_config, Mapping) else {}
    tls = tls_config_from_source_config(
        source_name,
        cfg,
        extra_ca_cert_path=extra_ca_cert_path,
        allow_insecure=allow_insecure,
    )
    resolved_timeout = (
        _coerce_optional_float(timeout_seconds)
        if timeout_seconds is not None
        else _coerce_optional_float(
            _first_present(cfg, "timeout_seconds", "timeout_sec", "timeout")
        )
    )
    resolved_connect_timeout = (
        _coerce_optional_float(connect_timeout_seconds)
        if connect_timeout_seconds is not None
        else _coerce_optional_float(
            _first_present(cfg, "connect_timeout_seconds", "connect_timeout_sec")
        )
    )
    resolved_read_timeout = (
        _coerce_optional_float(read_timeout_seconds)
        if read_timeout_seconds is not None
        else _coerce_optional_float(
            _first_present(cfg, "read_timeout_seconds", "read_timeout_sec")
        )
    )
    raw_proxy_url = (
        proxy_url
        if proxy_url is not None
        else _first_present(cfg, "proxy_url", "proxy")
    )
    resolved_proxy_url = str(raw_proxy_url).strip() if raw_proxy_url else None
    raw_proxies = proxies if proxies is not None else cfg.get("proxies")
    resolved_proxies = dict(raw_proxies) if isinstance(raw_proxies, Mapping) else None
    raw_headers = headers if headers is not None else cfg.get("headers")
    resolved_headers = dict(raw_headers) if isinstance(raw_headers, Mapping) else None

    return HttpTransportConfig(
        source_name=source_name,
        tls=tls,
        timeout_seconds=resolved_timeout,
        connect_timeout_seconds=resolved_connect_timeout,
        read_timeout_seconds=resolved_read_timeout,
        proxy_url=resolved_proxy_url,
        proxies=resolved_proxies,
        headers=resolved_headers,
    )


def resolve_proxy_settings(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Dict[str, str]:
    """Return a normalized scheme->proxy mapping for a transport config."""
    if transport_config is None:
        return {}
    if transport_config.proxies:
        return {
            str(k).strip(): str(v).strip()
            for k, v in transport_config.proxies.items()
            if str(k).strip() and str(v).strip()
        }
    proxy_url = str(transport_config.proxy_url or "").strip()
    if proxy_url:
        return {"http": proxy_url, "https": proxy_url}
    return {}


def _resolve_single_proxy_url(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Optional[str]:
    if transport_config is None:
        return None
    proxy_url = str(transport_config.proxy_url or "").strip()
    if proxy_url:
        return proxy_url
    proxies = resolve_proxy_settings(transport_config)
    if not proxies:
        return None
    return proxies.get("https") or proxies.get("http") or next(iter(proxies.values()))


def _resolve_requests_timeout(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Union[None, float, Tuple[float, float]]:
    if transport_config is None:
        return None
    connect = transport_config.connect_timeout_seconds
    read = transport_config.read_timeout_seconds
    total = transport_config.timeout_seconds
    if connect is not None and read is not None:
        return (float(connect), float(read))
    if connect is not None and total is not None:
        return (float(connect), float(total))
    if read is not None and total is not None:
        return (float(total), float(read))
    if total is not None:
        return float(total)
    if connect is not None:
        return float(connect)
    if read is not None:
        return float(read)
    return None


def _resolve_effective_tls(
    transport_config: Optional[HttpTransportConfig],
) -> Optional[HttpTlsConfig]:
    if transport_config is None:
        return None
    if transport_config.tls is not None:
        return transport_config.tls
    if transport_config.source_name:
        return HttpTlsConfig(source_name=transport_config.source_name)
    return None


def build_requests_kwargs(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Dict[str, Any]:
    """Build normalized kwargs for ``requests`` calls without creating a client."""
    tls = _resolve_effective_tls(transport_config)
    return {
        "verify": resolve_requests_verify(tls),
        "timeout": _resolve_requests_timeout(transport_config),
        "proxies": resolve_proxy_settings(transport_config),
        "headers": dict(transport_config.headers) if transport_config and transport_config.headers else {},
    }


def build_httpx_client_kwargs(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Dict[str, Any]:
    """Build normalized kwargs for ``httpx.Client``/``AsyncClient`` without importing httpx at module import."""
    tls = _resolve_effective_tls(transport_config)
    timeout_val: Any = None
    if transport_config is not None:
        connect = transport_config.connect_timeout_seconds
        read = transport_config.read_timeout_seconds
        total = transport_config.timeout_seconds
        if connect is not None and read is not None and float(connect) != float(read):
            base = float(total if total is not None else max(connect, read))
            try:
                import httpx

                timeout_val = httpx.Timeout(base, connect=float(connect), read=float(read))
            except ImportError:
                timeout_val = base
        else:
            scalar = (
                total
                if total is not None
                else (read if read is not None else connect)
            )
            timeout_val = float(scalar) if scalar is not None else None

    return {
        "verify": resolve_requests_verify(tls),
        "timeout": timeout_val,
        "proxy": _resolve_single_proxy_url(transport_config),
        "headers": dict(transport_config.headers) if transport_config and transport_config.headers else {},
    }


def build_aiohttp_request_kwargs(
    transport_config: Optional[HttpTransportConfig] = None,
) -> Dict[str, Any]:
    """Build normalized kwargs for ``aiohttp`` requests without importing aiohttp."""
    tls = _resolve_effective_tls(transport_config)
    timeout_seconds: Optional[float] = None
    if transport_config is not None:
        scalar = (
            transport_config.timeout_seconds
            if transport_config.timeout_seconds is not None
            else (
                transport_config.read_timeout_seconds
                if transport_config.read_timeout_seconds is not None
                else transport_config.connect_timeout_seconds
            )
        )
        timeout_seconds = float(scalar) if scalar is not None else None
    return {
        "ssl": create_ssl_context(tls),
        "proxy": _resolve_single_proxy_url(transport_config),
        "headers": dict(transport_config.headers) if transport_config and transport_config.headers else {},
        "timeout_seconds": timeout_seconds,
    }


def urlopen_bytes(
    source_url: str,
    *,
    timeout_sec: float,
    user_agent: str,
    tls_config: Optional[HttpTlsConfig] = None,
) -> bytes:
    """Fetch bytes through urllib using shared TLS context rules."""
    request = urllib.request.Request(
        source_url,
        headers={"User-Agent": user_agent},
    )
    context = create_ssl_context(tls_config)
    with urllib.request.urlopen(request, timeout=timeout_sec, context=context) as response:
        return response.read()
