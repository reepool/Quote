"""Shared constants, helpers, HTTP transport retry wrappers, and facade override hooks."""

from __future__ import annotations

import hashlib
import html as html_lib
import json
import math
import re
import sys
import threading
import time
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time
from utils.http_transport import request_get, request_post, tls_config_from_source_config
from utils.logging_manager import ds_logger
from utils.proxy_patch_runtime import request_with_akshare_proxy

if TYPE_CHECKING:
    from .models import CommodityObservation

_MISSING = object()
_FACADE_MODULE_NAME = "research.special_commodity_market_data"
_FACADE_DEFAULTS: Dict[str, Any] = {}


def register_facade_default(name: str, value: Any) -> None:
    """Register the original object identity for a monkeypatchable facade attribute."""
    _FACADE_DEFAULTS[name] = value


def resolve_facade_override(name: str, local_value: Any) -> Any:
    """Honor monkeypatches applied to ``research.special_commodity_market_data``."""
    facade = sys.modules.get(_FACADE_MODULE_NAME)
    if facade is not None:
        candidate = facade.__dict__.get(name, _MISSING)
        if candidate is not _MISSING and candidate is not _FACADE_DEFAULTS.get(name):
            return candidate
    return local_value


register_facade_default("request_get", request_get)
register_facade_default("request_post", request_post)
register_facade_default("request_with_akshare_proxy", request_with_akshare_proxy)
register_facade_default("get_shanghai_time", get_shanghai_time)


logger = ds_logger

SPECIAL_COMMODITY_SYNC_VERSION = "special_commodity_market_data_sync.v1"

NDRC_POLICY_DISCOVERY_VERSION = "ndrc_policy_discovery.v1"

def _call_with_progress_logging(
    func: Any,
    *,
    kwargs: Mapping[str, Any],
    log_context: str,
    interval_seconds: float,
) -> Any:
    """Run a blocking provider call with periodic heartbeat logs."""
    interval = max(1.0, float(interval_seconds))
    stop_event = threading.Event()
    started = time.monotonic()

    def _heartbeat() -> None:
        while not stop_event.wait(interval):
            logger.info(
                "[SpecialCommodityProvider] progress context=%s elapsed_seconds=%.1f",
                log_context,
                time.monotonic() - started,
            )

    thread = threading.Thread(target=_heartbeat, name="commodity-provider-heartbeat", daemon=True)
    thread.start()
    try:
        return func(**dict(kwargs))
    finally:
        stop_event.set()
        thread.join(timeout=1.0)
        logger.info(
            "[SpecialCommodityProvider] call done context=%s elapsed_seconds=%.1f",
            log_context,
            time.monotonic() - started,
        )

def _observation_quality_diagnostics(
    observations: Sequence[CommodityObservation],
) -> Dict[str, Any]:
    """Summarize date and numeric quality without changing source values."""
    per_series: Dict[str, Dict[str, Any]] = {}
    for series_id in sorted({item.series_id for item in observations}):
        rows = sorted(
            (item for item in observations if item.series_id == series_id),
            key=lambda item: item.observation_date,
        )
        dates = [item.observation_date for item in rows]
        values = [float(item.value) for item in rows]
        annual_counts: Dict[str, int] = {}
        for observation_date in dates:
            year = observation_date[:4]
            annual_counts[year] = annual_counts.get(year, 0) + 1
        nonpositive = [
            {"date": item.observation_date, "value": item.value}
            for item in rows
            if float(item.value) <= 0
        ]
        jumps: List[Dict[str, Any]] = []
        for previous, current in zip(rows, rows[1:]):
            previous_value = float(previous.value)
            if previous_value == 0:
                continue
            change = float(current.value) / previous_value - 1.0
            jumps.append(
                {
                    "date": current.observation_date,
                    "previous_date": previous.observation_date,
                    "pct_change": change,
                    "previous_value": previous_value,
                    "value": float(current.value),
                }
            )
        jumps.sort(key=lambda item: abs(float(item["pct_change"])), reverse=True)
        per_series[series_id] = {
            "rows": len(rows),
            "first_date": min(dates) if dates else None,
            "latest_date": max(dates) if dates else None,
            "min_value": min(values) if values else None,
            "max_value": max(values) if values else None,
            "nonpositive_count": len(nonpositive),
            "nonpositive_samples": nonpositive[:10],
            "duplicate_date_count": len(dates) - len(set(dates)),
            "annual_counts": annual_counts,
            "largest_absolute_changes": jumps[:10],
            "currency": sorted({item.currency for item in rows}),
            "unit": sorted({item.unit for item in rows}),
            "raw_currency": sorted({item.raw_currency for item in rows}),
            "raw_unit": sorted({item.raw_unit for item in rows}),
        }
    return {"series": per_series}

def _request_with_retry(
    url: str,
    *,
    params: Optional[Mapping[str, Any]] = None,
    headers: Mapping[str, str],
    timeout: float,
    tls_config: Any,
    retry_cfg: Optional[Mapping[str, Any]] = None,
    log_context: str,
) -> Any:
    """Execute a GET with bounded retries for JSON and file-based providers."""
    cfg = dict(retry_cfg or {})
    max_attempts = max(1, int(cfg.get("max_attempts") or 3))
    backoff_seconds = max(0.0, float(cfg.get("backoff_seconds") or 0.5))
    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = resolve_facade_override("request_get", request_get)(
                url,
                params=dict(params or {}),
                headers=dict(headers),
                timeout=timeout,
                tls_config=tls_config,
            )
            response.raise_for_status()
            return response
        except Exception as exc:
            last_error = exc
            if attempt >= max_attempts:
                break
            sleep_seconds = backoff_seconds * attempt
            logger.warning(
                "[SpecialCommodityHTTP] retry context=%s attempt=%s next_attempt=%s "
                "sleep_seconds=%s error=%s",
                log_context,
                attempt,
                attempt + 1,
                sleep_seconds,
                _redact_exception_text(str(exc)),
            )
            if sleep_seconds:
                time.sleep(sleep_seconds)
    assert last_error is not None
    raise last_error

def _request_post_with_retry(
    url: str,
    *,
    data: Optional[Mapping[str, Any]] = None,
    headers: Mapping[str, str],
    timeout: float,
    tls_config: Any,
    retry_cfg: Optional[Mapping[str, Any]] = None,
    log_context: str,
) -> Any:
    """Execute a POST with the same bounded retry policy as GET helpers."""
    cfg = dict(retry_cfg or {})
    max_attempts = max(1, int(cfg.get("max_attempts") or 3))
    backoff_seconds = max(0.0, float(cfg.get("backoff_seconds") or 0.5))
    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = resolve_facade_override("request_post", request_post)(
                url,
                data=dict(data or {}),
                headers=dict(headers),
                timeout=timeout,
                tls_config=tls_config,
            )
            response.raise_for_status()
            return response
        except Exception as exc:
            last_error = exc
            if attempt >= max_attempts:
                break
            sleep_seconds = backoff_seconds * attempt
            logger.warning(
                "[SpecialCommodityHTTP] retry context=%s attempt=%s next_attempt=%s "
                "sleep_seconds=%s error=%s",
                log_context,
                attempt,
                attempt + 1,
                sleep_seconds,
                _redact_exception_text(str(exc)),
            )
            if sleep_seconds:
                time.sleep(sleep_seconds)
    assert last_error is not None
    raise last_error

def _request_json_with_retry(
    url: str,
    *,
    params: Mapping[str, Any],
    headers: Mapping[str, str],
    timeout: float,
    tls_config: Any,
    retry_cfg: Optional[Mapping[str, Any]] = None,
    log_context: str,
) -> tuple[Any, Any]:
    """Execute a JSON GET with bounded, configuration-driven retries."""
    response = resolve_facade_override("_request_with_retry", _request_with_retry)(
        url,
        params=params,
        headers=headers,
        timeout=timeout,
        tls_config=tls_config,
        retry_cfg=retry_cfg,
        log_context=log_context,
    )
    return response, response.json()

def _json_default(value: Any) -> Any:
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return isoformat()
    scalar = getattr(value, "item", None)
    if callable(scalar):
        return scalar()
    return str(value)

def _json_dumps(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
    )

def _hash_payload(value: Any) -> str:
    return hashlib.sha256(_json_dumps(value).encode("utf-8")).hexdigest()

def _source_document_semantic_hash(value: Mapping[str, Any]) -> str:
    """Hash policy evidence fields while excluding retrieval-only metadata."""
    return _hash_payload(
        {
            "document_id": str(value.get("document_id") or ""),
            "source_profile": str(value.get("source_profile") or ""),
            "source_url": _redact_url(str(value.get("source_url") or "")),
            "document_number": str(value.get("document_number") or ""),
            "title": str(value.get("title") or ""),
            "published_date": value.get("published_date"),
            "content_hash": str(value.get("content_hash") or ""),
            "content_type": str(value.get("content_type") or "text/html"),
            "parser_version": str(
                value.get("parser_version") or SPECIAL_COMMODITY_SYNC_VERSION
            ),
        }
    )

def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    payload = {key: row[key] for key in row.keys()}
    payload.pop("row_version", None)
    return payload

def _coerce_bool(value: Any, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() not in {"0", "false", "no", "off", "disabled"}
    return bool(value)

def _actual_contract_series_blockers(
    series: Sequence[CommoditySeries],
) -> List[Dict[str, Any]]:
    blockers: List[Dict[str, Any]] = []
    required = (
        "contract_scope",
        "specification",
        "region",
        "tax_basis",
        "freight_basis",
        "stable_source_verified",
    )
    for item in series:
        data_kind = str(item.metadata.get("data_kind") or item.quote_type)
        if data_kind != "actual_contract_price":
            continue
        missing = [key for key in required if not item.metadata.get(key)]
        if missing:
            blockers.append(
                {
                    "reason": "actual_contract_series_semantics_incomplete",
                    "series_id": item.series_id,
                    "missing_fields": missing,
                }
            )
    return blockers

def _normalize_list(value: Any, *, upper: bool = False) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        items = [value]
    else:
        try:
            items = list(value)
        except TypeError:
            items = [value]
    result: List[str] = []
    seen: set[str] = set()
    for item in items:
        text = str(item or "").strip()
        if not text:
            continue
        normalized = text.upper() if upper else text
        key = normalized.upper() if upper else normalized
        if key in seen:
            continue
        seen.add(key)
        result.append(normalized)
    return result

def _parse_date(value: Optional[str]) -> Optional[date]:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except (TypeError, ValueError):
        return None

_SECRET_QUERY_KEYS = {"api_key", "apikey", "key", "token", "access_token", "appkey", "secret"}

_URL_IN_TEXT = re.compile(r"https?://[^\s<>\"']+")

_SECRET_QUERY_IN_TEXT = re.compile(
    r"(?i)\b(api_key|apikey|access_token|appkey|token|secret|key)=([^&\s]+)"
)

def _redact_url(url: str) -> str:
    """Remove secret-bearing query values before storing lineage URLs."""
    if not url:
        return ""
    try:
        parts = urlsplit(url)
        query = []
        for key, value in parse_qsl(parts.query, keep_blank_values=True):
            query.append((key, "***" if key.lower() in _SECRET_QUERY_KEYS else value))
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))
    except Exception:
        return url

def _redact_exception_text(text: str) -> str:
    """Remove secret query values from exception text before it is logged or stored."""
    raw = str(text or "")

    def _replace_url(match: re.Match[str]) -> str:
        url = match.group(0)
        trimmed = url.rstrip(").,;")
        return _redact_url(trimmed) + url[len(trimmed):]

    redacted = _URL_IN_TEXT.sub(_replace_url, raw)
    return _SECRET_QUERY_IN_TEXT.sub(r"\1=***", redacted)

def _research_role(source_cfg: Mapping[str, Any]) -> str:
    return str(source_cfg.get("research_role") or "").strip().lower()


def _build_observation(
    *,
    item: "CommoditySeries",
    source_profile: str,
    source_cfg: Mapping[str, Any],
    observation_date: str,
    value: float,
    source_url: str,
    source_symbol: str,
    raw_payload: Mapping[str, Any],
    metadata: Optional[Dict[str, Any]] = None,
    raw_value: Optional[float] = None,
    raw_currency: Optional[str] = None,
    raw_unit: Optional[str] = None,
) -> "CommodityObservation":
    raw_hash = _hash_payload(
        {
            "series_id": item.series_id,
            "source_symbol": source_symbol,
            "date": observation_date,
            "value": value,
            "raw_payload": dict(raw_payload),
        }
    )
    from .models import CommodityObservation

    return CommodityObservation(
        series_id=item.series_id,
        observation_date=observation_date,
        value=value,
        currency=item.currency,
        unit=item.unit,
        raw_value=value if raw_value is None else raw_value,
        raw_currency=raw_currency or item.currency,
        raw_unit=raw_unit or item.unit,
        source_profile=source_profile,
        source_url=_redact_url(source_url),
        quality_flag=str(source_cfg.get("quality_flag") or "partial"),
        source_symbol=source_symbol,
        parser_version=str(source_cfg.get("parser_version") or SPECIAL_COMMODITY_SYNC_VERSION),
        raw_payload_hash=raw_hash,
        metadata=metadata or {},
    )

def _special_cfg(research_config: ResearchConfig) -> Dict[str, Any]:
    module_cfg = research_config.modules.get("commodity_market_data", {})
    return dict((module_cfg or {}).get("special_commodity_market_data") or {})

def _html_to_text(payload: str) -> str:
    text = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", payload or "")
    text = re.sub(r"(?s)<[^>]+>", " ", text)
    text = (
        text.replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
    )
    return re.sub(r"\s+", " ", text).strip()

register_facade_default("_request_with_retry", _request_with_retry)
register_facade_default("_request_json_with_retry", _request_json_with_retry)
