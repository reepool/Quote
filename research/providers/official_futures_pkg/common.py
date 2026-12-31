"""Shared constants, models, classification, and compatibility helpers for official futures."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from research.futures_market_data import (
    FuturesContractBar,
    FuturesSeries,
)


OFFICIAL_FUTURES_PARSER_VERSION = "official_futures_daily.v1"
logger = logging.getLogger("research.providers.official_futures")


def resolve_facade_attr(name: str, default: Any) -> Any:
    """Resolve an attribute from the compatibility facade to honor test monkeypatches."""
    facade = sys.modules.get("research.providers.official_futures")
    if facade is not None and hasattr(facade, name):
        return getattr(facade, name)
    return default


class OfficialFuturesSourceUnavailable(RuntimeError):
    """Raised when an official source is unsupported, empty, or failed."""


@dataclass(frozen=True)
class OfficialFuturesContractBar:
    exchange: str
    trade_date: str
    variety: str
    contract: str
    open: Optional[float]
    high: Optional[float]
    low: Optional[float]
    close: Optional[float]
    settlement: Optional[float]
    volume: Optional[float]
    open_interest: Optional[float]
    amount: Optional[float]
    source_interface: str
    raw_payload: Dict[str, Any] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class OfficialFuturesDailyProbeResult:
    exchange: str
    trade_date: str
    status: str
    is_trading_day: Optional[bool]
    row_count: int
    source_interface: str
    evidence_url: str
    parser_version: str
    payload_hash: str = ""
    failure_reason: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OfficialFuturesFailureClassification:
    category: str
    is_retryable: bool
    suspected_local_ip_risk_control: bool
    summary: str
    evidence: Dict[str, Any] = field(default_factory=dict)


def _select_main_contract(rows: Sequence[OfficialFuturesContractBar]) -> OfficialFuturesContractBar:
    if not rows:
        raise ValueError("cannot select main contract from empty rows")
    return sorted(
        rows,
        key=lambda row: (
            -1.0 * (row.open_interest if row.open_interest is not None else -1.0),
            -1.0 * (row.volume if row.volume is not None else -1.0),
            row.contract,
        ),
    )[0]


def _series_exchange(series: FuturesSeries) -> str:
    parts = str(series.instrument_id or "").split(".")
    return parts[-1].upper() if parts else ""


def _series_variety(series: FuturesSeries) -> str:
    parts = str(series.instrument_id or "").split(".")
    if len(parts) >= 2:
        return parts[1].upper()
    return _contract_variety(series.symbol)


def _contract_variety(value: str) -> str:
    match = re.match(r"^([A-Za-z]+)", str(value or "").strip())
    return match.group(1).upper() if match else str(value or "").upper()


def _official_daily_url(exchange: str, trade_date: str) -> str:
    day = _compact_date(trade_date)
    if exchange == "SHFE":
        return f"https://www.shfe.com.cn/data/tradedata/future/dailydata/kx{day}.dat"
    if exchange == "INE":
        return f"https://www.ine.cn/data/tradedata/future/dailydata/kx{day}.dat"
    if exchange == "DCE":
        return "http://www.dce.com.cn/dcereport/publicweb/dailystat/dayQuotes"
    if exchange == "CZCE":
        return f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{day[:4]}/{day}/FutureDataDaily.txt"
    if exchange == "GFEX":
        return "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadList"
    return ""


def _sanitize_official_futures_error_text(value: Any) -> str:
    text = str(value or "")
    lowered = text.lower()
    proxy_auth_failure = (
        "http 407" in lowered
        or "proxy authorization expired" in lowered
        or "authorization is out of time" in lowered
        or "ip expired" in lowered
        or "userpass" in lowered
    )
    if proxy_auth_failure:
        status = "403" if "http 403" in lowered or "ip expired" in lowered else "407"
        if "routes exhausted" in lowered:
            prefix = text.split("; last_error=", 1)[0]
            return f"{prefix}; last_error=proxy authorization expired (HTTP {status})"
        return f"official DCE proxy authorization expired: HTTP {status}"
    text = re.sub(
        r"(?i)(https?://)[^\s/@]+@",
        r"\1***:***@",
        text,
    )
    text = re.sub(r"(?i)\buserpass\s+[^\s,;]+", "userpass ***", text)
    text = re.sub(
        r"(?i)\b(proxy-authorization|authorization|auth_token)\s*[:=]\s*[^\s,;]+",
        r"\1: ***",
        text,
    )
    return text


def _truncate_route_error_detail(value: Any, *, limit: int = 160) -> str:
    """Collapse a route-failure exception into one sanitized, bounded line."""
    text = " ".join(_sanitize_official_futures_error_text(value).split())
    if len(text) > limit:
        text = text[: max(0, limit - 3)].rstrip() + "..."
    return text


def classify_official_futures_failure(error: Any, *, payload_text: str = "") -> OfficialFuturesFailureClassification:
    """Classify official-source failures for operator diagnostics."""
    text = _sanitize_official_futures_error_text(
        f"{error or ''} {payload_text or ''}".strip()
    )
    lowered = text.lower()
    evidence: Dict[str, Any] = {"raw": text[:1000]}
    if "network is unreachable" in lowered or "errno 101" in lowered:
        return OfficialFuturesFailureClassification(
            category="network_unreachable",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="local host cannot route to official endpoint; cross-IP success indicates possible local-IP block or network policy",
            evidence=evidence,
        )
    if "name or service not known" in lowered or "temporary failure in name resolution" in lowered or "gaierror" in lowered:
        return OfficialFuturesFailureClassification(
            category="dns_failure",
            is_retryable=True,
            suspected_local_ip_risk_control=False,
            summary="DNS resolution failed",
            evidence=evidence,
        )
    if "dce" in lowered and "routes exhausted" in lowered:
        return OfficialFuturesFailureClassification(
            category="dce_anti_bot_challenge",
            is_retryable=False,
            suspected_local_ip_risk_control=True,
            summary="DCE direct and proxy browser routes were exhausted for this run",
            evidence=evidence,
        )
    if (
        "dce" in lowered
        and (
            "http 407" in lowered
            or "proxy authorization expired" in lowered
            or "authorization is out of time" in lowered
        )
    ):
        return OfficialFuturesFailureClassification(
            category="dce_proxy_authorization_expired",
            is_retryable=False,
            suspected_local_ip_risk_control=False,
            summary="DCE proxy authorization expired; rotate to a fresh bounded proxy lease",
            evidence=evidence,
        )
    if "timed out" in lowered or "timeout" in lowered or "read timed out" in lowered:
        return OfficialFuturesFailureClassification(
            category="timeout",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="official endpoint request timed out; repeated timeout from this host can indicate local-IP throttling",
            evidence=evidence,
        )
    if "ssl" in lowered or "certificate" in lowered or "tls" in lowered:
        return OfficialFuturesFailureClassification(
            category="tls_failure",
            is_retryable=True,
            suspected_local_ip_risk_control=False,
            summary="TLS/certificate negotiation failed",
            evidence=evidence,
        )
    anti_bot_markers = (
        "captcha",
        "access denied",
        "forbidden",
        "risk",
        "waf",
        "riversafe",
        "瑞数",
        "安全验证",
        "人机",
        "challenge",
    )
    if (
        "dce" in lowered
        and "412" in lowered
        and ("precondition" in lowered or "http 412" in lowered)
    ):
        return OfficialFuturesFailureClassification(
            category="dce_anti_bot_challenge",
            is_retryable=False,
            suspected_local_ip_risk_control=False,
            summary="DCE returned its browser challenge HTML; complete the challenge in a real browser session before calling the API",
            evidence=evidence,
        )
    if any(marker in lowered for marker in anti_bot_markers):
        return OfficialFuturesFailureClassification(
            category="possible_anti_bot_or_ip_risk_control",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="official endpoint returned anti-bot/risk-control evidence",
            evidence=evidence,
        )
    if "567 server error" in lowered or "unknown status" in lowered:
        return OfficialFuturesFailureClassification(
            category="possible_anti_bot_or_ip_risk_control",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="official endpoint returned non-standard HTTP 567/unknown status, likely a risk-control or challenge page",
            evidence=evidence,
        )
    if "http" in lowered and re.search(r"\b(403|429)\b", lowered):
        return OfficialFuturesFailureClassification(
            category="possible_anti_bot_or_ip_risk_control",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="official endpoint returned HTTP 403/429 style refusal",
            evidence=evidence,
        )
    if "404" in lowered or "not found" in lowered:
        return OfficialFuturesFailureClassification(
            category="official_not_found_or_no_report",
            is_retryable=False,
            suspected_local_ip_risk_control=False,
            summary="official endpoint reports missing daily file or no report",
            evidence=evidence,
        )
    if payload_text and "<html" in payload_text.lower():
        return OfficialFuturesFailureClassification(
            category="unexpected_html_payload",
            is_retryable=True,
            suspected_local_ip_risk_control=True,
            summary="official endpoint returned HTML instead of expected data payload",
            evidence=evidence,
        )
    return OfficialFuturesFailureClassification(
        category="unknown_failure",
        is_retryable=True,
        suspected_local_ip_risk_control=False,
        summary="unclassified official-source failure",
        evidence=evidence,
    )


def _source_interface_for_exchange(exchange: str) -> str:
    return {
        "SHFE": "official_shfe_daily_kx_dat",
        "INE": "official_ine_daily_kx_dat",
        "DCE": "official_dce_day_quotes",
        "CZCE": "official_czce_future_data_daily_txt",
        "GFEX": "official_gfex_ti_day_quotes",
    }.get(exchange, "official_unknown_daily")


def _default_dce_chrome_path() -> str:
    for path in (
        "/opt/google/chrome/chrome",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ):
        if os.path.exists(path):
            return path
    return ""


def _is_official_closed_response(exc: Exception) -> bool:
    text = str(exc).lower()
    return any(
        marker in text
        for marker in (
            "404",
            "not found",
            "futuredataDaily.txt".lower(),
            "no report",
            "non-trading",
        )
    )


def _today_key() -> str:
    return date.today().isoformat()


def _date_key(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value or "").strip()
    if not text:
        raise ValueError("date value is empty")
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    return date.fromisoformat(text[:10]).isoformat()


def _compact_date(value: Any) -> str:
    return _date_key(value).replace("-", "")


def _number(value: Any) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if text in {"", "-", "--"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _first_number(value: Any) -> Optional[float]:
    text = str(value or "").replace(",", "")
    match = re.search(r"[-+]?\d+(?:\.\d+)?", text)
    if not match:
        return None
    return _number(match.group(0))


def _first_text(row: Mapping[str, Any], keys: Iterable[str]) -> str:
    for key in keys:
        value = row.get(key)
        if value not in (None, ""):
            return str(value).strip()
    return ""


def _row_text(row: Mapping[str, Any], keys: Iterable[str]) -> str:
    return " ".join(str(row.get(key) or "") for key in keys)


def _quality_warnings(row: Mapping[str, Any], *, amount_unit: str) -> List[str]:
    warnings: List[str] = []
    if amount_unit == "exchange_reported":
        warnings.append("amount_unit_exchange_reported")
    for field in ("OPENPRICE", "open", "HIGHESTPRICE", "high", "LOWESTPRICE", "low", "CLOSEPRICE", "close"):
        if field in row and str(row.get(field)).strip() in {"", "-", "--"}:
            warnings.append("missing_price_field")
            break
    return sorted(set(warnings))


def _is_official_untraded_empty_ohlc_with_settlement(row: OfficialFuturesContractBar) -> bool:
    """Return whether an official row is a published no-trade settlement print.

    Empty or truncated fetches stay out of this path: volume must be the
    official numeric 0, not a missing field, and close must equal settlement.
    """
    if row.volume != 0.0 or row.open_interest is None:
        return False
    if row.close is None or row.settlement is None:
        return False
    if float(row.close) != float(row.settlement):
        return False
    return row.open is None and row.high is None and row.low is None


def _bar_quality_flag(row: OfficialFuturesContractBar) -> str:
    ignored_warnings = {"amount_unit_exchange_reported"}
    if _is_official_untraded_empty_ohlc_with_settlement(row):
        ignored_warnings = ignored_warnings | {"missing_price_field"}
        material_warnings = {
            warning for warning in row.warnings if warning not in ignored_warnings
        }
        if material_warnings:
            return "partial"
        return "official_untraded_with_settlement"
    material_warnings = {
        warning
        for warning in row.warnings
        if warning not in ignored_warnings
    }
    if material_warnings:
        return "partial"
    prices = [row.open, row.high, row.low, row.close]
    if row.close is None:
        return "missing_close"
    if all(value is not None for value in prices):
        open_value, high_value, low_value, close_value = [float(value) for value in prices]
        if low_value <= open_value <= high_value and low_value <= close_value <= high_value:
            return "ok"
        settlement_value = _number(row.settlement)
        if (
            open_value == 0
            and high_value == 0
            and low_value == 0
            and close_value != 0
            and settlement_value is not None
            and settlement_value == close_value
        ):
            return "official_zero_ohlc_with_settlement"
        return "ohlc_inconsistent"
    return "partial"


def _hash_payload(value: Any) -> str:
    payload = json.dumps(value if value is not None else {}, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
