"""Pure domain policies and shared helpers for corporate actions.

Zero heavy imports (no pandas, requests, baostock, pytdx, akshare, yfinance,
fastapi, or sqlalchemy). Reuses ``utils.code_utils.InstrumentKey``.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from utils.code_utils import InstrumentKey, try_parse_instrument_key

SINA_FACTOR_SNAPSHOT_SERIES = "sina_hfq_factor_snapshot_v1"
SINA_FACTOR_SOURCE_PROFILE = "sina_hfq_factor"
SINA_FACTOR_STATUS_SOURCE = "sina_hfq_factor"

A_SHARE_EXCHANGES = frozenset({"SSE", "SZSE", "BSE"})
CNINFO_CANONICAL_EXCHANGES = frozenset({"SSE", "SZSE"})
HKEX_EXCHANGE = "HKEX"

DEFAULT_CANONICAL_SERIES_VERSION = "a_share_cninfo_primary_v1"
LEGACY_CANONICAL_SERIES_VERSION = "a_share_event_product_v1"

COMPOSITE_DATASET = "baostock_sina_composite"
CANONICAL_DATASET = "canonical"
LEGACY_DATASET = "legacy"
SUPPORTED_READ_DATASETS = frozenset(
    {CANONICAL_DATASET, LEGACY_DATASET, COMPOSITE_DATASET}
)

AUTHORITATIVE_SOURCE_PRIORITY: Dict[str, Tuple[str, ...]] = {
    "SSE": ("cninfo", "tdx_xdxr", "baostock_sina_composite"),
    "SZSE": ("cninfo", "tdx_xdxr", "baostock_sina_composite"),
    "BSE": ("akshare", "tdx_xdxr", "baostock"),
    "HKEX": ("hkex", "yfinance", "akshare"),
}

ASYMMETRIC_APPROVAL_CLASSIFICATION = "approved_asymmetric"
CNINFO_OPERATOR_APPROVAL_CLASSIFICATION = "approved_cninfo_operator"
CNINFO_OPERATOR_PASSTHROUGH_POLICY = "cninfo_operator_attested_passthrough_v1"
OFFICIAL_REFERENCE_PRICE_BASIS = "official_reference_price"

_XD_XR_KEYWORDS = (
    "除权",
    "除息",
    "分红",
    "派息",
    "转增",
    "送股",
    "配股",
    "权益分派",
)
_NON_XDXR_EXCLUSION_KEYWORDS = (
    "回购",
    "激励",
    "注销",
    "减持",
    "质押",
    "增持",
    "股东大会",
)


def date_text(value: Any) -> Optional[str]:
    """Format a date/datetime/ISO string as ``YYYY-MM-DD`` or ``None``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    return text[:10] if text else None


def date_from_any(value: Any) -> Optional[date]:
    """Parse a date/datetime/ISO string into ``date``, or ``None`` on failure."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.fromisoformat(str(value)[:10]).date()
    except (TypeError, ValueError):
        return None


def parse_instrument_key_safe(instrument_id: str) -> Optional[InstrumentKey]:
    """Normalize an instrument ID via ``utils.code_utils.try_parse_instrument_key``."""
    return try_parse_instrument_key(str(instrument_id or "").strip())


def is_a_share_canonical_instrument(instrument_id: str) -> bool:
    """Return True for SSE/SZSE A-shares covered by canonical CNInfo series.

    Preserves the exact exclusion rule:
    - ``*.SH`` excluding B-share ``900*``
    - ``*.SZ`` excluding B-share ``200*``
    - Excludes BSE (``.BJ``), HKEX (``.HK``), US (``.US``), and indices.
    """
    normalized = str(instrument_id or "").strip().upper()
    if not normalized or "." not in normalized:
        return False
    symbol = normalized.rsplit(".", 1)[0]
    return (
        normalized.endswith(".SH") and not symbol.startswith("900")
    ) or (
        normalized.endswith(".SZ") and not symbol.startswith("200")
    )


def select_authoritative_source_order(exchange: str) -> Tuple[str, ...]:
    """Return the authoritative adjustment-factor source order for an exchange."""
    key = parse_instrument_key_safe(f"000001.{exchange}")
    ex_upper = key.exchange if key is not None else str(exchange or "").strip().upper()
    return AUTHORITATIVE_SOURCE_PRIORITY.get(
        ex_upper, ("akshare", "yfinance")
    )


def resolve_factor_read_dataset_policy(
    requested_dataset: str,
    *,
    instrument_id: str,
    activation_error: Optional[str] = None,
) -> Dict[str, Any]:
    """Resolve effective read routing for a single instrument."""
    normalized_request = str(requested_dataset or LEGACY_DATASET).strip().lower()
    if normalized_request not in SUPPORTED_READ_DATASETS:
        raise ValueError(
            f"unsupported adjustment-factor read dataset: {normalized_request}"
        )
    uses_a_share_canonical = is_a_share_canonical_instrument(instrument_id)
    err = str(activation_error or "").strip()
    if normalized_request == CANONICAL_DATASET and err:
        return {
            "requested_dataset": normalized_request,
            "actual_dataset": normalized_request,
            "uses_a_share_canonical": uses_a_share_canonical,
            "route": "activation_error",
            "availability_error": f"canonical factor activation is invalid: {err}",
        }
    if normalized_request == CANONICAL_DATASET and not uses_a_share_canonical:
        return {
            "requested_dataset": normalized_request,
            "actual_dataset": COMPOSITE_DATASET,
            "uses_a_share_canonical": False,
            "route": "non_a_share_composite",
            "availability_error": None,
        }
    if normalized_request == CANONICAL_DATASET:
        return {
            "requested_dataset": normalized_request,
            "actual_dataset": CANONICAL_DATASET,
            "uses_a_share_canonical": True,
            "route": "a_share_canonical",
            "availability_error": None,
        }
    return {
        "requested_dataset": normalized_request,
        "actual_dataset": normalized_request,
        "uses_a_share_canonical": uses_a_share_canonical,
        "route": "legacy_direct",
        "availability_error": None,
    }


def is_asymmetric_review_approval(review_payload: Mapping[str, Any]) -> bool:
    """Return True if a review payload represents an asymmetric/operator override."""
    classification = str(
        review_payload.get("approval_classification") or ""
    ).strip().lower()
    resolution_policy = str(
        review_payload.get("resolution_policy") or ""
    ).strip().lower()
    return (
        classification == ASYMMETRIC_APPROVAL_CLASSIFICATION
        or (
            classification == CNINFO_OPERATOR_APPROVAL_CLASSIFICATION
            and resolution_policy == CNINFO_OPERATOR_PASSTHROUGH_POLICY
        )
        or "asymmetric" in resolution_policy
    )


def is_reference_price_factor_basis(factor_row: Mapping[str, Any]) -> bool:
    """Return True when a factor row uses the official reference-price basis."""
    basis = str(factor_row.get("factor_basis") or "").strip().lower()
    return basis == OFFICIAL_REFERENCE_PRICE_BASIS


def classify_xdxr_announcement_triage(
    title: str,
    *,
    has_xdxr_event: bool = False,
    has_implementation_terms: bool = False,
) -> str:
    """Lightweight deterministic triage label for XD/XR announcement routing.

    Returns one of: ``xdxr_relevant``, ``needs_llm_review``, or ``non_xdxr``.
    """
    text = str(title or "").strip()
    if has_xdxr_event or has_implementation_terms:
        return "xdxr_relevant"
    if not text:
        return "needs_llm_review"
    contains_xdxr = any(keyword in text for keyword in _XD_XR_KEYWORDS)
    contains_exclusion = any(
        keyword in text for keyword in _NON_XDXR_EXCLUSION_KEYWORDS
    )
    if contains_xdxr and not contains_exclusion:
        return "xdxr_relevant"
    if contains_xdxr and contains_exclusion:
        return "needs_llm_review"
    if contains_exclusion:
        return "non_xdxr"
    return "needs_llm_review"


def corporate_action_report_periods(
    start_date: date,
    end_date: date,
) -> List[str]:
    """Return annual and interim report periods that can produce ex-dates."""
    return [
        f"{year}{suffix}"
        for year in range(max(1990, start_date.year - 1), end_date.year + 1)
        for suffix in ("0630", "1231")
        if date(year, int(suffix[:2]), int(suffix[2:])) <= end_date
    ]


def build_ex_dividend_report_periods(target_dates: Iterable[Any]) -> List[str]:
    """Return quarterly/annual report periods <= max target date for AkShare discovery."""
    normalized = [
        parsed
        for raw_date in target_dates
        if raw_date is not None
        if (parsed := date_from_any(raw_date)) is not None
    ]
    if not normalized:
        return []
    max_target_date = max(normalized)
    years = sorted({d.year for d in normalized})
    return sorted({
        period
        for year in years
        for period in (
            f"{year - 1}1231",
            f"{year}0331",
            f"{year}0630",
            f"{year}0930",
            f"{year}1231",
        )
        if datetime.strptime(period, "%Y%m%d").date() <= max_target_date
    })


def build_tdx_raw_event_row(
    instrument_id: str,
    event: Mapping[str, Any],
) -> Optional[Dict[str, Any]]:
    """Convert one raw TDX XDXR event into the audit-table contract."""
    ex_date = date_from_any(event.get("date") or event.get("ex_date"))
    if ex_date is None:
        return None
    return {
        "instrument_id": instrument_id,
        "ex_date": datetime.combine(ex_date, datetime.min.time()),
        "factor": 1.0,
        "cumulative_factor": 1.0,
        "pre_close": 0.0,
        "fenhong": float(event.get("fenhong", 0.0) or 0.0),
        "songzhuangu": float(event.get("songzhuangu", 0.0) or 0.0),
        "peigu": float(event.get("peigu", 0.0) or 0.0),
        "peigujia": float(event.get("peigujia", 0.0) or 0.0),
        "validation_result": "pending_factor_missing_pre_close",
        "conflict_reason": "missing_pre_close",
        "source": "tdx_xdxr",
    }
