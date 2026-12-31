"""Compact/expand codec helpers for valuation_history.details_json payloads."""

from __future__ import annotations

import json
from typing import Any, Dict, Optional

VALUATION_HISTORY_DETAILS_COMPACT_VERSION = 2

VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP = {
    "source": "s",
    "source_mode": "sm",
    "input_kind": "k",
    "as_of_date": "d",
    "data_as_of": "da",
    "unit": "u",
    "market_cap": "mc",
    "shares_outstanding": "sh",
    "float_market_cap": "fmc",
    "float_shares": "fsh",
    "resolution": "res",
    "missing_reason": "mr",
}

VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP = {
    "value": "v",
    "numerator": "n",
    "denominator": "d",
    "denominator_fact": "df",
    "report_periods": "rp",
    "availability_dates": "ad",
    "calc_method": "cm",
    "missing_reason": "mr",
    "status": "s",
}


def keep_compact_json_value(value: Any) -> bool:
    """Return True when a value should be preserved in compact JSON payloads."""
    return value is not None and value != [] and value != {}


def map_compact_json_keys(
    value: Dict[str, Any],
    key_map: Dict[str, str],
) -> Dict[str, Any]:
    """Map verbose JSON keys to compact keys, dropping empty values."""
    return {
        compact_key: item
        for source_key, compact_key in key_map.items()
        for item in [value.get(source_key)]
        if keep_compact_json_value(item)
    }


def unmap_compact_json_keys(
    value: Dict[str, Any],
    key_map: Dict[str, str],
) -> Dict[str, Any]:
    """Restore verbose JSON keys from compact keys, dropping empty values."""
    reverse_map = {compact_key: source_key for source_key, compact_key in key_map.items()}
    return {
        source_key: item
        for compact_key, source_key in reverse_map.items()
        for item in [value.get(compact_key)]
        if keep_compact_json_value(item)
    }


def first_metric_numerator(metrics: Dict[str, Any]) -> Optional[Any]:
    """Return the first non-empty metric numerator to share at top level."""
    for metric_detail in metrics.values():
        if not isinstance(metric_detail, dict):
            continue
        numerator = metric_detail.get("numerator")
        if keep_compact_json_value(numerator):
            return numerator
    return None


def compact_metric_detail(
    metric_detail: Dict[str, Any],
    *,
    shared_numerator: Any,
) -> Dict[str, Any]:
    """Compact one valuation metric detail dict."""
    compact = map_compact_json_keys(
        metric_detail,
        VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP,
    )
    compact.pop("s", None)
    if compact.get("n") == shared_numerator:
        compact.pop("n", None)
    return compact


def expand_metric_detail(
    metric_name: str,
    metric_detail: Dict[str, Any],
    *,
    shared_numerator: Any,
) -> Dict[str, Any]:
    """Expand one compact valuation metric detail dict."""
    expanded = unmap_compact_json_keys(
        metric_detail,
        VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP,
    )
    expanded["metric"] = metric_name
    expanded.setdefault("value", None)
    if "numerator" not in expanded and keep_compact_json_value(shared_numerator):
        expanded["numerator"] = shared_numerator
    expanded.setdefault("denominator", None)
    expanded.setdefault("denominator_fact", None)
    expanded.setdefault("report_periods", [])
    expanded.setdefault("availability_dates", [])
    expanded.setdefault("calc_method", None)
    if "missing_reason" not in expanded:
        expanded["missing_reason"] = None
    expanded["status"] = (
        "available"
        if expanded.get("value") is not None and expanded.get("missing_reason") is None
        else "unavailable"
    )
    return expanded


def compact_valuation_history_details_payload(
    value: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Return the compact on-disk valuation-history details representation."""
    if not isinstance(value, dict):
        return {}
    if value.get("v") == VALUATION_HISTORY_DETAILS_COMPACT_VERSION and "m" in value:
        return value

    compact: Dict[str, Any] = {"v": VALUATION_HISTORY_DETAILS_COMPACT_VERSION}
    top_level_map = {
        "valuation_scope": "vs",
        "missing_reason": "mr",
        "report_period": "rp",
        "latest_financial_report_period": "rp",
        "latest_financial_available_date": "lad",
        "shares_outstanding": "sh",
        "float_market_cap": "fmc",
        "revenue": "rev",
        "net_income": "ni",
        "equity": "eq",
    }
    for source_key, compact_key in top_level_map.items():
        if compact_key in compact:
            continue
        item = value.get(source_key)
        if keep_compact_json_value(item):
            compact[compact_key] = item

    valuation_input = value.get("valuation_input")
    if isinstance(valuation_input, dict):
        compact_input = map_compact_json_keys(
            valuation_input,
            VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP,
        )
        if compact_input:
            compact["vi"] = compact_input

    metrics = value.get("metrics")
    if isinstance(metrics, dict):
        compact_metrics: Dict[str, Dict[str, Any]] = {}
        shared_numerator = first_metric_numerator(metrics)
        if keep_compact_json_value(shared_numerator):
            compact["mc"] = shared_numerator
        for metric_name, metric_detail in metrics.items():
            if not isinstance(metric_detail, dict):
                continue
            compact_metric = compact_metric_detail(
                metric_detail,
                shared_numerator=shared_numerator,
            )
            if compact_metric:
                compact_metrics[str(metric_name)] = compact_metric
        if compact_metrics:
            compact["m"] = compact_metrics

    if set(compact) == {"v"}:
        return value
    return compact


def expand_valuation_history_details_payload(value: Dict[str, Any]) -> Dict[str, Any]:
    """Expand compact valuation-history details for existing read APIs."""
    if value.get("v") != VALUATION_HISTORY_DETAILS_COMPACT_VERSION:
        return value

    expanded: Dict[str, Any] = {}
    reverse_top_level_map = {
        "vs": "valuation_scope",
        "mr": "missing_reason",
        "rp": "report_period",
        "lad": "latest_financial_available_date",
        "sh": "shares_outstanding",
        "fmc": "float_market_cap",
        "rev": "revenue",
        "ni": "net_income",
        "eq": "equity",
    }
    for compact_key, source_key in reverse_top_level_map.items():
        item = value.get(compact_key)
        if keep_compact_json_value(item):
            expanded[source_key] = item
    if "rp" in value:
        expanded["latest_financial_report_period"] = value.get("rp")

    valuation_input = value.get("vi")
    if isinstance(valuation_input, dict):
        expanded["valuation_input"] = unmap_compact_json_keys(
            valuation_input,
            VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP,
        )

    metrics = value.get("m")
    if isinstance(metrics, dict):
        expanded_metrics: Dict[str, Dict[str, Any]] = {}
        for metric_name, metric_detail in metrics.items():
            if not isinstance(metric_detail, dict):
                continue
            expanded_metrics[str(metric_name)] = expand_metric_detail(
                str(metric_name),
                metric_detail,
                shared_numerator=value.get("mc"),
            )
        expanded["metrics"] = expanded_metrics

    return expanded


def valuation_history_details_json(value: Dict[str, Any]) -> str:
    """Serialize valuation-history details in compact JSON form."""
    compacted = compact_valuation_history_details_payload(value)
    return json.dumps(
        compacted,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def deserialize_valuation_json(value: Optional[str]) -> Optional[Dict[str, Any]]:
    """Deserialize JSON and expand compact valuation-history details dicts."""
    if not value:
        return None
    data = json.loads(value)
    if isinstance(data, dict):
        return expand_valuation_history_details_payload(data)
    return data
