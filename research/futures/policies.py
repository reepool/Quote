"""Publication policy, ID/date normalization, lifecycle, and metric helpers."""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3

from datetime import (
    date,
    datetime,
    timedelta,
)
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
)
from zoneinfo import (
    ZoneInfo,
    ZoneInfoNotFoundError,
)

from research.futures.constants import (
    DEFAULT_FUTURES_PUBLICATION_POLICY,
    FUTURES_CALENDAR_QUALITY_RANK,
    FUTURES_WRITE_SEMANTIC_DATE_KEYS,
    FUTURES_WRITE_SEMANTIC_ROW_KEYS,
)
if TYPE_CHECKING:
    from research.futures.models import (
        FuturesInstrument,
        FuturesSeries,
    )


def _parse_futures_publication_cutoff(value: str) -> tuple[int, int]:
    try:
        hour_text, minute_text = value.split(":", 1)
        hour = int(hour_text)
        minute = int(minute_text)
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"invalid futures publication cutoff: {value}; expected HH:MM") from exc
    if not 0 <= hour <= 23 or not 0 <= minute <= 59:
        raise ValueError(f"invalid futures publication cutoff: {value}; expected HH:MM")
    return hour, minute


def _load_futures_publication_policy(
    module_cfg: Mapping[str, Any],
) -> tuple[int, Dict[str, Dict[str, str]]]:
    governance_cfg = module_cfg.get("trading_day_governance") or {}
    policy_cfg = governance_cfg.get("publication_policy") or {}
    try:
        lookback_days = int(policy_cfg.get("repair_lookback_days", 5))
    except (TypeError, ValueError) as exc:
        raise ValueError("futures repair_lookback_days must be an integer from 3 through 5") from exc
    if not 3 <= lookback_days <= 5:
        raise ValueError("futures repair_lookback_days must be from 3 through 5")
    configured_exchanges = policy_cfg.get("exchanges") or {}
    result: Dict[str, Dict[str, str]] = {}
    for exchange, defaults in DEFAULT_FUTURES_PUBLICATION_POLICY.items():
        raw = configured_exchanges.get(exchange) or {}
        timezone_name = str(raw.get("timezone") or defaults["timezone"])
        cutoff = str(raw.get("cutoff") or defaults["cutoff"])
        try:
            ZoneInfo(timezone_name)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(
                f"invalid futures publication timezone for {exchange}: {timezone_name}"
            ) from exc
        try:
            _parse_futures_publication_cutoff(cutoff)
        except ValueError as exc:
            raise ValueError(
                f"invalid futures publication cutoff for {exchange}: {cutoff}; expected HH:MM"
            ) from exc
        result[exchange] = {"timezone": timezone_name, "cutoff": cutoff}
    return lookback_days, result


def _futures_publication_context(
    exchange: str,
    policy: Mapping[str, Mapping[str, str]],
    run_at: datetime,
) -> Dict[str, str]:
    exchange_key = str(exchange or "").upper()
    settings = policy.get(exchange_key) or DEFAULT_FUTURES_PUBLICATION_POLICY[exchange_key]
    timezone_name = str(settings["timezone"])
    timezone = ZoneInfo(timezone_name)
    if run_at.tzinfo is None:
        run_at = run_at.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    local_run_at = run_at.astimezone(timezone)
    cutoff = str(settings["cutoff"])
    cutoff_hour, cutoff_minute = _parse_futures_publication_cutoff(cutoff)
    publication_as_of = local_run_at.date()
    if (local_run_at.hour, local_run_at.minute) < (cutoff_hour, cutoff_minute):
        publication_as_of -= timedelta(days=1)
    return {
        "exchange": exchange_key,
        "timezone": timezone_name,
        "publication_cutoff": cutoff,
        "local_run_at": local_run_at.isoformat(),
        "publication_as_of_date": publication_as_of.isoformat(),
    }


def _empty_futures_write_result() -> Dict[str, Any]:
    return {
        "inserted": 0,
        "changed": 0,
        "unchanged": 0,
        "changelog_written": 0,
        **{key: 0 for key in FUTURES_WRITE_SEMANTIC_ROW_KEYS},
        **{key: [] for key in FUTURES_WRITE_SEMANTIC_DATE_KEYS},
    }


def _merge_futures_write_result(target: Dict[str, Any], source: Mapping[str, Any]) -> None:
    for key in (
        "inserted",
        "changed",
        "unchanged",
        "changelog_written",
        *FUTURES_WRITE_SEMANTIC_ROW_KEYS,
    ):
        target[key] = int(target.get(key, 0) or 0) + int(source.get(key, 0) or 0)
    for key in FUTURES_WRITE_SEMANTIC_DATE_KEYS:
        target[key] = sorted(
            {
                str(item)
                for item in list(target.get(key) or []) + list(source.get(key) or [])
                if item
            }
        )


def _futures_publication_cutoff_at(
    trade_date: str,
    *,
    timezone_name: str,
    cutoff: str,
) -> datetime:
    hour, minute = _parse_futures_publication_cutoff(cutoff)
    return datetime.combine(
        date.fromisoformat(_date_key(trade_date)),
        datetime.min.time(),
        tzinfo=ZoneInfo(timezone_name),
    ).replace(hour=hour, minute=minute)


def _stored_futures_bar_is_provisional(
    row: Mapping[str, Any],
    *,
    timezone_name: str,
    cutoff: str,
) -> bool:
    metadata = row.get("metadata")
    if not isinstance(metadata, Mapping):
        try:
            metadata = json.loads(str(row.get("metadata_json") or "{}"))
        except (TypeError, ValueError):
            metadata = {}
    publication_state = str((metadata or {}).get("publication_state") or "").lower()
    if publication_state:
        return publication_state == "provisional"
    if str(row.get("quality_flag") or "").lower() != "partial":
        return False
    try:
        created_at = datetime.fromisoformat(str(row.get("created_at") or ""))
        timezone = ZoneInfo(timezone_name)
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone)
        local_created_at = created_at.astimezone(timezone)
        cutoff_at = _futures_publication_cutoff_at(
            str(row.get("trade_date") or ""),
            timezone_name=timezone_name,
            cutoff=cutoff,
        )
    except (TypeError, ValueError, ZoneInfoNotFoundError):
        return False
    return (
        local_created_at.date().isoformat() == str(row.get("trade_date") or "")
        and local_created_at < cutoff_at
    )


def _provider_metrics_for_exchange(provider: Any, exchange: str) -> Dict[str, float]:
    snapshot = getattr(provider, "snapshot_metrics", None)
    if not callable(snapshot):
        return {}
    return dict((snapshot() or {}).get(str(exchange or "").upper(), {}))


def _metric_delta(before: Dict[str, float], after: Dict[str, float]) -> Dict[str, float]:
    keys = set(before) | set(after)
    return {key: float(after.get(key, 0.0)) - float(before.get(key, 0.0)) for key in keys}


def _json_dumps(value: Any) -> str:
    return json.dumps(value if value is not None else {}, ensure_ascii=False, sort_keys=True)


def _json_loads(value: Optional[str], default: Any) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except Exception:
        return default


def _float_or_none(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _contract_spec_metadata(
    *,
    contract_multiplier: Optional[float],
    tick_size: Optional[float],
    source: str = "",
    quality_flag: str = "",
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {}
    multiplier = _float_or_none(contract_multiplier)
    tick = _float_or_none(tick_size)
    if multiplier is not None:
        payload["contract_multiplier"] = multiplier
    if tick is not None:
        payload["tick_size"] = tick
    if not payload:
        return {}
    if source:
        payload["source"] = source
    if quality_flag:
        payload["quality_flag"] = quality_flag
    return payload


def _contract_spec_from_instrument_metadata(metadata: Mapping[str, Any]) -> Dict[str, Optional[float]]:
    contract_spec = (metadata or {}).get("contract_spec")
    if isinstance(contract_spec, Mapping):
        multiplier = _float_or_none(contract_spec.get("contract_multiplier"))
        tick = _float_or_none(contract_spec.get("tick_size"))
        if multiplier is not None or tick is not None:
            return {
                "contract_multiplier": multiplier,
                "tick_size": tick,
            }
    evidence = (metadata or {}).get("master_discovery_evidence") or (metadata or {}).get("master_governance_evidence") or {}
    if isinstance(evidence, Mapping):
        multiplier = _float_or_none(evidence.get("contract_multiplier"))
        tick = _float_or_none(evidence.get("tick_size"))
        if multiplier is not None or tick is not None:
            return {
                "contract_multiplier": multiplier,
                "tick_size": tick,
            }
    return {"contract_multiplier": None, "tick_size": None}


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


def _normalize_scope_values(value: Any, *, upper: bool = False) -> List[str]:
    if value is None:
        return []
    raw_values: List[Any]
    if isinstance(value, str):
        raw_values = [part.strip() for part in value.split(",")]
    elif isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        raw_values = []
        for item in value:
            if isinstance(item, str) and "," in item:
                raw_values.extend(part.strip() for part in item.split(","))
            else:
                raw_values.append(item)
    else:
        raw_values = [value]
    normalized: List[str] = []
    for item in raw_values:
        text = str(item or "").strip()
        if not text:
            continue
        normalized.append(text.upper() if upper and text.lower() != "all" else text)
    return sorted(dict.fromkeys(normalized))


def make_futures_instrument_id(symbol: str, exchange: str, *, namespace: str = "CNF") -> str:
    symbol_key = str(symbol or "").strip().upper()
    exchange_key = str(exchange or "").strip().upper()
    namespace_key = str(namespace or "CNF").strip().upper()
    if not symbol_key or not exchange_key:
        raise ValueError("symbol and exchange are required for futures instrument id")
    return f"{namespace_key}.{symbol_key}.{exchange_key}"


def make_futures_contract_id(instrument_id: str, exchange_contract_code: str) -> str:
    instrument_key = str(instrument_id or "").strip().upper()
    contract_code = str(exchange_contract_code or "").strip().upper()
    if not instrument_key or not contract_code:
        raise ValueError("instrument_id and exchange_contract_code are required for contract id")
    return f"{instrument_key}.{contract_code}"


def make_futures_series_id(instrument_id: str, series_type: str = "main_continuous") -> str:
    suffix_map = {
        "main_continuous": "main",
        "index_continuous": "index",
        "nearby_continuous": "nearby",
        "spot": "spot",
        "benchmark": "benchmark",
    }
    instrument_key = str(instrument_id or "").strip().upper()
    if not instrument_key:
        raise ValueError("instrument_id is required for series id")
    suffix = suffix_map.get(str(series_type or "").strip(), str(series_type or "").strip() or "main")
    return f"{instrument_key}.{suffix}"


def infer_contract_month(
    exchange_contract_code: str,
    *,
    exchange: Optional[str] = None,
    trade_date: Optional[str] = None,
) -> str:
    text = str(exchange_contract_code or "").strip().upper()
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 4:
        year = int(digits[:2])
        century = 2000 if year < 80 else 1900
        return f"{century + year:04d}-{digits[2:4]}"
    if len(digits) == 3:
        year = int(digits[0])
        if str(exchange or "").strip().upper() == "CZCE" and trade_date:
            try:
                parsed_trade_date = date.fromisoformat(str(trade_date)[:10])
            except ValueError:
                parsed_trade_date = None
            if parsed_trade_date:
                month = int(digits[1:3])
                candidates = [2000 + year, 2010 + year, 2020 + year]
                trade_month_index = parsed_trade_date.year * 12 + parsed_trade_date.month

                def _distance(candidate_year: int) -> int:
                    return abs((candidate_year * 12 + month) - trade_month_index)

                best_year = min(candidates, key=_distance)
                return f"{best_year:04d}-{digits[1:3]}"
        return f"202{year}-{digits[1:3]}"
    return ""


def _hash_payload(value: Any) -> str:
    payload = _json_dumps(value)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    payload = {key: row[key] for key in row.keys()}
    payload.pop("row_version", None)
    return payload


def _next_date(value: str) -> str:
    return (date.fromisoformat(_date_key(value)) + timedelta(days=1)).isoformat()


def _date_range_count(start_date: str, end_date: str) -> int:
    start = date.fromisoformat(_date_key(start_date))
    end = date.fromisoformat(_date_key(end_date))
    if start > end:
        return 0
    return (end - start).days + 1


def _date_key_or_none(value: Any) -> Optional[str]:
    if value in (None, ""):
        return None
    try:
        return _date_key(str(value))
    except Exception:
        return None


def _observed_trade_date_window(metadata: Mapping[str, Any]) -> tuple[Optional[str], Optional[str], int]:
    explicit_first = (
        _date_key_or_none(metadata.get("master_discovery_first_seen_trade_date"))
        or _date_key_or_none(metadata.get("first_observed_trade_date"))
    )
    explicit_last = (
        _date_key_or_none(metadata.get("master_discovery_last_seen_trade_date"))
        or _date_key_or_none(metadata.get("last_observed_trade_date"))
    )
    evidence = metadata.get("master_discovery_evidence") or {}
    raw_dates = (
        evidence.get("observed_trade_dates")
        or metadata.get("observed_trade_dates")
        or []
    )
    observed_dates = sorted({
        date_key
        for date_key in (_date_key_or_none(item) for item in raw_dates)
        if date_key
    })
    if explicit_first or explicit_last:
        return (
            explicit_first or (observed_dates[0] if observed_dates else None),
            explicit_last or (observed_dates[-1] if observed_dates else None),
            len(observed_dates),
        )
    if not observed_dates:
        return None, None, 0
    return observed_dates[0], observed_dates[-1], len(observed_dates)


def _instrument_lifecycle_from_metadata(metadata: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    """Return governed instrument lifecycle metadata without symbol-specific rules."""
    lifecycle = metadata.get("lifecycle") or metadata.get("market_lifecycle") or {}
    if isinstance(lifecycle, Mapping):
        valid_from = (
            _date_key_or_none(lifecycle.get("valid_from"))
            or _date_key_or_none(lifecycle.get("data_available_from"))
            or _date_key_or_none(lifecycle.get("first_observed_trade_date"))
        )
        valid_to = (
            _date_key_or_none(lifecycle.get("valid_to"))
            or _date_key_or_none(lifecycle.get("data_available_to"))
            or _date_key_or_none(lifecycle.get("last_observed_trade_date"))
        )
        if valid_from or valid_to:
            return {
                "status": str(lifecycle.get("status") or lifecycle.get("lifecycle_status") or "governed"),
                "valid_from": valid_from,
                "valid_to": valid_to,
                "source": str(lifecycle.get("source") or "instrument_master_lifecycle"),
                "reason": str(lifecycle.get("reason") or ""),
                "evidence_complete_through": _date_key_or_none(
                    lifecycle.get("evidence_complete_through")
                ),
                "lineage": lifecycle.get("lineage") or {},
            }

    evidence = metadata.get("master_discovery_evidence") or {}
    lineage = evidence.get("product_lineage") or metadata.get("product_lineage") or {}
    first_observed, last_observed, observed_count = _observed_trade_date_window(metadata)
    if not first_observed:
        return None
    if bool(lineage.get("legacy_product") or metadata.get("legacy_product")):
        return {
            "status": "legacy_inactive",
            "valid_from": first_observed,
            "valid_to": last_observed,
            "source": "master_discovery_observed_trade_dates",
            "reason": "legacy_product_successor_lineage",
            "observed_trade_date_count": observed_count,
            "lineage": lineage,
        }
    return {
        "status": "observed_active",
        "valid_from": first_observed,
        "valid_to": None,
        "source": "master_discovery_observed_trade_dates",
        "reason": "first_observed_from_master_governance",
        "observed_trade_date_count": observed_count,
        "lineage": lineage,
    }


def _metadata_with_governed_lifecycle(metadata: Mapping[str, Any]) -> Dict[str, Any]:
    payload = dict(metadata or {})
    if payload.get("lifecycle"):
        return payload
    lifecycle = _instrument_lifecycle_from_metadata(payload)
    if lifecycle:
        payload["lifecycle"] = lifecycle
    return payload


def _metadata_with_observed_contract_lifecycle(
    metadata: Mapping[str, Any],
    *,
    valid_from: Optional[str],
    valid_to: Optional[str],
    governance_end_date: Optional[str],
    contract_count: int = 0,
) -> Dict[str, Any]:
    payload = dict(metadata or {})
    observed_from = _date_key_or_none(valid_from)
    observed_to = _date_key_or_none(valid_to)
    scan_end = _date_key_or_none(governance_end_date)
    if not observed_from and not observed_to:
        return _metadata_with_governed_lifecycle(payload)

    existing_lifecycle = payload.get("lifecycle") if isinstance(payload.get("lifecycle"), Mapping) else {}
    existing_source = str(existing_lifecycle.get("source") or "") if existing_lifecycle else ""
    existing_valid_to = _date_key_or_none(existing_lifecycle.get("valid_to")) if existing_lifecycle else None
    if existing_lifecycle and existing_source not in {
        "master_discovery_observed_trade_dates",
        "futures_contracts_observed_window",
    } and existing_valid_to:
        return payload

    evidence = payload.get("master_discovery_evidence") if isinstance(payload.get("master_discovery_evidence"), Mapping) else {}
    lineage = evidence.get("product_lineage") or payload.get("product_lineage") or {}
    legacy = bool(lineage.get("legacy_product") or payload.get("legacy_product"))
    inactive = bool(observed_to and scan_end and observed_to < scan_end)
    status = "legacy_inactive" if legacy else ("observed_inactive" if inactive else "observed_active")
    payload["lifecycle"] = {
        "status": status,
        "valid_from": observed_from,
        "valid_to": observed_to if (inactive or legacy) else None,
        "evidence_complete_through": scan_end,
        "source": "futures_contracts_observed_window",
        "reason": (
            "legacy_product_successor_lineage"
            if legacy
            else (
                "no_contract_rows_after_last_observed_in_governance_window"
                if inactive
                else "observed_through_governance_window"
            )
        ),
        "observed_trade_date_count": int(contract_count or 0),
        "lineage": lineage,
    }
    return payload


def _series_lifecycle_exclusion(
    series: FuturesSeries,
    target_dates: Sequence[str],
    instrument_by_id: Mapping[str, FuturesInstrument],
) -> Optional[Dict[str, Any]]:
    if not target_dates:
        return None
    instrument = instrument_by_id.get(str(series.instrument_id).upper())
    if instrument is None:
        return None
    lifecycle = _instrument_lifecycle_from_metadata(dict(instrument.metadata or {}))
    if not lifecycle:
        return None
    valid_from = lifecycle.get("valid_from")
    valid_to = lifecycle.get("valid_to")
    target_start = _date_key(min(target_dates))
    target_end = _date_key(max(target_dates))
    if (valid_from and target_end < valid_from) or (valid_to and target_start > valid_to):
        return {
            "status": "lifecycle_skip",
            "reason": "target_window_outside_instrument_lifecycle",
            "instrument_lifecycle": lifecycle,
            "target_start": target_start,
            "target_end": target_end,
        }
    return None


def _series_lifecycle_filter(
    series: FuturesSeries,
    target_dates: Sequence[str],
    instrument_by_id: Mapping[str, FuturesInstrument],
    contract_observed_windows: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> tuple[List[str], Optional[Dict[str, Any]]]:
    if not target_dates:
        return [], None
    instrument_id = str(series.instrument_id).upper()
    instrument = instrument_by_id.get(instrument_id)
    lifecycle = _instrument_lifecycle_from_metadata(dict(instrument.metadata or {})) if instrument else None
    observed_window = contract_observed_windows.get(instrument_id) if contract_observed_windows else None
    observed_lifecycle = None
    if observed_window:
        valid_from = _date_key_or_none(observed_window.get("valid_from"))
        valid_to = _date_key_or_none(observed_window.get("valid_to"))
        if valid_from or valid_to:
            observed_lifecycle = {
                "status": str(observed_window.get("status") or "observed_contract_window"),
                "valid_from": valid_from,
                "valid_to": valid_to,
                "source": str(observed_window.get("source") or "futures_contracts_observed_window"),
                "reason": str(observed_window.get("reason") or "contract_observed_trade_date_window"),
                "contract_count": int(observed_window.get("contract_count") or 0),
            }
    if not lifecycle and observed_lifecycle:
        lifecycle = observed_lifecycle
    elif lifecycle and observed_lifecycle:
        lifecycle_source = str(lifecycle.get("source") or "")
        lifecycle_status = str(lifecycle.get("status") or "")
        lifecycle_valid_to = _date_key_or_none(lifecycle.get("valid_to"))
        observed_valid_to = _date_key_or_none(observed_lifecycle.get("valid_to"))
        if (
            not lifecycle_valid_to
            and observed_valid_to
            and lifecycle_source == "master_discovery_observed_trade_dates"
            and lifecycle_status in {"observed_active", "governed"}
        ):
            lifecycle = {
                **lifecycle,
                "status": "observed_contract_window",
                "valid_to": observed_valid_to,
                "source": observed_lifecycle.get("source"),
                "reason": "contract_observed_window_refines_open_master_lifecycle",
                "contract_count": observed_lifecycle.get("contract_count", 0),
                "metadata_lifecycle": lifecycle,
            }
    if not lifecycle:
        return list(target_dates), None

    valid_from = lifecycle.get("valid_from")
    valid_to = lifecycle.get("valid_to")
    target_start = _date_key(min(target_dates))
    target_end = _date_key(max(target_dates))
    evidence_complete_through = _date_key_or_none(
        lifecycle.get("evidence_complete_through")
    )
    if (
        str(lifecycle.get("source") or "") == "futures_contracts_observed_window"
        and valid_to
        and target_start <= valid_to < target_end
        and (
            not evidence_complete_through
            or evidence_complete_through < target_end
        )
    ):
        return list(target_dates), {
            "status": "weak_lifecycle_ignored",
            "reason": "recent_lifecycle_boundary_lacks_complete_official_evidence",
            "instrument_lifecycle": lifecycle,
            "target_start": target_start,
            "target_end": target_end,
            "original_target_dates": len(target_dates),
            "filtered_target_dates": len(target_dates),
        }
    filtered_dates = [
        item
        for item in target_dates
        if (not valid_from or _date_key(item) >= valid_from)
        and (not valid_to or _date_key(item) <= valid_to)
    ]
    if not filtered_dates:
        return [], {
            "status": "lifecycle_skip",
            "reason": "target_window_outside_instrument_lifecycle",
            "instrument_lifecycle": lifecycle,
            "target_start": target_start,
            "target_end": target_end,
            "original_target_dates": len(target_dates),
            "filtered_target_dates": 0,
        }
    if len(filtered_dates) != len(target_dates):
        return filtered_dates, {
            "status": "lifecycle_clipped",
            "reason": "target_window_clipped_to_instrument_lifecycle",
            "instrument_lifecycle": lifecycle,
            "target_start": target_start,
            "target_end": target_end,
            "filtered_start": filtered_dates[0],
            "filtered_end": filtered_dates[-1],
            "original_target_dates": len(target_dates),
            "filtered_target_dates": len(filtered_dates),
        }
    return filtered_dates, None


def _stddev(values: Sequence[float]) -> float:
    if len(values) < 2:
        return 0.0
    mean_value = sum(values) / len(values)
    variance = sum((value - mean_value) ** 2 for value in values) / (len(values) - 1)
    return math.sqrt(max(variance, 0.0))


def _quality_at_least(actual: str, required: str) -> bool:
    return FUTURES_CALENDAR_QUALITY_RANK.get(str(actual or "missing"), 0) >= FUTURES_CALENDAR_QUALITY_RANK.get(
        str(required or "estimated"),
        1,
    )


def _first_value(row: Dict[str, Any], names: Sequence[str]) -> Any:
    for name in names:
        if name in row:
            return row[name]
    return None


def _quality_flag(
    open_price: Any,
    high: Any,
    low: Any,
    close: Any,
    *,
    settlement: Any = None,
    volume: Any = None,
    open_interest: Any = None,
    amount: Any = None,
) -> str:
    prices = [_float_or_none(value) for value in (open_price, high, low, close)]
    if prices[3] is None:
        return "missing_close"
    if all(value is not None for value in prices):
        open_value, high_value, low_value, close_value = [float(value) for value in prices]
        if not (low_value <= open_value <= high_value and low_value <= close_value <= high_value):
            settlement_value = _float_or_none(settlement)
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
        completeness = [_float_or_none(value) for value in (settlement, volume, open_interest, amount)]
        return "ok" if all(value is not None for value in completeness) else "partial"
    return "partial"
