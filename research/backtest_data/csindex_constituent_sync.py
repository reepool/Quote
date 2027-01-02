"""Official CSIndex constituent and weight sync into ``BacktestQuoteStore``.

Reads target indexes declaratively from
``config_manager.get_settings().policies.market_benchmarks.csindex_constituent_indexes()``
(zero hardcoded index codes) and persists immutable snapshots, normalized members,
weights, and validity revisions idempotently.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from research.backtest_data.quote_store import BacktestQuoteStore

logger = logging.getLogger(__name__)

_CONS_SOURCE_PROFILE = "csindex_official_constituents.v1"
_WEIGHT_SOURCE_PROFILE = "csindex_official_weights.v1"


def _load_csindex_targets(
    index_ids: Optional[Sequence[str]] = None,
) -> Dict[str, Dict[str, Any]]:
    from utils.config_manager import config_manager

    policy = getattr(config_manager.get_settings().policies, "market_benchmarks", None)
    if policy is None:
        return {}
    configured = policy.csindex_constituent_indexes()
    if not index_ids:
        return configured
    wanted = {str(x).strip().upper() for x in index_ids}
    return {k: v for k, v in configured.items() if k.upper() in wanted}


def _coerce_rows(raw: Any) -> List[Dict[str, Any]]:
    if raw is None:
        return []
    if hasattr(raw, "to_dict") and hasattr(raw, "empty"):
        if bool(getattr(raw, "empty", True)):
            return []
        return [dict(r) for r in raw.to_dict(orient="records") if isinstance(r, Mapping)]
    if isinstance(raw, Iterable) and not isinstance(raw, (str, bytes, Mapping)):
        return [dict(r) for r in raw if isinstance(r, Mapping)]
    return []


def _normalize_date(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.strftime("%Y-%m-%d")
    if isinstance(raw, date):
        return raw.isoformat()
    text = str(raw).strip()
    if not text:
        return None
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def _normalize_constituent_id(code_raw: Any, exchange_raw: Any = None) -> Optional[str]:
    if code_raw is None:
        return None
    digits = "".join(ch for ch in str(code_raw).strip() if ch.isdigit())
    if not digits:
        return None
    code = digits.zfill(6) if len(digits) <= 6 else digits[-6:]
    ex = str(exchange_raw or "").strip().upper()
    if ex in {"上海证券交易所", "SSE", "SH"} or "上海" in ex:
        suffix = "SH"
    elif ex in {"深圳证券交易所", "SZSE", "SZ"} or "深圳" in ex:
        suffix = "SZ"
    elif ex in {"北京证券交易所", "BSE", "BJ"} or "北京" in ex:
        suffix = "BJ"
    elif code.startswith("6"):
        suffix = "SH"
    elif code.startswith(("0", "3")):
        suffix = "SZ"
    elif code.startswith(("4", "8", "9")):
        suffix = "BJ"
    else:
        return None
    return f"{code}.{suffix}"


def _safe_float(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(value) or math.isinf(value)) else value


def _member_hash(members: Sequence[Mapping[str, Any]]) -> str:
    compact = [
        {
            "constituent_instrument_id": m["constituent_instrument_id"],
            "weight": m["weight"],
        }
        for m in sorted(members, key=lambda item: str(item["constituent_instrument_id"]))
    ]
    encoded = json.dumps(compact, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _normalize_csindex_members(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    expect_weights: bool,
) -> tuple[Optional[str], List[Dict[str, Any]]]:
    effective_dates: List[str] = []
    members_by_id: Dict[str, Dict[str, Any]] = {}
    for row in raw_rows:
        eff = _normalize_date(row.get("日期") or row.get("date"))
        if eff:
            effective_dates.append(eff)
        code = row.get("成分券代码") or row.get("constituent_code") or row.get("symbol")
        exchange = row.get("交易所") or row.get("exchange")
        inst_id = _normalize_constituent_id(code, exchange)
        if not inst_id:
            continue
        weight = _safe_float(row.get("权重") if expect_weights else None)
        members_by_id[inst_id] = {
            "member_row_id": inst_id,
            "constituent_instrument_id": inst_id,
            "source_symbol": str(code).strip().zfill(6),
            "weight": weight,
            "inclusion_metadata": {
                "name": str(row.get("成分券名称") or row.get("name") or "").strip(),
                "exchange": str(exchange or "").strip(),
            },
            "quality": {
                "weight_readiness": "ready" if weight is not None else "deferred",
            },
        }
    effective_date = max(effective_dates) if effective_dates else None
    members = [members_by_id[k] for k in sorted(members_by_id)]
    return effective_date, members


def _default_cons_fetcher(symbol: str) -> Any:
    import akshare as ak  # type: ignore

    return ak.index_stock_cons_csindex(symbol=symbol)


def _default_weight_fetcher(symbol: str) -> Any:
    import akshare as ak  # type: ignore

    return ak.index_stock_cons_weight_csindex(symbol=symbol)


def _persist_snapshot(
    store: BacktestQuoteStore,
    *,
    index_id: str,
    effective_date: str,
    members: List[Dict[str, Any]],
    source_profile: str,
    has_weights: bool,
    min_members: Optional[int],
    max_members: Optional[int],
    dry_run: bool,
) -> Dict[str, Any]:
    count = len(members)
    if min_members is not None and count < min_members:
        return {
            "status": "rejected_guardrail",
            "reason": f"member_count_below_min:{count}<{min_members}",
            "member_count": count,
        }
    if max_members is not None and count > max_members:
        return {
            "status": "rejected_guardrail",
            "reason": f"member_count_above_max:{count}>{max_members}",
            "member_count": count,
        }
    if dry_run:
        return {
            "status": "dry_run",
            "effective_date": effective_date,
            "member_count": count,
            "source_profile": source_profile,
        }

    mhash = _member_hash(members)
    short_tag = "wt" if has_weights else "mem"
    clean_idx = index_id.replace(".", "")
    snapshot_id = f"csidx_{clean_idx}_{effective_date}_{short_tag}_{mhash[:12]}"
    validity_id = f"csval_{clean_idx}_{effective_date}_{short_tag}_{mhash[:12]}"
    available_at = f"{effective_date}T18:00:00+08:00"
    snapshot = {
        "snapshot_id": snapshot_id,
        "revision_id": snapshot_id,
        "index_instrument_id": index_id,
        "effective_date": effective_date,
        "reference_date": effective_date,
        "available_at": available_at,
        "availability_quality": "official_snapshot_observation",
        "source": "csindex",
        "source_profile": source_profile,
        "artifact_hash": mhash,
        "weight_unit": "percent" if has_weights else None,
        "completeness_state": "complete",
        "validity_basis": "csindex_official_snapshot",
    }
    validity = {
        "validity_revision_id": validity_id,
        "valid_from": effective_date,
        "valid_to_exclusive": None,
        "decision_available_at": available_at,
        "availability_quality": "official_snapshot_observation",
        "basis": "csindex_official_snapshot",
        "evidence": {"member_count": count, "source_profile": source_profile},
        "input_snapshot_ids": [snapshot_id],
    }
    snap_res = store.upsert_index_snapshot(snapshot=snapshot, members=members)
    val_res = store.append_index_validity(snapshot_id=snapshot_id, validity=validity)
    return {
        "status": "ok",
        "snapshot_status": snap_res["status"],
        "validity_status": val_res["status"],
        "snapshot_id": snapshot_id,
        "validity_revision_id": validity_id,
        "effective_date": effective_date,
        "member_count": count,
        "source_profile": source_profile,
    }


def sync_csindex_constituents(
    quotes_db_path: str | Path,
    *,
    index_ids: Optional[Sequence[str]] = None,
    include_weights: bool = True,
    cons_fetcher: Optional[Callable[[str], Any]] = None,
    weight_fetcher: Optional[Callable[[str], Any]] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Sync configured CSIndex official constituents and weights into ``quotes.db``."""
    targets = _load_csindex_targets(index_ids)
    store = BacktestQuoteStore(Path(quotes_db_path))
    if not dry_run:
        store.initialize()

    snapshots_inserted = 0
    snapshots_unchanged = 0
    validity_inserted = 0
    validity_unchanged = 0
    per_index: Dict[str, Dict[str, Any]] = {}
    errors: List[str] = []

    cons_fn = cons_fetcher or _default_cons_fetcher
    weight_fn = weight_fetcher or _default_weight_fetcher

    for index_id, meta in targets.items():
        symbol = index_id.split(".", 1)[0]
        min_members = meta.get("minimum_members")
        max_members = meta.get("maximum_members")
        entry_res: Dict[str, Any] = {"membership": None, "weights": None}

        try:
            raw_cons = _coerce_rows(cons_fn(symbol))
            eff_date, members = _normalize_csindex_members(raw_cons, expect_weights=False)
            if eff_date and members:
                res = _persist_snapshot(
                    store,
                    index_id=index_id,
                    effective_date=eff_date,
                    members=members,
                    source_profile=_CONS_SOURCE_PROFILE,
                    has_weights=False,
                    min_members=min_members,
                    max_members=max_members,
                    dry_run=dry_run,
                )
                entry_res["membership"] = res
                if res.get("snapshot_status") == "inserted":
                    snapshots_inserted += 1
                elif res.get("snapshot_status") == "unchanged":
                    snapshots_unchanged += 1
                if res.get("validity_status") == "inserted":
                    validity_inserted += 1
                elif res.get("validity_status") == "unchanged":
                    validity_unchanged += 1
                if res.get("status") == "rejected_guardrail":
                    errors.append(f"{index_id}:membership:{res.get('reason')}")
            else:
                entry_res["membership"] = {"status": "empty", "member_count": 0}
        except Exception as exc:
            logger.warning("[CSIndexSync] membership failed for %s: %s", index_id, exc)
            entry_res["membership"] = {"status": "error", "error": str(exc)}
            errors.append(f"{index_id}:membership:{exc}")

        if include_weights:
            try:
                raw_wt = _coerce_rows(weight_fn(symbol))
                eff_date, members = _normalize_csindex_members(raw_wt, expect_weights=True)
                has_any_weight = any(m.get("weight") is not None for m in members)
                if eff_date and members and has_any_weight:
                    res = _persist_snapshot(
                        store,
                        index_id=index_id,
                        effective_date=eff_date,
                        members=members,
                        source_profile=_WEIGHT_SOURCE_PROFILE,
                        has_weights=True,
                        min_members=min_members,
                        max_members=max_members,
                        dry_run=dry_run,
                    )
                    entry_res["weights"] = res
                    if res.get("snapshot_status") == "inserted":
                        snapshots_inserted += 1
                    elif res.get("snapshot_status") == "unchanged":
                        snapshots_unchanged += 1
                    if res.get("validity_status") == "inserted":
                        validity_inserted += 1
                    elif res.get("validity_status") == "unchanged":
                        validity_unchanged += 1
                    if res.get("status") == "rejected_guardrail":
                        errors.append(f"{index_id}:weights:{res.get('reason')}")
                else:
                    entry_res["weights"] = {"status": "empty", "member_count": len(members)}
            except Exception as exc:
                logger.warning("[CSIndexSync] weights failed for %s: %s", index_id, exc)
                entry_res["weights"] = {"status": "error", "error": str(exc)}
                errors.append(f"{index_id}:weights:{exc}")

        per_index[index_id] = entry_res

    status = "dry_run" if dry_run else ("partial" if errors and (snapshots_inserted or snapshots_unchanged) else ("failed" if errors else "success"))
    return {
        "status": status,
        "indexes_processed": len(targets),
        "snapshots_inserted": snapshots_inserted,
        "snapshots_unchanged": snapshots_unchanged,
        "validity_inserted": validity_inserted,
        "validity_unchanged": validity_unchanged,
        "per_index": per_index,
        "errors": errors,
    }


__all__ = [
    "sync_csindex_constituents",
]
