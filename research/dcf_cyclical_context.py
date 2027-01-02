"""Shared Shenwan index-code resolver and cyclical commodity DCF context helper.

Extracted from ``research/dcf_context_assembler.py`` to keep domain services
cohesive and under the 1,350-line ceiling while giving Beta and relative
valuation a single PIT-safe Shenwan level resolver.
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

LEVEL_INDEX_TYPES: Dict[int, Tuple[str, ...]] = {
    1: ("一级行业",),
    2: ("二级行业",),
    3: ("三级行业",),
}
_FIELD_TO_LEVEL: Dict[str, int] = {
    "sw_l1_code": 1,
    "sw_l2_code": 2,
    "sw_l3_code": 3,
}


def _strip_sw_suffix(name: str) -> str:
    return (
        str(name or "")
        .replace("Ⅲ", "")
        .replace("Ⅱ", "")
        .replace("II", "")
        .strip()
    )


def _resolve_target_level(target_level: int, benchmark_field: Optional[str]) -> int:
    if benchmark_field:
        mapped = _FIELD_TO_LEVEL.get(str(benchmark_field).strip())
        if mapped is not None:
            return mapped
    return int(target_level) if int(target_level) in LEVEL_INDEX_TYPES else 2


def lookup_sw_index_code_by_name(
    storage: Any,
    names: Sequence[str] | str,
    *,
    target_level: int = 2,
    as_of_date: Optional[str] = None,
) -> Optional[str]:
    """Resolve one unambiguous Shenwan index code from ``industry_index_analysis_daily``.

    Filters strictly by ``index_type`` (when column exists) and ``trade_date <= as_of_date``
    (when provided and column exists), prefers exact name match before stripped-suffix match,
    and fails closed (``None``) when multiple distinct codes tie at the winning tier.
    """
    if storage is None or not hasattr(storage, "get_connection"):
        return None
    name_list = (
        [names] if isinstance(names, str) else [str(n) for n in names if n]
    )
    cleaned_names = [n.strip() for n in dict.fromkeys(name_list) if n and n.strip()]
    if not cleaned_names:
        return None

    level = int(target_level) if int(target_level) in LEVEL_INDEX_TYPES else 2
    index_types = LEVEL_INDEX_TYPES[level]
    cutoff = str(as_of_date)[:10] if as_of_date else None

    with storage.get_connection() as conn:
        if hasattr(storage, "_apply_pragmas"):
            try:
                storage._apply_pragmas(conn)
            except Exception:
                pass
        has_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='industry_index_analysis_daily'"
        ).fetchone()
        if not has_table:
            return None
        cols = {
            str(r[1])
            for r in conn.execute("PRAGMA table_info(industry_index_analysis_daily)").fetchall()
        }
        has_index_type = "index_type" in cols
        has_trade_date = "trade_date" in cols

        base_filters: List[str] = []
        base_params: List[Any] = []
        if has_index_type:
            placeholders = ",".join("?" for _ in index_types)
            base_filters.append(f"index_type IN ({placeholders})")
            base_params.extend(index_types)
        if cutoff and has_trade_date:
            base_filters.append("substr(trade_date, 1, 10) <= ?")
            base_params.append(cutoff)

        where_prefix = (" AND ".join(base_filters) + " AND ") if base_filters else ""

        for nm in cleaned_names:
            # Tier 1: exact name match at required SW level & PIT cutoff
            rows = conn.execute(
                f"SELECT DISTINCT sw_index_code FROM industry_index_analysis_daily "
                f"WHERE {where_prefix}sw_index_name = ? AND sw_index_code IS NOT NULL AND sw_index_code != ''",
                [*base_params, nm],
            ).fetchall()
            codes = sorted({str(r[0]).strip() for r in rows if r and r[0]})
            if len(codes) == 1:
                return codes[0]
            if len(codes) > 1:
                return None

            # Tier 2: stripped-suffix match at required SW level & PIT cutoff
            norm = _strip_sw_suffix(nm)
            if norm:
                rows = conn.execute(
                    f"SELECT DISTINCT sw_index_code FROM industry_index_analysis_daily "
                    f"WHERE {where_prefix}"
                    f"TRIM(REPLACE(REPLACE(REPLACE(sw_index_name, 'Ⅲ', ''), 'Ⅱ', ''), 'II', '')) = ? "
                    f"AND sw_index_code IS NOT NULL AND sw_index_code != ''",
                    [*base_params, norm],
                ).fetchall()
                codes = sorted({str(r[0]).strip() for r in rows if r and r[0]})
                if len(codes) == 1:
                    return codes[0]
                if len(codes) > 1:
                    return None
    return None


def _extract_alias_and_walk_code(
    industry_membership: Dict[str, Any],
    level: int,
    benchmark_field: Optional[str],
) -> Tuple[Optional[str], str]:
    alias_key = f"sw_l{level}_index_code"
    explicit_alias = str(industry_membership.get(alias_key) or "").strip()
    if explicit_alias:
        return explicit_alias, ""
    start_code = str(
        industry_membership.get(str(benchmark_field or ""))
        or industry_membership.get("mapped_industry_code")
        or industry_membership.get("official_industry_code")
        or industry_membership.get(f"sw_l{level}_code")
        or industry_membership.get("sw_l3_code")
        or industry_membership.get("sw_l2_code")
        or industry_membership.get("sw_l1_code")
        or ""
    ).strip()
    return None, start_code


async def resolve_sw_index_code(
    storage: Any,
    industry_membership: Optional[Dict[str, Any]],
    *,
    target_level: int = 2,
    benchmark_field: Optional[str] = None,
    as_of_date: Optional[str] = None,
    to_thread: Optional[Callable[..., Awaitable[Any]]] = None,
) -> Optional[str]:
    """Single authoritative PIT-safe Shenwan index code resolver shared across modules."""
    if not isinstance(industry_membership, dict) or storage is None:
        return None
    run_thread = to_thread or asyncio.to_thread
    level = _resolve_target_level(target_level, benchmark_field)
    explicit_alias, start_code = _extract_alias_and_walk_code(
        industry_membership, level, benchmark_field
    )
    if explicit_alias:
        return explicit_alias

    node_name: Optional[str] = None
    if start_code and hasattr(storage, "list_industry_taxonomy_records"):
        taxonomy_system = str(industry_membership.get("taxonomy_system") or "sw")
        taxonomy_version = str(industry_membership.get("taxonomy_version") or "")
        current_code = start_code
        seen_codes: set[str] = set()
        while current_code and current_code not in seen_codes:
            seen_codes.add(current_code)
            rows = await run_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=taxonomy_system,
                taxonomy_version=taxonomy_version,
                industry_code=current_code,
                active_only=False,
                limit=1,
            )
            if not rows:
                break
            node = rows[0] or {}
            node_level = int(node.get("industry_level") or 0)
            if node_level == level or (node_level == 0 and current_code == start_code):
                alias = str(node.get("sw_index_code") or "").strip()
                if alias:
                    return alias
                node_name = str(node.get("industry_name") or "").strip() or None
                if node_level == level:
                    break
            parent_code = str(node.get("parent_code") or "").strip()
            if not parent_code or node_level <= level:
                break
            current_code = parent_code

    level_name = industry_membership.get(f"sw_l{level}_name")
    names = [str(n).strip() for n in dict.fromkeys([node_name, level_name]) if n and str(n).strip()]
    if not names:
        return None
    return await run_thread(
        lookup_sw_index_code_by_name,
        storage,
        names,
        target_level=level,
        as_of_date=as_of_date,
    )


async def resolve_cyclical_commodity_context(
    instrument_id: str,
    *,
    valuation_date: str,
    business_profile_context: Optional[Dict[str, Any]],
    futures_db_path: Optional[str] = None,
    candidate_db_paths: Sequence[Path] = (),
    lookback_years: int = 5,
    allow_derived: bool = False,
    to_thread: Optional[Callable[..., Awaitable[Any]]] = None,
) -> Optional[Dict[str, Any]]:
    """Compute PIT commodity price percentile context for ``cyclical_fcff_midcycle.v1``."""
    if not isinstance(business_profile_context, dict):
        return None
    run_thread = to_thread or asyncio.to_thread
    approved_maps = [
        m
        for m in (business_profile_context.get("executable_exposure_mappings") or [])
        if isinstance(m, dict)
        and m.get("price_series_id")
        and m.get("review_status") == "approved"
    ]
    raw_maps = list(approved_maps)
    if allow_derived:
        raw_maps.extend(
            m
            for m in (business_profile_context.get("candidate_exposures") or [])
            if isinstance(m, dict)
            and m.get("review_status") == "derived_from_v3_profile"
            and m.get("evidence_id")
            and m.get("price_series_id")
        )
        raw_maps.extend(
            m
            for m in (business_profile_context.get("executable_exposure_mappings") or [])
            if isinstance(m, dict)
            and m.get("review_status") == "derived_from_v3_profile"
            and m.get("price_series_id")
        )
    if not raw_maps:
        return None

    ranked_maps = sorted(
        raw_maps,
        key=lambda m: (
            0 if m.get("review_status") == "approved" else 1,
            0 if str(m.get("exposure_role") or "") == "revenue" else 1,
            -(float(m.get("confidence") or 0.0)),
            -(int(m.get("mention_count") or 0)),
            str(m.get("exposure_id") or ""),
        ),
    )
    lead_cid = str(ranked_maps[0].get("commodity_id") or "").strip()
    if lead_cid:
        lead_tier = ranked_maps[0].get("review_status")
        same_cid = [
            m
            for m in ranked_maps
            if m.get("review_status") == lead_tier
            and str(m.get("commodity_id") or "").strip() == lead_cid
        ]
        dirs = {str(m.get("direction") or "positive").strip().lower() for m in same_cid}
        if "positive" in dirs and "negative" in dirs:
            return {
                "instrument_id": instrument_id,
                "status": "ambiguous_dual_leg_exposure",
                "commodity_id": lead_cid,
                "conflicting_roles": sorted(
                    {str(m.get("exposure_role") or m.get("direction") or "") for m in same_cid}
                ),
                "price_percentile": None,
            }

    cutoff = str(valuation_date)[:10]
    start = (date.fromisoformat(cutoff) - timedelta(days=int(365.25 * lookback_years))).isoformat()
    paths: List[Path] = [Path(futures_db_path)] if futures_db_path else []
    paths.extend(Path(p) for p in candidate_db_paths if p)
    resolved_paths = [p for p in dict.fromkeys(paths) if p.is_file()]
    if not resolved_paths:
        return None

    def _query() -> Optional[Tuple[Dict[str, Any], str, List[Tuple[str, float]]]]:
        for mapping in ranked_maps:
            sid = str(mapping["price_series_id"])
            for db_path in resolved_paths:
                with sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True) as conn:
                    tables = {
                        r[0]
                        for r in conn.execute(
                            "SELECT name FROM sqlite_master WHERE type='table'"
                        ).fetchall()
                    }
                    if "commodity_price_observations" in tables:
                        fetched = conn.execute(
                            "SELECT observation_date, value FROM commodity_price_observations "
                            "WHERE series_id = ? AND observation_date >= ? AND observation_date <= ? "
                            "AND value IS NOT NULL ORDER BY observation_date ASC",
                            (sid, start, cutoff),
                        ).fetchall()
                        if fetched:
                            return (
                                mapping,
                                sid,
                                [(str(r[0])[:10], float(r[1])) for r in fetched if r[1] is not None],
                            )
                    if "futures_price_bars" in tables:
                        fetched = conn.execute(
                            "SELECT series_id, trade_date, COALESCE(settlement, close) FROM futures_price_bars "
                            "WHERE (series_id = ? OR series_id = ?) AND trade_date >= ? AND trade_date <= ? "
                            "AND COALESCE(settlement, close) IS NOT NULL ORDER BY trade_date ASC",
                            (sid, f"{sid}.main", start, cutoff),
                        ).fetchall()
                        if fetched:
                            matched = str(fetched[-1][0])
                            return (
                                mapping,
                                matched,
                                [(str(r[1])[:10], float(r[2])) for r in fetched if r[2] is not None],
                            )
        return None

    found = await run_thread(_query)
    if not found:
        return None
    chosen, matched_series_id, obs_rows = found
    vals = sorted(v for _, v in obs_rows)
    n = len(vals)
    latest_date, latest_price = obs_rows[-1]
    median_price = vals[n // 2] if (n % 2 == 1) else 0.5 * (vals[n // 2 - 1] + vals[n // 2])
    mean_price = sum(vals) / n
    percentile = sum(1 for v in vals if v <= latest_price) / n
    cycle_state = "peak" if percentile >= 0.75 else ("trough" if percentile <= 0.25 else "midcycle")
    return {
        "instrument_id": instrument_id,
        "series_id": matched_series_id,
        "commodity_id": chosen.get("commodity_id"),
        "exposure_role": chosen.get("exposure_role"),
        "direction": chosen.get("direction") or "positive",
        "review_status": chosen.get("review_status"),
        "governance_tier": chosen.get("governance_tier"),
        "evidence_id": chosen.get("evidence_id"),
        "data_available_date": chosen.get("data_available_date"),
        "latest_observation_date": latest_date,
        "latest_price": latest_price,
        "median_price": median_price,
        "mean_price": mean_price,
        "price_percentile": round(percentile, 4),
        "cycle_state": cycle_state,
        "observation_count": n,
    }


def select_latest_broker_risk_control_fact(
    rows: List[Dict[str, Any]],
    research_config: Any = None,
) -> Optional[Dict[str, Any]]:
    """Select the highest-priority latest broker risk-control fact."""
    from research.broker_risk_control import (
        BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
        BROKER_RISK_CONTROL_SOURCE_PROFILE,
    )

    modules = getattr(research_config, "modules", {}) or {}
    financial_cfg = modules.get("financial_statements", {})
    broker_cfg = modules.get(
        "broker_risk_control_reports",
        financial_cfg.get("broker_risk_control_reports", {}),
    )
    source_priority = tuple(
        str(item)
        for item in broker_cfg.get(
            "source_priority",
            (
                BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
                BROKER_RISK_CONTROL_SOURCE_PROFILE,
            ),
        )
    )
    priority_by_profile = {
        profile: len(source_priority) - index
        for index, profile in enumerate(source_priority)
    }

    def _source_priority(row: Dict[str, Any]) -> int:
        raw_fact = row.get("raw_fact") or {}
        return priority_by_profile.get(str(raw_fact.get("source_profile") or ""), 0)

    candidates = [
        row for row in rows if row.get("fact_value") is not None and row.get("report_period")
    ]
    if not candidates:
        return None
    return max(
        candidates,
        key=lambda row: (
            str(row.get("report_period") or ""),
            _source_priority(row),
            str(row.get("updated_at") or ""),
        ),
    )


def find_financial_source_manifest(
    storage: Any,
    run_financial_storage_call: Callable[..., Any],
    *,
    instrument_id: str,
    report_period: Optional[str],
    source: Optional[str],
    source_file_id: Optional[str],
) -> Optional[Dict[str, Any]]:
    """Locate the matching financial source-file manifest via storage helper."""
    if not hasattr(storage, "get_financial_source_file_manifests"):
        return None
    try:
        manifests = run_financial_storage_call(
            storage,
            "get_financial_source_file_manifests",
            instrument_id=instrument_id,
            report_period=report_period,
            source=source,
        )
    except Exception:
        return None
    if not isinstance(manifests, list):
        return None
    for manifest in manifests:
        if manifest.get("source_file_id") == source_file_id:
            return manifest
    return manifests[0] if manifests else None


__all__ = [
    "LEVEL_INDEX_TYPES",
    "find_financial_source_manifest",
    "lookup_sw_index_code_by_name",
    "resolve_cyclical_commodity_context",
    "resolve_sw_index_code",
    "select_latest_broker_risk_control_fact",
]
