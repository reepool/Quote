"""Default futures registry, manifests, and calendar source profile builders."""

from __future__ import annotations

from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.constants import (
    DEFAULT_P0_FUTURES_INSTRUMENTS,
    FUTURES_CATEGORY_DEFINITIONS,
    FUTURES_TRADING_DAY_GOVERNANCE_VERSION,
)
from research.futures.models import (
    FuturesCalendarSourceProfile,
    FuturesCategory,
    FuturesInstrument,
    FuturesSeries,
    FuturesSourceManifest,
)
from research.futures.policies import make_futures_series_id


def default_futures_registry(module_cfg: Optional[Dict[str, Any]] = None) -> Dict[str, List[Any]]:
    """Build futures instrument and series registry from config or compact defaults."""
    module_cfg = module_cfg or {}
    categories = [
        FuturesCategory(
            category=str(item["category"]),
            name=str(item["name"]),
            parent_category=str(item.get("parent_category") or ""),
            active=True,
            metadata=dict(item.get("metadata") or {}),
        )
        for item in FUTURES_CATEGORY_DEFINITIONS
    ]
    category_keys = {item.category for item in categories}
    configured = module_cfg.get("registry", {})
    configured_instruments = configured.get("instruments") or []
    series_cfg = configured.get("series") or []
    include_default_p0 = bool(configured.get("include_default_p0_universe", not configured_instruments))
    instruments_cfg = _merge_futures_instruments(
        DEFAULT_P0_FUTURES_INSTRUMENTS if include_default_p0 else [],
        configured_instruments,
    )
    if not series_cfg:
        series_cfg = [
            {
                "series_id": make_futures_series_id(item["instrument_id"], "main_continuous"),
                "instrument_id": item["instrument_id"],
                "symbol": f"{item['symbol']}0",
                "series_type": "main_continuous",
                "source_profile": "akshare_futures",
                "source": "akshare",
                "source_mode": "direct",
                "source_interface": "futures_zh_daily_sina",
                "construction_method": "source_native",
                "currency": item.get("currency", "CNY"),
                "unit": item.get("unit", ""),
                "metadata": {"official_source_profile": f"{item['exchange'].lower()}_daily_quotes"},
            }
            for item in instruments_cfg
        ]
    instruments = [
        FuturesInstrument(
            instrument_id=str(item["instrument_id"]),
            symbol=str(item["symbol"]),
            name=str(item.get("name") or item["symbol"]),
            exchange=str(item.get("exchange") or ""),
            category=str(item.get("category") or "commodity"),
            currency=str(item.get("currency") or "CNY"),
            unit=str(item.get("unit") or ""),
            priority=str(item.get("priority") or "P0"),
            active=bool(item.get("active", True)),
            source_profiles=list(item.get("source_profiles") or ["exchange_official", "akshare_futures"]),
            metadata={
                **dict(item.get("metadata") or {}),
                **(
                    {"category_warning": "unknown_managed_category"}
                    if str(item.get("category") or "commodity") not in category_keys
                    else {}
                ),
            },
        )
        for item in instruments_cfg
    ]
    series = [
        FuturesSeries(
            series_id=str(item["series_id"]),
            instrument_id=str(item["instrument_id"]),
            symbol=str(item.get("symbol") or ""),
            series_type=str(item.get("series_type") or "main_continuous"),
            source_profile=str(item.get("source_profile") or "akshare_futures"),
            source=str(item.get("source") or "akshare"),
            source_mode=str(item.get("source_mode") or "direct"),
            source_interface=str(item.get("source_interface") or "futures_zh_daily_sina"),
            construction_method=str(item.get("construction_method") or "source_native"),
            currency=str(item.get("currency") or "CNY"),
            unit=str(item.get("unit") or ""),
            priority=str(item.get("priority") or "P0"),
            active=bool(item.get("active", True)),
            metadata=dict(item.get("metadata") or {}),
        )
        for item in series_cfg
    ]
    manifests = _default_source_manifests(module_cfg)
    return {
        "categories": categories,
        "instruments": instruments,
        "series": series,
        "source_manifests": manifests,
    }


def _merge_futures_instruments(
    base_items: Sequence[Dict[str, Any]],
    override_items: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    merged: Dict[str, Dict[str, Any]] = {}
    for item in base_items:
        normalized = dict(item)
        normalized.setdefault("currency", "CNY")
        normalized.setdefault("priority", "P0")
        normalized.setdefault("active", True)
        merged[str(normalized["instrument_id"])] = normalized
    for item in override_items:
        normalized = dict(item)
        normalized.setdefault("currency", "CNY")
        normalized.setdefault("priority", "P0")
        normalized.setdefault("active", True)
        instrument_id = str(normalized["instrument_id"])
        merged[instrument_id] = {**merged.get(instrument_id, {}), **normalized}
    return list(merged.values())


def _default_source_manifests(module_cfg: Dict[str, Any]) -> List[FuturesSourceManifest]:
    sources_cfg = module_cfg.get("sources") or {}
    coverage_cfg = module_cfg.get("coverage") or {}
    target_years = int(coverage_cfg.get("target_history_years") or 10)
    preferred_order = list(sources_cfg.get("preferred_order") or ["exchange_official", "akshare_futures"])
    manifests: List[FuturesSourceManifest] = []
    for index, profile in enumerate(preferred_order):
        item = sources_cfg.get(profile) or {}
        if profile == "exchange_official":
            manifests.append(
                FuturesSourceManifest(
                    manifest_id="exchange_official:direct:official_daily_contract_bars",
                    source_profile="exchange_official",
                    source=str(item.get("source") or "exchange_official"),
                    source_mode=str(item.get("source_mode") or "direct"),
                    source_interface=str(item.get("daily_interface") or "official_daily_contract_bars"),
                    role=str(item.get("role") or "first_hand_free_source"),
                    priority=index + 1,
                    enabled=bool(item.get("enabled", False)),
                    coverage_target_years=target_years,
                    metadata={
                        "preferred_order": preferred_order,
                        "enabled_exchanges": list(item.get("enabled_exchanges") or []),
                        "construction_method": "official_open_interest_main",
                        "fallback_profile": "akshare_futures",
                    },
                    notes=str(item.get("note") or "First-hand exchange daily contract bars."),
                )
            )
            continue
        if profile == "akshare_futures":
            modes = list(item.get("mode_priority") or ["direct"])
            for mode_index, mode in enumerate(modes):
                manifests.append(
                    FuturesSourceManifest(
                        manifest_id=f"akshare_futures:{mode}:futures_zh_daily_sina",
                        source_profile="akshare_futures",
                        source=str(item.get("source") or "akshare"),
                        source_mode=str(mode),
                        source_interface=str(item.get("daily_interface") or "futures_zh_daily_sina"),
                        role=str(item.get("role") or "free_aggregator_fallback"),
                        priority=(index + 1) * 10 + mode_index,
                        enabled=bool(item.get("enabled", True)),
                        coverage_target_years=target_years,
                        metadata={"preferred_order": preferred_order},
                        notes=str(item.get("note") or ""),
                    )
                )
            continue
        manifests.append(
            FuturesSourceManifest(
                manifest_id=f"{profile}:direct:unspecified",
                source_profile=str(profile),
                source=str(item.get("source") or profile),
                source_mode=str(item.get("source_mode") or "direct"),
                source_interface=str(item.get("daily_interface") or ""),
                role=str(item.get("role") or "auxiliary_source"),
                priority=index + 100,
                enabled=bool(item.get("enabled", False)),
                coverage_target_years=target_years,
                metadata={"preferred_order": preferred_order},
                notes=str(item.get("note") or ""),
            )
        )
    return manifests


def default_futures_calendar_source_profiles(module_cfg: Optional[Dict[str, Any]] = None) -> List[FuturesCalendarSourceProfile]:
    module_cfg = module_cfg or {}
    governance_cfg = module_cfg.get("trading_day_governance") or {}
    source_cfg = governance_cfg.get("calendar_sources") or {}
    default_exchanges = _configured_futures_exchanges(module_cfg)
    profiles: List[FuturesCalendarSourceProfile] = []
    official_templates = {
        "SHFE": "https://www.shfe.com.cn/",
        "INE": "https://www.ine.cn/",
        "DCE": "http://www.dce.com.cn/",
        "CZCE": "http://www.czce.com.cn/",
        "GFEX": "http://www.gfex.com.cn/",
    }
    official_cfg = source_cfg.get("exchange_official_calendar") or {}
    profiles.append(
        FuturesCalendarSourceProfile(
            source_profile="exchange_official_calendar",
            source=str(official_cfg.get("source") or "exchange_official"),
            exchanges=list(official_cfg.get("enabled_exchanges") or default_exchanges),
            role="first_hand_calendar_notice_source",
            priority=int(official_cfg.get("priority") or 1),
            enabled=bool(official_cfg.get("enabled", True)),
            parser_version=str(
                official_cfg.get("parser_version") or FUTURES_TRADING_DAY_GOVERNANCE_VERSION
            ),
            endpoint_templates=dict(official_cfg.get("endpoint_templates") or official_templates),
            metadata={"source_policy": "official_notice_or_calendar_first"},
        )
    )
    manual_cfg = source_cfg.get("manual_calendar_review") or {}
    profiles.append(
        FuturesCalendarSourceProfile(
            source_profile="manual_calendar_review",
            source="manual",
            exchanges=list(manual_cfg.get("enabled_exchanges") or default_exchanges),
            role="operator_verified_calendar_decision",
            priority=int(manual_cfg.get("priority") or 50),
            enabled=bool(manual_cfg.get("enabled", True)),
            metadata={"requires_evidence": True},
        )
    )
    estimated_cfg = source_cfg.get("estimated_weekday_calendar") or {}
    profiles.append(
        FuturesCalendarSourceProfile(
            source_profile="estimated_weekday_calendar",
            source="local_seed",
            exchanges=list(estimated_cfg.get("enabled_exchanges") or default_exchanges),
            role="development_and_dry_run_fallback",
            priority=int(estimated_cfg.get("priority") or 100),
            enabled=bool(estimated_cfg.get("enabled", True)),
            metadata={"production_quality": False, "calendar_rule": "weekday_seed"},
        )
    )
    return sorted(profiles, key=lambda item: item.priority)


def _configured_futures_exchanges(module_cfg: Optional[Dict[str, Any]] = None) -> List[str]:
    module_cfg = module_cfg or {}
    governance_cfg = module_cfg.get("trading_day_governance") or {}
    configured = governance_cfg.get("enabled_exchanges") or []
    if configured:
        return sorted({str(item).upper() for item in configured if item})
    sources_cfg = module_cfg.get("sources") or {}
    official_cfg = sources_cfg.get("exchange_official") or {}
    configured = official_cfg.get("enabled_exchanges") or []
    if configured:
        return sorted({str(item).upper() for item in configured if item})
    registry = default_futures_registry(module_cfg)
    return sorted({item.exchange for item in registry["instruments"] if item.exchange})
