"""Commodity universe selection and master-data synchronization service."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig

from .common import _coerce_bool, _normalize_list, _special_cfg
from .models import CommodityInstrument, CommoditySeries
from .repository import SpecialCommodityStorageManager


class CommodityUniverseSelector:
    def __init__(self, module_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})
        self.commodities = [
            CommodityInstrument.from_dict(item)
            for item in self.module_cfg.get("commodities", [])
            if isinstance(item, Mapping)
        ]
        self.series = [
            CommoditySeries.from_dict(item)
            for item in self.module_cfg.get("series", [])
            if isinstance(item, Mapping)
        ]

    def resolve(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        venues: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        commodity_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        frequencies: Optional[Sequence[str]] = None,
    ) -> List[CommoditySeries]:
        explicit_series = set(_normalize_list(series_ids))
        if explicit_series:
            return [item for item in self.series if item.series_id in explicit_series and item.active]

        selected_scope_ids = set(_normalize_list(scope_ids))
        if scope_id:
            selected_scope_ids.add(scope_id)
        selected_venues = set(_normalize_list(venues, upper=True))
        selected_categories = set(_normalize_list(categories))
        selected_commodities = set(_normalize_list(commodity_ids))
        selected_frequencies = set(_normalize_list(frequencies))

        for scope in self.module_cfg.get("download_scopes", []):
            if not isinstance(scope, Mapping) or not _coerce_bool(scope.get("enabled"), True):
                continue
            current_scope_id = str(scope.get("scope_id") or "")
            if selected_scope_ids and current_scope_id not in selected_scope_ids:
                continue
            if not selected_scope_ids and scope_id:
                continue
            selected_venues.update(_normalize_list(scope.get("venues"), upper=True))
            selected_categories.update(_normalize_list(scope.get("categories")))
            selected_commodities.update(_normalize_list(scope.get("commodity_ids")))
            selected_frequencies.update(_normalize_list(scope.get("frequencies")))

        commodity_by_id = {item.commodity_id: item for item in self.commodities}
        result: List[CommoditySeries] = []
        for item in self.series:
            if not item.active:
                continue
            instrument = commodity_by_id.get(item.commodity_id)
            if selected_venues and item.venue.upper() not in selected_venues:
                continue
            if selected_commodities and item.commodity_id not in selected_commodities:
                continue
            if selected_frequencies and item.frequency not in selected_frequencies:
                continue
            if selected_categories:
                category = instrument.category if instrument else ""
                if "all" not in selected_categories and category not in selected_categories:
                    continue
            result.append(item)
        return result

class SpecialCommodityMasterDataService:
    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def sync(self) -> Dict[str, Any]:
        selector = CommodityUniverseSelector(self.module_cfg)
        source_profiles = self.module_cfg.get("source_profiles", {})
        venues = self.module_cfg.get("venues", {})
        manifests: List[Dict[str, Any]] = []
        for source_profile, cfg in source_profiles.items():
            if not isinstance(cfg, Mapping):
                continue
            venue_id = str(cfg.get("venue") or "")
            venue_cfg = venues.get(venue_id, {}) if isinstance(venues, Mapping) else {}
            manifests.append(
                {
                    "manifest_id": f"CMD.SOURCE.{source_profile}",
                    "venue": venue_id,
                    "source_profile": source_profile,
                    "source": cfg.get("source") or venue_id,
                    "source_mode": cfg.get("source_mode") or "",
                    "source_interface": cfg.get("source_interface") or "",
                    "role": venue_cfg.get("role") or "",
                    "enabled": _coerce_bool(venue_cfg.get("enabled"), True),
                    "api_key_env": cfg.get("api_key_env") or venue_cfg.get("api_key_env") or "",
                    "metadata": {"endpoint_url": cfg.get("endpoint_url"), "venue_type": venue_cfg.get("venue_type")},
                    "notes": venue_cfg.get("note") or "",
                }
            )
        counts = self.storage.upsert_master_data(selector.commodities, selector.series, manifests)
        return {"status": "success", **counts}
