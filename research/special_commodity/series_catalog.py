"""Special commodity series candidate discovery adapters, registry, and catalog service."""

from __future__ import annotations

import importlib
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time

from .common import (
    _call_with_progress_logging,
    _coerce_bool,
    _hash_payload,
    _special_cfg,
    logger,
    resolve_facade_override,
)
from .models import CommoditySeriesCandidateAdapter
from .repository import SpecialCommodityStorageManager


class ConfiguredSeriesCandidateAdapter:
    """Seed candidate discovery through the same contract as live adapters."""

    def __init__(self, candidates: Sequence[Mapping[str, Any]]):
        self.candidates = [dict(item) for item in candidates if isinstance(item, Mapping)]

    def discover_candidates(self) -> Sequence[Mapping[str, Any]]:
        return list(self.candidates)

class AkShare100PpiSeriesCandidateAdapter:
    """Discover source symbols that are not present in the production catalog."""

    def __init__(self, module_cfg: Mapping[str, Any], discovery_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})
        self.discovery_cfg = dict(discovery_cfg or {})

    def _production_symbols(self) -> set[str]:
        return {
            str(item.get("source_symbol") or "").strip().upper()
            for item in self.module_cfg.get("series") or []
            if isinstance(item, Mapping)
            and str(item.get("source_profile") or "") == "100ppi_public_web"
            and item.get("source_symbol")
        }

    def discover_candidates(self) -> Sequence[Mapping[str, Any]]:
        akshare = importlib.import_module("akshare")
        fetch = getattr(akshare, "futures_spot_price", None)
        if not callable(fetch):
            raise RuntimeError("akshare futures_spot_price is unavailable")
        lookback_days = max(1, int(self.discovery_cfg.get("lookback_days") or 10))
        progress_interval = float(
            self.discovery_cfg.get("progress_log_interval_seconds") or 60
        )
        source_date: Optional[date] = None
        frame: Any = None
        for offset in range(lookback_days):
            probe_date = resolve_facade_override("get_shanghai_time", get_shanghai_time)().date() - timedelta(days=offset)
            logger.info(
                "[CommoditySeriesCatalog] 100ppi source probe date=%s attempt=%s/%s",
                probe_date.isoformat(),
                offset + 1,
                lookback_days,
            )
            frame = _call_with_progress_logging(
                fetch,
                kwargs={"date": probe_date.strftime("%Y%m%d")},
                log_context=f"candidate_discovery=100ppi date={probe_date.isoformat()}",
                interval_seconds=progress_interval,
            )
            if frame is not None and not getattr(frame, "empty", True):
                source_date = probe_date
                break
        if source_date is None or frame is None or getattr(frame, "empty", True):
            raise RuntimeError("100ppi candidate discovery returned no recent source rows")
        if "symbol" not in frame.columns:
            raise RuntimeError("100ppi candidate discovery response missing symbol column")

        production_symbols = self._production_symbols()
        candidates: List[Dict[str, Any]] = []
        for source_symbol in sorted(
            {
                str(value or "").strip().upper()
                for value in frame["symbol"].tolist()
                if str(value or "").strip()
            }
            - production_symbols
        ):
            candidates.append(
                {
                    "candidate_id": f"100PPI.DISCOVERED.{source_symbol}",
                    "provider_id": "100ppi_akshare",
                    "source_profile": "100ppi_public_web",
                    "source_symbol": source_symbol,
                    "proposed_commodity_id": "",
                    "proposed_series_id": "",
                    "name": f"100ppi source product {source_symbol}",
                    "category": "unresolved",
                    "specification": "",
                    "region": "China; source semantics pending review",
                    "frequency": "daily",
                    "currency": "",
                    "unit": "",
                    "rollout_state": "discovered",
                    "scheduler_eligible": False,
                    "evidence": {
                        "source_date": source_date.isoformat(),
                        "source_symbol": source_symbol,
                        "source_url": "https://www.100ppi.com/sf/",
                    },
                    "diagnostics": {
                        "reason": "new_source_symbol_requires_semantic_review",
                        "required_fields": [
                            "name",
                            "category",
                            "specification",
                            "currency",
                            "unit",
                            "proposed_commodity_id",
                            "proposed_series_id",
                        ],
                    },
                }
            )
        logger.info(
            "[CommoditySeriesCatalog] 100ppi source discovery date=%s source_symbols=%s production_symbols=%s new_candidates=%s",
            source_date.isoformat(),
            len(set(str(value or "").strip().upper() for value in frame["symbol"].tolist())),
            len(production_symbols),
            len(candidates),
        )
        return candidates

class CommoditySeriesCandidateRegistry:
    def __init__(self, module_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})

    def adapters(self) -> Mapping[str, CommoditySeriesCandidateAdapter]:
        catalog_cfg = dict(self.module_cfg.get("series_catalog") or {})
        adapters: Dict[str, CommoditySeriesCandidateAdapter] = {
            "configured": ConfiguredSeriesCandidateAdapter(catalog_cfg.get("candidates") or []),
        }
        discovery_cfg = dict((catalog_cfg.get("live_discovery") or {}).get("100ppi") or {})
        if _coerce_bool(discovery_cfg.get("enabled"), False):
            adapters["100ppi_live"] = AkShare100PpiSeriesCandidateAdapter(
                self.module_cfg, discovery_cfg
            )
        return adapters

class SpecialCommoditySeriesCatalogService:
    REQUIRED_FIELDS = (
        "provider_id",
        "source_profile",
        "source_symbol",
        "name",
        "frequency",
    )

    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def sync(self, *, dry_run: bool = True) -> Dict[str, Any]:
        self.storage.initialize()
        production_source_keys = [
            (
                str(item.get("source_profile") or ""),
                str(item.get("source_symbol") or ""),
            )
            for item in self.module_cfg.get("series") or []
            if isinstance(item, Mapping) and item.get("source_profile") and item.get("source_symbol")
        ]
        retired_candidates = self.storage.delete_series_candidates_by_source_keys(
            production_source_keys,
            dry_run=dry_run,
        )
        candidates: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        seen_source_keys: Dict[tuple[str, str, str], str] = {}
        for adapter_id, adapter in CommoditySeriesCandidateRegistry(self.module_cfg).adapters().items():
            logger.info("[CommoditySeriesCatalog] adapter start adapter=%s", adapter_id)
            try:
                discovered = adapter.discover_candidates()
            except Exception as exc:
                logger.exception(
                    "[CommoditySeriesCatalog] adapter failed adapter=%s error=%s",
                    adapter_id,
                    exc,
                )
                blockers.append(
                    {
                        "reason": "commodity_candidate_discovery_adapter_failed",
                        "adapter_id": adapter_id,
                        "error": str(exc),
                    }
                )
                continue
            for raw in discovered:
                candidate = dict(raw)
                missing = [field for field in self.REQUIRED_FIELDS if not candidate.get(field)]
                candidate_id = str(candidate.get("candidate_id") or "")
                if not candidate_id:
                    candidate_id = "CMD.CANDIDATE." + _hash_payload(
                        {
                            "provider_id": candidate.get("provider_id"),
                            "source_profile": candidate.get("source_profile"),
                            "source_symbol": candidate.get("source_symbol"),
                        }
                    )[:20]
                    candidate["candidate_id"] = candidate_id
                if missing:
                    candidate["rollout_state"] = "blocked"
                    blockers.append(
                        {"reason": "commodity_candidate_metadata_incomplete", "candidate_id": candidate_id, "missing_fields": missing}
                    )
                key = (
                    str(candidate.get("provider_id") or ""),
                    str(candidate.get("source_profile") or ""),
                    str(candidate.get("source_symbol") or ""),
                )
                previous_id = seen_source_keys.get(key)
                if previous_id and previous_id != candidate_id:
                    blockers.append(
                        {
                            "reason": "commodity_candidate_source_identity_conflict",
                            "candidate_id": candidate_id,
                            "conflicts_with": previous_id,
                            "source_key": key,
                        }
                    )
                    continue
                seen_source_keys[key] = candidate_id
                candidates.append(candidate)
            logger.info(
                "[CommoditySeriesCatalog] adapter done adapter=%s candidates=%s blockers=%s",
                adapter_id,
                len(candidates),
                len(blockers),
            )
        counts = self.storage.upsert_series_candidates(candidates, dry_run=dry_run)
        state_counts: Dict[str, int] = {}
        for candidate in candidates:
            state = str(candidate.get("rollout_state") or "discovered")
            state_counts[state] = state_counts.get(state, 0) + 1
        return {
            "status": "warning" if blockers else "success",
            "dry_run": dry_run,
            "candidates": len(candidates),
            "rollout_state_counts": state_counts,
            "scheduler_eligible": 0,
            "blockers": blockers,
            "retired_production_candidates": retired_candidates,
            **counts,
        }
