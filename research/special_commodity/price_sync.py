"""Special commodity price synchronization orchestration service."""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig

from .common import _coerce_bool, _special_cfg, logger
from .governance_pipeline import SpecialCommodityGovernancePipeline
from .repository import SpecialCommodityStorageManager
from .universe import CommodityUniverseSelector, SpecialCommodityMasterDataService


class SpecialCommodityPriceSyncService:
    def __init__(self, storage: SpecialCommodityStorageManager, research_config: ResearchConfig):
        self.storage = storage
        self.research_config = research_config
        self.module_cfg = _special_cfg(research_config)

    def sync(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        venues: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        commodity_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        frequencies: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        if not _coerce_bool(self.module_cfg.get("enabled"), False):
            return {"status": "disabled", "reason": "special_commodity_market_data_disabled"}
        master = SpecialCommodityMasterDataService(self.storage, self.module_cfg).sync()
        selector = CommodityUniverseSelector(self.module_cfg)
        target_series = selector.resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            venues=venues,
            categories=categories,
            commodity_ids=commodity_ids,
            series_ids=series_ids,
            frequencies=frequencies,
        )
        if not target_series:
            return {"status": "blocked", "reason": "empty_special_commodity_scope", "master_data": master}

        run_id = self.storage.start_ingestion_run(
            job_name="commodity_price_sync",
            source="special_commodity",
            mode="dry_run" if dry_run else "write",
            metadata={
                "scope_id": scope_id,
                "scope_ids": list(scope_ids or []),
                "venues": list(venues or []),
                "categories": list(categories or []),
                "commodity_ids": list(commodity_ids or []),
                "series_ids": list(series_ids or []),
                "start_date": start_date,
                "end_date": end_date,
                "dry_run": dry_run,
            },
        )
        logger.info(
            "[SpecialCommodityPriceSync] governance pipeline start run_id=%s target_series=%s start=%s end=%s dry_run=%s",
            run_id,
            len(target_series),
            start_date,
            end_date,
            dry_run,
        )
        governance = SpecialCommodityGovernancePipeline(self.storage, self.module_cfg).run(
            target_series=target_series,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )
        total_observations = list(governance.get("observations") or [])
        warnings = list(governance.get("warnings") or [])
        blockers = list(governance.get("blockers") or [])
        notes = list(governance.get("notes") or [])
        write_counts = self.storage.upsert_observations(
            total_observations,
            ingestion_run_id=run_id,
            dry_run=dry_run,
        )
        status = governance.get("status") or (
            "success" if not blockers and not warnings else ("blocked" if blockers else "warning")
        )
        summary = {
            "status": status,
            "run_id": run_id,
            "dry_run": dry_run,
            "start_date": start_date,
            "end_date": end_date,
            "venues": sorted({item.venue for item in target_series}),
            "target_series": len(target_series),
            "fetched_rows": len(total_observations),
            "master_data": master,
            "master_data_governance": governance.get("master_data_governance"),
            "date_governance": governance.get("date_governance"),
            "master_governance_records": governance.get("master_governance_records", 0),
            "source_date_count": governance.get("source_date_count", 0),
            "master_governance_write": governance.get("master_governance_write", {}),
            "calendar_governance_write": governance.get("calendar_governance_write", {}),
            "per_source": governance.get("per_source", {}),
            "warnings": warnings[:20],
            "blockers": blockers[:20],
            "notes": notes[:20],
            **write_counts,
        }
        self.storage.finish_ingestion_run(run_id, status=status, metadata=summary)
        logger.info(
            "[SpecialCommodityPriceSync] done run_id=%s status=%s master_governance=%s date_governance=%s fetched=%s inserted=%s changed=%s unchanged=%s warnings=%s blockers=%s",
            run_id,
            status,
            summary.get("master_data_governance"),
            summary.get("date_governance"),
            len(total_observations),
            write_counts.get("inserted", 0),
            write_counts.get("changed", 0),
            write_counts.get("unchanged", 0),
            len(warnings),
            len(blockers),
        )
        return summary
