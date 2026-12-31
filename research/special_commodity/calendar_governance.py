"""Special commodity publication/trading calendar governance service."""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, Mapping, Optional, Sequence

from .common import _parse_date
from .governance_pipeline import SpecialCommodityGovernancePipeline
from .repository import SpecialCommodityStorageManager
from .universe import CommodityUniverseSelector, SpecialCommodityMasterDataService


class SpecialCommodityCalendarGovernanceService:
    """Run source-backed date governance without writing observations."""

    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def run(
        self,
        *,
        scope_id: Optional[str] = None,
        series_ids: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        if not start_date or not end_date:
            raise ValueError("special commodity calendar governance requires start_date and end_date")
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if start is None or end is None or start > end:
            raise ValueError("invalid special commodity calendar date range")
        SpecialCommodityMasterDataService(self.storage, self.module_cfg).sync()
        selector = CommodityUniverseSelector(self.module_cfg)
        target_series = selector.resolve(scope_id=scope_id, series_ids=series_ids)
        if not target_series:
            return {"status": "blocked", "reason": "empty_special_commodity_scope"}
        result = SpecialCommodityGovernancePipeline(self.storage, self.module_cfg).run(
            target_series=target_series,
            start_date=start_date,
            end_date=end_date,
            dry_run=dry_run,
        )
        result.pop("observations", None)
        result["calendar_rows"] = result.get("source_date_count", 0)
        result["missing_observations"] = sum(
            1 for item in result.get("warnings", []) if item.get("reason") == "no_source_observed_dates"
        )
        result["written"] = result.get("calendar_governance_write", {}).get("written", 0)
        result["would_write"] = result.get("calendar_governance_write", {}).get("would_write", 0)
        return result
