"""Read-only query service for special commodity benchmark data."""

from __future__ import annotations

import json

from typing import Any, Dict, List, Optional, Sequence

from .repository import SpecialCommodityStorageManager


class SpecialCommodityReadService:
    def __init__(self, storage: SpecialCommodityStorageManager):
        self.storage = storage

    def dictionary(self) -> Dict[str, Any]:
        return self.storage.read_dictionary()

    def series(self, *, active_only: bool = True) -> Dict[str, Any]:
        rows = self.storage.read_dictionary().get("series", [])
        if active_only:
            rows = [item for item in rows if item.get("active")]
        return {
            "status": "success",
            "active_only": active_only,
            "series": rows,
            "count": len(rows),
            "source_policy": "local_commodity_db_only",
        }

    def observations(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        return {
            "series_id": series_id,
            "start_date": start_date,
            "end_date": end_date,
            "observations": self.storage.read_observations(
                series_id=series_id,
                start_date=start_date,
                end_date=end_date,
            ),
        }

    def diagnostics(self) -> Dict[str, Any]:
        dictionary = self.storage.read_dictionary()
        latest = self.storage.latest_observations()
        latest_by_series = {item["series_id"]: item for item in latest}
        series_rows = dictionary.get("series", [])
        governance_rows = dictionary.get("master_governance", [])
        governance_by_series = {item["series_id"]: item for item in governance_rows}
        missing_observation_series = [
            item["series_id"]
            for item in series_rows
            if item.get("active") and item["series_id"] not in latest_by_series
        ]
        currencies = sorted({row.get("currency") for row in latest if row.get("currency")})
        units = sorted({row.get("unit") for row in latest if row.get("unit")})
        missing_master_governance = [
            item["series_id"]
            for item in series_rows
            if item.get("active") and item["series_id"] not in governance_by_series
        ]
        blocked_master_governance = [
            item["series_id"]
            for item in governance_rows
            if item.get("governance_status") != "success"
        ]
        policy_candidates = self.storage.read_policy_candidates()
        candidate_status_counts: Dict[str, int] = {}
        for candidate in policy_candidates:
            status = str(candidate.get("review_status") or "unknown")
            candidate_status_counts[status] = candidate_status_counts.get(status, 0) + 1
        series_candidates = dictionary.get("series_candidates", [])
        rollout_state_counts: Dict[str, int] = {}
        for candidate in series_candidates:
            state = str(candidate.get("rollout_state") or "unknown")
            rollout_state_counts[state] = rollout_state_counts.get(state, 0) + 1
        with self.storage.get_connection() as conn:
            source_document_count = conn.execute(
                "SELECT COUNT(*) FROM commodity_source_documents"
            ).fetchone()[0]
        return {
            "status": "success",
            "series_count": len(series_rows),
            "latest_observations": latest,
            "missing_observation_series": missing_observation_series,
            "master_governance": governance_rows,
            "missing_master_governance": missing_master_governance,
            "blocked_master_governance": blocked_master_governance,
            "currencies": currencies,
            "units": units,
            "source_document_count": source_document_count,
            "policy_candidate_status_counts": candidate_status_counts,
            "series_candidate_rollout_state_counts": rollout_state_counts,
            "series_candidates_scheduler_eligible": sum(
                bool(item.get("scheduler_eligible")) for item in series_candidates
            ),
            "source_policy": "local_commodity_db_only",
        }

    def policy_events(self, *, commodity_id: Optional[str] = None) -> Dict[str, Any]:
        events = self.storage.read_policy_events(commodity_id=commodity_id)
        return {
            "status": "success",
            "commodity_id": commodity_id,
            "events": events,
            "count": len(events),
            "source_policy": "local_commodity_db_only",
        }

    def indicators(
        self,
        *,
        category: Optional[str] = None,
        series_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        dictionary = self.storage.read_dictionary()
        instruments = {row["commodity_id"]: row for row in dictionary.get("instruments", [])}
        indicator_series: List[Dict[str, Any]] = []
        observations: Dict[str, List[Dict[str, Any]]] = {}
        for row in dictionary.get("series", []):
            metadata = json.loads(row.get("metadata_json") or "{}")
            data_kind = str(metadata.get("data_kind") or row.get("quote_type") or "")
            instrument = instruments.get(row.get("commodity_id"), {})
            if data_kind != "industrial_indicator":
                continue
            if series_id and row.get("series_id") != series_id:
                continue
            if category and instrument.get("category") != category:
                continue
            item = dict(row)
            item["data_kind"] = data_kind
            item["category"] = instrument.get("category")
            indicator_series.append(item)
            observations[str(row["series_id"])] = self.storage.read_observations(
                series_id=str(row["series_id"]),
                start_date=start_date,
                end_date=end_date,
            )
        return {
            "status": "success",
            "category": category,
            "series_id": series_id,
            "series": indicator_series,
            "observations": observations,
            "series_count": len(indicator_series),
            "source_policy": "local_commodity_db_only",
        }
