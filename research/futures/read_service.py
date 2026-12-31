"""Futures readiness evaluation and read-model service."""

from __future__ import annotations

from datetime import date
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.repository import FuturesStorageManager
from research.futures.universe import FuturesUniverseSelector
from utils.date_utils import get_shanghai_time


class FuturesReadinessService:
    def __init__(self, storage: FuturesStorageManager, module_cfg: Optional[Dict[str, Any]] = None):
        self.storage = storage
        self.module_cfg = module_cfg or {}
        coverage_cfg = (module_cfg or {}).get("coverage", {})
        self.max_stale_days = int(coverage_cfg.get("max_stale_trading_days", 3))
        self.target_years = int(coverage_cfg.get("target_history_years", 10))
        self.trading_days_per_year = int((module_cfg or {}).get("diagnostics", {}).get("trading_days_per_year", 252))

    def build(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        exchanges: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        series_types: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        universe_selector = FuturesUniverseSelector(self.module_cfg, self.storage)
        scope_selection = universe_selector.resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )
        if scope_selection.blockers:
            return {
                "domain": "futures_market_data",
                "status": "blocked",
                "enabled_series_count": 0,
                "p0_series_count": 0,
                "p0_ready_count": 0,
                "scope_selection": scope_selection.as_dict(),
                "blockers": scope_selection.blockers,
                "warnings": scope_selection.warnings,
                "source_profile_counts": {},
                "series": [],
            }
        selected_series_ids = {item.upper() for item in scope_selection.series_ids}
        series = self.storage.list_series(active_only=True)
        series = [
            item for item in series
            if str(item.get("series_id") or "").upper() in selected_series_ids
        ]
        blockers: List[str] = []
        warnings: List[str] = []
        series_payloads = []
        today = get_shanghai_time().date()
        p0_count = 0
        p0_ready = 0
        for item in series:
            bars = self.storage.get_price_bars(item["series_id"])
            latest = bars[-1] if bars else None
            priority = item.get("priority") or "P0"
            exchange = str(item.get("instrument_id") or "").split(".")[-1].upper()
            expected_calendar = self.storage.get_latest_expected_trade_date(exchange) if exchange else None
            expected_trade_date = (
                expected_calendar.get("trade_date") if expected_calendar else get_shanghai_time().date().isoformat()
            )
            if priority == "P0":
                p0_count += 1
            coverage_ratio = min(1.0, len(bars) / max(1, self.target_years * self.trading_days_per_year))
            source_profiles = sorted(
                set(str(row.get("source_profile") or row.get("source") or "unknown") for row in bars)
            )
            official_bar_count = sum(1 for row in bars if row.get("source_profile") == "exchange_official")
            fallback_bar_count = sum(1 for row in bars if row.get("source_profile") == "akshare_futures")
            item_warnings: List[str] = []
            if not latest:
                item_warnings.append("missing_local_bars")
            else:
                latest_date = date.fromisoformat(latest["trade_date"])
                expected_date = date.fromisoformat(expected_trade_date)
                if expected_date > latest_date and (expected_date - latest_date).days > self.max_stale_days:
                    item_warnings.append("stale_latest_bar")
                if coverage_ratio < 1.0:
                    item_warnings.append("insufficient_history")
                if fallback_bar_count and not official_bar_count:
                    item_warnings.append("fallback_only_coverage")
            if item_warnings and priority == "P0":
                warnings.extend(f"{item['series_id']}:{warning}" for warning in item_warnings)
            if not item_warnings and priority == "P0":
                p0_ready += 1
            series_payloads.append(
                {
                    "series_id": item["series_id"],
                    "priority": priority,
                    "bar_count": len(bars),
                    "official_bar_count": official_bar_count,
                    "fallback_bar_count": fallback_bar_count,
                    "source_profiles": source_profiles,
                    "latest_trade_date": latest.get("trade_date") if latest else None,
                    "latest_expected_trade_date": expected_trade_date,
                    "calendar_source_profile": expected_calendar.get("source_profile") if expected_calendar else None,
                    "calendar_quality_flag": expected_calendar.get("quality_flag") if expected_calendar else "missing_calendar",
                    "history_coverage_ratio": round(coverage_ratio, 4),
                    "warnings": item_warnings,
                }
            )
        if p0_count and p0_ready == 0:
            blockers.append("no_p0_series_ready")
        pending_discoveries = [
            item for item in self.storage.list_master_discoveries(active_only=True)
            if str(item.get("exchange") or "").upper() in {exchange.upper() for exchange in scope_selection.exchanges}
            and (
                item.get("review_status") == "pending"
                or item.get("quality_flag") in {"discovered_unverified", "conflict"}
            )
        ]
        if pending_discoveries:
            warnings.extend(
                f"needs_master_review:{item.get('exchange')}:{item.get('variety_symbol')}"
                for item in pending_discoveries
            )
        status = "ready" if not blockers and not warnings else ("blocked" if blockers else "partial")
        payload = {
            "domain": "futures_market_data",
            "status": status,
            "enabled_series_count": len(series),
            "p0_series_count": p0_count,
            "p0_ready_count": p0_ready,
            "scope_selection": scope_selection.as_dict(),
            "blockers": blockers,
            "warnings": sorted(set(warnings)),
            "source_profile_counts": {
                "exchange_official": sum(item["official_bar_count"] for item in series_payloads),
                "akshare_futures": sum(item["fallback_bar_count"] for item in series_payloads),
            },
            "master_discovery": {
                "needs_master_review": bool(pending_discoveries),
                "pending_count": len(pending_discoveries),
                "pending": [
                    {
                        "discovery_id": item.get("discovery_id"),
                        "exchange": item.get("exchange"),
                        "variety_symbol": item.get("variety_symbol"),
                        "candidate_name": item.get("candidate_name"),
                        "quality_flag": item.get("quality_flag"),
                        "review_status": item.get("review_status"),
                        "first_seen_trade_date": item.get("first_seen_trade_date"),
                        "last_seen_trade_date": item.get("last_seen_trade_date"),
                    }
                    for item in pending_discoveries[:50]
                ],
            },
            "series": series_payloads,
        }
        self.storage.save_readiness_snapshot(payload)
        return payload
