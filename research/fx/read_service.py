"""FX read service and DCF context adapter."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time

from .models import _as_date, _coerce_bool, _normalize_values
from .repository import FxStorageManager


class FxReadService:
    def __init__(self, storage: FxStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = module_cfg

    def dictionary(self) -> Dict[str, Any]:
        return {
            "enabled": True,
            "status": "success",
            "source_policy": "local_fx_db_only",
            "currencies": self.storage.list_currencies(active_only=True),
            "instruments": self.storage.list_instruments(active_only=True),
            "series": self.storage.list_series(active_only=True),
            "source_profiles": self.storage.list_source_manifests(enabled_only=False),
            "derivations": self.storage.list_derivations(enabled_only=False),
            "storage": {"database": str(self.storage.db_path)},
            "warnings": [],
        }

    def series(self, *, active_only: bool = True) -> Dict[str, Any]:
        rows = self.storage.list_series(active_only=active_only)
        return {"enabled": True, "status": "success", "active_only": active_only, "series": rows, "count": len(rows)}

    def rates(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        rows = self.storage.get_observations(
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        return {
            "enabled": True,
            "status": "success",
            "series_id": series_id.upper(),
            "observations": rows,
            "count": len(rows),
            "start_date": start_date,
            "end_date": end_date,
            "limit": limit,
            "source_policy": "local_fx_db_only",
        }

    def index_observations(
        self,
        *,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        series = self.storage.get_series(series_id)
        normalized_series_id = series_id.upper()
        if not series:
            return {
                "enabled": True,
                "status": "missing",
                "series_id": normalized_series_id,
                "index_id": None,
                "observations": [],
                "count": 0,
                "start_date": start_date,
                "end_date": end_date,
                "limit": limit,
                "source_policy": "local_fx_db_only",
                "blockers": ["unknown_fx_index_series"],
            }
        if series.get("instrument_type") != "currency_index":
            return {
                "enabled": True,
                "status": "blocked",
                "series_id": normalized_series_id,
                "index_id": series.get("instrument_id"),
                "observations": [],
                "count": 0,
                "start_date": start_date,
                "end_date": end_date,
                "limit": limit,
                "source_policy": "local_fx_db_only",
                "blockers": ["series_is_not_currency_index"],
            }
        rows = self.storage.get_observations(
            series_id=normalized_series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        return {
            "enabled": True,
            "status": "success",
            "index_id": series.get("instrument_id"),
            "series_id": normalized_series_id,
            "series": series,
            "observations": rows,
            "count": len(rows),
            "start_date": start_date,
            "end_date": end_date,
            "limit": limit,
            "source_policy": "local_fx_db_only",
            "blockers": [],
        }

    def convert(
        self,
        *,
        from_currency: str,
        to_currency: str,
        amount: float = 1.0,
        observation_date: Optional[str] = None,
        max_lag_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        from_currency = from_currency.upper()
        to_currency = to_currency.upper()
        target_date = observation_date or get_shanghai_time().date().isoformat()
        if from_currency == to_currency:
            return {
                "enabled": True,
                "success": True,
                "status": "success",
                "amount": amount,
                "converted_amount": amount,
                "rate": 1.0,
                "from_currency": from_currency,
                "to_currency": to_currency,
                "fx_date": target_date,
                "conversion_policy": "identity",
                "blockers": [],
                "warnings": [],
                "lineage": {},
            }
        direct = self._find_rate(from_currency, to_currency, target_date, max_lag_days=max_lag_days)
        if direct:
            rate = direct["rate"]
            return {
                "enabled": True,
                "success": True,
                "status": "success",
                "amount": amount,
                "converted_amount": amount * rate,
                "rate": rate,
                "from_currency": from_currency,
                "to_currency": to_currency,
                "fx_date": direct["observation"]["observation_date"],
                "conversion_policy": "direct",
                "source_profile": direct["observation"].get("source_profile"),
                "quality_flag": direct["observation"].get("quality_flag"),
                "lineage_hash": direct["observation"].get("raw_payload_hash"),
                "blockers": [],
                "warnings": [],
                "lineage": direct,
            }
        inverse = self._find_rate(to_currency, from_currency, target_date, max_lag_days=max_lag_days)
        if inverse:
            rate = 1.0 / inverse["rate"]
            return {
                "enabled": True,
                "success": True,
                "status": "success",
                "amount": amount,
                "converted_amount": amount * rate,
                "rate": rate,
                "from_currency": from_currency,
                "to_currency": to_currency,
                "fx_date": inverse["observation"]["observation_date"],
                "conversion_policy": "inverse",
                "source_profile": inverse["observation"].get("source_profile"),
                "quality_flag": inverse["observation"].get("quality_flag"),
                "lineage_hash": inverse["observation"].get("raw_payload_hash"),
                "blockers": [],
                "warnings": [],
                "lineage": inverse,
            }
        return {
            "enabled": True,
            "success": False,
            "status": "missing",
            "reason": "local_fx_rate_not_available",
            "from_currency": from_currency,
            "to_currency": to_currency,
            "amount": amount,
            "converted_amount": None,
            "rate": None,
            "fx_date": None,
            "conversion_policy": None,
            "source_profile": None,
            "quality_flag": "missing",
            "lineage_hash": None,
            "requested_date": target_date,
            "source_policy": "local_fx_db_only",
            "blockers": ["local_fx_rate_not_available"],
            "warnings": [],
        }

    def indices(self, *, index_id: Optional[str] = None) -> Dict[str, Any]:
        instruments = [
            item for item in self.storage.list_instruments(active_only=False)
            if item.get("instrument_type") == "currency_index"
            and (not index_id or item.get("instrument_id") == index_id.upper())
        ]
        series = [
            item for item in self.storage.list_series(active_only=False)
            if item.get("instrument_type") == "currency_index"
            and (not index_id or item.get("instrument_id") == index_id.upper())
        ]
        return {"enabled": True, "status": "success", "index_id": index_id, "indices": instruments, "series": series}

    def readiness(self, *, as_of_date: Optional[str] = None, save_snapshot: bool = False) -> Dict[str, Any]:
        as_of = as_of_date or get_shanghai_time().date().isoformat()
        as_of_dt = _as_date(as_of) or get_shanghai_time().date()
        quality_cfg = self.module_cfg.get("quality") or {}
        required = _normalize_values(quality_cfg.get("required_first_phase_series"), upper=True)
        max_stale = int(quality_cfg.get("max_stale_observation_days") or 5)
        from .service import FxCalendarGovernanceService

        calendar = FxCalendarGovernanceService(self.storage, self.module_cfg)
        blockers: List[str] = []
        warnings: List[str] = []
        series_status: Dict[str, Any] = {}
        for sid in required:
            series = self.storage.get_series(sid)
            series_cfg = series.get("metadata", {}) if isinstance(series, Mapping) else {}
            source_profile = str((series or {}).get("source_profile") or "")
            source_cfg = (self.module_cfg.get("sources") or {}).get(source_profile, {})
            series_max_stale = int(
                series_cfg.get("max_stale_observation_days")
                or source_cfg.get("max_stale_observation_days")
                or max_stale
            )
            effective_max_stale = calendar.effective_stale_lag_days(
                source_profile=source_profile,
                as_of_date=as_of_dt,
                configured_lag_days=series_max_stale,
            )
            obs = self.storage.get_latest_observation_on_or_before(
                series_id=sid,
                observation_date=as_of,
                max_lag_days=effective_max_stale,
            )
            latest_any = obs or self.storage.get_latest_observation_on_or_before(
                series_id=sid,
                observation_date=as_of,
            )
            stale_fields = {
                "max_stale_observation_days": series_max_stale,
                "effective_max_stale_observation_days": effective_max_stale,
                "stale_lag_extension_days": effective_max_stale - series_max_stale,
                "latest_observation_date": (latest_any or {}).get("observation_date"),
            }
            if obs is None:
                blockers.append(f"missing_or_stale_fx_series:{sid}")
                series_status[sid] = {
                    "status": "missing_or_stale",
                    **stale_fields,
                }
            else:
                series_status[sid] = {
                    "status": "ready",
                    "quality_flag": obs["quality_flag"],
                    "source_profile": obs["source_profile"],
                    **stale_fields,
                }
        status = "ready" if not blockers else "blocked"
        payload = {
            "enabled": True,
            "domain": "fx_market_data",
            "status": status,
            "as_of_date": as_of,
            "blockers": blockers,
            "warnings": warnings,
            "coverage": {"series": series_status},
            "source_profiles": {},
            "quality_issues": [],
            "series": series_status,
            "source_policy": "local_fx_db_only",
        }
        if save_snapshot:
            payload["snapshot_id"] = self.storage.save_readiness_snapshot(payload)
        return payload

    def _find_rate(
        self,
        from_currency: str,
        to_currency: str,
        observation_date: str,
        *,
        max_lag_days: Optional[int],
    ) -> Optional[Dict[str, Any]]:
        for series in self.storage.find_direct_series(from_currency, to_currency):
            obs = self.storage.get_latest_observation_on_or_before(
                series_id=series["series_id"],
                observation_date=observation_date,
                max_lag_days=max_lag_days,
            )
            if obs is None:
                continue
            multiplier = float(obs.get("quote_multiplier") or 1.0)
            if multiplier == 0:
                continue
            rate = float(obs["value"]) / multiplier
            return {"series": series, "observation": obs, "rate": rate}
        return None


def build_dcf_fx_context_from_local_service(
    read_service: FxReadService,
    module_cfg: Mapping[str, Any],
    *,
    valuation_date: Optional[str],
    research_mode: bool = False,
) -> Dict[str, Any]:
    """Build DCF FX assumptions from local FX storage without provider calls."""
    target_date = str(valuation_date or get_shanghai_time().date().isoformat())[:10]
    quality_cfg = module_cfg.get("quality") or {}
    max_lag_days = int(quality_cfg.get("max_stale_observation_days") or 5)
    pairs = {
        "fx_usd_cny": ("USD", "CNY"),
        "fx_hkd_cny": ("HKD", "CNY"),
    }
    assumptions: Dict[str, Dict[str, Any]] = {}
    blockers: List[str] = []
    warnings: List[str] = []
    for assumption_key, (from_currency, to_currency) in pairs.items():
        converted = read_service.convert(
            from_currency=from_currency,
            to_currency=to_currency,
            amount=1.0,
            observation_date=target_date,
            max_lag_days=max_lag_days,
        )
        if converted.get("status") != "success":
            blocker = f"{assumption_key}_local_rate_missing"
            blockers.append(blocker)
            assumptions[assumption_key] = {
                "assumption_key": assumption_key,
                "value": None,
                "source": "local_fx_db",
                "quality_flag": "missing",
                "fallback_used": False,
                "as_of_date": target_date,
                "metadata": {
                    "fx_conversion": converted,
                    "source_policy": "local_fx_db_only",
                },
            }
            continue
        lineage = converted.get("lineage") or {}
        observation = lineage.get("observation") or {}
        series = lineage.get("series") or {}
        metadata = {
            "fx_series_id": series.get("series_id"),
            "fx_date": converted.get("fx_date"),
            "from_currency": from_currency,
            "to_currency": to_currency,
            "conversion_policy": converted.get("conversion_policy"),
            "source_profile": observation.get("source_profile"),
            "quality_flag": observation.get("quality_flag"),
            "source_policy": "local_fx_db_only",
        }
        assumptions[assumption_key] = {
            "assumption_key": assumption_key,
            "value": converted.get("rate"),
            "source": "local_fx_db",
            "quality_flag": observation.get("quality_flag") or "local_fx",
            "fallback_used": False,
            "as_of_date": converted.get("fx_date"),
            "last_updated_at": observation.get("updated_at"),
            "lineage_hash": hashlib.sha256(
                json.dumps(metadata, sort_keys=True).encode("utf-8")
            ).hexdigest(),
            "metadata": metadata,
        }
    status = "ready" if not blockers else ("research_fallback_required" if research_mode else "blocked")
    return {
        "status": status,
        "valuation_date": target_date,
        "source_policy": "local_fx_db_only",
        "max_lag_days": max_lag_days,
        "assumptions": assumptions,
        "blockers": blockers,
        "warnings": warnings,
        "research_mode": research_mode,
    }
