"""DCF local context assembler service.

Extracted from ``data_manager.py`` without importing ``data_manager``,
``api``, ``scheduler``, ``main``, ``utils.task_manager``, ``scripts``,
``tests``, or ``openspec``.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import math
from copy import deepcopy
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Set

from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time


class DcfContextAssembler:
    """Assemble local point-in-time context inputs for DCF valuation."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        futures_storage_provider: Optional[Callable[[], Any]] = None,
        fx_storage_provider: Optional[Callable[[], Any]] = None,
        special_commodity_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self._futures_storage_provider = futures_storage_provider
        self._fx_storage_provider = fx_storage_provider
        self._special_commodity_storage_provider = special_commodity_storage_provider
        self.research_config = research_config
        self._hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    def _hook(self, name: str, fallback: Callable[..., Any]) -> Callable[..., Any]:
        candidate = self._hooks.get(name)
        return candidate if callable(candidate) else fallback

    async def _to_thread(
        self, func: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        runner = self._hooks.get("to_thread")
        if callable(runner):
            return await runner(func, *args, **kwargs)
        return await asyncio.to_thread(func, *args, **kwargs)

    def _require_storage(
        self,
        provider: Optional[Callable[[], Any]],
        hook_name: str,
        label: str,
    ) -> Any:
        hook = self._hooks.get(hook_name)
        if callable(hook):
            return hook()
        if callable(provider):
            return provider()
        raise RuntimeError(f"{label} storage is unavailable")

    def _require_research_storage(self) -> Any:
        return self._require_storage(
            self._research_storage_provider,
            "require_research_storage",
            "research",
        )

    def _require_futures_storage(self) -> Any:
        return self._require_storage(
            self._futures_storage_provider,
            "require_futures_storage",
            "futures",
        )

    def _require_fx_storage(self) -> Any:
        return self._require_storage(
            self._fx_storage_provider,
            "require_fx_storage",
            "fx",
        )

    def _require_special_commodity_storage(self) -> Any:
        return self._require_storage(
            self._special_commodity_storage_provider,
            "require_special_commodity_storage",
            "special commodity",
        )

    def _hash(self, payload: Any) -> str:
        return self._hook("stable_hash", self._stable_hash)(payload)

    @staticmethod
    def _stable_hash(payload: Any) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:16]

    @staticmethod
    def _run_financial_storage_call(
        storage: Any,
        method_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run a financial-domain storage call against the split financial DB when available."""
        method = getattr(storage, method_name)
        try:
            inspect.getattr_static(storage, "financial_database_scope")
        except AttributeError:
            scope_factory = None
        else:
            scope_factory = getattr(storage, "financial_database_scope", None)
        if callable(scope_factory):
            try:
                scope = scope_factory()
                enter = getattr(scope, "__enter__")
                getattr(scope, "__exit__")
            except (AttributeError, TypeError):
                scope = None
            if scope is not None and callable(enter):
                with scope:
                    return method(*args, **kwargs)
        return method(*args, **kwargs)

    async def get_local_futures_cycle_inputs_for_dcf(
        self,
        instrument_id: str,
        *,
        industry_membership: Optional[Dict[str, Any]] = None,
        as_of_date: Optional[str] = None,
        governed_exposure_mappings: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Return local futures exposure and diagnostics for cyclical DCF."""
        storage = self._require_futures_storage()
        normalized_id = convert_to_database_format(instrument_id)
        load_mappings = self._hook(
            "_load_futures_exposure_mappings_for_dcf",
            self._load_futures_exposure_mappings_for_dcf,
        )

        def _load() -> Dict[str, Any]:
            exposure = load_mappings(
                storage,
                normalized_id,
                industry_membership=industry_membership,
                governed_exposure_mappings=governed_exposure_mappings,
            )
            if exposure.get("status") != "success":
                return exposure
            diagnostics_by_series: Dict[str, Any] = {}
            for mapping in exposure.get("mappings", []):
                series_ids = []
                if mapping.get("revenue_series_id"):
                    series_ids.append(mapping["revenue_series_id"])
                series_ids.extend(mapping.get("cost_series_ids") or [])
                for series_id in sorted(set(series_ids)):
                    diagnostics_by_series[series_id] = storage.get_cycle_diagnostics(
                        series_id,
                        as_of_date=as_of_date,
                    )
            return {**exposure, "diagnostics_by_series": diagnostics_by_series}

        return await self._to_thread(_load)

    def _load_futures_exposure_mappings_for_dcf(
        self,
        storage: Any,
        instrument_id: str,
        *,
        industry_membership: Optional[Dict[str, Any]],
        governed_exposure_mappings: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        if governed_exposure_mappings is not None:
            mappings = [
                item
                for item in governed_exposure_mappings
                if isinstance(item, dict)
                and item.get("source") == "approved_company_business_profile"
                and str(item.get("exposure_role") or "") in {"revenue", "feedstock_cost", "energy_cost"}
            ]
            return {
                "status": "success" if mappings else "unavailable",
                "instrument_id": instrument_id,
                "mapping_scope": "governed_business_profile",
                "mapping_scope_id": instrument_id,
                "mappings": mappings,
                "input_gaps": [] if mappings else ["approved_company_exposure_mapping_missing"],
            }
        mappings = storage.get_exposure_mappings(scope_type="instrument", scope_id=instrument_id)
        if mappings:
            return {
                "status": "success",
                "instrument_id": instrument_id,
                "mapping_scope": "instrument",
                "mapping_scope_id": instrument_id,
                "mappings": mappings,
                "input_gaps": [],
            }

        candidates_fn = self._hook(
            "_dcf_futures_industry_mapping_candidates",
            self._dcf_futures_industry_mapping_candidates,
        )
        tried_scope_ids: List[str] = []
        for scope_id in candidates_fn(industry_membership):
            tried_scope_ids.append(scope_id)
            mappings = storage.get_exposure_mappings(scope_type="industry", scope_id=scope_id)
            if mappings:
                return {
                    "status": "success",
                    "instrument_id": instrument_id,
                    "mapping_scope": "industry",
                    "mapping_scope_id": scope_id,
                    "mappings": mappings,
                    "input_gaps": [],
                }

        return {
            "status": "missing",
            "instrument_id": instrument_id,
            "mapping_scope": None,
            "mapping_scope_id": None,
            "mappings": [],
            "industry_mapping_candidates": tried_scope_ids,
            "input_gaps": [
                {
                    "field": "futures_exposure_mapping",
                    "requiredness": "cyclical_dcf_optional_until_mapping_rollout",
                    "reason": "no_local_futures_exposure_mapping",
                }
            ],
        }

    @staticmethod
    def _dcf_futures_industry_mapping_candidates(
        industry_membership: Optional[Dict[str, Any]],
    ) -> List[str]:
        if not isinstance(industry_membership, dict):
            return []
        candidate_fields = (
            "industry_code",
            "sw_l3_code",
            "sw_l2_code",
            "sw_l1_code",
            "best_taxonomy_industry_code",
            "mapped_industry_code",
            "industry_name",
            "sw_l3_name",
            "sw_l2_name",
            "sw_l1_name",
            "source_industry_name",
            "mapped_industry_name",
        )
        seen: Set[str] = set()
        candidates: List[str] = []
        for field_name in candidate_fields:
            value = str(industry_membership.get(field_name) or "").strip()
            if not value or value in seen:
                continue
            seen.add(value)
            candidates.append(value)
        return candidates

    async def _get_dcf_industry_membership(
        self,
        storage: Any,
        instrument_id: str,
        *,
        valuation_date: str,
        historical_request: bool,
    ) -> Optional[Dict[str, Any]]:
        """Resolve authoritative Shenwan membership for the DCF valuation date."""
        if historical_request and hasattr(storage, "get_industry_membership_as_of"):
            historical = await self._to_thread(
                storage.get_industry_membership_as_of,
                instrument_id,
                valuation_date,
                taxonomy_system="sw",
                include_snapshot=True,
            )
            normalize_fn = self._hook(
                "_normalize_dcf_historical_industry_membership",
                self._normalize_dcf_historical_industry_membership,
            )
            normalized = await normalize_fn(storage, historical)
            return normalized if normalized else None
        if not hasattr(storage, "get_industry_membership"):
            return None
        return await self._to_thread(
            storage.get_industry_membership,
            instrument_id,
            include_snapshot=False,
        )

    async def _resolve_business_profile_context(
        self,
        storage: Any,
        instrument_id: str,
        *,
        valuation_date: str,
        industry_membership: Optional[Dict[str, Any]],
        include_candidates: bool,
    ) -> Dict[str, Any]:
        """Resolve Phase 1 annual company profile context via read-only PIT adapter."""
        from research.knowledge.company_profile_adapter import (
            CompanyProfileKnowledgeAdapter,
        )

        corpus_root = None
        modules = getattr(self.research_config, "modules", None)
        if isinstance(modules, Mapping):
            cp_cfg = modules.get("company_profile") or {}
            if isinstance(cp_cfg, Mapping):
                corpus_root = cp_cfg.get("research_corpus_root") or cp_cfg.get("corpus_root")
        db_candidate = getattr(storage, "db_path", None)
        research_db_path = (
            db_candidate
            if isinstance(db_candidate, (str, Path)) and str(db_candidate)
            else None
        )
        adapter = CompanyProfileKnowledgeAdapter(
            corpus_root=corpus_root,
            research_db_path=research_db_path,
        )
        return await self._to_thread(
            adapter.get_profile_context,
            instrument_id,
            as_of_date=valuation_date,
            industry_membership=industry_membership,
            include_evidence=bool(include_candidates) or True,
        )

    async def _normalize_dcf_historical_industry_membership(
        self,
        storage: Any,
        historical: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(historical, dict):
            return None
        if historical.get("sw_l1_name"):
            return historical
        if not hasattr(storage, "list_industry_taxonomy_records"):
            return None

        taxonomy_system = str(historical.get("taxonomy_system") or "sw")
        taxonomy_version = str(historical.get("taxonomy_version") or "")
        industry_code = str(
            historical.get("mapped_industry_code")
            or historical.get("official_industry_code")
            or ""
        )
        if not industry_code:
            return None
        nodes: Dict[int, Dict[str, Any]] = {}
        current_code: Optional[str] = industry_code
        while current_code and len(nodes) < 3:
            rows = await self._to_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=taxonomy_system,
                taxonomy_version=taxonomy_version,
                industry_code=current_code,
                active_only=False,
                limit=1,
            )
            if not rows:
                return None
            node = rows[0]
            nodes[int(node.get("industry_level") or 0)] = node
            current_code = node.get("parent_code")
        if not nodes:
            return None

        leaf = nodes[max(nodes)]
        normalized = deepcopy(historical)
        normalized.update(
            {
                "industry_code": leaf.get("industry_code"),
                "industry_name": leaf.get("industry_name"),
                "industry_level": leaf.get("industry_level"),
                "parent_code": leaf.get("parent_code"),
                "mapping_status": "authoritative",
                "sw_l1_code": (nodes.get(1) or {}).get("industry_code"),
                "sw_l1_name": (nodes.get(1) or {}).get("industry_name"),
                "sw_l2_code": (nodes.get(2) or {}).get("industry_code"),
                "sw_l2_name": (nodes.get(2) or {}).get("industry_name"),
                "sw_l3_code": (nodes.get(3) or {}).get("industry_code"),
                "sw_l3_name": (nodes.get(3) or {}).get("industry_name"),
            }
        )
        return normalized

    async def _enrich_dcf_bundle_with_local_shares(
        self,
        storage: Any,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        *,
        valuation_date: str,
    ) -> Dict[str, Any]:
        """Attach the latest locally available share count to the DCF bundle."""
        if not hasattr(storage, "get_latest_valuation_input"):
            return financial_bundle
        try:
            valuation_input = await self._to_thread(
                storage.get_latest_valuation_input,
                instrument_id,
                as_of_date=valuation_date,
                include_diagnostics=True,
            )
        except Exception:
            return financial_bundle
        if not isinstance(valuation_input, dict):
            return financial_bundle
        try:
            shares = float(valuation_input.get("shares_outstanding"))
        except (TypeError, ValueError):
            return financial_bundle
        if shares <= 0:
            return financial_bundle

        enriched = deepcopy(financial_bundle)
        enriched["shares_outstanding"] = shares
        latest_facts = enriched.setdefault("latest_facts", {})
        if isinstance(latest_facts, dict):
            latest_facts["shares_outstanding"] = shares
        lineage = enriched.get("lineage")
        if not isinstance(lineage, dict):
            lineage = {}
            enriched["lineage"] = lineage
        share_lineage = {
            "value": shares,
            "as_of_date": valuation_input.get("as_of_date"),
            "data_as_of": valuation_input.get("data_as_of"),
            "source": valuation_input.get("source"),
            "source_mode": valuation_input.get("source_mode"),
            "input_kind": valuation_input.get("input_kind"),
            "unit": valuation_input.get("unit"),
            "quality_flag": "local_point_in_time_valuation_input",
        }
        share_lineage["lineage_hash"] = self._hash(share_lineage)
        lineage["shares_outstanding"] = share_lineage
        return enriched

    async def _get_dcf_risk_free_rate_context(
        self,
        storage: Any,
        *,
        valuation_date: str,
        exchange: Optional[str],
        currency: str,
    ) -> Optional[Dict[str, Any]]:
        """Resolve the local China 10Y yield for RMB A-share DCF."""
        if str(exchange or "").upper() not in {"SSE", "SZSE", "BSE"}:
            return None
        if str(currency or "CNY").upper() != "CNY":
            return None
        if not (
            hasattr(storage, "list_risk_free_rate_series")
            and hasattr(storage, "get_risk_free_rate_observations")
        ):
            return None
        series_rows = await self._to_thread(storage.list_risk_free_rate_series)
        if not isinstance(series_rows, list):
            return None
        series = next(
            (item for item in series_rows if item.get("series_id") == "china_treasury_10y"),
            None,
        )
        if not series:
            return None
        observations = await self._to_thread(
            storage.get_risk_free_rate_observations,
            "china_treasury_10y",
            start_date=(date.fromisoformat(valuation_date) - timedelta(days=31)).isoformat(),
            end_date=valuation_date,
        )
        if not isinstance(observations, list):
            return None
        if not observations:
            observations = await self._to_thread(
                storage.get_risk_free_rate_observations,
                "china_treasury_10y",
                end_date=valuation_date,
            )
            if not isinstance(observations, list):
                return None
        eligible = [
            item
            for item in observations
            if item.get("value") is not None
            and str(item.get("observation_date") or "")[:10] <= valuation_date
        ]
        if not eligible:
            return None
        observation = max(eligible, key=lambda item: str(item.get("observation_date") or ""))
        raw_value = float(observation["value"])
        unit = str(series.get("unit") or "")
        decimal_value = raw_value / 100.0 if unit == "percent_annual" else raw_value
        context = {
            "assumption_key": "risk_free_rate_rmb_10y",
            "series_id": "china_treasury_10y",
            "value": decimal_value,
            "raw_value": raw_value,
            "unit": "rate_decimal_annual",
            "raw_unit": unit,
            "currency": series.get("currency") or "CNY",
            "tenor": series.get("tenor") or "10Y",
            "as_of_date": observation.get("observation_date"),
            "last_updated_at": series.get("updated_at"),
            "source": observation.get("source") or series.get("source"),
            "source_mode": observation.get("source_mode") or series.get("source_mode"),
            "source_profile": series.get("source_profile"),
            "quality_flag": "local_interests_db_observation",
            "fallback_used": False,
            "database": "interests.db",
        }
        context["lineage_hash"] = self._hash(context)
        return context

    async def _get_dcf_special_commodity_context(
        self,
        *,
        valuation_date: Optional[str],
        target_currency: Optional[str] = None,
        business_profile_context: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return company-bound, point-in-time special-commodity DCF inputs."""
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        special_cfg = (module_cfg or {}).get("special_commodity_market_data", {})
        if not special_cfg or not special_cfg.get("enabled", False):
            return None
        company_mappings = [
            item
            for item in (
                business_profile_context.get("executable_exposure_mappings")
                if isinstance(business_profile_context, dict)
                else []
            )
            if isinstance(item, dict)
            and item.get("source") == "approved_company_business_profile"
        ]
        mappings = [
            item for item in company_mappings if item.get("market_data_family") == "special_commodity"
        ]
        if not mappings:
            return None
        raw_valuation_time = str(valuation_date or get_shanghai_time().date().isoformat())
        target_date = raw_valuation_time[:10]
        if "T" in raw_valuation_time or " " in raw_valuation_time:
            valuation_cutoff = datetime.fromisoformat(raw_valuation_time.replace("Z", "+00:00"))
            if valuation_cutoff.tzinfo is None or valuation_cutoff.utcoffset() is None:
                raise ValueError("commodity valuation timestamp must be timezone-aware")
        else:
            valuation_cutoff = datetime.combine(
                date.fromisoformat(target_date),
                datetime.max.time(),
                tzinfo=get_shanghai_time().tzinfo,
            )
        valuation_cutoff_iso = valuation_cutoff.isoformat()
        selected_series_ids = sorted(
            {
                str(series_id)
                for mapping in mappings
                for series_id in [
                    mapping.get("revenue_series_id"),
                    *(mapping.get("cost_series_ids") or []),
                ]
                if series_id
            }
        )
        blockers: List[str] = []
        warnings: List[str] = []
        if len(selected_series_ids) != 1:
            blockers.append("multiple_company_special_commodity_series_require_spread")
        if len(mappings) != 1:
            blockers.append("multiple_company_special_commodity_mappings_require_review")
        if any(item.get("market_data_family") != "special_commodity" for item in company_mappings):
            blockers.append("multiple_company_market_families_require_spread")
        selected_mapping = mappings[0] if len(mappings) == 1 else None
        if (
            isinstance(selected_mapping, dict)
            and selected_mapping.get("exposure_role") in {"feedstock_cost", "energy_cost"}
        ):
            blockers.append(
                "special_commodity_cost_leg_requires_cross_market_spread_resolver"
                if selected_mapping.get("spread_ids")
                else "cost_only_special_commodity_requires_approved_spread"
            )
        try:
            storage = self._require_special_commodity_storage()
        except Exception as exc:
            return {
                "status": "blocked",
                "source_policy": "local_commodity_db_only",
                "blockers": ["special_commodity_market_data_unavailable"],
                "warnings": [str(exc)],
                "valuation_date": target_date,
                "exposure_mappings": mappings,
            }

        def _load_series_diagnostics() -> tuple[Dict[str, Any], List[str]]:
            output: Dict[str, Any] = {}
            local_blockers: List[str] = []
            diagnostic_cfg = (module_cfg or {}).get("diagnostics", {})
            configured_lookbacks = diagnostic_cfg.get("lookback_years") or [3]
            lookback_years = min(int(item) for item in configured_lookbacks)
            min_observation_ratio = float(diagnostic_cfg.get("min_observation_ratio", 0.7))
            start_date = (
                date.fromisoformat(target_date) - timedelta(days=int(365.25 * lookback_years))
            ).isoformat()
            for series_id in selected_series_ids:
                series = storage.get_series(series_id)
                if not series or not series.get("active"):
                    local_blockers.append(f"inactive_or_missing_series:{series_id}")
                    continue
                observations = storage.read_observations(
                    series_id=series_id,
                    start_date=start_date,
                    end_date=target_date,
                    available_at_lte=valuation_cutoff_iso,
                )
                numeric: List[Dict[str, Any]] = []
                for item in observations:
                    try:
                        value = float(item.get("value"))
                    except (TypeError, ValueError):
                        continue
                    if (
                        not math.isfinite(value)
                        or str(item.get("observation_date") or "")[:10] > target_date
                    ):
                        continue
                    numeric.append(item)
                if not numeric:
                    local_blockers.append(f"temporal_availability_missing:{series_id}")
                    continue
                latest = max(
                    numeric,
                    key=lambda item: (
                        str(item.get("observation_date") or ""),
                        str(item.get("source_profile") or ""),
                    ),
                )
                values = sorted(float(item["value"]) for item in numeric)
                latest_value = float(latest["value"])
                count = len(values)
                observations_per_year = {
                    "daily": 252,
                    "weekly": 52,
                    "ten_day": 36,
                    "monthly": 12,
                    "quarterly": 4,
                    "annual": 1,
                }.get(str(series.get("frequency") or "").lower())
                expected_count = observations_per_year * lookback_years if observations_per_year else count
                min_required = max(2, int(expected_count * min_observation_ratio))
                if count < min_required:
                    local_blockers.append(
                        f"insufficient_cycle_observations:{series_id}:{count}/{min_required}"
                    )
                midpoint = count // 2
                median = (
                    values[midpoint]
                    if count % 2
                    else (values[midpoint - 1] + values[midpoint]) / 2.0
                )
                mean = sum(values) / count
                percentile = sum(value <= latest_value for value in values) / count
                latest_identity = {
                    key: latest.get(key)
                    for key in (
                        "series_id",
                        "observation_date",
                        "source_profile",
                        "value",
                        "currency",
                        "unit",
                        "quality_flag",
                        "raw_payload_hash",
                        "row_version",
                        "available_at",
                        "availability_quality",
                        "release_status",
                    )
                }
                output[series_id] = {
                    "series": series,
                    "latest_observation": latest_identity,
                    "diagnostic": {
                        "series_id": series_id,
                        "as_of_date": latest.get("observation_date"),
                        "latest_price": latest_value,
                        "mean_price": mean,
                        "median_price": median,
                        "percentile": percentile,
                        "mean_deviation_pct": (latest_value - mean) / mean if mean else None,
                        "cycle_state": (
                            "high" if percentile >= 0.75 else "low" if percentile <= 0.25 else "normal"
                        ),
                        "lookback_years": lookback_years,
                        "observation_count": count,
                        "min_required_observations": min_required,
                        "history_coverage_ratio": min(
                            1.0,
                            count / expected_count if expected_count else 0.0,
                        ),
                        "availability_quality": latest.get("availability_quality"),
                        "available_at": latest.get("available_at"),
                    },
                }
            return output, local_blockers

        diagnostics_by_series, series_blockers = await self._to_thread(_load_series_diagnostics)
        blockers.extend(series_blockers)
        selected_series_id = selected_series_ids[0] if len(selected_series_ids) == 1 else None
        selected_payload = diagnostics_by_series.get(selected_series_id or "")
        selected_diagnostic = (
            selected_payload.get("diagnostic") if isinstance(selected_payload, dict) else None
        )
        selected_observation = (
            selected_payload.get("latest_observation") if isinstance(selected_payload, dict) else None
        )
        commodity_price_assumption = (
            selected_diagnostic.get("latest_price")
            if isinstance(selected_diagnostic, dict)
            else None
        )
        fx_checks: List[Dict[str, Any]] = []
        target = str(target_currency or "").upper() or None
        observation_currency = str((selected_observation or {}).get("currency") or "").upper()
        if (
            commodity_price_assumption is not None
            and target
            and observation_currency
            and observation_currency != target
        ):
            try:
                fx_storage = self._require_fx_storage()
                fx_cfg = self.research_config.modules.get("fx_market_data", {})
                from research.fx_market_data import FxReadService

                converted = await self._to_thread(
                    FxReadService(fx_storage, fx_cfg).convert,
                    from_currency=observation_currency,
                    to_currency=target,
                    amount=float(commodity_price_assumption),
                    observation_date=str((selected_observation or {}).get("observation_date") or ""),
                    max_lag_days=None,
                )
            except Exception as exc:
                converted = {
                    "success": False,
                    "status": "blocked",
                    "reason": "fx_conversion_check_failed",
                    "blockers": [str(exc)],
                }
            fx_checks.append(
                {
                    "series_id": selected_series_id,
                    "observation_date": (selected_observation or {}).get("observation_date"),
                    "from_currency": observation_currency,
                    "to_currency": target,
                    "fx_conversion": converted,
                }
            )
            if converted.get("success"):
                commodity_price_assumption = converted.get("converted_amount")
            else:
                blockers.append("requires_fx_conversion")
                commodity_price_assumption = None
        model_eligible = not blockers
        context = {
            "status": "ready" if model_eligible else "blocked",
            "valuation_date": target_date,
            "source_policy": "local_commodity_db_only",
            "mapping_scope": "approved_company_business_profile",
            "mapping_scope_id": (
                business_profile_context.get("instrument_id")
                if isinstance(business_profile_context, dict)
                else None
            ),
            "target_currency": target,
            "selected_series_id": selected_series_id,
            "selected_mapping": selected_mapping,
            "exposure_mappings": mappings,
            "diagnostics_by_series": {
                series_id: payload["diagnostic"]
                for series_id, payload in diagnostics_by_series.items()
            },
            "diagnostic": selected_diagnostic,
            "commodity_price_assumption": commodity_price_assumption if model_eligible else None,
            "cycle_index_level": (
                selected_diagnostic.get("percentile")
                if model_eligible and isinstance(selected_diagnostic, dict)
                else None
            ),
            "price_percentile": (
                selected_diagnostic.get("percentile")
                if isinstance(selected_diagnostic, dict)
                else None
            ),
            "cycle_state": (
                selected_diagnostic.get("cycle_state")
                if isinstance(selected_diagnostic, dict)
                else None
            ),
            "latest_observation": selected_observation,
            "fx_checks": fx_checks,
            "blockers": sorted(set(blockers)),
            "warnings": sorted(set(warnings)),
        }
        context["lineage_hash"] = self._hash(context)
        return context

    async def _get_dcf_fx_context(
        self,
        *,
        valuation_date: Optional[str],
        research_mode: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Return local FX assumptions for DCF without remote fetches."""
        module_cfg = self.research_config.modules.get("fx_market_data", {})
        if not module_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "source_policy": "local_fx_db_only",
                "blockers": ["fx_market_data_disabled"],
                "warnings": [],
                "assumptions": {},
                "research_mode": research_mode,
            }
        target_date = str(valuation_date or get_shanghai_time().date().isoformat())[:10]
        quality_cfg = module_cfg.get("quality") or {}
        max_lag_days = int(quality_cfg.get("max_stale_observation_days") or 5)
        assumptions: Dict[str, Dict[str, Any]] = {}
        blockers: List[str] = []
        warnings: List[str] = []
        try:
            storage = self._require_fx_storage()
            from research.fx_market_data import (
                FxReadService,
                build_dcf_fx_context_from_local_service,
            )

            service = FxReadService(storage, module_cfg)
            return await self._to_thread(
                build_dcf_fx_context_from_local_service,
                service,
                module_cfg,
                valuation_date=target_date,
                research_mode=research_mode,
            )
        except Exception as e:
            blockers.append("fx_market_data_unavailable")
            warnings.append(str(e))
        status = (
            "ready"
            if not blockers
            else ("research_fallback_required" if research_mode else "blocked")
        )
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

    async def _get_dcf_futures_cycle_context(
        self,
        instrument_id: str,
        *,
        valuation_date: Optional[str] = None,
        industry_membership: Optional[Dict[str, Any]] = None,
        business_profile_context: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return compact local futures diagnostics for DCF, if configured."""
        module_cfg = self.research_config.modules.get("commodity_market_data", {})
        if not module_cfg.get("enabled", False):
            return None
        try:
            research_storage = self._require_research_storage()
            if industry_membership is None:
                industry_membership = await self._to_thread(
                    research_storage.get_industry_membership,
                    instrument_id,
                    include_snapshot=False,
                )
        except Exception:
            industry_membership = None
        futures_inputs_fn = self._hook(
            "get_local_futures_cycle_inputs_for_dcf",
            self.get_local_futures_cycle_inputs_for_dcf,
        )
        try:
            payload = await futures_inputs_fn(
                instrument_id,
                industry_membership=industry_membership,
                as_of_date=valuation_date,
                governed_exposure_mappings=(
                    business_profile_context.get("executable_exposure_mappings")
                    if isinstance(business_profile_context, dict)
                    else None
                ),
            )
        except RuntimeError:
            return None
        if payload.get("status") != "success":
            return None
        diagnostics_by_series = payload.get("diagnostics_by_series") or {}
        strength_fn = self._hook("_dcf_mapping_strength", self._dcf_mapping_strength)
        eligible_mappings = sorted(
            payload.get("mappings") or [],
            key=lambda item: (
                -strength_fn(item.get("transmission_strength")),
                str(item.get("exposure_role") or ""),
                str(item.get("mapping_id") or ""),
            ),
        )
        if not eligible_mappings:
            return None
        selected_mapping = eligible_mappings[0]
        top_strength = strength_fn(selected_mapping.get("transmission_strength"))
        equally_material = [
            item
            for item in eligible_mappings
            if strength_fn(item.get("transmission_strength")) == top_strength
        ]
        if len(equally_material) > 1:
            return None
        selected_series_id = selected_mapping.get("revenue_series_id") or next(
            iter(selected_mapping.get("cost_series_ids") or []), None
        )
        selected_diagnostic = None
        for series_id in [selected_series_id]:
            diagnostics = diagnostics_by_series.get(series_id) or []
            if not isinstance(diagnostics, list) or not diagnostics:
                continue
            selected_diagnostic = next(
                (
                    item
                    for item in diagnostics
                    if item.get("lookback_years") == 10 and item.get("percentile") is not None
                ),
                None,
            ) or next(
                (item for item in diagnostics if item.get("percentile") is not None),
                diagnostics[0],
            )
            break
        if not selected_diagnostic:
            return None
        selected_series_diagnostics = diagnostics_by_series.get(selected_series_id) or []
        diagnostics_summary = {
            str(item.get("lookback_years")): {
                "latest_price": item.get("latest_price"),
                "mean_price": item.get("mean_price"),
                "median_price": item.get("median_price"),
                "percentile": item.get("percentile"),
                "mean_deviation_pct": item.get("mean_deviation_pct"),
                "cycle_state": item.get("cycle_state"),
                "as_of_date": item.get("as_of_date"),
                "history_coverage_ratio": item.get("history_coverage_ratio"),
                "observation_count": item.get("observation_count"),
            }
            for item in selected_series_diagnostics
            if item.get("lookback_years") is not None
        }
        return {
            "status": "success",
            "instrument_id": instrument_id,
            "mapping_scope": payload.get("mapping_scope"),
            "mapping_scope_id": payload.get("mapping_scope_id"),
            "selected_series_id": selected_series_id,
            "commodity_price_assumption": selected_diagnostic.get("latest_price"),
            "cycle_index_level": selected_diagnostic.get("percentile"),
            "midcycle_price_candidate": selected_diagnostic.get("mean_price")
            or selected_diagnostic.get("median_price"),
            "price_percentile": selected_diagnostic.get("percentile"),
            "cycle_state": selected_diagnostic.get("cycle_state"),
            "diagnostic_as_of_date": selected_diagnostic.get("as_of_date"),
            "diagnostic_lookback_years": selected_diagnostic.get("lookback_years"),
            "diagnostics_summary": diagnostics_summary,
            "diagnostic": selected_diagnostic,
            "selected_mapping": selected_mapping,
            "economic_role": selected_mapping.get("exposure_role"),
            "exposure_mappings": payload.get("mappings") or [],
            "diagnostics_by_series": diagnostics_by_series,
            "input_gaps": payload.get("input_gaps") or [],
            "source_policy": "local_futures_db_only",
            "business_profile_version": (
                business_profile_context.get("profile_version")
                if isinstance(business_profile_context, dict)
                else None
            ),
            "business_profile_lineage_hash": (
                business_profile_context.get("lineage_hash")
                if isinstance(business_profile_context, dict)
                else None
            ),
        }

    @staticmethod
    def _dcf_mapping_strength(value: Any) -> float:
        """Normalize the persisted categorical/decimal mapping materiality."""
        if isinstance(value, str):
            normalized = value.strip().lower()
            categorical = {"low": 0.25, "medium": 0.5, "high": 0.75}
            if normalized in categorical:
                return categorical[normalized]
            value = normalized
        try:
            return float(value or 0.0)
        except (TypeError, ValueError):
            return 0.0

    def _resolve_quotes_db_path(self, storage: Any) -> Optional[str]:
        """Resolve quotes SQLite path from config, storage, or db_ops without hardcoding."""
        storage_cfg = getattr(self.research_config, "storage", None)
        for candidate in (
            getattr(storage_cfg, "quotes_db_path", None),
            getattr(storage, "quotes_db_path", None),
            getattr(getattr(getattr(self.db_ops, "db", None), "db_path", None), "as_posix", lambda: None)(),
            getattr(getattr(self.db_ops, "db", None), "db_path", None),
        ):
            if candidate:
                return str(candidate)
        return None

    def _enrich_dcf_bundle_with_corporate_action_dividends(
        self,
        storage: Any,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        *,
        valuation_date: str,
    ) -> Dict[str, Any]:
        """Derive PIT dividend_payout_ratio from canonical corporate action cash dividends."""
        from research.dcf_input_governance import (
            derive_dividend_payout_ratio,
            load_canonical_dividend_rows,
        )

        latest_facts = financial_bundle.get("latest_facts") if isinstance(financial_bundle.get("latest_facts"), dict) else {}
        if financial_bundle.get("dividend_payout_ratio") is not None or latest_facts.get("dividend_payout_ratio") is not None:
            return financial_bundle
        rows: List[Dict[str, Any]] = []
        if hasattr(storage, "get_canonical_corporate_actions"):
            try:
                loaded = storage.get_canonical_corporate_actions(instrument_id)
                rows = loaded if isinstance(loaded, list) else []
            except Exception:
                rows = []
        else:
            rows = load_canonical_dividend_rows(self._resolve_quotes_db_path(storage), instrument_id)
        if not rows:
            return financial_bundle
        net_income = (
            financial_bundle.get("net_income_parent")
            or latest_facts.get("net_income_parent")
            or financial_bundle.get("net_income")
            or latest_facts.get("net_income")
        )
        shares = financial_bundle.get("shares_outstanding") or latest_facts.get("shares_outstanding")
        payout = derive_dividend_payout_ratio(rows, valuation_date=valuation_date, net_income=net_income, shares_outstanding=shares)
        enriched = deepcopy(financial_bundle)
        lineage = enriched.setdefault("lineage", {})
        if isinstance(lineage, dict):
            lineage["dividend_payout_ratio"] = payout
        if payout.get("status") == "success" and payout.get("value") is not None:
            enriched["dividend_payout_ratio"] = payout["value"]
            ef = enriched.setdefault("latest_facts", {})
            if isinstance(ef, dict):
                ef["dividend_payout_ratio"] = payout["value"]
        return enriched

    def _enrich_dcf_bundle_with_broker_risk_control_facts(
        self,
        storage: Any,
        instrument_id: str,
        financial_bundle: Dict[str, Any],
        *,
        valuation_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Merge local broker risk-control canonical facts into the DCF input bundle with PIT cutoff."""
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            BROKER_RISK_CONTROL_CANONICAL_FACTS,
            BROKER_RISK_CONTROL_SOURCE_PROFILE,
        )
        from research.dcf_input_governance import estimate_a_share_filing_deadline

        if not hasattr(storage, "get_financial_numeric_facts"):
            return financial_bundle
        enriched = deepcopy(financial_bundle)
        latest_facts = enriched.setdefault("latest_facts", {})
        if not isinstance(latest_facts, dict):
            latest_facts = {}
            enriched["latest_facts"] = latest_facts
        lineage = enriched.setdefault("lineage", {})
        if not isinstance(lineage, dict):
            lineage = {}
            enriched["lineage"] = lineage
        run_fin_call = self._hook("run_financial_storage_call", self._run_financial_storage_call)
        eligible_fn = self._hook("_broker_risk_control_fact_is_current_eligible", self._broker_risk_control_fact_is_current_eligible)
        select_fn = self._hook("_select_latest_broker_risk_control_fact", self._select_latest_broker_risk_control_fact)
        find_manifest_fn = self._hook("_find_financial_source_manifest", self._find_financial_source_manifest)
        cutoff = str(valuation_date or "").strip()[:10] or None

        def _row_available_date(row: Dict[str, Any]) -> Optional[str]:
            direct = str(row.get("data_available_date") or "").strip()[:10]
            if direct:
                return direct
            manifest = find_manifest_fn(storage, instrument_id=instrument_id, report_period=row.get("report_period"), source=row.get("source"), source_file_id=row.get("source_file_id"))
            manifest_date = str((manifest or {}).get("published_at") or (manifest or {}).get("downloaded_at") or "").strip()[:10]
            if manifest_date:
                return manifest_date
            report_period = str(row.get("report_period") or "").strip()[:10]
            return estimate_a_share_filing_deadline(report_period) if report_period else None

        selected_rows: Dict[str, Dict[str, Any]] = {}
        excluded_future_facts: Dict[str, int] = {}
        for canonical_name in BROKER_RISK_CONTROL_CANONICAL_FACTS:
            if latest_facts.get(canonical_name) is not None or enriched.get(canonical_name) is not None:
                continue
            try:
                rows = run_fin_call(storage, "get_financial_numeric_facts", instrument_id, include_history=True, canonical_fact_name=canonical_name, limit=16)
            except Exception:
                continue
            if not isinstance(rows, list):
                continue
            eligible_rows: List[Dict[str, Any]] = []
            for row in rows:
                if not eligible_fn(instrument_id, row):
                    continue
                if cutoff is not None:
                    avail_date = _row_available_date(row)
                    if not avail_date or avail_date > cutoff:
                        excluded_future_facts[canonical_name] = excluded_future_facts.get(canonical_name, 0) + 1
                        continue
                eligible_rows.append(row)
            row = select_fn(eligible_rows)
            if row is None:
                continue
            selected_rows[canonical_name] = row
            latest_facts.setdefault(canonical_name, row.get("fact_value"))
            enriched.setdefault(canonical_name, row.get("fact_value"))

        if not selected_rows:
            if excluded_future_facts:
                lineage["broker_risk_control_pit_excluded"] = {"valuation_date": cutoff, "excluded_future_counts": excluded_future_facts}
            return enriched

        facts_lineage = {}
        for canonical_name, row in selected_rows.items():
            raw_fact = row.get("raw_fact") or {}
            dimensions = row.get("dimensions") or {}
            source_file_id = row.get("source_file_id")
            manifest = find_manifest_fn(storage, instrument_id=instrument_id, report_period=row.get("report_period"), source=row.get("source"), source_file_id=source_file_id)
            facts_lineage[canonical_name] = {
                "canonical_fact_name": canonical_name,
                "report_period": row.get("report_period"),
                "source_profile": raw_fact.get("source_profile"),
                "source": row.get("source"),
                "source_mode": row.get("source_mode"),
                "source_file_id": source_file_id,
                "unit": row.get("unit"),
                "canonical_unit": row.get("canonical_unit"),
                "data_available_date": row.get("data_available_date") or (manifest or {}).get("published_at") or (manifest or {}).get("downloaded_at"),
                "parser_version": row.get("parser_version"),
                "report_scope": dimensions.get("report_scope") or raw_fact.get("report_scope"),
                "physical_table": row.get("physical_table"),
            }
        lineage["broker_risk_control"] = {
            "source_profile": "broker_regulatory_financial_facts",
            "primary_source_profile": BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            "supplementary_source_profile": BROKER_RISK_CONTROL_SOURCE_PROFILE,
            "valuation_date_cutoff": cutoff,
            "excluded_future_counts": excluded_future_facts,
            "facts": facts_lineage,
        }
        net_capital_lineage = facts_lineage.get("net_capital") or {}
        if net_capital_lineage:
            latest_facts.setdefault("net_capital_report_scope", net_capital_lineage.get("report_scope"))
            enriched.setdefault("net_capital_report_scope", net_capital_lineage.get("report_scope"))
            latest_facts.setdefault("net_capital_data_available_date", net_capital_lineage.get("data_available_date"))
        return enriched

    def _broker_risk_control_fact_is_current_eligible(
        self,
        instrument_id: str,
        row: Dict[str, Any],
    ) -> bool:
        """Fail closed for annual-report PDF facts under a pending decision."""
        from research.announcement_assets.models import EffectiveDecisionState
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
        )

        raw_fact = row.get("raw_fact") or {}
        if (
            not isinstance(raw_fact, dict)
            or raw_fact.get("source_profile") != BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
        ):
            return True
        report_period = str(row.get("report_period") or "")
        try:
            fiscal_year = int(report_period[:4])
        except (TypeError, ValueError):
            return False
        access_fn = self._hooks.get("get_announcement_asset_access")
        if not callable(access_fn):
            return False
        try:
            access = access_fn(initialize_schema=False)
            if not access.repository.schema_initialized():
                return False
            report = access.repository.get_effective_report(instrument_id, fiscal_year)
        except (AttributeError, OSError, RuntimeError, ValueError):
            return False
        if report is None:
            return False
        if report.decision_state in {
            EffectiveDecisionState.AMBIGUOUS,
            EffectiveDecisionState.PROVISIONAL,
        }:
            return False
        source_asset_id = str(
            raw_fact.get("annual_report_asset_id") or raw_fact.get("source_asset_id") or ""
        )
        if not source_asset_id or source_asset_id != report.asset_id:
            return False
        source_observation_version = str(raw_fact.get("annual_report_observation_version") or "")
        if source_observation_version and source_observation_version != str(report.version_id):
            return False
        source_content_hash = str(raw_fact.get("annual_report_content_hash") or "").lower()
        return not source_content_hash or source_content_hash == str(
            report.content_hash or ""
        ).lower()

    def _select_latest_broker_risk_control_fact(
        self,
        rows: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        from research.broker_risk_control import (
            BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            BROKER_RISK_CONTROL_SOURCE_PROFILE,
        )

        research_config = getattr(self, "research_config", None)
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

    @staticmethod
    def _find_financial_source_manifest(
        storage: Any,
        *,
        instrument_id: str,
        report_period: Optional[str],
        source: Optional[str],
        source_file_id: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        if not hasattr(storage, "get_financial_source_file_manifests"):
            return None
        try:
            manifests = DcfContextAssembler._run_financial_storage_call(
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

    def _enrich_dcf_bundle_with_regulatory_facts(
        self, storage: Any, instrument_id: str, financial_bundle: Dict[str, Any], *, valuation_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Delegate PIT bank/insurance regulatory enrichment to financial_regulatory_extractor."""
        from research.financial_regulatory_extractor import enrich_dcf_bundle_with_regulatory_facts
        return enrich_dcf_bundle_with_regulatory_facts(storage, instrument_id, financial_bundle, valuation_date=valuation_date)

    async def resolve_historical_sw_index_code(
        self, storage: Any, industry_membership: Optional[Dict[str, Any]], benchmark_field: Optional[str]
    ) -> Optional[str]:
        """Resolve sw_index_code from taxonomy records or index-analysis name lookup."""
        if not isinstance(industry_membership, dict):
            return None
        node_name: Optional[str] = None
        code = str(industry_membership.get(str(benchmark_field or "")) or industry_membership.get("official_industry_code") or "").strip()
        if code and hasattr(storage, "list_industry_taxonomy_records"):
            rows = await self._to_thread(
                storage.list_industry_taxonomy_records,
                taxonomy_system=str(industry_membership.get("taxonomy_system") or "sw"),
                taxonomy_version=str(industry_membership.get("taxonomy_version") or ""),
                industry_code=code, active_only=False, limit=1,
            )
            if rows:
                alias = str((rows[0] or {}).get("sw_index_code") or "").strip()
                if alias:
                    return alias
                node_name = str((rows[0] or {}).get("industry_name") or "").strip() or None
        names = [n for n in dict.fromkeys([
            node_name, industry_membership.get("sw_l2_name"),
            industry_membership.get("sw_l1_name"), industry_membership.get("sw_l3_name"),
        ]) if n]
        if not names or not hasattr(storage, "get_connection"):
            return None
        def _lookup_by_name() -> Optional[str]:
            with storage.get_connection() as conn:
                if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='industry_index_analysis_daily'").fetchone():
                    return None
                for nm in names:
                    norm = str(nm).replace("Ⅱ", "").replace("II", "").strip()
                    hit = conn.execute(
                        "SELECT sw_index_code FROM industry_index_analysis_daily "
                        "WHERE sw_index_name = ? OR REPLACE(REPLACE(sw_index_name, 'Ⅱ', ''), 'II', '') = ? "
                        "GROUP BY sw_index_code ORDER BY COUNT(*) DESC LIMIT 1",
                        (str(nm), norm),
                    ).fetchone()
                    if hit and hit[0]:
                        return str(hit[0])
            return None
        return await self._to_thread(_lookup_by_name)

    async def resolve_cyclical_commodity_context(
        self, instrument_id: str, *, valuation_date: str, business_profile_context: Optional[Dict[str, Any]],
        futures_db_path: Optional[str] = None, lookback_years: int = 5,
    ) -> Optional[Dict[str, Any]]:
        """Compute PIT commodity price percentile context for cyclical_fcff_midcycle.v1."""
        import sqlite3
        if not isinstance(business_profile_context, dict):
            return None
        raw_maps = [m for m in (business_profile_context.get("executable_exposure_mappings") or []) if isinstance(m, dict) and m.get("price_series_id")]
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
        cutoff = str(valuation_date)[:10]
        start = (date.fromisoformat(cutoff) - timedelta(days=int(365.25 * lookback_years))).isoformat()
        candidate_paths: List[Path] = [Path(futures_db_path)] if futures_db_path else []
        for getter in (self._require_special_commodity_storage, self._require_futures_storage):
            try:
                p = getattr(getter(), "db_path", None)
                if isinstance(p, (str, Path)) and str(p):
                    candidate_paths.append(Path(p))
            except Exception:
                continue
        candidate_paths = [p for p in dict.fromkeys(candidate_paths) if p.is_file()]
        if not candidate_paths:
            return None

        def _query() -> Optional[tuple[Dict[str, Any], str, List[tuple[str, float]]]]:
            for mapping in ranked_maps:
                sid = str(mapping["price_series_id"])
                for db_path in candidate_paths:
                    with sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True) as conn:
                        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                        if "commodity_price_observations" in tables:
                            fetched = conn.execute(
                                "SELECT observation_date, value FROM commodity_price_observations "
                                "WHERE series_id = ? AND observation_date >= ? AND observation_date <= ? AND value IS NOT NULL "
                                "ORDER BY observation_date ASC", (sid, start, cutoff),
                            ).fetchall()
                            if fetched:
                                return mapping, sid, [(str(r[0])[:10], float(r[1])) for r in fetched if r[1] is not None]
                        if "futures_price_bars" in tables:
                            fetched = conn.execute(
                                "SELECT series_id, trade_date, COALESCE(settlement, close) FROM futures_price_bars "
                                "WHERE (series_id = ? OR series_id = ?) AND trade_date >= ? AND trade_date <= ? "
                                "AND COALESCE(settlement, close) IS NOT NULL ORDER BY trade_date ASC",
                                (sid, f"{sid}.main", start, cutoff),
                            ).fetchall()
                            if fetched:
                                matched = str(fetched[-1][0])
                                return mapping, matched, [(str(r[1])[:10], float(r[2])) for r in fetched if r[2] is not None]
            return None

        found = await self._to_thread(_query)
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
            "instrument_id": instrument_id, "series_id": matched_series_id,
            "commodity_id": chosen.get("commodity_id"), "exposure_role": chosen.get("exposure_role"),
            "direction": chosen.get("direction") or "positive", "review_status": chosen.get("review_status"),
            "governance_tier": chosen.get("governance_tier"), "evidence_id": chosen.get("evidence_id"),
            "data_available_date": chosen.get("data_available_date"), "latest_observation_date": latest_date,
            "latest_price": latest_price, "median_price": median_price, "mean_price": mean_price,
            "price_percentile": round(percentile, 4), "cycle_state": cycle_state, "observation_count": n,
        }
