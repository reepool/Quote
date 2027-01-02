"""Professional DCF assumptions, input bundles, model selection, and utilities."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Tuple

from research.listed_broker_dealer_scope import resolve_listed_broker_dealer_scope

from .models import (
    DEFAULT_PROFESSIONAL_DCF_CONFIG,
    DcfAssumptionSource,
    DcfAssumptionValue,
    DcfInputBundle,
)


UNBYPASSABLE_PIT_BLOCKERS = frozenset(
    {
        "financial_fact_after_valuation_date",
        "no_pit_financial_data_before_valuation_date",
        "future_data_leakage",
    }
)


class _DcfAssumptionsMixin:
    """Assumption governance, input bundling, model selection, and scalar helpers."""

    def build_input_bundle(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        valuation_date: str,
        overrides: Dict[str, Any],
        research_mode: bool = False,
    ) -> DcfInputBundle:
        facts = self._extract_financial_facts(financial_bundle)
        from research.dcf_input_governance import resolve_financial_availability

        availability = resolve_financial_availability(
            facts,
            exchange=instrument.get("exchange"),
        )
        if availability.get("data_available_date"):
            facts["data_available_date"] = availability["data_available_date"]
            facts["data_available_date_source"] = availability["source"]
            facts["data_available_date_quality_flag"] = availability["quality_flag"]
            facts["data_available_date_estimated"] = availability["estimated"]
        broker_scope = resolve_listed_broker_dealer_scope(instrument)
        facts["listed_broker_dealer_scope"] = broker_scope.to_dict()
        facts["listed_broker_dealer_scope_confirmed"] = broker_scope.eligible
        if broker_scope.entry is not None:
            facts.setdefault("licensed_broker_name", broker_scope.entry.licensed_broker_name)
            facts.setdefault("broker_scope_type", broker_scope.entry.scope_type)
        data_available_date = self._normalize_date(
            facts.get("data_available_date") or facts.get("publish_date")
        )
        blockers: List[str] = []
        warnings: List[str] = []
        for incoming_blocker in (financial_bundle.get("blockers") or []):
            if incoming_blocker and str(incoming_blocker) not in blockers:
                blockers.append(str(incoming_blocker))
        for incoming_warning in (financial_bundle.get("warnings") or []):
            if incoming_warning and str(incoming_warning) not in warnings:
                warnings.append(str(incoming_warning))
        if data_available_date and data_available_date > valuation_date:
            blockers.append("financial_fact_after_valuation_date")
        if not data_available_date:
            if research_mode:
                warnings.append("missing_data_available_date")
            else:
                blockers.append("missing_data_available_date")
        elif facts.get("data_available_date_estimated"):
            warnings.append("estimated_financial_data_available_date")
        if (
            str(instrument.get("exchange") or "").upper() in {"SSE", "SZSE", "BSE"}
            and instrument.get("dcf_industry_mapping_status") != "authoritative"
            and not instrument.get("sw_l1_name")
        ):
            warnings.append("authoritative_shenwan_industry_missing")
        if (
            str(overrides.get("model_profile") or "") == "broker_excess_capital.v1"
            and not broker_scope.eligible
        ):
            blockers.append("broker_scope_unconfirmed")
        incomplete_ttm_fields = [
            str(item)
            for item in (facts.get("ttm_bridge_incomplete_fields") or [])
            if item
        ]
        if incomplete_ttm_fields:
            for item in incomplete_ttm_fields:
                warnings.append(f"ttm_bridge_incomplete:{item}")
            core_ttm_missing = [
                item
                for item in incomplete_ttm_fields
                if item in {"revenue", "operating_profit", "net_income", "operating_cf"}
            ]
            if core_ttm_missing and not research_mode:
                blockers.append("ttm_bridge_incomplete")
        company_characteristics = self._detect_company_characteristics(
            instrument,
            facts,
            valuation_date=valuation_date,
        )
        for characteristic in company_characteristics:
            code = characteristic["code"]
            severity = characteristic.get("severity")
            if severity == "blocker":
                blockers.append(code)
            elif severity == "warning":
                warnings.append(code)

        assumption_map = self.get_assumptions(
            market=str(instrument.get("exchange") or ""),
            currency=str(facts.get("currency") or instrument.get("currency") or "CNY"),
            overrides=overrides,
        )
        beta_context = self._resolve_beta_context(overrides)
        assumption_blockers, assumption_warnings = self._assumption_diagnostics(
            assumption_map,
            beta_context,
        )
        blockers.extend(assumption_blockers)
        warnings.extend(assumption_warnings)
        business_profile_context = deepcopy(
            overrides.get("business_profile_context")
            or financial_bundle.get("business_profile_context")
            or {}
        )
        input_payload = {
            "instrument_id": instrument.get("instrument_id"),
            "facts": facts,
            "assumptions": assumption_map,
            "valuation_date": valuation_date,
            "latest_close": latest_close,
            "beta": beta_context,
            "business_profile_context": business_profile_context,
        }
        input_hash = self._hash_payload(input_payload)
        lineage = {
            "financial": {
                "report_period": facts.get("report_period"),
                "data_available_date": data_available_date,
                "data_available_date_source": facts.get("data_available_date_source"),
                "data_available_date_quality_flag": facts.get(
                    "data_available_date_quality_flag"
                ),
                "data_available_date_estimated": bool(
                    facts.get("data_available_date_estimated")
                ),
                "source": facts.get("source"),
                "source_mode": facts.get("source_mode"),
                "currency": facts.get("currency"),
            },
            "financial_inputs": deepcopy(financial_bundle.get("lineage") or {}),
            "industry_membership": deepcopy(
                instrument.get("dcf_industry_membership")
                or financial_bundle.get("dcf_industry_membership")
                or {}
            ),
            "assumptions": {
                key: {
                    "source": value.get("source"),
                    "primary_source": value.get("primary_source"),
                    "as_of_date": value.get("as_of_date"),
                    "quality_flag": value.get("quality_flag"),
                    "fallback_used": value.get("fallback_used"),
                    "lineage_hash": value.get("lineage_hash"),
                }
                for key, value in assumption_map.items()
            },
            "beta": beta_context,
            "company_characteristics": list(company_characteristics),
            "listed_broker_dealer_scope": broker_scope.to_dict(),
            "business_profile_context": {
                "schema_version": business_profile_context.get("schema_version"),
                "status": business_profile_context.get("status"),
                "profile_version": business_profile_context.get("profile_version"),
                "lineage_hash": business_profile_context.get("lineage_hash"),
                "data_available_cutoff": business_profile_context.get(
                    "data_available_cutoff"
                ),
                "model_recommendation": business_profile_context.get(
                    "model_recommendation"
                ),
            },
        }
        return DcfInputBundle(
            instrument=instrument,
            financial_facts=facts,
            assumptions=assumption_map,
            valuation_date=valuation_date,
            latest_close=latest_close,
            beta_context=beta_context,
            data_available_cutoff=data_available_date,
            input_hash=input_hash,
            blockers=tuple(blockers),
            warnings=tuple(warnings),
            lineage=lineage,
            company_characteristics=tuple(company_characteristics),
            business_profile_context=business_profile_context,
        )

    def get_assumptions(
        self,
        *,
        market: str = "",
        currency: str = "CNY",
        overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Dict[str, Any]]:
        overrides = overrides or {}
        assumptions = {
            key: self._assumption_to_dict(value)
            for key, value in deepcopy(self.parameters.get("assumptions", {})).items()
        }
        currency_upper = (currency or "").upper()
        market_upper = (market or "").upper()
        if currency_upper in {"USD", "US"} or market_upper in {"NYSE", "NASDAQ", "US"}:
            risk_key = "risk_free_rate_usd_10y"
        elif currency_upper == "HKD" or market_upper == "HKEX":
            risk_key = "risk_free_rate_hkd_10y"
        else:
            risk_key = "risk_free_rate_rmb_10y"

        if overrides.get("risk_free_rate") is not None:
            risk_free = deepcopy(assumptions.get(risk_key, {}))
            risk_free.update(
                {
                    "value": float(overrides["risk_free_rate"]),
                    "source": overrides.get(
                        "risk_free_rate_source", "manual_override"
                    ),
                    "source_profile": overrides.get(
                        "risk_free_rate_source_profile"
                    ),
                    "quality_flag": overrides.get(
                        "risk_free_rate_quality_flag", "manual_override"
                    ),
                    "fallback_used": bool(
                        overrides.get("risk_free_rate_fallback_used", False)
                    ),
                    "as_of_date": overrides.get("risk_free_rate_as_of_date"),
                    "last_updated_at": overrides.get(
                        "risk_free_rate_last_updated_at"
                    ),
                    "lineage_hash": overrides.get("risk_free_rate_lineage_hash"),
                    "metadata": {
                        **dict(risk_free.get("metadata") or {}),
                        **dict(overrides.get("risk_free_rate_metadata") or {}),
                    },
                }
            )
            assumptions[risk_key] = self._assumption_to_dict(risk_free)
        if overrides.get("equity_risk_premium") is not None:
            erp = deepcopy(assumptions.get("equity_risk_premium", {}))
            erp.update(
                {
                    "value": float(overrides["equity_risk_premium"]),
                    "source": "manual_override",
                    "quality_flag": "manual_override",
                    "fallback_used": False,
                }
            )
            assumptions["equity_risk_premium"] = self._assumption_to_dict(erp)
        for fx_key in ("fx_usd_cny", "fx_hkd_cny"):
            if overrides.get(fx_key) is None:
                continue
            fx_assumption = deepcopy(assumptions.get(fx_key, {}))
            fx_assumption.update(
                {
                    "value": float(overrides[fx_key]),
                    "source": overrides.get(f"{fx_key}_source", "local_fx_db"),
                    "quality_flag": overrides.get(f"{fx_key}_quality_flag", "local_fx"),
                    "fallback_used": bool(overrides.get(f"{fx_key}_fallback_used", False)),
                    "as_of_date": overrides.get(f"{fx_key}_as_of_date") or fx_assumption.get("as_of_date"),
                    "last_updated_at": overrides.get(f"{fx_key}_last_updated_at") or fx_assumption.get("last_updated_at"),
                    "lineage_hash": overrides.get(f"{fx_key}_lineage_hash") or fx_assumption.get("lineage_hash"),
                    "metadata": {
                        **dict(fx_assumption.get("metadata") or {}),
                        **dict(overrides.get(f"{fx_key}_metadata") or {}),
                    },
                }
            )
            assumptions[fx_key] = self._assumption_to_dict(fx_assumption)

        return {
            "risk_free_rate": assumptions[risk_key],
            "equity_risk_premium": assumptions["equity_risk_premium"],
            "cost_of_debt": assumptions["cost_of_debt_default"],
            "fx_usd_cny": assumptions.get("fx_usd_cny"),
            "fx_hkd_cny": assumptions.get("fx_hkd_cny"),
            "industry_beta": assumptions.get("industry_beta_default"),
            "commodity_price": assumptions.get("commodity_price_default"),
        }

    def list_assumption_sources(self) -> List[Dict[str, Any]]:
        """Return configured local DCF assumption source profiles."""
        return [
            self._assumption_source_to_dict(value)
            for value in self.parameters.get("assumption_sources", {}).values()
        ]

    def refresh_assumptions(
        self,
        *,
        source_profile: str = "manual_config",
        timeout_seconds: Optional[int] = None,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """Explicit assumption refresh entry point.

        The first implementation is intentionally local-only. It exposes source
        profiles, timeout/rate-limit policy, and diagnostics without fetching
        remote data from valuation code.
        """
        sources = {
            item["source_profile"]: item
            for item in self.list_assumption_sources()
        }
        selected = list(sources.values()) if source_profile == "all" else [sources.get(source_profile)]
        if any(item is None for item in selected):
            return {
                "status": "invalid_source_profile",
                "source_profile": source_profile,
                "refreshed": False,
                "updated_assumption_keys": [],
                "diagnostics": {
                    "available_source_profiles": sorted(sources),
                    "remote_fetch_performed": False,
                },
            }

        results = []
        for source in selected:
            assert source is not None
            refresh_supported = bool(source.get("refresh_supported"))
            results.append(
                {
                    "source_profile": source["source_profile"],
                    "provider": source.get("provider"),
                    "assumption_keys": source.get("assumption_keys", []),
                    "timeout_seconds": int(
                        timeout_seconds
                        if timeout_seconds is not None
                        else source.get("timeout_seconds", 0) or 0
                    ),
                    "rate_limit_per_minute": source.get("rate_limit_per_minute"),
                    "refresh_supported": refresh_supported,
                    "status": "dry_run" if dry_run else ("unsupported" if not refresh_supported else "ready"),
                    "errors": [] if dry_run or refresh_supported else ["remote_refresh_adapter_not_configured"],
                }
            )
        return {
            "status": "dry_run" if dry_run else (
                "unsupported" if any(not item["refresh_supported"] for item in results) else "ready"
            ),
            "source_profile": source_profile,
            "refreshed": False,
            "updated_assumption_keys": [],
            "source_results": results,
            "diagnostics": {
                "remote_fetch_performed": False,
                "local_first": True,
                "hidden_refresh_inside_dcf": False,
            },
        }

    def list_model_profiles(self) -> List[Dict[str, Any]]:
        return [
            {"model_profile": key, **deepcopy(value)}
            for key, value in self.parameters.get("model_profiles", {}).items()
        ]

    def input_requirements(self) -> Dict[str, Any]:
        return {
            item["model_profile"]: {
                "required_fields": item.get("required_fields", []),
                "optional_fields": item.get("optional_fields", []),
                "implementation_status": item.get("implementation_status"),
            }
            for item in self.list_model_profiles()
        }

    def build_input_gaps(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        model_profile: str = "nonfinancial_fcff.v1",
    ) -> Dict[str, Any]:
        facts = self._extract_financial_facts(financial_bundle)
        profile = self.parameters.get("model_profiles", {}).get(model_profile, {})
        missing = []
        for field_name in profile.get("required_fields", []):
            if self._safe_float(facts.get(field_name)) is None:
                missing.append(
                    {
                        "field": field_name,
                        "requiredness": "blocker",
                        "model_profile": model_profile,
                        "local_available": False,
                        "candidate_primary_source": self._source_candidate(field_name),
                        "candidate_fallback_sources": ["manual_override", "future_provider"],
                        "refresh_eligible": False,
                        "risk_notes": ["local_fact_not_available"],
                    }
                )
        return {
            "instrument_id": instrument.get("instrument_id"),
            "model_profile": model_profile,
            "missing_fields": missing,
            "ready": not missing,
        }

    def select_model(
        self,
        *,
        instrument: Dict[str, Any],
        input_bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        model_strategy: str,
        include_comparison: bool,
    ) -> Dict[str, Any]:
        explicit = overrides.get("model_profile")
        if explicit:
            candidate = self._score_candidate(
                str(explicit),
                "forced",
                input_bundle,
                business_fit=1.0,
                financial_behavior_fit=1.0,
            )
            candidate["warnings"].extend(
                self._forced_model_warnings(str(explicit), instrument, input_bundle)
            )
            return self._selector_payload(
                recommended=candidate,
                candidates=[candidate],
                selection_policy="explicit_model_profile",
                include_comparison=False,
                model_strategy=model_strategy,
            )

        hard = self._hard_model_constraint(instrument, input_bundle)
        if hard:
            candidate = self._score_candidate(
                hard,
                "financial_sector",
                input_bundle,
                business_fit=1.0,
                financial_behavior_fit=0.8,
            )
            return self._selector_payload(
                recommended=candidate,
                candidates=[candidate],
                selection_policy="hard_model_constraint",
                include_comparison=False,
                model_strategy=model_strategy,
                hard_blockers=list(input_bundle.blockers),
            )

        characteristic_profile = self._characteristic_profile(input_bundle)
        special_characteristic = characteristic_profile != "nonfinancial_fcff.v1"
        industry_profile = self._industry_profile(instrument, input_bundle)
        has_specific_sector = industry_profile != "nonfinancial_fcff.v1"
        industry_candidate = self._score_candidate(
            industry_profile,
            "industry",
            input_bundle,
            business_fit=(
                0.95 if has_specific_sector
                else 0.45 if special_characteristic
                else 0.8
            ),
            financial_behavior_fit=(
                0.85 if has_specific_sector
                else 0.40 if special_characteristic
                else 0.75
            ),
        )
        characteristic_candidate = self._score_candidate(
            characteristic_profile,
            "company_characteristic",
            input_bundle,
            business_fit=(
                0.70 if has_specific_sector
                else 0.82 if special_characteristic
                else 0.7
            ),
            financial_behavior_fit=(
                0.65 if has_specific_sector
                else 0.90 if special_characteristic
                else 0.65
            ),
        )
        if model_strategy == "industry":
            candidates = [industry_candidate]
        elif model_strategy == "characteristic":
            candidates = [characteristic_candidate]
        else:
            candidates = [industry_candidate, characteristic_candidate]

        ranked = sorted(candidates, key=lambda item: item["score"], reverse=True)
        recommended = ranked[0]
        runner_up = ranked[1] if len(ranked) > 1 else None
        score_gap = (
            round(recommended["score"] - runner_up["score"], 4)
            if runner_up is not None
            else None
        )
        threshold = float(self.parameters.get("score_gap_threshold", 0.15))
        comparison = include_comparison or model_strategy == "compare" or (
            score_gap is not None and score_gap < threshold
        )
        policy = "score_gap_decisive"
        if comparison:
            policy = "score_gap_with_comparison"
        return self._selector_payload(
            recommended=recommended,
            candidates=ranked,
            selection_policy=policy,
            include_comparison=comparison,
            model_strategy=model_strategy,
            score_gap=score_gap,
        )

    def _selector_payload(
        self,
        *,
        recommended: Dict[str, Any],
        candidates: List[Dict[str, Any]],
        selection_policy: str,
        include_comparison: bool,
        model_strategy: str,
        score_gap: Optional[float] = None,
        hard_blockers: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return {
            "recommended_model": recommended["model_profile"],
            "selection_confidence": recommended["confidence"],
            "selection_policy": selection_policy,
            "score_gap": score_gap,
            "candidates": candidates,
            "include_model_comparison": include_comparison,
            "model_strategy": model_strategy,
            "hard_blockers": hard_blockers or [],
        }

    def _score_candidate(
        self,
        model_profile: str,
        candidate_type: str,
        bundle: DcfInputBundle,
        *,
        business_fit: float,
        financial_behavior_fit: float,
    ) -> Dict[str, Any]:
        profile = self.parameters.get("model_profiles", {}).get(model_profile, {})
        required = profile.get("required_fields", [])
        available = sum(1 for field in required if self._safe_float(bundle.financial_facts.get(field)) is not None)
        input_readiness = available / len(required) if required else 1.0
        assumption_quality = 0.65
        if all(value.get("quality_flag") != "missing" for value in bundle.assumptions.values()):
            assumption_quality = 0.8
        lifecycle_quality = 0.4 if bundle.blockers else 0.85
        score = (
            0.30 * input_readiness
            + 0.25 * business_fit
            + 0.20 * financial_behavior_fit
            + 0.15 * assumption_quality
            + 0.10 * lifecycle_quality
        )
        input_gaps = [
            field for field in required
            if self._safe_float(bundle.financial_facts.get(field)) is None
        ]
        characteristic_reasons = [
            item["code"] for item in bundle.company_characteristics
            if item.get("severity") in {"warning", "guardrail", "blocker"}
        ]
        return {
            "model_profile": model_profile,
            "candidate_type": candidate_type,
            "score": round(score, 4),
            "confidence": round(score, 4),
            "probability": round(score, 4),
            "selection_reasons": [
                f"input_readiness={input_readiness:.2f}",
                f"business_fit={business_fit:.2f}",
                f"financial_behavior_fit={financial_behavior_fit:.2f}",
                *characteristic_reasons,
            ],
            "rejected_models": [],
            "input_gaps": input_gaps,
            "warnings": list(bundle.warnings),
            "implementation_status": profile.get("implementation_status", "unknown"),
        }

    def _assumption_to_dict(self, raw: Dict[str, Any]) -> Dict[str, Any]:
        item = deepcopy(raw)
        value = self._safe_float(item.get("value"))
        quality_flag = str(item.get("quality_flag") or ("missing" if value is None else "configured"))
        source = item.get("source")
        fallback_sources = tuple(item.get("fallback_sources") or [])
        fallback_used = bool(
            item.get("fallback_used")
            if item.get("fallback_used") is not None
            else source in fallback_sources or quality_flag.endswith("fallback")
        )
        lineage_payload = {
            "assumption_key": item.get("assumption_key"),
            "value": value,
            "source": source,
            "primary_source": item.get("primary_source"),
            "as_of_date": item.get("as_of_date"),
            "quality_flag": quality_flag,
        }
        assumption = DcfAssumptionValue(
            assumption_key=str(item.get("assumption_key") or ""),
            value=value,
            unit=item.get("unit"),
            source=source,
            primary_source=item.get("primary_source"),
            fallback_sources=fallback_sources,
            quality_flag=quality_flag,
            fallback_used=fallback_used,
            as_of_date=item.get("as_of_date"),
            last_updated_at=item.get("last_updated_at"),
            lineage_hash=item.get("lineage_hash") or self._hash_payload(lineage_payload),
        )
        item.update(
            {
                "value": assumption.value,
                "quality_flag": assumption.quality_flag,
                "fallback_used": assumption.fallback_used,
                "as_of_date": assumption.as_of_date,
                "last_updated_at": assumption.last_updated_at,
                "lineage_hash": assumption.lineage_hash,
                "warnings": ["assumption_value_missing"] if assumption.value is None else [],
            }
        )
        return item

    def _assumption_source_to_dict(self, raw: Dict[str, Any]) -> Dict[str, Any]:
        source = DcfAssumptionSource(
            source_profile=str(raw.get("source_profile") or ""),
            assumption_keys=tuple(raw.get("assumption_keys") or []),
            provider=str(raw.get("provider") or ""),
            refresh_supported=bool(raw.get("refresh_supported")),
            timeout_seconds=int(raw.get("timeout_seconds") or 0),
            rate_limit_per_minute=(
                int(raw["rate_limit_per_minute"])
                if raw.get("rate_limit_per_minute") is not None
                else None
            ),
        )
        return {
            "source_profile": source.source_profile,
            "assumption_keys": list(source.assumption_keys),
            "provider": source.provider,
            "refresh_supported": source.refresh_supported,
            "timeout_seconds": source.timeout_seconds,
            "rate_limit_per_minute": source.rate_limit_per_minute,
        }

    def _assumption_diagnostics(
        self,
        assumptions: Dict[str, Dict[str, Any]],
        beta_context: Dict[str, Any],
    ) -> Tuple[List[str], List[str]]:
        blockers: List[str] = []
        warnings: List[str] = []
        required_keys = ("risk_free_rate", "equity_risk_premium", "cost_of_debt")
        for key in required_keys:
            item = assumptions.get(key) or {}
            assumption_key = str(item.get("assumption_key") or key)
            if self._safe_float(item.get("value")) is None:
                blockers.append(f"assumption_{assumption_key}_missing")
                continue
            if item.get("fallback_used") or str(item.get("quality_flag") or "").endswith("fallback"):
                warnings.append(f"{assumption_key}_fallback_used")
            if item.get("source") == "manual_override" or item.get("quality_flag") == "manual_override":
                warnings.append(f"{assumption_key}_manual_override_used")
        for key in ("fx_usd_cny", "fx_hkd_cny", "industry_beta", "commodity_price"):
            item = assumptions.get(key)
            if not isinstance(item, dict):
                continue
            assumption_key = str(item.get("assumption_key") or key)
            if self._safe_float(item.get("value")) is None:
                warnings.append(f"{assumption_key}_missing")
            elif item.get("fallback_used") or str(item.get("quality_flag") or "").endswith("fallback"):
                warnings.append(f"{assumption_key}_fallback_used")
        if str(beta_context.get("beta_source") or "").startswith(
            "configured_default_beta"
        ):
            warnings.append("beta_fallback_used")
        if beta_context.get("beta_rejection_reason"):
            warnings.append(str(beta_context["beta_rejection_reason"]))
        return list(dict.fromkeys(blockers)), list(dict.fromkeys(warnings))

    def _extract_financial_facts(self, financial_bundle: Dict[str, Any]) -> Dict[str, Any]:
        facts = dict(financial_bundle or {})
        nested = facts.get("latest_facts") or facts.get("details") or facts.get("facts_json") or {}
        if isinstance(nested, dict):
            for key, value in nested.items():
                facts.setdefault(key, value)
        facts.setdefault("capital_expenditure", facts.get("capex"))
        facts.setdefault("depreciation_and_amortization", facts.get("depreciation"))
        facts.setdefault("change_in_working_capital", facts.get("working_capital_change"))
        facts.setdefault("cash_and_equivalents", facts.get("cash"))
        facts.setdefault("total_debt", facts.get("interest_bearing_debt") or facts.get("debt"))
        if facts.get("minority_interest") is None and facts.get("minority_equity") is not None:
            facts["minority_interest"] = facts.get("minority_equity")
        if facts.get("pre_tax_profit") is None and facts.get("profit_total") is not None:
            facts["pre_tax_profit"] = facts.get("profit_total")
        if facts.get("shares_outstanding") is None:
            valuation_inputs = facts.get("valuation_inputs") or []
            if isinstance(valuation_inputs, list) and valuation_inputs:
                latest_input = valuation_inputs[-1]
                if isinstance(latest_input, dict):
                    facts["shares_outstanding"] = latest_input.get("shares_outstanding")
        return facts

    def _hard_model_constraint(
        self,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
    ) -> Optional[str]:
        text = " ".join(
            str(value or "")
            for value in (
                instrument.get("industry"),
                instrument.get("industry_name"),
                instrument.get("sw_l1_name"),
                instrument.get("sw_l2_name"),
                instrument.get("sw_l3_name"),
                instrument.get("type"),
                bundle.financial_facts.get("profile"),
            )
        ).lower()
        if "银行" in text or "bank" in text:
            return "bank_residual_income.v1"
        if (
            ("证券" in text or "broker" in text or "securities" in text)
            and bool(bundle.financial_facts.get("listed_broker_dealer_scope_confirmed"))
        ):
            return "broker_excess_capital.v1"
        if "保险" in text or "insurance" in text:
            return "insurance_embedded_value_or_ddm.v1"
        return None

    def _industry_profile(
        self,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
    ) -> str:
        sw_l1 = str(instrument.get("sw_l1_name") or "").strip()
        sw_l2 = str(instrument.get("sw_l2_name") or "").strip()
        sw_l3 = str(instrument.get("sw_l3_name") or "").strip()
        text = self._company_text(instrument, bundle.financial_facts)
        if any(token in text for token in ("reit", "基础设施公募", "不动产投资信托")):
            return "reit_ffo_affo_ddm.v1"
        if (
            sw_l1 == "房地产"
            or "房地产" in sw_l2
            or "地产" in sw_l2
            or any(token in text for token in ("房地产", "地产开发", "物业开发", "real estate"))
        ):
            return "real_estate_nav_dcf.v1"
        is_power_equipment = (
            sw_l1 == "电力设备"
            or any(
                token in text
                for token in (
                    "电力设备",
                    "电池",
                    "锂电池",
                    "光伏设备",
                    "风电设备",
                    "电网设备",
                    "储能设备",
                    "电机",
                )
            )
        )
        if (
            sw_l1 == "公用事业"
            or (
                not is_power_equipment
                and sw_l2 in {"电力", "燃气Ⅱ", "燃气", "水务Ⅱ", "水务", "环保"}
            )
            or (
                not is_power_equipment
                and sw_l3 in {"火力发电", "水力发电", "核力发电", "风力发电", "光伏发电"}
            )
            or (
                not is_power_equipment
                and any(
                    token in text
                    for token in (
                        "公用事业",
                        "水务",
                        "燃气",
                        "火力发电",
                        "水力发电",
                        "核力发电",
                        "风力发电",
                        "光伏发电",
                        "高速公路",
                        "utility",
                    )
                )
            )
        ):
            return "utility_fcfe_or_ddm.v1"
        if (
            sw_l1 in {"煤炭", "有色金属", "钢铁", "石油石化", "基础化工"}
            or any(
                token in text
                for token in (
                    "煤炭",
                    "有色",
                    "钢铁",
                    "石油",
                    "化工",
                    "矿业",
                    "资源",
                    "cyclical",
                    "commodity",
                )
            )
        ):
            return "cyclical_fcff_midcycle.v1"
        if (
            sw_l1 in {"计算机", "传媒", "通信"}
            or any(
                token in text
                for token in ("软件", "互联网", "云", "平台", "software", "internet")
            )
        ):
            return "asset_light_fcff.v1"
        return "nonfinancial_fcff.v1"

    def _characteristic_profile(self, bundle: DcfInputBundle) -> str:
        codes = {item["code"] for item in bundle.company_characteristics}
        if "holding_company_structure" in codes:
            return "holdco_sotp.v1"
        if "strong_cyclicality" in codes:
            return "cyclical_fcff_midcycle.v1"
        rev_growth = self._safe_float(bundle.financial_facts.get("revenue_growth"))
        revenue_declining = rev_growth is not None and rev_growth < 0.0
        if "early_growth" in codes or ("high_r_and_d" in codes and not revenue_declining):
            return "high_growth_staged_fcff.v1"
        return "nonfinancial_fcff.v1"

    def _detect_company_characteristics(
        self,
        instrument: Dict[str, Any],
        facts: Dict[str, Any],
        *,
        valuation_date: str,
    ) -> List[Dict[str, Any]]:
        characteristics: List[Dict[str, Any]] = []
        text = self._company_text(instrument, facts)
        net_income = self._safe_float(facts.get("net_income"))
        operating_profit = self._safe_float(facts.get("operating_profit"))
        revenue = self._safe_float(facts.get("revenue"))
        rd = self._safe_float(facts.get("research_and_development") or facts.get("rd_expense"))
        debt = self._safe_float(facts.get("total_debt")) or 0.0
        equity = self._safe_float(facts.get("equity")) or 0.0
        leverage = debt / equity if equity > 0 else None

        company_name = str(
            instrument.get("name")
            or instrument.get("short_name")
            or instrument.get("company_name")
            or ""
        ).strip()
        normalized_name = company_name.upper().replace(" ", "")
        status_text = " ".join(
            str(instrument.get(field_name) or "")
            for field_name in ("status", "trading_status", "listing_status")
        ).lower()
        st_name = normalized_name.startswith(("ST", "*ST", "S*ST"))
        delisting_status = (
            "退市" in company_name
            or "退市" in status_text
            or "delist" in status_text
            or status_text.strip() in {"st", "*st", "s*st"}
        )
        if bool(instrument.get("is_st")) or st_name or delisting_status:
            characteristics.append(
                {
                    "code": "st_or_delisting_risk",
                    "severity": "blocker",
                    "evidence": ["instrument_status_or_name"],
                }
            )
        if str(instrument.get("trading_status") or "").lower() in {"suspended_long", "long_suspension"}:
            characteristics.append(
                {"code": "long_suspension", "severity": "blocker", "evidence": ["trading_status"]}
            )
        if net_income is not None and net_income < 0 or operating_profit is not None and operating_profit < 0:
            characteristics.append(
                {"code": "loss_making", "severity": "guardrail", "evidence": ["negative_profit"]}
            )
            rev_g_val = self._safe_float(facts.get("revenue_growth"))
            if rev_g_val is None or rev_g_val <= 0.15:
                characteristics.append(
                    {"code": "distressed_or_loss_making", "severity": "warning", "evidence": ["negative_profit_without_high_growth"]}
                )
        if rd is not None and revenue and rd / revenue > 0.15:
            characteristics.append(
                {
                    "code": "high_r_and_d",
                    "severity": "guardrail",
                    "evidence": [f"rd_to_revenue={rd / revenue:.2f}"],
                }
            )
        if self._safe_float(facts.get("revenue_growth")) is not None and float(facts["revenue_growth"]) > 0.30:
            characteristics.append(
                {"code": "early_growth", "severity": "guardrail", "evidence": ["revenue_growth_gt_30pct"]}
            )
        if leverage is not None and leverage > 1.5:
            characteristics.append(
                {
                    "code": "high_leverage",
                    "severity": "warning",
                    "evidence": [f"debt_to_equity={leverage:.2f}"],
                }
            )
        listed_date = self._normalize_date(
            instrument.get("listed_date") or facts.get("listed_date")
        )
        listed_years = self._year_fraction(listed_date, valuation_date)
        if listed_years is not None and listed_years < 3:
            characteristics.append(
                {
                    "code": "listing_history_short",
                    "severity": "guardrail",
                    "evidence": [f"listed_years={listed_years:.1f}"],
                }
            )
        if any(token in text for token in ("控股", "holding", "投资控股")):
            characteristics.append(
                {"code": "holding_company_structure", "severity": "guardrail", "evidence": ["industry_or_name"]}
            )
        if any(token in text for token in ("煤炭", "有色", "钢铁", "石油", "化工", "资源", "cyclical", "commodity")):
            characteristics.append(
                {"code": "strong_cyclicality", "severity": "guardrail", "evidence": ["industry_or_name"]}
            )
        return characteristics

    def _select_cash_flow_model(
        self,
        *,
        instrument: Dict[str, Any],
        facts: Dict[str, Any],
        overrides: Dict[str, Any],
    ) -> Dict[str, Any]:
        explicit = overrides.get("cash_flow_model")
        if explicit in {"fcff", "fcfe"}:
            return {
                "selected_cash_flow_model": explicit,
                "candidate_models": ["fcff", "fcfe"],
                "selection_reasons": ["explicit_cash_flow_model_override"],
                "rejected_models": ["fcfe" if explicit == "fcff" else "fcff"],
                "input_gap_by_model": {},
                "confidence": 1.0,
                "warnings": [],
            }

        debt = self._safe_float(facts.get("total_debt")) or 0.0
        equity = self._safe_float(facts.get("equity")) or 0.0
        leverage = debt / equity if equity > 0 else None
        debt_change = abs(self._safe_float(facts.get("net_debt_change")) or 0.0)
        prior_debt = abs(self._safe_float(facts.get("prior_total_debt")) or debt)
        debt_change_ratio = debt_change / prior_debt if prior_debt else None
        interest_expense = abs(self._safe_float(facts.get("interest_expense")) or 0.0)
        operating_profit = self._safe_float(facts.get("operating_profit"))
        interest_coverage = (
            operating_profit / interest_expense
            if operating_profit is not None and interest_expense > 0
            else None
        )
        has_dividend_policy = self._safe_float(facts.get("dividend_payout_ratio")) is not None
        capex_ready = self._safe_float(facts.get("capital_expenditure")) is not None
        nwc_ready = self._safe_float(facts.get("change_in_working_capital")) is not None
        regulated_profile = self._industry_profile(instrument, DcfInputBundle(
            instrument=instrument,
            financial_facts=facts,
            assumptions={},
            valuation_date="",
            latest_close=None,
            beta_context={},
            data_available_cutoff=None,
            input_hash="",
            blockers=(),
            warnings=(),
            lineage={},
            company_characteristics=(),
        )) in {"utility_fcfe_or_ddm.v1", "reit_ffo_affo_ddm.v1"}

        warnings = []
        input_gap_by_model = {
            "fcff": [
                field for field in ("capital_expenditure", "change_in_working_capital")
                if self._safe_float(facts.get(field)) is None
            ],
            "fcfe": [
                field for field in ("operating_cf", "net_debt_change")
                if self._safe_float(facts.get(field)) is None
            ],
        }
        if leverage is not None and leverage > 1.5:
            warnings.append("high_leverage_fcfe_not_default")
        if interest_coverage is not None and interest_coverage < 3:
            warnings.append("weak_interest_coverage")
        stable_leverage = leverage is not None and leverage < 0.5
        stable_debt = debt_change_ratio is None or debt_change_ratio < 0.2
        sufficient_coverage = interest_coverage is None or interest_coverage >= 4
        fcfe_evidence = (
            stable_leverage
            and stable_debt
            and sufficient_coverage
            and has_dividend_policy
            and not input_gap_by_model["fcfe"]
            and (capex_ready or regulated_profile)
        )
        if fcfe_evidence:
            selected = "fcfe"
            reasons = [
                "stable_low_leverage",
                "stable_debt_change",
                "dividend_policy_available",
                "fcfe_inputs_available",
            ]
            if regulated_profile:
                reasons.append("regulated_or_distribution_profile")
            confidence = 0.82
        else:
            selected = "fcff"
            reasons = ["default_nonfinancial_enterprise_value_model"]
            if not stable_leverage:
                reasons.append("leverage_not_stably_low")
            if not stable_debt:
                reasons.append("debt_change_not_stable")
            if not has_dividend_policy:
                reasons.append("dividend_policy_missing")
            confidence = 0.72
        return {
            "selected_cash_flow_model": selected,
            "candidate_models": ["fcff", "fcfe"],
            "selection_reasons": reasons,
            "rejected_models": ["fcfe"] if selected == "fcff" else ["fcff"],
            "input_gap_by_model": input_gap_by_model,
            "confidence": confidence,
            "warnings": warnings,
        }

    def _forced_model_warnings(
        self,
        model_profile: str,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
    ) -> List[str]:
        if model_profile != "nonfinancial_fcff.v1":
            return []
        if self._hard_model_constraint(instrument, bundle):
            return ["forced_model_warning", "financial_sector_mismatch"]
        return []

    def _resolve_beta_context(self, overrides: Dict[str, Any]) -> Dict[str, Any]:
        raw_beta = self._safe_float(overrides.get("beta"))
        quality_flag = str(overrides.get("beta_quality_flag") or "")
        rejection_reason = None
        if raw_beta is not None and raw_beta <= 0:
            rejection_reason = "non_positive_beta"
        elif raw_beta is not None and quality_flag in {"low", "unavailable"}:
            rejection_reason = "low_quality_beta"
        accepted_beta = raw_beta if rejection_reason is None else None
        fallback_beta = float(self.parameters.get("default_beta", 1.0))
        return {
            "beta": accepted_beta if accepted_beta is not None else fallback_beta,
            "beta_source": (
                overrides.get("beta_source", "override")
                if accepted_beta is not None
                else (
                    "configured_default_beta"
                    if raw_beta is None
                    else "configured_default_beta_rejected_observation"
                )
            ),
            "raw_beta": raw_beta,
            "raw_beta_source": overrides.get("beta_source"),
            "beta_quality_flag": quality_flag or None,
            "beta_interpretation_flags": list(
                overrides.get("beta_interpretation_flags") or []
            ),
            "beta_r_squared": self._safe_float(overrides.get("beta_r_squared")),
            "beta_p_value": self._safe_float(overrides.get("beta_p_value")),
            "beta_rejection_reason": rejection_reason,
            "beta_benchmark": overrides.get("beta_benchmark"),
            "used_in_discount_rate": overrides.get("discount_rate") is None,
        }

    def _source_candidate(self, field_name: str) -> str:
        mapping = {
            "capital_expenditure": "official_cash_flow_statement",
            "change_in_working_capital": "derived_working_capital_facts",
            "total_debt": "official_balance_sheet_or_bond_data",
            "net_debt_change": "official_cash_flow_statement_or_debt_schedule",
            "interest_expense": "official_income_statement",
            "capital_adequacy_ratio": "bank_capital_disclosure",
            "embedded_value": "insurer_annual_report",
            "new_business_value": "insurer_annual_report",
            "net_capital": "broker_annual_report",
            "brokerage_revenue": "broker_segment_or_income_statement",
            "investment_income": "broker_income_statement",
            "market_turnover": "exchange_market_statistics",
            "index_level": "exchange_or_index_provider",
            "leverage_ratio": "broker_annual_report",
            "commodity_price_assumption": "commodity_exchange_or_industry_dataset",
            "cycle_index_level": "commodity_exchange_or_industry_dataset",
            "midcycle_operating_margin": "analyst_override_or_historical_cycle_dataset",
            "production_volume": "annual_report_or_industry_dataset",
            "unit_cost": "annual_report_or_industry_dataset",
            "rental_income": "reit_report_or_property_dataset",
            "ffo": "reit_report_or_adjusted_cash_flow_statement",
            "segment_assets": "annual_report_segment_note",
        }
        return mapping.get(field_name, "official_financial_statement")

    @staticmethod
    def _company_text(instrument: Dict[str, Any], facts: Dict[str, Any]) -> str:
        return " ".join(
            str(value or "")
            for value in (
                instrument.get("name"),
                instrument.get("short_name"),
                instrument.get("company_name"),
                instrument.get("industry"),
                instrument.get("industry_name"),
                instrument.get("sw_l1_name"),
                instrument.get("sw_l2_name"),
                instrument.get("sw_l3_name"),
                instrument.get("type"),
                instrument.get("status"),
                facts.get("profile"),
                facts.get("business_profile"),
            )
        ).lower()

    @staticmethod
    def _year_fraction(start_date: Optional[str], end_date: Optional[str]) -> Optional[float]:
        if not start_date or not end_date:
            return None
        try:
            start = date.fromisoformat(start_date[:10])
            end = date.fromisoformat(end_date[:10])
        except ValueError:
            return None
        if end < start:
            return None
        return (end - start).days / 365.25

    def _build_parameter_hash(self, overrides: Dict[str, Any]) -> str:
        return self._hash_payload({"parameters": self.parameters, "overrides": overrides})

    @staticmethod
    def _hash_payload(payload: Dict[str, Any]) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:16]

    @staticmethod
    def _safe_float(value: Any) -> Optional[float]:
        try:
            if value is None:
                return None
            return float(value)
        except (TypeError, ValueError):
            return None

    @classmethod
    def _safe_positive_float(cls, value: Any) -> Optional[float]:
        numeric = cls._safe_float(value)
        if numeric is None or numeric <= 0:
            return None
        return numeric

    @staticmethod
    def _normalize_date(value: Any) -> Optional[str]:
        if value in (None, ""):
            return None
        text = str(value)
        return text[:10]

    @staticmethod
    def _today_iso() -> str:
        return date.today().isoformat()

    @staticmethod
    def _deep_update(target: Dict[str, Any], overrides: Dict[str, Any]) -> None:
        for key, value in overrides.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                _DcfAssumptionsMixin._deep_update(target[key], value)
            else:
                target[key] = deepcopy(value)
