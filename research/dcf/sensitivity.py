"""Professional DCF WACC, sensitivity matrices, bridges, and reporting helpers."""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Tuple

from .models import DcfInputBundle


class _DcfSensitivityMixin:
    """WACC, sensitivity grid, comparison, and workbook metadata helpers."""

    def _build_wacc(
        self,
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts or {}
        risk_free = float(bundle.assumptions["risk_free_rate"]["value"])
        erp = float(bundle.assumptions["equity_risk_premium"]["value"])
        beta = bundle.beta_context.get("beta")
        beta_value = float(beta if beta is not None else self.parameters.get("default_beta", 1.0))
        cost_of_equity = risk_free + beta_value * erp
        warnings: List[str] = []

        # 1. Effective tax rate (bounded derived or override/default)
        if overrides.get("tax_rate") is not None:
            tax_rate = float(overrides["tax_rate"])
            tax_rate_source = "explicit_override"
        else:
            tax_expense = self._safe_float(facts.get("income_tax_expense"))
            pre_tax = self._safe_float(
                facts.get("pre_tax_profit") if facts.get("pre_tax_profit") is not None else facts.get("profit_total")
            )
            if tax_expense is not None and pre_tax is not None and pre_tax > 0:
                raw_etr = tax_expense / pre_tax
                tax_rate = min(max(raw_etr, 0.0), 0.30)
                tax_rate_source = "derived_income_tax_over_pretax_profit"
                if raw_etr != tax_rate:
                    warnings.append("effective_tax_rate_clamped")
            else:
                tax_rate = float(self.parameters.get("tax_rate", 0.25))
                tax_rate_source = "configured_default"
                warnings.append("wacc_tax_rate_fallback_used")

        # 2. Total debt & cost of debt (bounded derived or override/default)
        debt_principal = self._safe_float(facts.get("total_debt"))
        lease_debt = self._safe_float(facts.get("lease_liabilities")) or 0.0
        total_debt_val = (
            max(0.0, debt_principal) + max(0.0, lease_debt)
            if debt_principal is not None
            else None
        )
        if overrides.get("cost_of_debt") is not None:
            cost_of_debt = float(overrides["cost_of_debt"])
            cost_of_debt_source = "explicit_override"
        else:
            interest_expense = self._safe_float(facts.get("interest_expense"))
            if (
                interest_expense is not None
                and interest_expense > 0
                and total_debt_val is not None
                and total_debt_val >= 1.0
            ):
                annualization_factor = 1.0
                rp_text = str(facts.get("report_period") or "")[:10]
                if len(rp_text) == 10 and rp_text[4] == "-" and rp_text[7] == "-":
                    try:
                        rp_month = int(rp_text[5:7])
                        if rp_month in {3, 6, 9}:
                            annualization_factor = 12.0 / float(rp_month)
                            warnings.append("cost_of_debt_annualized_from_interim")
                    except ValueError:
                        annualization_factor = 1.0
                raw_kd = (abs(interest_expense) * annualization_factor) / total_debt_val
                cost_of_debt = min(max(raw_kd, 0.015), 0.15)
                cost_of_debt_source = (
                    "derived_annualized_interest_over_total_debt"
                    if annualization_factor > 1.0
                    else "derived_interest_over_total_debt"
                )
                if raw_kd != cost_of_debt:
                    warnings.append("cost_of_debt_clamped")
            else:
                cost_of_debt = float(bundle.assumptions["cost_of_debt"]["value"])
                cost_of_debt_source = "configured_default"
                warnings.append("wacc_cost_of_debt_fallback_used")

        # 3. Dynamic capital structure weights (market_cap vs total_debt with net-cash & cap guards)
        market_cap = self._safe_positive_float(facts.get("market_cap"))
        shares = self._safe_positive_float(facts.get("shares_outstanding"))
        if market_cap is None and bundle.latest_close is not None and bundle.latest_close > 0 and shares is not None:
            market_cap = float(bundle.latest_close) * float(shares)

        if overrides.get("debt_weight") is not None:
            debt_weight = min(max(float(overrides["debt_weight"]), 0.0), 0.95)
            capital_structure_source = "explicit_override"
        elif market_cap is not None and market_cap > 0 and total_debt_val is not None and total_debt_val >= 0:
            raw_debt_weight = total_debt_val / (market_cap + total_debt_val)
            debt_weight = min(max(raw_debt_weight, 0.0), 0.85)
            capital_structure_source = "market_cap_and_local_debt"
            if raw_debt_weight > 0.85:
                warnings.append("wacc_debt_weight_clamped_upper")
        else:
            debt_weight = float(self.parameters.get("target_debt_weight", 0.2))
            capital_structure_source = "configured_default"
            warnings.append("wacc_debt_weight_fallback_used")

        equity_weight = 1.0 - debt_weight
        wacc = equity_weight * cost_of_equity + debt_weight * cost_of_debt * (1.0 - tax_rate)
        discount_rate_override = overrides.get("discount_rate")
        if discount_rate_override is not None:
            wacc = float(discount_rate_override)
        return {
            "risk_free_rate": risk_free,
            "equity_risk_premium": erp,
            "beta": beta_value,
            "beta_source": bundle.beta_context.get("beta_source"),
            "cost_of_equity": cost_of_equity,
            "cost_of_debt": cost_of_debt,
            "cost_of_debt_source": cost_of_debt_source,
            "tax_rate": tax_rate,
            "effective_tax_rate": tax_rate,
            "tax_rate_source": tax_rate_source,
            "debt_weight": debt_weight,
            "equity_weight": equity_weight,
            "market_cap": market_cap,
            "total_debt": total_debt_val,
            "capital_structure_source": capital_structure_source,
            "wacc": wacc,
            "discount_rate_override": discount_rate_override,
            "warnings": warnings,
            "assumption_lineage": {
                "risk_free_rate": bundle.assumptions["risk_free_rate"],
                "equity_risk_premium": bundle.assumptions["equity_risk_premium"],
                "cost_of_debt": bundle.assumptions["cost_of_debt"],
            },
        }

    def _build_sensitivity(self, **kwargs: Any) -> List[Dict[str, Any]]:
        base_wacc = float(kwargs.pop("base_wacc"))
        base_growth = float(kwargs.pop("base_growth"))
        points = []
        for growth_rate in (base_growth - 0.02, base_growth, base_growth + 0.02):
            for wacc in (base_wacc - 0.01, base_wacc, base_wacc + 0.01):
                terminal_growth = float(kwargs["terminal_growth"])
                if wacc <= terminal_growth:
                    continue
                scenario = self._project_fcff_scenario(
                    scenario="sensitivity",
                    growth_rate=growth_rate,
                    discount_rate=wacc,
                    **kwargs,
                )
                points.append(
                    {
                        "growth_rate": growth_rate,
                        "discount_rate": wacc,
                        "terminal_growth": terminal_growth,
                        "intrinsic_value_per_share": scenario["intrinsic_value_per_share"],
                    }
                )
        return points

    def _build_fcfe_sensitivity(self, **kwargs: Any) -> List[Dict[str, Any]]:
        base_discount_rate = float(kwargs.pop("base_discount_rate"))
        base_growth = float(kwargs.pop("base_growth"))
        points = []
        for growth_rate in (base_growth - 0.02, base_growth, base_growth + 0.02):
            for discount_rate in (base_discount_rate - 0.01, base_discount_rate, base_discount_rate + 0.01):
                terminal_growth = float(kwargs["terminal_growth"])
                if discount_rate <= terminal_growth:
                    continue
                scenario = self._project_fcfe_scenario(
                    scenario="sensitivity",
                    growth_rate=growth_rate,
                    discount_rate=discount_rate,
                    **kwargs,
                )
                points.append(
                    {
                        "growth_rate": growth_rate,
                        "discount_rate": discount_rate,
                        "terminal_growth": terminal_growth,
                        "intrinsic_value_per_share": scenario["intrinsic_value_per_share"],
                    }
                )
        return points

    def _build_distribution_sensitivity(self, **kwargs: Any) -> List[Dict[str, Any]]:
        base_discount_rate = float(kwargs.pop("base_discount_rate"))
        base_growth = float(kwargs.pop("base_growth"))
        points = []
        for growth_rate in (base_growth - 0.01, base_growth, base_growth + 0.01):
            for discount_rate in (base_discount_rate - 0.01, base_discount_rate, base_discount_rate + 0.01):
                terminal_growth = float(kwargs["terminal_growth"])
                if discount_rate <= terminal_growth:
                    continue
                scenario = self._project_distribution_scenario(
                    scenario="sensitivity",
                    growth_rate=growth_rate,
                    discount_rate=discount_rate,
                    **kwargs,
                )
                points.append(
                    {
                        "growth_rate": growth_rate,
                        "discount_rate": discount_rate,
                        "terminal_growth": terminal_growth,
                        "intrinsic_value_per_share": scenario["intrinsic_value_per_share"],
                    }
                )
        return points

    def _build_bank_residual_income_sensitivity(self, **kwargs: Any) -> List[Dict[str, Any]]:
        base_cost_of_equity = float(kwargs.pop("base_cost_of_equity"))
        base_roe = float(kwargs.pop("base_roe"))
        points = []
        for roe in (base_roe - 0.02, base_roe, base_roe + 0.02):
            for cost_of_equity in (base_cost_of_equity - 0.01, base_cost_of_equity, base_cost_of_equity + 0.01):
                terminal_growth = float(kwargs["terminal_growth"])
                if cost_of_equity <= terminal_growth:
                    continue
                scenario = self._project_bank_residual_income_scenario(
                    scenario="sensitivity",
                    roe=roe,
                    cost_of_equity=cost_of_equity,
                    **kwargs,
                )
                points.append(
                    {
                        "roe": roe,
                        "cost_of_equity": cost_of_equity,
                        "terminal_growth": terminal_growth,
                        "implied_pb": scenario["implied_pb"],
                        "intrinsic_value_per_share": scenario["intrinsic_value_per_share"],
                    }
                )
        return points

    def _build_broker_excess_capital_sensitivity(self, **kwargs: Any) -> List[Dict[str, Any]]:
        base_cost_of_equity = float(kwargs.pop("base_cost_of_equity"))
        base_roe = float(kwargs.pop("base_roe"))
        points = []
        for roe in (max(base_roe - 0.02, 0.0), base_roe, base_roe + 0.02):
            for cost_of_equity in (base_cost_of_equity - 0.01, base_cost_of_equity, base_cost_of_equity + 0.01):
                terminal_growth = float(kwargs["terminal_growth"])
                if cost_of_equity <= terminal_growth:
                    continue
                scenario = self._project_broker_excess_capital_scenario(
                    scenario="sensitivity",
                    normalized_roe=roe,
                    cost_of_equity=cost_of_equity,
                    **kwargs,
                )
                points.append(
                    {
                        "normalized_roe": roe,
                        "cost_of_equity": cost_of_equity,
                        "terminal_growth": terminal_growth,
                        "excess_capital": scenario["excess_capital"],
                        "implied_pb": scenario["implied_pb"],
                        "intrinsic_value_per_share": scenario["intrinsic_value_per_share"],
                    }
                )
        return points

    def _net_debt_bridge(self, facts: Dict[str, Any]) -> Dict[str, Any]:
        cash = self._safe_float(facts.get("cash_and_equivalents")) or 0.0
        debt = self._safe_float(facts.get("total_debt")) or 0.0
        lease = self._safe_float(facts.get("lease_liabilities")) or 0.0
        preferred = self._safe_float(facts.get("preferred_equity")) or 0.0
        minority = self._safe_float(facts.get("minority_interest")) or 0.0
        non_operating = self._safe_float(facts.get("non_operating_assets")) or 0.0
        net_debt = debt + lease + preferred + minority - cash - non_operating
        return {
            "cash_and_equivalents": cash,
            "total_debt": debt,
            "lease_liabilities": lease,
            "preferred_equity": preferred,
            "minority_interest": minority,
            "non_operating_assets": non_operating,
            "net_debt": net_debt,
            "warnings": [
                field
                for field in ("cash_and_equivalents", "total_debt")
                if self._safe_float(facts.get(field)) is None
            ],
        }

    def _readiness_payload(
        self,
        blockers: Iterable[str],
        warnings: Iterable[str],
        selector: Dict[str, Any],
    ) -> Dict[str, Any]:
        blockers_list = list(dict.fromkeys(blockers))
        warnings_list = list(dict.fromkeys(warnings))
        if blockers_list:
            level = "unavailable"
        elif warnings_list:
            level = "research_ready"
        else:
            level = "production_ready"
        return {
            "level": level,
            "ready_for_production": level == "production_ready",
            "blockers": blockers_list,
            "warnings": warnings_list,
            "available_model_profiles": [
                item["model_profile"] for item in self.list_model_profiles()
            ],
            "default_model_profile": selector.get("recommended_model"),
        }

    def _model_comparison(
        self,
        result: Dict[str, Any],
        selector: Dict[str, Any],
    ) -> Dict[str, Any]:
        candidates = selector.get("candidates", [])
        industry_candidate = next(
            (candidate for candidate in candidates if candidate.get("candidate_type") == "industry"),
            None,
        )
        characteristic_candidate = next(
            (
                candidate
                for candidate in candidates
                if candidate.get("candidate_type") == "company_characteristic"
            ),
            None,
        )
        industry_result = self._comparison_result_for_candidate(industry_candidate, result)
        characteristic_result = self._comparison_result_for_candidate(characteristic_candidate, result)
        unavailable = [
            item
            for item in (industry_result, characteristic_result)
            if item and item.get("status") not in {"success", "partial"}
        ]
        return {
            "recommended": selector.get("recommended_model"),
            "candidates": selector.get("candidates", []),
            "industry_model_result": industry_result,
            "company_characteristic_model_result": characteristic_result,
            "industry_model": industry_result,
            "company_characteristic_model": characteristic_result,
            "unavailable_models": unavailable,
            "comparison_summary": {
                "selection_policy": selector.get("selection_policy"),
                "score_gap": selector.get("score_gap"),
            },
        }

    def _comparison_result_for_candidate(
        self,
        candidate: Optional[Dict[str, Any]],
        result: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        if not candidate:
            return None
        model_profile = candidate.get("model_profile")
        if model_profile == result.get("model_profile") and result.get("status") in {"success", "partial"}:
            return self._compact_comparison_result(result)
        return {
            "model_profile": model_profile,
            "candidate_type": candidate.get("candidate_type"),
            "status": "unavailable",
            "missing_reason": "model_profile_not_implemented",
            "readiness": {
                "level": "unavailable",
                "ready_for_production": False,
                "blockers": ["model_profile_not_implemented", *candidate.get("input_gaps", [])],
                "warnings": candidate.get("warnings", []),
            },
            "input_gaps": candidate.get("input_gaps", []),
            "score": candidate.get("score"),
            "selection_reasons": candidate.get("selection_reasons", []),
            "enterprise_value": None,
            "equity_value": None,
            "intrinsic_value_per_share": None,
        }

    @staticmethod
    def _compact_comparison_result(result: Dict[str, Any]) -> Dict[str, Any]:
        base_intrinsic = None
        for scenario in result.get("scenarios") or []:
            if scenario.get("scenario") == "base":
                base_intrinsic = scenario.get("intrinsic_value_per_share")
                break
        return {
            "model_profile": result.get("model_profile"),
            "status": result.get("status"),
            "missing_reason": result.get("missing_reason"),
            "calc_method": result.get("calc_method"),
            "calc_version": result.get("calc_version"),
            "base_cash_flow": result.get("base_cash_flow"),
            "base_cash_flow_source": result.get("base_cash_flow_source"),
            "enterprise_value": result.get("enterprise_value"),
            "equity_value": result.get("equity_value"),
            "implied_pb": result.get("implied_pb"),
            "normalized_roe": result.get("normalized_roe"),
            "excess_capital": result.get("excess_capital"),
            "intrinsic_value_per_share": base_intrinsic,
            "readiness": result.get("readiness"),
            "warnings": result.get("warnings", []),
            "diagnostics": result.get("diagnostics"),
            "financial_model_diagnostics": result.get("financial_model_diagnostics"),
            "broker_model_diagnostics": result.get("broker_model_diagnostics"),
            "cyclical_model_diagnostics": result.get("cyclical_model_diagnostics"),
        }

    def _workbook_metadata(
        self,
        overrides: Dict[str, Any],
        result: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        if not overrides.get("include_workbook"):
            return None
        workbook_cfg = self.parameters.get("workbook", {})
        style = str(overrides.get("workbook_style") or workbook_cfg.get("default_style", "consulting_clean"))
        artifact_dir = str(workbook_cfg.get("artifact_dir", "data/reports/dcf_workbooks"))
        ttl_hours = int(workbook_cfg.get("artifact_ttl_hours", 24))
        try:
            from research.dcf_workbook import DcfWorkbookBuilder

            artifact = DcfWorkbookBuilder(
                artifact_dir=artifact_dir,
                style=style,
                ttl_hours=ttl_hours,
            ).build(result)
        except Exception as exc:
            return {
                "workbook_available": False,
                "workbook_artifact_id": None,
                "style": style,
                "warnings": [f"workbook_generation_failed:{exc.__class__.__name__}"],
            }
        return {
            "workbook_available": True,
            "workbook_artifact_id": artifact.artifact_id,
            "download_path": f"/api/v1/research/valuation/dcf/workbooks/{artifact.artifact_id}",
            "generated_at": artifact.generated_at,
            "expires_at": artifact.expires_at,
            "style": artifact.style,
            "sheets": list(artifact.sheets),
            "warnings": list(artifact.warnings),
        }

    def _unavailable_result(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        status: str,
        missing_reason: str,
        research_mode: bool,
        extra_blockers: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        blockers = list(bundle.blockers)
        blockers.extend(extra_blockers or [])
        if status != "success" and missing_reason and missing_reason not in blockers:
            blockers.append(missing_reason)
        warnings = list(bundle.warnings)
        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": self.calc_method,
            "calc_version": self.calc_version,
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": status,
            "missing_reason": missing_reason,
            "model_profile": selector.get("recommended_model"),
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": None,
            "cash_flow_model_selection": None,
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": bundle.assumptions,
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": None,
            "base_cash_flow_source": "missing",
            "projection_years": int(overrides.get("projection_years", self.parameters.get("projection_years", 5))),
            "shares_outstanding": self._safe_positive_float(bundle.financial_facts.get("shares_outstanding")),
            "latest_close": bundle.latest_close,
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "scenarios": [],
            "sensitivity": [],
            "forecast_rows": [],
            "diagnostics": {"blockers": blockers, "warnings": warnings},
            "warnings": warnings,
            "lineage": bundle.lineage,
            "model_comparison": None,
            "workbook": None,
            "research_mode": research_mode,
        }
        result["workbook"] = self._workbook_metadata(overrides, result)
        return result
