"""Professional DCF core engine composing domain mixins."""

from __future__ import annotations

from copy import deepcopy
from typing import Any, Dict, List, Optional

from .assumptions import UNBYPASSABLE_PIT_BLOCKERS, _DcfAssumptionsMixin
from .financial_sector_models import _DcfFinancialSectorModelsMixin
from .models import DEFAULT_PROFESSIONAL_DCF_CONFIG, DcfInputBundle
from .projection import _DcfProjectionMixin
from .sensitivity import _DcfSensitivityMixin


class ProfessionalDcfEngine(
    _DcfAssumptionsMixin,
    _DcfProjectionMixin,
    _DcfSensitivityMixin,
    _DcfFinancialSectorModelsMixin,
):
    """Professional DCF engine with first-stage non-financial FCFF support."""

    calc_method = "professional_dcf"
    calc_version = "professional_dcf.v1"

    def __init__(self, parameters: Optional[Dict[str, Any]] = None):
        merged = deepcopy(DEFAULT_PROFESSIONAL_DCF_CONFIG)
        self._deep_update(merged, parameters or {})
        self.parameters = merged

    def run(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        overrides = overrides or {}
        valuation_date = str(
            overrides.get("valuation_date")
            or self._today_iso()
        )
        research_mode = bool(overrides.get("research_mode", False))
        bundle = self.build_input_bundle(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            valuation_date=valuation_date,
            overrides=overrides,
            research_mode=research_mode,
        )

        model_strategy = str(
            overrides.get("model_strategy")
            or self.parameters.get("default_model_strategy")
            or "auto"
        )
        include_comparison = bool(
            overrides.get("include_model_comparison")
            or model_strategy == "compare"
        )
        selector = self.select_model(
            instrument=instrument,
            input_bundle=bundle,
            overrides=overrides,
            model_strategy=model_strategy,
            include_comparison=include_comparison,
        )
        model_profile = selector["recommended_model"]

        pit_blockers = [b for b in bundle.blockers if b in UNBYPASSABLE_PIT_BLOCKERS]
        if pit_blockers:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason=pit_blockers[0],
                research_mode=research_mode,
                extra_blockers=pit_blockers,
            )

        if bundle.blockers and not research_mode:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason=bundle.blockers[0],
                research_mode=research_mode,
            )

        special_guardrail = any(
            item.get("severity") in {"blocker", "guardrail"}
            for item in bundle.company_characteristics
        )
        if (
            model_profile
            not in {
                "nonfinancial_fcff.v1",
                "utility_fcfe_or_ddm.v1",
                "reit_ffo_affo_ddm.v1",
                "bank_residual_income.v1",
                "broker_excess_capital.v1",
                "cyclical_fcff_midcycle.v1",
            }
            and selector.get("include_model_comparison")
            and not (special_guardrail and not research_mode)
        ):
            calculable_candidate = next(
                (
                    candidate
                    for candidate in selector.get("candidates", [])
                    if candidate.get("model_profile") == "nonfinancial_fcff.v1"
                ),
                None,
            )
            if calculable_candidate is not None:
                return self._run_nonfinancial_fcff(
                    instrument=instrument,
                    bundle=bundle,
                    overrides=overrides,
                    selector=selector,
                    research_mode=research_mode,
                )

        if model_profile in {"utility_fcfe_or_ddm.v1", "reit_ffo_affo_ddm.v1"}:
            return self._run_distribution_dcf(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                research_mode=research_mode,
                model_profile=model_profile,
            )

        if model_profile == "bank_residual_income.v1":
            return self._run_bank_residual_income(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                research_mode=research_mode,
            )

        if model_profile == "broker_excess_capital.v1":
            return self._run_broker_excess_capital(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                research_mode=research_mode,
            )

        if model_profile == "cyclical_fcff_midcycle.v1":
            return self._run_cyclical_midcycle_fcff(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                research_mode=research_mode,
            )

        if model_profile != "nonfinancial_fcff.v1":
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="partial" if research_mode else "unavailable",
                missing_reason="model_profile_not_implemented",
                research_mode=research_mode,
            )

        return self._run_nonfinancial_fcff(
            instrument=instrument,
            bundle=bundle,
            overrides=overrides,
            selector=selector,
            research_mode=research_mode,
        )

    def _run_nonfinancial_fcff(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        projection_years = int(overrides.get("projection_years", self.parameters.get("projection_years", 5)))
        terminal_growth = float(overrides.get("terminal_growth", self.parameters.get("terminal_growth", 0.03)))
        terminal_method = str(overrides.get("terminal_method") or "gordon_growth")
        if terminal_method not in {"gordon_growth", "perpetual_growth"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_terminal_method",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_terminal_method:{terminal_method}"],
            )
        scenario_set = str(overrides.get("scenario_set") or "standard")
        if scenario_set not in {"standard", "downside_only"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_scenario_set",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_scenario_set:{scenario_set}"],
            )
        assumption_blockers = [blocker for blocker in bundle.blockers if blocker.startswith("assumption_")]
        if assumption_blockers:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="partial" if research_mode else "unavailable",
                missing_reason=assumption_blockers[0],
                research_mode=research_mode,
            )
        wacc_payload = self._build_wacc(bundle, overrides)
        wacc = wacc_payload["wacc"]
        if wacc <= terminal_growth:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="wacc_must_exceed_terminal_growth",
                research_mode=research_mode,
            )

        revenue = self._safe_float(facts.get("revenue"))
        operating_profit = self._safe_float(facts.get("operating_profit"))
        capex = self._safe_float(facts.get("capital_expenditure"))
        if capex is None:
            capex = self._safe_float(overrides.get("capital_expenditure"))
        blockers = []
        for field_name, value in (
            ("revenue", revenue),
            ("operating_profit", operating_profit),
            ("capital_expenditure", capex),
        ):
            if value is None:
                blockers.append(f"{field_name}_required")
        if blockers and not research_mode:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason=blockers[0],
                research_mode=research_mode,
                extra_blockers=blockers,
            )

        revenue = revenue or 0.0
        operating_profit = operating_profit or 0.0
        capex = abs(capex or 0.0)
        fcff_warnings = list(bundle.warnings)
        fcff_warnings.extend(wacc_payload.get("warnings") or [])
        real_da = self._safe_float(facts.get("depreciation_and_amortization"))
        if real_da is not None:
            depreciation = real_da
        elif overrides.get("depreciation_and_amortization") is not None:
            depreciation = float(overrides["depreciation_and_amortization"])
        else:
            depreciation = capex * 0.7
            fcff_warnings.append("da_proxy_0_7_capex_used")
        real_nwc = self._safe_float(facts.get("change_in_working_capital"))
        if real_nwc is not None:
            nwc_change = real_nwc
        elif overrides.get("change_in_working_capital") is not None:
            nwc_change = float(overrides["change_in_working_capital"])
        else:
            nwc_change = 0.0
            fcff_warnings.append("nwc_change_default_zero_used")
        tax_rate = float(wacc_payload["tax_rate"])
        revenue_growth = float(overrides.get("growth_rate", self.parameters.get("base_growth_rate", 0.08)))
        operating_margin = (
            operating_profit / revenue
            if revenue
            else float(overrides.get("operating_margin", 0.1))
        )
        capex_to_sales = capex / revenue if revenue else float(overrides.get("capex_to_sales", 0.03))
        da_to_sales = depreciation / revenue if revenue else float(overrides.get("depreciation_to_sales", 0.02))
        nwc_to_sales = nwc_change / revenue if revenue else float(overrides.get("working_capital_to_sales", 0.0))

        cash_flow_selection = self._select_cash_flow_model(
            instrument=instrument,
            facts=facts,
            overrides=overrides,
        )
        scenarios = []
        if cash_flow_selection["selected_cash_flow_model"] == "fcfe":
            return self._run_nonfinancial_fcfe(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                research_mode=research_mode,
                cash_flow_selection=cash_flow_selection,
            )

        scenario_specs = self._scenario_specs(scenario_set, revenue_growth, overrides)
        for scenario_name, growth_rate in scenario_specs:
            scenarios.append(
                self._project_fcff_scenario(
                    scenario=scenario_name,
                    starting_revenue=revenue,
                    growth_rate=growth_rate,
                    operating_margin=operating_margin,
                    tax_rate=tax_rate,
                    depreciation_to_sales=da_to_sales,
                    capex_to_sales=capex_to_sales,
                    working_capital_to_sales=nwc_to_sales,
                    discount_rate=wacc,
                    terminal_growth=terminal_growth,
                    projection_years=projection_years,
                    latest_close=bundle.latest_close,
                    shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
                    net_debt_bridge=self._net_debt_bridge(facts),
                )
            )

        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        sensitivity = self._build_sensitivity(
            starting_revenue=revenue,
            operating_margin=operating_margin,
            tax_rate=tax_rate,
            depreciation_to_sales=da_to_sales,
            capex_to_sales=capex_to_sales,
            working_capital_to_sales=nwc_to_sales,
            terminal_growth=terminal_growth,
            projection_years=projection_years,
            latest_close=bundle.latest_close,
            shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
            net_debt_bridge=self._net_debt_bridge(facts),
            base_growth=revenue_growth,
            base_wacc=wacc,
        )
        warnings = fcff_warnings
        warnings.extend(
            warning
            for candidate in selector.get("candidates", [])
            for warning in candidate.get("warnings", [])
        )
        warnings.extend(cash_flow_selection.get("warnings", []))
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        if base_scenario.get("terminal_value_pct") is not None and base_scenario["terminal_value_pct"] > float(
            self.parameters.get("terminal_value_warning_threshold", 0.8)
        ):
            warnings.append("terminal_value_dominant")
        if wacc_payload.get("discount_rate_override"):
            warnings.append("discount_rate_override_used")

        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_fcff",
            "calc_version": "nonfinancial_fcff.v1",
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": blockers[0] if blockers else None,
            "model_profile": "nonfinancial_fcff.v1",
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": cash_flow_selection["selected_cash_flow_model"],
            "cash_flow_model_selection": cash_flow_selection,
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {
                "wacc": wacc_payload,
                **bundle.assumptions,
            },
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_scenario.get("fcff"),
            "base_cash_flow_source": "fcff",
            "projection_years": projection_years,
            "shares_outstanding": self._safe_positive_float(facts.get("shares_outstanding")),
            "latest_close": bundle.latest_close,
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "enterprise_value": base_scenario.get("enterprise_value"),
            "equity_value": base_scenario.get("equity_value"),
            "terminal_value": base_scenario.get("terminal_value"),
            "terminal_value_pct": base_scenario.get("terminal_value_pct"),
            "net_debt_adjustment": self._net_debt_bridge(facts),
            "forecast_rows": base_scenario.get("forecast_rows", [])
            if bool(overrides.get("include_forecast_rows", True))
            else [],
            "scenarios": scenarios,
            "sensitivity": sensitivity if bool(overrides.get("include_sensitivity", True)) else [],
            "diagnostics": {
                "blockers": blockers,
                "warnings": warnings,
                "input_gaps": self.build_input_gaps(
                    instrument=instrument,
                    financial_bundle=facts,
                    model_profile="nonfinancial_fcff.v1",
                )["missing_fields"],
            },
            "warnings": warnings,
            "lineage": bundle.lineage if bool(overrides.get("include_lineage", True)) else None,
            "model_comparison": None,
            "workbook": None,
        }
        if selector.get("include_model_comparison"):
            result["model_comparison"] = self._model_comparison(result, selector)
        result["workbook"] = self._workbook_metadata(overrides, result)
        return result

    def _run_cyclical_midcycle_fcff(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        projection_years = int(overrides.get("projection_years", self.parameters.get("projection_years", 5)))
        terminal_growth = float(overrides.get("terminal_growth", self.parameters.get("terminal_growth", 0.03)))
        terminal_method = str(overrides.get("terminal_method") or "gordon_growth")
        if terminal_method not in {"gordon_growth", "perpetual_growth"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_terminal_method",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_terminal_method:{terminal_method}"],
            )
        scenario_set = str(overrides.get("scenario_set") or "standard")
        if scenario_set not in {"standard", "downside_only"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_scenario_set",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_scenario_set:{scenario_set}"],
            )
        assumption_blockers = [blocker for blocker in bundle.blockers if blocker.startswith("assumption_")]
        if assumption_blockers:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="partial" if research_mode else "unavailable",
                missing_reason=assumption_blockers[0],
                research_mode=research_mode,
            )
        wacc_payload = self._build_wacc(bundle, overrides)
        wacc = wacc_payload["wacc"]
        if wacc <= terminal_growth:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="wacc_must_exceed_terminal_growth",
                research_mode=research_mode,
            )

        revenue = self._safe_float(facts.get("revenue"))
        operating_profit = self._safe_float(facts.get("operating_profit"))
        capex = self._safe_float(facts.get("capital_expenditure"))
        if capex is None:
            capex = self._safe_float(overrides.get("capital_expenditure"))
        blockers = [
            f"{field_name}_required"
            for field_name, value in (
                ("revenue", revenue),
                ("operating_profit", operating_profit),
                ("capital_expenditure", capex),
            )
            if value is None
        ]
        if blockers and not research_mode:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason="cyclical_core_inputs_missing",
                research_mode=research_mode,
                extra_blockers=["cyclical_core_inputs_missing", *blockers],
            )

        revenue = revenue or 0.0
        operating_profit = operating_profit or 0.0
        capex = abs(capex or 0.0)
        cyc_warnings = list(bundle.warnings)
        cyc_warnings.extend(wacc_payload.get("warnings") or [])
        real_da = self._safe_float(facts.get("depreciation_and_amortization"))
        if real_da is not None:
            depreciation = real_da
        elif overrides.get("depreciation_and_amortization") is not None:
            depreciation = float(overrides["depreciation_and_amortization"])
        else:
            depreciation = capex * 0.7
            cyc_warnings.append("da_proxy_0_7_capex_used")
        real_nwc = self._safe_float(facts.get("change_in_working_capital"))
        if real_nwc is not None:
            nwc_change = real_nwc
        elif overrides.get("change_in_working_capital") is not None:
            nwc_change = float(overrides["change_in_working_capital"])
        else:
            nwc_change = 0.0
            cyc_warnings.append("nwc_change_default_zero_used")
        tax_rate = float(wacc_payload["tax_rate"])
        revenue_growth = float(overrides.get("growth_rate", self.parameters.get("cyclical_midcycle_growth_rate", self.parameters.get("base_growth_rate", 0.08))))
        reported_margin = operating_profit / revenue if revenue else None
        margin_payload = self._normalize_cyclical_operating_margin(
            reported_margin=reported_margin,
            facts=facts,
            overrides=overrides,
        )
        operating_margin = margin_payload["normalized_operating_margin"]
        capex_to_sales = capex / revenue if revenue else float(overrides.get("capex_to_sales", 0.04))
        da_to_sales = depreciation / revenue if revenue else float(overrides.get("depreciation_to_sales", 0.03))
        nwc_to_sales = nwc_change / revenue if revenue else float(overrides.get("working_capital_to_sales", 0.0))
        cycle_inputs = {
            "commodity_price_assumption": self._safe_float(
                facts.get("commodity_price_assumption") or overrides.get("commodity_price_assumption")
            ),
            "cycle_index_level": self._safe_float(facts.get("cycle_index_level") or overrides.get("cycle_index_level")),
            "production_volume": self._safe_float(facts.get("production_volume") or overrides.get("production_volume")),
            "unit_cost": self._safe_float(facts.get("unit_cost") or overrides.get("unit_cost")),
        }
        missing_cycle_inputs = [
            field_name
            for field_name in ("commodity_price_assumption", "cycle_index_level")
            if cycle_inputs.get(field_name) is None
        ]

        scenario_specs = self._scenario_specs(scenario_set, revenue_growth, overrides)
        scenarios = [
            self._project_fcff_scenario(
                scenario=scenario_name,
                starting_revenue=revenue,
                growth_rate=growth_rate,
                operating_margin=operating_margin,
                tax_rate=tax_rate,
                depreciation_to_sales=da_to_sales,
                capex_to_sales=capex_to_sales,
                working_capital_to_sales=nwc_to_sales,
                discount_rate=wacc,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
                net_debt_bridge=self._net_debt_bridge(facts),
            )
            for scenario_name, growth_rate in scenario_specs
        ]
        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        sensitivity = self._build_sensitivity(
            starting_revenue=revenue,
            operating_margin=operating_margin,
            tax_rate=tax_rate,
            depreciation_to_sales=da_to_sales,
            capex_to_sales=capex_to_sales,
            working_capital_to_sales=nwc_to_sales,
            terminal_growth=terminal_growth,
            projection_years=projection_years,
            latest_close=bundle.latest_close,
            shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
            net_debt_bridge=self._net_debt_bridge(facts),
            base_growth=revenue_growth,
            base_wacc=wacc,
        )

        warnings = cyc_warnings
        warnings.extend(
            warning
            for candidate in selector.get("candidates", [])
            for warning in candidate.get("warnings", [])
        )
        warnings.extend(margin_payload["warnings"])
        if missing_cycle_inputs:
            warnings.append("cyclical_cycle_inputs_missing")
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        if base_scenario.get("terminal_value_pct") is not None and base_scenario["terminal_value_pct"] > float(
            self.parameters.get("terminal_value_warning_threshold", 0.8)
        ):
            warnings.append("terminal_value_dominant")
        if wacc_payload.get("discount_rate_override"):
            warnings.append("discount_rate_override_used")
        if blockers:
            warnings.append("research_mode_cyclical_core_inputs_incomplete")

        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_cyclical_midcycle_fcff",
            "calc_version": "cyclical_fcff_midcycle.v1",
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": "cyclical_core_inputs_missing" if blockers else None,
            "model_profile": "cyclical_fcff_midcycle.v1",
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": "midcycle_fcff",
            "cash_flow_model_selection": {
                "selected_cash_flow_model": "midcycle_fcff",
                "candidate_models": ["midcycle_fcff"],
                "selection_reasons": ["cyclical_industry_profile", margin_payload["normalization_source"]],
                "rejected_models": ["latest_margin_fcff", "fcfe"],
                "input_gap_by_model": {"midcycle_fcff": blockers},
                "confidence": selector.get("selection_confidence"),
                "warnings": warnings,
            },
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {"wacc": wacc_payload, **bundle.assumptions},
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_scenario.get("fcff"),
            "base_cash_flow_source": "midcycle_fcff",
            "projection_years": projection_years,
            "shares_outstanding": self._safe_positive_float(facts.get("shares_outstanding")),
            "latest_close": bundle.latest_close,
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "enterprise_value": base_scenario.get("enterprise_value"),
            "equity_value": base_scenario.get("equity_value"),
            "terminal_value": base_scenario.get("terminal_value"),
            "terminal_value_pct": base_scenario.get("terminal_value_pct"),
            "net_debt_adjustment": self._net_debt_bridge(facts),
            "cyclical_model_diagnostics": {
                **margin_payload,
                "cycle_inputs": cycle_inputs,
                "missing_cycle_inputs": missing_cycle_inputs,
                "futures_market_data": overrides.get("futures_cycle_context"),
                "commodity_market_data": overrides.get("commodity_cycle_context")
                or overrides.get("futures_cycle_context"),
                "capex_to_sales": capex_to_sales,
                "depreciation_to_sales": da_to_sales,
                "working_capital_to_sales": nwc_to_sales,
            },
            "forecast_rows": base_scenario.get("forecast_rows", [])
            if bool(overrides.get("include_forecast_rows", True))
            else [],
            "scenarios": scenarios,
            "sensitivity": sensitivity if bool(overrides.get("include_sensitivity", True)) else [],
            "diagnostics": {
                "blockers": blockers,
                "warnings": warnings,
                "input_gaps": self.build_input_gaps(
                    instrument=instrument,
                    financial_bundle=facts,
                    model_profile="cyclical_fcff_midcycle.v1",
                )["missing_fields"],
            },
            "warnings": warnings,
            "lineage": bundle.lineage if bool(overrides.get("include_lineage", True)) else None,
            "model_comparison": None,
            "workbook": None,
        }
        if selector.get("include_model_comparison"):
            result["model_comparison"] = self._model_comparison(result, selector)
        result["workbook"] = self._workbook_metadata(overrides, result)
        return result

    def _run_nonfinancial_fcfe(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        research_mode: bool,
        cash_flow_selection: Dict[str, Any],
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        projection_years = int(overrides.get("projection_years", self.parameters.get("projection_years", 5)))
        terminal_growth = float(overrides.get("terminal_growth", self.parameters.get("terminal_growth", 0.03)))
        terminal_method = str(overrides.get("terminal_method") or "gordon_growth")
        if terminal_method not in {"gordon_growth", "perpetual_growth"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_terminal_method",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_terminal_method:{terminal_method}"],
            )
        scenario_set = str(overrides.get("scenario_set") or "standard")
        if scenario_set not in {"standard", "downside_only"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_scenario_set",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_scenario_set:{scenario_set}"],
            )
        assumption_blockers = [blocker for blocker in bundle.blockers if blocker.startswith("assumption_")]
        if assumption_blockers:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="partial" if research_mode else "unavailable",
                missing_reason=assumption_blockers[0],
                research_mode=research_mode,
            )

        wacc_payload = self._build_wacc(bundle, overrides)
        cost_of_equity = float(overrides.get("cost_of_equity", wacc_payload["cost_of_equity"]))
        if cost_of_equity <= terminal_growth:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="cost_of_equity_must_exceed_terminal_growth",
                research_mode=research_mode,
            )

        operating_cf = self._safe_float(facts.get("operating_cf") or overrides.get("operating_cf"))
        capex = self._safe_float(
            facts.get("maintenance_capex")
            or overrides.get("maintenance_capex")
            or facts.get("capital_expenditure")
            or overrides.get("capital_expenditure")
        )
        net_debt_change = self._safe_float(facts.get("net_debt_change") or overrides.get("net_debt_change"))
        blockers = [
            f"{field_name}_required"
            for field_name, value in (
                ("operating_cf", operating_cf),
                ("capital_expenditure", capex),
                ("net_debt_change", net_debt_change),
            )
            if value is None
        ]
        if blockers and not research_mode:
            result = self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason="fcfe_inputs_missing",
                research_mode=research_mode,
                extra_blockers=["fcfe_inputs_missing", *blockers],
            )
            result["selected_cash_flow_model"] = "fcfe"
            result["cash_flow_model_selection"] = cash_flow_selection
            result["base_cash_flow_source"] = "fcfe"
            return result

        operating_cf = operating_cf or 0.0
        capex = abs(capex or 0.0)
        net_debt_change = net_debt_change or 0.0
        starting_fcfe = operating_cf - capex + net_debt_change
        fcfe_growth = float(overrides.get("fcfe_growth_rate", overrides.get("growth_rate", self.parameters.get("base_growth_rate", 0.08))))
        scenario_specs = self._scenario_specs(scenario_set, fcfe_growth, overrides)
        scenarios = [
            self._project_fcfe_scenario(
                scenario=scenario_name,
                starting_fcfe=starting_fcfe,
                growth_rate=growth_rate,
                discount_rate=cost_of_equity,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
            )
            for scenario_name, growth_rate in scenario_specs
        ]
        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        sensitivity = self._build_fcfe_sensitivity(
            starting_fcfe=starting_fcfe,
            base_growth=fcfe_growth,
            base_discount_rate=cost_of_equity,
            terminal_growth=terminal_growth,
            projection_years=projection_years,
            latest_close=bundle.latest_close,
            shares_outstanding=self._safe_positive_float(facts.get("shares_outstanding")),
        )
        warnings = list(bundle.warnings)
        warnings.extend(wacc_payload.get("warnings") or [])
        warnings.extend(
            warning
            for candidate in selector.get("candidates", [])
            for warning in candidate.get("warnings", [])
        )
        warnings.extend(cash_flow_selection.get("warnings", []))
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        if wacc_payload.get("discount_rate_override"):
            warnings.append("discount_rate_override_used")
        if blockers:
            warnings.append("research_mode_fcfe_inputs_incomplete")

        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_fcfe",
            "calc_version": "nonfinancial_fcfe.v1",
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": "fcfe_inputs_missing" if blockers else None,
            "model_profile": "nonfinancial_fcff.v1",
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": "fcfe",
            "cash_flow_model_selection": cash_flow_selection,
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {"wacc": wacc_payload, **bundle.assumptions},
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_scenario.get("fcfe"),
            "base_cash_flow_source": "fcfe",
            "projection_years": projection_years,
            "shares_outstanding": self._safe_positive_float(facts.get("shares_outstanding")),
            "latest_close": bundle.latest_close,
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "enterprise_value": None,
            "equity_value": base_scenario.get("equity_value"),
            "terminal_value": base_scenario.get("terminal_value"),
            "terminal_value_pct": base_scenario.get("terminal_value_pct"),
            "net_debt_adjustment": None,
            "forecast_rows": base_scenario.get("forecast_rows", [])
            if bool(overrides.get("include_forecast_rows", True))
            else [],
            "scenarios": scenarios,
            "sensitivity": sensitivity if bool(overrides.get("include_sensitivity", True)) else [],
            "diagnostics": {
                "blockers": blockers,
                "warnings": warnings,
                "input_gaps": self.build_input_gaps(
                    instrument=instrument,
                    financial_bundle=facts,
                    model_profile="nonfinancial_fcfe.v1",
                )["missing_fields"],
            },
            "warnings": warnings,
            "lineage": bundle.lineage if bool(overrides.get("include_lineage", True)) else None,
            "model_comparison": None,
            "workbook": None,
        }
        if selector.get("include_model_comparison"):
            result["model_comparison"] = self._model_comparison(result, selector)
        result["workbook"] = self._workbook_metadata(overrides, result)
        return result

    def _run_distribution_dcf(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        research_mode: bool,
        model_profile: str,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        projection_years = int(overrides.get("projection_years", self.parameters.get("projection_years", 5)))
        terminal_growth = float(overrides.get("terminal_growth", self.parameters.get("terminal_growth", 0.03)))
        terminal_method = str(overrides.get("terminal_method") or "gordon_growth")
        if terminal_method not in {"gordon_growth", "perpetual_growth"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_terminal_method",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_terminal_method:{terminal_method}"],
            )
        scenario_set = str(overrides.get("scenario_set") or "standard")
        if scenario_set not in {"standard", "downside_only"}:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="unsupported_scenario_set",
                research_mode=research_mode,
                extra_blockers=[f"unsupported_scenario_set:{scenario_set}"],
            )
        assumption_blockers = [blocker for blocker in bundle.blockers if blocker.startswith("assumption_")]
        if assumption_blockers:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="partial" if research_mode else "unavailable",
                missing_reason=assumption_blockers[0],
                research_mode=research_mode,
            )
        wacc_payload = self._build_wacc(bundle, overrides)
        cost_of_equity = float(overrides.get("cost_of_equity", wacc_payload["cost_of_equity"]))
        if cost_of_equity <= terminal_growth:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="invalid_parameters",
                missing_reason="cost_of_equity_must_exceed_terminal_growth",
                research_mode=research_mode,
            )
        base_cash_flow, base_source, extra_warnings = self._distribution_cash_flow_base(
            facts=facts,
            overrides=overrides,
            model_profile=model_profile,
            research_mode=research_mode,
        )
        payout_ratio = self._safe_float(facts.get("dividend_payout_ratio") or overrides.get("dividend_payout_ratio"))
        shares = self._safe_positive_float(facts.get("shares_outstanding"))
        blockers = []
        if base_cash_flow is None:
            blockers.append("distribution_cash_flow_required")
        if payout_ratio is None:
            blockers.append("dividend_payout_ratio_required")
        if shares is None:
            blockers.append("shares_outstanding_required")
        if blockers and not research_mode:
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason="distribution_inputs_missing",
                research_mode=research_mode,
                extra_blockers=["distribution_inputs_missing", *blockers],
            )
        base_cash_flow = base_cash_flow or 0.0
        payout_ratio = payout_ratio if payout_ratio is not None else 0.0
        distribution_base = base_cash_flow * payout_ratio
        growth_rate = float(overrides.get("distribution_growth_rate", overrides.get("growth_rate", terminal_growth)))
        scenario_specs = self._scenario_specs(scenario_set, growth_rate, overrides)
        scenarios = [
            self._project_distribution_scenario(
                scenario=scenario_name,
                starting_distribution=distribution_base,
                growth_rate=scenario_growth,
                discount_rate=cost_of_equity,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=shares,
            )
            for scenario_name, scenario_growth in scenario_specs
        ]
        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        warnings = list(bundle.warnings)
        warnings.extend(extra_warnings)
        if blockers:
            warnings.append("research_mode_distribution_inputs_incomplete")
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_distribution",
            "calc_version": model_profile,
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": "distribution_inputs_missing" if blockers else None,
            "model_profile": model_profile,
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": "ddm",
            "cash_flow_model_selection": {
                "selected_cash_flow_model": "ddm",
                "candidate_models": ["fcfe", "ddm"],
                "selection_reasons": [f"{model_profile}_distribution_profile"],
                "rejected_models": ["fcff"],
                "input_gap_by_model": {"ddm": blockers},
                "confidence": selector.get("selection_confidence"),
                "warnings": warnings,
            },
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {"wacc": wacc_payload, **bundle.assumptions},
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": distribution_base,
            "base_cash_flow_source": base_source,
            "projection_years": projection_years,
            "shares_outstanding": shares,
            "latest_close": bundle.latest_close,
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "enterprise_value": None,
            "equity_value": base_scenario.get("equity_value"),
            "terminal_value": base_scenario.get("terminal_value"),
            "terminal_value_pct": base_scenario.get("terminal_value_pct"),
            "net_debt_adjustment": None,
            "forecast_rows": base_scenario.get("forecast_rows", [])
            if bool(overrides.get("include_forecast_rows", True))
            else [],
            "scenarios": scenarios,
            "sensitivity": self._build_distribution_sensitivity(
                starting_distribution=distribution_base,
                base_growth=growth_rate,
                base_discount_rate=cost_of_equity,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=shares,
            )
            if bool(overrides.get("include_sensitivity", True))
            else [],
            "diagnostics": {
                "blockers": blockers,
                "warnings": warnings,
                "input_gaps": self.build_input_gaps(
                    instrument=instrument,
                    financial_bundle=facts,
                    model_profile=model_profile,
                )["missing_fields"],
            },
            "warnings": warnings,
            "lineage": bundle.lineage if bool(overrides.get("include_lineage", True)) else None,
            "model_comparison": None,
            "workbook": None,
        }
        if selector.get("include_model_comparison"):
            result["model_comparison"] = self._model_comparison(result, selector)
        result["workbook"] = self._workbook_metadata(overrides, result)
        return result
