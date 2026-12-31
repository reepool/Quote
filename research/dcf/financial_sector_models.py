"""Professional DCF financial-sector valuation engines (bank and broker)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .models import DcfInputBundle


class _DcfFinancialSectorModelsMixin:
    """Bank residual income and broker excess capital DCF implementations."""

    def _run_bank_residual_income(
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

        equity = self._safe_float(facts.get("equity") or facts.get("equity_parent") or overrides.get("equity"))
        net_income = self._safe_float(
            facts.get("net_income_parent") or facts.get("net_income") or overrides.get("net_income")
        )
        shares = self._safe_positive_float(facts.get("shares_outstanding"))
        blockers = [
            f"{field_name}_required"
            for field_name, value in (
                ("equity", equity),
                ("net_income", net_income),
                ("shares_outstanding", shares),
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
                missing_reason="bank_core_inputs_missing",
                research_mode=research_mode,
                extra_blockers=["bank_core_inputs_missing", *blockers],
            )

        equity = equity or 0.0
        net_income = net_income or 0.0
        roe_raw = self._safe_float(facts.get("roe") or overrides.get("roe"))
        warnings = list(bundle.warnings)
        roe_source = "reported"
        if roe_raw is None and equity:
            roe_raw = net_income / equity
            roe_source = "derived_net_income_over_equity"
            warnings.append("bank_roe_derived_from_net_income_over_equity")
        roe = roe_raw if roe_raw is not None else 0.0
        payout_raw = self._safe_float(facts.get("dividend_payout_ratio") or overrides.get("dividend_payout_ratio"))
        payout_ratio = payout_raw
        if payout_ratio is None:
            payout_ratio = float(overrides.get("bank_default_payout_ratio", self.parameters.get("bank_default_payout_ratio", 0.3)))
            warnings.append("bank_payout_ratio_default_used")
        capital_adequacy = self._safe_float(
            facts.get("capital_adequacy_ratio") or overrides.get("capital_adequacy_ratio")
        )
        capital_threshold = float(self.parameters.get("bank_capital_adequacy_warning_threshold", 0.105))
        capital_diagnostics = {
            "capital_adequacy_ratio": capital_adequacy,
            "warning_threshold": capital_threshold,
            "status": "available",
        }
        if capital_adequacy is None:
            capital_diagnostics["status"] = "missing"
            warnings.append("bank_capital_adequacy_missing")
        elif capital_adequacy < capital_threshold:
            capital_diagnostics["status"] = "below_threshold"
            warnings.append("bank_capital_adequacy_below_threshold")

        scenario_specs = self._bank_roe_scenario_specs(scenario_set, roe, overrides)
        scenarios = [
            self._project_bank_residual_income_scenario(
                scenario=scenario_name,
                starting_equity=equity,
                roe=scenario_roe,
                payout_ratio=payout_ratio,
                cost_of_equity=cost_of_equity,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=shares,
            )
            for scenario_name, scenario_roe in scenario_specs
        ]
        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        sensitivity = self._build_bank_residual_income_sensitivity(
            starting_equity=equity,
            base_roe=roe,
            payout_ratio=payout_ratio,
            base_cost_of_equity=cost_of_equity,
            terminal_growth=terminal_growth,
            projection_years=projection_years,
            latest_close=bundle.latest_close,
            shares_outstanding=shares,
        )
        ddm_cross_check = self._bank_ddm_cross_check(
            net_income=net_income,
            payout_ratio=payout_raw,
            cost_of_equity=cost_of_equity,
            terminal_growth=terminal_growth,
            shares_outstanding=shares,
        )
        if ddm_cross_check is None:
            warnings.append("bank_ddm_cross_check_unavailable")
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        if blockers:
            warnings.append("research_mode_bank_core_inputs_incomplete")

        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_bank_residual_income",
            "calc_version": "bank_residual_income.v1",
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": "bank_core_inputs_missing" if blockers else None,
            "model_profile": "bank_residual_income.v1",
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": "residual_income",
            "cash_flow_model_selection": {
                "selected_cash_flow_model": "residual_income",
                "candidate_models": ["residual_income", "ddm"],
                "selection_reasons": ["bank_financial_sector_profile"],
                "rejected_models": ["fcff", "fcfe"],
                "input_gap_by_model": {"residual_income": blockers},
                "confidence": selector.get("selection_confidence"),
                "warnings": warnings,
            },
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {"wacc": wacc_payload, **bundle.assumptions},
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_scenario.get("residual_income"),
            "base_cash_flow_source": "bank_residual_income",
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
            "implied_pb": base_scenario.get("implied_pb"),
            "ddm_cross_check": ddm_cross_check,
            "financial_model_diagnostics": {
                "roe": roe,
                "roe_source": roe_source,
                "payout_ratio": payout_ratio,
                "payout_ratio_source": "reported" if payout_raw is not None else "configured_default",
                "capital": capital_diagnostics,
            },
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
                    model_profile="bank_residual_income.v1",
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

    def _run_broker_excess_capital(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        overrides: Dict[str, Any],
        selector: Dict[str, Any],
        research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        broker_scope = facts.get("listed_broker_dealer_scope") or {}
        if not bool(facts.get("listed_broker_dealer_scope_confirmed")):
            return self._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=overrides,
                selector=selector,
                status="unavailable",
                missing_reason="broker_scope_unconfirmed",
                research_mode=research_mode,
                extra_blockers=["broker_scope_unconfirmed"],
            )
        projection_years = int(overrides.get("projection_years", self.parameters.get("projection_years", 5)))
        terminal_growth = float(overrides.get("terminal_growth", self.parameters.get("terminal_growth", 0.03)))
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

        equity = self._safe_float(facts.get("equity") or facts.get("equity_parent") or overrides.get("equity"))
        net_income = self._safe_float(
            facts.get("net_income_parent") or facts.get("net_income") or overrides.get("net_income")
        )
        net_capital = self._safe_float(facts.get("net_capital") or overrides.get("net_capital"))
        shares = self._safe_positive_float(facts.get("shares_outstanding"))
        blockers = [
            f"{field_name}_required"
            for field_name, value in (
                ("net_income", net_income),
                ("equity", equity),
                ("net_capital", net_capital),
                ("shares_outstanding", shares),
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
                missing_reason="broker_core_inputs_missing",
                research_mode=research_mode,
                extra_blockers=["broker_core_inputs_missing", *blockers],
            )

        equity = equity or 0.0
        net_income = net_income or 0.0
        net_capital = net_capital or 0.0
        roe_raw = self._safe_float(facts.get("roe") or overrides.get("roe"))
        warnings = list(bundle.warnings)
        net_capital_report_scope = str(
            facts.get("net_capital_report_scope")
            or facts.get("broker_net_capital_report_scope")
            or ""
        ).strip() or "unknown"
        if net_capital_report_scope == "unknown":
            warnings.append("broker_net_capital_report_scope_unknown")
        if net_capital_report_scope in {"parent_company", "regulatory"}:
            warnings.append("broker_net_capital_regulatory_scope_may_differ_from_accounting_equity")
        roe_source = "reported"
        if roe_raw is None and equity:
            roe_raw = net_income / equity
            roe_source = "derived_net_income_over_equity"
            warnings.append("broker_roe_derived_from_net_income_over_equity")
        reported_roe = roe_raw if roe_raw is not None else 0.0
        roe_cap = float(overrides.get("broker_normalized_roe_cap", self.parameters.get("broker_normalized_roe_cap", 0.15)))
        normalized_roe = min(reported_roe, roe_cap)
        if reported_roe > roe_cap:
            warnings.append("broker_roe_normalized_to_cap")
        payout_raw = self._safe_float(facts.get("dividend_payout_ratio") or overrides.get("dividend_payout_ratio"))
        payout_ratio = payout_raw
        if payout_ratio is None:
            payout_ratio = float(
                overrides.get("broker_default_payout_ratio", self.parameters.get("broker_default_payout_ratio", 0.25))
            )
            warnings.append("broker_payout_ratio_default_used")
        target_net_capital_to_equity = float(
            overrides.get(
                "broker_target_net_capital_to_equity",
                self.parameters.get("broker_target_net_capital_to_equity", 0.20),
            )
        )
        required_net_capital = max(equity * target_net_capital_to_equity, 0.0)
        excess_capital = max(net_capital - required_net_capital, 0.0)

        market_cycle_inputs = {
            "market_turnover": self._safe_float(facts.get("market_turnover") or overrides.get("market_turnover")),
            "index_level": self._safe_float(facts.get("index_level") or overrides.get("index_level")),
            "brokerage_revenue": self._safe_float(
                facts.get("brokerage_revenue") or overrides.get("brokerage_revenue")
            ),
            "investment_income": self._safe_float(
                facts.get("investment_income") or overrides.get("investment_income")
            ),
            "leverage_ratio": self._safe_float(facts.get("leverage_ratio") or overrides.get("leverage_ratio")),
        }
        missing_cycle_inputs = [
            field_name for field_name, value in market_cycle_inputs.items() if value is None
        ]
        if missing_cycle_inputs:
            warnings.append("broker_market_cycle_inputs_missing")
        if not bool(overrides.get("include_sensitivity", True)):
            warnings.append("sensitivity_suppressed_by_request")
        if not bool(overrides.get("include_forecast_rows", True)):
            warnings.append("forecast_rows_suppressed_by_request")
        if not bool(overrides.get("include_lineage", True)):
            warnings.append("lineage_suppressed_by_request")
        if blockers:
            warnings.append("research_mode_broker_core_inputs_incomplete")

        scenario_specs = self._broker_roe_scenario_specs(scenario_set, normalized_roe, overrides)
        scenarios = [
            self._project_broker_excess_capital_scenario(
                scenario=scenario_name,
                starting_equity=equity,
                normalized_roe=scenario_roe,
                payout_ratio=payout_ratio,
                cost_of_equity=cost_of_equity,
                terminal_growth=terminal_growth,
                projection_years=projection_years,
                latest_close=bundle.latest_close,
                shares_outstanding=shares,
                excess_capital=excess_capital,
            )
            for scenario_name, scenario_roe in scenario_specs
        ]
        base_scenario = next(item for item in scenarios if item["scenario"] == "base")
        sensitivity = self._build_broker_excess_capital_sensitivity(
            starting_equity=equity,
            base_roe=normalized_roe,
            payout_ratio=payout_ratio,
            base_cost_of_equity=cost_of_equity,
            terminal_growth=terminal_growth,
            projection_years=projection_years,
            latest_close=bundle.latest_close,
            shares_outstanding=shares,
            excess_capital=excess_capital,
        )

        result = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": "professional_dcf_broker_excess_capital",
            "calc_version": "broker_excess_capital.v1",
            "parameter_hash": self._build_parameter_hash(overrides),
            "input_hash": bundle.input_hash,
            "status": "partial" if research_mode and blockers else "success",
            "missing_reason": "broker_core_inputs_missing" if blockers else None,
            "model_profile": "broker_excess_capital.v1",
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "selected_cash_flow_model": "broker_residual_income",
            "cash_flow_model_selection": {
                "selected_cash_flow_model": "broker_residual_income",
                "candidate_models": ["broker_residual_income", "excess_capital_adjustment"],
                "selection_reasons": ["broker_financial_sector_profile"],
                "rejected_models": ["fcff", "fcfe"],
                "input_gap_by_model": {"broker_residual_income": blockers},
                "confidence": selector.get("selection_confidence"),
                "warnings": warnings,
            },
            "readiness": self._readiness_payload(blockers, warnings, selector),
            "assumptions": {"wacc": wacc_payload, **bundle.assumptions},
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_scenario.get("residual_income"),
            "base_cash_flow_source": "broker_residual_income",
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
            "implied_pb": base_scenario.get("implied_pb"),
            "normalized_roe": normalized_roe,
            "reported_roe": reported_roe,
            "excess_capital": excess_capital,
            "broker_model_diagnostics": {
                "listed_broker_dealer_scope": broker_scope,
                "reported_roe": reported_roe,
                "normalized_roe": normalized_roe,
                "roe_source": roe_source,
                "normalized_roe_cap": roe_cap,
                "payout_ratio": payout_ratio,
                "payout_ratio_source": "reported" if payout_raw is not None else "configured_default",
                "net_capital": net_capital,
                "net_capital_report_scope": net_capital_report_scope,
                "required_net_capital": required_net_capital,
                "target_net_capital_to_equity": target_net_capital_to_equity,
                "excess_capital": excess_capital,
                "market_cycle_inputs": market_cycle_inputs,
                "missing_market_cycle_inputs": missing_cycle_inputs,
            },
            "financial_model_diagnostics": {
                "model_type": "broker_excess_capital",
                "normalized_roe": normalized_roe,
                "excess_capital": excess_capital,
                "net_capital_report_scope": net_capital_report_scope,
                "missing_market_cycle_inputs": missing_cycle_inputs,
            },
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
                    model_profile="broker_excess_capital.v1",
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
