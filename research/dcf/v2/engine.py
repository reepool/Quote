"""Institutional DCF v2 engine composing ProfessionalDcfEngine with v2 capabilities."""

from __future__ import annotations

import math
from copy import deepcopy
from typing import Any, Callable, Dict, List, Optional, Tuple

from ..assumptions import UNBYPASSABLE_PIT_BLOCKERS
from ..models import DcfInputBundle
from ..valuation_engine import ProfessionalDcfEngine
from .analytics import (
    build_sensitivity_roe_ke,
    build_sensitivity_wacc_g,
    build_sensitivity_wacc_multiple,
    run_monte_carlo,
    solve_reverse_dcf,
)
from .contracts import (
    DcfV2Request,
    MonteCarloConfig,
    MultiStageAssumptions,
    ReverseDcfConfig,
    SectorOverrides,
    TerminalValueConfig,
)
from .projection_engine import project_multistage_fcff
from .sector_models import (
    ALL_12_MODEL_PROFILES,
    compute_holdco_sotp,
    compute_insurance_appraisal_value,
    compute_rd_capitalization,
    compute_real_estate_rnav,
    project_bank_ri_with_cet1,
    project_multistage_distribution,
    project_multistage_fcfe,
)


def _sf(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    except (TypeError, ValueError):
        return None


def _spf(value: Any) -> Optional[float]:
    val = _sf(value)
    return val if val is not None and val > 0 else None


class InstitutionalDcfV2Engine:
    """Institutional multi-stage DCF v2 engine supporting all 12 model profiles."""

    calc_method = "institutional_dcf_v2"
    calc_version = "professional_dcf.v2"

    def __init__(self, parameters: Optional[Dict[str, Any]] = None) -> None:
        self._v1 = ProfessionalDcfEngine(parameters)
        self.parameters = self._v1.parameters

    def list_model_profiles(self) -> List[Dict[str, Any]]:
        """List all 12 model profiles with implemented status in DCF v2."""
        profiles = deepcopy(self._v1.list_model_profiles())
        for item in profiles:
            if item.get("model_profile") in ALL_12_MODEL_PROFILES:
                item["implementation_status"] = "implemented"
        return profiles

    def run_request(
        self,
        request: DcfV2Request | Dict[str, Any],
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        extra_overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Execute a structured DcfV2Request."""
        req = request if isinstance(request, DcfV2Request) else DcfV2Request.model_validate(request)
        overrides: Dict[str, Any] = dict(extra_overrides or {})
        for key in (
            "valuation_date",
            "model_profile",
            "model_strategy",
            "scenario_set",
            "discount_rate",
            "cost_of_equity",
            "risk_free_rate",
            "beta",
            "equity_risk_premium",
            "cost_of_debt",
            "debt_weight",
            "include_forecast_rows",
            "include_sensitivity",
            "include_lineage",
            "include_model_comparison",
            "include_workbook",
            "workbook_style",
            "research_mode",
            "force_model",
        ):
            val = getattr(req, key)
            if val is not None:
                overrides[key] = val
        overrides["assumptions"] = req.assumptions.model_dump(exclude_none=False)
        overrides["terminal_value"] = req.terminal_value.model_dump(exclude_none=False)
        overrides["reverse_dcf"] = req.reverse_dcf.model_dump(exclude_none=False)
        overrides["monte_carlo"] = req.monte_carlo.model_dump(exclude_none=False)
        overrides["sector_overrides"] = req.sector_overrides.model_dump(exclude_none=False)
        overrides["terminal_growth"] = req.assumptions.terminal_growth
        overrides["projection_years"] = req.assumptions.explicit_years + req.assumptions.fade_years
        if req.assumptions.tax_rate is not None:
            overrides["tax_rate"] = req.assumptions.tax_rate
        if req.assumptions.initial_growth_rate is not None:
            overrides["growth_rate"] = req.assumptions.initial_growth_rate
        return self.run(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            overrides=overrides,
        )

    def run(
        self,
        *,
        instrument: Dict[str, Any],
        financial_bundle: Dict[str, Any],
        latest_close: Optional[float],
        overrides: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Run Institutional DCF v2 valuation for any of the 12 model profiles."""
        ov = deepcopy(overrides or {})
        ms_cfg = MultiStageAssumptions.model_validate(ov.get("assumptions") or {})
        if "terminal_growth" in ov and "assumptions" not in ov:
            ms_cfg = ms_cfg.model_copy(update={"terminal_growth": float(ov["terminal_growth"])})
        if "projection_years" in ov and "assumptions" not in ov:
            ms_cfg = ms_cfg.model_copy(update={"explicit_years": int(ov["projection_years"]), "fade_years": 0})
        if "growth_rate" in ov and ms_cfg.initial_growth_rate is None:
            ms_cfg = ms_cfg.model_copy(update={"initial_growth_rate": float(ov["growth_rate"])})
        tv_cfg = TerminalValueConfig.model_validate(ov.get("terminal_value") or {})
        rev_cfg = ReverseDcfConfig.model_validate(ov.get("reverse_dcf") or {})
        if ov.get("include_reverse_dcf") is True:
            rev_cfg = rev_cfg.model_copy(update={"enabled": True})
        mc_cfg = MonteCarloConfig.model_validate(ov.get("monte_carlo") or {})
        if ov.get("include_monte_carlo") is True:
            mc_cfg = mc_cfg.model_copy(update={"enabled": True})
        sec_cfg = SectorOverrides.model_validate(ov.get("sector_overrides") or {})

        valuation_date = str(ov.get("valuation_date") or self._v1._today_iso())
        research_mode = bool(ov.get("research_mode", False))

        bundle = self._v1.build_input_bundle(
            instrument=instrument,
            financial_bundle=financial_bundle,
            latest_close=latest_close,
            valuation_date=valuation_date,
            overrides=ov,
            research_mode=research_mode,
        )
        model_strategy = str(ov.get("model_strategy") or self.parameters.get("default_model_strategy") or "auto")
        selector = self._v1.select_model(
            instrument=instrument,
            input_bundle=bundle,
            overrides=ov,
            model_strategy=model_strategy,
            include_comparison=bool(ov.get("include_model_comparison") or model_strategy == "compare"),
        )
        model_profile = str(ov.get("model_profile") or selector["recommended_model"])

        pit_blockers = [b for b in bundle.blockers if b in UNBYPASSABLE_PIT_BLOCKERS]
        if pit_blockers:
            return self._v1._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=ov,
                selector=selector,
                status="unavailable",
                missing_reason=pit_blockers[0],
                research_mode=research_mode,
                extra_blockers=pit_blockers,
            )

        hard_constraint = self._v1._hard_model_constraint(instrument, bundle)
        if hard_constraint is not None and model_profile != hard_constraint and not bool(ov.get("force_model")):
            return self._v1._unavailable_result(
                instrument=instrument,
                bundle=bundle,
                overrides=ov,
                selector=selector,
                status="unavailable",
                missing_reason="financial_model_constraint_violation",
                research_mode=research_mode,
                extra_blockers=["financial_model_constraint_violation"],
            )

        if bundle.blockers and not research_mode:
            # Allow explicit domain overrides for sector profiles that might not fail on financial_fact_after_valuation_date
            critical = [b for b in bundle.blockers if b != "loss_making" and b != "high_r_and_d" and b != "early_growth" and b != "holding_company_structure" and b != "strong_cyclicality"]
            if critical:
                return self._v1._unavailable_result(
                    instrument=instrument,
                    bundle=bundle,
                    overrides=ov,
                    selector=selector,
                    status="unavailable",
                    missing_reason=critical[0],
                    research_mode=research_mode,
                )

        wacc_payload = self._v1._build_wacc(bundle, ov)
        wacc = float(wacc_payload["wacc"])
        tax_rate = float(ms_cfg.tax_rate if ms_cfg.tax_rate is not None else wacc_payload["tax_rate"])
        net_debt_bridge = self._v1._net_debt_bridge(bundle.financial_facts)
        shares = _spf(bundle.financial_facts.get("shares_outstanding"))
        warnings = list(bundle.warnings) + list(wacc_payload.get("warnings") or [])
        _equity_discounted_profiles = {
            "bank_residual_income.v1",
            "broker_excess_capital.v1",
            "nonfinancial_fcfe.v1",
            "utility_fcfe_or_ddm.v1",
            "reit_ffo_affo_ddm.v1",
            "insurance_embedded_value_or_ddm.v1",
        }
        capm_ke = float(wacc_payload["cost_of_equity"])
        wacc_payload["cost_of_equity_capm"] = capm_ke
        if ov.get("cost_of_equity") is not None:
            ke = float(ov["cost_of_equity"])
            wacc_payload["cost_of_equity"] = ke
            wacc_payload["cost_of_equity_override"] = ke
            if ov.get("discount_rate") is None:
                eq_w = float(wacc_payload.get("equity_weight", 0.8))
                kd_after = float(wacc_payload.get("cost_of_debt", 0.045)) * (
                    1.0 - float(wacc_payload.get("tax_rate", 0.25))
                )
                wacc = eq_w * ke + (1.0 - eq_w) * kd_after
                wacc_payload["wacc"] = wacc
        elif model_profile in _equity_discounted_profiles and ov.get("discount_rate") is not None:
            ke = float(ov["discount_rate"])
            wacc_payload["cost_of_equity"] = ke
            wacc_payload["cost_of_equity_override"] = ke
            warnings.append("discount_rate_applied_as_cost_of_equity")
        else:
            ke = capm_ke

        if model_profile in {
            "nonfinancial_fcff.v1",
            "asset_light_fcff.v1",
            "high_growth_staged_fcff.v1",
            "cyclical_fcff_midcycle.v1",
        }:
            return self._run_fcff_family(
                model_profile=model_profile,
                instrument=instrument,
                bundle=bundle,
                ov=ov,
                selector=selector,
                ms_cfg=ms_cfg,
                tv_cfg=tv_cfg,
                rev_cfg=rev_cfg,
                mc_cfg=mc_cfg,
                sec_cfg=sec_cfg,
                wacc_payload=wacc_payload,
                wacc=wacc,
                tax_rate=tax_rate,
                net_debt_bridge=net_debt_bridge,
                shares=shares,
                warnings=warnings,
                research_mode=research_mode,
            )

        if model_profile == "nonfinancial_fcfe.v1":
            return self._run_fcfe(
                instrument, bundle, ov, selector, ms_cfg, rev_cfg, mc_cfg, wacc_payload, ke, shares, warnings, research_mode
            )
        if model_profile in {"utility_fcfe_or_ddm.v1", "reit_ffo_affo_ddm.v1"}:
            return self._run_distribution(
                model_profile, instrument, bundle, ov, selector, ms_cfg, rev_cfg, mc_cfg, wacc_payload, ke, shares, warnings, research_mode
            )
        if model_profile in {"bank_residual_income.v1", "broker_excess_capital.v1"}:
            return self._run_bank_or_broker(
                model_profile, instrument, bundle, ov, selector, ms_cfg, rev_cfg, mc_cfg, sec_cfg, wacc_payload, ke, shares, warnings, research_mode
            )
        if model_profile == "insurance_embedded_value_or_ddm.v1":
            return self._run_insurance(
                instrument, bundle, ov, selector, ms_cfg, sec_cfg, wacc_payload, ke, shares, warnings, research_mode
            )
        if model_profile == "real_estate_nav_dcf.v1":
            return self._run_real_estate(
                instrument, bundle, ov, selector, sec_cfg, wacc_payload, net_debt_bridge, shares, warnings, research_mode
            )
        if model_profile == "holdco_sotp.v1":
            return self._run_holdco(
                instrument, bundle, ov, selector, sec_cfg, wacc_payload, wacc, net_debt_bridge, shares, warnings, research_mode
            )

        return self._v1._unavailable_result(
            instrument=instrument,
            bundle=bundle,
            overrides=ov,
            selector=selector,
            status="unavailable",
            missing_reason="model_profile_not_implemented",
            research_mode=research_mode,
        )

    def _run_fcff_family(
        self,
        *,
        model_profile: str,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        ov: Dict[str, Any],
        selector: Dict[str, Any],
        ms_cfg: MultiStageAssumptions,
        tv_cfg: TerminalValueConfig,
        rev_cfg: ReverseDcfConfig,
        mc_cfg: MonteCarloConfig,
        sec_cfg: SectorOverrides,
        wacc_payload: Dict[str, Any],
        wacc: float,
        tax_rate: float,
        net_debt_bridge: Dict[str, Any],
        shares: Optional[float],
        warnings: List[str],
        research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        if wacc <= ms_cfg.terminal_growth:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="invalid_parameters", missing_reason="wacc_must_exceed_terminal_growth",
                research_mode=research_mode,
            )

        revenue = _sf(facts.get("revenue") or ov.get("revenue"))
        operating_profit = _sf(facts.get("operating_profit") or ov.get("operating_profit"))
        capex = _sf(facts.get("capital_expenditure") or ov.get("capital_expenditure"))

        blockers: List[str] = []
        if revenue is None or revenue <= 0:
            blockers.append("revenue_required")
        if model_profile != "high_growth_staged_fcff.v1" and operating_profit is None:
            blockers.append("operating_profit_required")
        if model_profile in {"nonfinancial_fcff.v1", "cyclical_fcff_midcycle.v1"} and capex is None:
            blockers.append("capital_expenditure_required")
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason=blockers[0],
                research_mode=research_mode, extra_blockers=blockers,
            )

        revenue = float(revenue or 0.0)
        operating_profit = float(operating_profit or 0.0)
        capex = abs(float(capex or 0.0))
        da = abs(float(_sf(facts.get("depreciation_and_amortization") or ov.get("depreciation_and_amortization")) or 0.0))
        nwc_change = float(_sf(facts.get("change_in_working_capital") or ov.get("change_in_working_capital")) or 0.0)

        rev_growth_obs = _sf(facts.get("revenue_growth"))
        if ms_cfg.initial_growth_rate is not None:
            init_growth = float(ms_cfg.initial_growth_rate)
        elif rev_growth_obs is not None:
            init_growth = max(-0.10, min(0.25, rev_growth_obs))
        elif operating_profit < 0:
            init_growth = 0.05
        elif model_profile == "high_growth_staged_fcff.v1":
            init_growth = 0.15
        else:
            init_growth = 0.08
        raw_margin = operating_profit / revenue if revenue > 0 else 0.0
        sector_diagnostics: Dict[str, Any] = {}
        extra_da = 0.0
        extra_capex = 0.0
        fade_shape = ms_cfg.fade_shape

        if model_profile == "asset_light_fcff.v1":
            current_rd = float(
                sec_cfg.research_and_development
                if sec_cfg.research_and_development is not None
                else (_sf(facts.get("research_and_development")) or 0.0)
            )
            sbc = float(
                sec_cfg.sbc_expense
                if sec_cfg.sbc_expense is not None
                else (_sf(facts.get("sbc_expense")) or 0.0)
            )
            rd_info = compute_rd_capitalization(
                current_rd=current_rd,
                rd_amortization_years=sec_cfg.rd_amortization_years,
                rd_history=sec_cfg.rd_history,
                historical_growth=init_growth,
            )
            adjusted_ebit = operating_profit + rd_info["ebit_rd_adjustment"] - sbc
            raw_margin = adjusted_ebit / revenue if revenue > 0 else raw_margin
            extra_da = rd_info["rd_amortization"]
            extra_capex = rd_info["current_rd"]
            sector_diagnostics["asset_light_adjustments"] = {
                **rd_info,
                "sbc_expense": sbc,
                "reported_ebit": operating_profit,
                "adjusted_ebit": adjusted_ebit,
                "adjusted_operating_margin": raw_margin,
                "adjusted_nopat": adjusted_ebit * (1.0 - tax_rate),
            }
            if current_rd == 0.0:
                warnings.append("asset_light_rd_missing_or_zero")
            if sbc == 0.0:
                warnings.append("asset_light_sbc_missing_or_zero")

        init_margin = float(ms_cfg.initial_operating_margin if ms_cfg.initial_operating_margin is not None else raw_margin)
        extra_anomaly_flags: List[str] = []
        if init_margin < 0:
            extra_anomaly_flags.append("negative_operating_margin_base")
        if model_profile == "high_growth_staged_fcff.v1":
            fade_shape = "s_curve"
            if ms_cfg.target_operating_margin is not None:
                target_margin = float(ms_cfg.target_operating_margin)
            elif init_margin < -0.15:
                target_margin = min(0.05, init_margin + 0.15)
                warnings.append("unverified_margin_turnaround_assumed")
            else:
                target_margin = max(init_margin, 0.12)
            if init_margin < 0:
                warnings.append("high_growth_negative_starting_margin_converging")
        elif model_profile == "cyclical_fcff_midcycle.v1":
            midcycle_m = (
                sec_cfg.midcycle_operating_margin
                if sec_cfg.midcycle_operating_margin is not None
                else (_sf(facts.get("midcycle_operating_margin") or ov.get("midcycle_operating_margin")))
            )
            pass_through = float(sec_cfg.commodity_margin_pass_through)
            reversion_strength = float(sec_cfg.cycle_reversion_strength)
            cyc_ctx = ov.get("commodity_cycle_context") if isinstance(ov.get("commodity_cycle_context"), dict) else None
            is_ambiguous_dual_leg = bool(cyc_ctx and cyc_ctx.get("status") == "ambiguous_dual_leg_exposure")
            base_margin_for_shock: float
            if ms_cfg.target_operating_margin is not None:
                base_margin_for_shock = float(ms_cfg.target_operating_margin)
            elif midcycle_m is not None:
                base_margin_for_shock = float(midcycle_m)
            elif is_ambiguous_dual_leg:
                base_margin_for_shock = init_margin
                warnings.append("cyclical_commodity_dual_leg_ambiguous")
            elif cyc_ctx and _sf(cyc_ctx.get("price_percentile")) is not None:
                pct = float(cyc_ctx["price_percentile"])
                dir_sign = -1.0 if str(cyc_ctx.get("direction") or "positive") == "negative" else 1.0
                cycle_margin_adj = max(-0.10, min(0.10, -dir_sign * (pct - 0.50) * reversion_strength))
                base_margin_for_shock = max(0.02, min(0.60, init_margin + cycle_margin_adj)) if init_margin >= 0 else init_margin + cycle_margin_adj
            else:
                base_margin_for_shock = init_margin
            price_shock = _sf(sec_cfg.commodity_price_change_pct if sec_cfg.commodity_price_change_pct is not None else ov.get("commodity_price_change_pct")) or 0.0
            dir_sign = (-1.0 if (cyc_ctx and str(cyc_ctx.get("direction") or "positive") == "negative") else 1.0)
            target_margin = (
                base_margin_for_shock
                if (is_ambiguous_dual_leg and sec_cfg.commodity_price_change_pct is None)
                else max(-0.50, min(0.85, base_margin_for_shock + dir_sign * pass_through * price_shock))
            )
            cyc_diag: Dict[str, Any] = {
                "current_operating_margin": init_margin,
                "target_midcycle_margin": target_margin,
                "base_midcycle_margin": base_margin_for_shock,
                "commodity_price_change_pct": price_shock,
                "commodity_margin_pass_through": pass_through,
                "cycle_reversion_strength": reversion_strength,
            }
            if cyc_ctx:
                cyc_diag.update(
                    {
                        k: cyc_ctx.get(k)
                        for k in (
                            "status", "series_id", "commodity_id", "exposure_role", "direction",
                            "conflicting_roles", "review_status", "governance_tier", "evidence_id",
                            "data_available_date", "latest_observation_date",
                            "latest_price", "median_price", "price_percentile", "cycle_state",
                        )
                        if cyc_ctx.get(k) is not None
                    }
                )
                if not is_ambiguous_dual_leg and cyc_ctx.get("review_status") != "approved":
                    warnings.append("cyclical_commodity_mapping_derived_unapproved")
            sector_diagnostics["cyclical_normalization"] = cyc_diag
            sector_diagnostics["cyclical_model_diagnostics"] = cyc_diag
        else:
            target_margin = float(
                ms_cfg.target_operating_margin
                if ms_cfg.target_operating_margin is not None
                else init_margin
            )

        da_sales = float(ms_cfg.depreciation_to_sales if ms_cfg.depreciation_to_sales is not None else ((da + extra_da) / revenue if revenue > 0 else 0.03))
        capex_sales = float(ms_cfg.capex_to_sales if ms_cfg.capex_to_sales is not None else ((capex + extra_capex) / revenue if revenue > 0 else 0.05))
        nwc_sales = float(ms_cfg.working_capital_to_sales if ms_cfg.working_capital_to_sales is not None else (nwc_change / revenue if revenue > 0 else 0.0))

        def _eval_fcff(
            g_init: float,
            m_target: float,
            disc_wacc: float,
            g_term: float,
            tv_c: TerminalValueConfig,
            scen_name: str = "base",
        ) -> Dict[str, Any]:
            return project_multistage_fcff(
                scenario=scen_name,
                starting_revenue=revenue,
                initial_growth=g_init,
                terminal_growth=g_term,
                initial_operating_margin=init_margin,
                target_operating_margin=m_target,
                tax_rate=tax_rate,
                depreciation_to_sales=da_sales,
                capex_to_sales=capex_sales,
                working_capital_to_sales=nwc_sales,
                wacc=disc_wacc,
                explicit_years=ms_cfg.explicit_years,
                fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention,
                fade_shape=fade_shape,
                tv_config=tv_c,
                net_debt_bridge=net_debt_bridge,
                shares_outstanding=shares,
                latest_close=bundle.latest_close,
                explicit_growth_rates=ms_cfg.explicit_growth_rates if scen_name == "base" else None,
                explicit_operating_margins=ms_cfg.explicit_operating_margins if scen_name == "base" else None,
                terminal_roic_override=ms_cfg.implied_terminal_roic,
                target_reinvestment_rate=ms_cfg.target_reinvestment_rate,
            )

        scenario_set = str(ov.get("scenario_set") or "standard")
        specs = [("bear", init_growth - 0.04, target_margin - 0.02), ("base", init_growth, target_margin), ("bull", init_growth + 0.04, target_margin + 0.02)]
        if scenario_set == "downside_only":
            specs = [s for s in specs if s[0] != "bull"]
        scenarios = [_eval_fcff(g, m, wacc, ms_cfg.terminal_growth, tv_cfg, name) for name, g, m in specs]
        base = next(s for s in scenarios if s["scenario"] == "base")
        warnings.extend(base["terminal_value_detail"].get("warnings") or [])
        warnings.extend(base["roic_consistency"].get("warnings") or [])

        if model_profile == "cyclical_fcff_midcycle.v1" and "cyclical_model_diagnostics" in sector_diagnostics:
            cyc_diag = sector_diagnostics["cyclical_model_diagnostics"]
            if cyc_diag.get("status") != "ambiguous_dual_leg_exposure":
                latest_px_c = _sf(cyc_diag.get("latest_price"))
                dir_s = -1.0 if str(cyc_diag.get("direction") or "positive") == "negative" else 1.0
                base_iv_c = _sf(base.get("intrinsic_value_per_share"))
                base_m_c = float(cyc_diag.get("base_midcycle_margin") or target_margin)
                pt_c = float(cyc_diag.get("commodity_margin_pass_through") or sec_cfg.commodity_margin_pass_through)
                sens_rows: List[Dict[str, Any]] = []
                for shock in (-0.15, 0.0, 0.15):
                    shocked_m = max(-0.50, min(0.85, base_m_c + dir_s * pt_c * shock))
                    sr = _eval_fcff(init_growth, shocked_m, wacc, ms_cfg.terminal_growth, tv_cfg, scen_name=f"commodity_{int(shock * 100):+d}pct")
                    s_iv = _sf(sr.get("intrinsic_value_per_share"))
                    delta_pct = ((s_iv / base_iv_c) - 1.0) if (s_iv is not None and base_iv_c not in (None, 0.0)) else None
                    sens_rows.append(
                        {
                            "price_change_pct": shock,
                            "shocked_price": (latest_px_c * (1.0 + shock)) if latest_px_c is not None else None,
                            "target_operating_margin": shocked_m,
                            "equity_value": sr.get("equity_value"),
                            "intrinsic_value_per_share": s_iv,
                            "delta_vs_base_pct": delta_pct,
                        }
                    )
                cyc_diag["commodity_price_sensitivity"] = sens_rows

        sensitivity_wg: List[Dict[str, Any]] = []
        sensitivity_wm: List[Dict[str, Any]] = []
        if bool(ov.get("include_sensitivity", True)):
            base_rows = list(base.get("forecast_rows") or [])
            tv_disc_t = float(len(base_rows)) - (0.5 if ms_cfg.discounting_convention == "mid_year" else 0.0)
            net_debt_val = float(net_debt_bridge.get("net_debt") or 0.0)

            def _eval_fixed_schedule_wg(w: float, g: float) -> Optional[float]:
                if not base_rows or not shares or shares <= 0.0 or w <= g:
                    return None
                pv_exp = sum(
                    float(r["fcff"]) / ((1.0 + w) ** float(r["discount_period"]))
                    for r in base_rows
                )
                term_fcff = float(base_rows[-1]["fcff"])
                pv_tv = (term_fcff * (1.0 + g) / (w - g)) / ((1.0 + w) ** tv_disc_t)
                return (pv_exp + pv_tv - net_debt_val) / float(shares)

            sensitivity_wg = build_sensitivity_wacc_g(
                base_wacc=wacc,
                base_terminal_growth=ms_cfg.terminal_growth,
                evaluator=_eval_fixed_schedule_wg,
            )
            exit_base = tv_cfg.exit_ev_ebitda or tv_cfg.exit_ev_ebit
            exit_basis = "ev_ebitda" if tv_cfg.exit_ev_ebitda is not None else "ev_ebit"
            if exit_base is not None:
                sensitivity_wm = build_sensitivity_wacc_multiple(
                    base_wacc=wacc,
                    base_multiple=float(exit_base),
                    multiple_label=exit_basis,
                    evaluator=lambda w, mult: _eval_fcff(
                        init_growth,
                        target_margin,
                        w,
                        ms_cfg.terminal_growth,
                        tv_cfg.model_copy(update={"method": "exit_multiple", f"exit_{exit_basis}": mult}),
                    )["intrinsic_value_per_share"],
                )

        rev_result: Optional[Dict[str, Any]] = None
        if rev_cfg.enabled:
            target_px = rev_cfg.target_price or bundle.latest_close
            if target_px and target_px > 0:
                rev_result = solve_reverse_dcf(
                    target_price=float(target_px),
                    evaluator=lambda g: _eval_fcff(g, target_margin, wacc, ms_cfg.terminal_growth, tv_cfg)["intrinsic_value_per_share"],
                    lower_bound=rev_cfg.lower_bound if rev_cfg.lower_bound is not None else -0.30,
                    upper_bound=rev_cfg.upper_bound if rev_cfg.upper_bound is not None else 0.60,
                    base_value=init_growth,
                    driver_name="initial_growth_rate",
                    tolerance=rev_cfg.tolerance,
                    max_iterations=rev_cfg.max_iterations,
                )
            else:
                rev_result = {"enabled": True, "status": "unavailable", "converged": False, "reason": "latest_close_missing"}

        mc_result: Optional[Dict[str, Any]] = None
        if mc_cfg.enabled:
            base_d = {"growth": init_growth, "margin": target_margin, "discount_rate": wacc, "terminal_growth": ms_cfg.terminal_growth}
            stds = {"growth": mc_cfg.growth_std, "margin": mc_cfg.margin_std, "discount_rate": mc_cfg.wacc_std, "terminal_growth": mc_cfg.terminal_growth_std}
            exit_base_mc = tv_cfg.exit_ev_ebitda or tv_cfg.exit_ev_ebit
            exit_basis_mc = "ev_ebitda" if tv_cfg.exit_ev_ebitda is not None else "ev_ebit"
            use_exit_mc = (
                tv_cfg.method in {"exit_multiple", "both"}
                and exit_base_mc is not None
                and float(mc_cfg.exit_multiple_std) > 0.0
            )
            if use_exit_mc:
                base_d["exit_multiple"] = float(exit_base_mc)
                stds["exit_multiple"] = float(mc_cfg.exit_multiple_std)
            elif tv_cfg.method == "gordon_growth" and float(mc_cfg.exit_multiple_std) > 0.0 and float(mc_cfg.exit_multiple_std) != 1.0:
                warnings.append("exit_multiple_std_unused_in_gordon_mode")
            mc_result = run_monte_carlo(
                mc_config=mc_cfg,
                latest_close=bundle.latest_close,
                base_drivers=base_d,
                driver_stds=stds,
                min_spread_check=("discount_rate", "terminal_growth"),
                evaluator=lambda s: _eval_fcff(
                    s["growth"],
                    s["margin"],
                    s["discount_rate"],
                    s["terminal_growth"],
                    tv_cfg.model_copy(update={f"exit_{exit_basis_mc}": max(1.0, s["exit_multiple"])})
                    if use_exit_mc
                    else tv_cfg,
                )["intrinsic_value_per_share"],
            )

        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector, model_profile=model_profile,
            status="partial" if (research_mode and blockers) else "success",
            missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention=ms_cfg.discounting_convention,
            net_debt_bridge=net_debt_bridge, shares=shares,
            enterprise_value=base["enterprise_value"], equity_value=base["equity_value"],
            terminal_value=base["terminal_value"], terminal_value_pct=base["terminal_value_pct"],
            terminal_value_detail=base["terminal_value_detail"], roic_consistency=base["roic_consistency"],
            base_cash_flow=base["fcff"], base_cash_flow_source="multistage_fcff",
            forecast_rows=base["forecast_rows"] if bool(ov.get("include_forecast_rows", True)) else [],
            scenarios=scenarios, sensitivity=sensitivity_wg, sensitivity_exit_multiple=sensitivity_wm,
            reverse_dcf=rev_result, monte_carlo=mc_result,
            sector_diagnostics=sector_diagnostics,
            terminal_growth_used=ms_cfg.terminal_growth,
            discount_rate_used=wacc,
            extra_anomaly_flags=extra_anomaly_flags,
        )

    def _run_fcfe(
        self,
        instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        ms_cfg: MultiStageAssumptions, rev_cfg: ReverseDcfConfig, mc_cfg: MonteCarloConfig,
        wacc_payload: Dict[str, Any], ke: float, shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        ocf = _sf(facts.get("operating_cf") or ov.get("operating_cf"))
        capex = _sf(facts.get("maintenance_capex") or facts.get("capital_expenditure") or ov.get("capital_expenditure"))
        net_debt_chg = _sf(facts.get("net_debt_change") or ov.get("net_debt_change"))
        blockers = [f"{k}_required" for k, v in (("operating_cf", ocf), ("net_debt_change", net_debt_chg)) if v is None]
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason="fcfe_inputs_missing", research_mode=research_mode, extra_blockers=blockers,
            )
        if ke <= ms_cfg.terminal_growth:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="invalid_parameters", missing_reason="cost_of_equity_must_exceed_terminal_growth", research_mode=research_mode,
            )
        starting_fcfe = (ocf or 0.0) - abs(capex or 0.0) + (net_debt_chg or 0.0)
        init_g = float(ms_cfg.initial_growth_rate if ms_cfg.initial_growth_rate is not None else 0.06)
        scenarios = [
            project_multistage_fcfe(
                scenario=name, starting_fcfe=starting_fcfe, initial_growth=g, terminal_growth=ms_cfg.terminal_growth,
                cost_of_equity=ke, explicit_years=ms_cfg.explicit_years, fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention, fade_shape=ms_cfg.fade_shape,
                shares_outstanding=shares, latest_close=bundle.latest_close,
            )
            for name, g in (("bear", init_g - 0.03), ("base", init_g), ("bull", init_g + 0.03))
        ]
        base = scenarios[1]
        sens = build_sensitivity_wacc_g(
            base_wacc=ke, base_terminal_growth=ms_cfg.terminal_growth,
            evaluator=lambda k, g: project_multistage_fcfe(
                scenario="s", starting_fcfe=starting_fcfe, initial_growth=init_g, terminal_growth=g,
                cost_of_equity=k, explicit_years=ms_cfg.explicit_years, fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention, fade_shape=ms_cfg.fade_shape,
                shares_outstanding=shares, latest_close=bundle.latest_close,
            )["intrinsic_value_per_share"],
        ) if bool(ov.get("include_sensitivity", True)) else []
        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector, model_profile="nonfinancial_fcfe.v1",
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention=ms_cfg.discounting_convention, net_debt_bridge=None, shares=shares,
            enterprise_value=None, equity_value=base["equity_value"],
            terminal_value=base["terminal_value"], terminal_value_pct=base["terminal_value_pct"],
            base_cash_flow=starting_fcfe, base_cash_flow_source="multistage_fcfe",
            forecast_rows=base["forecast_rows"] if bool(ov.get("include_forecast_rows", True)) else [],
            scenarios=scenarios, sensitivity=sens,
            terminal_growth_used=ms_cfg.terminal_growth,
            discount_rate_used=ke,
        )

    def _run_distribution(
        self,
        model_profile: str, instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        ms_cfg: MultiStageAssumptions, rev_cfg: ReverseDcfConfig, mc_cfg: MonteCarloConfig,
        wacc_payload: Dict[str, Any], ke: float, shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        payout = _sf(facts.get("dividend_payout_ratio") or ov.get("dividend_payout_ratio"))
        base_metric = _sf(
            facts.get("affo") or facts.get("ffo") if model_profile == "reit_ffo_affo_ddm.v1"
            else (facts.get("operating_cf") or facts.get("net_income"))
        )
        blockers = [f"{k}_required" for k, v in (("dividend_payout_ratio", payout), ("shares_outstanding", shares)) if v is None]
        if base_metric is None:
            blockers.append("affo_or_ffo_required" if model_profile == "reit_ffo_affo_ddm.v1" else "distribution_base_required")
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason=blockers[0], research_mode=research_mode, extra_blockers=blockers,
            )
        if ke <= ms_cfg.terminal_growth:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="invalid_parameters", missing_reason="cost_of_equity_must_exceed_terminal_growth", research_mode=research_mode,
            )
        dist0 = (base_metric or 0.0) * (payout or 0.0)
        init_g = float(ms_cfg.initial_growth_rate if ms_cfg.initial_growth_rate is not None else 0.04)
        scenarios = [
            project_multistage_distribution(
                scenario=name, starting_distribution=dist0, initial_growth=g, terminal_growth=ms_cfg.terminal_growth,
                cost_of_equity=ke, explicit_years=ms_cfg.explicit_years, fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention, fade_shape=ms_cfg.fade_shape,
                shares_outstanding=shares, latest_close=bundle.latest_close,
            )
            for name, g in (("bear", init_g - 0.015), ("base", init_g), ("bull", init_g + 0.015))
        ]
        base = scenarios[1]
        sens = build_sensitivity_wacc_g(
            base_wacc=ke, base_terminal_growth=ms_cfg.terminal_growth,
            evaluator=lambda k, g: project_multistage_distribution(
                scenario="s", starting_distribution=dist0, initial_growth=init_g, terminal_growth=g,
                cost_of_equity=k, explicit_years=ms_cfg.explicit_years, fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention, fade_shape=ms_cfg.fade_shape,
                shares_outstanding=shares, latest_close=bundle.latest_close,
            )["intrinsic_value_per_share"],
        ) if bool(ov.get("include_sensitivity", True)) else []
        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector, model_profile=model_profile,
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention=ms_cfg.discounting_convention, net_debt_bridge=None, shares=shares,
            enterprise_value=None, equity_value=base["equity_value"],
            terminal_value=base["terminal_value"], terminal_value_pct=base["terminal_value_pct"],
            base_cash_flow=dist0, base_cash_flow_source="multistage_distribution",
            forecast_rows=base["forecast_rows"] if bool(ov.get("include_forecast_rows", True)) else [],
            scenarios=scenarios, sensitivity=sens,
            terminal_growth_used=ms_cfg.terminal_growth,
            discount_rate_used=ke,
        )

    def _run_bank_or_broker(
        self,
        model_profile: str, instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        ms_cfg: MultiStageAssumptions, rev_cfg: ReverseDcfConfig, mc_cfg: MonteCarloConfig, sec_cfg: SectorOverrides,
        wacc_payload: Dict[str, Any], ke: float, shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        is_broker = model_profile == "broker_excess_capital.v1"
        if is_broker and not bool(facts.get("listed_broker_dealer_scope_confirmed")):
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason="broker_scope_unconfirmed", research_mode=research_mode, extra_blockers=["broker_scope_unconfirmed"],
            )
        equity = _sf(facts.get("equity") or facts.get("equity_parent") or ov.get("equity"))
        ni = _sf(facts.get("net_income_parent") or facts.get("net_income") or ov.get("net_income"))
        net_capital = _sf(facts.get("net_capital") or ov.get("net_capital"))
        blockers = [f"{k}_required" for k, v in (("equity", equity), ("net_income", ni), ("shares_outstanding", shares)) if v is None]
        if is_broker and net_capital is None:
            blockers.append("net_capital_required")
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason=blockers[0], research_mode=research_mode, extra_blockers=blockers,
            )
        if ke <= ms_cfg.terminal_growth:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="invalid_parameters", missing_reason="cost_of_equity_must_exceed_terminal_growth", research_mode=research_mode,
            )
        equity = float(equity or 0.0)
        ni = float(ni or 0.0)
        roe = _sf(facts.get("roe") or ov.get("roe"))
        if roe is None:
            roe = ni / equity if equity > 0 else 0.0
        capm_ke = float(wacc_payload.get("cost_of_equity_capm") or ke)
        target_roe = float(sec_cfg.target_roe if sec_cfg.target_roe is not None else min(max(roe, 0.07), capm_ke + 0.02))
        payout = float(sec_cfg.dividend_payout_ratio if sec_cfg.dividend_payout_ratio is not None else (_sf(facts.get("dividend_payout_ratio")) or 0.30))
        cet1 = sec_cfg.cet1_ratio if sec_cfg.cet1_ratio is not None else _sf(facts.get("cet1_ratio"))
        car = sec_cfg.capital_adequacy_ratio if sec_cfg.capital_adequacy_ratio is not None else _sf(facts.get("capital_adequacy_ratio"))

        def _eval_ri(r0: float, k_e: float, scen_name: str = "base") -> Dict[str, Any]:
            return project_bank_ri_with_cet1(
                scenario=scen_name, starting_equity=equity, initial_roe=r0, target_roe=target_roe,
                payout_ratio=payout, cost_of_equity=k_e, terminal_growth=ms_cfg.terminal_growth,
                explicit_years=ms_cfg.explicit_years, fade_years=ms_cfg.fade_years,
                discounting_convention=ms_cfg.discounting_convention, fade_shape=ms_cfg.fade_shape,
                cet1_ratio=None if is_broker else cet1, cet1_min_ratio=sec_cfg.cet1_min_ratio,
                risk_weighted_assets=sec_cfg.risk_weighted_assets, rwa_to_equity_ratio=sec_cfg.rwa_to_equity_ratio,
                rwa_growth_rate=sec_cfg.rwa_growth_rate,
                shares_outstanding=shares, latest_close=bundle.latest_close,
            )

        scenarios = [_eval_ri(r, ke, name) for name, r in (("bear", roe - 0.02), ("base", roe), ("bull", roe + 0.02))]
        base = scenarios[1]
        if base.get("payout_constrained_years"):
            warnings.append("bank_payout_constrained_by_cet1_floor")

        excess_capital = (net_capital - equity * 0.25) if (is_broker and net_capital is not None) else None
        if excess_capital is not None:
            for s in scenarios:
                s["excess_capital"] = excess_capital
                s["equity_value"] = s["equity_value"] + excess_capital
                s["implied_pb"] = s["equity_value"] / equity if equity > 0 else None
                s["intrinsic_value_per_share"] = s["equity_value"] / shares if shares and shares > 0 else None
                s["upside_to_last_close"] = (
                    (s["intrinsic_value_per_share"] / bundle.latest_close - 1.0)
                    if s["intrinsic_value_per_share"] is not None and bundle.latest_close not in (None, 0)
                    else None
                )

        def _broker_or_bank_iv(r: float, k: float) -> Optional[float]:
            res = _eval_ri(r, k)
            if excess_capital is not None and shares and shares > 0:
                return (float(res["equity_value"]) + excess_capital) / shares
            return res["intrinsic_value_per_share"]

        sens = build_sensitivity_roe_ke(
            base_roe=roe, base_cost_of_equity=ke, terminal_growth=ms_cfg.terminal_growth,
            evaluator=_broker_or_bank_iv,
        ) if bool(ov.get("include_sensitivity", True)) else []

        rev_result = None
        if rev_cfg.enabled:
            target_px = rev_cfg.target_price or bundle.latest_close
            if target_px and target_px > 0:
                rev_result = solve_reverse_dcf(
                    target_price=float(target_px),
                    evaluator=lambda r: _broker_or_bank_iv(r, ke),
                    lower_bound=rev_cfg.lower_bound if rev_cfg.lower_bound is not None else -0.05,
                    upper_bound=rev_cfg.upper_bound if rev_cfg.upper_bound is not None else 0.40,
                    base_value=roe,
                    driver_name="initial_roe",
                    tolerance=rev_cfg.tolerance,
                    max_iterations=rev_cfg.max_iterations,
                )

        mc_result = None
        if mc_cfg.enabled:
            mc_result = run_monte_carlo(
                mc_config=mc_cfg, latest_close=bundle.latest_close,
                base_drivers={"roe": roe, "cost_of_equity": ke},
                driver_stds={"roe": mc_cfg.roe_std, "cost_of_equity": mc_cfg.wacc_std},
                evaluator=lambda s: _broker_or_bank_iv(s["roe"], max(s["cost_of_equity"], ms_cfg.terminal_growth + 0.005)),
            )

        diag = {
            "cet1_ratio": cet1,
            "cet1_min_ratio": sec_cfg.cet1_min_ratio,
            "capital_adequacy_ratio": car,
            "npl_ratio": _sf(facts.get("npl_ratio")),
            "provision_coverage_ratio": _sf(facts.get("provision_coverage_ratio")),
            "net_interest_margin": _sf(facts.get("net_interest_margin")),
            "cost_to_income_ratio": _sf(facts.get("cost_to_income_ratio")),
            "payout_constrained_years": base.get("payout_constrained_years", []),
        }
        if is_broker:
            diag["net_capital"] = net_capital
            diag["excess_capital"] = excess_capital

        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector, model_profile=model_profile,
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention=ms_cfg.discounting_convention, net_debt_bridge=None, shares=shares,
            enterprise_value=None, equity_value=base["equity_value"],
            terminal_value=base["terminal_value"], terminal_value_pct=base["terminal_value_pct"],
            base_cash_flow=base["residual_income"],
            base_cash_flow_source="broker_excess_capital" if is_broker else "bank_residual_income",
            forecast_rows=base["forecast_rows"] if bool(ov.get("include_forecast_rows", True)) else [],
            scenarios=scenarios, sensitivity=sens, reverse_dcf=rev_result, monte_carlo=mc_result,
            sector_diagnostics={"financial_model_diagnostics": diag, "implied_pb": base.get("implied_pb")},
            terminal_growth_used=ms_cfg.terminal_growth,
            discount_rate_used=ke,
        )

    def _run_insurance(
        self,
        instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        ms_cfg: MultiStageAssumptions, sec_cfg: SectorOverrides, wacc_payload: Dict[str, Any],
        ke: float, shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        ev = sec_cfg.embedded_value if sec_cfg.embedded_value is not None else _sf(facts.get("embedded_value"))
        nbv = sec_cfg.new_business_value if sec_cfg.new_business_value is not None else _sf(facts.get("new_business_value"))
        blockers = [f"{k}_required" for k, v in (("embedded_value", ev), ("new_business_value", nbv)) if v is None]
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason="insurance_core_inputs_missing", research_mode=research_mode, extra_blockers=blockers,
            )
        out = compute_insurance_appraisal_value(
            embedded_value=float(ev or 0.0), new_business_value=float(nbv or 0.0),
            vnb_multiple=sec_cfg.vnb_multiple, shares_outstanding=shares, latest_close=bundle.latest_close,
            net_income=_sf(facts.get("net_income")),
            payout_ratio=sec_cfg.dividend_payout_ratio if sec_cfg.dividend_payout_ratio is not None else _sf(facts.get("dividend_payout_ratio")),
            cost_of_equity=ke, terminal_growth=ms_cfg.terminal_growth, facts=facts,
        )
        base = out["scenarios"][1]
        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector,
            model_profile="insurance_embedded_value_or_ddm.v1",
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention="end_of_year", net_debt_bridge=None, shares=shares,
            enterprise_value=None, equity_value=base["equity_value"],
            terminal_value=base["nbv_appraisal_component"], terminal_value_pct=None,
            base_cash_flow=float(nbv or 0.0), base_cash_flow_source="insurance_appraisal_value",
            forecast_rows=[], scenarios=out["scenarios"], sensitivity=[],
            sector_diagnostics={"insurance_model_diagnostics": out["solvency_diagnostics"], "ddm_cross_check": out["ddm_cross_check"]},
        )

    def _run_real_estate(
        self,
        instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        sec_cfg: SectorOverrides, wacc_payload: Dict[str, Any], net_debt_bridge: Dict[str, Any],
        shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        inventory = sec_cfg.inventory if sec_cfg.inventory is not None else _sf(facts.get("inventory"))
        total_debt = _sf(facts.get("total_debt"))
        blockers = [f"{k}_required" for k, v in (("inventory", inventory), ("total_debt", total_debt)) if v is None]
        if blockers and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason="real_estate_core_inputs_missing", research_mode=research_mode, extra_blockers=blockers,
            )
        ip = sec_cfg.investment_property if sec_cfg.investment_property is not None else float(_sf(facts.get("investment_property")) or 0.0)
        contract_liab = sec_cfg.contract_liabilities if sec_cfg.contract_liabilities is not None else float(_sf(facts.get("contract_liabilities") or facts.get("contract_debt")) or 0.0)
        out = compute_real_estate_rnav(
            inventory=float(inventory or 0.0), investment_property=float(ip),
            cash=float(_sf(facts.get("cash_and_equivalents")) or 0.0),
            contract_liabilities=float(contract_liab), total_debt=float(total_debt or 0.0),
            lease_liabilities=float(_sf(facts.get("lease_liabilities")) or 0.0),
            minority_interest=float(_sf(facts.get("minority_interest")) or 0.0),
            inventory_haircut=sec_cfg.inventory_haircut, ip_reval_factor=sec_cfg.ip_reval_factor,
            shares_outstanding=shares, latest_close=bundle.latest_close,
        )
        base = out["scenarios"][1]
        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector,
            model_profile="real_estate_nav_dcf.v1",
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention="end_of_year", net_debt_bridge=net_debt_bridge, shares=shares,
            enterprise_value=base["gross_asset_value"], equity_value=base["equity_value"],
            terminal_value=None, terminal_value_pct=None,
            base_cash_flow=base["adjusted_inventory"], base_cash_flow_source="real_estate_rnav",
            forecast_rows=[], scenarios=out["scenarios"], sensitivity=[],
            sector_diagnostics={"real_estate_rnav_diagnostics": base},
        )

    def _run_holdco(
        self,
        instrument: Dict[str, Any], bundle: DcfInputBundle, ov: Dict[str, Any], selector: Dict[str, Any],
        sec_cfg: SectorOverrides, wacc_payload: Dict[str, Any], wacc: float,
        net_debt_bridge: Dict[str, Any], shares: Optional[float], warnings: List[str], research_mode: bool,
    ) -> Dict[str, Any]:
        facts = bundle.financial_facts
        raw_segments = (
            [s.model_dump() for s in sec_cfg.segments]
            if sec_cfg.segments
            else (facts.get("segments") if isinstance(facts.get("segments"), list) else [])
        )
        if not raw_segments and not research_mode:
            return self._v1._unavailable_result(
                instrument=instrument, bundle=bundle, overrides=ov, selector=selector,
                status="unavailable", missing_reason="holdco_segments_missing",
                research_mode=research_mode, extra_blockers=["segments_required"],
            )
        overhead_pv = sec_cfg.corporate_overhead_pv
        if overhead_pv is None:
            if sec_cfg.corporate_overhead_annual is not None and wacc > 0:
                overhead_pv = float(sec_cfg.corporate_overhead_annual) / wacc
            else:
                overhead_pv = 0.0
        out = compute_holdco_sotp(
            segments=raw_segments,
            cash=float(_sf(facts.get("cash_and_equivalents")) or 0.0),
            total_debt=float(_sf(facts.get("total_debt")) or 0.0),
            minority_interest=float(_sf(facts.get("minority_interest")) or 0.0),
            corporate_overhead_pv=float(overhead_pv),
            holding_company_discount=sec_cfg.holding_company_discount,
            shares_outstanding=shares, latest_close=bundle.latest_close,
        )
        base = out["scenarios"][1]
        blockers = [] if raw_segments else ["segments_required"]
        return self._assemble_result(
            instrument=instrument, bundle=bundle, ov=ov, selector=selector,
            model_profile="holdco_sotp.v1",
            status="partial" if blockers else "success", missing_reason=blockers[0] if blockers else None,
            blockers=blockers, warnings=warnings, wacc_payload=wacc_payload,
            discounting_convention="end_of_year", net_debt_bridge=net_debt_bridge, shares=shares,
            enterprise_value=out["gross_sotp_value"], equity_value=base["equity_value"],
            terminal_value=None, terminal_value_pct=None,
            base_cash_flow=out["pre_discount_nav"], base_cash_flow_source="holdco_sotp",
            forecast_rows=[], scenarios=out["scenarios"], sensitivity=[],
            sector_diagnostics={"holdco_sotp_diagnostics": {"segments": out["segment_details"], "gross_sotp_value": out["gross_sotp_value"], "pre_discount_nav": out["pre_discount_nav"]}},
        )

    def _assemble_result(
        self,
        *,
        instrument: Dict[str, Any],
        bundle: DcfInputBundle,
        ov: Dict[str, Any],
        selector: Dict[str, Any],
        model_profile: str,
        status: str,
        missing_reason: Optional[str],
        blockers: List[str],
        warnings: List[str],
        wacc_payload: Dict[str, Any],
        discounting_convention: str,
        net_debt_bridge: Optional[Dict[str, Any]],
        shares: Optional[float],
        enterprise_value: Optional[float],
        equity_value: Optional[float],
        terminal_value: Optional[float],
        terminal_value_pct: Optional[float],
        base_cash_flow: Optional[float],
        base_cash_flow_source: str,
        forecast_rows: List[Dict[str, Any]],
        scenarios: List[Dict[str, Any]],
        sensitivity: List[Dict[str, Any]],
        sensitivity_exit_multiple: Optional[List[Dict[str, Any]]] = None,
        terminal_value_detail: Optional[Dict[str, Any]] = None,
        roic_consistency: Optional[Dict[str, Any]] = None,
        reverse_dcf: Optional[Dict[str, Any]] = None,
        monte_carlo: Optional[Dict[str, Any]] = None,
        sector_diagnostics: Optional[Dict[str, Any]] = None,
        terminal_growth_used: Optional[float] = None,
        discount_rate_used: Optional[float] = None,
        extra_anomaly_flags: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        anomaly_flags: List[str] = list(extra_anomaly_flags or [])
        base_scen = next(
            (s for s in scenarios if isinstance(s, dict) and s.get("scenario") == "base"),
            scenarios[0] if scenarios else {},
        )
        eff_disc = (
            float(discount_rate_used)
            if discount_rate_used is not None
            else _sf(wacc_payload.get("wacc"))
        )
        eff_tg = (
            float(terminal_growth_used)
            if terminal_growth_used is not None
            else _sf(base_scen.get("terminal_growth"))
        )
        if eff_disc is not None and eff_tg is not None and (eff_disc - eff_tg) < 0.015:
            anomaly_flags.append("narrow_wacc_terminal_growth_spread")
        if terminal_value_pct is not None and (terminal_value_pct > 0.95 or terminal_value_pct < 0.0):
            anomaly_flags.append("extreme_terminal_value_share")
        if enterprise_value is not None and enterprise_value <= 0:
            anomaly_flags.append("negative_enterprise_value")
        base_iv = _sf(base_scen.get("intrinsic_value_per_share"))
        if bundle.latest_close is not None and bundle.latest_close > 0 and base_iv is not None:
            if base_iv > 10.0 * bundle.latest_close or base_iv < 0.0:
                anomaly_flags.append("extreme_price_divergence")
        anomaly_flags = list(dict.fromkeys(anomaly_flags))
        is_critical_anomaly = (
            ("narrow_wacc_terminal_growth_spread" in anomaly_flags and "extreme_terminal_value_share" in anomaly_flags)
            or ("extreme_price_divergence" in anomaly_flags)
            or ("negative_enterprise_value" in anomaly_flags)
        )
        dedup_warnings = list(dict.fromkeys([*warnings, *anomaly_flags]))
        readiness = self._v1._readiness_payload(blockers, dedup_warnings, selector)
        if is_critical_anomaly:
            valuation_confidence = "anomalous"
            readiness["level"] = "anomalous"
            readiness["ready"] = False
            readiness["ready_for_production"] = False
        elif status != "success" or blockers:
            valuation_confidence = "low"
            readiness["ready"] = False
            readiness["ready_for_production"] = False
        elif (
            "negative_operating_margin_base" in anomaly_flags
            or "unverified_margin_turnaround_assumed" in dedup_warnings
            or "narrow_wacc_terminal_growth_spread" in anomaly_flags
            or "extreme_terminal_value_share" in anomaly_flags
        ):
            valuation_confidence = "low"
            readiness["ready"] = True
        elif dedup_warnings:
            valuation_confidence = "medium"
            readiness["ready"] = True
        else:
            valuation_confidence = "high"
            readiness["ready"] = True
        rf_entry = bundle.assumptions.get("risk_free_rate") if isinstance(bundle.assumptions.get("risk_free_rate"), dict) else {}
        result: Dict[str, Any] = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "calc_method": self.calc_method,
            "calc_version": self.calc_version,
            "parameter_hash": self._v1._build_parameter_hash(ov),
            "input_hash": bundle.input_hash,
            "status": status,
            "valuation_confidence": valuation_confidence,
            "anomaly_flags": anomaly_flags,
            "missing_reason": missing_reason,
            "model_profile": model_profile,
            "model_strategy": selector.get("model_strategy"),
            "recommended_model": selector.get("recommended_model"),
            "selection_confidence": selector.get("selection_confidence"),
            "selection_policy": selector.get("selection_policy"),
            "score_gap": selector.get("score_gap"),
            "model_suitability_candidates": selector.get("candidates", []),
            "discounting_convention": discounting_convention,
            "readiness": readiness,
            "assumptions": {
                "wacc": wacc_payload,
                **(
                    {
                        "cyclical_transmission": {
                            "commodity_margin_pass_through": sector_diagnostics["cyclical_model_diagnostics"].get("commodity_margin_pass_through"),
                            "cycle_reversion_strength": sector_diagnostics["cyclical_model_diagnostics"].get("cycle_reversion_strength"),
                        }
                    }
                    if isinstance(sector_diagnostics, dict) and "cyclical_model_diagnostics" in sector_diagnostics
                    else {}
                ),
                **bundle.assumptions,
            },
            "valuation_date": bundle.valuation_date,
            "data_available_cutoff": bundle.data_available_cutoff,
            "base_cash_flow": base_cash_flow,
            "base_cash_flow_source": base_cash_flow_source,
            "shares_outstanding": shares,
            "latest_close": bundle.latest_close,
            "risk_free_rate": wacc_payload.get("risk_free_rate"),
            "risk_free_rate_source": rf_entry.get("source"),
            "beta": bundle.beta_context.get("beta"),
            "beta_source": bundle.beta_context.get("beta_source"),
            "beta_benchmark": bundle.beta_context.get("beta_benchmark"),
            "enterprise_value": enterprise_value,
            "equity_value": equity_value,
            "terminal_value": terminal_value,
            "terminal_value_pct": terminal_value_pct,
            "terminal_value_detail": terminal_value_detail,
            "roic_consistency": roic_consistency,
            "reverse_dcf": reverse_dcf,
            "monte_carlo": monte_carlo,
            "net_debt_adjustment": net_debt_bridge,
            "forecast_rows": forecast_rows,
            "scenarios": scenarios,
            "sensitivity": sensitivity,
            "sensitivity_exit_multiple": sensitivity_exit_multiple or [],
            "diagnostics": {"blockers": blockers, "warnings": dedup_warnings, "anomaly_flags": anomaly_flags},
            "warnings": dedup_warnings,
            "lineage": bundle.lineage if bool(ov.get("include_lineage", True)) else None,
            "workbook": None,
        }
        if sector_diagnostics:
            result.update(sector_diagnostics)
        result["workbook"] = self._v1._workbook_metadata(ov, result)
        return result


__all__ = ["InstitutionalDcfV2Engine"]
