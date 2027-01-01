"""Domain valuation implementations for all 12 Institutional DCF v2 model profiles."""

from __future__ import annotations

import math
from typing import Any, Callable, Dict, List, Optional, Tuple

from .contracts import (
    HoldcoSegmentInput,
    MonteCarloConfig,
    MultiStageAssumptions,
    ReverseDcfConfig,
    SectorOverrides,
    TerminalValueConfig,
)
from .projection_engine import (
    discount_period,
    fade_weight,
    project_multistage_fcff,
)


ALL_12_MODEL_PROFILES: Tuple[str, ...] = (
    "nonfinancial_fcff.v1",
    "nonfinancial_fcfe.v1",
    "asset_light_fcff.v1",
    "high_growth_staged_fcff.v1",
    "bank_residual_income.v1",
    "broker_excess_capital.v1",
    "insurance_embedded_value_or_ddm.v1",
    "real_estate_nav_dcf.v1",
    "cyclical_fcff_midcycle.v1",
    "utility_fcfe_or_ddm.v1",
    "reit_ffo_affo_ddm.v1",
    "holdco_sotp.v1",
)


def _sf(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _spf(value: Any) -> Optional[float]:
    parsed = _sf(value)
    return parsed if parsed is not None and parsed > 0 else None


def compute_rd_capitalization(
    *,
    current_rd: float,
    rd_amortization_years: int,
    rd_history: Optional[List[float]] = None,
    historical_growth: float = 0.05,
) -> Dict[str, Any]:
    """Capitalize and straight-line amortize R&D expenditure (Damodaran convention)."""
    n = max(1, int(rd_amortization_years))
    if rd_history:
        # Expect oldest -> newest, ending with most recent prior year or including current.
        padded = [max(0.0, float(x)) for x in rd_history[-n:]]
        while len(padded) < n:
            padded.insert(0, padded[0] / (1.0 + max(historical_growth, -0.5)))
        prior_years = padded  # length n, oldest to newest
        history_source = "explicit_rd_history"
    else:
        g = max(min(float(historical_growth), 0.50), -0.30)
        prior_years = [
            max(0.0, current_rd / ((1.0 + g) ** lag))
            for lag in range(n, 0, -1)
        ]
        history_source = "backcast_steady_growth_proxy"

    # Straight-line amortization of the n prior capitalized R&D cohorts
    rd_amortization = sum(cohort / float(n) for cohort in prior_years)
    # Unamortized R&D asset balance at t=0 including current year's R&D expenditure
    unamortized_prior = sum(
        cohort * (float(idx) / float(n))
        for idx, cohort in enumerate(prior_years)
    )
    rd_asset = unamortized_prior + max(0.0, current_rd)
    return {
        "rd_amortization_years": n,
        "current_rd": max(0.0, current_rd),
        "rd_amortization": rd_amortization,
        "rd_asset_capitalized": rd_asset,
        "ebit_rd_adjustment": max(0.0, current_rd) - rd_amortization,
        "history_source": history_source,
        "prior_rd_cohorts": prior_years,
    }


def project_multistage_fcfe(
    *,
    scenario: str,
    starting_fcfe: float,
    initial_growth: float,
    terminal_growth: float,
    cost_of_equity: float,
    explicit_years: int,
    fade_years: int,
    discounting_convention: str,
    fade_shape: str,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
) -> Dict[str, Any]:
    """Multi-stage FCFE projection with growth fade and mid-year/end-of-year discounting."""
    total_years = explicit_years + fade_years
    fcfe = float(starting_fcfe)
    pv_explicit = 0.0
    rows: List[Dict[str, Any]] = []
    for year in range(1, total_years + 1):
        if year <= explicit_years:
            stage = "explicit"
            growth = initial_growth
        else:
            stage = "fade"
            w = fade_weight(year - explicit_years, fade_years, shape=fade_shape)
            growth = initial_growth + (terminal_growth - initial_growth) * w
        fcfe *= 1.0 + growth
        disc_t = discount_period(year, discounting_convention)
        df = 1.0 / ((1.0 + cost_of_equity) ** disc_t)
        pv = fcfe * df
        pv_explicit += pv
        rows.append(
            {
                "year": year,
                "stage": stage,
                "fcfe_growth": growth,
                "fcfe": fcfe,
                "discount_period": disc_t,
                "discount_factor": df,
                "discounted_fcfe": pv,
            }
        )
    tv_undisc = fcfe * (1.0 + terminal_growth) / (cost_of_equity - terminal_growth)
    tv_exp = discount_period(total_years, discounting_convention) if discounting_convention == "mid_year" else float(total_years)
    tv_pv = tv_undisc / ((1.0 + cost_of_equity) ** tv_exp)
    equity_value = pv_explicit + tv_pv
    iv = equity_value / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
    upside = (iv / latest_close - 1.0) if iv is not None and latest_close not in (None, 0) else None
    return {
        "scenario": scenario,
        "growth_rate": initial_growth,
        "terminal_growth": terminal_growth,
        "discount_rate": cost_of_equity,
        "discounting_convention": discounting_convention,
        "enterprise_value": None,
        "equity_value": equity_value,
        "terminal_value": tv_pv,
        "terminal_value_pct": tv_pv / equity_value if abs(equity_value) > 1e-9 else None,
        "fcfe": fcfe,
        "intrinsic_value_per_share": iv,
        "upside_to_last_close": upside,
        "forecast_rows": rows,
        "projected_cash_flows": [
            {"year": r["year"], "stage": r["stage"], "cash_flow": r["fcfe"], "discounted_cash_flow": r["discounted_fcfe"]}
            for r in rows
        ],
    }


def project_multistage_distribution(
    *,
    scenario: str,
    starting_distribution: float,
    initial_growth: float,
    terminal_growth: float,
    cost_of_equity: float,
    explicit_years: int,
    fade_years: int,
    discounting_convention: str,
    fade_shape: str,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
) -> Dict[str, Any]:
    """Multi-stage DDM / FFO / AFFO distribution projection with fade."""
    base = project_multistage_fcfe(
        scenario=scenario,
        starting_fcfe=starting_distribution,
        initial_growth=initial_growth,
        terminal_growth=terminal_growth,
        cost_of_equity=cost_of_equity,
        explicit_years=explicit_years,
        fade_years=fade_years,
        discounting_convention=discounting_convention,
        fade_shape=fade_shape,
        shares_outstanding=shares_outstanding,
        latest_close=latest_close,
    )
    for row in base["forecast_rows"]:
        row["distribution_growth"] = row.pop("fcfe_growth")
        row["distribution"] = row.pop("fcfe")
        row["discounted_distribution"] = row.pop("discounted_fcfe")
    base["distribution"] = base.pop("fcfe")
    base["dividend_yield"] = (
        starting_distribution / (latest_close * shares_outstanding)
        if latest_close not in (None, 0) and shares_outstanding
        else None
    )
    return base


def project_bank_ri_with_cet1(
    *,
    scenario: str,
    starting_equity: float,
    initial_roe: float,
    target_roe: float,
    payout_ratio: float,
    cost_of_equity: float,
    terminal_growth: float,
    explicit_years: int,
    fade_years: int,
    discounting_convention: str,
    fade_shape: str,
    cet1_ratio: Optional[float],
    cet1_min_ratio: float,
    risk_weighted_assets: Optional[float],
    rwa_to_equity_ratio: Optional[float],
    rwa_growth_rate: Optional[float] = None,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
) -> Dict[str, Any]:
    """Multi-stage bank Residual Income model with ROE fade and CET1 floor payout constraint."""
    total_years = explicit_years + fade_years
    book = float(starting_equity)
    pv_ri = 0.0
    rows: List[Dict[str, Any]] = []
    payout_constrained_years: List[int] = []

    if risk_weighted_assets is not None and risk_weighted_assets > 0:
        rwa = float(risk_weighted_assets)
    elif cet1_ratio is not None and cet1_ratio > 0 and starting_equity > 0:
        rwa = starting_equity / cet1_ratio
    elif rwa_to_equity_ratio is not None and rwa_to_equity_ratio > 0:
        rwa = starting_equity * rwa_to_equity_ratio
    else:
        rwa = None

    curr_cet1_capital = (rwa * cet1_ratio) if (rwa is not None and cet1_ratio is not None) else book
    residual_income = 0.0

    for year in range(1, total_years + 1):
        if year <= explicit_years:
            stage = "explicit"
            roe = initial_roe
        else:
            stage = "fade"
            w = fade_weight(year - explicit_years, fade_years, shape=fade_shape)
            roe = initial_roe + (target_roe - initial_roe) * w

        net_income = book * roe
        effective_payout = min(max(payout_ratio, 0.0), 1.0)
        payout_capped = False
        projected_cet1: Optional[float] = None

        if rwa is not None and rwa > 0:
            eff_rwa_growth = (
                float(rwa_growth_rate)
                if rwa_growth_rate is not None
                else max(terminal_growth, 0.05)
            )
            rwa_next = rwa * (1.0 + eff_rwa_growth)
            required_cet1 = rwa_next * cet1_min_ratio
            available_capital_before_div = curr_cet1_capital + net_income
            max_distributable = max(0.0, available_capital_before_div - required_cet1)
            if net_income > 0:
                max_payout = min(1.0, max_distributable / net_income)
                if effective_payout > max_payout:
                    effective_payout = max_payout
                    payout_capped = True
                    payout_constrained_years.append(year)
            elif available_capital_before_div <= required_cet1:
                effective_payout = 0.0
                payout_capped = True
                payout_constrained_years.append(year)
            dividend = max(0.0, net_income) * effective_payout
            curr_cet1_capital = available_capital_before_div - dividend
            rwa = rwa_next
            projected_cet1 = curr_cet1_capital / rwa if rwa > 0 else None
        else:
            dividend = max(0.0, net_income) * effective_payout

        equity_charge = book * cost_of_equity
        residual_income = net_income - equity_charge
        disc_t = discount_period(year, discounting_convention)
        df = 1.0 / ((1.0 + cost_of_equity) ** disc_t)
        pv = residual_income * df
        pv_ri += pv
        ending_book = book + net_income - dividend

        rows.append(
            {
                "year": year,
                "stage": stage,
                "beginning_book_equity": book,
                "roe": roe,
                "net_income": net_income,
                "payout_ratio": effective_payout,
                "payout_capped_by_cet1": payout_capped,
                "projected_cet1_ratio": projected_cet1,
                "dividend": dividend,
                "cost_of_equity": cost_of_equity,
                "equity_charge": equity_charge,
                "residual_income": residual_income,
                "discount_period": disc_t,
                "discount_factor": df,
                "discounted_residual_income": pv,
                "ending_book_equity": ending_book,
            }
        )
        book = ending_book

    tv_ri = residual_income * (1.0 + terminal_growth)
    tv_undisc = tv_ri / (cost_of_equity - terminal_growth)
    tv_exp = discount_period(total_years, discounting_convention) if discounting_convention == "mid_year" else float(total_years)
    tv_pv = tv_undisc / ((1.0 + cost_of_equity) ** tv_exp)
    equity_value = starting_equity + pv_ri + tv_pv
    iv = equity_value / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
    upside = (iv / latest_close - 1.0) if iv is not None and latest_close not in (None, 0) else None
    implied_pb = equity_value / starting_equity if starting_equity > 0 else None
    return {
        "scenario": scenario,
        "roe": initial_roe,
        "target_roe": target_roe,
        "discount_rate": cost_of_equity,
        "terminal_growth": terminal_growth,
        "enterprise_value": None,
        "equity_value": equity_value,
        "terminal_value": tv_pv,
        "terminal_value_pct": tv_pv / equity_value if abs(equity_value) > 1e-9 else None,
        "residual_income": residual_income,
        "implied_pb": implied_pb,
        "payout_constrained_years": payout_constrained_years,
        "intrinsic_value_per_share": iv,
        "upside_to_last_close": upside,
        "forecast_rows": rows,
        "projected_cash_flows": [
            {"year": r["year"], "stage": r["stage"], "cash_flow": r["residual_income"], "discounted_cash_flow": r["discounted_residual_income"]}
            for r in rows
        ],
    }


def compute_insurance_appraisal_value(
    *,
    embedded_value: float,
    new_business_value: float,
    vnb_multiple: float,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
    net_income: Optional[float],
    payout_ratio: Optional[float],
    cost_of_equity: float,
    terminal_growth: float,
    facts: Dict[str, Any],
) -> Dict[str, Any]:
    """Insurance Appraisal Value = Embedded Value + NBV * VNB multiple (+ DDM cross-check)."""
    mult_specs = [
        ("bear", max(vnb_multiple - 3.0, 0.5)),
        ("base", float(vnb_multiple)),
        ("bull", float(vnb_multiple) + 3.0),
    ]
    scenarios: List[Dict[str, Any]] = []
    for name, mult in mult_specs:
        nbv_component = new_business_value * mult
        eq = embedded_value + nbv_component
        iv = eq / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
        upside = (iv / latest_close - 1.0) if iv is not None and latest_close not in (None, 0) else None
        scenarios.append(
            {
                "scenario": name,
                "vnb_multiple": mult,
                "embedded_value": embedded_value,
                "new_business_value": new_business_value,
                "nbv_appraisal_component": nbv_component,
                "equity_value": eq,
                "implied_p_ev": eq / embedded_value if embedded_value > 0 else None,
                "intrinsic_value_per_share": iv,
                "upside_to_last_close": upside,
            }
        )

    ddm_cross_check: Optional[Dict[str, Any]] = None
    if (
        net_income is not None
        and net_income > 0
        and payout_ratio is not None
        and payout_ratio > 0
        and cost_of_equity > terminal_growth
    ):
        dps_total = net_income * payout_ratio
        ddm_eq = dps_total * (1.0 + terminal_growth) / (cost_of_equity - terminal_growth)
        ddm_iv = ddm_eq / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
        ddm_cross_check = {
            "equity_value": ddm_eq,
            "intrinsic_value_per_share": ddm_iv,
            "payout_ratio": payout_ratio,
            "cost_of_equity": cost_of_equity,
            "terminal_growth": terminal_growth,
        }

    solvency = {
        "comprehensive_solvency_ratio": _sf(facts.get("comprehensive_solvency_ratio") or facts.get("solvency_ratio")),
        "core_solvency_ratio": _sf(facts.get("core_solvency_ratio")),
        "nbv_margin": _sf(facts.get("nbv_margin")),
        "combined_ratio": _sf(facts.get("combined_ratio")),
    }
    return {
        "scenarios": scenarios,
        "ddm_cross_check": ddm_cross_check,
        "solvency_diagnostics": solvency,
    }


def compute_real_estate_rnav(
    *,
    inventory: float,
    investment_property: float,
    cash: float,
    contract_liabilities: float,
    total_debt: float,
    lease_liabilities: float,
    minority_interest: float,
    inventory_haircut: float,
    ip_reval_factor: float,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
) -> Dict[str, Any]:
    """Real Estate RNAV bridge across bear/base/bull inventory haircuts."""
    haircut_specs = [
        ("bear", min(inventory_haircut + 0.10, 0.90)),
        ("base", float(inventory_haircut)),
        ("bull", max(inventory_haircut - 0.10, 0.0)),
    ]
    scenarios: List[Dict[str, Any]] = []
    for name, haircut in haircut_specs:
        adj_inventory = inventory * (1.0 - haircut)
        adj_ip = investment_property * ip_reval_factor
        gross_asset_value = adj_inventory + adj_ip + cash
        liabilities_deducted = contract_liabilities + total_debt + lease_liabilities + minority_interest
        rnav = gross_asset_value - liabilities_deducted
        iv = rnav / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
        upside = (iv / latest_close - 1.0) if iv is not None and latest_close not in (None, 0) else None
        nav_discount = (1.0 - latest_close / iv) if (iv is not None and iv > 0 and latest_close is not None and latest_close > 0) else None
        scenarios.append(
            {
                "scenario": name,
                "inventory_haircut": haircut,
                "ip_reval_factor": ip_reval_factor,
                "adjusted_inventory": adj_inventory,
                "adjusted_investment_property": adj_ip,
                "cash_and_equivalents": cash,
                "gross_asset_value": gross_asset_value,
                "contract_liabilities": contract_liabilities,
                "total_debt": total_debt,
                "lease_liabilities": lease_liabilities,
                "minority_interest": minority_interest,
                "equity_value": rnav,
                "nav_discount_to_price": nav_discount,
                "intrinsic_value_per_share": iv,
                "upside_to_last_close": upside,
            }
        )
    return {"scenarios": scenarios}


def compute_holdco_sotp(
    *,
    segments: List[Dict[str, Any]],
    cash: float,
    total_debt: float,
    minority_interest: float,
    corporate_overhead_pv: float,
    holding_company_discount: float,
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
) -> Dict[str, Any]:
    """Holding company Sum-of-the-Parts valuation less corporate overhead and discount."""
    segment_details: List[Dict[str, Any]] = []
    gross_sotp = 0.0
    for seg in segments:
        name = str(seg.get("name") or "segment")
        metric_type = str(seg.get("metric_type") or "standalone_pv")
        metric_value = float(seg.get("metric_value") or 0.0)
        ownership = float(seg.get("ownership_pct", 1.0))
        multiple = seg.get("multiple")
        if metric_type == "standalone_pv":
            ev_100 = metric_value
            mult_used: Optional[float] = None
        else:
            mult_used = float(multiple if multiple is not None else 1.0)
            ev_100 = metric_value * mult_used
        attributable = ev_100 * ownership
        gross_sotp += attributable
        segment_details.append(
            {
                "name": name,
                "metric_type": metric_type,
                "metric_value": metric_value,
                "multiple": mult_used,
                "ownership_pct": ownership,
                "segment_value_100pct": ev_100,
                "attributable_value": attributable,
            }
        )

    pre_discount_nav = gross_sotp + cash - total_debt - minority_interest - corporate_overhead_pv
    disc_specs = [
        ("bear", min(holding_company_discount + 0.10, 0.70)),
        ("base", float(holding_company_discount)),
        ("bull", max(holding_company_discount - 0.10, 0.0)),
    ]
    scenarios: List[Dict[str, Any]] = []
    for name, disc in disc_specs:
        eq = pre_discount_nav * (1.0 - disc)
        iv = eq / shares_outstanding if shares_outstanding and shares_outstanding > 0 else None
        upside = (iv / latest_close - 1.0) if iv is not None and latest_close not in (None, 0) else None
        scenarios.append(
            {
                "scenario": name,
                "holding_company_discount": disc,
                "gross_sotp_value": gross_sotp,
                "pre_discount_nav": pre_discount_nav,
                "corporate_overhead_pv": corporate_overhead_pv,
                "equity_value": eq,
                "intrinsic_value_per_share": iv,
                "upside_to_last_close": upside,
            }
        )
    return {
        "segment_details": segment_details,
        "gross_sotp_value": gross_sotp,
        "pre_discount_nav": pre_discount_nav,
        "scenarios": scenarios,
    }


__all__ = [
    "ALL_12_MODEL_PROFILES",
    "compute_holdco_sotp",
    "compute_insurance_appraisal_value",
    "compute_rd_capitalization",
    "compute_real_estate_rnav",
    "project_bank_ri_with_cet1",
    "project_multistage_distribution",
    "project_multistage_fcfe",
]
