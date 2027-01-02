"""Multi-stage projection, fade, discounting, ROIC check, and dual terminal value engine."""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .contracts import TerminalValueConfig


def fade_weight(step: int, total_steps: int, shape: str = "linear") -> float:
    """Return normalized fade interpolation weight in [0, 1]."""
    if total_steps <= 0:
        return 1.0
    u = min(max(step / float(total_steps), 0.0), 1.0)
    if shape == "s_curve":
        return 3.0 * u * u - 2.0 * u * u * u
    return u


def build_stage_schedule(
    *,
    explicit_years: int,
    fade_years: int,
    initial_growth: float,
    terminal_growth: float,
    initial_margin: float,
    target_margin: float,
    explicit_growth_rates: Optional[Sequence[float]] = None,
    explicit_operating_margins: Optional[Sequence[float]] = None,
    fade_shape: str = "linear",
) -> List[Tuple[int, str, float, float]]:
    """Build (year, stage, growth_rate, operating_margin) schedule."""
    schedule: List[Tuple[int, str, float, float]] = []
    last_growth = float(initial_growth)
    last_margin = float(initial_margin)

    for year in range(1, max(1, explicit_years) + 1):
        if explicit_growth_rates and year - 1 < len(explicit_growth_rates):
            growth = float(explicit_growth_rates[year - 1])
        else:
            growth = float(initial_growth)
        if explicit_operating_margins and year - 1 < len(explicit_operating_margins):
            margin = float(explicit_operating_margins[year - 1])
        else:
            margin = float(initial_margin)
        schedule.append((year, "explicit", growth, margin))
        last_growth = growth
        last_margin = margin

    for step in range(1, max(0, fade_years) + 1):
        year = explicit_years + step
        w = fade_weight(step, fade_years, shape=fade_shape)
        growth = last_growth + (terminal_growth - last_growth) * w
        margin = last_margin + (target_margin - last_margin) * w
        schedule.append((year, "fade", growth, margin))

    return schedule


def discount_period(year: int, convention: str = "mid_year") -> float:
    """Return cash-flow discounting exponent for mid-year or end-of-year timing."""
    if convention == "mid_year":
        return max(0.5, float(year) - 0.5)
    return float(year)


def check_roic_reinvestment_consistency(
    *,
    terminal_growth: float,
    wacc: float,
    terminal_roic: Optional[float] = None,
    target_reinvestment_rate: Optional[float] = None,
    terminal_ebit: Optional[float] = None,
    tax_rate: Optional[float] = None,
    terminal_capex: Optional[float] = None,
    terminal_da: Optional[float] = None,
    terminal_nwc_change: Optional[float] = None,
) -> Dict[str, Any]:
    """Validate economic consistency of terminal growth, reinvestment, ROIC, and WACC."""
    warnings: List[str] = []
    implied_reinvestment_rate: Optional[float] = None
    implied_terminal_roic: Optional[float] = None

    effective_reinvestment_rate = target_reinvestment_rate
    if (
        effective_reinvestment_rate is None
        and terminal_ebit is not None
        and tax_rate is not None
        and terminal_capex is not None
        and terminal_da is not None
        and terminal_nwc_change is not None
    ):
        nopat = terminal_ebit * (1.0 - tax_rate)
        reinvestment = terminal_capex - terminal_da + terminal_nwc_change
        if nopat > 0:
            effective_reinvestment_rate = reinvestment / nopat

    resolved_roic = terminal_roic
    if resolved_roic is not None:
        if resolved_roic > 0:
            implied_reinvestment_rate = terminal_growth / resolved_roic
            if implied_reinvestment_rate > 1.0:
                warnings.append("terminal_reinvestment_rate_exceeds_100pct")
            if implied_reinvestment_rate < 0.0 and terminal_growth > 0:
                warnings.append("terminal_growth_negative_reinvestment_mismatch")
        else:
            warnings.append("terminal_roic_negative_or_zero")

    if effective_reinvestment_rate is not None:
        if effective_reinvestment_rate > 0:
            implied_terminal_roic = terminal_growth / effective_reinvestment_rate
            if resolved_roic is None:
                resolved_roic = implied_terminal_roic
        elif terminal_growth > 0:
            warnings.append("terminal_growth_negative_reinvestment_mismatch")

    roic_wacc_spread: Optional[float] = None
    if resolved_roic is not None and math.isfinite(resolved_roic):
        roic_wacc_spread = resolved_roic - wacc
        if resolved_roic <= 0:
            if "terminal_roic_negative_or_zero" not in warnings:
                warnings.append("terminal_roic_negative_or_zero")
        elif resolved_roic < wacc:
            warnings.append("terminal_roic_below_wacc")
        elif resolved_roic > 0.50:
            warnings.append("terminal_roic_exceeds_economic_norm")

    return {
        "status": "warning" if warnings else "ok",
        "terminal_growth": terminal_growth,
        "wacc": wacc,
        "terminal_roic": resolved_roic,
        "implied_terminal_roic": implied_terminal_roic,
        "implied_reinvestment_rate": implied_reinvestment_rate,
        "target_reinvestment_rate": effective_reinvestment_rate,
        "roic_wacc_spread": roic_wacc_spread,
        "warnings": list(dict.fromkeys(warnings)),
    }


def compute_dual_terminal_value(
    *,
    terminal_fcff: float,
    terminal_ebit: float,
    terminal_ebitda: float,
    wacc: float,
    terminal_growth: float,
    total_years: int,
    discounting_convention: str,
    tv_config: TerminalValueConfig,
) -> Dict[str, Any]:
    """Compute Gordon Growth and Exit Multiple terminal values with mutual cross-checks."""
    warnings: List[str] = []
    if wacc <= terminal_growth:
        raise ValueError("wacc_must_exceed_terminal_growth")

    gordon_undiscounted = (
        terminal_fcff * (1.0 + terminal_growth) / (wacc - terminal_growth)
    )
    gordon_disc_years = (
        discount_period(total_years, discounting_convention)
        if discounting_convention == "mid_year"
        else float(total_years)
    )
    gordon_pv = gordon_undiscounted / ((1.0 + wacc) ** gordon_disc_years)

    exit_undiscounted: Optional[float] = None
    exit_pv: Optional[float] = None
    exit_basis: Optional[str] = None
    exit_multiple_used: Optional[float] = None
    if tv_config.exit_ev_ebitda is not None:
        exit_basis = "ev_ebitda"
        exit_multiple_used = float(tv_config.exit_ev_ebitda)
        exit_undiscounted = terminal_ebitda * exit_multiple_used
    elif tv_config.exit_ev_ebit is not None:
        exit_basis = "ev_ebit"
        exit_multiple_used = float(tv_config.exit_ev_ebit)
        exit_undiscounted = terminal_ebit * exit_multiple_used

    if exit_undiscounted is not None:
        exit_pv = exit_undiscounted / ((1.0 + wacc) ** float(total_years))

    implied_exit_ev_ebitda_from_gordon = (
        gordon_undiscounted / terminal_ebitda
        if terminal_ebitda > 0
        else None
    )
    implied_exit_ev_ebit_from_gordon = (
        gordon_undiscounted / terminal_ebit
        if terminal_ebit > 0
        else None
    )
    implied_terminal_growth_from_exit_multiple: Optional[float] = None
    if exit_undiscounted is not None:
        denom = exit_undiscounted + terminal_fcff
        if abs(denom) > 1e-9:
            implied_terminal_growth_from_exit_multiple = (
                exit_undiscounted * wacc - terminal_fcff
            ) / denom

    method = tv_config.method
    if method == "gordon_growth":
        selected_method = "gordon_growth"
        selected_undiscounted = gordon_undiscounted
        selected_pv = gordon_pv
    elif method == "exit_multiple":
        if exit_pv is None or exit_undiscounted is None:
            warnings.append("exit_multiple_missing_fallback_to_gordon_growth")
            selected_method = "gordon_growth"
            selected_undiscounted = gordon_undiscounted
            selected_pv = gordon_pv
        else:
            selected_method = "exit_multiple"
            selected_undiscounted = exit_undiscounted
            selected_pv = exit_pv
    else:  # "both"
        if exit_pv is None or exit_undiscounted is None:
            warnings.append("exit_multiple_not_supplied_using_gordon_growth")
            selected_method = "gordon_growth"
            selected_undiscounted = gordon_undiscounted
            selected_pv = gordon_pv
        else:
            w = float(tv_config.gordon_weight)
            selected_method = "blended_dual_tv"
            selected_undiscounted = w * gordon_undiscounted + (1.0 - w) * exit_undiscounted
            selected_pv = w * gordon_pv + (1.0 - w) * exit_pv

    if (
        implied_terminal_growth_from_exit_multiple is not None
        and implied_terminal_growth_from_exit_multiple >= wacc
    ):
        warnings.append("exit_multiple_implies_growth_at_or_above_wacc")
    if (
        exit_undiscounted is not None
        and abs(gordon_undiscounted) > 1e-9
        and abs(exit_undiscounted - gordon_undiscounted) / abs(gordon_undiscounted) > 0.35
    ):
        warnings.append("terminal_value_methods_diverge_gt_35pct")

    return {
        "method_requested": method,
        "method_selected": selected_method,
        "gordon_weight": float(tv_config.gordon_weight),
        "gordon_tv_undiscounted": gordon_undiscounted,
        "gordon_tv_pv": gordon_pv,
        "gordon_discount_years": gordon_disc_years,
        "exit_basis": exit_basis,
        "exit_multiple_used": exit_multiple_used,
        "exit_tv_undiscounted": exit_undiscounted,
        "exit_tv_pv": exit_pv,
        "exit_discount_years": float(total_years) if exit_pv is not None else None,
        "selected_tv_undiscounted": selected_undiscounted,
        "selected_tv_pv": selected_pv,
        "implied_exit_ev_ebitda_from_gordon": implied_exit_ev_ebitda_from_gordon,
        "implied_exit_ev_ebit_from_gordon": implied_exit_ev_ebit_from_gordon,
        "implied_terminal_growth_from_exit_multiple": (
            implied_terminal_growth_from_exit_multiple
        ),
        "warnings": warnings,
    }


def project_multistage_fcff(
    *,
    scenario: str,
    starting_revenue: float,
    initial_growth: float,
    terminal_growth: float,
    initial_operating_margin: float,
    target_operating_margin: float,
    tax_rate: float,
    depreciation_to_sales: float,
    capex_to_sales: float,
    working_capital_to_sales: float,
    wacc: float,
    explicit_years: int,
    fade_years: int,
    discounting_convention: str,
    fade_shape: str,
    tv_config: TerminalValueConfig,
    net_debt_bridge: Dict[str, Any],
    shares_outstanding: Optional[float],
    latest_close: Optional[float],
    explicit_growth_rates: Optional[Sequence[float]] = None,
    explicit_operating_margins: Optional[Sequence[float]] = None,
    terminal_roic_override: Optional[float] = None,
    target_reinvestment_rate: Optional[float] = None,
    per_year_extra_ebit_adjustment: Optional[Sequence[float]] = None,
    per_year_extra_da: Optional[Sequence[float]] = None,
    per_year_extra_capex: Optional[Sequence[float]] = None,
) -> Dict[str, Any]:
    """Run a deterministic 2-stage or 3-stage explicit + fade FCFF projection."""
    schedule = build_stage_schedule(
        explicit_years=explicit_years,
        fade_years=fade_years,
        initial_growth=initial_growth,
        terminal_growth=terminal_growth,
        initial_margin=initial_operating_margin,
        target_margin=target_operating_margin,
        explicit_growth_rates=explicit_growth_rates,
        explicit_operating_margins=explicit_operating_margins,
        fade_shape=fade_shape,
    )

    forecast_rows: List[Dict[str, Any]] = []
    pv_explicit = 0.0
    revenue = float(starting_revenue)
    last_row: Dict[str, Any] = {}
    total_years = len(schedule)

    for idx, (year, stage, growth, margin) in enumerate(schedule):
        revenue *= 1.0 + growth
        extra_ebit = (
            float(per_year_extra_ebit_adjustment[idx])
            if per_year_extra_ebit_adjustment and idx < len(per_year_extra_ebit_adjustment)
            else 0.0
        )
        extra_da = (
            float(per_year_extra_da[idx])
            if per_year_extra_da and idx < len(per_year_extra_da)
            else 0.0
        )
        extra_capex = (
            float(per_year_extra_capex[idx])
            if per_year_extra_capex and idx < len(per_year_extra_capex)
            else 0.0
        )
        ebit = revenue * margin + extra_ebit
        nopat = ebit * (1.0 - tax_rate)
        da = revenue * depreciation_to_sales + extra_da
        capex = revenue * capex_to_sales + extra_capex
        if working_capital_to_sales < 0.0:
            if year == total_years:
                year_nwc_sales = 0.0
            elif fade_years > 0:
                if stage == "fade":
                    fade_step = year - explicit_years
                    year_nwc_sales = working_capital_to_sales * max(0.0, 1.0 - fade_step / float(fade_years))
                else:
                    year_nwc_sales = working_capital_to_sales
            else:
                year_nwc_sales = working_capital_to_sales * max(0.0, 1.0 - year / float(max(1, total_years)))
        else:
            year_nwc_sales = working_capital_to_sales
        nwc_change = revenue * year_nwc_sales
        ebitda = ebit + da
        fcff = nopat + da - capex - nwc_change
        disc_t = discount_period(year, discounting_convention)
        discount_factor = 1.0 / ((1.0 + wacc) ** disc_t)
        discounted_fcff = fcff * discount_factor
        pv_explicit += discounted_fcff

        row = {
            "year": year,
            "stage": stage,
            "revenue": revenue,
            "revenue_growth": growth,
            "operating_margin": ebit / revenue if revenue else margin,
            "ebit": ebit,
            "ebitda": ebitda,
            "tax_rate": tax_rate,
            "nopat": nopat,
            "depreciation_and_amortization": da,
            "capital_expenditure": capex,
            "working_capital_to_sales": year_nwc_sales,
            "change_in_working_capital": nwc_change,
            "fcff": fcff,
            "discount_period": disc_t,
            "discount_factor": discount_factor,
            "discounted_fcff": discounted_fcff,
        }
        forecast_rows.append(row)
        last_row = row

    terminal_fcff = float(last_row["fcff"])
    terminal_ebit = float(last_row["ebit"])
    terminal_ebitda = float(last_row["ebitda"])

    tv_detail = compute_dual_terminal_value(
        terminal_fcff=terminal_fcff,
        terminal_ebit=terminal_ebit,
        terminal_ebitda=terminal_ebitda,
        wacc=wacc,
        terminal_growth=terminal_growth,
        total_years=total_years,
        discounting_convention=discounting_convention,
        tv_config=tv_config,
    )
    roic_consistency = check_roic_reinvestment_consistency(
        terminal_growth=terminal_growth,
        wacc=wacc,
        terminal_roic=terminal_roic_override,
        target_reinvestment_rate=target_reinvestment_rate,
        terminal_ebit=terminal_ebit,
        tax_rate=tax_rate,
        terminal_capex=float(last_row["capital_expenditure"]),
        terminal_da=float(last_row["depreciation_and_amortization"]),
        terminal_nwc_change=float(last_row["change_in_working_capital"]),
    )

    tv_pv = float(tv_detail["selected_tv_pv"])
    enterprise_value = pv_explicit + tv_pv
    equity_value = enterprise_value - float(net_debt_bridge.get("net_debt", 0.0))
    intrinsic_value_per_share = (
        equity_value / shares_outstanding
        if shares_outstanding and shares_outstanding > 0
        else None
    )
    upside = (
        intrinsic_value_per_share / latest_close - 1.0
        if intrinsic_value_per_share is not None and latest_close not in (None, 0)
        else None
    )
    tv_pct = tv_pv / enterprise_value if abs(enterprise_value) > 1e-9 else None

    return {
        "scenario": scenario,
        "growth_rate": initial_growth,
        "terminal_growth": terminal_growth,
        "discount_rate": wacc,
        "discounting_convention": discounting_convention,
        "explicit_years": explicit_years,
        "fade_years": fade_years,
        "pv_explicit_cash_flows": pv_explicit,
        "enterprise_value": enterprise_value,
        "equity_value": equity_value,
        "terminal_value": tv_pv,
        "terminal_value_pct": tv_pct,
        "terminal_value_detail": tv_detail,
        "roic_consistency": roic_consistency,
        "fcff": terminal_fcff,
        "intrinsic_value_per_share": intrinsic_value_per_share,
        "upside_to_last_close": upside,
        "forecast_rows": forecast_rows,
        "projected_cash_flows": [
            {
                "year": r["year"],
                "stage": r["stage"],
                "cash_flow": r["fcff"],
                "discounted_cash_flow": r["discounted_fcff"],
            }
            for r in forecast_rows
        ],
    }


__all__ = [
    "build_stage_schedule",
    "check_roic_reinvestment_consistency",
    "compute_dual_terminal_value",
    "discount_period",
    "fade_weight",
    "project_multistage_fcff",
]
