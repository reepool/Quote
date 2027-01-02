"""Deterministic Reverse DCF bisection solver, 2D sensitivity grids, and seeded Monte Carlo."""

from __future__ import annotations

import math
from typing import Any, Callable, Dict, List, Optional, Sequence

from .contracts import MonteCarloConfig


def solve_reverse_dcf(
    *,
    target_price: float,
    evaluator: Callable[[float], Optional[float]],
    lower_bound: float,
    upper_bound: float,
    base_value: float,
    driver_name: str,
    tolerance: float = 1e-4,
    max_iterations: int = 60,
) -> Dict[str, Any]:
    """Solve for the implied driver value equating intrinsic price to target_price."""
    if not math.isfinite(target_price) or target_price <= 0:
        return {
            "enabled": True,
            "driver": driver_name,
            "target_price": target_price,
            "converged": False,
            "status": "invalid_target_price",
            "implied_value": None,
            "base_value": base_value,
            "spread_vs_base": None,
            "iterations": 0,
            "residual": None,
            "bracket": [lower_bound, upper_bound],
        }
    if lower_bound >= upper_bound:
        return {
            "enabled": True,
            "driver": driver_name,
            "target_price": target_price,
            "converged": False,
            "status": "invalid_bounds",
            "implied_value": None,
            "base_value": base_value,
            "spread_vs_base": None,
            "iterations": 0,
            "residual": None,
            "bracket": [lower_bound, upper_bound],
        }

    lo = float(lower_bound)
    hi = float(upper_bound)
    v_lo = evaluator(lo)
    v_hi = evaluator(hi)
    if v_lo is None or v_hi is None or not (math.isfinite(v_lo) and math.isfinite(v_hi)):
        return {
            "enabled": True,
            "driver": driver_name,
            "target_price": target_price,
            "converged": False,
            "status": "unavailable",
            "implied_value": None,
            "base_value": base_value,
            "spread_vs_base": None,
            "iterations": 0,
            "residual": None,
            "bracket": [lo, hi],
        }

    f_lo = v_lo - target_price
    f_hi = v_hi - target_price
    if abs(f_lo) <= tolerance:
        return _reverse_result(driver_name, target_price, lo, base_value, 0, f_lo, [lo, hi], True, "converged")
    if abs(f_hi) <= tolerance:
        return _reverse_result(driver_name, target_price, hi, base_value, 0, f_hi, [lo, hi], True, "converged")
    if f_lo * f_hi > 0:
        return _reverse_result(
            driver_name,
            target_price,
            None,
            base_value,
            0,
            f_lo if abs(f_lo) < abs(f_hi) else f_hi,
            [lo, hi],
            False,
            "out_of_range",
            extra={"value_at_lower": v_lo, "value_at_upper": v_hi},
        )

    increasing = f_hi > f_lo
    mid = 0.5 * (lo + hi)
    residual = f_lo
    iterations = 0
    for iterations in range(1, max_iterations + 1):
        mid = 0.5 * (lo + hi)
        v_mid = evaluator(mid)
        if v_mid is None or not math.isfinite(v_mid):
            return _reverse_result(
                driver_name, target_price, None, base_value, iterations, None, [lo, hi], False, "solver_eval_failed"
            )
        residual = v_mid - target_price
        if abs(residual) <= tolerance or abs(hi - lo) <= tolerance:
            return _reverse_result(
                driver_name, target_price, mid, base_value, iterations, residual, [lower_bound, upper_bound], True, "converged"
            )
        if (residual < 0 and increasing) or (residual > 0 and not increasing):
            lo = mid
        else:
            hi = mid

    return _reverse_result(
        driver_name,
        target_price,
        mid,
        base_value,
        iterations,
        residual,
        [lower_bound, upper_bound],
        abs(residual) <= max(tolerance * 10.0, target_price * 1e-3),
        "max_iterations_reached",
    )


def _reverse_result(
    driver_name: str,
    target_price: float,
    implied_value: Optional[float],
    base_value: float,
    iterations: int,
    residual: Optional[float],
    bracket: List[float],
    converged: bool,
    status: str,
    *,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "enabled": True,
        "driver": driver_name,
        "target_price": target_price,
        "converged": converged,
        "status": status,
        "implied_value": implied_value,
        "base_value": base_value,
        "spread_vs_base": (implied_value - base_value) if implied_value is not None else None,
        "iterations": iterations,
        "residual": residual,
        "bracket": bracket,
    }
    if extra:
        payload.update(extra)
    return payload


def build_sensitivity_wacc_g(
    *,
    base_wacc: float,
    base_terminal_growth: float,
    evaluator: Callable[[float, float], Optional[float]],
    wacc_offsets: Sequence[float] = (-0.01, -0.005, 0.0, 0.005, 0.01),
    g_offsets: Sequence[float] = (-0.01, -0.005, 0.0, 0.005, 0.01),
) -> List[Dict[str, Any]]:
    """Build 2D WACC x Terminal Growth sensitivity grid."""
    rows: List[Dict[str, Any]] = []
    for dw in wacc_offsets:
        w = round(base_wacc + float(dw), 6)
        if w <= 0:
            continue
        for dg in g_offsets:
            g = round(base_terminal_growth + float(dg), 6)
            if w <= g + 0.001:
                rows.append(
                    {
                        "discount_rate": w,
                        "terminal_growth": g,
                        "intrinsic_value_per_share": None,
                        "valid": False,
                    }
                )
                continue
            val = evaluator(w, g)
            rows.append(
                {
                    "discount_rate": w,
                    "terminal_growth": g,
                    "intrinsic_value_per_share": val,
                    "valid": val is not None and math.isfinite(val),
                }
            )
    return rows


def build_sensitivity_wacc_multiple(
    *,
    base_wacc: float,
    base_multiple: float,
    multiple_label: str,
    evaluator: Callable[[float, float], Optional[float]],
    wacc_offsets: Sequence[float] = (-0.01, -0.005, 0.0, 0.005, 0.01),
    multiple_steps: Sequence[float] = (-2.0, -1.0, 0.0, 1.0, 2.0),
) -> List[Dict[str, Any]]:
    """Build 2D WACC x Exit Multiple sensitivity grid."""
    rows: List[Dict[str, Any]] = []
    for dw in wacc_offsets:
        w = round(base_wacc + float(dw), 6)
        if w <= 0:
            continue
        for dm in multiple_steps:
            mult = round(base_multiple + float(dm), 4)
            if mult <= 0:
                continue
            val = evaluator(w, mult)
            rows.append(
                {
                    "discount_rate": w,
                    "exit_multiple_basis": multiple_label,
                    "exit_multiple": mult,
                    "intrinsic_value_per_share": val,
                    "valid": val is not None and math.isfinite(val),
                }
            )
    return rows


def build_sensitivity_roe_ke(
    *,
    base_roe: float,
    base_cost_of_equity: float,
    terminal_growth: float,
    evaluator: Callable[[float, float], Optional[float]],
    roe_offsets: Sequence[float] = (-0.02, -0.01, 0.0, 0.01, 0.02),
    ke_offsets: Sequence[float] = (-0.01, -0.005, 0.0, 0.005, 0.01),
) -> List[Dict[str, Any]]:
    """Build 2D ROE x Cost of Equity sensitivity grid for banks and brokers."""
    rows: List[Dict[str, Any]] = []
    for droe in roe_offsets:
        roe = round(base_roe + float(droe), 6)
        for dke in ke_offsets:
            ke = round(base_cost_of_equity + float(dke), 6)
            if ke <= terminal_growth + 0.001:
                rows.append(
                    {
                        "roe": roe,
                        "cost_of_equity": ke,
                        "terminal_growth": terminal_growth,
                        "intrinsic_value_per_share": None,
                        "valid": False,
                    }
                )
                continue
            val = evaluator(roe, ke)
            rows.append(
                {
                    "roe": roe,
                    "cost_of_equity": ke,
                    "terminal_growth": terminal_growth,
                    "intrinsic_value_per_share": val,
                    "valid": val is not None and math.isfinite(val),
                }
            )
    return rows


def run_monte_carlo(
    *,
    mc_config: MonteCarloConfig,
    latest_close: Optional[float],
    evaluator: Callable[[Dict[str, float]], Optional[float]],
    base_drivers: Dict[str, float],
    driver_stds: Dict[str, float],
    min_spread_check: Optional[tuple[str, str]] = None,
) -> Dict[str, Any]:
    """Run deterministic seeded NumPy Monte Carlo simulation over DCF drivers."""
    import numpy as np

    rng = np.random.default_rng(int(mc_config.seed))
    n = int(mc_config.num_trials)
    draws: Dict[str, Any] = {}
    for key, mean_val in base_drivers.items():
        std = float(driver_stds.get(key, 0.0))
        if std > 0:
            draws[key] = rng.normal(loc=float(mean_val), scale=std, size=n)
        else:
            draws[key] = np.full(n, float(mean_val), dtype=float)

    values: List[float] = []
    keys = list(base_drivers.keys())
    for i in range(n):
        sample = {k: float(draws[k][i]) for k in keys}
        if min_spread_check is not None:
            hi_key, lo_key = min_spread_check
            if sample[hi_key] <= sample[lo_key] + 0.002:
                continue
        if "discount_rate" in sample and sample["discount_rate"] <= 0.005:
            continue
        if "cost_of_equity" in sample and sample["cost_of_equity"] <= 0.005:
            continue
        if "exit_multiple" in sample and sample["exit_multiple"] <= 0.5:
            continue
        val = evaluator(sample)
        if val is not None and math.isfinite(val):
            values.append(float(val))

    if not values:
        return {
            "enabled": True,
            "status": "unavailable",
            "seed": int(mc_config.seed),
            "num_trials": n,
            "valid_trials": 0,
            "p10": None,
            "p25": None,
            "p50": None,
            "p75": None,
            "p90": None,
            "mean": None,
            "std": None,
            "prob_undervalued": None,
            "histogram": {"edges": [], "counts": []},
        }

    arr = np.asarray(values, dtype=float)
    p10, p25, p50, p75, p90 = [float(x) for x in np.percentile(arr, [10, 25, 50, 75, 90])]
    prob_undervalued: Optional[float] = None
    if latest_close is not None and latest_close > 0:
        prob_undervalued = float(np.mean(arr > float(latest_close)))

    counts, edges = np.histogram(arr, bins=10)
    return {
        "enabled": True,
        "status": "success",
        "seed": int(mc_config.seed),
        "num_trials": n,
        "valid_trials": int(arr.size),
        "p10": p10,
        "p25": p25,
        "p50": p50,
        "p75": p75,
        "p90": p90,
        "mean": float(np.mean(arr)),
        "std": float(np.std(arr)),
        "prob_undervalued": prob_undervalued,
        "histogram": {
            "edges": [float(x) for x in edges],
            "counts": [int(x) for x in counts],
        },
        "sampled_drivers": list(base_drivers.keys()),
    }


__all__ = [
    "build_sensitivity_roe_ke",
    "build_sensitivity_wacc_g",
    "build_sensitivity_wacc_multiple",
    "run_monte_carlo",
    "solve_reverse_dcf",
]
