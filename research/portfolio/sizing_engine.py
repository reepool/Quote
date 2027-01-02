"""Institutional position sizing solvers and deterministic risk-control pipeline."""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Tuple

from .contracts import (
    AssetSignalInput,
    PositionSizingRequest,
    PositionSizingResult,
)


def _prepare_covariance(
    np: Any,
    assets: List[AssetSignalInput],
    cov_raw: Optional[List[List[float]]],
    warnings: List[str],
    *,
    require_cov: bool = False,
) -> Optional[Any]:
    n = len(assets)
    if cov_raw is not None:
        cov = np.asarray(cov_raw, dtype=float)
        if cov.shape != (n, n):
            raise ValueError(f"covariance_matrix must have shape ({n}, {n}), got {cov.shape}")
        if np.max(np.abs(cov - cov.T)) > 1e-4:
            raise ValueError("covariance_matrix must be symmetric")
        cov = 0.5 * (cov + cov.T)
    elif require_cov:
        vols = []
        for asset in assets:
            if asset.volatility is None or asset.volatility <= 0.0:
                raise ValueError(
                    f"asset '{asset.asset_id}' requires positive volatility when covariance_matrix is omitted"
                )
            vols.append(float(asset.volatility))
        cov = np.diag(np.square(np.asarray(vols, dtype=float)))
        warnings.append("diagonal_covariance_assumed_from_volatilities")
    else:
        return None

    eigvals = np.linalg.eigvalsh(cov)
    min_eig = float(np.min(eigvals))
    max_eig = float(np.max(eigvals))
    if min_eig <= 1e-10 or (max_eig > 0.0 and (max_eig / max(min_eig, 1e-16)) > 1e10):
        ridge = max(1e-6, abs(min_eig) + 1e-6)
        cov = cov + ridge * np.eye(n, dtype=float)
        warnings.append("covariance_ridge_regularized")
    return cov


def _compute_risk_decomposition(
    np: Any,
    ids: List[str],
    weights: Any,
    cov: Optional[Any],
) -> Tuple[Optional[float], Dict[str, float], Dict[str, float]]:
    if cov is None:
        return None, {}, {}
    port_var = float(weights.T @ cov @ weights)
    if port_var <= 1e-18:
        return 0.0, {aid: 0.0 for aid in ids}, {aid: 0.0 for aid in ids}
    port_vol = math.sqrt(port_var)
    sigma_w = cov @ weights
    mrc = {ids[i]: round(float(sigma_w[i] / port_vol), 8) for i in range(len(ids))}
    rc_pct = {
        ids[i]: round(float((weights[i] * sigma_w[i]) / port_var), 8)
        for i in range(len(ids))
    }
    return round(port_vol, 8), mrc, rc_pct


def _solve_fractional_kelly(
    np: Any,
    request: PositionSizingRequest,
    cov: Optional[Any],
    warnings: List[str],
) -> Tuple[Any, Dict[str, float], str]:
    assets = request.assets
    n = len(assets)
    full_w = np.zeros(n, dtype=float)
    shrinkage: Dict[str, float] = {}

    has_all_mu = all(a.expected_return is not None for a in assets)
    has_any_binary = any(
        a.win_probability is not None and a.win_loss_ratio is not None for a in assets
    )
    if cov is not None and has_all_mu and not has_any_binary:
        mu = np.asarray([float(a.expected_return) for a in assets], dtype=float)
        full_w = np.linalg.solve(cov, mu)
        signal_mode = "mean_variance_kelly"
    else:
        used_binary = False
        used_mv = False
        for i, asset in enumerate(assets):
            if asset.win_probability is not None and asset.win_loss_ratio is not None:
                p = float(asset.win_probability)
                b = float(asset.win_loss_ratio)
                full_w[i] = (p * b - (1.0 - p)) / b
                used_binary = True
                if asset.expected_return is not None:
                    warnings.append(f"kelly_expected_return_ignored_in_binary_mode:{asset.asset_id}")
            elif asset.expected_return is not None and asset.volatility is not None:
                full_w[i] = float(asset.expected_return) / (float(asset.volatility) ** 2)
                used_mv = True
            else:
                warnings.append(f"kelly_missing_signal_zeroed:{asset.asset_id}")
                full_w[i] = 0.0
        if used_binary and used_mv:
            signal_mode = "mixed_kelly"
        elif used_binary:
            signal_mode = "binary_kelly"
        else:
            signal_mode = "mean_variance_kelly"

    scaled = full_w * float(request.kelly_fraction)
    for i, asset in enumerate(assets):
        if asset.probability_ci_width is not None and asset.probability_ci_width > 0.0:
            factor = 1.0 / (
                1.0 + float(request.uncertainty_aversion) * float(asset.probability_ci_width) * 4.0
            )
            factor = max(1e-6, min(1.0, factor))
            scaled[i] *= factor
            shrinkage[asset.asset_id] = round(factor, 6)
        if request.constraints.long_only and scaled[i] < 0.0:
            scaled[i] = 0.0
    return scaled, shrinkage, signal_mode


def _solve_volatility_target(
    np: Any,
    request: PositionSizingRequest,
    cov: Optional[Any],
    warnings: List[str],
) -> Any:
    assets = request.assets
    n = len(assets)
    if cov is not None:
        vols = np.sqrt(np.maximum(np.diag(cov), 1e-12))
    else:
        vols_list = []
        for asset in assets:
            if asset.volatility is None or asset.volatility <= 0.0:
                raise ValueError(
                    f"volatility_target requires positive volatility for asset '{asset.asset_id}'"
                )
            vols_list.append(float(asset.volatility))
        vols = np.asarray(vols_list, dtype=float)
        warnings.append("uncorrelated_volatility_target_assumed")

    inv_vol = 1.0 / vols
    w_base = inv_vol / float(np.sum(inv_vol))
    if cov is not None:
        base_vol = math.sqrt(max(float(w_base.T @ cov @ w_base), 1e-12))
    else:
        base_vol = math.sqrt(max(float(np.sum(np.square(w_base * vols))), 1e-12))
    return w_base * (float(request.target_annual_vol) / base_vol)


def _solve_risk_parity(
    np: Any,
    request: PositionSizingRequest,
    cov: Any,
) -> Any:
    n = len(request.assets)
    budget = 1.0 / n
    diag = np.maximum(np.diag(cov), 1e-12)
    x = 1.0 / np.sqrt(diag)
    for _ in range(500):
        prev = x.copy()
        sigma_x = cov @ x
        for i in range(n):
            a_ii = float(cov[i, i])
            c_i = float(sigma_x[i] - a_ii * x[i])
            disc = max(0.0, c_i * c_i + 4.0 * a_ii * budget)
            new_xi = (-c_i + math.sqrt(disc)) / (2.0 * a_ii)
            delta = new_xi - x[i]
            x[i] = new_xi
            sigma_x = sigma_x + cov[:, i] * delta
        if float(np.max(np.abs(x - prev))) < 1e-12:
            break
    total = float(np.sum(x))
    return x / total if total > 0.0 else np.full(n, budget, dtype=float)


def _solve_black_litterman(
    np: Any,
    request: PositionSizingRequest,
    cov: Any,
    warnings: List[str],
) -> Tuple[Any, Dict[str, float], Dict[str, float]]:
    assets = request.assets
    ids = [a.asset_id for a in assets]
    id_to_idx = {aid: i for i, aid in enumerate(ids)}
    n = len(assets)

    if all(a.market_weight is not None for a in assets):
        w_mkt = np.asarray([float(a.market_weight) for a in assets], dtype=float)
        mkt_sum = float(np.sum(w_mkt))
        if mkt_sum <= 0.0:
            raise ValueError("market_weight values must have positive sum")
        w_mkt = w_mkt / mkt_sum
    else:
        w_mkt = np.full(n, 1.0 / n, dtype=float)
        warnings.append("equal_market_weights_assumed")

    lam = float(request.risk_aversion)
    tau = float(request.tau)
    pi = lam * (cov @ w_mkt)
    tau_sigma = tau * cov

    if request.bl_views:
        k = len(request.bl_views)
        P = np.zeros((k, n), dtype=float)
        Q = np.zeros(k, dtype=float)
        omega_diag = np.zeros(k, dtype=float)
        for j, view in enumerate(request.bl_views):
            if view.pick_vector is not None:
                if len(view.pick_vector) != n:
                    raise ValueError(
                        f"Black-Litterman view {j} pick_vector length must be {n}"
                    )
                P[j, :] = np.asarray(view.pick_vector, dtype=float)
            elif view.weights:
                for aid, wt in view.weights.items():
                    if aid not in id_to_idx:
                        raise ValueError(f"Black-Litterman view {j} references unknown asset '{aid}'")
                    P[j, id_to_idx[aid]] = float(wt)
            else:
                raise ValueError(
                    f"Black-Litterman view {j} requires either pick_vector or weights"
                )
            Q[j] = float(view.expected_return)
            view_var = float(P[j, :] @ cov @ P[j, :].T)
            omega_diag[j] = max(tau * view_var / float(view.confidence), 1e-10)
        omega = np.diag(omega_diag)
        A = (P @ tau_sigma @ P.T) + omega
        # Kalman gain form avoids separate inversion of tau*Sigma and Omega.
        K = np.linalg.solve(A, P @ tau_sigma).T
        mu_bl = pi + K @ (Q - P @ pi)
        sigma_bl = cov + tau_sigma - K @ P @ tau_sigma
        sigma_bl = 0.5 * (sigma_bl + sigma_bl.T)
    else:
        mu_bl = pi
        sigma_bl = cov + tau_sigma

    eigs = np.linalg.eigvalsh(sigma_bl)
    if float(np.min(eigs)) <= 1e-10:
        sigma_bl = sigma_bl + (max(1e-6, abs(float(np.min(eigs))) + 1e-6)) * np.eye(n)
        warnings.append("bl_posterior_covariance_regularized")

    w_raw = np.linalg.solve(lam * sigma_bl, mu_bl)
    if request.constraints.long_only:
        w_raw = np.maximum(w_raw, 0.0)
        total = float(np.sum(w_raw))
        if total > 0.0:
            w_raw = w_raw / total
    else:
        gross = float(np.sum(np.abs(w_raw)))
        if gross > 0.0:
            w_raw = w_raw / gross

    eq_map = {ids[i]: round(float(pi[i]), 8) for i in range(n)}
    post_map = {ids[i]: round(float(mu_bl[i]), 8) for i in range(n)}
    return w_raw, eq_map, post_map


def _apply_risk_constraints(
    request: PositionSizingRequest,
    raw_weights_list: List[float],
) -> Tuple[List[float], float, List[str], Dict[str, float], Optional[float], Optional[float]]:
    assets = request.assets
    cfg = request.constraints
    n = len(assets)
    w = [float(x) for x in raw_weights_list]
    binding: List[str] = []
    blocked_indices = set()

    # 1. ST / limit-lock tradability block
    if cfg.block_st_positions:
        for i, asset in enumerate(assets):
            if asset.is_st or asset.limit_locked:
                blocked_indices.add(i)
                w[i] = 0.0
                binding.append(f"st_or_limit_blocked:{asset.asset_id}")

    # 2. Long-only floor
    if cfg.long_only:
        for i, asset in enumerate(assets):
            if w[i] < 0.0:
                w[i] = 0.0
                binding.append(f"long_only_floor:{asset.asset_id}")

    # 3. Linear drawdown throttle
    dd = float(cfg.current_drawdown)
    soft = float(cfg.drawdown_soft_limit)
    hard = float(cfg.drawdown_hard_limit)
    floor = float(cfg.min_exposure_floor)
    if dd <= soft:
        dd_scale = 1.0
    elif hard <= soft or dd >= hard:
        dd_scale = floor
    else:
        frac = (dd - soft) / (hard - soft)
        dd_scale = 1.0 - frac * (1.0 - floor)
    dd_scale = max(floor, min(1.0, dd_scale))
    effective_gross_cap = float(cfg.max_gross_exposure) * dd_scale
    if dd_scale < 1.0 - 1e-12:
        binding.append(f"drawdown_throttle:{dd_scale:.4f}")

    # 4. Single-position cap
    max_single = float(cfg.max_single_weight)
    for i, asset in enumerate(assets):
        if w[i] > max_single + 1e-12:
            w[i] = max_single
            binding.append(f"max_single_weight:{asset.asset_id}")
        elif not cfg.long_only and w[i] < -max_single - 1e-12:
            w[i] = -max_single
            binding.append(f"max_single_weight:{asset.asset_id}")

    # 5. Sector concentration cap
    sector_groups: Dict[str, List[int]] = {}
    for i, asset in enumerate(assets):
        if asset.sector:
            sector_groups.setdefault(str(asset.sector), []).append(i)
    max_sector = float(cfg.max_sector_weight)
    for sector, idxs in sorted(sector_groups.items()):
        sector_gross = sum(abs(w[i]) for i in idxs)
        if sector_gross > max_sector + 1e-12:
            scale = max_sector / sector_gross
            for i in idxs:
                w[i] *= scale
            binding.append(f"max_sector_weight:{sector}")

    # 6. Gross exposure cap (incorporating drawdown throttle)
    gross = sum(abs(x) for x in w)
    if gross > effective_gross_cap + 1e-12:
        scale = effective_gross_cap / gross if gross > 0.0 else 0.0
        w = [x * scale for x in w]
        binding.append("max_gross_exposure")

    # 7. Optional net exposure cap
    if cfg.max_net_exposure is not None:
        net_abs = abs(sum(w))
        if net_abs > float(cfg.max_net_exposure) + 1e-12:
            scale = float(cfg.max_net_exposure) / net_abs
            w = [x * scale for x in w]
            binding.append("max_net_exposure")

    # 8. Turnover / rebalance band suppression (only when reversion stays feasible)
    curr_map: Dict[str, float] = dict(request.current_weights or {})
    if not curr_map and any(a.current_weight is not None for a in assets):
        curr_map = {
            a.asset_id: float(a.current_weight)
            for a in assets
            if a.current_weight is not None
        }
    turnover: Optional[float] = None
    buy_turnover: Optional[float] = None
    if curr_map:
        if cfg.min_trade_threshold > 0.0:
            candidate = list(w)
            suppressed: List[str] = []
            for i, asset in enumerate(assets):
                if i in blocked_indices:
                    continue
                curr_w = float(curr_map.get(asset.asset_id, 0.0))
                if abs(candidate[i] - curr_w) < float(cfg.min_trade_threshold):
                    candidate[i] = curr_w
                    suppressed.append(asset.asset_id)
            if suppressed and _weights_respect_caps(
                assets,
                candidate,
                max_single=max_single,
                max_sector=max_sector,
                max_gross=effective_gross_cap,
                max_net=cfg.max_net_exposure,
                long_only=cfg.long_only,
            ):
                w = candidate
                for aid in suppressed:
                    binding.append(f"rebalance_band_suppressed:{aid}")
        diffs = [w[i] - float(curr_map.get(assets[i].asset_id, 0.0)) for i in range(n)]
        turnover = round(0.5 * sum(abs(d) for d in diffs), 8)
        buy_turnover = round(sum(max(0.0, d) for d in diffs), 8)

    sector_exposures: Dict[str, float] = {}
    for sector, idxs in sorted(sector_groups.items()):
        sector_exposures[sector] = round(sum(w[i] for i in idxs), 8)

    return w, dd_scale, binding, sector_exposures, turnover, buy_turnover


def _weights_respect_caps(
    assets: List[AssetSignalInput],
    weights: List[float],
    *,
    max_single: float,
    max_sector: float,
    max_gross: float,
    max_net: Optional[float],
    long_only: bool,
) -> bool:
    if long_only and any(x < -1e-12 for x in weights):
        return False
    if any(abs(x) > max_single + 1e-12 for x in weights):
        return False
    if sum(abs(x) for x in weights) > max_gross + 1e-12:
        return False
    if max_net is not None and abs(sum(weights)) > float(max_net) + 1e-12:
        return False
    sector_totals: Dict[str, float] = {}
    for asset, wt in zip(assets, weights):
        if asset.sector:
            sector_totals[asset.sector] = sector_totals.get(asset.sector, 0.0) + abs(wt)
    return all(val <= max_sector + 1e-12 for val in sector_totals.values())


def size_portfolio(request: PositionSizingRequest) -> PositionSizingResult:
    """Compute raw institutional target weights and project through risk controls."""
    import numpy as np  # lazy import to keep cold-startup budget zero-heavy

    ids = [asset.asset_id for asset in request.assets]
    if len(set(ids)) != len(ids):
        raise ValueError("asset_id values must be unique")

    warnings: List[str] = []
    require_cov = request.method in {"risk_parity", "black_litterman"}
    cov = _prepare_covariance(
        np, request.assets, request.covariance_matrix, warnings, require_cov=require_cov
    )

    eq_returns: Dict[str, float] = {}
    post_returns: Dict[str, float] = {}
    shrinkage: Dict[str, float] = {}
    signal_mode: Optional[str] = None

    if request.method == "fractional_kelly":
        raw_arr, shrinkage, signal_mode = _solve_fractional_kelly(np, request, cov, warnings)
    elif request.method == "volatility_target":
        raw_arr = _solve_volatility_target(np, request, cov, warnings)
    elif request.method == "risk_parity":
        assert cov is not None
        raw_arr = _solve_risk_parity(np, request, cov)
    elif request.method == "black_litterman":
        assert cov is not None
        raw_arr, eq_returns, post_returns = _solve_black_litterman(
            np, request, cov, warnings
        )
    else:
        raise ValueError(f"Unsupported sizing method: {request.method}")

    raw_list = [float(x) for x in raw_arr]
    final_list, dd_scale, binding, sector_exp, turnover, buy_turnover = (
        _apply_risk_constraints(request, raw_list)
    )
    final_arr = np.asarray(final_list, dtype=float)
    eval_cov = cov
    if eval_cov is None and all(a.volatility is not None for a in request.assets):
        vols = np.asarray([float(a.volatility) for a in request.assets], dtype=float)
        eval_cov = np.diag(np.square(vols))
    port_vol, mrc, rc_pct = _compute_risk_decomposition(np, ids, final_arr, eval_cov)

    net_exp = sum(final_list)
    gross_exp = sum(abs(x) for x in final_list)
    cash_weight = max(0.0, 1.0 - net_exp)

    return PositionSizingResult(
        method=request.method,
        signal_mode=signal_mode,
        target_weights={ids[i]: round(final_list[i], 8) for i in range(len(ids))},
        raw_weights={ids[i]: round(raw_list[i], 8) for i in range(len(ids))},
        cash_weight=round(cash_weight, 8),
        gross_exposure=round(gross_exp, 8),
        net_exposure=round(net_exp, 8),
        drawdown_scale_factor=round(dd_scale, 6),
        binding_constraints=binding,
        sector_exposures=sector_exp,
        turnover=turnover,
        one_way_buy_turnover=buy_turnover,
        portfolio_ex_ante_vol=port_vol,
        marginal_risk_contribution=mrc,
        risk_contribution_pct=rc_pct,
        equilibrium_returns=eq_returns,
        posterior_returns=post_returns,
        uncertainty_shrinkage=shrinkage,
        warnings=warnings,
    )


__all__ = ["size_portfolio"]
