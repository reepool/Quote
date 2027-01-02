"""Point-in-time empirical conditional event probability estimator."""

from __future__ import annotations

import math
import sqlite3
from bisect import bisect_right
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple


def _load_trading_dates(quotes_db_path: Optional[str], exchange: str = "SSE") -> List[str]:
    """Load sorted ISO trading dates from ``quotes.db::trading_calendar`` in read-only mode."""
    if not quotes_db_path:
        return []
    path = Path(quotes_db_path)
    if not path.is_file():
        return []
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True) as conn:
            has_tbl = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='trading_calendar'"
            ).fetchone()
            if not has_tbl:
                return []
            cols = {
                str(r[1])
                for r in conn.execute("PRAGMA table_info(trading_calendar)").fetchall()
            }
            if "date" not in cols or "is_trading_day" not in cols:
                return []
            if "exchange" in cols:
                rows = conn.execute(
                    "SELECT DISTINCT substr(date, 1, 10) FROM trading_calendar "
                    "WHERE UPPER(exchange) = ? AND is_trading_day = 1 "
                    "ORDER BY substr(date, 1, 10) ASC",
                    (str(exchange or "SSE").upper(),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT DISTINCT substr(date, 1, 10) FROM trading_calendar "
                    "WHERE is_trading_day = 1 "
                    "ORDER BY substr(date, 1, 10) ASC"
                ).fetchall()
            return [str(r[0])[:10] for r in rows if r and r[0]]
    except sqlite3.Error:
        return []

from .contracts import (
    ConditionalEventRequest,
    ConditionalEventResult,
    ConditionalStatsSummary,
    EventObservation,
)


def _parse_iso_date(value: str) -> date:
    return date.fromisoformat(str(value)[:10])


def norm_ppf_upper(confidence_level: float) -> float:
    """Compute exact two-sided normal critical value z_{1 - alpha/2} via erfc bisection."""
    if not (0.5 < confidence_level < 0.99999):
        raise ValueError("confidence_level must be in (0.5, 0.99999)")
    target = 0.5 + confidence_level / 2.0
    lo, hi = 0.0, 10.0
    sqrt2 = math.sqrt(2.0)
    for _ in range(70):
        mid = 0.5 * (lo + hi)
        cdf = 0.5 * math.erfc(-mid / sqrt2)
        if cdf < target:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def wilson_score_interval(
    successes: int,
    trials: int,
    *,
    confidence_level: float = 0.95,
) -> Tuple[Optional[float], Optional[float], float]:
    """Compute exact Wilson score confidence interval (ci_lower, ci_upper, z_critical)."""
    z = norm_ppf_upper(confidence_level)
    if trials <= 0:
        return None, None, z
    p_hat = successes / trials
    z2 = z * z
    denom = 1.0 + z2 / trials
    center = (p_hat + z2 / (2.0 * trials)) / denom
    variance_term = (p_hat * (1.0 - p_hat) / trials) + (z2 / (4.0 * trials * trials))
    half = (z / denom) * math.sqrt(max(0.0, variance_term))
    return max(0.0, center - half), min(1.0, center + half), z


def two_proportion_z_test(
    k1: int,
    n1: int,
    k2: int,
    n2: int,
) -> Tuple[Optional[float], Optional[float]]:
    """Two-tailed pooled two-proportion z-test comparing k1/n1 against k2/n2."""
    if n1 <= 0 or n2 <= 0:
        return None, None
    p1 = k1 / n1
    p2 = k2 / n2
    pooled = (k1 + k2) / (n1 + n2)
    if pooled <= 0.0 or pooled >= 1.0:
        return None, None
    se = math.sqrt(pooled * (1.0 - pooled) * (1.0 / n1 + 1.0 / n2))
    if se <= 0.0:
        return None, None
    z_stat = (p1 - p2) / se
    p_val = math.erfc(abs(z_stat) / math.sqrt(2.0))
    return z_stat, p_val


def _deduplicate_triggers(
    observations: List[EventObservation],
    min_separation_days: int,
) -> Tuple[List[EventObservation], int, int]:
    """Retain triggered observations separated by at least min_separation_days."""
    triggered = [obs for obs in observations if obs.condition_met]
    raw_count = len(triggered)
    if min_separation_days <= 0:
        return triggered, raw_count, 0
    accepted: List[EventObservation] = []
    last_date: Optional[date] = None
    for obs in triggered:
        ev_date = _parse_iso_date(obs.event_date)
        if last_date is None or (ev_date - last_date).days >= min_separation_days:
            accepted.append(obs)
            last_date = ev_date
    return accepted, raw_count, raw_count - len(accepted)


def _compute_stats(
    observations: List[EventObservation],
    *,
    min_separation_days: int,
    confidence_level: float,
    min_samples: int,
) -> ConditionalStatsSummary:
    total = len(observations)
    if total == 0:
        return ConditionalStatsSummary(statistically_reliable=False)

    non_cond = [obs for obs in observations if not obs.condition_met]
    effective, raw_count, dropped = _deduplicate_triggers(
        observations, min_separation_days
    )
    n_eff = len(effective)
    k_eff = sum(1 for obs in effective if obs.target_occurred)
    target_total = sum(1 for obs in observations if obs.target_occurred)
    base_rate = target_total / total

    cond_prob: Optional[float] = (k_eff / n_eff) if n_eff > 0 else None
    lift: Optional[float] = (
        (cond_prob / base_rate)
        if (cond_prob is not None and base_rate > 0.0)
        else None
    )
    ci_low, ci_high, _ = wilson_score_interval(
        k_eff, n_eff, confidence_level=confidence_level
    )

    if non_cond:
        k_non = sum(1 for obs in non_cond if obs.target_occurred)
        z_stat, p_val = two_proportion_z_test(k_eff, n_eff, k_non, len(non_cond))
    else:
        z_stat, p_val = None, None

    returns = [
        float(obs.forward_return)
        for obs in effective
        if obs.forward_return is not None
    ]
    avg_win: Optional[float] = None
    avg_loss: Optional[float] = None
    payoff_ratio: Optional[float] = None
    expectancy: Optional[float] = None
    if returns:
        wins = [r for r in returns if r > 0.0]
        losses = [abs(r) for r in returns if r < 0.0]
        if wins:
            avg_win = sum(wins) / len(wins)
        if losses:
            avg_loss = sum(losses) / len(losses)
        if avg_win is not None and avg_loss is not None and avg_loss > 0.0:
            payoff_ratio = avg_win / avg_loss
        expectancy = sum(returns) / len(returns)

    return ConditionalStatsSummary(
        total_observations=total,
        raw_condition_count=raw_count,
        effective_sample_size=n_eff,
        dropped_overlapping_events=dropped,
        condition_success_count=k_eff,
        base_rate=round(base_rate, 6),
        conditional_probability=round(cond_prob, 6) if cond_prob is not None else None,
        lift=round(lift, 6) if lift is not None else None,
        ci_lower=round(ci_low, 6) if ci_low is not None else None,
        ci_upper=round(ci_high, 6) if ci_high is not None else None,
        z_statistic=round(z_stat, 6) if z_stat is not None else None,
        p_value=round(p_val, 6) if p_val is not None else None,
        avg_win=round(avg_win, 6) if avg_win is not None else None,
        avg_loss=round(avg_loss, 6) if avg_loss is not None else None,
        payoff_ratio=round(payoff_ratio, 6) if payoff_ratio is not None else None,
        expectancy=round(expectancy, 6) if expectancy is not None else None,
        statistically_reliable=(n_eff >= min_samples),
    )


def estimate_conditional_probability(
    request: ConditionalEventRequest,
) -> ConditionalEventResult:
    """Estimate PIT conditional probability P(Target | Condition) with Wilson CI."""
    as_of_str = str(request.as_of_date)[:10]
    as_of = _parse_iso_date(as_of_str)
    min_sep = (
        request.min_separation_days
        if request.min_separation_days is not None
        else request.horizon_days
    )
    z_crit = norm_ppf_upper(request.confidence_level)

    pit_rows: List[Tuple[str, str, int, EventObservation]] = []
    excluded_future = 0
    excluded_missing_outcome = 0
    inferred_calendar_used = False
    inferred_trading_used = False
    unresolved_trading_horizon = False
    max_cutoff: Optional[str] = None
    trading_dates_cache: Optional[List[str]] = None

    def _get_trading_dates() -> List[str]:
        nonlocal trading_dates_cache
        if trading_dates_cache is None:
            if request.trading_dates is not None:
                trading_dates_cache = sorted({str(d)[:10] for d in request.trading_dates if d})
            else:
                trading_dates_cache = _load_trading_dates(request.quotes_db_path, request.exchange)
        return trading_dates_cache

    for idx, obs in enumerate(request.observations):
        ev_str = str(obs.event_date)[:10]
        ev_date = _parse_iso_date(ev_str)
        if obs.outcome_date:
            out_str = str(obs.outcome_date)[:10]
            out_date = _parse_iso_date(out_str)
        elif request.horizon_days == 0:
            out_str = ev_str
            out_date = ev_date
        elif request.horizon_unit == "calendar_days":
            out_date = ev_date + timedelta(days=int(request.horizon_days))
            out_str = out_date.isoformat()
            inferred_calendar_used = True
        else:
            cal = _get_trading_dates()
            target_idx = bisect_right(cal, ev_str) + int(request.horizon_days) - 1
            if cal and 0 <= target_idx < len(cal):
                out_str = cal[target_idx]
                out_date = _parse_iso_date(out_str)
                inferred_trading_used = True
            else:
                excluded_future += 1
                excluded_missing_outcome += 1
                unresolved_trading_horizon = True
                continue
        if ev_date > as_of or out_date > as_of:
            excluded_future += 1
            continue
        if max_cutoff is None or out_str > max_cutoff:
            max_cutoff = out_str
        pit_rows.append((ev_str, out_str, idx, obs))

    pit_rows.sort(key=lambda item: (item[0], item[1], item[2]))
    sorted_obs = [item[3] for item in pit_rows]

    summary = _compute_stats(
        sorted_obs,
        min_separation_days=min_sep,
        confidence_level=request.confidence_level,
        min_samples=request.min_samples,
    )

    warnings: List[str] = []
    if inferred_calendar_used:
        warnings.append("outcome_date_inferred_calendar_days")
    if inferred_trading_used:
        warnings.append("outcome_date_inferred_trading_calendar")
    if unresolved_trading_horizon:
        warnings.append("missing_outcome_date_excluded_unresolved_trading_horizon")
    if summary.effective_sample_size < request.min_samples:
        warnings.append("insufficient_sample_size")
    if excluded_future > 0:
        warnings.append(f"excluded_future_events:{excluded_future}")

    by_regime: Dict[str, ConditionalStatsSummary] = {}
    if request.include_regime_breakdown:
        grouped: Dict[str, List[EventObservation]] = {}
        for obs in sorted_obs:
            if obs.regime:
                grouped.setdefault(str(obs.regime), []).append(obs)
        for regime_name in sorted(grouped):
            by_regime[regime_name] = _compute_stats(
                grouped[regime_name],
                min_separation_days=min_sep,
                confidence_level=request.confidence_level,
                min_samples=request.min_samples,
            )

    return ConditionalEventResult(
        **summary.model_dump(),
        as_of_date=as_of_str,
        horizon_days=request.horizon_days,
        min_separation_days=min_sep,
        confidence_level=request.confidence_level,
        min_samples=request.min_samples,
        z_critical=round(z_crit, 6),
        excluded_future_events=excluded_future,
        excluded_missing_outcome_date=excluded_missing_outcome,
        data_available_cutoff=max_cutoff or as_of_str,
        by_regime=by_regime,
        warnings=warnings,
    )


__all__ = [
    "estimate_conditional_probability",
    "norm_ppf_upper",
    "two_proportion_z_test",
    "wilson_score_interval",
]
