"""
Benchmark-aware on-demand beta calculation helpers for research APIs (v2).
"""

from __future__ import annotations

import hashlib
import json
import math
from copy import deepcopy
from typing import Any, Dict, List, Optional

import pandas as pd

from .providers.base import BetaResult
from .return_alignment import prepare_common_return_frame, prepare_return_frame


DEFAULT_BETA_PARAMETERS: Dict[str, Any] = {
    "windows": [60, 120, 252],
    "min_observation_ratio": 0.8,
    "min_observations_floor": 40,
    "stock_adjustment": "qfq",
    "benchmark_adjustment": "none",
    "annualization_days": 252,
    "adjustment_method": "raw",
    "vasicek_prior_beta": 1.0,
    "vasicek_prior_variance": 0.25,
    "min_downside_observations": 5,
}

VALID_ADJUSTMENT_METHODS = frozenset({"raw", "blume", "vasicek"})


def compute_unlevered_beta(
    levered_beta: float,
    debt_to_equity: float,
    tax_rate: float = 0.25,
) -> float:
    """Compute Hamada unlevered (asset) beta: ``beta_u = beta_l / (1 + (1 - T) * D/E)``."""
    beta_l = float(levered_beta)
    d_e = float(debt_to_equity)
    t = float(tax_rate)
    if not (math.isfinite(beta_l) and math.isfinite(d_e) and math.isfinite(t)):
        raise ValueError("Hamada beta inputs must be finite")
    if d_e < 0:
        raise ValueError("debt_to_equity must be non-negative")
    if t < 0 or t >= 1:
        raise ValueError("tax_rate must be in [0, 1)")
    denom = 1.0 + (1.0 - t) * d_e
    if denom <= 0:
        raise ValueError("Hamada denominator must be positive")
    return float(beta_l / denom)


def compute_relevered_beta(
    unlevered_beta: float,
    debt_to_equity: float,
    tax_rate: float = 0.25,
) -> float:
    """Compute Hamada relevered (equity) beta: ``beta_l = beta_u * (1 + (1 - T) * D/E)``."""
    beta_u = float(unlevered_beta)
    d_e = float(debt_to_equity)
    t = float(tax_rate)
    if not (math.isfinite(beta_u) and math.isfinite(d_e) and math.isfinite(t)):
        raise ValueError("Hamada beta inputs must be finite")
    if d_e < 0:
        raise ValueError("debt_to_equity must be non-negative")
    if t < 0 or t >= 1:
        raise ValueError("tax_rate must be in [0, 1)")
    return float(beta_u * (1.0 + (1.0 - t) * d_e))


def _betacf(a: float, b: float, x: float) -> float:
    """Evaluate continued fraction for regularized incomplete beta (Lentz's algorithm)."""
    max_iter = 200
    eps = 3.0e-12
    fpmin = 1.0e-30
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def _regularized_incomplete_beta(x: float, a: float, b: float) -> float:
    """Compute regularized incomplete beta function ``I_x(a, b)`` for ``0 <= x <= 1``."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    ln_bt = (
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    bt = math.exp(ln_bt)
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def student_t_two_tailed_p_value(t_stat: float, df: int) -> Optional[float]:
    """Compute exact two-tailed Student-t p-value without requiring scipy."""
    if df <= 0 or not math.isfinite(float(t_stat)):
        return None
    t_abs = abs(float(t_stat))
    if t_abs == 0.0:
        return 1.0
    try:
        from scipy.stats import t as student_t  # type: ignore[import-not-found]

        return float(2.0 * student_t.sf(t_abs, df))
    except ImportError:
        x = df / (df + t_abs * t_abs)
        p_val = _regularized_incomplete_beta(x, 0.5 * df, 0.5)
        return float(min(max(p_val, 0.0), 1.0))


class ResearchBetaService:
    """Build benchmark-aware beta results from local return series."""

    calc_method = "beta_ols_daily_return"
    calc_version = "beta_on_demand.v2"

    def __init__(self, parameters: Optional[Dict[str, Any]] = None):
        merged = deepcopy(DEFAULT_BETA_PARAMETERS)
        self._deep_update(merged, parameters or {})
        self.parameters = merged

    def build_results(
        self,
        *,
        stock_quotes: pd.DataFrame,
        benchmark_quotes: Optional[pd.DataFrame],
        instrument: Dict[str, Any],
        benchmark: Dict[str, Any],
        windows: Optional[List[int]] = None,
        stock_adjustment: Optional[str] = None,
        benchmark_adjustment: Optional[str] = None,
        adjustment_method: Optional[str] = None,
    ) -> List[BetaResult]:
        """Build beta results for all requested windows."""
        target_windows = windows or list(self.parameters.get("windows", [60, 120, 252]))
        return [
            self.build_result(
                stock_quotes=stock_quotes,
                benchmark_quotes=benchmark_quotes,
                instrument=instrument,
                benchmark=benchmark,
                window_days=int(window),
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                adjustment_method=adjustment_method,
            )
            for window in target_windows
        ]

    def build_result(
        self,
        *,
        stock_quotes: pd.DataFrame,
        benchmark_quotes: Optional[pd.DataFrame],
        instrument: Dict[str, Any],
        benchmark: Dict[str, Any],
        window_days: int,
        stock_adjustment: Optional[str] = None,
        benchmark_adjustment: Optional[str] = None,
        adjustment_method: Optional[str] = None,
    ) -> BetaResult:
        """Build one beta result for one benchmark/window."""
        stock_adjustment = stock_adjustment or str(
            self.parameters.get("stock_adjustment", "qfq")
        )
        benchmark_adjustment = benchmark_adjustment or str(
            self.parameters.get("benchmark_adjustment", "none")
        )
        resolved_adj_method = str(
            adjustment_method or self.parameters.get("adjustment_method", "raw")
        ).strip().lower()
        if resolved_adj_method not in VALID_ADJUSTMENT_METHODS:
            raise ValueError(
                f"adjustment_method must be one of {sorted(VALID_ADJUSTMENT_METHODS)}"
            )
        parameter_hash = self._build_parameter_hash(
            {
                "window_days": int(window_days),
                "stock_adjustment": stock_adjustment,
                "benchmark_adjustment": benchmark_adjustment,
                "adjustment_method": resolved_adj_method,
                "calc_method": self.calc_method,
                "calc_version": self.calc_version,
                "min_observation_ratio": self.parameters.get("min_observation_ratio"),
                "min_observations_floor": self.parameters.get("min_observations_floor"),
            }
        )
        min_observations = self._min_observations(window_days)

        if stock_quotes is None or stock_quotes.empty:
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="stock_quotes_not_available",
                details={
                    "stock_quote_rows": 0,
                    "benchmark_quote_rows": (
                        0 if benchmark_quotes is None else int(len(benchmark_quotes))
                    ),
                },
            )
        if benchmark_quotes is None or benchmark_quotes.empty:
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="benchmark_quotes_not_available",
                details={
                    "stock_quote_rows": int(len(stock_quotes)),
                    "benchmark_quote_rows": 0,
                },
            )

        stock_returns = prepare_return_frame(stock_quotes, "stock")
        benchmark_returns = prepare_return_frame(benchmark_quotes, "benchmark")
        merged = prepare_common_return_frame(stock_quotes, benchmark_quotes)
        if merged.empty:
            if stock_returns.empty:
                missing_reason = "stock_returns_not_available"
            elif benchmark_returns.empty:
                missing_reason = "benchmark_returns_not_available"
            else:
                missing_reason = "aligned_returns_not_available"
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason=missing_reason,
                details={
                    "stock_quote_rows": int(len(stock_quotes)),
                    "benchmark_quote_rows": int(len(benchmark_quotes)),
                    "stock_return_count": int(len(stock_returns)),
                    "benchmark_return_count": int(len(benchmark_returns)),
                },
            )
        if len(merged) < min_observations:
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="insufficient_aligned_observations",
                observation_count=int(len(merged)),
                details={
                    "stock_quote_rows": int(len(stock_quotes)),
                    "benchmark_quote_rows": int(len(benchmark_quotes)),
                    "stock_return_count": int(len(stock_returns)),
                    "benchmark_return_count": int(len(benchmark_returns)),
                    "aligned_observation_count": int(len(merged)),
                },
            )

        sample = merged.tail(window_days)
        if len(sample) < min_observations:
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="insufficient_window_observations",
                observation_count=int(len(sample)),
            )

        benchmark_var = sample["ret_benchmark"].var(ddof=1)
        if benchmark_var is None or pd.isna(benchmark_var) or benchmark_var == 0:
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="benchmark_return_variance_not_available",
                observation_count=int(len(sample)),
            )

        covariance = sample["ret_stock"].cov(sample["ret_benchmark"])
        if covariance is None or pd.isna(covariance):
            return self._unavailable(
                instrument=instrument,
                benchmark=benchmark,
                window_days=window_days,
                min_observations=min_observations,
                stock_adjustment=stock_adjustment,
                benchmark_adjustment=benchmark_adjustment,
                parameter_hash=parameter_hash,
                missing_reason="covariance_not_available",
                observation_count=int(len(sample)),
            )

        raw_beta = float(covariance / benchmark_var)
        alpha = float(sample["ret_stock"].mean() - raw_beta * sample["ret_benchmark"].mean())
        correlation = sample["ret_stock"].corr(sample["ret_benchmark"])
        correlation_value = None if pd.isna(correlation) else float(correlation)
        r_squared = None if correlation_value is None else float(correlation_value ** 2)
        annualization_days = int(self.parameters.get("annualization_days", 252))
        stock_volatility = float(sample["ret_stock"].std(ddof=1) * math.sqrt(annualization_days))
        benchmark_volatility = float(
            sample["ret_benchmark"].std(ddof=1) * math.sqrt(annualization_days)
        )
        fitted = alpha + raw_beta * sample["ret_benchmark"]
        residual = sample["ret_stock"] - fitted
        active_return = sample["ret_stock"] - sample["ret_benchmark"]
        residual_volatility = float(residual.std(ddof=1) * math.sqrt(annualization_days))
        tracking_error = float(active_return.std(ddof=1) * math.sqrt(annualization_days))
        standard_error_beta = self._standard_error_beta(
            residual=residual,
            benchmark_return=sample["ret_benchmark"],
        )
        t_stat_beta = (
            None
            if standard_error_beta is None or standard_error_beta == 0
            else float(raw_beta / standard_error_beta)
        )
        df = int(len(sample)) - 2
        p_value_beta = (
            None
            if t_stat_beta is None
            else student_t_two_tailed_p_value(t_stat_beta, df)
        )
        blume_beta = float(0.67 * raw_beta + 0.33 * 1.0)
        vasicek_prior_beta = float(self.parameters.get("vasicek_prior_beta", 1.0))
        vasicek_prior_var = max(float(self.parameters.get("vasicek_prior_variance", 0.25)), 1e-12)
        if standard_error_beta is not None and math.isfinite(standard_error_beta):
            sample_var = standard_error_beta * standard_error_beta
            weight_prior = sample_var / (sample_var + vasicek_prior_var)
            vasicek_beta = float(weight_prior * vasicek_prior_beta + (1.0 - weight_prior) * raw_beta)
        else:
            vasicek_beta = raw_beta

        if resolved_adj_method == "blume":
            effective_beta = blume_beta
        elif resolved_adj_method == "vasicek":
            effective_beta = vasicek_beta
        else:
            effective_beta = raw_beta

        downside_beta, downside_count = self._compute_downside_beta(
            sample,
            min_downside_obs=int(self.parameters.get("min_downside_observations", 5)),
        )
        quality_flag, interpretation_flags = self._quality_assessment(
            r_squared=r_squared,
            p_value_beta=p_value_beta,
            observation_count=int(len(sample)),
            min_observations=min_observations,
            tracking_error=tracking_error,
            stock_volatility=stock_volatility,
        )
        as_of_date = pd.to_datetime(sample["time"].max()).date().isoformat()
        window_start = pd.to_datetime(sample["time"].min()).date().isoformat()

        return BetaResult(
            instrument_id=str(instrument.get("instrument_id", "")),
            symbol=str(instrument.get("symbol", "")),
            exchange=str(instrument.get("exchange", "")),
            as_of_date=as_of_date,
            benchmark_family=str(benchmark.get("benchmark_family", "custom")),
            benchmark_instrument_id=str(benchmark.get("benchmark_instrument_id", "")),
            benchmark_name=benchmark.get("benchmark_name"),
            window_days=int(window_days),
            status="success",
            missing_reason=None,
            beta=effective_beta,
            alpha=alpha,
            correlation=correlation_value,
            r_squared=r_squared,
            stock_volatility=stock_volatility,
            benchmark_volatility=benchmark_volatility,
            residual_volatility=residual_volatility,
            tracking_error=tracking_error,
            standard_error_beta=standard_error_beta,
            t_stat_beta=t_stat_beta,
            p_value_beta=p_value_beta,
            quality_flag=quality_flag,
            interpretation_flags=interpretation_flags,
            observation_count=int(len(sample)),
            min_observation_count=min_observations,
            window_start=window_start,
            window_end=as_of_date,
            stock_adjustment=stock_adjustment,
            benchmark_adjustment=benchmark_adjustment,
            calc_method=self.calc_method,
            calc_version=self.calc_version,
            parameter_hash=parameter_hash,
            details_json={
                "stock_quote_rows": int(len(stock_quotes)),
                "benchmark_quote_rows": int(len(benchmark_quotes)),
                "stock_return_count": int(len(stock_returns)),
                "benchmark_return_count": int(len(benchmark_returns)),
                "aligned_observation_count": int(len(merged)),
                "benchmark_selection_rule": benchmark.get("selection_rule"),
                "p_value_method": "student_t",
                "degrees_of_freedom": df,
                "raw_beta": raw_beta,
                "blume_beta": blume_beta,
                "vasicek_beta": vasicek_beta,
                "adjustment_method": resolved_adj_method,
                "downside_beta": downside_beta,
                "downside_observation_count": downside_count,
            },
        )

    @staticmethod
    def _compute_downside_beta(
        sample: pd.DataFrame,
        *,
        min_downside_obs: int = 5,
    ) -> tuple[Optional[float], int]:
        down = sample[sample["ret_benchmark"] < 0]
        count = int(len(down))
        if count < max(2, int(min_downside_obs)):
            return None, count
        down_var = down["ret_benchmark"].var(ddof=1)
        if down_var is None or pd.isna(down_var) or down_var == 0:
            return None, count
        down_cov = down["ret_stock"].cov(down["ret_benchmark"])
        if down_cov is None or pd.isna(down_cov):
            return None, count
        return float(down_cov / down_var), count

    def _min_observations(self, window_days: int) -> int:
        ratio = float(self.parameters.get("min_observation_ratio", 0.8))
        floor = int(self.parameters.get("min_observations_floor", 40))
        return min(int(window_days), max(int(math.ceil(window_days * ratio)), floor))

    @staticmethod
    def _standard_error_beta(
        *,
        residual: pd.Series,
        benchmark_return: pd.Series,
    ) -> Optional[float]:
        n = len(residual)
        if n <= 2:
            return None
        x = pd.to_numeric(benchmark_return, errors="coerce")
        e = pd.to_numeric(residual, errors="coerce")
        sxx = float(((x - x.mean()) ** 2).sum())
        if sxx <= 0:
            return None
        rss = float((e ** 2).sum())
        sigma2 = rss / (n - 2)
        if sigma2 < 0:
            return None
        return float(math.sqrt(sigma2 / sxx))

    @staticmethod
    def _normal_two_tailed_p_value(t_stat: float) -> float:
        return float(math.erfc(abs(float(t_stat)) / math.sqrt(2.0)))

    @staticmethod
    def _quality_assessment(
        *,
        r_squared: Optional[float],
        p_value_beta: Optional[float],
        observation_count: int,
        min_observations: int,
        tracking_error: Optional[float],
        stock_volatility: Optional[float],
    ) -> tuple[str, List[str]]:
        flags: List[str] = []
        r2 = 0.0 if r_squared is None else float(r_squared)
        p_value = 1.0 if p_value_beta is None else float(p_value_beta)

        if r2 < 0.2:
            flags.append("low_explanatory_power")
        elif r2 < 0.4:
            flags.append("moderate_explanatory_power")
        if p_value > 0.05:
            flags.append("beta_not_statistically_significant")
        if observation_count <= min_observations:
            flags.append("near_minimum_observation_count")
        if (
            tracking_error is not None
            and stock_volatility is not None
            and stock_volatility > 0
            and tracking_error / stock_volatility >= 0.75
        ):
            flags.append("active_risk_dominates")

        if r2 >= 0.5 and p_value <= 0.05:
            quality = "high"
        elif r2 >= 0.25 and p_value <= 0.10:
            quality = "medium"
        else:
            quality = "low"
        return quality, flags

    def _unavailable(
        self,
        *,
        instrument: Dict[str, Any],
        benchmark: Dict[str, Any],
        window_days: int,
        min_observations: int,
        stock_adjustment: str,
        benchmark_adjustment: str,
        parameter_hash: str,
        missing_reason: str,
        observation_count: int = 0,
        details: Optional[Dict[str, Any]] = None,
    ) -> BetaResult:
        return BetaResult(
            instrument_id=str(instrument.get("instrument_id", "")),
            symbol=str(instrument.get("symbol", "")),
            exchange=str(instrument.get("exchange", "")),
            as_of_date=str(benchmark.get("as_of_date") or ""),
            benchmark_family=str(benchmark.get("benchmark_family", "custom")),
            benchmark_instrument_id=str(benchmark.get("benchmark_instrument_id", "")),
            benchmark_name=benchmark.get("benchmark_name"),
            window_days=int(window_days),
            status="unavailable",
            missing_reason=missing_reason,
            observation_count=int(observation_count),
            min_observation_count=int(min_observations),
            quality_flag="unavailable",
            interpretation_flags=[missing_reason],
            stock_adjustment=stock_adjustment,
            benchmark_adjustment=benchmark_adjustment,
            calc_method=self.calc_method,
            calc_version=self.calc_version,
            parameter_hash=parameter_hash,
            details_json={
                **(details or {}),
                "benchmark_selection_rule": benchmark.get("selection_rule"),
            },
        )

    @staticmethod
    def _build_parameter_hash(payload: Dict[str, Any]) -> str:
        return hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]

    @staticmethod
    def _deep_update(target: Dict[str, Any], overrides: Dict[str, Any]) -> None:
        for key, value in overrides.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                ResearchBetaService._deep_update(target[key], value)
            else:
                target[key] = deepcopy(value)


__all__ = [
    "DEFAULT_BETA_PARAMETERS",
    "ResearchBetaService",
    "VALID_ADJUSTMENT_METHODS",
    "compute_relevered_beta",
    "compute_unlevered_beta",
    "student_t_two_tailed_p_value",
]
