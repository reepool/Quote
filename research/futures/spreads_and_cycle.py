"""Futures cycle diagnostics and spread computation services."""

from __future__ import annotations

import math

from datetime import (
    date,
    timedelta,
)
from statistics import median
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.models import FuturesCycleDiagnostic
from research.futures.policies import (
    _date_key,
    _float_or_none,
    _hash_payload,
    _stddev,
)
from research.futures.repository import FuturesStorageManager
from research.futures.universe import FuturesUniverseSelector


class FuturesDiagnosticsService:
    """Compute persisted diagnostics from local futures bars."""

    def __init__(self, storage: FuturesStorageManager, module_cfg: Optional[Dict[str, Any]] = None):
        self.storage = storage
        self.module_cfg = module_cfg or {}
        diagnostics_cfg = (module_cfg or {}).get("diagnostics", {})
        self.lookback_years = list(diagnostics_cfg.get("lookback_years") or [3, 5, 10])
        self.min_observation_ratio = float(diagnostics_cfg.get("min_observation_ratio", 0.7))
        self.trading_days_per_year = int(diagnostics_cfg.get("trading_days_per_year", 252))
        thresholds = diagnostics_cfg.get("cycle_state_thresholds") or {}
        self.thresholds = {
            "extreme_low": float(thresholds.get("extreme_low", 0.10)),
            "low": float(thresholds.get("low", 0.30)),
            "high": float(thresholds.get("high", 0.70)),
            "extreme_high": float(thresholds.get("extreme_high", 0.90)),
        }

    def refresh_series(self, series_id: str, *, as_of_date: Optional[str] = None) -> Dict[str, Any]:
        bars = self.storage.get_price_bars(series_id)
        diagnostics = self.compute(series_id, bars, as_of_date=as_of_date)
        written = self.storage.upsert_cycle_diagnostics(diagnostics)
        return {
            "status": "success" if diagnostics else "no_data",
            "series_id": series_id,
            "diagnostics_written": written,
        }

    def refresh_all(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        exchanges: Optional[Sequence[str]] = None,
        categories: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        series_types: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        universe_selector = FuturesUniverseSelector(self.module_cfg, self.storage)
        scope_selection = universe_selector.resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            exchanges=exchanges,
            categories=categories,
            instrument_ids=instrument_ids,
            series_ids=series_ids,
            series_types=series_types,
        )
        if scope_selection.blockers:
            return {
                "status": "blocked",
                "scope_selection": scope_selection.as_dict(),
                "series_count": 0,
                "diagnostics_written": 0,
                "blockers": scope_selection.blockers,
                "warnings": scope_selection.warnings,
                "series": [],
            }
        selected_series_ids = {item.upper() for item in scope_selection.series_ids}
        series = self.storage.list_series(active_only=True)
        series = [
            item for item in series
            if str(item.get("series_id") or "").upper() in selected_series_ids
        ]
        results = [self.refresh_series(item["series_id"]) for item in series]
        return {
            "status": "success",
            "scope_selection": scope_selection.as_dict(),
            "series_count": len(series),
            "diagnostics_written": sum(int(item.get("diagnostics_written", 0)) for item in results),
            "series": results,
        }

    def compute(
        self,
        series_id: str,
        bars: Sequence[Dict[str, Any]],
        *,
        as_of_date: Optional[str] = None,
    ) -> List[FuturesCycleDiagnostic]:
        clean = [
            {
                "trade_date": _date_key(row["trade_date"]),
                "close": _float_or_none(row.get("close")),
            }
            for row in bars
            if row.get("trade_date") and _float_or_none(row.get("close")) is not None
        ]
        clean.sort(key=lambda item: item["trade_date"])
        if not clean:
            return []
        latest_date = _date_key(as_of_date or clean[-1]["trade_date"])
        latest_price = clean[-1]["close"]
        diagnostics: List[FuturesCycleDiagnostic] = []
        for years in self.lookback_years:
            cutoff = date.fromisoformat(latest_date) - timedelta(days=int(years * 365.25))
            window = [row for row in clean if date.fromisoformat(row["trade_date"]) >= cutoff]
            prices = [float(row["close"]) for row in window]
            min_required = max(1, int(years * self.trading_days_per_year * self.min_observation_ratio))
            warnings: List[str] = []
            if len(prices) < min_required:
                warnings.append("insufficient_history")
                diagnostics.append(
                    FuturesCycleDiagnostic(
                        series_id=series_id,
                        as_of_date=latest_date,
                        lookback_years=years,
                        latest_price=latest_price,
                        mean_price=None,
                        median_price=None,
                        percentile=None,
                        mean_deviation_pct=None,
                        rolling_volatility=None,
                        window_high=max(prices) if prices else None,
                        window_low=min(prices) if prices else None,
                        drawdown_from_high=None,
                        distance_from_low=None,
                        cycle_state="insufficient_history",
                        history_coverage_ratio=round(len(prices) / min_required, 4),
                        observation_count=len(prices),
                        min_required_observations=min_required,
                        input_hash=_hash_payload(window),
                        warnings=warnings,
                    )
                )
                continue
            mean_price = sum(prices) / len(prices)
            median_price = median(prices)
            below_or_equal = sum(1 for value in prices if value <= float(latest_price or 0))
            percentile = below_or_equal / len(prices)
            window_high = max(prices)
            window_low = min(prices)
            returns = [
                (prices[index] / prices[index - 1]) - 1.0
                for index in range(1, len(prices))
                if prices[index - 1] not in (0, None)
            ]
            vol = _stddev(returns[-self.trading_days_per_year :]) * math.sqrt(self.trading_days_per_year) if returns else None
            cycle_state = self._cycle_state(percentile)
            diagnostics.append(
                FuturesCycleDiagnostic(
                    series_id=series_id,
                    as_of_date=latest_date,
                    lookback_years=years,
                    latest_price=latest_price,
                    mean_price=mean_price,
                    median_price=median_price,
                    percentile=percentile,
                    mean_deviation_pct=(float(latest_price or 0) / mean_price - 1.0) if mean_price else None,
                    rolling_volatility=vol,
                    window_high=window_high,
                    window_low=window_low,
                    drawdown_from_high=(float(latest_price or 0) / window_high - 1.0) if window_high else None,
                    distance_from_low=(float(latest_price or 0) / window_low - 1.0) if window_low else None,
                    cycle_state=cycle_state,
                    history_coverage_ratio=round(len(prices) / min_required, 4),
                    observation_count=len(prices),
                    min_required_observations=min_required,
                    input_hash=_hash_payload(window),
                    warnings=warnings,
                )
            )
        return diagnostics

    def _cycle_state(self, percentile: float) -> str:
        if percentile <= self.thresholds["extreme_low"]:
            return "extreme_low"
        if percentile <= self.thresholds["low"]:
            return "low"
        if percentile >= self.thresholds["extreme_high"]:
            return "extreme_high"
        if percentile >= self.thresholds["high"]:
            return "high"
        return "normal"


class FuturesSpreadService:
    def __init__(self, storage: FuturesStorageManager):
        self.storage = storage

    def recompute_all(self) -> Dict[str, Any]:
        definitions = self.storage.list_spread_definitions(active_only=True)
        total = 0
        results = []
        for definition in definitions:
            values = self._compute_definition(definition)
            written = self.storage.upsert_spread_values(values)
            total += written
            results.append({"spread_id": definition["spread_id"], "values_written": written})
        return {"status": "success", "spreads": results, "values_written": total}

    def _compute_definition(self, definition: Dict[str, Any]) -> List[Dict[str, Any]]:
        leg_maps: List[Dict[str, Dict[str, Any]]] = []
        for leg in definition.get("legs") or []:
            series_id = leg.get("series_id")
            if not series_id:
                return []
            bars = self.storage.get_price_bars(series_id)
            leg_maps.append({bar["trade_date"]: bar for bar in bars})
        if not leg_maps:
            return []
        common_dates = set(leg_maps[0])
        for mapping in leg_maps[1:]:
            common_dates &= set(mapping)
        values: List[Dict[str, Any]] = []
        for trade_date in sorted(common_dates):
            value = 0.0
            input_rows = []
            ok = True
            for leg, mapping in zip(definition.get("legs") or [], leg_maps):
                bar = mapping[trade_date]
                price = _float_or_none(bar.get("close"))
                if price is None:
                    ok = False
                    break
                weight = float(leg.get("weight", 1.0))
                multiplier = float(leg.get("multiplier", 1.0))
                value += price * weight * multiplier
                input_rows.append({"series_id": leg.get("series_id"), "close": price, "weight": weight})
            if ok:
                values.append(
                    {
                        "spread_id": definition["spread_id"],
                        "trade_date": trade_date,
                        "value": value,
                        "currency": definition.get("currency") or "CNY",
                        "unit": definition.get("unit") or "",
                        "calc_version": definition.get("formula_version") or "futures_spread.v1",
                        "input_hash": _hash_payload(input_rows),
                        "quality_flag": "ok",
                    }
                )
        return values
