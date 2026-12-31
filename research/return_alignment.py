"""Shared price-return alignment for benchmark-based research metrics."""

from __future__ import annotations

import pandas as pd


def _prices(quotes: pd.DataFrame, output_column: str) -> pd.DataFrame:
    if quotes is None or quotes.empty or "time" not in quotes.columns:
        return pd.DataFrame(columns=["time", output_column])
    frame = quotes.copy()
    price_column = "close" if "close" in frame.columns else "close_index"
    if price_column not in frame.columns:
        return pd.DataFrame(columns=["time", output_column])
    frame["time"] = pd.to_datetime(frame["time"], errors="coerce")
    frame[output_column] = pd.to_numeric(frame[price_column], errors="coerce")
    return (
        frame.dropna(subset=["time", output_column])
        .sort_values("time")
        .drop_duplicates("time", keep="last")[["time", output_column]]
    )


def prepare_return_frame(quotes: pd.DataFrame, suffix: str) -> pd.DataFrame:
    """Calculate a single series' returns for diagnostics and compatibility."""
    prices = _prices(quotes, f"close_{suffix}")
    if prices.empty:
        return pd.DataFrame(columns=["time", f"ret_{suffix}"])
    prices[f"ret_{suffix}"] = prices[f"close_{suffix}"].pct_change()
    return prices[["time", f"ret_{suffix}"]].dropna()


def prepare_common_return_frame(
    stock_quotes: pd.DataFrame, benchmark_quotes: pd.DataFrame
) -> pd.DataFrame:
    """Calculate both returns from identical common-date price endpoints."""

    common = _prices(stock_quotes, "close_stock").merge(
        _prices(benchmark_quotes, "close_benchmark"), on="time", how="inner"
    )
    if common.empty:
        return pd.DataFrame(columns=["time", "ret_stock", "ret_benchmark"])
    common["ret_stock"] = common["close_stock"].pct_change()
    common["ret_benchmark"] = common["close_benchmark"].pct_change()
    return common[["time", "ret_stock", "ret_benchmark"]].dropna()


__all__ = ["prepare_common_return_frame", "prepare_return_frame"]
