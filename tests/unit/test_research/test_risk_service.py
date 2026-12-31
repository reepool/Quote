import pandas as pd
import pytest

from research.risk_service import ResearchRiskService


def test_risk_service_builds_snapshot_from_quotes_and_financials():
    service = ResearchRiskService({"benchmark_instrument_id": "000300.SH"})
    times = pd.date_range("2026-01-01", periods=90, freq="B")
    quotes = pd.DataFrame(
        {
            "time": times,
            "close": [100 + i * 0.6 for i in range(len(times))],
            "amount": [2.5e8 + i * 1e6 for i in range(len(times))],
            "turnover": [1.2 + (i % 5) * 0.1 for i in range(len(times))],
        }
    )
    benchmark_quotes = pd.DataFrame(
        {
            "time": times,
            "close": [4000 + i * 8 for i in range(len(times))],
        }
    )

    snapshot = service.build_snapshot(
        quotes,
        {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        {
            "report_period": "2025-12-31",
            "total_assets": 1200.0,
            "total_liabilities": 280.0,
            "current_assets": 420.0,
            "current_liabilities": 200.0,
            "operating_cf": 260.0,
            "net_income": 220.0,
        },
        benchmark_quotes=benchmark_quotes,
        negative_event_count_30d=1,
    )

    assert snapshot is not None
    assert snapshot.volatility_20d is not None
    assert snapshot.beta_60d is not None
    assert snapshot.risk_level in {"low", "medium", "high"}
    assert snapshot.negative_event_count_30d == 1


def test_risk_beta_uses_common_price_endpoints_when_stock_has_missing_days():
    service = ResearchRiskService({"beta_window": 60})
    dates = pd.date_range("2026-01-01", periods=82, freq="D")
    benchmark_close = [100.0]
    for index in range(1, len(dates)):
        benchmark_close.append(benchmark_close[-1] * (1 + (0.001 if index % 3 else -0.002)))
    benchmark = pd.DataFrame({"time": dates, "close": benchmark_close})
    stock = benchmark.drop(index=[index for index in range(1, len(dates), 4)]).reset_index(drop=True)

    assert service._beta(stock, benchmark, 60) == pytest.approx(1.0, abs=1e-10)

