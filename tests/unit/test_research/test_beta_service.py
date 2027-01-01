import pandas as pd
import pytest

from research.beta_service import (
    ResearchBetaService,
    compute_relevered_beta,
    compute_unlevered_beta,
    student_t_two_tailed_p_value,
)


def _quotes(start: str, stock_returns: list[float]) -> pd.DataFrame:
    values = [100.0]
    for item in stock_returns:
        values.append(values[-1] * (1.0 + item))
    return pd.DataFrame(
        [
            {"time": day.date().isoformat(), "close": value}
            for day, value in zip(pd.date_range(start, periods=len(values), freq="D"), values)
        ]
    )


def test_beta_service_calculates_beta_and_diagnostics():
    service = ResearchBetaService({"min_observations_floor": 2})
    benchmark_returns = [0.01, -0.02, 0.03, 0.01, -0.01]
    stock_returns = [item * 1.5 for item in benchmark_returns]

    result = service.build_result(
        stock_quotes=_quotes("2026-01-01", stock_returns),
        benchmark_quotes=_quotes("2026-01-01", benchmark_returns),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
            "benchmark_name": "沪深300",
        },
        window_days=5,
        stock_adjustment="qfq",
        benchmark_adjustment="none",
    )

    assert result.status == "success"
    assert round(result.beta, 6) == 1.5
    assert result.observation_count == 5
    assert result.stock_adjustment == "qfq"
    assert result.benchmark_adjustment == "none"
    assert result.correlation > 0.99
    assert result.r_squared > 0.99
    assert result.residual_volatility < 1e-12
    assert result.tracking_error is not None
    assert result.standard_error_beta is not None
    assert result.t_stat_beta is not None
    assert result.p_value_beta is not None
    assert result.quality_flag == "high"
    assert result.interpretation_flags == []
    assert result.details_json["p_value_method"] == "student_t"
    assert result.details_json["raw_beta"] == pytest.approx(result.beta, abs=1e-12)


def test_beta_service_marks_low_quality_when_explanatory_power_is_low():
    service = ResearchBetaService({"min_observations_floor": 4})

    result = service.build_result(
        stock_quotes=_quotes("2026-01-01", [0.05, -0.04, 0.03, -0.02, 0.01, -0.03]),
        benchmark_quotes=_quotes("2026-01-01", [0.01, 0.01, -0.01, -0.01, 0.01, -0.01]),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
        window_days=6,
    )

    assert result.status == "success"
    assert result.quality_flag in {"low", "medium"}
    assert result.interpretation_flags


def test_beta_service_build_results_uses_default_windows():
    service = ResearchBetaService({"windows": [3, 5], "min_observations_floor": 2})
    benchmark_returns = [0.01, -0.02, 0.03, 0.01, -0.01]
    stock_returns = [item * 1.2 for item in benchmark_returns]

    results = service.build_results(
        stock_quotes=_quotes("2026-01-01", stock_returns),
        benchmark_quotes=_quotes("2026-01-01", benchmark_returns),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
    )

    assert [item.window_days for item in results] == [3, 5]
    assert all(item.status == "success" for item in results)


def test_beta_service_reports_insufficient_observations():
    service = ResearchBetaService({"min_observations_floor": 4})

    result = service.build_result(
        stock_quotes=_quotes("2026-01-01", [0.01, 0.02]),
        benchmark_quotes=_quotes("2026-01-01", [0.01, 0.02]),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
        window_days=5,
    )

    assert result.status == "unavailable"
    assert result.missing_reason == "insufficient_aligned_observations"
    assert result.observation_count == 2


def test_beta_service_reports_zero_benchmark_variance():
    service = ResearchBetaService({"min_observations_floor": 2})

    result = service.build_result(
        stock_quotes=_quotes("2026-01-01", [0.01, 0.02, 0.03]),
        benchmark_quotes=_quotes("2026-01-01", [0.0, 0.0, 0.0]),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
        window_days=3,
    )

    assert result.status == "unavailable"
    assert result.missing_reason == "benchmark_return_variance_not_available"


def test_beta_uses_common_price_endpoints_when_stock_has_missing_days():
    service = ResearchBetaService({"min_observation_ratio": 0.8, "min_observations_floor": 40})
    dates = pd.date_range("2026-01-01", periods=81, freq="D")
    benchmark_close = [100.0]
    for index in range(1, len(dates)):
        benchmark_close.append(benchmark_close[-1] * (1 + (0.001 if index % 3 else -0.002)))
    benchmark = pd.DataFrame({"time": dates, "close": benchmark_close})
    stock = benchmark.drop(index=[index for index in range(1, len(dates), 4)]).reset_index(drop=True)

    result = service.build_result(
        stock_quotes=stock,
        benchmark_quotes=benchmark,
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={"benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH"},
        window_days=60,
    )

    assert result.status == "success"
    assert result.beta == pytest.approx(1.0, abs=1e-10)
    assert result.details_json["stock_return_count"] == 60
    assert result.details_json["benchmark_return_count"] == 80
    assert result.details_json["aligned_observation_count"] == 60


def test_beta_service_reports_missing_benchmark_quotes():
    service = ResearchBetaService()

    result = service.build_result(
        stock_quotes=_quotes("2026-01-01", [0.01, 0.02, 0.03]),
        benchmark_quotes=None,
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
        window_days=3,
    )

    assert result.status == "unavailable"
    assert result.missing_reason == "benchmark_quotes_not_available"


def test_beta_service_aligns_dates_before_calculation():
    service = ResearchBetaService({"min_observations_floor": 2, "min_observation_ratio": 0.5})
    stock_quotes = _quotes("2026-01-01", [0.02, 0.04, 0.06, 0.08])
    benchmark_quotes = _quotes("2026-01-03", [0.01, 0.02, 0.03, 0.04])

    result = service.build_result(
        stock_quotes=stock_quotes,
        benchmark_quotes=benchmark_quotes,
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={
            "benchmark_family": "market_default",
            "benchmark_instrument_id": "000300.SH",
        },
        window_days=3,
    )

    assert result.status == "success"
    assert result.observation_count == 2
    assert result.window_start == "2026-01-04"


def test_beta_v2_adjustments_downside_beta_and_hamada_helpers():
    benchmark_returns = [0.02, -0.03, 0.015, -0.025, 0.03, -0.015, 0.01, -0.02, 0.025, -0.01]
    stock_returns = [r * 1.4 if r >= 0 else r * 1.8 for r in benchmark_returns]
    service = ResearchBetaService({"min_observations_floor": 4, "min_downside_observations": 3})

    raw_res = service.build_result(
        stock_quotes=_quotes("2026-01-01", stock_returns),
        benchmark_quotes=_quotes("2026-01-01", benchmark_returns),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={"benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH"},
        window_days=10,
        adjustment_method="raw",
    )
    blume_res = service.build_result(
        stock_quotes=_quotes("2026-01-01", stock_returns),
        benchmark_quotes=_quotes("2026-01-01", benchmark_returns),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={"benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH"},
        window_days=10,
        adjustment_method="blume",
    )
    vasicek_res = service.build_result(
        stock_quotes=_quotes("2026-01-01", stock_returns),
        benchmark_quotes=_quotes("2026-01-01", benchmark_returns),
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        benchmark={"benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH"},
        window_days=10,
        adjustment_method="vasicek",
    )

    assert raw_res.details_json["p_value_method"] == "student_t"
    assert raw_res.details_json["downside_beta"] == pytest.approx(1.8, abs=1e-6)
    assert raw_res.details_json["downside_observation_count"] == 5
    assert blume_res.beta == pytest.approx(0.67 * raw_res.beta + 0.33, abs=1e-10)
    assert blume_res.details_json["raw_beta"] == pytest.approx(raw_res.beta, abs=1e-10)
    assert vasicek_res.details_json["adjustment_method"] == "vasicek"
    assert min(raw_res.beta, 1.0) <= vasicek_res.beta <= max(raw_res.beta, 1.0)

    # Exact Student-t sanity: df=10, t=2.228139 -> two-tailed p ≈ 0.05
    assert student_t_two_tailed_p_value(2.228139, 10) == pytest.approx(0.05, abs=1e-3)

    # Hamada unlever/relever round-trip
    beta_u = compute_unlevered_beta(1.35, debt_to_equity=0.5, tax_rate=0.25)
    assert beta_u == pytest.approx(1.35 / 1.375, abs=1e-12)
    assert compute_relevered_beta(beta_u, debt_to_equity=0.5, tax_rate=0.25) == pytest.approx(1.35, abs=1e-12)


@pytest.mark.asyncio
async def test_beta_routing_guards_non_a_share_and_uses_pit_industry():
    from datetime import date
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService

    called_as_of = {}

    class FakeStorage:
        def get_industry_membership_as_of(self, instrument_id, as_of_date, **kwargs):
            called_as_of["args"] = (instrument_id, as_of_date)
            return {
                "taxonomy_system": "sw",
                "taxonomy_version": "sw_2021",
                "sw_l2_name": "白酒Ⅱ",
                "sw_l2_index_code": "801125.SI",
            }

        def get_industry_membership(self, *args, **kwargs):
            raise AssertionError("Should not read current membership for historical as_of_date")

    svc = CompanyAndAnalyticsReadService(
        db_ops=SimpleNamespace(get_daily_data=AsyncMock(return_value=None)),
        research_storage_provider=lambda: FakeStorage(),
        research_config=SimpleNamespace(
            modules={
                "beta": {
                    "enabled": True,
                    "benchmarks": {"market_broad": [{"instrument_id": "000300.SH", "name": "沪深300"}]},
                    "board_benchmark_rules": [],
                }
            }
        ),
    )

    hk_benchmarks = await svc._resolve_research_beta_benchmarks(
        {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX"},
        benchmark_family="market_default",
        benchmark_instrument_id=None,
    )
    assert hk_benchmarks[0]["benchmark_instrument_id"] == ""
    assert "000300.SH" not in str(hk_benchmarks)

    ind_benchmarks = await svc._resolve_research_beta_benchmarks(
        {"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        benchmark_family="industry_sw_l2",
        benchmark_instrument_id=None,
        as_of_date=date(2025, 6, 30),
    )
    assert called_as_of["args"] == ("600519.SH", "2025-06-30")
    assert ind_benchmarks[0]["benchmark_instrument_id"] == "801125.SI"
    assert ind_benchmarks[0]["selection_rule"] == "historical_pit_sw_l2_membership"
