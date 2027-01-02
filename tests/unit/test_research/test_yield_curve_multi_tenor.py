"""Offline unit tests for multi-tenor China Treasury yield curve and AAA credit spreads."""

from __future__ import annotations

import sys
import types
from datetime import date

import pytest

from research.risk_free_rate_sync import (
    CHINA_YIELD_CURVE_SERIES,
    RiskFreeRateSyncService,
    _iter_date_chunks,
    fetch_bond_china_yield_multi_tenor,
)


class _InMemoryRateStorage:
    def __init__(self) -> None:
        self.series: dict[str, dict] = {}
        self.observations: dict[tuple[str, str], dict] = {}

    def list_risk_free_rate_series(self):
        return [dict(v) for v in self.series.values()]

    def upsert_risk_free_rate_series(self, meta: dict) -> None:
        self.series[meta["series_id"]] = dict(meta)

    def upsert_risk_free_rate_observations(self, series_id: str, rows: list[dict]) -> int:
        for row in rows:
            self.observations[(series_id, row["observation_date"])] = dict(row)
        return len(rows)


def test_china_yield_curve_series_contains_all_8_tenors() -> None:
    expected = {
        "china_treasury_1y",
        "china_treasury_2y",
        "china_treasury_3y",
        "china_treasury_5y",
        "china_treasury_10y",
        "china_treasury_30y",
        "china_aaa_mtn_3y",
        "china_aaa_mtn_5y",
    }
    assert set(CHINA_YIELD_CURVE_SERIES.keys()) == expected


def test_bond_china_yield_chunks_windows_at_most_360_days(monkeypatch: pytest.MonkeyPatch) -> None:
    chunks = _iter_date_chunks(date(2024, 1, 1), date(2026, 1, 10))
    assert len(chunks) >= 3
    for s, e in chunks:
        assert (e - s).days <= 360

    calls = []

    class _FakeDF:
        empty = False
        columns = ["曲线名称", "日期", "1年", "3年", "5年"]

        def iterrows(self):
            rows = [
                {"曲线名称": "中债国债收益率曲线", "日期": calls[-1][0], "1年": 1.35, "3年": 1.50, "5年": 1.65},
                {"曲线名称": "中债中短期票据收益率曲线(AAA)", "日期": calls[-1][0], "1年": 1.85, "3年": 2.05, "5年": 2.25},
            ]
            for idx, r in enumerate(rows):
                yield idx, r

    fake_ak = types.SimpleNamespace(
        bond_china_yield=lambda start_date, end_date: (calls.append((start_date, end_date)) or _FakeDF())
    )
    monkeypatch.setitem(sys.modules, "akshare", fake_ak)

    result = fetch_bond_china_yield_multi_tenor(start_date="2024-01-01", end_date="2026-01-10")
    assert len(calls) == len(chunks)
    assert "china_treasury_1y" in result
    assert "china_treasury_3y" in result
    assert "china_aaa_mtn_3y" in result
    assert "china_aaa_mtn_5y" in result
    assert len(result["china_treasury_1y"]) == len(chunks)


def test_sync_yield_curve_writes_all_8_tenors_and_degrades_gracefully() -> None:
    storage = _InMemoryRateStorage()
    svc = RiskFreeRateSyncService(storage)

    def fake_zh_us():
        return {
            "china_treasury_2y": [{"observation_date": "2026-04-10", "value": 1.40}],
            "china_treasury_5y": [{"observation_date": "2026-04-10", "value": 1.58}],
            "china_treasury_10y": [{"observation_date": "2026-04-10", "value": 1.82}],
            "china_treasury_30y": [{"observation_date": "2026-04-10", "value": 2.10}],
        }

    def fake_china_bond(start_date, end_date, lookback_days):
        return {
            "china_treasury_1y": [{"observation_date": "2026-04-10", "value": 1.28}],
            "china_treasury_3y": [{"observation_date": "2026-04-10", "value": 1.48}],
            "china_aaa_mtn_3y": [{"observation_date": "2026-04-10", "value": 1.98}],
            "china_aaa_mtn_5y": [{"observation_date": "2026-04-10", "value": 2.18}],
        }

    res = svc.sync_yield_curve(
        data_as_of="2026-04-10T18:00:00+08:00",
        include_multi_tenor=True,
        multi_tenor_fetcher=fake_zh_us,
        china_bond_fetcher=fake_china_bond,
    )
    assert res["status"] == "ok"
    assert res["series_id"] == "china_treasury_10y"
    assert res["written"] == 1
    assert res["latest_value"] == pytest.approx(1.82)
    assert res["total_written"] == 8
    assert len(res["multi_tenor_series"]) == 8
    assert len(storage.series) == 8

    # Graceful degradation when secondary bond_china_yield fails
    def failing_china_bond(start_date, end_date, lookback_days):
        raise RuntimeError("chinabond timeout")

    storage2 = _InMemoryRateStorage()
    res_deg = RiskFreeRateSyncService(storage2).sync_yield_curve(
        data_as_of="2026-04-10T18:00:00+08:00",
        include_multi_tenor=True,
        multi_tenor_fetcher=fake_zh_us,
        china_bond_fetcher=failing_china_bond,
    )
    assert res_deg["status"] == "ok"
    assert res_deg["written"] == 1
    assert res_deg["total_written"] == 4
    assert "china_treasury_10y" in storage2.series


def test_sync_yield_curve_false_delegates_to_backward_compat_sync() -> None:
    storage = _InMemoryRateStorage()
    svc = RiskFreeRateSyncService(
        storage,
        fetcher=lambda: [{"observation_date": "2026-04-10", "value": 1.80}],
    )
    res = svc.sync_yield_curve(
        data_as_of="2026-04-10T18:00:00+08:00",
        include_multi_tenor=False,
    )
    assert res["series_id"] == "china_treasury_10y"
    assert res["written"] == 1
    assert "multi_tenor_series" not in res
