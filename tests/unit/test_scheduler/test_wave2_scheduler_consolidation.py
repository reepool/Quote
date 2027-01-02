"""Offline tests for Wave 2 scheduler consolidation, config flags, and adapters."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scheduler.adapters import market_data as market_data_adapter
from scheduler.adapters import quotes as quotes_adapter
from scheduler.report_projector import report_projector

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_wave2_config_flags_and_legacy_rollout_untouched() -> None:
    data_cfg = json.loads((REPO_ROOT / "config" / "03_data.json").read_text(encoding="utf-8"))
    assert data_cfg["routing"]["daily"]["BSE"]["index"] == ["tencent", "akshare"]

    bench_cfg = json.loads((REPO_ROOT / "config" / "market_benchmarks.json").read_text(encoding="utf-8"))
    zz1000 = bench_cfg["benchmarks"]["000852.SH"]
    assert zz1000["csindex_constituent_enabled"] is True
    assert zz1000["minimum_members"] == 950
    assert zz1000["maximum_members"] == 1050

    sched_cfg = json.loads((REPO_ROOT / "config" / "05_scheduler.json").read_text(encoding="utf-8"))
    jobs = sched_cfg["scheduler_config"]["jobs"]
    assert jobs["risk_free_rate_sync"]["parameters"]["include_multi_tenor"] is True
    assert jobs["risk_free_rate_sync"]["parameters"]["run_on_main_loop"] is False

    macro_job = jobs["macro_prosperity_sync"]
    assert macro_job["enabled"] is True
    assert macro_job["manual_only"] is False
    assert macro_job["trigger"]["day_of_week"] == "sat"
    assert macro_job["trigger"]["hour"] == 10
    assert macro_job["trigger"]["minute"] == 30
    assert macro_job["parameters"]["run_on_main_loop"] is False

    weekly = jobs["weekly_data_maintenance"]
    assert weekly["parameters"]["sync_csindex_constituents"] is True

    # Ensure legacy backtest_data_rollout.json stages remain disabled
    rollout_cfg = json.loads((REPO_ROOT / "config" / "backtest_data_rollout.json").read_text(encoding="utf-8"))
    assert all(stage.get("enabled") is False for stage in rollout_cfg["stages"].values())


@pytest.mark.asyncio
async def test_market_data_adapter_risk_free_multi_tenor_and_macro_sync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = []

    async def fake_rfr(**kwargs):
        calls.append(("rfr", kwargs))
        return {"status": "ok", "series_id": "china_treasury_10y", "fetched": 10, "written": 10}

    async def fake_macro(**kwargs):
        calls.append(("macro", kwargs))
        return {
            "status": "ok",
            "series_synced": 8,
            "total_fetched": 80,
            "total_inserted": 80,
            "total_updated": 0,
            "total_unchanged": 0,
            "failed_series": [],
        }

    def fake_target(service_name: str, method_name: str):
        if service_name == "industry_orchestration_service" and method_name == "sync_risk_free_rate":
            return fake_rfr
        if service_name == "industry_orchestration_service" and method_name == "sync_macro_prosperity":
            return fake_macro
        raise AssertionError(f"unexpected target: {service_name}.{method_name}")

    monkeypatch.setattr(market_data_adapter, "_domain_task_target", fake_target)

    class _Harness(market_data_adapter.MarketDataAdapterMixin):
        def __init__(self) -> None:
            self._active_tasks = set()
            self.reports = []

        async def _send_task_report(self, report_data, report_type, task_name, job_config=None):
            self.reports.append((report_type, task_name, report_data))

    harness = _Harness()
    assert await harness.risk_free_rate_sync(data_as_of="2026-04-10", include_multi_tenor=False) is True
    assert calls[-1] == ("rfr", {"data_as_of": "2026-04-10"})

    assert await harness.risk_free_rate_sync(
        data_as_of="2026-04-10", include_multi_tenor=True, lookback_days=45
    ) is True
    assert calls[-1] == (
        "rfr",
        {"data_as_of": "2026-04-10", "include_multi_tenor": True, "lookback_days": 45},
    )

    assert await harness.macro_prosperity_sync(data_as_of="2026-04-11") is True
    assert calls[-1] == ("macro", {"data_as_of": "2026-04-11", "series_ids": None})
    assert "宏观景气度 PIT 序列同步" in report_projector.format_text(
        "macro_prosperity_sync",
        {"status": "ok", "series_synced": 8, "total_fetched": 80, "total_inserted": 80},
    )


@pytest.mark.asyncio
async def test_weekly_data_maintenance_runs_csindex_constituent_sync_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    invoked = []

    import research.backtest_data.csindex_constituent_sync as cs_mod

    monkeypatch.setattr(
        cs_mod,
        "sync_csindex_constituents",
        lambda db_path: (invoked.append(db_path) or {"status": "success", "indexes_processed": 1, "snapshots_inserted": 2, "snapshots_unchanged": 0}),
    )

    class _FakeCache:
        async def clear_expired_data(self):
            return None

        async def _cleanup_expired(self):
            return None

    class _FakeCM:
        quote_cache = _FakeCache()
        general_cache = _FakeCache()

    class _FakeDB:
        async def get_database_statistics(self):
            return {}

    class _FakeDM:
        db_ops = _FakeDB()

    monkeypatch.setattr(quotes_adapter, "get_cache_manager", lambda: _FakeCM())
    monkeypatch.setattr(quotes_adapter, "get_data_manager", lambda: _FakeDM())
    monkeypatch.setattr(quotes_adapter, "get_quote_database_path", lambda: Path("fake_quotes.db"))

    class _Harness(quotes_adapter.QuoteTasksAdapterMixin):
        def __init__(self) -> None:
            self.telegram_enabled = False
            self.reports = []

        async def _send_task_report(self, report_data, report_type, task_name, job_config=None):
            self.reports.append(report_data)

    harness = _Harness()
    ok = await harness.weekly_data_maintenance(
        backup_database=False,
        cleanup_old_logs=False,
        optimize_database=False,
        validate_data_integrity=False,
        sync_adjustment_factors=False,
        sync_security_state_intervals=False,
        sync_csindex_constituents=True,
    )
    assert ok is True
    assert invoked == [Path("fake_quotes.db")]
    names = [item["task_name"] for item in harness.reports[0]["maintenance_tasks"]]
    assert "CSIndex官方成分股与权重同步" in names
