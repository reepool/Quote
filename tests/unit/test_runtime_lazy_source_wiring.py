"""Targeted offline unit tests for Stage 0B sync-getter lazy source wiring.

Covers the 5 real call paths patched in Stage 0B:
1. ``DataSourceFactory.ensure_primary_source_ready(exchange)``
2. ``DataManager.download_single_instrument_data`` (data_manager.py L13783)
3. ``DataManager._tdx_factor_audit`` (data_manager.py L19682) and
   ``DataManager.rebuild_a_share_adjustment_factor_governance`` (L20055)
4. ``DataManager.backfill_tdx_xdxr_history`` (data_manager.py L37422)
5. ``scheduler.tasks._run_index_constituent_history_stage`` (scheduler/tasks.py L332)
"""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List
from unittest.mock import AsyncMock, Mock, patch

import pytest

from data_sources.source_factory import DataSourceFactory


class _FakeConfig:
    def __init__(self, payload: Dict[str, Any]) -> None:
        self._payload = payload

    def get(self, key: str, default: Any = None) -> Any:
        return self._payload.get(key, default)

    def get_nested(self, path: str, default: Any = None) -> Any:
        cur: Any = self._payload
        for part in path.split("."):
            if not isinstance(cur, dict) or part not in cur:
                return default
            cur = cur[part]
        return cur


class _FakeManagedSource:
    def __init__(self, name: str) -> None:
        self.name = name
        self.supported_exchanges: List[str] = []
        self.supported_regions: List[str] = []
        self.instrument_types_supported: List[str] = []
        self.factor_engine = object()
        self.init_calls = 0
        self.close_calls = 0
        self.get_adjustment_factors = AsyncMock(return_value=[])
        self.get_historical_index_constituents = AsyncMock(return_value=[])

    async def initialize(self) -> None:
        self.init_calls += 1

    async def close(self) -> None:
        self.close_calls += 1


def _sample_factory_config() -> Dict[str, Any]:
    return {
        "data_sources": {
            "a_stock": {"enabled": True},
            "hk_stock": {"enabled": True},
            "us_stock": {"enabled": False},
        },
        "data_sources_config": {
            "health_check_timeout_sec": 10,
            "pytdx": {"enabled": True, "exchanges_supported": ["a_stock"]},
            "baostock": {"enabled": True, "exchanges_supported": ["a_stock"]},
            "akshare": {"enabled": True, "exchanges_supported": ["a_stock", "hk_stock"]},
            "yfinance": {"enabled": True, "exchanges_supported": ["hk_stock"]},
        },
        "routing": {
            "daily": {
                "SSE": {"stock": ["pytdx", "baostock", "akshare"]},
                "HKEX": {"stock": ["akshare", "yfinance"]},
            },
            "daily_behavior": {
                "default": {
                    "stock": {
                        "skip_backup_on_empty_short_range": False,
                        "require_end_date_coverage": False,
                    }
                }
            },
            "instrument_list": {"a_stock": ["baostock"], "hk_stock": ["akshare"]},
            "calendar": {"a_stock": ["baostock"], "hk_stock": ["akshare"]},
            "factor": {
                "SSE": {"primary": "akshare", "validator": "tdx_xdxr", "fallback": "baostock"},
                "HKEX": {"primary": "akshare", "validator": None, "fallback": "yfinance"},
            },
        },
    }


def _make_bare_data_manager(source_factory: Any, db_ops: Any, data_config: Dict[str, Any] | None = None) -> Any:
    from data_manager import DataManager

    dm = object.__new__(DataManager)
    dm.source_factory = source_factory
    dm.db_ops = db_ops
    dm.data_config = data_config if data_config is not None else {}
    return dm


@pytest.mark.unit
class TestRuntimeLazySourceWiring:
    @pytest.mark.asyncio
    async def test_ensure_primary_source_ready_activates_target_region_and_returns_primary(self):
        db_ops = Mock()
        factory = DataSourceFactory(db_ops)
        factory.config = _FakeConfig(_sample_factory_config())
        created: List[str] = []

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeManagedSource:
            created.append(instance_name)
            return _FakeManagedSource(instance_name)

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        assert factory.sources == {}
        assert factory.get_primary_source("SSE") is None

        primary = await factory.ensure_primary_source_ready("SSE")

        assert primary is not None
        assert primary.name == "pytdx_a_stock"
        assert "pytdx_a_stock" in created
        assert "akshare_hk_stock" not in created
        assert "yfinance_hk_stock" not in created

    @pytest.mark.asyncio
    async def test_download_single_instrument_data_uses_ensure_primary_source_ready(self):
        primary_source = _FakeManagedSource("pytdx_a_stock")
        source_factory = Mock()
        source_factory.sources = {}
        source_factory.get_primary_source = Mock(return_value=None)
        source_factory.ensure_primary_source_ready = AsyncMock(return_value=primary_source)
        source_factory.get_trading_days = AsyncMock(return_value=[])

        db_ops = Mock()
        db_ops.get_existing_data_dates = AsyncMock(return_value=set())

        dm = _make_bare_data_manager(source_factory, db_ops)
        dm._supports_strict_equity_calendar = Mock(return_value=False)

        ok = await dm.download_single_instrument_data(
            "600000.SH",
            {"exchange": "SSE"},
            date(2026, 6, 16),
            date(2026, 6, 16),
        )

        assert ok is True
        source_factory.ensure_primary_source_ready.assert_awaited_once_with("SSE")
        source_factory.get_primary_source.assert_not_called()

    @pytest.mark.asyncio
    async def test_tdx_factor_audit_lazily_activates_pytdx_when_missing(self):
        from data_sources.tdx_factor_engine import TdxFactorEngine

        pytdx_source = _FakeManagedSource("pytdx_a_stock")
        source_factory = Mock()
        source_factory.factor_routes = {"SSE": {"validator_instance": TdxFactorEngine()}}
        source_factory._find_source_by_base_name = Mock(return_value=None)
        source_factory.ensure_source_ready = AsyncMock(return_value=pytdx_source)

        dm = _make_bare_data_manager(source_factory, Mock())

        await dm._tdx_factor_audit(
            "SSE",
            [
                {
                    "instrument_id": "600000.SH",
                    "symbol": "600000",
                    "start_date": date(2026, 6, 1),
                    "end_date": date(2026, 6, 2),
                }
            ],
            {"synced": 1},
        )

        source_factory._find_source_by_base_name.assert_called_once_with("pytdx")
        source_factory.ensure_source_ready.assert_awaited_once_with("pytdx")
        pytdx_source.get_adjustment_factors.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_rebuild_factor_governance_lazily_activates_normalized_source(self, tmp_path):
        source_factory = Mock()
        source_factory._find_source_by_base_name = Mock(return_value=None)
        source_factory.ensure_source_ready = AsyncMock(return_value=None)

        db_ops = Mock()
        db_ops.get_instruments_list = AsyncMock(
            return_value=[
                {
                    "instrument_id": "600000.SH",
                    "symbol": "600000",
                    "exchange": "SSE",
                    "listed_date": date(1999, 11, 10),
                    "delisted_date": None,
                }
            ]
        )
        db_ops.list_adjustment_factor_observations = AsyncMock(return_value=[])
        db_ops.list_adjustment_factor_instrument_statuses = AsyncMock(return_value=[])

        dm = _make_bare_data_manager(
            source_factory,
            db_ops,
            data_config={"data_dir": str(tmp_path)},
        )

        result = await dm.rebuild_a_share_adjustment_factor_governance(
            start_date=date(2026, 6, 1),
            end_date=date(2026, 6, 2),
            exchanges=["SSE"],
            instrument_ids=["600000.SH"],
            source="baostock",
            dry_run=False,
            resume=False,
        )

        assert result["status"] == "failed"
        assert result["errors"] == ["source unavailable: baostock"]
        source_factory._find_source_by_base_name.assert_called_once_with("baostock")
        source_factory.ensure_source_ready.assert_awaited_once_with("baostock")

    @pytest.mark.asyncio
    async def test_backfill_tdx_xdxr_history_lazily_activates_pytdx_when_missing(self):
        source_factory = Mock()
        source_factory._find_source_by_base_name = Mock(return_value=None)
        source_factory.ensure_source_ready = AsyncMock(return_value=None)

        dm = _make_bare_data_manager(source_factory, Mock())

        result = await dm.backfill_tdx_xdxr_history(
            exchanges=["SSE"],
            start_date=date(2026, 6, 1),
            end_date=date(2026, 6, 2),
            dry_run=True,
        )

        assert result["status"] == "failed"
        assert result["error"] == "pytdx XDXR source unavailable"
        source_factory._find_source_by_base_name.assert_called_once_with("pytdx")
        source_factory.ensure_source_ready.assert_awaited_once_with("pytdx")

    @pytest.mark.asyncio
    async def test_index_constituent_history_stage_lazily_reuses_factory_baostock(self, tmp_path):
        import scheduler.tasks as tasks_mod

        managed_source = _FakeManagedSource("baostock_a_stock")
        source_factory = Mock()
        source_factory.get_source_instance = Mock(return_value=None)
        source_factory.ensure_source_ready = AsyncMock(return_value=managed_source)

        fake_data_manager = Mock()
        fake_data_manager.source_factory = source_factory
        fake_data_manager.db_ops = Mock()
        fake_data_manager.db_ops.get_trading_calendar_records = AsyncMock(
            return_value=[{"date": date(2026, 6, 1), "is_trading_day": True}]
        )

        fake_config = _FakeConfig(
            {
                "data_sources_config": {
                    "baostock": {
                        "enabled": True,
                        "daily_request_safety_limit": 1000,
                        "usage_state_path": str(tmp_path / "usage.json"),
                        "session_lock_path": str(tmp_path / "session.lock"),
                    }
                }
            }
        )

        fake_governor = Mock()
        fake_governor.usage_snapshot = Mock(return_value={"count": 0, "usable": 100})

        fake_service = Mock()
        fake_service.build_plan = Mock(return_value={"plan": True})
        fake_service.dry_run = Mock(return_value={"blockers": [], "quota": {"usable": 100}})
        fake_service.run = AsyncMock(return_value={"stage": "index_composition", "status": "completed"})

        with (
            patch.object(tasks_mod, "config_manager", fake_config),
            patch.object(tasks_mod, "data_manager", fake_data_manager),
            patch.object(
                tasks_mod,
                "evaluate_calendar_coverage",
                return_value={"status": "ok", "missing_days": 0},
            ),
            patch.object(tasks_mod, "CoreIndexConstituentHistoryBackfill", return_value=fake_service),
            patch("data_sources.baostock_source.BaostockAccessGovernor", return_value=fake_governor),
            patch(
                "data_sources.baostock_source.BaostockSource",
                side_effect=AssertionError("must reuse factory-managed baostock source"),
            ) as orphan_ctor,
        ):
            stage_result = await tasks_mod._run_index_constituent_history_stage(
                start_date=date(2026, 6, 1),
                end_date=date(2026, 6, 1),
                index_instrument_ids=["000300.SH"],
                daily_request_reserve=0,
                sampling="latest",
                max_queries_per_run=10,
                checkpoint_path=str(tmp_path / "checkpoint.json"),
                dry_run=False,
                resume=False,
            )

        assert stage_result["status"] == "completed"
        source_factory.get_source_instance.assert_called_once_with("baostock", region="a_stock")
        source_factory.ensure_source_ready.assert_awaited_once_with("baostock", region="a_stock")
        orphan_ctor.assert_not_called()
        assert managed_source.init_calls == 1
        assert managed_source.close_calls == 0
        assert fake_service.fetcher == managed_source.get_historical_index_constituents
