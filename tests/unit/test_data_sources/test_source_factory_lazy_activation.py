"""Unit tests for lazy source registration, on-demand activation, and shared probing."""

from __future__ import annotations

import ast
import asyncio
import json
import subprocess
import sys
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock, Mock, patch

import pytest

from data_sources.source_factory import DataSourceFactory, get_data_source_factory
import data_sources.source_factory as source_factory_mod
import data_sources.source_registry as source_registry_mod
from data_sources.source_registry import (
    SOURCE_CLASS_SPECS,
    ProviderProbeCoordinator,
    load_source_class,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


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


class _FakeSource:
    def __init__(
        self,
        name: str,
        *,
        fail_init: bool = False,
        probe_fn: Any = None,
        init_delay: float = 0.0,
        daily_rows: List[Dict[str, Any]] | None = None,
        factors: List[Dict[str, Any]] | None = None,
    ) -> None:
        self.name = name
        self.fail_init = fail_init
        self.init_delay = init_delay
        self.init_calls = 0
        self.close_calls = 0
        self.supported_exchanges: List[str] = []
        self.supported_regions: List[str] = []
        self.instrument_types_supported: List[str] = []
        self._daily_rows = daily_rows if daily_rows is not None else []
        self._factors = factors
        if probe_fn is not None:
            self._test_akshare_connection = probe_fn

    async def initialize(self) -> None:
        self.init_calls += 1
        if self.init_delay:
            await asyncio.sleep(self.init_delay)
        if hasattr(self, "_test_akshare_connection"):
            ok = await self._test_akshare_connection()
            if not ok:
                raise RuntimeError(f"{self.name} probe failed")
        if self.fail_init:
            raise RuntimeError(f"{self.name} init failed")

    async def close(self) -> None:
        self.close_calls += 1

    async def get_daily_data(self, *_args: Any, **_kwargs: Any) -> List[Dict[str, Any]]:
        return list(self._daily_rows)

    async def get_adjustment_factors(self, *_args: Any, **_kwargs: Any) -> List[Dict[str, Any]] | None:
        return self._factors

    async def get_instrument_list(self, *_args: Any, **_kwargs: Any) -> List[Dict[str, Any]]:
        return []


def _sample_config() -> Dict[str, Any]:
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
            "exchange_official": {
                "enabled": True,
                "exchanges_supported": ["a_stock"],
                "instrument_types_supported": ["stock"],
            },
            "akshare": {"enabled": True, "exchanges_supported": ["a_stock", "hk_stock", "us_stock"]},
            "yfinance": {"enabled": True, "exchanges_supported": ["hk_stock", "us_stock"]},
            "tushare": {"enabled": False, "exchanges_supported": ["a_stock"]},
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
            "instrument_list": {
                "a_stock": ["exchange_official", "baostock"],
                "hk_stock": ["akshare"],
            },
            "calendar": {
                "a_stock": ["baostock"],
                "hk_stock": ["akshare"],
            },
            "factor": {
                "SSE": {"primary": "akshare", "validator": "tdx_xdxr", "fallback": "baostock"},
                "HKEX": {"primary": "akshare", "validator": None, "fallback": "yfinance"},
            },
        },
    }


def _make_factory(db_ops: Any = None) -> DataSourceFactory:
    if db_ops is None:
        db_ops = Mock()
        db_ops.get_trading_days = AsyncMock(return_value=[date(2026, 6, 16)])
        db_ops.get_next_trading_day = AsyncMock(return_value=date(2026, 6, 17))
        db_ops.get_previous_trading_day = AsyncMock(return_value=date(2026, 6, 15))
        db_ops.get_instruments_by_exchange = AsyncMock(return_value=[])
    factory = DataSourceFactory(db_ops)
    factory.config = _FakeConfig(_sample_config())
    return factory


@pytest.mark.unit
class TestSourceRegistryLazyImports:
    def test_registry_declares_all_supported_concrete_sources(self):
        expected = {
            "pytdx",
            "pytdxdata",
            "baostock",
            "akshare",
            "yfinance",
            "tushare",
            "tencent",
            "cnindex",
            "csindex",
            "exchange_official",
            "hkex_official",
        }
        assert expected.issubset(set(SOURCE_CLASS_SPECS.keys()))

    def test_factory_and_registry_have_no_top_level_heavy_imports(self):
        forbidden = {
            "akshare",
            "yfinance",
            "baostock",
            "pytdx",
            "pytdxdata",
            "requests",
            "proxy_patch_bootstrap",
            "data_sources.yfinance_source",
            "data_sources.akshare_source",
            "data_sources.tushare_source",
            "data_sources.baostock_source",
            "data_sources.tdx_source",
            "data_sources.pytdxdata_source",
            "data_sources.tencent_source",
            "data_sources.official_index_source",
            "data_sources.a_share_official_stock_master",
            "data_sources.hkex_calendar_source",
        }
        for rel_path in ("data_sources/source_factory.py", "data_sources/source_registry.py"):
            tree = ast.parse((REPO_ROOT / rel_path).read_text(encoding="utf-8"))
            for node in tree.body:
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert alias.name.split(".")[0] not in forbidden, f"{rel_path}: {alias.name}"
                        assert alias.name not in forbidden, f"{rel_path}: {alias.name}"
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert node.module not in forbidden, f"{rel_path}: {node.module}"
                    assert node.module.split(".")[0] not in forbidden, f"{rel_path}: {node.module}"

    def test_subprocess_import_source_registry_loads_no_heavy_libs(self):
        code = (
            "import json, sys; "
            "import data_sources.source_registry; "
            "heavy = [m for m in ('akshare','yfinance','baostock','pytdx','requests','proxy_patch_bootstrap') if m in sys.modules]; "
            "print(json.dumps(heavy))"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=True,
        )
        loaded = json.loads(proc.stdout.strip().splitlines()[-1])
        assert loaded == []

    def test_subprocess_import_source_factory_loads_no_heavy_libs(self):
        # Stub database.operations only to isolate Task 2.1's module-import
        # singleton side effect (database/operations.py:10239 -> research.providers).
        # source_factory.py itself must import zero akshare/yfinance/baostock/pytdx/requests.
        code = (
            "import json, sys, types; "
            "ops = types.ModuleType('database.operations'); "
            "ops.DatabaseOperations = type('DatabaseOperations', (), {}); "
            "db = types.ModuleType('database'); "
            "db.__path__ = []; "
            "models = types.ModuleType('database.models'); "
            "models.Instrument = object; models.DailyQuote = object; models.TradingCalendar = object; "
            "sys.modules['database'] = db; "
            "sys.modules['database.operations'] = ops; "
            "sys.modules['database.models'] = models; "
            "import data_sources.source_factory; "
            "heavy = [m for m in ('akshare','yfinance','baostock','pytdx','requests','proxy_patch_bootstrap') if m in sys.modules]; "
            "print(json.dumps(heavy))"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=True,
        )
        loaded = json.loads(proc.stdout.strip().splitlines()[-1])
        assert loaded == []

    def test_load_source_class_installs_proxy_patch_only_for_akshare(self):
        fake_mod = Mock(AkShareSource=object(), HKEXOfficialCalendarSource=object())
        with (
            patch("data_sources.source_registry.ensure_proxy_patch_for_source") as patch_hook,
            patch("data_sources.source_registry.importlib.import_module", return_value=fake_mod) as imp,
        ):
            cls_ak = load_source_class("akshare")
            cls_hk = load_source_class("hkex_official")
            cls_unknown = load_source_class("does_not_exist")

        assert cls_ak is fake_mod.AkShareSource
        assert cls_hk is fake_mod.HKEXOfficialCalendarSource
        assert cls_unknown is None
        assert [c.args[0] for c in patch_hook.call_args_list] == ["akshare", "hkex_official"]
        assert [c.args[0] for c in imp.call_args_list] == [
            "data_sources.akshare_source",
            "data_sources.hkex_calendar_source",
        ]

    def test_ensure_proxy_patch_skips_non_proxy_sources(self):
        with patch("proxy_patch_bootstrap.install_akshare_proxy_patch") as installer:
            source_registry_mod.ensure_proxy_patch_for_source("hkex_official")
            installer.assert_not_called()
            source_registry_mod.ensure_proxy_patch_for_source("akshare")
            installer.assert_called_once_with(required=False)


@pytest.mark.unit
class TestLazyRegistrationAndOnDemandActivation:
    @pytest.mark.asyncio
    async def test_initialize_defaults_to_pure_memory_registration(self):
        factory = _make_factory()
        factory._create_source_instance = Mock(side_effect=AssertionError("should not instantiate"))

        t0 = time.perf_counter()
        await factory.initialize()
        elapsed = time.perf_counter() - t0

        assert elapsed < 0.5
        assert factory.sources == {}
        assert set(factory.get_available_sources()) == {
            "pytdx_a_stock",
            "baostock_a_stock",
            "exchange_official_a_stock",
            "akshare_a_stock",
            "akshare_hk_stock",
            "yfinance_hk_stock",
        }
        assert "SSE" in factory.factor_routes
        assert "HKEX" in factory.factor_routes
        assert factory._create_source_instance.call_count == 0

    @pytest.mark.asyncio
    async def test_get_data_source_factory_defaults_lazy_and_supports_eager_warmup(self):
        created: List[str] = []

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            created.append(instance_name)
            return _FakeSource(instance_name)

        source_factory_mod.data_source_factory = None
        try:
            with (
                patch.object(DataSourceFactory, "_create_source_instance", side_effect=fake_create),
                patch.object(source_factory_mod, "config_manager", _FakeConfig(_sample_config())),
            ):
                f1 = await get_data_source_factory(Mock())
                assert f1.sources == {}
                assert created == []

                f2 = await get_data_source_factory(Mock(), activate_eagerly=True)
                assert f2 is f1
                assert len(created) == 6
                assert len(f2.sources) == 6
        finally:
            source_factory_mod.data_source_factory = None

    @pytest.mark.asyncio
    async def test_ensure_source_ready_is_targeted_and_concurrently_idempotent(self):
        factory = _make_factory()
        created: Dict[str, _FakeSource] = {}

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            src = _FakeSource(instance_name, init_delay=0.02)
            created[instance_name] = src
            return src

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        s1, s2 = await asyncio.gather(
            factory.ensure_source_ready("pytdx", "a_stock"),
            factory.ensure_source_ready("pytdx", "a_stock"),
        )

        assert s1 is s2
        assert list(created.keys()) == ["pytdx_a_stock"]
        assert created["pytdx_a_stock"].init_calls == 1
        assert list(factory.sources.keys()) == ["pytdx_a_stock"]

        await factory.close_all()
        assert created["pytdx_a_stock"].close_calls == 1

    @pytest.mark.asyncio
    async def test_daily_data_activates_only_target_route_sources(self):
        factory = _make_factory()
        created: List[str] = []

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            created.append(instance_name)
            rows = (
                [
                    {
                        "time": datetime(2026, 6, 16),
                        "instrument_id": "600000.SH",
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.8,
                        "close": 10.2,
                    }
                ]
                if source_name == "pytdx"
                else []
            )
            return _FakeSource(instance_name, daily_rows=rows)

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        rows = await factory.get_daily_data(
            "SSE", "600000.SH", "600000", datetime(2026, 6, 16), datetime(2026, 6, 16)
        )
        assert len(rows) == 1
        assert "pytdx_a_stock" in created
        assert "akshare_hk_stock" not in created
        assert "yfinance_hk_stock" not in created
        assert "exchange_official_a_stock" not in created

    @pytest.mark.asyncio
    async def test_cached_instrument_list_and_calendar_reads_wake_zero_sources(self):
        from utils.date_utils import get_shanghai_time

        db_ops = Mock()
        now_sh = get_shanghai_time()
        db_ops.get_instruments_by_exchange = AsyncMock(
            return_value=[
                {
                    "instrument_id": f"60{i:04d}.SH",
                    "symbol": f"60{i:04d}",
                    "name": f"S{i}",
                    "exchange": "SSE",
                    "type": "stock",
                    "updated_at": now_sh,
                }
                for i in range(105)
            ]
        )
        db_ops.get_trading_days = AsyncMock(return_value=[date(2026, 6, 16)])
        db_ops.get_next_trading_day = AsyncMock(return_value=date(2026, 6, 17))
        db_ops.get_previous_trading_day = AsyncMock(return_value=date(2026, 6, 15))

        factory = _make_factory(db_ops)
        factory._create_source_instance = Mock(side_effect=AssertionError("must stay lazy"))
        await factory.initialize()

        instruments = await factory.get_instrument_list("SSE", force_refresh=False)
        assert len(instruments) == 105
        assert await factory.get_trading_days("SSE", date(2026, 6, 1), date(2026, 6, 30)) == [date(2026, 6, 16)]
        assert await factory.get_next_trading_day("SSE", date(2026, 6, 16)) == date(2026, 6, 17)
        assert await factory.get_previous_trading_day("SSE", date(2026, 6, 16)) == date(2026, 6, 15)
        assert factory.sources == {}

    @pytest.mark.asyncio
    async def test_factor_fallback_stays_lazy_when_primary_returns_empty_list(self):
        factory = _make_factory()
        created: List[str] = []

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            created.append(instance_name)
            return _FakeSource(instance_name, factors=[] if source_name == "akshare" else [{"factor": 1.1}])

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        factors = await factory.get_adjustment_factors(
            "HKEX", "00700.HK", "00700", datetime(2026, 1, 1), datetime(2026, 6, 1)
        )
        assert factors == []
        assert created == ["akshare_hk_stock"]

    @pytest.mark.asyncio
    async def test_factor_fallback_activates_lazily_when_primary_returns_none(self):
        factory = _make_factory()
        created: List[str] = []

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            created.append(instance_name)
            return _FakeSource(instance_name, factors=None if source_name == "akshare" else [{"factor": 1.1}])

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        factors = await factory.get_adjustment_factors(
            "HKEX", "00700.HK", "00700", datetime(2026, 1, 1), datetime(2026, 6, 1)
        )
        assert factors == [{"factor": 1.1}]
        assert created == ["akshare_hk_stock", "yfinance_hk_stock"]


@pytest.mark.unit
class TestSharedProviderProbeAndCircuitBreaking:
    @pytest.mark.asyncio
    async def test_provider_probe_coordinator_dedupes_concurrent_and_caches_failure(self):
        coordinator = ProviderProbeCoordinator(default_ttl_seconds=60.0, default_cooldown_seconds=60.0)
        calls = 0

        async def ok_probe() -> bool:
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.02)
            return True

        r1, r2 = await asyncio.gather(
            coordinator.probe_provider("akshare", ok_probe),
            coordinator.probe_provider("akshare", ok_probe),
        )
        assert calls == 1
        assert {r1[1], r2[1]} == {False, True}
        assert r1[0] is True and r2[0] is True

        coordinator.invalidate("akshare")
        fail_calls = 0

        async def fail_probe() -> bool:
            nonlocal fail_calls
            fail_calls += 1
            return False

        f1 = await coordinator.probe_provider("akshare", fail_probe)
        f2 = await coordinator.probe_provider("akshare", fail_probe)
        assert fail_calls == 1
        assert f1[0] is False and f1[1] is False
        assert f2[0] is False and f2[1] is True
        assert coordinator.is_in_cooldown("akshare") is True

    @pytest.mark.asyncio
    async def test_akshare_a_and_hk_share_single_underlying_probe(self):
        factory = _make_factory()
        probe_calls = 0

        async def shared_underlying_probe() -> bool:
            nonlocal probe_calls
            probe_calls += 1
            await asyncio.sleep(0.02)
            return True

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            return _FakeSource(
                instance_name,
                probe_fn=shared_underlying_probe if source_name == "akshare" else None,
            )

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        ak_a, ak_hk = await asyncio.gather(
            factory.ensure_source_ready("akshare", "a_stock"),
            factory.ensure_source_ready("akshare", "hk_stock"),
        )

        assert ak_a is not None and ak_hk is not None
        assert probe_calls == 1
        states = [
            factory.get_source_activation_state("akshare_a_stock"),
            factory.get_source_activation_state("akshare_hk_stock"),
        ]
        assert all(st is not None and st.status == "ready" for st in states)
        assert sum(1 for st in states if st and st.probe_reused) == 1

    @pytest.mark.asyncio
    async def test_shared_probe_failure_isolates_akshare_without_blocking_healthy_sources(self):
        factory = _make_factory()
        probe_calls = 0

        async def failing_probe() -> bool:
            nonlocal probe_calls
            probe_calls += 1
            return False

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            return _FakeSource(
                instance_name,
                probe_fn=failing_probe if source_name == "akshare" else None,
            )

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize(activate_eagerly=True)

        assert probe_calls == 1
        assert "akshare_a_stock" not in factory.sources
        assert "akshare_hk_stock" not in factory.sources
        assert factory.get_source_activation_state("akshare_a_stock").status == "failed"
        assert factory.get_source_activation_state("akshare_hk_stock").status == "failed"
        assert factory.get_source_activation_state("akshare_hk_stock").probe_reused is True

        # Healthy sibling sources in both regions remain active.
        assert "pytdx_a_stock" in factory.sources
        assert "baostock_a_stock" in factory.sources
        assert "yfinance_hk_stock" in factory.sources

        # Cooldown prevents re-probing on immediate retry.
        retry = await factory.ensure_source_ready("akshare", "a_stock")
        assert retry is None
        assert probe_calls == 1

    @pytest.mark.asyncio
    async def test_single_source_activation_failure_does_not_affect_siblings(self):
        factory = _make_factory()
        attempts = {"pytdx": 0}

        def fake_create(source_name: str, instance_name: str, *_args: Any) -> _FakeSource:
            if source_name == "pytdx":
                attempts["pytdx"] += 1
                return _FakeSource(instance_name, fail_init=True)
            return _FakeSource(instance_name)

        factory._create_source_instance = Mock(side_effect=fake_create)
        await factory.initialize()

        ready = await factory.ensure_region_sources_ready("a_stock")
        ready_names = {src.name for src in ready}
        assert "pytdx_a_stock" not in ready_names
        assert {"baostock_a_stock", "exchange_official_a_stock", "akshare_a_stock"} <= ready_names

        # Circuit breaker suppresses immediate retry until cooldown expires or force=True.
        assert await factory.ensure_source_ready("pytdx", "a_stock") is None
        assert attempts["pytdx"] == 1
        assert await factory.ensure_source_ready("pytdx", "a_stock", force=True) is None
        assert attempts["pytdx"] == 2
