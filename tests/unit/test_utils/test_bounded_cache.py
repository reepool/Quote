"""Offline unit tests for BoundedTTLCache and Stage 4B cache/CORS hardening."""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from utils.bounded_cache import BoundedTTLCache
from utils.native_runtime_supervisor import (
    NativeRuntimePolicy,
    NativeRuntimeSupervisor,
)


class _FakeClock:
    """Deterministic monotonic clock for TTL and sweep tests."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


# ---------------------------------------------------------------------------
# BoundedTTLCache core behavior
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_bounded_ttl_cache_lru_eviction_and_max_entries():
    cache = BoundedTTLCache(max_entries=3, ttl_seconds=60.0)
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)

    # Touch "a" so "b" becomes the least-recently-used key.
    assert cache.get("a") == 1
    assert cache.get("missing", "fallback") == "fallback"

    # Updating an existing key must not evict live peers.
    cache.set("c", 30)
    assert len(cache) == 3

    cache.set("d", 4)
    assert len(cache) == 3
    assert "b" not in cache
    assert cache.get("a") == 1
    assert cache.get("c") == 30
    assert cache.get("d") == 4

    stats = cache.stats()
    assert stats["entries"] == 3
    assert stats["max_entries"] == 3
    assert stats["hits"] == 4
    assert stats["misses"] == 1
    assert stats["evictions"] == 1
    assert stats["expirations"] == 0


@pytest.mark.unit
def test_bounded_ttl_cache_zero_max_entries_and_validation():
    zero_cache = BoundedTTLCache(max_entries=0, ttl_seconds=10.0)
    zero_cache.set("k", "v")
    assert len(zero_cache) == 0
    assert zero_cache.get("k") is None
    assert zero_cache.stats()["evictions"] == 1

    with pytest.raises(ValueError):
        BoundedTTLCache(max_entries=-1)
    with pytest.raises(ValueError):
        BoundedTTLCache(ttl_seconds=-0.1)
    with pytest.raises(ValueError):
        BoundedTTLCache(max_bytes=-1)


@pytest.mark.unit
def test_bounded_ttl_cache_max_bytes_enforcement_and_oversized_item():
    cache = BoundedTTLCache(
        max_entries=10,
        ttl_seconds=None,
        max_bytes=10,
        size_estimator=len,
    )
    cache.set("a", b"1234")
    cache.set("b", b"5678")
    assert cache.stats()["approx_bytes"] == 8

    # Adding 4 bytes pushes total to 12 > 10, so LRU key "a" is evicted.
    cache.set("c", b"9012")
    assert "a" not in cache
    assert cache.stats()["approx_bytes"] == 8
    assert cache.stats()["approx_bytes"] <= 10
    assert cache.stats()["evictions"] == 1

    # Single entry larger than max_bytes must never leave approx_bytes > max_bytes.
    cache.set("huge", b"x" * 11)
    assert "huge" not in cache
    assert cache.stats()["approx_bytes"] <= 10
    assert cache.stats()["evictions"] == 2


@pytest.mark.unit
def test_bounded_ttl_cache_ttl_expiration_and_active_sweep():
    clock = _FakeClock()
    cache = BoundedTTLCache(
        max_entries=10,
        ttl_seconds=10.0,
        clock=clock,
        sweep_every_writes=3,
    )
    cache.set("short", "v1", ttl_seconds=5.0)
    cache.set("default", "v2")
    assert len(cache) == 2

    clock.advance(5.0)
    assert cache.get("short") is None
    assert cache.get("default") == "v2"
    assert cache.stats()["expirations"] == 1

    # Add entries with short TTL and trigger periodic active sweep on writes.
    cache.set("e1", 1, ttl_seconds=2.0)
    cache.set("e2", 2, ttl_seconds=2.0)
    clock.advance(3.0)
    cache.set("live", 3, ttl_seconds=30.0)
    assert "e1" not in cache
    assert "e2" not in cache
    assert cache.get("live") == 3

    # Explicit sweep_expired returns dropped count.
    cache.set("s1", 1, ttl_seconds=1.0)
    cache.set("s2", 2, ttl_seconds=1.0)
    clock.advance(1.5)
    dropped = cache.sweep_expired()
    assert dropped == 2
    assert cache.get("live") == 3


@pytest.mark.unit
def test_bounded_ttl_cache_dict_compatibility():
    clock = _FakeClock()
    cache = BoundedTTLCache(max_entries=5, ttl_seconds=30.0, clock=clock)

    cache["x"] = 10
    assert "x" in cache
    assert cache["x"] == 10
    assert cache.setdefault("x", 99) == 10
    assert cache.setdefault("y", 20) == 20
    assert list(cache) == ["x", "y"]
    assert cache.keys() == ["x", "y"]
    assert cache.values() == [10, 20]
    assert cache.items() == [("x", 10), ("y", 20)]

    assert cache.pop("x") == 10
    assert cache.pop("missing", "d") == "d"
    with pytest.raises(KeyError):
        cache.pop("missing")

    del cache["y"]
    with pytest.raises(KeyError):
        _ = cache["y"]

    cache["z"] = 30
    clock.advance(31.0)
    assert "z" not in cache
    with pytest.raises(KeyError):
        _ = cache["z"]
    assert cache.pop("z", "expired") == "expired"

    cache["m"] = 1
    cache.clear()
    assert len(cache) == 0
    assert cache.stats()["approx_bytes"] == 0


@pytest.mark.unit
def test_bounded_ttl_cache_thread_safety():
    cache = BoundedTTLCache(
        max_entries=32,
        ttl_seconds=60.0,
        max_bytes=1024,
        size_estimator=len,
    )
    errors: list[BaseException] = []

    def worker(worker_id: int) -> None:
        try:
            for idx in range(200):
                key = f"w{worker_id}:k{idx}"
                cache.set(key, f"val-{idx}".encode("ascii"))
                cache.get(key)
                if idx % 20 == 0:
                    cache.sweep_expired()
                assert len(cache) <= 32
        except BaseException as exc:  # pragma: no cover - captured for assertion
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    stats = cache.stats()
    assert stats["entries"] <= 32
    assert stats["approx_bytes"] <= 1024


# ---------------------------------------------------------------------------
# Service & middleware integration (offline)
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_corporate_action_read_service_factor_cache_bounded_and_compat():
    from corporate_actions.read_service import CorporateActionReadService

    svc = CorporateActionReadService(max_entries=2, ttl_seconds=60.0)
    assert isinstance(svc._factor_cache, BoundedTTLCache)
    for idx in range(5):
        svc._store_cache_entry(
            f"legacy:v1:0:60000{idx}.SH",
            float(idx),
            {"factors": []},
        )
    assert len(svc._factor_cache) == 2
    assert "legacy:v1:0:600003.SH" in svc._factor_cache
    assert "legacy:v1:0:600004.SH" in svc._factor_cache

    svc.invalidate_factor_cache("600003.SH")
    assert len(svc._factor_cache) == 1
    svc.invalidate_factor_cache()
    assert len(svc._factor_cache) == 0

    # External dict injection preserves shared reference compatibility.
    external = {}
    compat_svc = CorporateActionReadService(
        factor_cache=external,
        max_entries=2,
        ttl_seconds=60.0,
    )
    assert compat_svc._factor_cache is external
    compat_svc._store_cache_entry("k1", 1.0, {"factors": []})
    compat_svc._store_cache_entry("k2", 2.0, {"factors": []})
    compat_svc._store_cache_entry("k3", 3.0, {"factors": []})
    assert len(external) == 2


@pytest.mark.unit
def test_dcf_orchestration_service_run_cache_bounded_and_compat():
    from research.dcf_orchestration_service import DcfOrchestrationService

    cfg = SimpleNamespace(
        modules={
            "valuation": {
                "enabled": True,
                "dcf": {
                    "professional": {
                        "bounded_cache": {
                            "enabled": True,
                            "max_entries": 2,
                            "ttl_hours": 1,
                        }
                    }
                },
            }
        }
    )
    module_cfg = cfg.modules["valuation"]
    svc = DcfOrchestrationService(research_config=cfg)
    assert isinstance(svc._dcf_run_cache, BoundedTTLCache)
    for idx in range(5):
        svc._store_dcf_run_cache(
            f"k{idx}",
            {"instrument_id": f"60000{idx}.SH", "status": "ok"},
            module_cfg,
        )
    assert len(svc._dcf_run_cache) == 2
    hit = svc._get_dcf_run_cache("k4", module_cfg)
    assert hit is not None
    assert hit["cache_info"]["cache_hit"] is True
    assert hit["cache_info"]["entry_count"] == 2

    # External dict injection preserves shared reference compatibility.
    shared = {}
    compat_svc = DcfOrchestrationService(
        research_config=cfg,
        dcf_run_cache=shared,
    )
    assert compat_svc._dcf_run_cache is shared


@pytest.mark.unit
def test_rate_limit_middleware_high_cardinality_cap_and_expiry():
    from fastapi.responses import JSONResponse

    from api.middleware import RateLimitMiddleware

    clock = _FakeClock()
    mw = RateLimitMiddleware(
        app=lambda scope, receive, send: None,
        requests_per_minute=5,
        max_tracked_keys=5,
        window_seconds=10.0,
    )
    assert isinstance(mw.request_counts, BoundedTTLCache)
    mw.request_counts = BoundedTTLCache(
        max_entries=5,
        ttl_seconds=20.0,
        clock=clock,
        sweep_every_writes=2,
    )

    async def call_next(request):
        return JSONResponse({"ok": True})

    async def _run() -> None:
        for idx in range(25):
            req = SimpleNamespace(
                client=SimpleNamespace(host=f"10.0.0.{idx}"),
                url=SimpleNamespace(path="/api/v1/health"),
            )
            resp = await mw.dispatch(req, call_next)
            assert resp.status_code == 200
            assert len(mw.request_counts) <= 5
            assert isinstance(mw.request_counts, BoundedTTLCache)

        assert len(mw.request_counts) == 5
        clock.advance(25.0)
        dropped = mw.request_counts.sweep_expired()
        assert dropped == 5
        assert len(mw.request_counts) == 0

    asyncio.run(_run())


@pytest.mark.unit
def test_setup_cors_env_override_and_production_wildcard_stripping(monkeypatch):
    from api import middleware as mw_mod

    fake_app = Mock()
    fake_logger = Mock()
    monkeypatch.setattr(mw_mod, "api_logger", fake_logger)

    # 1. Production with mixed wildcard in QUOTE_API_CORS_ORIGINS strips '*' only.
    monkeypatch.setenv("QUOTE_API_CORS_ORIGINS", "https://a.example, *, https://b.example")
    prod_settings = SimpleNamespace(
        api=SimpleNamespace(cors_origins=["https://fallback.example"]),
        data=SimpleNamespace(env="production"),
    )
    monkeypatch.setattr(mw_mod.config_manager, "get_settings", lambda: prod_settings)
    mw_mod.setup_cors(fake_app)
    _, kwargs = fake_app.add_middleware.call_args
    assert kwargs["allow_origins"] == ["https://a.example", "https://b.example"]
    assert fake_logger.warning.called

    # 2. Production with wildcard-only from settings resolves to empty allowlist.
    fake_app.reset_mock()
    fake_logger.reset_mock()
    monkeypatch.delenv("QUOTE_API_CORS_ORIGINS", raising=False)
    prod_wildcard = SimpleNamespace(
        api=SimpleNamespace(cors_origins=["*"]),
        data=SimpleNamespace(env="production"),
    )
    monkeypatch.setattr(mw_mod.config_manager, "get_settings", lambda: prod_wildcard)
    mw_mod.setup_cors(fake_app)
    _, kwargs = fake_app.add_middleware.call_args
    assert kwargs["allow_origins"] == []
    assert fake_logger.warning.called

    # 3. Non-production preserves wildcard with warning.
    fake_app.reset_mock()
    fake_logger.reset_mock()
    dev_settings = SimpleNamespace(
        api=SimpleNamespace(cors_origins=["*"]),
        data=SimpleNamespace(env="development"),
    )
    monkeypatch.setattr(mw_mod.config_manager, "get_settings", lambda: dev_settings)
    mw_mod.setup_cors(fake_app)
    _, kwargs = fake_app.add_middleware.call_args
    assert kwargs["allow_origins"] == ["*"]
    assert fake_logger.warning.called


@pytest.mark.unit
def test_native_runtime_supervisor_temp_profile_dir_cleans_up(tmp_path):
    from pathlib import Path

    bak_root = tmp_path / "QuoteBak"
    supervisor = NativeRuntimeSupervisor(
        policy=NativeRuntimePolicy(quote_bak_dir=str(bak_root))
    )

    with supervisor.temp_profile_dir(prefix="stage4b_ok_") as profile_dir:
        created = Path(profile_dir)
        assert created.exists()
        assert created.parent == bak_root
        (created / "marker.txt").write_text("ok", encoding="utf-8")
    assert not created.exists()

    with pytest.raises(RuntimeError, match="boom"):
        with supervisor.temp_profile_dir(prefix="stage4b_err_") as profile_dir:
            errored = Path(profile_dir)
            assert errored.exists()
            (errored / "marker.txt").write_text("err", encoding="utf-8")
            raise RuntimeError("boom")
    assert not errored.exists()
