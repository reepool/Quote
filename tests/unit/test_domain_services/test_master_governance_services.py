"""Offline unit tests for extracted master governance domain services."""

from __future__ import annotations

import ast
import asyncio
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from quote_maintenance.delisted_quote_backfill_service import DelistedQuoteBackfillService
from quote_maintenance.hkex_master_service import HkexMasterService
from quote_maintenance.index_master_service import IndexMasterService
from quote_maintenance.instrument_master_service import InstrumentMasterService


SERVICE_FILES = (
    "quote_maintenance/master_service_common.py",
    "quote_maintenance/delisted_quote_backfill_service.py",
    "quote_maintenance/instrument_master_service.py",
    "quote_maintenance/index_master_service.py",
    "quote_maintenance/hkex_master_service.py",
)

FORBIDDEN_TOP_LEVEL_IMPORTS = {
    "data_manager",
    "api",
    "scheduler",
    "main",
    "scripts",
    "tests",
    "openspec",
}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


class _DummyConfig:
    def __init__(self, nested=None):
        self._nested = nested or {}

    def get_nested(self, path: str, default=None):
        return self._nested.get(path, default)


def test_service_modules_line_limit_and_import_isolation():
    root = _repo_root()
    for rel_path in SERVICE_FILES:
        path = root / rel_path
        src = path.read_text(encoding="utf-8")
        lines = src.splitlines()
        assert len(lines) <= 1350, f"{rel_path} exceeded 1350 lines ({len(lines)})"
        assert "/tmp" not in src, f"{rel_path} must not reference /tmp"

        tree = ast.parse(src, filename=rel_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert top not in FORBIDDEN_TOP_LEVEL_IMPORTS
                    assert not alias.name.startswith("utils.task_manager")
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                top = mod.split(".")[0]
                assert top not in FORBIDDEN_TOP_LEVEL_IMPORTS
                assert not mod.startswith("utils.task_manager")
            elif isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"bare except in {rel_path}:{node.lineno}"


def test_instrument_master_configs_and_requirements():
    data_config = {
        "instrument_master_sync": {
            "enabled": True,
            "timeout_sec": 99,
            "exchanges": ["SSE", "SZSE"],
        },
        "index_master_governance": {
            "enabled": True,
            "run_before_daily_update": True,
        },
        "hkex_instrument_master_sync": {
            "enabled": True,
            "mode": "audit_only",
        },
    }
    svc = InstrumentMasterService(
        db_ops=Mock(),
        config=_DummyConfig(),
        data_config=data_config,
        research_config=SimpleNamespace(markets=["SSE", "SZSE"]),
    )

    sync_cfg = svc._get_instrument_master_sync_config()
    assert sync_cfg["timeout_sec"] == 99
    assert sync_cfg["exchanges"] == ["SSE", "SZSE"]

    gov_cfg = svc._get_instrument_master_governance_config()
    assert gov_cfg["supported_exchanges"] == ["SSE", "SZSE"]

    modular_cfg = svc._get_master_governance_config()
    assert modular_cfg["policies"]["a_share_index"]["enabled"] is True
    assert modular_cfg["policies"]["hkex_instrument"]["enabled"] is True

    reqs = svc._build_master_governance_requirements(
        job_name="daily_data_update",
        exchanges=["SSE", "HKEX"],
        instrument_types=["stock", "index"],
        job_type="current",
        target_date=date(2099, 1, 1),
    )
    assert [r.scope for r in reqs] == ["a_share_stock", "a_share_index", "hkex_instrument"]
    assert reqs[0].mode == "force_refresh"
    assert reqs[2].mode == "audit_only"

    hist_reqs = svc._build_master_governance_requirements(
        job_name="daily_data_update",
        exchanges=["SSE"],
        instrument_types=["stock"],
        job_type="backfill",
        target_date=date(2020, 1, 2),
    )
    assert hist_reqs[0].mode == "skip_for_backfill"


def test_instrument_master_hook_override_and_orchestrator():
    fake_db = Mock()
    custom_sync = AsyncMock(
        return_value={
            "status": "success",
            "exchanges": {"SSE": {"status": "success"}},
            "summary": {"exchanges": ["SSE"], "active_count": 1},
            "warnings": [],
            "errors": [],
        }
    )
    custom_index = AsyncMock(
        return_value={
            "status": "success",
            "exchanges": {},
            "summary": {"exchanges": ["SSE"], "active_count": 0},
            "warnings": [],
            "errors": [],
        }
    )
    svc = InstrumentMasterService(
        db_ops=fake_db,
        config=_DummyConfig(),
        data_config={
            "instrument_master_sync": {"enabled": True},
            "index_master_governance": {"enabled": True},
        },
        hooks={
            "sync_instrument_master": custom_sync,
            "sync_index_master": custom_index,
        },
    )

    result = asyncio.run(
        svc.run_master_governance_for_job(
            job_name="custom_job",
            exchanges=["SSE"],
            instrument_types=["stock", "index"],
            force_refresh=True,
        )
    )
    assert result["status"] == "success"
    assert result["job_name"] == "custom_job"
    custom_sync.assert_awaited_once()
    custom_index.assert_awaited_once()


def test_instrument_master_helpers_and_delisting_classification():
    assert InstrumentMasterService._normalize_cninfo_title("<em>摘牌</em>&nbsp;公告") == "摘牌 公告"
    assert (
        InstrumentMasterService._classify_bse_delisting_title("关于公司股票终止上市暨摘牌的公告")
        == "confirmed_delisted"
    )
    assert (
        InstrumentMasterService._classify_bse_delisting_title("关于股票可能被终止上市的风险提示公告")
        == "risk_only"
    )
    assert (
        InstrumentMasterService._classify_bse_delisting_title("关于公开摘牌方式收购资产的公告")
        == "irrelevant"
    )
    assert InstrumentMasterService._announcement_local_date("2026-01-01T20:00:00Z") == date(2026, 1, 2)

    svc = InstrumentMasterService(db_ops=Mock(), config=_DummyConfig(), data_config={})
    instruments = [
        {
            "instrument_id": "600000.SH",
            "exchange": "SSE",
            "source": "sse_official",
            "source_authority": "official",
        },
        {
            "instrument_id": "600001.SH",
            "exchange": "SSE",
            "source": "baostock",
        },
    ]
    assert svc._summarize_instrument_source_usage(instruments) == {
        "sse_official": 1,
        "baostock": 1,
    }
    assert svc._infer_stock_source_authority(instruments) == "official"
    meta_rows = svc._build_a_share_stock_metadata_rows(
        instruments,
        source_diagnostics={"selected_source": "sse_official", "selected_source_authority": "official"},
    )
    assert len(meta_rows) == 2
    assert meta_rows[0]["metadata"]["selected_source"] == "sse_official"

    discrepancies = svc._build_a_share_stock_discrepancy_rows(
        exchange="SSE",
        before={"active_ids": {"600000.SH", "600999.SH"}},
        instruments=instruments,
        source_diagnostics={
            "selected_source_authority": "official",
            "official_current_list_complete": True,
            "fallback_only_ids": ["600888.SH"],
        },
    )
    assert [row["instrument_id"] for row in discrepancies] == ["600999.SH", "600888.SH"]

    attached = svc._attach_instrument_master_governance({"ok": True}, {"status": "fresh"})
    assert attached["instrument_master_governance"]["status"] == "fresh"


def test_instrument_master_sync_and_previous_trading_day():
    db_ops = SimpleNamespace(
        execute_read_query=AsyncMock(return_value=[]),
        save_instrument_master_metadata_batch=AsyncMock(return_value=1),
        save_instrument_master_discrepancies=AsyncMock(return_value=0),
        get_previous_trading_day=AsyncMock(return_value="2026-01-05"),
    )
    source_factory = SimpleNamespace(
        get_instrument_list=AsyncMock(
            return_value=[
                {
                    "instrument_id": "600000.SH",
                    "symbol": "600000",
                    "exchange": "SSE",
                    "source": "sse_official",
                    "source_authority": "official",
                }
            ]
        ),
        get_last_instrument_list_diagnostics=Mock(
            return_value={"selected_source": "sse_official", "selected_source_authority": "official"}
        ),
    )
    svc = InstrumentMasterService(
        db_ops=db_ops,
        source_factory_provider=lambda: source_factory,
        config=_DummyConfig(),
        data_config={
            "instrument_master_sync": {
                "enabled": True,
                "exchanges": ["SSE"],
                "pytdx_validation_enabled": False,
            }
        },
        hooks={
            "_load_a_share_terminal_announcements": AsyncMock(return_value={}),
        },
    )
    # Patch reconciler cleanly by exercising audit_only path without DB terminal tables.
    import instrument_master_delisting

    orig_reconciler = instrument_master_delisting.AShareDelistingReconciler

    class _FakeReconciler:
        def __init__(self, *args, **kwargs):
            pass

        async def reconcile(self, *args, **kwargs):
            return {
                "status": "success",
                "deactivated_count": 0,
                "samples": [],
                "warnings": [],
                "errors": [],
            }

    instrument_master_delisting.AShareDelistingReconciler = _FakeReconciler
    try:
        res = asyncio.run(svc.sync_instrument_master(["SSE"], include_pytdx_validation=False))
    finally:
        instrument_master_delisting.AShareDelistingReconciler = orig_reconciler

    assert res["status"] == "success"
    assert res["summary"]["metadata_rows_saved"] == 1
    assert res["exchanges"]["SSE"]["source_authority"] == "official"

    prev_day = asyncio.run(svc._resolve_a_share_previous_trading_day("SSE", date(2026, 1, 6)))
    assert prev_day == date(2026, 1, 5)


def test_delisted_quote_backfill_delegation_and_gate_hook():
    candidates = [
        {
            "instrument_id": "000001.SZ",
            "symbol": "000001",
            "name": "OldCo",
            "exchange": "SZSE",
            "listed_date": "2010-01-04",
            "delisted_date": "2015-05-20",
            "quote_rows": 0,
            "coverage_status": "missing",
        }
    ]
    db_ops = SimpleNamespace(
        get_delisted_a_share_quote_backfill_candidates=AsyncMock(return_value=candidates),
        get_delisted_a_share_quote_coverage_by_year=AsyncMock(return_value=[]),
    )
    source_factory = SimpleNamespace(
        get_daily_data=AsyncMock(return_value=[{"time": "2010-01-04", "close": 1.0}])
    )
    gate_hook = AsyncMock(return_value=(True, SimpleNamespace(admitted=[{"time": "2010-01-04"}])))
    svc = InstrumentMasterService(
        db_ops=db_ops,
        source_factory_provider=lambda: source_factory,
        hooks={"_gate_and_save_daily_quotes": gate_hook},
    )

    cov = asyncio.run(svc.get_delisted_a_share_quote_backfill_coverage(exchanges=["SZSE"]))
    assert cov["target_count"] == 1
    assert cov["coverage_status_counts"] == {"missing": 1}

    dry = asyncio.run(svc.run_delisted_a_share_quote_backfill(exchanges=["SZSE"], dry_run=True))
    assert dry["status"] == "dry_run"
    assert dry["saved_rows"] == 0

    live = asyncio.run(svc.run_delisted_a_share_quote_backfill(exchanges=["SZSE"], dry_run=False))
    assert live["status"] == "success"
    assert live["saved_rows"] == 1
    gate_hook.assert_awaited_once()

    # Missing gate hook fails loudly rather than bypassing quality gate.
    standalone = DelistedQuoteBackfillService(
        db_ops=db_ops,
        source_factory=source_factory,
    )
    no_hook_res = asyncio.run(
        standalone.run_delisted_a_share_quote_backfill(exchanges=["SZSE"], dry_run=False)
    )
    assert no_hook_res["status"] == "warning"
    assert no_hook_res["failure_count"] == 1
    assert "hooks['_gate_and_save_daily_quotes']" in no_hook_res["errors"][0]


def test_index_master_admission_and_sync_offline():
    svc = IndexMasterService(
        db_ops=Mock(),
        config=_DummyConfig(),
        data_config={"index_master_governance": {"enabled": True, "exchanges": ["SZSE"]}},
    )
    assert svc._get_nested_mapping_value({"metadata": {"cni_code": "399001"}}, "metadata.cni_code") == "399001"

    dup_rows = [
        {
            "instrument_id": "399001.SZ",
            "symbol": "399001",
            "name": "深证成指",
            "type": "index",
            "source": "cnindex",
            "status": "active",
            "metadata": {"szse_quote_code": "399001", "price_return_type": "价格指数"},
        },
        {
            "instrument_id": "399001.SZ",
            "symbol": "399001",
            "name": "深证成指全收益",
            "type": "index",
            "source": "cnindex",
            "status": "active",
            "metadata": {"szse_quote_code": "399001", "price_return_type": "全收益指数"},
        },
    ]
    admission = svc._apply_index_master_admission_rules(
        dup_rows,
        config=svc._get_index_master_governance_config(),
        sample_limit=5,
    )
    assert len(admission["rows"]) == 1
    assert admission["rows"][0]["name"] == "深证成指"
    assert admission["handled_ambiguous_groups"][0]["classification"] == "preferred_price_return_quote_identity"

    admitted, reason = svc._csindex_has_active_admission(
        {"instrument_id": "000300.SH", "symbol": "000300", "exchange": "SSE"},
        snapshots_before={"SSE": {"all_ids": set()}},
        config={"csindex_active_admission_whitelist": ["000300.SH"]},
    )
    assert admitted is True
    assert reason == "configured_whitelist"

    # Disabled config returns skipped cleanly.
    disabled_svc = IndexMasterService(db_ops=Mock(), config=_DummyConfig(), data_config={})
    skipped = asyncio.run(disabled_svc.sync_index_master(["SSE"]))
    assert skipped["status"] == "skipped"
    assert skipped["reason"] == "disabled_by_config"

    # Offline sync_index_master with stock collision filtering.
    cnindex_source = SimpleNamespace(
        get_index_master_snapshot=AsyncMock(
            return_value=SimpleNamespace(
                rows=[
                    {
                        "instrument_id": "000001.SZ",
                        "symbol": "000001",
                        "name": "StockCollisionIdx",
                        "exchange": "SZSE",
                        "type": "index",
                        "source": "cnindex",
                        "metadata": {"szse_quote_code": "000001"},
                    },
                    {
                        "instrument_id": "399001.SZ",
                        "symbol": "399001",
                        "name": "深证成指",
                        "exchange": "SZSE",
                        "type": "index",
                        "source": "cnindex",
                        "metadata": {"szse_quote_code": "399001"},
                    },
                ],
                raw_snapshot_hash="hash123",
            )
        ),
        get_lifecycle_evidence=AsyncMock(return_value=[]),
    )
    source_factory = SimpleNamespace(
        get_source_instance=Mock(side_effect=lambda name, region=None: cnindex_source if name == "cnindex" else None)
    )
    svc.source_factory = source_factory
    sync_db = SimpleNamespace(
        execute_read_query=AsyncMock(side_effect=[
            [],  # snapshot before
            [{"instrument_id": "000001.SZ"}],  # stock collision check
            [],  # persisted metadata-only query
            [],  # snapshot for series inference
            [],  # snapshot for stale check
            [],  # stale marked
            [],  # snapshot after
        ]),
        save_instruments_batch=AsyncMock(return_value=True),
        save_instrument_master_metadata_batch=AsyncMock(return_value=1),
        save_index_lifecycle_evidence=AsyncMock(return_value=0),
        mark_index_lifecycle_state=AsyncMock(return_value=False),
        get_latest_quote_date=AsyncMock(return_value=None),
    )
    svc.db_ops = sync_db
    sync_res = asyncio.run(svc.sync_index_master(["SZSE"]))
    assert sync_res["summary"]["stock_collision_index_rows_skipped"] == 1
    assert sync_res["summary"]["master_rows_saved"] == 1


def test_hkex_master_manual_review_and_universe(tmp_path: Path):
    review_path = tmp_path / "hkex_manual_review.json"
    db_ops = SimpleNamespace(
        get_active_instruments=AsyncMock(
            return_value=[
                {"instrument_id": "00700.HK", "symbol": "00700"},
                {"instrument_id": "80700.HK", "symbol": "80700"},
                {"instrument_id": "09999.HK", "symbol": "09999"},
            ]
        ),
        execute_read_query=AsyncMock(
            return_value=[
                {
                    "instrument_id": "00700.HK",
                    "product_type": "ordinary_equity",
                    "research_scope": "include",
                    "canonical_instrument_id": "00700.HK",
                    "is_canonical": 1,
                    "counter_currency": "HKD",
                },
                {
                    "instrument_id": "80700.HK",
                    "product_type": "ordinary_equity",
                    "research_scope": "exclude",
                    "canonical_instrument_id": "00700.HK",
                    "is_canonical": 0,
                    "counter_currency": "CNY",
                },
                {
                    "instrument_id": "09999.HK",
                    "product_type": "warrant",
                    "research_scope": "exclude",
                    "canonical_instrument_id": "09999.HK",
                    "is_canonical": 1,
                    "counter_currency": "HKD",
                },
            ]
        ),
    )
    run_gov = AsyncMock(return_value={"status": "success"})
    svc = HkexMasterService(
        db_ops=db_ops,
        config=_DummyConfig(),
        data_config={
            "hkex_instrument_master_sync": {
                "enabled": False,
                "manual_review_file": str(review_path),
            }
        },
        hooks={"run_master_governance_for_job": run_gov},
    )

    appended = asyncio.run(
        svc.append_hkex_manual_review_evidence(
            instrument_id="700",
            action="delist",
            effective_date="2026-01-10",
            reason="manual test",
        )
    )
    assert appended["entry"]["instrument_id"] == "00700.HK"
    assert appended["entry"]["action"] == "delisted"
    assert appended["total"] == 1

    fetched = asyncio.run(svc.get_hkex_manual_review_evidence(limit=10))
    assert fetched["total"] == 1
    assert fetched["entries"][0]["effective_date"] == "2026-01-10"

    with pytest.raises(ValueError, match="effective_date"):
        asyncio.run(
            svc.append_hkex_manual_review_evidence(
                instrument_id="700",
                action="active",
                effective_date="not-a-date",
            )
        )

    snaps, scan = HkexMasterService._unwrap_hkex_trading_status_scan(
        {"snapshots": [object()], "scan": {"status": "success_empty"}}
    )
    assert len(snaps) == 1
    assert scan["is_complete"] is True

    legacy_snaps, legacy_scan = HkexMasterService._unwrap_hkex_trading_status_scan(object())
    assert len(legacy_snaps) == 1
    assert legacy_scan["status"] == "success"

    skipped = asyncio.run(svc.sync_hkex_instrument_master())
    assert skipped["status"] == "skipped"
    assert skipped["reason"] == "hkex_instrument_master_sync_disabled"

    universe = asyncio.run(svc.resolve_hkex_current_universe())
    assert universe["readiness"] == "ready"
    assert universe["instrument_count"] == 1
    assert universe["excluded_count"] == 2
    assert universe["instruments"][0]["instrument_id"] == "00700.HK"
    run_gov.assert_awaited_once()
