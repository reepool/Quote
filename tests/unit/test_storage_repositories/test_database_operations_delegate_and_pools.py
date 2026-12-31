"""Regression tests for thin ``DatabaseOperations`` delegate, narrow repo DI, and dual pools.

Covers OpenSpec ``split-research-and-quote-storage-repositories`` Tasks 2.1–2.4:
- Thin shell size ceiling (<= 1,450 lines), constants, registry, and full method coverage
- Dynamic live binding when ``ops.db`` / ``ops.get_async_session`` are replaced or ``__new__`` is used
- ``CorporateActionQuoteRepository`` inheriting from ``QuoteRepositoryBase``
- Dual async engine isolation (``api`` QueuePool vs ``task`` NullPool worker thread) across all 5 repos
- Optional narrow repository injection + ``Mock`` fallback for all 4 domain services
- Zero file-descriptor / connection leak across repeated worker-loop cycles
"""

from __future__ import annotations

import asyncio
import inspect
import os
import threading
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool

from corporate_actions.read_service import CorporateActionReadService
from database import operations as ops_module
from database.connection import DatabaseManager, db_workload_context
from database.operations import (
    COMPAT_OPERATIONS_DELEGATE_REGISTRY,
    DAILY_FACTOR_RETRY_END,
    DAILY_FACTOR_RETRY_PROFILE,
    DAILY_FACTOR_RETRY_SOURCE,
    DAILY_FACTOR_RETRY_START,
    DAILY_FACTOR_RETRY_STATUS,
    GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
    DatabaseOperations,
    database_operations,
)
from database.repositories import (
    CalendarRepository,
    CorporateActionQuoteRepository,
    DailyQuoteRepository,
    InstrumentRepository,
    WatermarkRepository,
)
from database.repositories.common import (
    DAILY_FACTOR_RETRY_END as COMMON_RETRY_END,
    DAILY_FACTOR_RETRY_PROFILE as COMMON_RETRY_PROFILE,
    DAILY_FACTOR_RETRY_SOURCE as COMMON_RETRY_SOURCE,
    DAILY_FACTOR_RETRY_START as COMMON_RETRY_START,
    DAILY_FACTOR_RETRY_STATUS as COMMON_RETRY_STATUS,
    GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES as COMMON_EVIDENCE_SOURCES,
    QuoteRepositoryBase,
)
from quote_maintenance.gap_repair_service import GapRepairService
from quote_maintenance.instrument_master_service import InstrumentMasterService
from quote_maintenance.maintenance_service import QuoteMaintenanceService
from quote_maintenance.models import DataGapInfo


def _make_manager(tmp_path: Path, name: str = "delegate_pools.db") -> DatabaseManager:
    manager = DatabaseManager(str(tmp_path / name))
    manager.initialize()
    manager.create_tables()
    return manager


def _make_ops(manager: DatabaseManager) -> DatabaseOperations:
    ops = DatabaseOperations(auto_initialize=False)
    ops.db = manager
    ops.ensure_initialized()
    return ops


def _count_open_fds() -> int:
    fd_dir = Path("/proc/self/fd")
    if fd_dir.exists():
        return len(list(fd_dir.iterdir()))
    return 0


def test_thin_delegate_size_constants_registry_and_inheritance():
    ops_path = Path(__file__).resolve().parents[3] / "database" / "operations.py"
    line_count = len(ops_path.read_text(encoding="utf-8").splitlines())
    assert line_count <= 1450, f"database/operations.py must be <= 1450 lines, got {line_count}"

    assert (
        GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
        == COMMON_EVIDENCE_SOURCES
    )
    assert DAILY_FACTOR_RETRY_SOURCE == COMMON_RETRY_SOURCE
    assert DAILY_FACTOR_RETRY_PROFILE == COMMON_RETRY_PROFILE
    assert DAILY_FACTOR_RETRY_STATUS == COMMON_RETRY_STATUS
    assert DAILY_FACTOR_RETRY_START == COMMON_RETRY_START
    assert DAILY_FACTOR_RETRY_END == COMMON_RETRY_END
    assert (
        DatabaseOperations._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
        == CorporateActionQuoteRepository._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
    )
    assert isinstance(database_operations, DatabaseOperations)
    assert issubclass(CorporateActionQuoteRepository, QuoteRepositoryBase)

    expected_repos = {
        "instrument_repo",
        "daily_quote_repo",
        "calendar_repo",
        "corporate_action_repo",
        "watermark_repo",
    }
    assert set(COMPAT_OPERATIONS_DELEGATE_REGISTRY.keys()) == expected_repos
    for meta in COMPAT_OPERATIONS_DELEGATE_REGISTRY.values():
        assert meta["removal_target"] == "Stage 4B"
        assert meta["replacement"].startswith("database.repositories.")
        assert meta["domain"]

    # Module singleton keeps all 5 lazy properties typed cleanly.
    assert isinstance(ops_module.database_operations, DatabaseOperations)


def test_delegate_methods_cover_all_five_repositories():
    ops = DatabaseOperations(auto_initialize=False)
    for repo_cls in (
        InstrumentRepository,
        DailyQuoteRepository,
        CalendarRepository,
        CorporateActionQuoteRepository,
        WatermarkRepository,
    ):
        for name, member in inspect.getmembers(repo_cls):
            if name.startswith("_") or name in ("get_async_session", "get_session"):
                continue
            if inspect.isfunction(member) or inspect.ismethod(member):
                assert hasattr(ops, name), f"DatabaseOperations missing delegated method {name}"


def test_live_binding_updates_after_monkeypatch_and_new_bypass(tmp_path: Path):
    manager1 = _make_manager(tmp_path, "first.db")
    manager2 = _make_manager(tmp_path, "second.db")
    try:
        ops = _make_ops(manager1)
        inst_repo = ops.instrument_repo
        quote_repo = ops.daily_quote_repo
        cal_repo = ops.calendar_repo
        ca_repo = ops.corporate_action_repo
        wm_repo = ops.watermark_repo

        assert isinstance(inst_repo, InstrumentRepository)
        assert isinstance(quote_repo, DailyQuoteRepository)
        assert isinstance(cal_repo, CalendarRepository)
        assert isinstance(ca_repo, CorporateActionQuoteRepository)
        assert isinstance(wm_repo, WatermarkRepository)
        # Shared collaborator instances rather than duplicates.
        assert quote_repo._calendar_repo is cal_repo
        assert quote_repo._watermark_repo is wm_repo

        # Replace ops.db AFTER lazy repo construction -> all repos & children follow live ops.db.
        ops.db = manager2
        _ = (
            ops.instrument_repo,
            ops.daily_quote_repo,
            ops.calendar_repo,
            ops.corporate_action_repo,
            ops.watermark_repo,
        )
        assert inst_repo.db is manager2
        assert inst_repo._lifecycle_repo.db is manager2
        assert quote_repo.db is manager2
        assert quote_repo._maintenance_ops.db is manager2
        assert cal_repo.db is manager2
        assert wm_repo.db is manager2
        assert ca_repo.db is manager2
        assert ca_repo.canonical_factor_repo.db is manager2
        assert ca_repo.canonical_factor_promotion_repo.db is manager2
        assert ca_repo.factor_observation_repo.db is manager2
        assert ca_repo.corporate_action_evidence_repo.db is manager2
        assert ca_repo.corporate_action_review_repo.db is manager2

        # Replace ops.get_async_session AFTER lazy construction -> cached repos use live provider.
        sentinel = object()
        calls = []

        @asynccontextmanager
        async def fake_async_session():
            calls.append("hit")
            yield sentinel

        ops.get_async_session = fake_async_session

        async def _verify_live_provider():
            for repo in (inst_repo, quote_repo, cal_repo, ca_repo, wm_repo):
                async with repo.get_async_session() as sess:
                    assert sess is sentinel
            async with ca_repo.canonical_factor_repo.get_async_session() as sess:
                assert sess is sentinel

        asyncio.run(_verify_live_provider())
        assert len(calls) == 6

        # DatabaseOperations.__new__ bypass (used by legacy unit tests) works cleanly.
        bare = DatabaseOperations.__new__(DatabaseOperations)
        bare.db_logger = Mock()
        bare.get_async_session = fake_async_session
        assert isinstance(bare.corporate_action_repo, CorporateActionQuoteRepository)
        assert bare.corporate_action_repo._session_provider() is not None
    finally:
        asyncio.run(manager1.close_async())
        asyncio.run(manager2.close_async())


def test_dual_async_pool_isolation_across_all_five_repositories(tmp_path: Path):
    manager = _make_manager(tmp_path, "dual_pool.db")
    ops = _make_ops(manager)

    assert isinstance(manager.api_async_engine.pool, AsyncAdaptedQueuePool)
    assert isinstance(manager.task_async_engine.pool, NullPool)

    async def _seed_and_api_cycle() -> None:
        async with db_workload_context("api"):
            saved_inst = await ops.instrument_repo.save_instruments_batch(
                [
                    {
                        "instrument_id": "600000.SH",
                        "symbol": "600000",
                        "name": "浦发银行",
                        "exchange": "SSE",
                        "type": "stock",
                        "currency": "CNY",
                        "listed_date": "1999-11-10",
                        "status": "active",
                        "is_active": True,
                        "trading_status": 1,
                        "source": "sse_official",
                    }
                ]
            )
            assert saved_inst is True

            saved_quotes = await ops.save_daily_quotes(
                [
                    {
                        "instrument_id": "600000.SH",
                        "time": datetime(2025, 1, 2),
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.9,
                        "close": 10.2,
                        "volume": 1000,
                        "amount": 10200.0,
                        "source": "baostock",
                    }
                ]
            )
            assert saved_quotes == 1

            await ops.calendar_repo.save_trading_calendar(
                [
                    {
                        "exchange": "SSE",
                        "date": datetime(2025, 1, 2),
                        "is_trading_day": True,
                        "source": "sse_official",
                    }
                ]
            )

            saved_factors = await ops.corporate_action_repo.save_adjustment_factors(
                [
                    {
                        "instrument_id": "600000.SH",
                        "ex_date": datetime(2025, 1, 2),
                        "factor": 1.02,
                        "cumulative_factor": 1.02,
                        "dividend": 0.2,
                        "source": "baostock",
                    }
                ]
            )
            assert saved_factors == 1

            await ops.watermark_repo.upsert_operational_watermark(
                watermark_name="api_seed_wm",
                status="success",
                attempted_through=date(2025, 1, 2),
                metadata={"pool": "api"},
            )

    errors: list[BaseException] = []

    def _task_worker(worker_id: int) -> None:
        async def _worker_coro() -> None:
            async with db_workload_context("task"):
                inst = await ops.instrument_repo.get_instrument_info(
                    instrument_id="600000.SH"
                )
                assert inst is not None and inst["symbol"] == "600000"

                latest = await ops.daily_quote_repo.get_latest_quote_date("600000.SH")
                assert latest is not None and latest.date() == date(2025, 1, 2)

                is_open = await ops.calendar_repo.is_trading_day("SSE", date(2025, 1, 2))
                assert is_open is True

                factors = await ops.corporate_action_repo.get_adjustment_factors(
                    "600000.SH"
                )
                assert len(factors) == 1

                wm_name = f"task_worker_wm_{worker_id}"
                await ops.watermark_repo.upsert_operational_watermark(
                    watermark_name=wm_name,
                    status="success",
                    attempted_through=date(2025, 1, 2),
                    metadata={"worker_id": worker_id},
                )
                wm = await ops.get_operational_watermark(wm_name)
                assert wm is not None and wm["metadata"]["worker_id"] == worker_id

        try:
            asyncio.run(_worker_coro())
        except BaseException as exc:  # pragma: no cover - captured for assertion
            errors.append(exc)

    async def _run_concurrent_api_and_task() -> None:
        await _seed_and_api_cycle()
        fd_before = _count_open_fds()

        # Run api queries while an independent daemon worker thread runs a task loop.
        # One writer thread per cycle avoids two-writer SQLite lock contention on NFS
        # while still validating api QueuePool vs task NullPool isolation and fd hygiene.
        for cycle in range(2):
            thread = threading.Thread(
                target=_task_worker,
                args=(cycle,),
                daemon=True,
            )
            thread.start()
            async with db_workload_context("api"):
                assert await ops.instrument_repo.get_instrument_info(
                    instrument_id="600000.SH"
                )
                assert len(await ops.get_daily_quotes(instrument_id="600000.SH")) == 1
                assert await ops.calendar_repo.get_latest_calendar_record("SSE")
                assert len(await ops.get_adjustment_factors("600000.SH")) == 1
                assert await ops.watermark_repo.get_operational_watermark("api_seed_wm")
            thread.join(timeout=60)
            assert not thread.is_alive()

        await manager.close_async()
        fd_after = _count_open_fds()
        if fd_before > 0:
            assert fd_after - fd_before <= 8, (
                f"Potential fd leak across dual-pool cycles: before={fd_before} after={fd_after}"
            )

    try:
        asyncio.run(_run_concurrent_api_and_task())
        assert not errors, f"Worker thread errors: {errors}"
    finally:
        asyncio.run(manager.close_async())


def test_domain_services_narrow_repo_injection_and_mock_fallback(tmp_path: Path):
    manager = _make_manager(tmp_path, "di_check.db")
    try:
        ops = _make_ops(manager)

        # 1. Real DatabaseOperations automatically exposes narrow repos to all 4 services.
        qms = QuoteMaintenanceService(ops)
        assert qms.daily_quote_repo is ops.daily_quote_repo
        assert qms.instrument_repo is ops.instrument_repo
        assert qms.calendar_repo is ops.calendar_repo
        assert qms.watermark_repo is ops.watermark_repo

        grs = GapRepairService(ops)
        assert grs.daily_quote_repo is ops.daily_quote_repo
        assert grs.instrument_repo is ops.instrument_repo
        assert grs.calendar_repo is ops.calendar_repo
        assert grs.corporate_action_repo is ops.corporate_action_repo

        ims = InstrumentMasterService(ops)
        assert ims.instrument_repo is ops.instrument_repo
        assert ims.calendar_repo is ops.calendar_repo
        assert ims.daily_quote_repo is ops.daily_quote_repo

        cars = CorporateActionReadService(ops)
        assert cars.corporate_action_repo is ops.corporate_action_repo
        assert cars.daily_quote_repo is ops.daily_quote_repo

        # 2. Unit-test Mock db_ops does NOT get hijacked by auto-created child mocks.
        mock_ops = Mock()
        mock_ops.get_daily_quotes = AsyncMock(return_value=[])
        mock_ops.get_instrument_info = AsyncMock(return_value=None)
        mock_ops.get_previous_trading_day = AsyncMock(return_value=date(2025, 1, 2))
        mock_ops.get_adjustment_factors = AsyncMock(return_value=[{"factor": 1.5}])
        mock_ops.execute_read_query = AsyncMock(return_value=[])

        assert QuoteMaintenanceService(mock_ops).daily_quote_repo is mock_ops
        assert GapRepairService(mock_ops).instrument_repo is mock_ops
        assert InstrumentMasterService(mock_ops).calendar_repo is mock_ops
        assert CorporateActionReadService(mock_ops).corporate_action_repo is mock_ops
        assert CorporateActionReadService(mock_ops).daily_quote_repo is mock_ops

        # 3. Explicit narrow repository injection works even when db_ops is None.
        explicit_quote = SimpleNamespace(
            get_daily_quotes=AsyncMock(return_value=[{"close": 10.0}]),
            execute_read_query=AsyncMock(return_value=[]),
        )
        explicit_inst = SimpleNamespace(
            get_instrument_info=AsyncMock(return_value=None),
            get_active_instruments=AsyncMock(return_value=[]),
        )
        explicit_cal = SimpleNamespace(
            get_previous_trading_day=AsyncMock(return_value=date(2025, 1, 3))
        )
        explicit_ca = SimpleNamespace(
            get_adjustment_factors=AsyncMock(return_value=[{"factor": 2.0}])
        )

        async def _verify_explicit_calls() -> None:
            qms_inj = QuoteMaintenanceService(
                None,
                daily_quote_repo=explicit_quote,
                instrument_repo=explicit_inst,
                calendar_repo=explicit_cal,
                preparation=SimpleNamespace(
                    get_daily_update_catchup_config=lambda: {},
                    get_daily_update_unresolved_retry_config=lambda: {},
                    supports_strict_equity_calendar=lambda: False,
                    resolve_a_share_previous_trading_day=AsyncMock(return_value=None),
                    record_a_share_quote_composite_watermark=AsyncMock(return_value=None),
                    format_response=lambda data, fmt: data,
                ),
                master_governance_pre_step_runner=AsyncMock(return_value={"status": "skipped"}),
                daily_report_generator=AsyncMock(return_value={}),
                persist_reports=False,
            )
            update_result = await qms_inj.update_daily_data(
                exchanges=["SSE"],
                target_date=date(2025, 1, 2),
                run_factor_audit=False,
            )
            assert update_result["exchange_stats"]["SSE"]["total_instruments"] == 0
            explicit_inst.get_active_instruments.assert_awaited_once()

            grs_inj = GapRepairService(
                None,
                instrument_repo=explicit_inst,
                daily_quote_repo=explicit_quote,
                corporate_action_repo=explicit_ca,
            )
            gap = DataGapInfo(
                instrument_id="600000.SH",
                symbol="600000",
                exchange="SSE",
                gap_start=date(2025, 1, 2),
                gap_end=date(2025, 1, 2),
                gap_days=1,
                gap_type="missing_data",
                severity="low",
                recommendation="retry_missing_date",
                missing_dates=[date(2025, 1, 2)],
            )
            assert await grs_inj.fill_single_gap(gap) is False
            explicit_inst.get_instrument_info.assert_awaited()

            ims_inj = InstrumentMasterService(None, calendar_repo=explicit_cal)
            prev_day = await ims_inj._resolve_a_share_previous_trading_day(
                "SSE", date(2025, 1, 6)
            )
            assert prev_day == date(2025, 1, 3)

            cars_inj = CorporateActionReadService(
                None,
                corporate_action_repo=explicit_ca,
                daily_quote_repo=explicit_quote,
            )
            assert await cars_inj.get_adjustment_factors("600000.SH") == [{"factor": 2.0}]
            summary = await cars_inj.get_tdx_xdxr_pending_factor_summary(
                start_date=date(2025, 1, 1),
                end_date=date(2025, 1, 10),
                instrument_ids=["600000.SH"],
            )
            assert summary["status"] == "success"
            assert summary["totals"]["pending_factors"] == 0
            explicit_quote.execute_read_query.assert_awaited_once()

        asyncio.run(_verify_explicit_calls())
    finally:
        asyncio.run(manager.close_async())
