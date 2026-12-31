"""Unit tests for decomposed Quote core storage repositories.

Covers:
- PEP 562 lazy exports with zero heavy top-level imports
- InstrumentRepository + InstrumentLifecycleRepository CRUD, defenses, and evidence
- DailyQuoteRepository + QuoteMaintenanceOpsRepository CRUD, CDC, and stats
- CalendarRepository three-state equity calendar and ``conflict_blocked:`` persistence
- WatermarkRepository change watermarks and operational watermarks
- Shared-session Unit-of-Work atomic commit and rollback
- Dual async workload isolation (``api`` QueuePool vs ``task`` NullPool worker loop)
  with zero cross-loop errors or file-descriptor leaks
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
from datetime import date, datetime, timedelta
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool

from database.connection import (
    DatabaseManager,
    db_workload_context,
    get_current_db_workload,
)
from database.repositories import (
    CalendarRepository,
    DailyQuoteRepository,
    InstrumentRepository,
    WatermarkRepository,
)
from database.repositories.instrument_lifecycle_repository import (
    InstrumentLifecycleRepository,
)
from database.repositories.quote_maintenance_ops_repository import (
    QuoteMaintenanceOpsRepository,
)
from utils.equity_trading_calendar import CALENDAR_CONFLICT_PREFIX


def _make_manager(tmp_path, name: str = "quote_core_repos.db") -> DatabaseManager:
    db_path = tmp_path / name
    manager = DatabaseManager(str(db_path))
    manager.initialize()
    manager.create_tables()
    return manager


def _make_repos(manager: DatabaseManager):
    calendar_repo = CalendarRepository(db=manager)
    watermark_repo = WatermarkRepository(db=manager)
    maintenance_ops = QuoteMaintenanceOpsRepository(db=manager)
    lifecycle_repo = InstrumentLifecycleRepository(
        db=manager, maintenance_ops=maintenance_ops
    )
    instrument_repo = InstrumentRepository(
        db=manager, lifecycle_repo=lifecycle_repo
    )
    daily_quote_repo = DailyQuoteRepository(
        db=manager,
        calendar_repo=calendar_repo,
        watermark_repo=watermark_repo,
        maintenance_ops=maintenance_ops,
    )
    return (
        instrument_repo,
        lifecycle_repo,
        daily_quote_repo,
        calendar_repo,
        watermark_repo,
        maintenance_ops,
    )


def _sample_stock(
    instrument_id: str = "600000.SH",
    symbol: str = "600000",
    name: str = "浦发银行",
    exchange: str = "SSE",
    **overrides,
):
    row = {
        "instrument_id": instrument_id,
        "symbol": symbol,
        "name": name,
        "exchange": exchange,
        "type": "stock",
        "currency": "CNY",
        "listed_date": "1999-11-10",
        "status": "active",
        "is_active": True,
        "trading_status": 1,
        "source": "sse_official",
    }
    row.update(overrides)
    return row


@pytest.mark.unit
def test_repositories_package_lazy_exports_have_no_heavy_top_level_imports():
    """Verify database/repositories/__init__.py itself has zero heavy imports."""
    code = (
        "import importlib.util, pathlib, sys; "
        "init_path = pathlib.Path('database/repositories/__init__.py'); "
        "spec = importlib.util.spec_from_file_location('quote_repos_probe', init_path); "
        "mod = importlib.util.module_from_spec(spec); "
        "spec.loader.exec_module(mod); "
        "expected = ('InstrumentRepository', 'DailyQuoteRepository', "
        "'CalendarRepository', 'CorporateActionQuoteRepository', 'WatermarkRepository'); "
        "assert all(name in mod.__all__ for name in expected), mod.__all__; "
        "heavy = [m for m in ('pandas', 'sqlalchemy', 'database.operations', "
        "'database.models', 'database.connection') if m in sys.modules]; "
        "assert not heavy, f'Unexpected heavy imports in repositories/__init__.py: {heavy}'"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout


@pytest.mark.unit
@pytest.mark.asyncio
async def test_instrument_and_lifecycle_repositories(tmp_path):
    manager = _make_manager(tmp_path, "instruments.db")
    try:
        inst_repo, life_repo, *_ = _make_repos(manager)

        ok = await inst_repo.save_instrument_list(
            [
                _sample_stock("600000.SH", "600000", "浦发银行", "SSE"),
                _sample_stock(
                    "600000.SH", "600000", "浦发银行", "SSE", industry="银行"
                ),
                {
                    "instrument_id": "000001.SH",
                    "symbol": "000001",
                    "name": "上证指数",
                    "exchange": "SSE",
                    "type": "index",
                    "currency": "CNY",
                    "is_active": True,
                    "status": "active",
                    "trading_status": 1,
                    "source": "csindex",
                },
                _sample_stock(
                    "600001.SH",
                    "600001",
                    "退市测试",
                    "SSE",
                    listed_date="2000-01-01",
                    delisted_date="2020-06-30",
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="sse_official_terminal_list",
                ),
                # Fallback source must not insert a new delisted A-share stock
                _sample_stock(
                    "600999.SH",
                    "600999",
                    "未知历史",
                    "SSE",
                    delisted_date="2019-01-01",
                    status="delisted",
                    source="baostock",
                ),
            ]
        )
        assert ok is True

        # Fallback terminal row was not inserted
        assert await inst_repo.get_instrument_by_id("600999.SH") is None

        # Defense B enforced delisted status on 600001.SH
        delisted = await inst_repo.get_instrument_by_id("600001.SH")
        assert delisted is not None
        assert delisted["status"] == "delisted"
        assert delisted["is_active"] is False
        assert delisted["trading_status"] == 0

        # Defense A + C: non-authoritative source cannot reactivate delisted row
        await inst_repo.save_instruments_batch(
            [
                _sample_stock(
                    "600001.SH",
                    "600001",
                    "退市测试",
                    "SSE",
                    delisted_date=None,
                    is_active=True,
                    status="active",
                    trading_status=1,
                    source="akshare",
                ),
                # Stock vs index collision guard
                {
                    "instrument_id": "600000.SH",
                    "symbol": "600000",
                    "name": "碰撞指数",
                    "exchange": "SSE",
                    "type": "index",
                    "currency": "CNY",
                    "source": "csindex",
                },
            ]
        )
        delisted_after = await inst_repo.get_instrument_by_id("600001.SH")
        assert delisted_after["status"] == "delisted"
        assert delisted_after["is_active"] is False
        stock_after = await inst_repo.get_instrument_by_id("600000.SH")
        assert stock_after["type"] == "stock"
        assert stock_after["industry"] == "银行"

        # Read paths (async + sync)
        assert (await inst_repo.get_instrument_by_symbol("600000"))["type"] == "stock"
        by_ex = await inst_repo.get_instruments_by_exchange("SSE", is_active=True)
        assert {r["instrument_id"] for r in by_ex} == {"600000.SH", "000001.SH"}
        assert await inst_repo.get_research_target_instrument_ids_by_exchange(
            "SSE"
        ) == ["600000.SH"]
        assert [
            r["instrument_id"]
            for r in await inst_repo.get_research_target_instruments_by_exchange("SSE")
        ] == ["600000.SH"]
        active = await inst_repo.get_active_instruments(
            exchange="SSE", instrument_types=["stock"], tradable_only=True
        )
        assert [r["instrument_id"] for r in active] == ["600000.SH"]
        assert "lot_size" in active[0] and "issue_date" not in active[0]
        filtered = await inst_repo.get_instruments_with_filters(
            exchange="SSE", instrument_type="STOCK", industry="银行"
        )
        assert len(filtered) == 1 and "issue_date" in filtered[0]
        listed = await inst_repo.get_instruments_list(exchange="SSE", is_active=False)
        assert [r["instrument_id"] for r in listed] == ["600001.SH"]
        repair_all = await inst_repo.get_repair_universe_instruments(exchange="SSE")
        assert len(repair_all) == 3

        # Delisted backfill candidates + coverage by year
        candidates = await inst_repo.get_delisted_a_share_quote_backfill_candidates(
            exchanges=["SSE"], delisted_year_start=2020, delisted_year_end=2020
        )
        assert len(candidates) == 1
        assert candidates[0]["instrument_id"] == "600001.SH"
        assert candidates[0]["coverage_status"] == "missing"
        by_year = await inst_repo.get_delisted_a_share_quote_coverage_by_year(
            exchanges=["SSE"]
        )
        assert by_year[0]["delisted_year"] == "2020"
        assert by_year[0]["no_quotes_count"] == 1

        # Lifecycle transitions & evidence tables
        assert await inst_repo.mark_instrument_suspended(
            "600000.SH", source="sse_official", market="MAIN"
        )
        assert (await inst_repo.get_instrument_by_id("600000.SH"))["status"] == "suspended"
        assert await inst_repo.mark_instrument_untradable(
            "600000.SH", source="hkex_official"
        )
        assert (await inst_repo.get_instrument_by_id("600000.SH"))["trading_status"] == 0
        assert await inst_repo.mark_instrument_active(
            "600000.SH", source="sse_official"
        )
        assert (await inst_repo.get_instrument_by_id("600000.SH"))["status"] == "active"
        assert await inst_repo.mark_index_lifecycle_state(
            "000001.SH",
            lifecycle_state="calculation_terminated",
            source="csindex",
        )
        assert (await inst_repo.get_instrument_by_id("000001.SH"))["is_active"] is False
        # Non-index must be rejected by mark_index_lifecycle_state
        assert (
            await inst_repo.mark_index_lifecycle_state(
                "600000.SH",
                lifecycle_state="calculation_terminated",
                source="csindex",
            )
            is False
        )
        assert await inst_repo.mark_instruments_excluded(["000001.SH"]) == 1
        assert (await inst_repo.get_instrument_by_id("000001.SH"))["status"] == "excluded"

        # Master metadata preserves reviewed lineage metadata
        saved_meta = await inst_repo.save_instrument_master_metadata_batch(
            [
                {
                    "instrument_id": "600000.SH",
                    "exchange": "SSE",
                    "product_type": "stock",
                    "metadata": {
                        "a_share_code_lineage": {"prev_code": "600000"},
                        "a_share_listing_date_review": {"decision": "keep"},
                    },
                }
            ]
        )
        assert saved_meta == 1
        await life_repo.save_instrument_master_metadata_batch(
            [
                {
                    "instrument_id": "600000.SH",
                    "exchange": "SSE",
                    "product_type": "stock",
                    "metadata": {},
                }
            ]
        )
        lineage = await inst_repo.get_instrument_master_lineage_metadata(["600000.SH"])
        assert lineage["600000.SH"] == {"prev_code": "600000"}
        reviews = await inst_repo.get_instrument_master_listing_date_reviews(
            ["600000.SH"]
        )
        assert reviews["600000.SH"] == {"decision": "keep"}

        # Discrepancies + index lifecycle evidence
        assert (
            await inst_repo.save_instrument_master_discrepancies(
                [{"instrument_id": "600000.SH", "reason": "check"}],
                exchange="SSE",
                run_id="run-1",
            )
            == 1
        )
        assert (
            await inst_repo.save_index_lifecycle_evidence(
                [
                    {
                        "instrument_id": "000001.SH",
                        "symbol": "000001",
                        "exchange": "SSE",
                        "lifecycle_state": "calculation_terminated",
                        "event_type": "terminate",
                        "effective_date": date(2025, 1, 1),
                        "evidence_url": "https://example.invalid/idx",
                        "confidence": "official",
                    }
                ]
            )
            == 1
        )
        ev = await inst_repo.get_index_lifecycle_evidence(
            exchanges=["SSE"], states=["calculation_terminated"]
        )
        assert len(ev) == 1 and ev[0]["instrument_id"] == "000001.SH"

        # Ghost cleanup deactivates old active stock without quotes
        await inst_repo.save_instruments_batch(
            [
                _sample_stock(
                    "600010.SH",
                    "600010",
                    "幽灵股",
                    "SSE",
                    created_at=datetime(2020, 1, 1),
                )
            ]
        )
        deactivated = await inst_repo.cleanup_ghost_instruments(
            grace_days=30, zombie_grace_days=180
        )
        assert deactivated >= 1
        assert (await inst_repo.get_instrument_by_id("600010.SH"))[
            "status"
        ] == "auto_deactivated_no_data"
    finally:
        await manager.close_async()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_calendar_three_state_and_conflict_blocked(tmp_path):
    manager = _make_manager(tmp_path, "calendar.db")
    try:
        *_, cal_repo, _, _ = _make_repos(manager)

        d_open = date(2026, 12, 28)
        d_conflict = date(2026, 12, 29)
        d_missing = date(2026, 12, 30)

        saved = await cal_repo.save_trading_calendar(
            [
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 28),
                    "is_trading_day": True,
                    "source": "akshare_sina_verified",
                },
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 29),
                    "is_trading_day": True,
                    "source": "akshare_sina_verified",
                },
            ]
        )
        assert saved == 2

        # Same-tier conflicting update must persist conflict_blocked: in reason
        stats = await cal_repo.save_trading_calendar_evidence(
            "SSE",
            [
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 29),
                    "is_trading_day": False,
                    "source": "baostock",
                }
            ],
        )
        assert stats["conflicts_marked"] == 1

        strict_rows = await cal_repo.get_trading_calendar_records_strict(
            "SSE", d_open, d_missing
        )
        conflict_row = next(r for r in strict_rows if r["date"].date() == d_conflict)
        assert str(conflict_row["reason"]).startswith(CALENDAR_CONFLICT_PREFIX)

        statuses = await cal_repo.resolve_trading_calendar_statuses(
            "SSE", [d_open, d_conflict, d_missing]
        )
        assert statuses[d_open].status == "open"
        assert statuses[d_conflict].status == "unknown"
        assert statuses[d_conflict].conflict_blocked is True
        assert statuses[d_missing].status == "unknown"

        # Authoritative exchange source resolves conflict
        await cal_repo.save_trading_calendar_evidence(
            "SSE",
            [
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 29),
                    "is_trading_day": False,
                    "source": "sse_official",
                    "reason": "holiday",
                }
            ],
        )
        resolved = await cal_repo.resolve_trading_calendar_statuses("SSE", [d_conflict])
        assert resolved[d_conflict].status == "closed"
        assert resolved[d_conflict].conflict_blocked is False

        # Convenience calendar reads
        assert await cal_repo.is_trading_day("SSE", "2026-12-28") is True
        assert await cal_repo.is_trading_day("SSE", "2026-12-29") is False
        assert await cal_repo.get_trading_days("SSE", "2026-12-28", "2026-12-30", True) == [
            d_open
        ]
        assert await cal_repo.get_next_trading_day("SSE", "2026-12-27") == datetime(
            2026, 12, 28
        )
        assert await cal_repo.get_previous_trading_day("SSE", "2026-12-29") == datetime(
            2026, 12, 28
        )
        latest = await cal_repo.get_latest_calendar_record("SSE")
        assert latest is not None and latest["date"].date() == d_conflict
        cal_stats = await cal_repo.get_calendar_statistics("SSE")
        assert cal_stats["total_days"] == 2
        assert cal_stats["trading_days"] == 1
        assert cal_stats["non_trading_days"] == 1
        assert len(await cal_repo.get_trading_calendar_records("SSE", d_open, d_conflict)) == 2
    finally:
        await manager.close_async()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_daily_quote_watermark_and_maintenance_ops(tmp_path):
    manager = _make_manager(tmp_path, "daily_quotes.db")
    try:
        (
            inst_repo,
            _,
            quote_repo,
            cal_repo,
            wm_repo,
            ops_repo,
        ) = _make_repos(manager)

        await inst_repo.save_instruments_batch(
            [_sample_stock("600000.SH", "600000", "浦发银行", "SSE")]
        )
        await cal_repo.save_trading_calendar_evidence(
            "SSE",
            [
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 28),
                    "is_trading_day": True,
                    "source": "sse_official",
                },
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 29),
                    "is_trading_day": False,
                    "source": "sse_official",
                },
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 30),
                    "is_trading_day": True,
                    "source": "akshare_sina_verified",
                },
            ],
        )
        # Create conflict_blocked on 2026-12-30
        await cal_repo.save_trading_calendar_evidence(
            "SSE",
            [
                {
                    "exchange": "SSE",
                    "date": datetime(2026, 12, 30),
                    "is_trading_day": False,
                    "source": "baostock",
                }
            ],
        )

        # Save daily quotes with calendar guard ON
        stats = await quote_repo.save_daily_data(
            [
                {
                    "instrument_id": "600000.SH",
                    "time": datetime(2026, 12, 28),
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,
                    "amount": 10200.0,
                    "source": "baostock",
                },
                {
                    # Closed day -> rejected
                    "instrument_id": "600000.SH",
                    "time": datetime(2026, 12, 29),
                    "open": 10.2,
                    "high": 10.3,
                    "low": 10.1,
                    "close": 10.2,
                    "volume": 100,
                    "amount": 1020.0,
                    "source": "baostock",
                },
                {
                    # conflict_blocked day -> rejected
                    "instrument_id": "600000.SH",
                    "time": datetime(2026, 12, 30),
                    "open": 10.2,
                    "high": 10.3,
                    "low": 10.1,
                    "close": 10.2,
                    "volume": 100,
                    "amount": 1020.0,
                    "source": "baostock",
                },
            ],
            return_stats=True,
            enforce_trading_calendar=True,
            instrument_type="stock",
        )
        assert stats["inserted"] == 1
        assert stats["calendar_rejected"] == 2
        assert stats["changelog_written"] == 1

        # Re-insert identical -> unchanged; update close -> changed + changelog
        same_stats = await quote_repo.save_daily_quotes(
            [
                {
                    "instrument_id": "600000.SH",
                    "time": datetime(2026, 12, 28),
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "volume": 1000,
                    "amount": 10200.0,
                    "source": "baostock",
                }
            ],
            return_stats=True,
        )
        assert same_stats["unchanged"] == 1
        assert same_stats["changelog_written"] == 0

        upd_stats = await quote_repo.save_daily_data(
            [
                {
                    "instrument_id": "600000.SH",
                    "time": datetime(2026, 12, 28),
                    "open": 10.0,
                    "high": 10.6,
                    "low": 9.8,
                    "close": 10.4,
                    "volume": 1200,
                    "amount": 12480.0,
                    "source": "baostock",
                }
            ],
            return_stats=True,
        )
        assert upd_stats["changed"] == 1
        assert upd_stats["changelog_written"] == 1

        # Quote reads
        df = await quote_repo.get_daily_quotes(
            instrument_id="600000.SH", return_format="pandas"
        )
        assert isinstance(df, pd.DataFrame) and len(df) == 1
        assert df.iloc[0]["close"] == pytest.approx(10.4)
        one = await quote_repo.get_daily_quote("600000.SH", date(2026, 12, 28))
        assert one is not None and one["volume"] == 1200
        assert await quote_repo.get_latest_quote_date("600000.SH") == datetime(
            2026, 12, 28
        )
        assert await quote_repo.count_quotes_by_instrument("600000.SH") == 1
        assert await quote_repo.get_existing_data_dates(
            "600000.SH", date(2026, 12, 1), date(2026, 12, 31)
        ) == [date(2026, 12, 28)]
        assert await quote_repo.get_existing_data_dates_by_exchange(
            "SSE", date(2026, 12, 1), date(2026, 12, 31)
        ) == {date(2026, 12, 28)}
        assert await quote_repo.get_instrument_date_range("600000.SH") == {
            "start_date": date(2026, 12, 28),
            "end_date": date(2026, 12, 28),
        }
        cov = await quote_repo.get_daily_coverage(date(2026, 12, 28), exchange="SSE")
        assert cov["listed_count"] == 1 and cov["quoted_count"] == 1
        latest_by_ex = await quote_repo.get_latest_stock_quote_dates_by_exchange(["SSE"])
        assert latest_by_ex == {"SSE": date(2026, 12, 28)}

        # Change watermark
        wm = await wm_repo.get_change_watermark(
            domain="quotes", dataset="daily_quotes"
        )
        assert wm["latest_sequence"] == 2 and wm["is_empty"] is False
        changes_page1 = await wm_repo.get_data_changes(
            since_sequence=0, domain="quotes", limit=1
        )
        assert changes_page1["count"] == 1 and changes_page1["has_more"] is True
        changes_page2 = await wm_repo.get_data_changes(
            since_sequence=changes_page1["next_sequence"],
            domain="quotes",
            limit=10,
        )
        assert changes_page2["count"] == 1 and changes_page2["has_more"] is False
        assert changes_page2["changes"][0]["change_type"] == "update"
        health = await wm_repo.get_change_watermark_health()
        assert health["total_change_rows"] == 2

        # Operational watermark advances successful_through ONLY on success
        await wm_repo.upsert_operational_watermark(
            watermark_name="daily_quotes_sse",
            status="success",
            attempted_through="2026-12-28",
            metadata={"rows": 1},
        )
        await wm_repo.upsert_operational_watermark(
            watermark_name="daily_quotes_sse",
            status="failed",
            attempted_through="2026-12-29",
            metadata={"error": "timeout"},
        )
        op_wm = await wm_repo.get_operational_watermark("daily_quotes_sse")
        assert op_wm["successful_through"] == datetime(2026, 12, 28)
        assert op_wm["last_attempted_through"] == datetime(2026, 12, 29)
        assert op_wm["last_status"] == "failed"

        # Maintenance ops (via DailyQuoteRepository delegation + direct)
        batch_id = await quote_repo.create_data_update(
            {
                "batch_id": "batch-1",
                "update_type": "daily",
                "target": "quotes",
                "exchange": "SSE",
                "start_date": datetime(2026, 12, 28),
                "end_date": datetime(2026, 12, 28),
                "total_instruments": 1,
                "processed_instruments": 1,
                "new_records": 1,
                "updated_records": 0,
                "error_records": 0,
                "status": "running",
                "progress": 0.0,
                "started_at": datetime(2026, 12, 28, 16, 0, 0),
            }
        )
        assert batch_id == "batch-1"
        assert await quote_repo.update_data_update_progress(
            "batch-1", 100.0, status="completed"
        )
        updates = await ops_repo.get_data_updates(batch_id="batch-1")
        assert len(updates) == 1 and updates[0]["status"] == "completed"
        db_stats = await quote_repo.get_database_statistics()
        assert db_stats["instruments"]["total"] == 1
        assert db_stats["daily_quotes"]["total"] == 1
        supp = await quote_repo.get_stats_supplement()
        assert supp["quotes_latest"] == datetime(2026, 12, 28)
        quality = await quote_repo.assess_data_quality(
            "600000.SH", date(2026, 12, 1), date(2026, 12, 31)
        )
        assert quality == pytest.approx(1.0)
        assert await quote_repo.execute_read_query("DELETE FROM instruments") == []
        assert (
            len(
                await quote_repo.execute_read_query(
                    "SELECT instrument_id FROM instruments WHERE exchange = :ex",
                    {"ex": "SSE"},
                )
            )
            == 1
        )
        assert await quote_repo.execute_query("DROP TABLE instruments") is False
        assert await quote_repo.execute_query("ANALYZE") is True
        integrity = await quote_repo.validate_data_integrity()
        assert integrity["total_issues"] == 0
        backup_path = tmp_path / "backup.db"
        assert await quote_repo.backup_database(str(backup_path)) is True
        assert backup_path.exists()
    finally:
        await manager.close_async()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_shared_session_unit_of_work_atomicity(tmp_path):
    manager = _make_manager(tmp_path, "uow.db")
    try:
        inst_repo, _, quote_repo, cal_repo, wm_repo, _ = _make_repos(manager)

        # Rollback scenario: nothing should persist
        async with manager.get_async_session() as session:
            await inst_repo.save_instruments_batch(
                [_sample_stock("600000.SH", "600000", "浦发银行", "SSE")],
                session=session,
            )
            await cal_repo.save_trading_calendar(
                [
                    {
                        "exchange": "TESTX",
                        "date": datetime(2026, 12, 28),
                        "is_trading_day": True,
                        "source": "test",
                    }
                ],
                session=session,
            )
            await quote_repo.save_daily_data(
                [
                    {
                        "instrument_id": "600000.SH",
                        "time": datetime(2026, 12, 28),
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.8,
                        "close": 10.2,
                        "volume": 1000,
                        "amount": 10200.0,
                        "source": "baostock",
                    }
                ],
                session=session,
            )
            await wm_repo.upsert_operational_watermark(
                watermark_name="uow_wm",
                status="success",
                attempted_through="2026-12-28",
                session=session,
            )
            await session.rollback()

        assert await inst_repo.get_instrument_by_id("600000.SH") is None
        assert await quote_repo.count_quotes_by_instrument("600000.SH") == 0
        assert (await wm_repo.get_change_watermark())["is_empty"] is True
        assert await wm_repo.get_operational_watermark("uow_wm") is None

        # Commit scenario: all 4 repositories commit atomically
        async with manager.get_async_session() as session:
            await inst_repo.save_instruments_batch(
                [_sample_stock("600000.SH", "600000", "浦发银行", "SSE")],
                session=session,
            )
            await cal_repo.save_trading_calendar(
                [
                    {
                        "exchange": "TESTX",
                        "date": datetime(2026, 12, 28),
                        "is_trading_day": True,
                        "source": "test",
                    }
                ],
                session=session,
            )
            await quote_repo.save_daily_data(
                [
                    {
                        "instrument_id": "600000.SH",
                        "time": datetime(2026, 12, 28),
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.8,
                        "close": 10.2,
                        "volume": 1000,
                        "amount": 10200.0,
                        "source": "baostock",
                    }
                ],
                session=session,
            )
            await wm_repo.upsert_operational_watermark(
                watermark_name="uow_wm",
                status="success",
                attempted_through="2026-12-28",
                session=session,
            )
            await session.commit()

        assert await inst_repo.get_instrument_by_id("600000.SH") is not None
        assert await quote_repo.count_quotes_by_instrument("600000.SH") == 1
        assert (await wm_repo.get_change_watermark())["latest_sequence"] == 1
        assert await wm_repo.get_operational_watermark("uow_wm") is not None
        assert await cal_repo.is_trading_day("TESTX", date(2026, 12, 28)) is True
    finally:
        await manager.close_async()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_dual_workload_pool_isolation_and_worker_loop_nullpool(tmp_path):
    """Verify api QueuePool vs task NullPool worker-loop isolation with zero fd leaks."""
    from utils import config_manager

    original_get_nested = config_manager.get_nested

    def patched_get_nested(key, default=None):
        if key == "database_config.task_async_pool":
            return {"pool_class": "nullpool"}
        if key == "database_config.api_async_pool":
            return {"pool_class": "queuepool", "pool_size": 2, "max_overflow": 2}
        return original_get_nested(key, default)

    with patch.object(config_manager, "get_nested", side_effect=patched_get_nested):
        manager = _make_manager(tmp_path, "dual_pool.db")
    try:
        assert isinstance(manager.task_async_engine.sync_engine.pool, NullPool)
        assert isinstance(
            manager.api_async_engine.sync_engine.pool, AsyncAdaptedQueuePool
        )
        assert manager.TaskAsyncSessionLocal is not manager.ApiAsyncSessionLocal

        inst_repo, _, quote_repo, cal_repo, wm_repo, _ = _make_repos(manager)

        # Verify session routing on all 4 core repositories
        for repo in (inst_repo, quote_repo, cal_repo, wm_repo):
            async with db_workload_context("api"):
                async with repo.get_async_session() as api_sess:
                    assert api_sess.bind is manager.api_async_engine
            async with db_workload_context("task"):
                async with repo.get_async_session() as task_sess:
                    assert task_sess.bind is manager.task_async_engine
        assert get_current_db_workload() == "task"

        # Prime DB under API workload
        async with db_workload_context("api"):
            assert await inst_repo.save_instruments_batch(
                [_sample_stock("600000.SH", "600000", "浦发银行", "SSE")]
            )
            assert await cal_repo.save_trading_calendar(
                [
                    {
                        "exchange": "SSE",
                        "date": datetime(2026, 12, 28),
                        "is_trading_day": True,
                        "source": "sse_official",
                    }
                ]
            )

        # Run worker-loop iterations in a separate thread under task NullPool
        fd_dir = f"/proc/{os.getpid()}/fd"
        # Warm up once before measuring fd baseline
        errors: list[BaseException] = []

        def worker_run(day_offset: int) -> None:
            async def _job():
                async with db_workload_context("task"):
                    dt = datetime(2026, 12, 28) + timedelta(days=day_offset)
                    await quote_repo.save_daily_data(
                        [
                            {
                                "instrument_id": "600000.SH",
                                "time": dt,
                                "open": 10.0,
                                "high": 10.5,
                                "low": 9.8,
                                "close": 10.2 + day_offset * 0.1,
                                "volume": 1000,
                                "amount": 10200.0,
                                "source": "baostock",
                            }
                        ]
                    )
                    await wm_repo.upsert_operational_watermark(
                        watermark_name="worker_wm",
                        status="success",
                        attempted_through=dt,
                    )
                    await cal_repo.get_trading_days("SSE")
                    await inst_repo.get_instrument_by_id("600000.SH")

            try:
                asyncio.run(_job())
            except BaseException as exc:
                errors.append(exc)

        t0 = threading.Thread(target=worker_run, args=(0,))
        t0.start()
        t0.join()
        assert not errors, errors

        baseline_fds = len(os.listdir(fd_dir))
        for offset in range(1, 6):
            thread = threading.Thread(target=worker_run, args=(offset,))
            thread.start()
            thread.join()
            assert not errors, errors
        after_fds = len(os.listdir(fd_dir))
        assert after_fds <= baseline_fds + 1, (
            f"FD count grew across NullPool worker loops: {baseline_fds} -> {after_fds}"
        )

        # Verify API pool sees all committed worker writes cleanly
        async with db_workload_context("api"):
            assert await quote_repo.count_quotes_by_instrument("600000.SH") == 6
            op_wm = await wm_repo.get_operational_watermark("worker_wm")
            assert op_wm["successful_through"] == datetime(2027, 1, 2)
    finally:
        await manager.close_async()
