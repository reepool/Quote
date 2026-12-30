"""Temporary SQLite equivalence and contract tests for QuoteMaintenanceService."""

from __future__ import annotations

import sqlite3
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from data_manager import DataManager
from database.connection import DatabaseManager
from database.models import InstrumentDB, TradingCalendarDB
from database.operations import DatabaseOperations
from quote_maintenance import (
    DownloadProgress,
    HistoricalDownloadCommand,
    QuoteMaintenanceMode,
    QuoteMaintenanceService,
    QuoteUpdateCommand,
)
from utils.sync_contracts import ExecutionResult, SyncMode


async def _create_temp_ops(db_path):
    manager = DatabaseManager(str(db_path))
    manager.initialize()
    manager.create_tables()
    ops = DatabaseOperations(auto_initialize=False)
    ops.db = manager
    ops.engine = manager.sync_engine
    ops.async_engine = manager.async_engine
    ops.SessionLocal = manager.SessionLocal
    ops.AsyncSessionLocal = manager.TaskAsyncSessionLocal
    return manager, ops


def _seed_market_fixture(manager: DatabaseManager) -> None:
    """Seed A-share (SSE/SZSE/BSE) + HKEX (with half-day, closed, suspended) fixtures."""
    with manager.get_session() as session:
        session.add_all(
            [
                InstrumentDB(
                    instrument_id="600000.SH",
                    symbol="600000",
                    name="PF Bank",
                    exchange="SSE",
                    type="stock",
                    currency="CNY",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
                InstrumentDB(
                    instrument_id="000001.SZ",
                    symbol="000001",
                    name="Ping An Bank",
                    exchange="SZSE",
                    type="stock",
                    currency="CNY",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
                InstrumentDB(
                    instrument_id="000002.SZ",
                    symbol="000002",
                    name="Suspended Co",
                    exchange="SZSE",
                    type="stock",
                    currency="CNY",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
                InstrumentDB(
                    instrument_id="00001.HK",
                    symbol="00001",
                    name="CKH Holdings",
                    exchange="HKEX",
                    type="stock",
                    currency="HKD",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
                # Verified calendars (SSE/SZSE/HKEX)
                TradingCalendarDB(
                    exchange="SSE",
                    date=date(2026, 12, 23),
                    is_trading_day=True,
                    session_type="full_day",
                    source="baostock",
                ),
                TradingCalendarDB(
                    exchange="SSE",
                    date=date(2026, 12, 24),
                    is_trading_day=True,
                    session_type="full_day",
                    source="baostock",
                ),
                TradingCalendarDB(
                    exchange="SZSE",
                    date=date(2026, 12, 23),
                    is_trading_day=True,
                    session_type="full_day",
                    source="baostock",
                ),
                TradingCalendarDB(
                    exchange="SZSE",
                    date=date(2026, 12, 24),
                    is_trading_day=True,
                    session_type="full_day",
                    source="baostock",
                ),
                TradingCalendarDB(
                    exchange="HKEX",
                    date=date(2026, 12, 23),
                    is_trading_day=True,
                    session_type="full_day",
                    source="hkex_official",
                ),
                TradingCalendarDB(
                    exchange="HKEX",
                    date=date(2026, 12, 24),
                    is_trading_day=True,
                    session_type="half_day",
                    source="hkex_official",
                ),
                TradingCalendarDB(
                    exchange="HKEX",
                    date=date(2026, 12, 25),
                    is_trading_day=False,
                    session_type="closed",
                    source="hkex_official",
                ),
            ]
        )
        session.commit()


def _quote_bar(instrument_id: str, trade_date: date, close: float, tradestatus: int = 1):
    return {
        "time": datetime.combine(trade_date, datetime.min.time()),
        "instrument_id": instrument_id,
        "open": close - 0.2,
        "high": close + 0.3,
        "low": close - 0.4,
        "close": close,
        "volume": 10000 if tradestatus == 1 else 0,
        "amount": close * 10000 if tradestatus == 1 else 0.0,
        "pre_close": close - 0.1,
        "change": 0.1,
        "pct_change": 1.0,
        "tradestatus": tradestatus,
        "factor": 1.0,
        "adjustment_type": "none",
        "is_complete": True,
        "quality_score": 1.0,
        "source": "unit",
        "batch_id": "eq-batch",
    }


def _dump_daily_quotes(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            """
            SELECT instrument_id, date(time), open, high, low, close, volume, tradestatus
            FROM daily_quotes
            ORDER BY instrument_id, date(time)
            """
        ).fetchall()
        return rows
    finally:
        conn.close()


def _build_mock_source_factory(bars_by_id):
    sf = Mock()
    sf.last_daily_data_diagnostic = {}

    async def _get_daily_data(
        exchange,
        instrument_id,
        symbol,
        start_dt,
        end_dt,
        instrument_type="stock",
        source_symbol="",
        **kwargs,
    ):
        del exchange, symbol, instrument_type, source_symbol, kwargs
        return [
            {k: v for k, v in row.items() if k != "_force_return"}
            for row in bars_by_id.get(instrument_id, [])
            if start_dt.date() <= row["time"].date() <= end_dt.date()
            or row.get("_force_return")
        ]

    async def _get_trading_days(exchange, start_d, end_d):
        del exchange
        return [date(2026, 12, 23), date(2026, 12, 24)]

    sf.get_daily_data = AsyncMock(side_effect=_get_daily_data)
    sf.get_trading_days = AsyncMock(side_effect=_get_trading_days)
    sf.update_trading_calendar = AsyncMock(return_value=2)
    return sf


def _master_sync_payload():
    return {
        "status": "success",
        "summary": {
            "exchanges": ["SSE", "SZSE", "HKEX"],
            "added_instruments": 3,
            "master_rows_saved": 4,
            "deactivated_instruments": 1,
            "active_count": 4,
        },
        "exchanges": {
            "SSE": {"status": "success", "after": {"active_count": 1}},
            "SZSE": {"status": "success", "after": {"active_count": 2}},
            "HKEX": {"status": "success", "after": {"active_count": 1}},
        },
        "warnings": [],
        "errors": [],
    }


@pytest.mark.asyncio
@pytest.mark.unit
async def test_update_daily_data_equivalence_with_legacy_data_manager(tmp_path, monkeypatch):
    """Old DataManager and new QuoteMaintenanceService must produce identical DB & contract outputs."""
    monkeypatch.chdir(tmp_path)
    target_date = date(2026, 12, 24)
    prev_date = date(2026, 12, 23)

    bars_by_id = {
        "600000.SH": [_quote_bar("600000.SH", target_date, 10.5)],
        "000001.SZ": [_quote_bar("000001.SZ", target_date, 12.2)],
        "000002.SZ": [],  # suspended on prev_date -> legitimate_no_quote
        # Half-day bar allowed; closed Christmas bar must be rejected by calendar guard
        "00001.HK": [
            _quote_bar("00001.HK", target_date, 41.0),
            {**_quote_bar("00001.HK", date(2026, 12, 25), 99.0), "_force_return": True},
        ],
    }
    data_config = {
        "instrument_types": ["stock"],
        "daily_update_catchup": {"enabled": False},
        "daily_update_unresolved_retry": {"enabled": False},
    }

    old_db_path = tmp_path / "old_dm.db"
    new_db_path = tmp_path / "new_svc.db"
    old_mgr, old_ops = await _create_temp_ops(old_db_path)
    new_mgr, new_ops = await _create_temp_ops(new_db_path)
    try:
        for mgr, ops in ((old_mgr, old_ops), (new_mgr, new_ops)):
            _seed_market_fixture(mgr)
            # Seed prior day quotes; 000002.SZ is suspended (tradestatus=0)
            await ops.save_daily_quotes(
                [
                    _quote_bar("600000.SH", prev_date, 10.2),
                    _quote_bar("000001.SZ", prev_date, 12.0),
                    _quote_bar("000002.SZ", prev_date, 8.5, tradestatus=0),
                    _quote_bar("00001.HK", prev_date, 40.5),
                ],
                return_stats=True,
            )

        # Run legacy DataManager path
        old_dm = DataManager.__new__(DataManager)
        old_dm.db_ops = old_ops
        old_dm.data_config = dict(data_config)
        old_dm.config = Mock()
        old_dm.config.get_nested.side_effect = lambda key, default=None: default
        old_dm.progress = DownloadProgress(batch_id="eq-batch")
        old_dm.source_factory = _build_mock_source_factory(bars_by_id)
        old_dm._maybe_sync_instrument_master_before_daily_update = AsyncMock(
            return_value=_master_sync_payload()
        )
        old_dm._batch_sync_adjustment_factors = AsyncMock(
            return_value={"status": "success", "synced": 0, "failed": 0}
        )
        old_result = await old_dm.update_daily_data(
            exchanges=["SSE", "SZSE", "HKEX"],
            target_date=target_date,
            run_factor_audit=False,
        )

        # Run new QuoteMaintenanceService path
        new_svc = QuoteMaintenanceService(
            db_ops=new_ops,
            source_factory=_build_mock_source_factory(bars_by_id),
            data_config=dict(data_config),
            progress=DownloadProgress(batch_id="eq-batch"),
            master_governance_pre_step_runner=AsyncMock(
                return_value=_master_sync_payload()
            ),
            factor_sync_runner=AsyncMock(
                return_value={"status": "success", "synced": 0, "failed": 0}
            ),
            persist_reports=False,
        )
        new_result = await new_svc.execute(
            QuoteUpdateCommand(
                mode=QuoteMaintenanceMode.TARGET_DATE,
                exchanges=["SSE", "SZSE", "HKEX"],
                target_date=target_date,
                run_factor_audit=False,
            )
        )

        # 1. Exact DB row equivalence (including HKEX half-day admitted & closed day rejected)
        old_rows = _dump_daily_quotes(old_db_path)
        new_rows = _dump_daily_quotes(new_db_path)
        assert new_rows == old_rows
        assert all(row[1] != "2026-12-25" for row in new_rows)
        assert ("00001.HK", "2026-12-24", 40.8, 41.3, 40.6, 41.0, 10000, 1) in new_rows

        # 2. Exact change_watermark equivalence
        old_wm = await old_ops.get_change_watermark(domain="quotes", dataset="daily_quotes")
        new_wm = await new_ops.get_change_watermark(domain="quotes", dataset="daily_quotes")
        assert new_wm["latest_sequence"] == old_wm["latest_sequence"]

        # 3. Exact integrity & failure classification equivalence
        assert new_result["success_count"] == old_result["success_count"] == 3
        assert new_result["failure_count"] == old_result["failure_count"] == 0
        assert new_result["stock_failure_count"] == old_result["stock_failure_count"] == 0
        assert new_result["total_quotes_added"] == old_result["total_quotes_added"] == 3
        assert new_result["integrity_stats"]["calendar_rejected_bars"] == old_result["integrity_stats"]["calendar_rejected_bars"] == 1
        assert new_result["integrity_stats"]["legitimate_no_quote"] == old_result["integrity_stats"]["legitimate_no_quote"] == 1
        assert new_result["integrity_stats"]["empty_unresolved"] == old_result["integrity_stats"]["empty_unresolved"] == 0

        # 4. Pre-step isolation and canonical ExecutionResult equivalence
        old_exec = ExecutionResult.from_dict(old_result["execution_result"])
        new_exec = ExecutionResult.from_dict(new_result["execution_result"])
        assert new_exec.mode == old_exec.mode == SyncMode.INCREMENTAL
        assert new_exec.status == old_exec.status == "success"
        assert new_exec.counts == old_exec.counts
        assert new_exec.pre_steps["instrument_master_sync"].to_dict() == old_exec.pre_steps["instrument_master_sync"].to_dict()
        assert new_exec.pre_steps["instrument_master_sync"].counts["created"] == 3
        # Master counts MUST NOT leak into main quote counts
        assert "created" not in new_exec.counts

        # 5. Closed calendar day (2026-12-25) produces normal calendar skip without writes
        closed_res = await new_svc.update_daily_data(
            exchanges=["HKEX"],
            target_date=date(2026, 12, 25),
            run_factor_audit=False,
        )
        assert closed_res["calendar_closed_exchanges"] == ["HKEX"]
        assert closed_res["integrity_stats"]["calendar_closed"] == 1
        assert closed_res["failure_count"] == 0

        # 6. Unknown calendar day (2026-12-28) blocks ingestion cleanly
        unknown_res = await new_svc.update_daily_data(
            exchanges=["HKEX"],
            target_date=date(2026, 12, 28),
            run_factor_audit=False,
        )
        assert unknown_res["calendar_unknown_exchanges"] == ["HKEX"]
        assert unknown_res["integrity_stats"]["calendar_unknown"] == 1
    finally:
        await old_mgr.close_async()
        await new_mgr.close_async()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_range_backfill_historical_and_single_instrument(tmp_path):
    """Verify BACKFILL range update, historical download, and lazy single-instrument download."""
    db_path = tmp_path / "range_hist.db"
    mgr, ops = await _create_temp_ops(db_path)
    try:
        _seed_market_fixture(mgr)
        d1, d2 = date(2026, 12, 23), date(2026, 12, 24)
        bars_by_id = {
            "600000.SH": [_quote_bar("600000.SH", d1, 10.0), _quote_bar("600000.SH", d2, 10.4)],
            "00001.HK": [_quote_bar("00001.HK", d1, 40.0), _quote_bar("00001.HK", d2, 40.5)],
        }
        sf = _build_mock_source_factory(bars_by_id)
        primary_source = Mock()
        primary_source.name = "mock_primary"
        primary_source.get_daily_data = AsyncMock(
            return_value=[_quote_bar("00001.HK", d1, 40.0), _quote_bar("00001.HK", d2, 40.5)]
        )
        sf.ensure_primary_source_ready = AsyncMock(return_value=primary_source)

        svc = QuoteMaintenanceService(
            db_ops=ops,
            source_factory=sf,
            data_config={"instrument_types": ["stock"], "batch_size": 10},
            persist_reports=False,
        )

        # Range backfill (SyncMode.BACKFILL)
        range_res = await svc.execute(
            QuoteUpdateCommand(
                mode=QuoteMaintenanceMode.RANGE,
                exchanges=["SSE"],
                start_date=d1,
                end_date=d2,
                sync_adjustment_factors=False,
            )
        )
        range_exec = ExecutionResult.from_dict(range_res["execution_result"])
        assert range_exec.mode == SyncMode.BACKFILL
        assert range_res["total_quotes_added"] == 2
        assert range_res["pre_steps"]["instrument_master_sync"]["status"] == "skipped"

        # Historical download command
        hist_res = await svc.execute(
            HistoricalDownloadCommand(
                exchanges=["SSE"],
                start_date=d1,
                end_date=d2,
                resume=False,
                force_update_calendar=False,
                instrument_types=["stock"],
            )
        )
        hist_exec = ExecutionResult.from_dict(hist_res["execution_result"])
        assert hist_exec.mode == SyncMode.BACKFILL
        assert hist_res["status"] == "success"
        assert hist_exec.counts["total_quotes"] == 2

        # Single instrument download verifies ensure_primary_source_ready lazy activation
        ok = await svc.download_single_instrument_data(
            "00001.HK",
            {"exchange": "HKEX", "symbol": "00001", "type": "stock"},
            d1,
            d2,
        )
        assert ok is True
        sf.ensure_primary_source_ready.assert_awaited_once_with("HKEX")

        rows = _dump_daily_quotes(db_path)
        assert ("00001.HK", "2026-12-23", 39.8, 40.3, 39.6, 40.0, 10000, 1) in rows
        assert ("00001.HK", "2026-12-24", 40.3, 40.8, 40.1, 40.5, 10000, 1) in rows
    finally:
        await mgr.close_async()
