"""Offline unit tests for DailyQuoteRepository pre_close/change regression guard."""

from __future__ import annotations

from datetime import datetime

import pytest
from sqlalchemy import select

from database.connection import DatabaseManager
from database.models import DataChangeLogDB, DailyQuoteDB, InstrumentDB
from database.repositories import CalendarRepository, DailyQuoteRepository, WatermarkRepository


def _make_repo(tmp_path):
    manager = DatabaseManager(str(tmp_path / "daily_quote_guard.db"))
    manager.initialize()
    manager.create_tables()
    with manager.get_session() as session:
        session.add(
            InstrumentDB(
                instrument_id="03415.HK",
                symbol="03415",
                name="Unit Test HK",
                exchange="HKEX",
                type="stock",
                currency="HKD",
                source="unit",
            )
        )
        session.commit()
    calendar_repo = CalendarRepository(db=manager)
    watermark_repo = WatermarkRepository(db=manager)
    repo = DailyQuoteRepository(
        db=manager,
        calendar_repo=calendar_repo,
        watermark_repo=watermark_repo,
    )
    return manager, repo


def _base_quote(**overrides):
    row = {
        "time": datetime(2026, 12, 30),
        "instrument_id": "03415.HK",
        "open": 74.12,
        "high": 74.14,
        "low": 73.90,
        "close": 74.00,
        "volume": 12540,
        "amount": 928656.0,
        "turnover": 0.05,
        "pre_close": 74.12,
        "change": -0.12,
        "pct_change": -0.16,
        "tradestatus": 1,
        "factor": 1.0,
        "adjustment_type": "none",
        "is_complete": True,
        "quality_score": 1.0,
        "source": "akshare",
        "batch_id": "b1",
    }
    row.update(overrides)
    return row


@pytest.mark.unit
@pytest.mark.asyncio
async def test_save_daily_data_preserves_valid_pre_close_and_change_on_zero_placeholder(tmp_path):
    manager, repo = _make_repo(tmp_path)
    try:
        insert_stats = await repo.save_daily_data(
            [_base_quote()], return_stats=True, enforce_trading_calendar=False
        )
        assert insert_stats["inserted"] == 1
        assert insert_stats["changelog_written"] == 1

        # Re-save same bar with zero pre_close/change (typical short-window first row)
        regressed_stats = await repo.save_daily_data(
            [_base_quote(pre_close=0.0, change=0.0, batch_id="b2")],
            return_stats=True,
            enforce_trading_calendar=False,
        )
        assert regressed_stats["unchanged"] == 1
        assert regressed_stats["changed"] == 0
        assert regressed_stats["changelog_written"] == 0

        with manager.get_session() as session:
            saved = session.execute(select(DailyQuoteDB)).scalar_one()
            assert saved.pre_close == 74.12
            assert saved.change == -0.12
            assert saved.row_version == 1
            logs = session.execute(select(DataChangeLogDB)).scalars().all()
            assert len(logs) == 1
            assert logs[0].change_type == "insert"
    finally:
        manager.close()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_save_daily_data_preserves_valid_pre_close_on_none_placeholder(tmp_path):
    manager, repo = _make_repo(tmp_path)
    try:
        await repo.save_daily_data(
            [_base_quote()], return_stats=True, enforce_trading_calendar=False
        )
        stats = await repo.save_daily_data(
            [_base_quote(pre_close=None, change=None, batch_id="b2")],
            return_stats=True,
            enforce_trading_calendar=False,
        )
        assert stats["unchanged"] == 1
        assert stats["changed"] == 0
    finally:
        manager.close()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_save_daily_data_updates_when_close_changes_or_new_positive_pre_close(tmp_path):
    manager, repo = _make_repo(tmp_path)
    try:
        await repo.save_daily_data(
            [_base_quote()], return_stats=True, enforce_trading_calendar=False
        )

        # Case 1: close genuinely changed -> must update even if incoming pre_close is 0.0
        stats_close = await repo.save_daily_data(
            [_base_quote(close=74.50, pre_close=0.0, change=0.0, batch_id="b2")],
            return_stats=True,
            enforce_trading_calendar=False,
        )
        assert stats_close["changed"] == 1
        assert stats_close["unchanged"] == 0

        # Case 2: incoming valid positive pre_close -> must update normally
        stats_pre = await repo.save_daily_data(
            [_base_quote(close=74.50, pre_close=74.20, change=0.30, batch_id="b3")],
            return_stats=True,
            enforce_trading_calendar=False,
        )
        assert stats_pre["changed"] == 1

        with manager.get_session() as session:
            saved = session.execute(select(DailyQuoteDB)).scalar_one()
            assert saved.close == 74.50
            assert saved.pre_close == 74.20
            assert saved.change == 0.30
            assert saved.row_version == 3
    finally:
        manager.close()
