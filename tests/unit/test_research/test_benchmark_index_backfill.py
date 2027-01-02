"""Offline unit tests for declarative benchmark index registration and backfill."""

from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path

import pytest

from research.backtest_data.benchmark_index_backfill import (
    ensure_benchmark_index_instruments,
    sync_benchmark_index_daily_quotes,
)


def _create_quotes_db(db_path: Path) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE instruments (
                instrument_id TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                exchange TEXT NOT NULL,
                type TEXT NOT NULL,
                currency TEXT NOT NULL,
                market TEXT,
                status TEXT NOT NULL,
                is_active INTEGER NOT NULL,
                is_st INTEGER NOT NULL,
                trading_status INTEGER NOT NULL,
                listed_date TEXT,
                source TEXT,
                source_symbol TEXT,
                created_at TEXT,
                updated_at TEXT,
                data_version INTEGER
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE daily_quotes (
                time TEXT NOT NULL,
                instrument_id TEXT NOT NULL,
                open REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                close REAL NOT NULL,
                volume INTEGER NOT NULL,
                amount REAL NOT NULL,
                turnover REAL,
                pre_close REAL,
                change REAL,
                pct_change REAL,
                tradestatus INTEGER NOT NULL,
                factor REAL NOT NULL,
                adjustment_type TEXT,
                is_complete INTEGER,
                quality_score REAL,
                source TEXT,
                created_at TEXT,
                updated_at TEXT,
                PRIMARY KEY (time, instrument_id)
            )
            """
        )
        conn.commit()


def test_ensure_and_sync_bse_benchmark_list_of_dicts_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "quotes.db"
    _create_quotes_db(db_path)

    inst_res = ensure_benchmark_index_instruments(db_path, exchanges=("BSE",))
    assert inst_res["status"] == "success"
    assert "899050.BJ" in inst_res["inserted"]

    # Re-run is idempotent
    inst_res_2 = ensure_benchmark_index_instruments(db_path, exchanges=("BSE",))
    assert inst_res_2["inserted"] == []
    assert "899050.BJ" in inst_res_2["existing"]

    def fake_fetcher(inst_id: str, symbol: str, start_dt: datetime, end_dt: datetime):
        assert inst_id == "899050.BJ"
        assert symbol == "899050"
        return [
            {
                "time": datetime(2026, 4, 1),
                "open": 1000.0,
                "high": 1020.0,
                "low": 995.0,
                "close": 1010.0,
                "volume": 120000,
                "amount": 5000000.0,
            },
            {
                "time": "2026-04-02",
                "open": 1010.0,
                "high": 1040.0,
                "low": 1005.0,
                "close": 1030.2,
                "volume": 150000,
                "amount": 6000000.0,
            },
        ]

    res1 = sync_benchmark_index_daily_quotes(
        db_path,
        exchanges=("BSE",),
        start_date="2026-04-01",
        end_date="2026-04-30",
        fetcher=fake_fetcher,
    )
    assert res1["total_written"] == 2
    assert res1["per_index"]["899050.BJ"]["earliest_date"] == "2026-04-01"
    assert res1["per_index"]["899050.BJ"]["latest_date"] == "2026-04-02"

    # Re-run upserts with zero duplicates
    res2 = sync_benchmark_index_daily_quotes(
        db_path,
        exchanges=("BSE",),
        start_date="2026-04-01",
        end_date="2026-04-30",
        fetcher=fake_fetcher,
    )
    assert res2["total_written"] == 2

    with sqlite3.connect(db_path) as conn:
        inst_row = conn.execute(
            "SELECT type, exchange, is_active, status FROM instruments WHERE instrument_id='899050.BJ'"
        ).fetchone()
        assert inst_row == ("index", "BSE", 1, "active")

        quotes = conn.execute(
            "SELECT time, close, pre_close, change, pct_change FROM daily_quotes "
            "WHERE instrument_id='899050.BJ' ORDER BY time"
        ).fetchall()
        assert len(quotes) == 2
        assert quotes[0][0] == "2026-04-01 00:00:00.000000"
        assert quotes[0][2] is None
        assert quotes[1][0] == "2026-04-02 00:00:00.000000"
        assert quotes[1][2] == pytest.approx(1010.0)
        assert quotes[1][3] == pytest.approx(20.2)
        assert quotes[1][4] == pytest.approx(2.0)


def test_sync_bse_benchmark_dataframe_like_fetcher(tmp_path: Path) -> None:
    db_path = tmp_path / "quotes_df.db"
    _create_quotes_db(db_path)

    class _FakeDataFrame:
        empty = False

        def to_dict(self, orient: str = "records"):
            assert orient == "records"
            return [
                {
                    "日期": "2026-04-03",
                    "开盘": 1030.0,
                    "最高": 1050.0,
                    "最低": 1020.0,
                    "收盘": 1045.0,
                    "成交量": 99999,
                    "成交额": 4200000.0,
                }
            ]

    res = sync_benchmark_index_daily_quotes(
        db_path,
        exchanges=("BSE",),
        start_date="2026-04-01",
        end_date="2026-04-30",
        fetcher=lambda *args: _FakeDataFrame(),
    )
    assert res["total_written"] == 1
    assert res["per_index"]["899050.BJ"]["latest_date"] == "2026-04-03"


def test_sync_bse_benchmark_dataframe_with_datetime_index_only(tmp_path: Path) -> None:
    """AkShareSource returns DataFrames indexed by trade date with no date column."""
    db_path = tmp_path / "quotes_df_idx.db"
    _create_quotes_db(db_path)

    class _FakeIndex:
        name = "trade_dt"

    class _FakeResetFrame:
        empty = False
        columns = ("trade_dt", "open", "high", "low", "close", "volume", "amount")

        def to_dict(self, orient: str = "records"):
            assert orient == "records"
            return [
                {
                    "trade_dt": datetime(2026, 4, 7),
                    "open": 1050.0,
                    "high": 1070.0,
                    "low": 1040.0,
                    "close": 1065.0,
                    "volume": 88000,
                    "amount": 3500000.0,
                },
                {
                    "trade_dt": datetime(2026, 4, 8),
                    "open": 1065.0,
                    "high": 1080.0,
                    "low": 1055.0,
                    "close": 1075.65,
                    "volume": 92000,
                    "amount": 3900000.0,
                },
            ]

    class _FakeIndexedDataFrame:
        empty = False
        columns = ("open", "high", "low", "close", "volume", "amount")
        index = _FakeIndex()

        def reset_index(self):
            return _FakeResetFrame()

        def to_dict(self, orient: str = "records"):
            raise AssertionError("must reset_index() before to_dict() when date is on index")

    res = sync_benchmark_index_daily_quotes(
        db_path,
        exchanges=("BSE",),
        start_date="2026-04-01",
        end_date="2026-04-30",
        fetcher=lambda *args: _FakeIndexedDataFrame(),
    )
    assert res["total_written"] == 2
    assert res["per_index"]["899050.BJ"]["earliest_date"] == "2026-04-07"
    assert res["per_index"]["899050.BJ"]["latest_date"] == "2026-04-08"

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute(
            "SELECT time, close, pre_close, pct_change FROM daily_quotes "
            "WHERE instrument_id='899050.BJ' ORDER BY time"
        ).fetchall()
    assert len(rows) == 2
    assert rows[0][0] == "2026-04-07 00:00:00.000000"
    assert rows[1][0] == "2026-04-08 00:00:00.000000"
    assert rows[1][2] == pytest.approx(1065.0)
    assert rows[1][3] == pytest.approx(1.0)

