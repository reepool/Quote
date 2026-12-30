"""Unit tests for DatabaseOperations."""

from datetime import date, datetime

import pandas as pd
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from database.connection import DatabaseManager
from database.models import DailyQuoteDB, DataChangeLogDB, InstrumentDB
from database.operations import DatabaseOperations


def _sample_instruments():
    return [
        {
            "instrument_id": "000001.SZ",
            "symbol": "000001",
            "name": "平安银行",
            "exchange": "SZSE",
            "type": "stock",
            "currency": "CNY",
            "listed_date": datetime(1991, 4, 3),
            "industry": "银行",
            "market": "主板",
            "status": "active",
            "is_active": True,
            "trading_status": 1,
            "source": "unit",
        },
        {
            "instrument_id": "000002.SZ",
            "symbol": "000002",
            "name": "万科A",
            "exchange": "SZSE",
            "type": "stock",
            "currency": "CNY",
            "listed_date": datetime(1991, 1, 29),
            "industry": "房地产",
            "market": "主板",
            "status": "active",
            "is_active": True,
            "trading_status": 1,
            "source": "unit",
        },
        {
            "instrument_id": "600000.SH",
            "symbol": "600000",
            "name": "浦发银行",
            "exchange": "SSE",
            "type": "stock",
            "currency": "CNY",
            "listed_date": datetime(1999, 11, 10),
            "industry": "银行",
            "market": "主板",
            "status": "active",
            "is_active": True,
            "trading_status": 1,
            "source": "unit",
        },
    ]


def _sample_quotes():
    return [
        {
            "time": datetime(2024, 1, 2),
            "instrument_id": "000001.SZ",
            "open": 10.0,
            "high": 10.5,
            "low": 9.8,
            "close": 10.2,
            "volume": 1000000,
            "amount": 10200000.0,
            "pre_close": 10.0,
            "change": 0.2,
            "pct_change": 2.0,
            "tradestatus": 1,
            "factor": 1.0,
            "source": "unit",
        },
        {
            "time": datetime(2024, 1, 3),
            "instrument_id": "000001.SZ",
            "open": 10.2,
            "high": 10.8,
            "low": 10.1,
            "close": 10.6,
            "volume": 1200000,
            "amount": 12720000.0,
            "pre_close": 10.2,
            "change": 0.4,
            "pct_change": 3.92,
            "tradestatus": 1,
            "factor": 1.0,
            "source": "unit",
        },
        {
            "time": datetime(2024, 1, 2),
            "instrument_id": "000002.SZ",
            "open": 8.0,
            "high": 8.2,
            "low": 7.9,
            "close": 8.1,
            "volume": 800000,
            "amount": 6480000.0,
            "pre_close": 8.0,
            "change": 0.1,
            "pct_change": 1.25,
            "tradestatus": 0,
            "factor": 1.0,
            "source": "unit",
        },
    ]


@pytest.mark.unit
class TestDatabaseOperations:
    """Test cases for current DatabaseOperations API using an isolated SQLite DB."""

    @pytest.fixture(scope="class")
    def db_manager_fixture(self, tmp_path_factory):
        """Initialize one isolated DatabaseManager under QuoteBak tmp_path for the class."""
        db_dir = tmp_path_factory.mktemp("db_ops_unit")
        manager = DatabaseManager(str(db_dir / "ops_unit.db"))
        manager.initialize()
        manager.create_tables()
        yield manager
        manager.close()

    @pytest_asyncio.fixture
    async def db_operations(self, db_manager_fixture):
        """Return a clean DatabaseOperations handle with isolated table state per test."""
        with db_manager_fixture.get_session() as session:
            session.query(DataChangeLogDB).delete()
            session.query(DailyQuoteDB).delete()
            session.query(InstrumentDB).delete()
            session.commit()

        ops = DatabaseOperations(auto_initialize=False)
        ops.db = db_manager_fixture
        ops.engine = db_manager_fixture.sync_engine
        ops.async_engine = db_manager_fixture.async_engine
        ops.SessionLocal = db_manager_fixture.SessionLocal
        ops.AsyncSessionLocal = db_manager_fixture.TaskAsyncSessionLocal
        return ops

    @pytest.mark.asyncio
    async def test_initialize_bindings(self, db_operations):
        """Test DatabaseOperations exposes active engine and session bindings."""
        assert db_operations.db is not None
        assert db_operations.engine is not None
        assert db_operations.async_engine is not None
        assert db_operations.SessionLocal is not None
        assert db_operations.AsyncSessionLocal is not None

    @pytest.mark.asyncio
    async def test_save_and_get_instruments(self, db_operations):
        """Test inserting instruments and querying by exchange and id."""
        saved = await db_operations.save_instrument_list(_sample_instruments())
        assert saved is True

        all_active = await db_operations.get_active_instruments()
        assert len(all_active) == 3

        szse_only = await db_operations.get_active_instruments(exchange="SZSE")
        assert len(szse_only) == 2
        assert {item["instrument_id"] for item in szse_only} == {
            "000001.SZ",
            "000002.SZ",
        }

    @pytest.mark.asyncio
    async def test_save_duplicate_instruments_is_idempotent(self, db_operations):
        """Test saving duplicate instrument batches preserves unique rows."""
        await db_operations.save_instrument_list(_sample_instruments())
        updated = _sample_instruments()
        updated[0]["name"] = "平安银行(新)"

        saved = await db_operations.save_instruments_batch(updated)
        assert saved is True

        instruments = await db_operations.get_active_instruments()
        assert len(instruments) == 3
        refreshed = await db_operations.get_instrument_by_id("000001.SZ")
        assert refreshed is not None
        assert refreshed["name"] == "平安银行(新)"

    @pytest.mark.asyncio
    async def test_get_instrument_by_id_and_symbol(self, db_operations):
        """Test instrument lookups by instrument_id and bare symbol."""
        await db_operations.save_instrument_list(_sample_instruments())

        by_id = await db_operations.get_instrument_by_id("000001.SZ")
        assert by_id is not None
        assert by_id["name"] == "平安银行"

        by_symbol = await db_operations.get_instrument_by_symbol("600000")
        assert by_symbol is not None
        assert by_symbol["instrument_id"] == "600000.SH"

    @pytest.mark.asyncio
    async def test_get_nonexistent_instrument_returns_none(self, db_operations):
        """Test querying a missing instrument returns None."""
        assert await db_operations.get_instrument_by_id("NONEXISTENT.SZ") is None

    @pytest.mark.asyncio
    async def test_save_and_query_daily_quotes(self, db_operations):
        """Test inserting daily quotes and reading ranges, single rows, and latest date."""
        await db_operations.save_instrument_list(_sample_instruments())
        saved = await db_operations.save_daily_quotes(_sample_quotes())
        assert saved is True

        df = await db_operations.get_daily_quotes(
            instrument_id="000001.SZ",
            start_date=datetime(2024, 1, 1),
            end_date=datetime(2024, 1, 10),
        )
        assert isinstance(df, pd.DataFrame)
        assert len(df) == 2
        assert {"open", "high", "low", "close"}.issubset(df.columns)

        single = await db_operations.get_daily_quote("000001.SZ", date(2024, 1, 2))
        assert single is not None
        assert single["close"] == 10.2

        latest = await db_operations.get_latest_quote_date("000001.SZ")
        assert latest is not None
        assert latest.date() == date(2024, 1, 3)

        count = await db_operations.count_quotes_by_instrument("000001.SZ")
        assert count == 2

    @pytest.mark.asyncio
    async def test_get_daily_quotes_empty_and_tradestatus_filter(self, db_operations):
        """Test empty result handling and suspension tradestatus filtering."""
        await db_operations.save_instrument_list(_sample_instruments())
        await db_operations.save_daily_quotes(_sample_quotes())

        empty = await db_operations.get_daily_quotes(
            instrument_id="NONEXISTENT.SZ",
            start_date=datetime(2024, 1, 1),
            end_date=datetime(2024, 1, 10),
        )
        assert isinstance(empty, pd.DataFrame)
        assert len(empty) == 0

        suspended = await db_operations.get_daily_quotes(
            instrument_id="000002.SZ",
            tradestatus=0,
        )
        assert len(suspended) == 1
        assert suspended.iloc[0]["close"] == 8.1

    @pytest.mark.asyncio
    async def test_get_existing_data_dates(self, db_operations):
        """Test existing quote dates are returned accurately for incremental sync."""
        await db_operations.save_instrument_list(_sample_instruments())
        await db_operations.save_daily_quotes(_sample_quotes())

        existing = await db_operations.get_existing_data_dates(
            "000001.SZ", date(2024, 1, 1), date(2024, 1, 5)
        )
        assert sorted(existing) == [date(2024, 1, 2), date(2024, 1, 3)]

    @pytest.mark.asyncio
    async def test_lifecycle_transitions_suspended_active_delisted(self, db_operations):
        """Test official lifecycle transitions keep status/is_active/trading_status consistent."""
        await db_operations.save_instrument_list(_sample_instruments())

        assert await db_operations.mark_instrument_suspended(
            "000002.SZ", source="szse_official"
        ) is True
        suspended = await db_operations.get_instrument_by_id("000002.SZ")
        assert suspended["status"] == "suspended"
        assert suspended["is_active"] is True
        assert suspended["trading_status"] == 0

        tradable = await db_operations.get_active_instruments(tradable_only=True)
        assert "000002.SZ" not in {item["instrument_id"] for item in tradable}

        assert await db_operations.mark_instrument_active(
            "000002.SZ", source="szse_official"
        ) is True
        reactivated = await db_operations.get_instrument_by_id("000002.SZ")
        assert reactivated["status"] == "active"
        assert reactivated["trading_status"] == 1

        assert await db_operations.mark_instrument_delisted(
            "000002.SZ",
            delisted_date=date(2024, 6, 1),
            source="szse_official",
        ) is True
        delisted = await db_operations.get_instrument_by_id("000002.SZ")
        assert delisted["status"] == "delisted"
        assert delisted["is_active"] is False
        assert delisted["trading_status"] == 0

    @pytest.mark.asyncio
    async def test_get_daily_coverage_respects_listing_and_delisting_dates(
        self, db_operations
    ):
        """Test PIT daily coverage excludes pre-listed and post-delisted stocks."""
        instruments = _sample_instruments()
        instruments.append(
            {
                "instrument_id": "000003.SZ",
                "symbol": "000003",
                "name": "已退市测试",
                "exchange": "SZSE",
                "type": "stock",
                "currency": "CNY",
                "listed_date": datetime(2000, 1, 1),
                "delisted_date": datetime(2023, 12, 29),
                "status": "delisted",
                "is_active": False,
                "trading_status": 0,
                "source": "unit",
            }
        )
        await db_operations.save_instrument_list(instruments)
        await db_operations.save_daily_quotes(_sample_quotes())

        coverage = await db_operations.get_daily_coverage(
            date(2024, 1, 2), exchange="SZSE", instrument_type="stock"
        )
        assert coverage["listed_count"] == 2
        assert coverage["quoted_count"] == 2
        assert coverage["coverage_ratio"] == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_backup_database_creates_file(self, db_operations, tmp_path):
        """Test backup_database writes a non-empty SQLite backup under tmp_path."""
        backup_path = tmp_path / "backup.db"
        assert await db_operations.backup_database(str(backup_path)) is True
        assert backup_path.exists()
        assert backup_path.stat().st_size > 0

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_uses_prior_trading_close(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'factor_evidence.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2024-06-13', '000001.SZ', 10.80, 10.88, 1),
                        ('2024-06-14', '000001.SZ', 10.80, 10.80, 0),
                        ('2024-06-17', '000001.SZ', 10.18, 10.08, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates([
                ("000001.SZ", date(2024, 6, 14)),
            ])
        finally:
            await engine.dispose()

        assert evidence == [{
            "instrument_id": "000001.SZ",
            "source_date": "2024-06-14",
            "effective_date": "2024-06-17",
            "pre_close": 10.80,
            "close": 10.18,
        }]

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_uses_first_resumed_session(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'suspended_factor_evidence.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2014-06-10', '002076.SZ', 10.07, 10.07, 1),
                        ('2014-06-13', '002076.SZ', 10.02, 10.02, 0),
                        ('2014-09-10', '002076.SZ', 10.02, 10.02, 0),
                        ('2014-09-11', '002076.SZ', 11.02, 10.02, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates(
                [("002076.SZ", date(2014, 6, 13))],
                effective_end_date=date(2014, 12, 31),
            )
        finally:
            await engine.dispose()

        assert evidence == [{
            "instrument_id": "002076.SZ",
            "source_date": "2014-06-13",
            "effective_date": "2014-09-11",
            "pre_close": 10.07,
            "close": 11.02,
        }]

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_does_not_cross_rebuild_end_date(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'bounded_factor_evidence.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2014-06-10', '002076.SZ', 10.07, 10.07, 1),
                        ('2014-06-13', '002076.SZ', 10.02, 10.02, 0),
                        ('2014-09-11', '002076.SZ', 11.02, 10.02, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates(
                [("002076.SZ", date(2014, 6, 13))],
                effective_end_date=date(2014, 8, 31),
            )
        finally:
            await engine.dispose()

        assert evidence == [{
            "instrument_id": "002076.SZ",
            "source_date": "2014-06-13",
            "effective_date": None,
            "pre_close": None,
            "close": None,
        }]

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_does_not_treat_quote_gap_as_suspension(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'quote_gap_factor_evidence.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2010-01-04', '000001.SZ', 10.00, 9.90, 1),
                        ('2020-01-02', '000001.SZ', 12.00, 11.90, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates(
                [("000001.SZ", date(2010, 2, 1))],
                effective_end_date=date(2020, 12, 31),
            )
        finally:
            await engine.dispose()

        assert evidence[0]["effective_date"] is None

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_opt_in_aligns_long_gap_to_next_trade(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'long_gap_alignment.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2016-03-17', '600145.SH', 6.40, 6.30, 1),
                        ('2016-03-18', '600145.SH', 0.00, 0.00, 0),
                        ('2020-06-30', '600145.SH', 5.10, 5.00, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates(
                [("600145.SH", date(2016, 3, 18))],
                effective_end_date=date(2020, 12, 31),
                effective_end_dates_by_instrument={
                    "600145.SH": date(2020, 12, 31),
                },
                align_to_next_observed_trade=True,
            )
        finally:
            await engine.dispose()

        assert evidence == [{
            "instrument_id": "600145.SH",
            "source_date": "2016-03-18",
            "effective_date": "2020-06-30",
            "pre_close": 6.40,
            "close": 5.10,
        }]

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_next_trade_respects_lifecycle_bound(
        self,
        tmp_path,
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'lifecycle_bound.db'}"
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("""
                    CREATE TABLE daily_quotes (
                        time DATETIME NOT NULL,
                        instrument_id VARCHAR(32) NOT NULL,
                        close FLOAT NOT NULL,
                        pre_close FLOAT,
                        tradestatus INTEGER NOT NULL
                    )
                """))
                await connection.execute(text("""
                    INSERT INTO daily_quotes
                        (time, instrument_id, close, pre_close, tradestatus)
                    VALUES
                        ('2006-12-18', '000549.SZ', 5.00, 4.90, 1),
                        ('2010-01-04', '000549.SZ', 8.00, 7.90, 1)
                """))

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            operations = DatabaseOperations(auto_initialize=False)
            operations.get_async_session = sessions
            evidence = await operations.get_quote_evidence_for_event_dates(
                [("000549.SZ", date(2007, 4, 23))],
                effective_end_date=date(2010, 12, 31),
                effective_end_dates_by_instrument={
                    "000549.SZ": date(2007, 4, 27),
                },
                align_to_next_observed_trade=True,
            )
        finally:
            await engine.dispose()

        assert evidence == [{
            "instrument_id": "000549.SZ",
            "source_date": "2007-04-23",
            "effective_date": None,
            "pre_close": None,
            "close": None,
        }]

    @pytest.mark.asyncio
    async def test_factor_quote_evidence_next_trade_requires_finite_bound(
        self,
    ):
        operations = DatabaseOperations(auto_initialize=False)

        with pytest.raises(
            ValueError,
            match="effective_end_date is required",
        ):
            await operations.get_quote_evidence_for_event_dates(
                [("600145.SH", date(2016, 3, 18))],
                align_to_next_observed_trade=True,
            )
