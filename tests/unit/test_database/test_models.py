"""Unit tests for SQLAlchemy ORM and Pydantic API database models."""

from datetime import datetime

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from database.models import (
    AdjustmentFactor,
    AdjustmentFactorDB,
    Base,
    DailyQuote,
    DailyQuoteDB,
    DataUpdateDB,
    DataUpdateInfo,
    Instrument,
    InstrumentDB,
    TradingCalendar,
    TradingCalendarDB,
)


def _make_instrument(**overrides):
    data = {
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
    }
    data.update(overrides)
    return InstrumentDB(**data)


def _make_quote(**overrides):
    data = {
        "instrument_id": "000001.SZ",
        "time": datetime(2024, 1, 2),
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.8,
        "pre_close": 10.0,
        "change": 0.8,
        "pct_change": 8.0,
        "volume": 1000000,
        "amount": 10800000.0,
        "tradestatus": 1,
        "factor": 1.0,
    }
    data.update(overrides)
    return DailyQuoteDB(**data)


@pytest.mark.unit
class TestDatabaseModels:
    """Test cases for SQLAlchemy ORM models and Pydantic API schemas."""

    @pytest.fixture
    def in_memory_db(self):
        """Create in-memory SQLite database with foreign keys enabled."""
        engine = create_engine("sqlite:///:memory:")

        def _enable_fk(dbapi_connection, _connection_record):
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

        event.listen(engine, "connect", _enable_fk)
        Base.metadata.create_all(engine)
        SessionLocal = sessionmaker(bind=engine)
        session = SessionLocal()
        try:
            yield session
        finally:
            session.close()
            engine.dispose()

    def test_instrument_model_creation(self, in_memory_db):
        """Test InstrumentDB creation and default lifecycle flags."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        retrieved = (
            in_memory_db.query(InstrumentDB)
            .filter_by(instrument_id="000001.SZ")
            .first()
        )
        assert retrieved is not None
        assert retrieved.symbol == "000001"
        assert retrieved.name == "平安银行"
        assert retrieved.exchange == "SZSE"
        assert retrieved.type == "stock"
        assert retrieved.currency == "CNY"
        assert retrieved.status == "active"
        assert retrieved.is_active is True
        assert retrieved.trading_status == 1

    def test_instrument_model_validation(self, in_memory_db):
        """Test InstrumentDB rejects rows missing required NOT NULL columns."""
        in_memory_db.add(InstrumentDB())
        with pytest.raises(IntegrityError):
            in_memory_db.commit()

    def test_instrument_model_unique_id(self, in_memory_db):
        """Test InstrumentDB primary key uniqueness on instrument_id."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        in_memory_db.add(_make_instrument(name="平安银行2"))
        with pytest.raises(IntegrityError):
            in_memory_db.commit()

    def test_daily_quote_model_creation(self, in_memory_db):
        """Test DailyQuoteDB creation and FK association."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        in_memory_db.add(_make_quote())
        in_memory_db.commit()

        retrieved = (
            in_memory_db.query(DailyQuoteDB)
            .filter_by(instrument_id="000001.SZ", time=datetime(2024, 1, 2))
            .first()
        )
        assert retrieved is not None
        assert retrieved.open == 10.0
        assert retrieved.high == 11.0
        assert retrieved.low == 9.5
        assert retrieved.close == 10.8
        assert retrieved.volume == 1000000
        assert retrieved.factor == 1.0
        assert retrieved.row_version == 1

    def test_daily_quote_model_unique_constraint(self, in_memory_db):
        """Test DailyQuoteDB composite primary key (time, instrument_id)."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        in_memory_db.add(_make_quote())
        in_memory_db.commit()

        in_memory_db.add(_make_quote(close=10.9, volume=1100000))
        with pytest.raises(IntegrityError):
            in_memory_db.commit()

    def test_trading_calendar_model_creation(self, in_memory_db):
        """Test TradingCalendarDB creation and session metadata."""
        trading_day = TradingCalendarDB(
            exchange="SSE",
            date=datetime(2024, 1, 2),
            is_trading_day=True,
            session_type="full_day",
            source="exchange_official",
        )
        in_memory_db.add(trading_day)
        in_memory_db.commit()

        retrieved = (
            in_memory_db.query(TradingCalendarDB)
            .filter_by(exchange="SSE", date=datetime(2024, 1, 2))
            .first()
        )
        assert retrieved is not None
        assert retrieved.is_trading_day is True
        assert retrieved.session_type == "full_day"
        assert retrieved.source == "exchange_official"

    def test_trading_calendar_model_unique_constraint(self, in_memory_db):
        """Test TradingCalendarDB unique constraint on (exchange, date)."""
        in_memory_db.add(
            TradingCalendarDB(
                exchange="SSE",
                date=datetime(2024, 1, 2),
                is_trading_day=True,
            )
        )
        in_memory_db.commit()

        in_memory_db.add(
            TradingCalendarDB(
                exchange="SSE",
                date=datetime(2024, 1, 2),
                is_trading_day=False,
            )
        )
        with pytest.raises(IntegrityError):
            in_memory_db.commit()

    def test_data_update_db_model_creation(self, in_memory_db):
        """Test DataUpdateDB creation and default timestamps."""
        update_info = DataUpdateDB(
            batch_id="batch-20240101",
            update_type="incremental",
            target="quotes",
            exchange="SZSE",
            start_date=datetime(2024, 1, 1),
            end_date=datetime(2024, 1, 10),
            total_instruments=100,
            processed_instruments=100,
            new_records=1000,
            updated_records=5,
            error_records=0,
            status="completed",
            progress=100.0,
            source="baostock",
        )
        in_memory_db.add(update_info)
        in_memory_db.commit()

        retrieved = (
            in_memory_db.query(DataUpdateDB)
            .filter_by(batch_id="batch-20240101")
            .first()
        )
        assert retrieved is not None
        assert retrieved.source == "baostock"
        assert retrieved.exchange == "SZSE"
        assert retrieved.update_type == "incremental"
        assert retrieved.new_records == 1000
        assert retrieved.status == "completed"
        assert retrieved.updated_at is not None
        assert isinstance(retrieved.updated_at, datetime)

    def test_adjustment_factor_unique_constraint(self, in_memory_db):
        """Test AdjustmentFactorDB enforces unique (instrument_id, ex_date)."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        in_memory_db.add(
            AdjustmentFactorDB(
                instrument_id="000001.SZ",
                ex_date=datetime(2024, 6, 14),
                factor=1.05,
                cumulative_factor=1.05,
                dividend=0.5,
                event_type="dividend",
                source="cninfo",
            )
        )
        in_memory_db.commit()

        in_memory_db.add(
            AdjustmentFactorDB(
                instrument_id="000001.SZ",
                ex_date=datetime(2024, 6, 14),
                factor=1.06,
                cumulative_factor=1.06,
                source="cninfo",
            )
        )
        with pytest.raises(IntegrityError):
            in_memory_db.commit()

    def test_instrument_relationships(self, in_memory_db):
        """Test InstrumentDB.market_data relationship returns child quotes."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()

        for day in (2, 3, 4):
            in_memory_db.add(
                _make_quote(
                    time=datetime(2024, 1, day),
                    open=10.0 + day * 0.1,
                    high=11.0 + day * 0.1,
                    low=9.5 + day * 0.1,
                    close=10.8 + day * 0.1,
                )
            )
        in_memory_db.commit()

        retrieved = (
            in_memory_db.query(InstrumentDB)
            .filter_by(instrument_id="000001.SZ")
            .first()
        )
        assert len(retrieved.market_data) == 3

    def test_pydantic_api_models_from_orm(self, in_memory_db):
        """Test Pydantic v2 API models serialize directly from ORM instances."""
        inst_orm = _make_instrument()
        quote_orm = _make_quote()
        cal_orm = TradingCalendarDB(
            exchange="SZSE",
            date=datetime(2024, 1, 2),
            is_trading_day=True,
            source="baostock",
        )
        upd_orm = DataUpdateDB(
            batch_id="b-1",
            update_type="full",
            target="quotes",
            exchange="SZSE",
            start_date=datetime(2024, 1, 1),
            end_date=datetime(2024, 1, 2),
            total_instruments=1,
            processed_instruments=1,
            new_records=1,
            updated_records=0,
            error_records=0,
            status="completed",
            progress=100.0,
        )
        factor_orm = AdjustmentFactorDB(
            instrument_id="000001.SZ",
            ex_date=datetime(2024, 6, 14),
            factor=1.05,
            cumulative_factor=1.05,
            source="cninfo",
        )
        in_memory_db.add(inst_orm)
        in_memory_db.commit()
        in_memory_db.add_all([quote_orm, cal_orm, upd_orm, factor_orm])
        in_memory_db.commit()

        inst_api = Instrument.model_validate(inst_orm)
        quote_api = DailyQuote.model_validate(quote_orm)
        cal_api = TradingCalendar.model_validate(cal_orm)
        factor_api = AdjustmentFactor.model_validate(factor_orm)
        upd_api = DataUpdateInfo.model_validate(upd_orm, from_attributes=True)

        assert inst_api.instrument_id == "000001.SZ"
        assert inst_api.listed_date == datetime(1991, 4, 3)
        assert quote_api.instrument_id == "000001.SZ"
        assert quote_api.close == 10.8
        assert cal_api.is_trading_day is True
        assert factor_api.cumulative_factor == 1.05
        assert upd_api.batch_id == "b-1"

    def test_pydantic_instrument_validation_rejects_missing_required(self):
        """Test Pydantic Instrument enforces required schema fields."""
        with pytest.raises(ValidationError):
            Instrument(name="平安银行")

    def test_model_default_values(self, in_memory_db):
        """Test ORM default timestamps and version fields."""
        in_memory_db.add(_make_instrument())
        in_memory_db.commit()
        inst = in_memory_db.query(InstrumentDB).filter_by(instrument_id="000001.SZ").one()
        assert inst.created_at is not None
        assert isinstance(inst.created_at, datetime)
        assert inst.data_version == 1

    def test_model_foreign_key_blocks_orphan_delete(self, in_memory_db):
        """Test deleting an instrument with child quotes is blocked by ORM PK rule."""
        inst = _make_instrument()
        in_memory_db.add(inst)
        in_memory_db.commit()
        in_memory_db.add(_make_quote())
        in_memory_db.commit()

        in_memory_db.delete(inst)
        with pytest.raises((AssertionError, IntegrityError)):
            in_memory_db.commit()
