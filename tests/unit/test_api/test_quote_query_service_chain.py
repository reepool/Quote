"""HTTP quote query paths exercised through the real maintenance service."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pandas as pd
import pytest
from fastapi import FastAPI

from api import routes
from data_manager import DataManager
from utils.date_utils import get_shanghai_time


def _quote_frame(today: datetime) -> pd.DataFrame:
    rows = []
    for offset, close in ((-1, 1448.0), (0, 1453.0)):
        trade_time = today + timedelta(days=offset)
        rows.append(
            {
                "time": trade_time,
                "instrument_id": "600519.SH",
                "symbol": "600519",
                "open": close - 2,
                "high": close + 2,
                "low": close - 3,
                "close": close,
                "volume": 1000,
                "amount": close * 1000,
                "turnover": 1.0,
                "pre_close": close - 1,
                "change": 1.0,
                "pct_change": 0.07,
                "tradestatus": 1,
                "factor": 1.0,
                "adjustment_type": "none",
                "is_complete": True,
                "quality_score": 1.0,
                "source": "unit",
                "batch_id": "query-chain",
            }
        )
    return pd.DataFrame(rows)


@pytest.fixture
def quote_query_app(monkeypatch):
    today = get_shanghai_time().replace(tzinfo=None, hour=0, minute=0, second=0, microsecond=0)
    stored = _quote_frame(today)

    async def read_quotes(*, instrument_id=None, symbol=None, start_date=None, end_date=None, **_kwargs):
        frame = stored
        if instrument_id:
            frame = frame[frame["instrument_id"] == instrument_id]
        if symbol:
            frame = frame[frame["symbol"] == symbol]
        if start_date is not None:
            frame = frame[frame["time"].dt.date >= pd.Timestamp(start_date).date()]
        if end_date is not None:
            frame = frame[frame["time"].dt.date <= pd.Timestamp(end_date).date()]
        return frame.copy()

    db_ops = SimpleNamespace(
        get_daily_quotes=AsyncMock(side_effect=read_quotes),
        get_instrument_by_id=AsyncMock(
            return_value={
                "instrument_id": "600519.SH",
                "symbol": "600519",
                "name": "Fixture",
                "exchange": "SSE",
                "currency": "CNY",
                "type": "stock",
            }
        ),
    )
    manager = DataManager.__new__(DataManager)
    manager.db_ops = db_ops
    manager.data_config = {}
    manager.config = None
    manager.progress = None
    manager.source_factory = None
    manager.download_chunk_days = 0
    monkeypatch.setattr(routes, "data_manager", manager)

    app = FastAPI()
    app.include_router(routes.router, prefix="/api/v1")
    return app, db_ops, today


async def _get(app, path, **params):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.get("/api/v1" + path, params=params)


@pytest.mark.asyncio
async def test_daily_and_latest_queries_use_real_maintenance_service(quote_query_app):
    app, db_ops, today = quote_query_app

    daily = await _get(
        app,
        "/quotes/daily",
        instrument_id="600519.SH",
        start_date=today.date().isoformat(),
        end_date=today.date().isoformat(),
        adjust="none",
    )
    assert daily.status_code == 200, daily.text
    daily_payload = daily.json()
    assert [row["close"] for row in daily_payload["data"]] == [1453.0]
    assert daily_payload["data"][0]["instrument_id"] == "600519.SH"

    latest = await _get(app, "/quotes/latest", instrument_ids="600519.SH")
    assert latest.status_code == 200, latest.text
    latest_payload = latest.json()
    assert len(latest_payload) == 1
    assert latest_payload[0]["close"] == 1453.0
    assert latest_payload[0]["instrument_id"] == "600519.SH"

    assert db_ops.get_daily_quotes.await_count == 2
    assert db_ops.get_daily_quotes.await_args_list[0].kwargs["start_date"].date() == today.date()
    assert db_ops.get_daily_quotes.await_args_list[0].kwargs["end_date"].date() == today.date()
