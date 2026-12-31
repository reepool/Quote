"""Contract tests for the current versioned API routes."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api.app import app


def _instrument(symbol="000001", exchange="SZSE", name="平安银行"):
    now = datetime(2024, 1, 1, tzinfo=timezone.utc)
    suffix = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ", "HKEX": "HK"}[exchange]
    return {
        "instrument_id": f"{symbol}.{suffix}", "symbol": symbol,
        "name": name, "exchange": exchange, "type": "stock", "currency": "CNY",
        "market": exchange, "industry": "银行", "created_at": now, "updated_at": now,
    }


@pytest.mark.unit
class TestAPIRoutes:
    @pytest.fixture
    def client(self):
        return TestClient(app)

    @pytest.fixture
    def instrument_store(self):
        store = SimpleNamespace(
            get_instruments_with_filters=AsyncMock(),
            get_instrument_by_symbol=AsyncMock(),
            get_instrument_by_id=AsyncMock(),
        )
        return SimpleNamespace(db_ops=store), store

    def test_root_and_health_endpoints(self, client):
        assert client.get("/").status_code == 200
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "healthy"
        assert "timestamp" in health.json()
        assert "version" in health.json()
        assert "Quote System" in client.get("/").json()["message"]

    def test_get_instruments_success(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instruments_with_filters.return_value = [_instrument(), _instrument("000002", name="万科A")]
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments")
        assert response.status_code == 200
        assert len(response.json()) == 2
        assert response.json()[0]["symbol"] == "000001"

    def test_get_instruments_with_market_filter(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instruments_with_filters.return_value = [_instrument()]
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments?market=SZSE")
        assert response.status_code == 200
        store.get_instruments_with_filters.assert_awaited_once()
        assert store.get_instruments_with_filters.await_args.kwargs["market"] == "SZSE"
        assert response.json()[0]["market"] == "SZSE"

    def test_get_instruments_empty_result(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instruments_with_filters.return_value = []
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments")
        assert response.status_code == 200
        assert response.json() == []

    def test_get_instrument_by_symbol_success(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instrument_by_symbol.return_value = _instrument()
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments/symbol/000001")
        assert response.status_code == 200
        assert response.json()["symbol"] == "000001"

    def test_get_instrument_by_symbol_not_found(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instrument_by_symbol.return_value = None
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments/symbol/NONEXISTENT")
        assert response.status_code == 404
        assert "detail" in response.json()

    def test_get_instruments_exception_is_server_error(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instruments_with_filters.side_effect = RuntimeError("database error")
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments")
        assert response.status_code == 500
        assert "detail" in response.json()

    def test_system_status_success(self, client):
        manager = SimpleNamespace(get_system_status=AsyncMock(return_value={
            "data_manager": {"total_instruments": 5000, "total_quotes": 1000000},
            "database": {"status": "healthy"}, "data_sources": {"akshare": True},
            "timestamp": datetime(2024, 1, 1, tzinfo=timezone.utc),
        }))
        with patch("api.routers.system.get_data_manager", return_value=manager):
            response = client.get("/api/v1/system/status")
        assert response.status_code == 200
        assert response.json()["database"]["status"] == "healthy"
        assert response.json()["data_manager"]["total_instruments"] == 5000

    def test_system_status_exception_is_server_error(self, client):
        manager = SimpleNamespace(get_system_status=AsyncMock(side_effect=RuntimeError("db")))
        with patch("api.routers.system.get_data_manager", return_value=manager):
            response = client.get("/api/v1/system/status")
        assert response.status_code == 500
        assert "detail" in response.json()

    def test_quote_invalid_date_is_rejected(self, client):
        response = client.get("/api/v1/quotes/daily", params={
            "instrument_id": "000001.SZ", "start_date": "invalid-date", "end_date": "2024-01-02",
        })
        assert response.status_code == 422
        assert "detail" in response.json()

    def test_quote_reversed_date_range_is_rejected(self, client):
        response = client.get("/api/v1/quotes/daily", params={
            "instrument_id": "000001.SZ", "start_date": "2024-01-02", "end_date": "2024-01-01",
        })
        assert response.status_code == 422
        assert "detail" in response.json()

    def test_quote_date_range_too_large_is_rejected(self, client):
        manager = SimpleNamespace(db_ops=SimpleNamespace(get_daily_coverage=AsyncMock()))
        with patch("api.routers.quotes.get_data_manager", return_value=manager):
            response = client.get("/api/v1/quotes/coverage", params={
                "start_date": "2022-01-01", "end_date": "2024-01-01",
            })
        assert response.status_code == 400
        assert "too large" in response.json()["message"].lower()

    def test_instruments_pagination_is_forwarded(self, client, instrument_store):
        manager, store = instrument_store
        store.get_instruments_with_filters.return_value = [_instrument()]
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            response = client.get("/api/v1/instruments?limit=1&offset=2")
        assert response.status_code == 200
        assert store.get_instruments_with_filters.await_args.kwargs["limit"] == 1
        assert store.get_instruments_with_filters.await_args.kwargs["offset"] == 2

    def test_cors_allows_configured_origin_and_rejects_unknown_origin(self, client):
        allowed = client.options("/api/v1/instruments", headers={"Origin": "http://localhost:3000", "Access-Control-Request-Method": "GET"})
        denied = client.options("/api/v1/instruments", headers={"Origin": "https://evil.invalid", "Access-Control-Request-Method": "GET"})
        assert "access-control-allow-origin" in allowed.headers
        assert "access-control-allow-origin" not in denied.headers

    def test_latest_batch_query_requires_instrument_ids(self, client):
        response = client.get("/api/v1/quotes/latest")
        assert response.status_code == 422

    def test_latest_batch_query_accepts_multiple_ids(self, client):
        from tests.unit.test_api.test_quote_query_semantics import _quote_row

        quotes = [
            pd.DataFrame([_quote_row(code, datetime(2026, 4, 24), close)])
            for code, close in (("000001.SZ", 10.5), ("000002.SZ", 12.5))
        ]
        manager = SimpleNamespace(get_quotes=AsyncMock(side_effect=quotes))
        with patch("api.routers.quotes.get_data_manager", return_value=manager):
            response = client.get("/api/v1/quotes/latest?instrument_ids=000001.SZ&instrument_ids=000002.SZ")
        assert response.status_code == 200
        assert [(r["instrument_id"], r["close"]) for r in response.json()] == [
            ("000001.SZ", 10.5), ("000002.SZ", 12.5)
        ]

    def test_versioned_api_docs_and_openapi(self, client):
        assert client.get("/docs").status_code == 200
        spec = client.get("/openapi.json")
        assert spec.status_code == 200
        assert "/api/v1/instruments" in spec.json()["paths"]

    def test_security_headers_present(self, client):
        response = client.get("/health")
        assert response.headers["x-content-type-options"] == "nosniff"

    def test_concurrent_requests_handling(self, client, instrument_store):
        import threading
        manager, store = instrument_store
        store.get_instruments_with_filters.return_value = [_instrument()]
        results = []

        def request():
            results.append(client.get("/api/v1/instruments").status_code)

        threads = [threading.Thread(target=request) for _ in range(5)]
        with patch("api.routers.instruments.get_data_manager", return_value=manager):
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        assert results == [200] * 5
