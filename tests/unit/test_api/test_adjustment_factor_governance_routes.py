import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from fastapi import HTTPException

import api.routes as routes
from api.models import QuoteQueryRequest


def _json(response):
    return json.loads(response.body.decode("utf-8"))


def _quote_manager(factor_bundle):
    instrument = {
        "instrument_id": "000001.SZ",
        "symbol": "000001",
        "name": "Ping An Bank",
        "exchange": "SZSE",
        "type": "stock",
    }
    rows = pd.DataFrame([{
        "time": datetime(2026, 7, 15),
        "instrument_id": "000001.SZ",
        "symbol": "000001",
        "open": 10.0,
        "high": 10.0,
        "low": 10.0,
        "close": 10.0,
        "volume": 100,
        "amount": 1000.0,
        "pre_close": 10.0,
        "source": "unit",
    }])
    return SimpleNamespace(
        db_ops=SimpleNamespace(
            get_instrument_by_id=AsyncMock(return_value=instrument),
            get_instrument_by_symbol=AsyncMock(),
        ),
        get_quotes=AsyncMock(return_value=rows),
        _apply_quote_filters=AsyncMock(side_effect=lambda data, _filters: data),
        _generate_quote_statistics=AsyncMock(return_value={}),
        get_cached_adjustment_factor_bundle=AsyncMock(return_value=factor_bundle),
    )


@pytest.mark.asyncio
async def test_observation_and_canonical_routes_forward_filters(monkeypatch):
    db_ops = SimpleNamespace(
        get_adjustment_factor_observations=AsyncMock(return_value={
            "total": 1,
            "limit": 10,
            "offset": 0,
            "returned": 1,
            "has_more": False,
            "items": [{
                "instrument_id": "000001.SZ",
                "ex_date": datetime(2020, 5, 28),
                "source": "akshare",
            }],
        }),
        get_canonical_adjustment_factor_page=AsyncMock(return_value={
            "total": 0,
            "limit": 10,
            "offset": 0,
            "returned": 0,
            "has_more": False,
            "items": [],
        }),
    )
    monkeypatch.setattr(routes, "data_manager", SimpleNamespace(db_ops=db_ops))

    observations = await routes.get_adjustment_factor_observations(
        instrument_id="000001.SZ",
        source="akshare",
        source_profile="sina_hfq_factor",
        start_date=date(2020, 1, 1),
        end_date=date(2020, 12, 31),
        limit=10,
        offset=0,
    )
    canonical = await routes.get_canonical_adjustment_factors(
        instrument_id="000001.SZ",
        series_version="v1",
        start_date=date(2020, 1, 1),
        end_date=date(2020, 12, 31),
        limit=10,
        offset=0,
    )

    assert observations.dataset == "adjustment_factor_observations"
    assert canonical.dataset == "adjustment_factors_canonical"
    assert db_ops.get_adjustment_factor_observations.await_args.kwargs[
        "source_profile"
    ] == "sina_hfq_factor"
    assert db_ops.get_canonical_adjustment_factor_page.await_args.kwargs["start_date"] == date(2020, 1, 1)
    assert db_ops.get_canonical_adjustment_factor_page.await_args.kwargs["end_date"] == date(2020, 12, 31)


@pytest.mark.asyncio
async def test_factor_quality_route_exposes_deferred_source_selection(monkeypatch):
    db_ops = SimpleNamespace(
        get_adjustment_factor_series_quality=AsyncMock(return_value={
            "status": "benchmarked",
            "promotion_eligible": False,
            "source_selection_status": "deferred",
            "selected_primary_source": None,
            "benchmark": {
                "baseline_source_profile": "cninfo_event_derived_v1",
            },
        })
    )
    monkeypatch.setattr(routes, "data_manager", SimpleNamespace(db_ops=db_ops))

    response = await routes.get_adjustment_factor_quality(
        series_version="benchmark-v1"
    )

    assert response.status == "benchmarked"
    assert response.promotion_eligible is False
    assert response.report["source_selection_status"] == "deferred"
    db_ops.get_adjustment_factor_series_quality.assert_awaited_once_with(
        "benchmark-v1"
    )


@pytest.mark.asyncio
async def test_adjusted_quote_discloses_canonical_factor_metadata(monkeypatch):
    manager = _quote_manager({
        "factors": [],
        "requested_dataset": "canonical",
        "actual_dataset": "canonical",
        "series_version": "v1",
        "fallback_used": False,
        "availability_error": None,
        "instrument_status": {"coverage_status": "complete_no_events"},
    })
    monkeypatch.setattr(routes, "data_manager", manager)

    response = await routes.get_daily_quotes(
        request=QuoteQueryRequest(
            instrument_id="000001.SZ",
            start_date=datetime(2026, 7, 15),
            end_date=datetime(2026, 7, 15),
            return_format="json",
        ),
        adjust="qfq",
        include_delisted=False,
    )
    payload = _json(response)

    assert payload["factor_metadata"] == {
        "requested_dataset": "canonical",
        "actual_dataset": "canonical",
        "series_version": "v1",
        "fallback_used": False,
        "availability_error": None,
        "activation": None,
        "coverage_status": "complete_no_events",
    }


@pytest.mark.asyncio
async def test_adjusted_quote_rejects_unavailable_canonical_without_fallback(monkeypatch):
    manager = _quote_manager({
        "factors": [],
        "requested_dataset": "canonical",
        "actual_dataset": "canonical",
        "series_version": "v1",
        "fallback_used": False,
        "availability_error": "canonical factor series v1 is not promotion eligible",
        "instrument_status": None,
    })
    monkeypatch.setattr(routes, "data_manager", manager)

    with pytest.raises(HTTPException) as exc_info:
        await routes.get_daily_quotes(
            request=QuoteQueryRequest(
                instrument_id="000001.SZ",
                start_date=datetime(2026, 7, 15),
                end_date=datetime(2026, 7, 15),
                return_format="json",
            ),
            adjust="qfq",
            include_delisted=False,
        )

    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_daily_quotes_supports_exclude_reference_price_adjustments(monkeypatch):
    quotes_df = pd.DataFrame([
        {
            "time": datetime(2026, 12, 24),
            "open": 6.51, "high": 6.51, "low": 6.51, "close": 6.51,
            "volume": 1000, "amount": 6510.0, "currency": "CNY",
        },
        {
            "time": datetime(2026, 12, 28),
            "open": 5.72, "high": 5.72, "low": 5.72, "close": 5.72,
            "volume": 1000, "amount": 5720.0, "currency": "CNY",
        },
    ])
    manager = _quote_manager({
        "factors": [
            {
                "instrument_id": "000610.SZ",
                "ex_date": datetime(2021, 5, 31),
                "factor": 1.001325,
                "cumulative_factor": 2.422950,
                "factor_basis": "standard",
            },
            {
                "instrument_id": "000610.SZ",
                "ex_date": datetime(2026, 12, 28),
                "factor": 1.251923076923,
                "cumulative_factor": 3.033346482621,
                "factor_basis": "official_reference_price",
            },
        ],
        "requested_dataset": "canonical",
        "actual_dataset": "canonical",
        "series_version": "a_share_cninfo_primary_v1",
        "fallback_used": False,
        "availability_error": None,
        "instrument_status": {"coverage_status": "complete_with_events"},
    })
    manager.db_ops.get_instrument_by_id = AsyncMock(return_value={
        "instrument_id": "000610.SZ",
        "symbol": "000610",
        "name": "*ST西旅",
        "exchange": "SZSE",
        "type": "stock",
        "currency": "CNY",
    })
    manager.get_quotes = AsyncMock(return_value=quotes_df)
    manager._apply_quote_filters = AsyncMock(side_effect=lambda df, _req: df)
    monkeypatch.setattr(routes, "data_manager", manager)

    default_resp = await routes.get_daily_quotes(
        request=QuoteQueryRequest(
            instrument_id="000610.SZ",
            start_date=datetime(2026, 12, 24),
            end_date=datetime(2026, 12, 28),
            return_format="json",
        ),
        adjust="qfq",
        include_delisted=False,
    )
    default_payload = _json(default_resp)
    assert default_payload["data"][0]["close"] == pytest.approx(5.20, abs=0.01)
    assert default_payload["data"][1]["close"] == pytest.approx(5.72, abs=0.01)
    assert "exclude_reference_price_adjustments" not in default_payload["factor_metadata"]

    bt_resp = await routes.get_daily_quotes(
        request=QuoteQueryRequest(
            instrument_id="000610.SZ",
            start_date=datetime(2026, 12, 24),
            end_date=datetime(2026, 12, 28),
            return_format="json",
        ),
        adjust="qfq",
        include_delisted=False,
        exclude_reference_price_adjustments=True,
    )
    bt_payload = _json(bt_resp)
    assert bt_payload["data"][0]["close"] == pytest.approx(6.51, abs=0.01)
    assert bt_payload["data"][1]["close"] == pytest.approx(5.72, abs=0.01)
    assert bt_payload["factor_metadata"]["exclude_reference_price_adjustments"] is True
