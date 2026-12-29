import json
from datetime import date, datetime
from unittest.mock import AsyncMock

import pytest

from data_sources.hkex_calendar_source import (
    HKEXOfficialCalendarSource,
    build_hkex_calendar_records,
    parse_hkex_calendar_html,
)
from utils.equity_trading_calendar import (
    enumerate_calendar_dates,
    resolve_calendar_statuses_from_rows,
)


def _sample_hkex_html(*, range_var: str = "calendarDataSourceRanage") -> str:
    payload = {
        "monthly": [
            {
                "id": "1",
                "name": "Christmas Day",
                "description": "Hong Kong Market is closed",
                "startdate": "2026-12-25",
                "enddate": "2026-12-25",
                "activityIcon": "",
                "holidayIcon": "HongKongPublicHolidays",
            },
            {
                "id": "2",
                "name": "The first weekday after Christmas Day",
                "description": "Hong Kong Market is closed",
                "startdate": "2026-12-26",
                "enddate": "2026-12-26",
                "activityIcon": "",
                "holidayIcon": "HongKongPublicHolidays",
            },
            {
                "id": "3",
                "name": "The first day of January",
                "description": "Hong Kong Market is closed",
                "startdate": "2027-01-01",
                "enddate": "2027-01-01",
                "activityIcon": "",
                "holidayIcon": "HongKongPublicHolidays",
            },
            {
                "id": "4",
                "name": "Half-Day Trading Day - Afternoon Session is Closed on Christmas's Eve",
                "description": "",
                "startdate": "2026-12-24",
                "enddate": "2026-12-24",
                "activityIcon": "SecuritiesandDerivatives",
                "holidayIcon": "",
            },
            {
                "id": "5",
                "name": "Half-Day Trading Day - Afternoon Session is Closed on New Year's Eve",
                "description": "",
                "startdate": "2026-12-31",
                "enddate": "2026-12-31",
                "activityIcon": "SecuritiesandDerivatives",
                "holidayIcon": "",
            },
            # Mainland holiday & Stock Connect closures must NOT close HKEX securities market
            {
                "id": "6",
                "name": "Mainland Holiday Example",
                "description": "Mainland Market is closed",
                "startdate": "2026-12-29",
                "enddate": "2026-12-29",
                "activityIcon": "",
                "holidayIcon": "MainlandPublicHolidays",
            },
            {
                "id": "7",
                "name": "Northbound - Trading is Closed",
                "description": "",
                "startdate": "2026-12-30",
                "enddate": "2026-12-30",
                "activityIcon": "StockConnect",
                "holidayIcon": "",
            },
        ]
    }
    encoded = json.dumps(payload).replace("'", r"\'")
    return (
        f"<script>var calendarDataSource = '{encoded}'; "
        f"var {range_var} = [new Date(2026, 11, 21, 0, 0, 0), "
        f"new Date(2027, 0, 4, 23, 59, 59)];</script>"
    )


def test_parse_hkex_calendar_html_resolves_open_half_day_closed_and_bounds():
    snapshot = parse_hkex_calendar_html(_sample_hkex_html())

    assert snapshot.horizon_start == date(2026, 12, 21)
    assert snapshot.horizon_end == date(2027, 1, 4)
    assert date(2026, 12, 25) in snapshot.holidays
    assert date(2027, 1, 1) in snapshot.holidays
    assert date(2026, 12, 29) not in snapshot.holidays
    assert date(2026, 12, 30) not in snapshot.holidays
    assert date(2026, 12, 24) in snapshot.half_days
    assert date(2026, 12, 31) in snapshot.half_days

    # Query wider than published horizon must NOT extrapolate outside [2026-12-21, 2027-01-04]
    records = build_hkex_calendar_records(snapshot, date(2026, 12, 18), date(2027, 1, 8))
    record_dates = [r["date"].date() for r in records]
    assert record_dates[0] == date(2026, 12, 21)
    assert record_dates[-1] == date(2027, 1, 4)

    statuses = resolve_calendar_statuses_from_rows(
        "HKEX",
        enumerate_calendar_dates(date(2026, 12, 20), date(2027, 1, 5)),
        records,
    )
    assert statuses[date(2026, 12, 20)].is_unknown  # outside published horizon
    assert statuses[date(2027, 1, 5)].is_unknown    # outside published horizon
    assert statuses[date(2026, 12, 24)].is_half_day
    assert statuses[date(2026, 12, 24)].source == "hkex_official"
    assert statuses[date(2026, 12, 25)].is_closed
    assert statuses[date(2026, 12, 26)].is_closed
    assert statuses[date(2026, 12, 27)].is_closed
    assert statuses[date(2026, 12, 28)].is_open
    assert statuses[date(2026, 12, 28)].session_type == "full_day"
    assert statuses[date(2026, 12, 29)].is_open  # Mainland holiday does not close HKEX
    assert statuses[date(2026, 12, 30)].is_open  # StockConnect closure does not close HKEX
    assert statuses[date(2026, 12, 31)].is_half_day
    assert statuses[date(2027, 1, 1)].is_closed


def test_parse_hkex_calendar_html_supports_corrected_range_var_and_rejects_bad_html():
    snapshot = parse_hkex_calendar_html(_sample_hkex_html(range_var="calendarDataSourceRange"))
    assert snapshot.horizon_start == date(2026, 12, 21)
    assert snapshot.horizon_end == date(2027, 1, 4)

    with pytest.raises(ValueError):
        parse_hkex_calendar_html("<html>no calendar here</html>")


@pytest.mark.asyncio
async def test_hkex_official_calendar_source_caches_and_filters_exchange():
    source = HKEXOfficialCalendarSource("hkex_official_hk_stock")
    source.rate_limiter.acquire = AsyncMock()
    calls = []

    def fake_fetch(url: str) -> str:
        calls.append(url)
        return _sample_hkex_html()

    source._fetch_html = fake_fetch

    assert await source.get_trading_calendar("SSE", date(2026, 12, 24), date(2026, 12, 31)) == []
    assert calls == []

    rows_1 = await source.get_trading_calendar("HKEX", date(2026, 12, 24), date(2026, 12, 31))
    rows_2 = await source.get_trading_calendar("HKEX", date(2026, 12, 29), date(2027, 1, 1))
    assert len(calls) == 1
    assert len(rows_1) == 8
    assert rows_1[0]["session_type"] == "half_day"
    assert rows_1[1]["is_trading_day"] is False
    assert rows_2[-1]["date"] == datetime(2027, 1, 1, 0, 0)
    assert rows_2[-1]["is_trading_day"] is False


def test_factory_and_config_wire_hkex_official_calendar_source():
    from pathlib import Path
    from unittest.mock import MagicMock
    from data_sources.base_source import RateLimitConfig
    from data_sources.source_factory import DataSourceFactory

    cfg = json.loads(Path("config/03_data.json").read_text(encoding="utf-8"))
    assert cfg["data_sources_config"]["hkex_official"]["enabled"] is True
    assert cfg["routing"]["calendar"]["hk_stock"] == ["hkex_official", "akshare"]

    factory = DataSourceFactory(MagicMock())
    instance = factory._create_source_instance(
        "hkex_official",
        "hkex_official_hk_stock",
        cfg["data_sources_config"]["hkex_official"],
        RateLimitConfig(),
    )
    assert isinstance(instance, HKEXOfficialCalendarSource)
    assert instance.supported_exchanges == ["HKEX"]
