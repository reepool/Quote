"""Contract tests for unified cross-market `CalendarPort` and AST heuristic guard."""

from __future__ import annotations

import ast
import sqlite3
from contextlib import contextmanager
from datetime import date
from pathlib import Path

from utils.calendar_port import (
    CalendarPort,
    EquityCalendarPortAdapter,
    ExchangeCalendarRowPortAdapter,
    FuturesCalendarPortAdapter,
    FxCalendarPortAdapter,
    SpecialCommodityCalendarPortAdapter,
)


def test_equity_calendar_port_preserves_three_state_half_day_and_conflict():
    rows = [
        {"date": date(2026, 12, 23), "is_trading_day": True, "source": "hkex_official", "session_type": "full_day"},
        {"date": date(2026, 12, 24), "is_trading_day": True, "source": "hkex_official", "session_type": "half_day"},
        {"date": date(2026, 12, 25), "is_trading_day": False, "source": "hkex_official"},
        {"date": date(2026, 12, 26), "is_trading_day": True, "source": None},
        {
            "date": date(2026, 12, 27),
            "is_trading_day": True,
            "source": "hkex_official",
            "reason": "conflict_blocked:hkex_official=open|verified_complete_open_list=closed",
        },
        {"date": date(2026, 12, 28), "is_trading_day": True, "source": "holidays"},
    ]
    adapter = EquityCalendarPortAdapter(rows=rows)
    assert isinstance(adapter, CalendarPort)

    open_s = adapter.get_day_status("HKEX", date(2026, 12, 23))
    assert open_s.is_open and open_s.session_type == "full_day"

    half_s = adapter.get_day_status("HKEX", date(2026, 12, 24))
    assert half_s.is_open and half_s.session_type == "half_day"

    closed_s = adapter.get_day_status("HKEX", date(2026, 12, 25))
    assert closed_s.is_closed

    legacy_s = adapter.get_day_status("HKEX", date(2026, 12, 26))
    assert legacy_s.is_unknown and legacy_s.reason == "legacy_unverified_row"

    conflict_s = adapter.get_day_status("HKEX", date(2026, 12, 27))
    assert conflict_s.is_unknown and conflict_s.conflict_blocked is True

    heuristic_s = adapter.get_day_status("HKEX", date(2026, 12, 28))
    assert heuristic_s.is_unknown and heuristic_s.reason == "unqualified_calendar_source"

    missing_s = adapter.get_day_status("HKEX", date(2026, 12, 29))
    assert missing_s.is_unknown and missing_s.reason == "missing_calendar_record"

    assert adapter.is_confirmed_open("HKEX", date(2026, 12, 24)) is True
    assert adapter.is_confirmed_open("HKEX", date(2026, 12, 29)) is False
    assert adapter.iter_trading_days("HKEX", date(2026, 12, 23), date(2026, 12, 29)) == [
        date(2026, 12, 23),
        date(2026, 12, 24),
    ]


def test_exchange_calendar_row_port_fail_closed_for_us():
    adapter = ExchangeCalendarRowPortAdapter(
        rows=[
            {"date": "2026-12-23", "is_trading_day": True, "source": "nasdaq_official"},
            {"date": "2026-12-25", "is_trading_day": False, "source": "nasdaq_official"},
        ]
    )
    assert isinstance(adapter, CalendarPort)
    assert adapter.get_day_status("NASDAQ", date(2026, 12, 23)).is_open
    assert adapter.get_day_status("NASDAQ", date(2026, 12, 25)).is_closed
    missing = adapter.get_day_status("NASDAQ", date(2026, 12, 24))
    assert missing.is_unknown and missing.reason == "missing_calendar_record"
    assert missing.to_blocker_dict()["exchange"] == "NASDAQ"

    err_adapter = ExchangeCalendarRowPortAdapter(read_error=RuntimeError("db down"))
    err_status = err_adapter.get_day_status("NASDAQ", date(2026, 12, 23))
    assert err_status.is_unknown and err_status.reason == "calendar_read_failed"


def test_futures_calendar_port_preserves_session_type_and_fail_closed():
    class _FakeFuturesStorage:
        def list_calendar_days(self, *, exchange=None, start_date=None, end_date=None):
            data = [
                {
                    "exchange": "SHFE",
                    "trade_date": "2026-12-23",
                    "is_trading_day": True,
                    "session_type": "day_and_night",
                    "source_profile": "shfe_official",
                    "quality_flag": "verified",
                },
                {
                    "exchange": "SHFE",
                    "trade_date": "2026-12-24",
                    "is_trading_day": False,
                    "session_type": "closed",
                    "source_profile": "shfe_official",
                    "quality_flag": "verified",
                },
            ]
            return [
                r for r in data
                if r["exchange"] == exchange
                and start_date <= r["trade_date"] <= end_date
            ]

    adapter = FuturesCalendarPortAdapter(_FakeFuturesStorage())
    assert isinstance(adapter, CalendarPort)

    open_s = adapter.get_day_status("SHFE", date(2026, 12, 23))
    assert open_s.is_open and open_s.session_type == "day_and_night"
    assert open_s.source == "shfe_official"

    closed_s = adapter.get_day_status("SHFE", date(2026, 12, 24))
    assert closed_s.is_closed

    missing_s = adapter.get_day_status("SHFE", date(2026, 12, 25))
    assert missing_s.is_unknown and missing_s.reason == "missing_futures_calendar_record"
    assert adapter.iter_trading_days("SHFE", date(2026, 12, 23), date(2026, 12, 25)) == [
        date(2026, 12, 23)
    ]


def test_fx_calendar_port_queries_fx_calendars_table():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE fx_calendars (
            calendar_id TEXT PRIMARY KEY,
            source_profile TEXT NOT NULL,
            calendar_date TEXT NOT NULL,
            is_publication_day INTEGER NOT NULL,
            timezone TEXT NOT NULL,
            publication_status TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            metadata_json TEXT NOT NULL
        )
        """
    )
    conn.executemany(
        "INSERT INTO fx_calendars VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("cfets:2026-12-23", "cfets", "2026-12-23", 1, "Asia/Shanghai", "published", "verified", "{}"),
            ("cfets:2026-12-25", "cfets", "2026-12-25", 0, "Asia/Shanghai", "holiday_closed", "verified", "{}"),
        ],
    )

    class _FakeFxStorage:
        @contextmanager
        def get_connection(self):
            yield conn

    adapter = FxCalendarPortAdapter(_FakeFxStorage())
    assert isinstance(adapter, CalendarPort)

    pub = adapter.get_day_status("cfets", date(2026, 12, 23))
    assert pub.is_open and pub.reason == "published"

    hol = adapter.get_day_status("cfets", date(2026, 12, 25))
    assert hol.is_closed and hol.reason == "holiday_closed"

    miss = adapter.get_day_status("cfets", date(2026, 12, 24))
    assert miss.is_unknown and miss.reason == "missing_fx_calendar_record"
    assert adapter.iter_trading_days("cfets", date(2026, 12, 23), date(2026, 12, 25)) == [
        date(2026, 12, 23)
    ]
    conn.close()


def test_special_commodity_calendar_port_uses_publication_calendar():
    class _FakeCommodityStorage:
        def read_publication_calendar(self, *, series_id=None, start_date=None, end_date=None):
            rows = [
                {
                    "series_id": "lithium_spot",
                    "observation_date": "2026-12-23",
                    "source_profile": "smm",
                    "frequency": "daily",
                    "expected_observation": 1,
                    "observed": 1,
                    "status": "published",
                    "quality_flag": "verified",
                },
                {
                    "series_id": "lithium_spot",
                    "observation_date": "2026-12-24",
                    "source_profile": "smm",
                    "frequency": "daily",
                    "expected_observation": 0,
                    "observed": 0,
                    "status": "no_release_scheduled",
                    "quality_flag": "verified",
                },
            ]
            return [
                r for r in rows
                if r["series_id"] == series_id
                and start_date <= r["observation_date"] <= end_date
            ]

    adapter = SpecialCommodityCalendarPortAdapter(_FakeCommodityStorage())
    assert isinstance(adapter, CalendarPort)

    pub = adapter.get_day_status("lithium_spot", date(2026, 12, 23))
    assert pub.is_open and pub.session_type == "daily" and pub.reason == "published"

    non_pub = adapter.get_day_status("lithium_spot", date(2026, 12, 24))
    assert non_pub.is_closed and non_pub.reason == "no_release_scheduled"

    miss = adapter.get_day_status("lithium_spot", date(2026, 12, 25))
    assert miss.is_unknown and miss.reason == "missing_commodity_calendar_record"
    assert adapter.iter_trading_days("lithium_spot", date(2026, 12, 23), date(2026, 12, 25)) == [
        date(2026, 12, 23)
    ]


def test_scheduler_has_zero_date_utils_is_trading_day_calls():
    repo_root = Path(__file__).resolve().parents[3]
    scheduler_dir = repo_root / "scheduler"
    hits = []
    for path in sorted(scheduler_dir.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                if (
                    isinstance(func, ast.Attribute)
                    and func.attr == "is_trading_day"
                    and isinstance(func.value, ast.Name)
                    and func.value.id == "DateUtils"
                ):
                    hits.append(f"{path.relative_to(repo_root)}:{node.lineno}")
    assert hits == [], f"Unexpected DateUtils.is_trading_day calls in scheduler/: {hits}"
