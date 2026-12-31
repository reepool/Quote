"""Offline unit tests for daily update target_date accounting in QuoteMaintenanceService."""

from __future__ import annotations

from datetime import date, datetime
from unittest.mock import AsyncMock, Mock

import pytest

from quote_maintenance import QuoteMaintenanceService
from utils.equity_trading_calendar import CalendarQuoteFilterResult

PREV_DATE = date(2026, 12, 30)
TARGET_DATE = date(2026, 12, 31)


def _instrument(instrument_id: str = "03415.HK", exchange: str = "HKEX", trading_status: int = 1):
    return {
        "instrument_id": instrument_id,
        "symbol": instrument_id.split(".")[0],
        "type": "stock",
        "exchange": exchange,
        "trading_status": trading_status,
        "listed_date": date(2020, 1, 1),
        "source_symbol": instrument_id.split(".")[0],
    }


def _valid_bar(instrument_id: str, bar_date: date, close: float = 74.0):
    return {
        "time": datetime.combine(bar_date, datetime.min.time()),
        "instrument_id": instrument_id,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000,
        "amount": close * 1000,
        "pre_close": close,
        "change": 0.0,
        "pct_change": 0.0,
        "tradestatus": 1,
        "source": "akshare",
    }


def _build_service(
    instrument: dict,
    fetched_rows: list,
    *,
    is_suspended: bool = False,
    retry_exchanges: list[str] | None = None,
):
    db_ops = AsyncMock()
    db_ops.get_active_instruments = AsyncMock(return_value=[instrument])
    db_ops.get_latest_quote_date = AsyncMock(return_value=datetime(2026, 12, 29))
    db_ops.get_daily_quote = AsyncMock(
        return_value={"tradestatus": 0 if is_suspended else 1, "volume": 0}
    )
    db_ops.get_previous_trading_day = AsyncMock(return_value=PREV_DATE)
    db_ops.save_daily_quotes = AsyncMock(
        side_effect=lambda rows, **kwargs: {
            "inserted": len(rows),
            "changed": 0,
            "unchanged": 0,
            "skipped": 0,
            "failed": 0,
            "changelog_written": len(rows),
        }
    )

    source_factory = Mock()
    source_factory.get_daily_data = AsyncMock(return_value=fetched_rows)
    source_factory.last_daily_data_diagnostic = {}

    retry_runner = AsyncMock(return_value={"attempted": 0, "recovered": 0})
    service = QuoteMaintenanceService(
        db_ops=db_ops,
        source_factory=source_factory,
        data_config={
            "instrument_types": ["stock"],
            "daily_update_catchup": {},
            "daily_update_unresolved_retry": {
                "enabled": True,
                "exchanges": retry_exchanges if retry_exchanges is not None else ["HKEX"],
                "max_instruments": 10,
                "sources": ["primary"],
            },
        },
        master_governance_pre_step_runner=AsyncMock(return_value={"status": "skipped"}),
        factor_sync_runner=AsyncMock(return_value={"status": "skipped", "synced": 0, "failed": 0}),
        daily_report_generator=AsyncMock(return_value={"name": "unit"}),
        composite_watermark_recorder=AsyncMock(return_value={"status": "partial"}),
        unresolved_retry_runner=retry_runner,
        persist_reports=False,
    )
    service.preparation.gate_and_save_daily_quotes = AsyncMock(
        side_effect=lambda rows, **kwargs: (
            {
                "inserted": len(rows),
                "changed": 0,
                "unchanged": 0,
                "skipped": 0,
                "failed": 0,
                "changelog_written": len(rows),
            },
            CalendarQuoteFilterResult(admitted=list(rows)),
        )
    )
    service.preparation.supports_strict_equity_calendar = Mock(return_value=False)
    return service, retry_runner


@pytest.mark.unit
@pytest.mark.asyncio
async def test_target_date_rejected_keeps_prev_day_saved_but_counts_failure():
    inst = _instrument("03415.HK", "HKEX")
    prev_bar = _valid_bar("03415.HK", PREV_DATE, 74.0)
    dirty_target_bar = {
        **_valid_bar("03415.HK", TARGET_DATE, 74.1),
        "open": 0.0,  # fails prepare_daily_quote_rows quality check
    }
    service, retry_runner = _build_service(inst, [prev_bar, dirty_target_bar])

    result = await service.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )

    hkex = result["exchange_stats"]["HKEX"]
    assert hkex["changelog_stats"]["inserted"] == 1
    assert hkex["success_count"] == 0
    assert result["success_count"] == 0
    assert hkex["failure_count"] == 1
    assert hkex["integrity_stats"]["empty_unresolved"] == 1
    assert hkex["integrity_stats"]["quality_rejected"] == 1
    assert hkex["integrity_stats"]["legitimate_no_quote"] == 0
    sample = hkex["integrity_stats"]["samples"][0]
    assert sample["instrument_id"] == "03415.HK"
    assert sample["target_date_missing"] is True
    assert sample["quality_rejected"] == 1
    retry_runner.assert_awaited_once()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_both_days_valid_counts_as_success():
    inst = _instrument("03415.HK", "HKEX")
    rows = [
        _valid_bar("03415.HK", PREV_DATE, 74.0),
        _valid_bar("03415.HK", TARGET_DATE, 74.1),
    ]
    service, retry_runner = _build_service(inst, rows)

    result = await service.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )

    hkex = result["exchange_stats"]["HKEX"]
    assert hkex["changelog_stats"]["inserted"] == 2
    assert hkex["success_count"] == 1
    assert result["success_count"] == 1
    assert hkex["failure_count"] == 0
    assert hkex["integrity_stats"]["empty_unresolved"] == 0
    assert hkex["integrity_stats"]["quality_rejected"] == 0
    retry_runner.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_suspended_a_share_missing_target_date_without_quality_rejection_is_legitimate():
    inst = _instrument("000016.SZ", "SZSE")
    prev_bar = _valid_bar("000016.SZ", PREV_DATE, 10.0)
    service, retry_runner = _build_service(
        inst,
        [prev_bar],
        is_suspended=True,
        retry_exchanges=["SZSE"],
    )

    result = await service.update_daily_data(
        exchanges=["SZSE"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )

    szse = result["exchange_stats"]["SZSE"]
    assert szse["changelog_stats"]["inserted"] == 1
    assert szse["success_count"] == 0
    assert szse["failure_count"] == 0
    assert szse["integrity_stats"]["legitimate_no_quote"] == 1
    assert szse["integrity_stats"]["empty_unresolved"] == 0
    retry_runner.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_retry_returning_only_prev_day_stays_unresolved_and_counts_failure():
    inst = _instrument("03415.HK", "HKEX")
    prev_bar = _valid_bar("03415.HK", PREV_DATE, 74.0)
    dirty_target_bar = {
        **_valid_bar("03415.HK", TARGET_DATE, 74.1),
        "open": 0.0,
    }
    service, _ = _build_service(inst, [prev_bar, dirty_target_bar])
    # Use the real RangeBackfillMixin._retry_empty_unresolved_official_daily
    service._unresolved_retry_runner = None

    result = await service.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )

    hkex = result["exchange_stats"]["HKEX"]
    retry_stats = result["official_retry_stats"]
    assert retry_stats["attempted"] == 1
    assert retry_stats["recovered"] == 0
    assert retry_stats["still_unresolved"] == 1
    assert hkex["success_count"] == 0
    assert result["success_count"] == 0
    assert hkex["failure_count"] == 1
    assert hkex["integrity_stats"]["empty_unresolved"] == 1
    # Both initial pass and retry persisted the valid prev_day bar
    assert hkex["changelog_stats"]["inserted"] == 2
    sample = hkex["integrity_stats"]["samples"][0]
    assert sample["instrument_id"] == "03415.HK"
    assert sample["official_retry"] == "target_date_missing"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_retry_calendar_rejected_to_empty_stays_unresolved():
    inst = _instrument("03415.HK", "HKEX")
    prev_bar = _valid_bar("03415.HK", PREV_DATE, 74.0)
    dirty_target_bar = {
        **_valid_bar("03415.HK", TARGET_DATE, 74.1),
        "open": 0.0,
    }
    service, _ = _build_service(inst, [prev_bar, dirty_target_bar])
    service._unresolved_retry_runner = None

    call_count = 0

    async def _gate_side_effect(rows, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return (
                {
                    "inserted": len(rows),
                    "changed": 0,
                    "unchanged": 0,
                    "skipped": 0,
                    "failed": 0,
                    "changelog_written": len(rows),
                },
                CalendarQuoteFilterResult(admitted=list(rows)),
            )
        # Simulate calendar gate rejecting all rows during retry
        return (
            {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "skipped": len(rows),
                "failed": 0,
                "changelog_written": 0,
            },
            CalendarQuoteFilterResult(admitted=[], rejected_closed=list(rows)),
        )

    service.preparation.gate_and_save_daily_quotes = AsyncMock(side_effect=_gate_side_effect)

    result = await service.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )

    hkex = result["exchange_stats"]["HKEX"]
    retry_stats = result["official_retry_stats"]
    assert retry_stats["attempted"] == 1
    assert retry_stats["recovered"] == 0
    assert retry_stats["still_unresolved"] == 1
    assert hkex["success_count"] == 0
    assert hkex["failure_count"] == 1
    assert hkex["integrity_stats"]["empty_unresolved"] == 1
    assert hkex["integrity_stats"]["calendar_rejected_bars"] == 1
    sample = hkex["integrity_stats"]["samples"][0]
    assert sample["official_retry"] == "empty"


@pytest.mark.unit
def test_rows_cover_date_normalizes_datetime_and_string_expected_date():
    from quote_maintenance.models import rows_cover_date

    rows = [_valid_bar("03415.HK", TARGET_DATE, 74.1)]
    assert rows_cover_date(
        rows, datetime(2026, 12, 31, 15, 0), exchange="HKEX", instrument_type="stock"
    ) is True
    assert rows_cover_date(
        rows, "2026-12-31", exchange="HKEX", instrument_type="stock"
    ) is True
    assert rows_cover_date(
        rows, datetime(2026, 12, 30, 15, 0), exchange="HKEX", instrument_type="stock"
    ) is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_short_gap_catchup_not_double_counted_on_retry_recovery_or_failure():
    inst = _instrument("03415.HK", "HKEX")
    prev_bar = _valid_bar("03415.HK", PREV_DATE, 74.0)
    dirty_target_bar = {
        **_valid_bar("03415.HK", TARGET_DATE, 74.1),
        "open": 0.0,
    }
    valid_target_bar = _valid_bar("03415.HK", TARGET_DATE, 74.1)

    # Case 1: retry recovers -> short_gap_count must be exactly 1 (not 2)
    service_rec, _ = _build_service(inst, [prev_bar, dirty_target_bar])
    service_rec._unresolved_retry_runner = None
    service_rec.db_ops.get_latest_quote_date = AsyncMock(return_value=datetime(2026, 12, 20))
    service_rec.data_config["daily_update_catchup"] = {
        "enabled": True,
        "exchanges": ["HKEX"],
        "short_gap_max_days": 30,
    }
    service_rec.source_factory.get_daily_data = AsyncMock(
        side_effect=[
            [prev_bar, dirty_target_bar],
            [prev_bar, valid_target_bar],
        ]
    )

    result_rec = await service_rec.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )
    hkex_rec = result_rec["exchange_stats"]["HKEX"]
    assert result_rec["official_retry_stats"]["recovered"] == 1
    assert hkex_rec["success_count"] == 1
    assert hkex_rec["failure_count"] == 0
    assert hkex_rec["catchup_stats"]["short_gap_count"] == 1
    assert result_rec["catchup_stats"]["short_gap_count"] == 1

    # Case 2: retry still misses target_date -> short_gap_count must be 0
    service_miss, _ = _build_service(inst, [prev_bar, dirty_target_bar])
    service_miss._unresolved_retry_runner = None
    service_miss.db_ops.get_latest_quote_date = AsyncMock(return_value=datetime(2026, 12, 20))
    service_miss.data_config["daily_update_catchup"] = {
        "enabled": True,
        "exchanges": ["HKEX"],
        "short_gap_max_days": 30,
    }

    result_miss = await service_miss.update_daily_data(
        exchanges=["HKEX"],
        target_date=TARGET_DATE,
        run_factor_audit=False,
    )
    hkex_miss = result_miss["exchange_stats"]["HKEX"]
    assert result_miss["official_retry_stats"]["still_unresolved"] == 1
    assert hkex_miss["success_count"] == 0
    assert hkex_miss["failure_count"] == 1
    assert hkex_miss["catchup_stats"]["short_gap_count"] == 0
    assert result_miss["catchup_stats"]["short_gap_count"] == 0
