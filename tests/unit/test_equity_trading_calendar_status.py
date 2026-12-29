"""Unit and isolated SQLite replay tests for define-equity-trading-calendar-status.

Covers:
- Task 1.2: Batch three-state resolution, timezone/business-date normalization,
  read-error vs missing distinction, legacy/heuristic non-qualification.
- Task 1.3: Evidence persistence, explicit half-day/closed storage, verified
  complete-interval complement vs truncated/empty lists, gap-only fallback
  refresh, cross-run/restart conflict persistence, exchange correction
  precedence, and cache invalidation.
- Task 2.1 & 2.2: Source-factory pre-coverage admission & fallback, bypass
  entry (download_single_instrument_data), gap fill, required-date vs
  expanded-window assessment, cross-market independence, precheck-disabled
  guard, and half-day EOD timing preservation.
- Task 3.1: Isolated SQLite replay of HKEX 2026-12-24 half-day, 2026-12-25
  closed (with pre-existing row preservation), missing calendar, read failure,
  persisted conflict, early-history gaps, cross-market dates, CDC zero-emission
  on rejected bars, and idempotent retry after calendar refresh.
"""

from __future__ import annotations

from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import select

from data_manager import DataManager, DataGapInfo, DownloadProgress
from data_sources.source_factory import DataSourceFactory
from database.connection import DatabaseManager
from database.models import Base, DataChangeLogDB, DailyQuoteDB, InstrumentDB, TradingCalendarDB
from database.operations import DatabaseOperations
from utils.equity_trading_calendar import (
    CALENDAR_CONFLICT_PREFIX,
    CompleteOpenDayContract,
    assess_required_calendar_dates,
    expand_complete_open_day_interval,
    filter_daily_quotes_by_calendar,
    normalize_exchange_local_date,
    resolve_calendar_row_status,
)


async def _make_isolated_db_ops(
    tmp_path: Path,
    filename: str = "quotes_cal.db",
    *,
    seed_instruments: bool = True,
) -> tuple[DatabaseManager, DatabaseOperations]:
    db_file = tmp_path / filename
    db_mgr = DatabaseManager(db_path=str(db_file))
    db_mgr.initialize()
    Base.metadata.create_all(bind=db_mgr.sync_engine)
    db_ops = DatabaseOperations(auto_initialize=False)
    db_ops.db = db_mgr
    db_ops.engine = db_mgr.sync_engine
    db_ops.async_engine = db_mgr.async_engine
    db_ops.SessionLocal = db_mgr.SessionLocal
    db_ops.AsyncSessionLocal = db_mgr.TaskAsyncSessionLocal
    db_ops.config_manager = SimpleNamespace(
        get_nested=lambda key, default=None: (
            {"enabled": True, "domains": {"quotes": True}, "datasets": {"daily_quotes": True}}
            if key == "database_config.change_watermark"
            else default
        )
    )
    if seed_instruments:
        with db_mgr.SessionLocal() as session:
            for inst in (
                InstrumentDB(
                    instrument_id="00700.HK",
                    symbol="00700",
                    name="Tencent",
                    exchange="HKEX",
                    type="stock",
                    currency="HKD",
                    status="active",
                    is_active=True,
                    trading_status=1,
                ),
                InstrumentDB(
                    instrument_id="600000.SH",
                    symbol="600000",
                    name="SPDB",
                    exchange="SSE",
                    type="stock",
                    currency="CNY",
                    status="active",
                    is_active=True,
                    trading_status=1,
                ),
            ):
                if session.get(InstrumentDB, inst.instrument_id) is None:
                    session.add(inst)
            session.commit()
    return db_mgr, db_ops


def _bar(instrument_id: str, ts: object, close: float = 10.0, **extra) -> dict:
    row = {
        "instrument_id": instrument_id,
        "time": ts,
        "open": close,
        "high": close + 0.5,
        "low": close - 0.5,
        "close": close,
        "volume": 1000,
        "amount": 10000.0,
        "tradestatus": 1,
        "source": "test_provider",
    }
    row.update(extra)
    return row


# ---------------------------------------------------------------------------
# Task 1.2: Three-state semantics, timezone boundaries & non-qualifying rows
# ---------------------------------------------------------------------------

def test_exchange_local_date_normalization_naive_and_aware() -> None:
    # Naive datetime is business date (must NOT shift as UTC)
    assert normalize_exchange_local_date(datetime(2026, 12, 24, 0, 0, 0), "HKEX") == date(2026, 12, 24)
    assert normalize_exchange_local_date("2026-12-24", "SSE") == date(2026, 12, 24)
    assert normalize_exchange_local_date("20261224", "SZSE") == date(2026, 12, 24)
    # Aware UTC late evening shifts to next local day in Asia/Hong_Kong (+08:00)
    utc_dt = datetime(2026, 12, 24, 16, 30, 0, tzinfo=timezone.utc)
    assert normalize_exchange_local_date(utc_dt, "HKEX") == date(2026, 12, 25)
    assert normalize_exchange_local_date("2026-12-24T16:30:00Z", "HKEX") == date(2026, 12, 25)
    # Aware HK noon stays same local day
    hk_dt = datetime(2026, 12, 24, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))
    assert normalize_exchange_local_date(hk_dt, "HKEX") == date(2026, 12, 24)
    # Invalid / malformed inputs -> None
    assert normalize_exchange_local_date("not-a-date", "SSE") is None
    assert normalize_exchange_local_date(None, "SSE") is None
    assert normalize_exchange_local_date(True, "SSE") is None


def test_three_state_qualification_half_day_legacy_and_heuristics() -> None:
    d_half = date(2026, 12, 24)
    d_xmas = date(2026, 12, 25)

    # Two exchanges differ independently on 2026-12-25
    sse_st = resolve_calendar_row_status("SSE", d_xmas, {"is_trading_day": True, "source": "baostock", "session_type": "full_day"})
    hk_st = resolve_calendar_row_status("HKEX", d_xmas, {"is_trading_day": False, "source": "hkex_official", "reason": "Christmas Day"})
    assert sse_st.status == "open" and sse_st.reason == "verified_open"
    assert hk_st.status == "closed" and hk_st.reason == "verified_closed"

    # Half-day session resolves to open with half_day session_type retained
    hk_half = resolve_calendar_row_status("HKEX", d_half, {"is_trading_day": True, "source": "hkex_circular", "session_type": "half_day"})
    assert hk_half.status == "open"
    assert hk_half.is_half_day is True
    assert hk_half.session_type == "half_day"
    assert hk_half.reason == "verified_half_day"

    # Legacy NULL-source row without independent provenance -> unknown
    legacy = resolve_calendar_row_status("HKEX", d_half, {"is_trading_day": True, "source": None})
    assert legacy.status == "unknown" and legacy.reason == "legacy_unverified_row"

    # Legacy NULL-source row WITH independent provenance verifier -> accepted
    traced = resolve_calendar_row_status(
        "SSE",
        d_xmas,
        {"is_trading_day": True, "source": None},
        legacy_provenance_verifier=lambda ex, dt, _row: "baostock" if ex == "SSE" and dt == d_xmas else None,
    )
    assert traced.status == "open" and traced.source == "baostock"

    # Generic Sina, public holidays, DateUtils, and wrong-exchange BaoStock -> unknown
    for bad_ex, bad_src in [
        ("SSE", "akshare_sina"),
        ("HKEX", "akshare_local_holidays"),
        ("HKEX", "holidays"),
        ("SSE", "date_utils"),
        ("HKEX", "baostock"),
    ]:
        st = resolve_calendar_row_status(bad_ex, d_half, {"is_trading_day": True, "source": bad_src})
        assert st.status == "unknown", f"expected unknown for {bad_ex}/{bad_src}"
        assert st.reason == "unqualified_calendar_source"


def test_complete_open_day_interval_vs_truncated_or_unverified() -> None:
    d1, d2, d3 = date(2026, 12, 24), date(2026, 12, 25), date(2026, 12, 26)
    open_rows = [{"date": d1, "is_trading_day": True, "session_type": "half_day"}]

    # Verified complete contract fills complement ONLY inside [d1, d3]
    valid_contract = CompleteOpenDayContract(
        exchange="HKEX",
        start_date=d1,
        end_date=d3,
        source="hkex_official",
        omitted_dates_are_closed=True,
        is_complete_verified=True,
        truncated=False,
    )
    expanded = expand_complete_open_day_interval(open_rows, valid_contract)
    assert len(expanded) == 3
    by_day = {r["date"].date(): r for r in expanded}
    assert by_day[d1]["is_trading_day"] is True and by_day[d1]["session_type"] == "half_day"
    assert by_day[d2]["is_trading_day"] is False
    assert by_day[d3]["is_trading_day"] is False

    # Truncated / empty / unverified contract -> MUST NOT fabricate closures
    assert expand_complete_open_day_interval(
        open_rows,
        CompleteOpenDayContract("HKEX", d1, d3, "hkex_official", truncated=True),
    ) == []
    assert expand_complete_open_day_interval(
        [],
        CompleteOpenDayContract("HKEX", d1, d3, "hkex_official"),
    ) == []
    assert expand_complete_open_day_interval(
        open_rows,
        CompleteOpenDayContract("SSE", d1, d3, "akshare_sina"),
    ) == []


def test_tier3_conflict_requires_explicit_correction_to_clear() -> None:
    from utils.equity_trading_calendar import merge_calendar_evidence_records

    d = date(2026, 12, 30)
    existing = {d: {"date": d, "is_trading_day": True, "source": "hkex_official", "session_type": "full_day"}}
    rows1, stats1 = merge_calendar_evidence_records(
        "HKEX",
        existing,
        [{"date": d, "is_trading_day": False, "source": "hkex_circular", "is_correction": False}],
    )
    assert stats1["conflicts_marked"] == 1
    assert rows1[0]["reason"].startswith(CALENDAR_CONFLICT_PREFIX)

    # Another non-correction tier-3 row MUST NOT silently clear the conflict
    rows2, stats2 = merge_calendar_evidence_records(
        "HKEX",
        {d: rows1[0]},
        [{"date": d, "is_trading_day": True, "source": "hkex_official", "is_correction": False}],
    )
    assert rows2 == [] and stats2["preserved_existing"] == 1

    # Explicit tier-3 correction resolves the conflict
    rows3, stats3 = merge_calendar_evidence_records(
        "HKEX",
        {d: rows1[0]},
        [{"date": d, "is_trading_day": False, "source": "hkex_official", "is_correction": True, "reason": "Special notice"}],
    )
    assert stats3["upserted"] == 1
    assert rows3[0]["is_trading_day"] is False
    assert rows3[0]["reason"] == "Special notice"


# ---------------------------------------------------------------------------
# Task 1.3: Isolated SQLite evidence persistence, conflicts, corrections & cache
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sqlite_conflict_persists_across_restart_and_correction_wins(tmp_path: Path) -> None:
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "conflict_restart.db")
    try:
        d_target = date(2026, 12, 29)
        # Initial verified BaoStock open row
        stats1 = await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": d_target, "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
        ])
        assert stats1["upserted"] == 1

        # Weak source cannot overwrite verified BaoStock row
        stats_weak = await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": d_target, "is_trading_day": False, "source": "akshare_sina"},
        ])
        assert stats_weak["upserted"] == 0 and stats_weak["ignored_weak"] == 1

        # Equal-tier contradicting source marks durable conflict without flipping physical bool
        stats_conf = await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": d_target, "is_trading_day": False, "source": "akshare_sina_verified"},
        ])
        assert stats_conf["conflicts_marked"] == 1
        assert stats_conf["upserted"] == 1

        # Simulate process restart with brand-new DatabaseManager & DatabaseOperations
        await db_mgr.close_async()
        db_mgr2, db_ops2 = await _make_isolated_db_ops(
            tmp_path,
            "conflict_restart.db",
            seed_instruments=False,
        )
        try:
            # Raw stored boolean preserved, reason carries conflict_blocked:
            raw_rows = await db_ops2.get_trading_calendar_records_strict("SSE", d_target, d_target)
            assert len(raw_rows) == 1
            assert raw_rows[0]["is_trading_day"] is True
            assert str(raw_rows[0]["reason"]).startswith(CALENDAR_CONFLICT_PREFIX)

            # Strict resolver still blocks across restart
            statuses = await db_ops2.resolve_trading_calendar_statuses("SSE", [d_target])
            assert statuses[d_target].status == "unknown"
            assert statuses[d_target].reason == "unresolved_calendar_conflict"
            assert statuses[d_target].conflict_blocked is True

            # Another same-tier non-correction refresh CANNOT clear the conflict
            await db_ops2.save_trading_calendar_evidence("SSE", [
                {"date": d_target, "is_trading_day": True, "source": "baostock"},
            ])
            statuses_still = await db_ops2.resolve_trading_calendar_statuses("SSE", [d_target])
            assert statuses_still[d_target].status == "unknown"
            assert statuses_still[d_target].conflict_blocked is True

            # Authoritative exchange official correction resolves conflict & updates state
            await db_ops2.save_trading_calendar_evidence("SSE", [
                {
                    "date": d_target,
                    "is_trading_day": False,
                    "source": "sse_official",
                    "reason": "Exchange special closure notice",
                    "is_correction": True,
                },
            ])
            statuses_fixed = await db_ops2.resolve_trading_calendar_statuses("SSE", [d_target])
            assert statuses_fixed[d_target].status == "closed"
            assert statuses_fixed[d_target].source == "sse_official"
            assert statuses_fixed[d_target].conflict_blocked is False

            # Lower-tier fallback later CANNOT revert the authoritative exchange correction
            revert_stats = await db_ops2.save_trading_calendar_evidence("SSE", [
                {"date": d_target, "is_trading_day": True, "source": "baostock"},
            ])
            assert revert_stats["upserted"] == 0 and revert_stats["ignored_weak"] == 1
            statuses_after = await db_ops2.resolve_trading_calendar_statuses("SSE", [d_target])
            assert statuses_after[d_target].status == "closed"
            assert statuses_after[d_target].source == "sse_official"
        finally:
            await db_mgr2.close_async()
    finally:
        await db_mgr.close_async()


@pytest.mark.asyncio
async def test_factory_gap_only_fallback_refresh_and_cache_invalidation(tmp_path: Path) -> None:
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "gap_refresh.db")
    try:
        d1, d2 = date(2026, 12, 28), date(2026, 12, 29)
        factory = DataSourceFactory(db_ops)
        factory.routing = {"calendar": {"a_stock": ["partial_official", "baostock"]}}

        partial_src = SimpleNamespace(
            name="partial_official",
            get_trading_calendar=AsyncMock(return_value=[
                {"exchange": "SSE", "date": d1, "is_trading_day": True, "source": "sse_official", "session_type": "full_day"},
            ]),
        )
        baostock_src = SimpleNamespace(
            name="baostock",
            get_trading_calendar=AsyncMock(return_value=[
                {"exchange": "SSE", "date": d2, "is_trading_day": False, "source": "baostock", "reason": "Holiday"},
            ]),
        )
        factory.sources = {"partial_official": partial_src, "baostock": baostock_src}
        factory._get_source_instance = lambda name, region=None: factory.sources.get(name)

        # Prime cache with unknown before refresh
        before = await factory.resolve_trading_calendar_statuses("SSE", [d1, d2])
        assert before[d1].is_unknown and before[d2].is_unknown

        # Refresh: partial_official covers d1 only; baostock is queried ONLY for [d2, d2]
        saved = await factory.update_trading_calendar("SSE", d1, d2)
        assert saved == 2
        partial_src.get_trading_calendar.assert_awaited_once_with("SSE", d1, d2)
        baostock_src.get_trading_calendar.assert_awaited_once_with("SSE", d2, d2)

        # Caches must be invalidated so next lookup sees refreshed states immediately
        after = await factory.resolve_trading_calendar_statuses("SSE", [d1, d2])
        assert after[d1].is_open and after[d1].source == "sse_official"
        assert after[d2].is_closed and after[d2].source == "baostock"
    finally:
        await db_mgr.close_async()


@pytest.mark.asyncio
async def test_read_failure_returns_unknown_and_is_not_cached(tmp_path: Path) -> None:
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "read_err.db")
    try:
        d1 = date(2026, 12, 24)
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": d1, "is_trading_day": True, "session_type": "half_day", "source": "hkex_official"},
        ])
        factory = DataSourceFactory(db_ops)

        orig_strict = db_ops.get_trading_calendar_records_strict
        db_ops.get_trading_calendar_records_strict = AsyncMock(side_effect=RuntimeError("disk io error"))
        failed = await factory.resolve_trading_calendar_statuses("HKEX", [d1])
        assert failed[d1].status == "unknown"
        assert failed[d1].reason == "calendar_read_failed"

        # Recover DB read: transient error was NOT cached as closed/unknown
        db_ops.get_trading_calendar_records_strict = orig_strict
        recovered = await factory.resolve_trading_calendar_statuses("HKEX", [d1])
        assert recovered[d1].status == "open"
        assert recovered[d1].is_half_day is True
    finally:
        await db_mgr.close_async()


# ---------------------------------------------------------------------------
# Task 2.1, 2.2 & 3.1: Admission before coverage, SQLite replay, CDC & bypass
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_source_factory_gates_before_coverage_and_falls_back(tmp_path: Path) -> None:
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "factory_fallback.db")
    try:
        d_half = date(2026, 12, 24)
        d_xmas = date(2026, 12, 25)
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": d_half, "is_trading_day": True, "session_type": "half_day", "source": "hkex_official"},
            {"date": d_xmas, "is_trading_day": False, "reason": "Christmas Day", "source": "hkex_official"},
        ])

        factory = DataSourceFactory(db_ops)
        factory.routing = {
            "daily": {"HKEX": {"stock": ["primary_bad", "backup_mixed"]}},
            "daily_behavior": {"default": {"stock": {"require_end_date_coverage": True}}},
        }
        # Primary returns ONLY a closed-day bar (2026-12-25) -> rejected BEFORE coverage, triggers backup
        primary_bad = SimpleNamespace(
            name="primary_bad",
            get_daily_data=AsyncMock(return_value=[_bar("00700.HK", datetime(2026, 12, 25))]),
        )
        # Backup returns mixed half-day (open) + closed-day bar -> only 2026-12-24 admitted
        backup_mixed = SimpleNamespace(
            name="backup_mixed",
            get_daily_data=AsyncMock(return_value=[
                _bar("00700.HK", datetime(2026, 12, 24), close=400.0),
                _bar("00700.HK", datetime(2026, 12, 25), close=401.0),
            ]),
        )
        factory.sources = {"primary_bad": primary_bad, "backup_mixed": backup_mixed}
        factory._get_daily_source_chain = lambda ex, it: [primary_bad, backup_mixed]

        rows = await factory.get_daily_data(
            "HKEX",
            "00700.HK",
            "00700",
            datetime(2026, 12, 24, 0, 0),
            datetime(2026, 12, 25, 23, 59),
            instrument_type="stock",
        )
        assert len(rows) == 1
        assert normalize_exchange_local_date(rows[0]["time"], "HKEX") == d_half
        backup_mixed.get_daily_data.assert_awaited_once()
        assert factory.last_daily_data_diagnostic["calendar_filter"]["rejected_closed"] == 1
    finally:
        await db_mgr.close_async()


@pytest.mark.asyncio
async def test_sqlite_replay_hkex_half_day_closed_unknown_conflict_early_gap_and_cdc(tmp_path: Path) -> None:
    """Task 3.1 full isolated SQLite replay with CDC & idempotent refresh retry."""
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "replay_full.db")
    try:
        # 1. Seed calendar:
        #    HKEX 2026-12-24 = half_day (open), 2026-12-25 = closed,
        #    2026-12-26 = missing (unknown), 2026-12-29 = conflict_blocked (unknown),
        #    2001-01-02 = early-history missing (unknown),
        #    SSE 2026-12-25 = baostock open (cross-market independence)
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": date(2026, 12, 24), "is_trading_day": True, "session_type": "half_day", "source": "hkex_official"},
            {"date": date(2026, 12, 25), "is_trading_day": False, "reason": "Christmas Day", "source": "hkex_official"},
            {"date": date(2026, 12, 29), "is_trading_day": True, "source": "verified_complete_open_list"},
        ])
        # Trigger conflict on HKEX 2026-12-29 via equal-tier contradicting source
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": date(2026, 12, 29), "is_trading_day": False, "source": "verified_complete_open_list", "reason": "conflicting"},
        ])
        # Actually use two distinct equal-tier sources on SSE 2026-12-29 to verify conflict persistence too
        await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": date(2026, 12, 25), "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
            {"date": date(2026, 12, 29), "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
        ])
        await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": date(2026, 12, 29), "is_trading_day": False, "source": "akshare_sina_verified"},
        ])

        # 2. Pre-seed an existing historical row on HKEX 2026-12-25 (must NOT be overwritten OR deleted!)
        seed_ok = await db_ops.save_daily_data(
            [_bar("00700.HK", datetime(2026, 12, 25), close=99.0)],
            enforce_trading_calendar=False,
        )
        assert seed_ok is True

        # Snapshot CDC count before gated replay
        async with db_ops.get_async_session() as session:
            cdc_before = len((await session.execute(select(DataChangeLogDB))).scalars().all())
        assert cdc_before == 1

        # 3. Replay mixed cross-market batch through write owner with calendar guard enabled
        mixed_batch = [
            _bar("00700.HK", datetime(2026, 12, 24), close=400.0),  # half-day open -> ADMIT
            _bar("00700.HK", datetime(2026, 12, 25), close=888.0),  # closed (existing=99.0) -> REJECT
            _bar("00700.HK", datetime(2026, 12, 26), close=402.0),  # missing calendar -> REJECT
            _bar("00700.HK", datetime(2001, 1, 2), close=5.0),      # early-history gap -> REJECT
            _bar("600000.SH", datetime(2026, 12, 25), close=10.5),  # SSE open -> ADMIT
            _bar("600000.SH", datetime(2026, 12, 29), close=10.8),  # SSE conflict_blocked -> REJECT
        ]
        stats = await db_ops.save_daily_quotes(
            mixed_batch,
            return_stats=True,
            enforce_trading_calendar=True,
        )
        assert stats["inserted"] == 2
        assert stats["changed"] == 0
        assert stats["calendar_rejected"] == 4
        assert stats["changelog_written"] == 2

        async with db_ops.get_async_session() as session:
            stored = {
                (r.instrument_id, r.time.date()): r.close
                for r in (await session.execute(select(DailyQuoteDB))).scalars().all()
            }
            cdc_rows = (await session.execute(select(DataChangeLogDB))).scalars().all()

        # Verify exact DB state:
        # - half-day HKEX 2026-12-24 admitted
        assert stored[("00700.HK", date(2026, 12, 24))] == 400.0
        # - closed HKEX 2026-12-25 preserved at 99.0 (NOT overwritten to 888.0, NOT deleted)
        assert stored[("00700.HK", date(2026, 12, 25))] == 99.0
        # - missing / early-history / conflict dates NOT inserted
        assert ("00700.HK", date(2026, 12, 26)) not in stored
        assert ("00700.HK", date(2001, 1, 2)) not in stored
        assert ("600000.SH", date(2026, 12, 29)) not in stored
        # - cross-market SSE 2026-12-25 admitted
        assert stored[("600000.SH", date(2026, 12, 25))] == 10.5
        # - CDC has ONLY the original seed + 2 admitted bars (0 CDC for rejected bars)
        assert len(cdc_rows) == 3

        # 4. Refresh HKEX 2026-12-26 with verified evidence, then retry mixed batch idempotently
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": date(2026, 12, 26), "is_trading_day": True, "session_type": "full_day", "source": "hkex_official"},
        ])
        retry_stats = await db_ops.save_daily_quotes(
            mixed_batch,
            return_stats=True,
            enforce_trading_calendar=True,
        )
        assert retry_stats["inserted"] == 1
        assert retry_stats["unchanged"] == 2  # 2026-12-24 HKEX + 2026-12-25 SSE unchanged, no duplicates
        assert retry_stats["changed"] == 0
        assert retry_stats["calendar_rejected"] == 3
        assert retry_stats["changelog_written"] == 1
    finally:
        await db_mgr.close_async()


@pytest.mark.asyncio
async def test_bypass_single_instrument_download_and_gap_fill_enforce_calendar(tmp_path: Path) -> None:
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "bypass_gap.db")
    try:
        d_open = date(2026, 12, 24)
        d_closed = date(2026, 12, 25)
        d_unknown = date(2026, 12, 26)
        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": d_open, "is_trading_day": True, "session_type": "half_day", "source": "hkex_official"},
            {"date": d_closed, "is_trading_day": False, "source": "hkex_official"},
        ])

        dm = DataManager.__new__(DataManager)
        dm.db_ops = db_ops
        factory = DataSourceFactory(db_ops)
        direct_source = SimpleNamespace(
            name="direct_bypass",
            get_daily_data=AsyncMock(return_value=[
                _bar("00700.HK", datetime(2026, 12, 24), close=400.0),
                _bar("00700.HK", datetime(2026, 12, 25), close=401.0),
                _bar("00700.HK", datetime(2026, 12, 26), close=402.0),
            ]),
        )
        factory.get_primary_source = lambda _ex: direct_source
        dm.source_factory = factory

        # Direct bypass entry (download_single_instrument_data) spans [24..26] where 26 is unknown:
        # Must admit ONLY 2026-12-24, reject 25 & 26, and return False because 26 is unknown!
        ok = await dm.download_single_instrument_data(
            "00700.HK",
            {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "stock"},
            d_open,
            d_unknown,
        )
        assert ok is False
        async with db_ops.get_async_session() as session:
            saved_dates = [r.time.date() for r in (await session.execute(select(DailyQuoteDB))).scalars().all()]
        assert saved_dates == [d_open]

        # Now test with range [24..25] (no unknown required dates): 24 already saved, 25 verified closed -> True
        ok_clean = await dm.download_single_instrument_data(
            "00700.HK",
            {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "stock"},
            d_open,
            d_closed,
        )
        assert ok_clean is True

        # Gap fill targeting unknown date 2026-12-26 -> must fail closed and persist 0 rows
        dm.db_ops.get_instrument_info = AsyncMock(return_value={
            "instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "stock",
        })
        dm._clip_gap_range_for_repair = AsyncMock(return_value=(d_unknown, d_unknown, None))
        factory.get_daily_data = AsyncMock(return_value=[_bar("00700.HK", datetime(2026, 12, 26), close=402.0)])
        gap = DataGapInfo(
            instrument_id="00700.HK",
            symbol="00700",
            exchange="HKEX",
            gap_start=d_unknown,
            gap_end=d_unknown,
            gap_days=1,
            gap_type="missing_data",
            severity="medium",
            recommendation="fill gap",
            missing_dates=[d_unknown],
            instrument_type="stock",
        )
        filled = await dm._fill_single_gap(gap)
        assert filled is False
        async with db_ops.get_async_session() as session:
            saved_dates_after = [r.time.date() for r in (await session.execute(select(DailyQuoteDB))).scalars().all()]
        assert saved_dates_after == [d_open]
    finally:
        await db_mgr.close_async()


@pytest.mark.asyncio
async def test_daily_update_required_vs_expanded_window_and_cross_market_independence(tmp_path: Path) -> None:
    """Task 2.2: Precheck-disabled DataManager.update_daily_data still enforces calendar,
    distinguishes closed vs unknown, lets other markets proceed, and does not block on
    incidental unknown dates inside expanded overlap fetch windows."""
    db_mgr, db_ops = await _make_isolated_db_ops(tmp_path, "daily_update_guard.db")
    try:
        d_overlap = date(2026, 12, 23)  # unknown incidental overlap date
        d_half = date(2026, 12, 24)     # HKEX half-day (open), SSE open
        d_xmas = date(2026, 12, 25)     # SSE open, HKEX closed
        d_unk = date(2026, 12, 26)      # SSE open, HKEX unknown

        await db_ops.save_trading_calendar_evidence("HKEX", [
            {"date": d_half, "is_trading_day": True, "session_type": "half_day", "source": "hkex_official"},
            {"date": d_xmas, "is_trading_day": False, "reason": "Christmas Day", "source": "hkex_official"},
        ])
        await db_ops.save_trading_calendar_evidence("SSE", [
            {"date": d_half, "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
            {"date": d_xmas, "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
            {"date": d_unk, "is_trading_day": True, "session_type": "full_day", "source": "baostock"},
        ])

        dm = DataManager.__new__(DataManager)
        dm.db_ops = db_ops
        dm.data_config = {"instrument_types": ["stock"]}
        dm.progress = DownloadProgress()
        dm.source_factory = DataSourceFactory(db_ops)
        dm.generate_daily_update_report = AsyncMock(return_value={"status": "mocked"})
        dm._maybe_sync_instrument_master_before_daily_update = AsyncMock(return_value={"status": "skipped"})
        dm._get_daily_update_catchup_config = lambda: {"enabled": False, "sample_limit": 10}
        dm._get_daily_update_unresolved_retry_config = lambda: {"enabled": False, "exchanges": []}
        dm._empty_official_retry_stats = lambda: {"attempted": 0}
        dm._resolve_a_share_previous_trading_day = AsyncMock(return_value=d_half)
        dm._batch_sync_adjustment_factors = AsyncMock(return_value={})

        inst_by_ex = {
            "HKEX": [{"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "stock", "trading_status": 1}],
            "SSE": [{"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE", "type": "stock", "trading_status": 1}],
        }
        db_ops.get_active_instruments = AsyncMock(side_effect=lambda ex, **_kw: inst_by_ex.get(ex, []))
        db_ops.get_latest_quote_date = AsyncMock(return_value=None)

        # Case 1: HKEX half-day (2026-12-24) with expanded fetch returning incidental unknown 2026-12-23 + open 2026-12-24
        dm._resolve_daily_update_fetch_window = lambda **_kw: {
            "fetch_start_date": d_overlap,
            "reason": "regular",
        }
        dm.source_factory.get_daily_data = AsyncMock(return_value=[
            _bar("00700.HK", datetime(2026, 12, 23), close=399.0),  # incidental unknown -> rejected
            _bar("00700.HK", datetime(2026, 12, 24), close=400.0),  # required half-day open -> admitted
        ])
        res_half = await dm.update_daily_data(exchanges=["HKEX"], target_date=d_half, run_factor_audit=False)
        assert res_half["success_count"] == 1
        assert res_half["failure_count"] == 0
        assert res_half["calendar_blockers"] == []  # incidental unknown did NOT block required date
        assert res_half["exchange_stats"]["HKEX"]["calendar_session_type"] == "half_day"
        assert res_half["integrity_stats"]["calendar_rejected_bars"] == 1
        assert res_half["total_quotes_added"] == 1

        # Case 2: 2026-12-25 across SSE (open) and HKEX (closed) -> SSE runs, HKEX normal calendar skip
        dm._resolve_daily_update_fetch_window = lambda **_kw: {"fetch_start_date": d_xmas, "reason": "regular"}
        dm.source_factory.get_daily_data = AsyncMock(return_value=[
            _bar("600000.SH", datetime(2026, 12, 25), close=10.5),
        ])
        res_xmas = await dm.update_daily_data(exchanges=["SSE", "HKEX"], target_date=d_xmas, run_factor_audit=False)
        assert res_xmas["success_count"] == 1
        assert res_xmas["failure_count"] == 0
        assert res_xmas["calendar_closed_exchanges"] == ["HKEX"]
        assert res_xmas["calendar_unknown_exchanges"] == []

        # Case 3: 2026-12-26 across SSE (open) and HKEX (unknown) -> SSE proceeds, HKEX blocked with reason
        dm._resolve_daily_update_fetch_window = lambda **_kw: {"fetch_start_date": d_unk, "reason": "regular"}
        dm.source_factory.get_daily_data = AsyncMock(return_value=[
            _bar("600000.SH", datetime(2026, 12, 26), close=10.6),
        ])
        res_unk = await dm.update_daily_data(exchanges=["SSE", "HKEX"], target_date=d_unk, run_factor_audit=False)
        assert res_unk["success_count"] == 1
        assert res_unk["calendar_unknown_exchanges"] == ["HKEX"]
        assert res_unk["integrity_stats"]["calendar_unknown"] == 1
        assert res_unk["calendar_blockers"][0]["exchange"] == "HKEX"
        assert res_unk["calendar_blockers"][0]["date"] == "2026-12-26"
        assert res_unk["calendar_blockers"][0]["reason"] == "missing_calendar_record"

        # Case 4: Unknown required date on SSE MUST NOT advance SSE operational watermark successful_through
        d_sse_unk = date(2026, 12, 28)
        res_sse_unk = await dm.update_daily_data(exchanges=["SSE"], target_date=d_sse_unk, run_factor_audit=False)
        assert res_sse_unk["calendar_unknown_exchanges"] == ["SSE"]
        wm = res_sse_unk.get("quote_composite_watermark") or {}
        assert wm.get("status") == "partial"
        assert "SSE:calendar_unknown" in (wm.get("metadata") or {}).get("failure_reasons", [])
        sse_wm = await db_ops.get_operational_watermark("a_share_quote_baostock_sina:SSE")
        assert sse_wm is not None
        assert sse_wm.get("last_successful_through") != d_sse_unk
    finally:
        await db_mgr.close_async()


def test_assess_required_calendar_dates_preserves_blockers_before_open_filtering() -> None:
    d1, d2, d3 = date(2026, 12, 24), date(2026, 12, 25), date(2026, 12, 26)
    statuses = {
        d1: resolve_calendar_row_status("HKEX", d1, {"is_trading_day": True, "session_type": "half_day", "source": "hkex_official"}),
        d2: resolve_calendar_row_status("HKEX", d2, {"is_trading_day": False, "source": "hkex_official"}),
        d3: resolve_calendar_row_status("HKEX", d3, None),
    }
    assessment = assess_required_calendar_dates("HKEX", [d1, d2, d3], statuses)
    assert assessment.open_dates == (d1,)
    assert assessment.half_day_dates == (d1,)
    assert assessment.closed_dates == (d2,)
    assert assessment.unknown_dates == (d3,)
    assert assessment.has_calendar_blocker is True
    assert assessment.can_advance_watermark is False
    assert assessment.blockers[0]["reason"] == "missing_calendar_record"
