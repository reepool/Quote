"""Offline golden financial invariant contract test suite.

Verifies the five non-negotiable financial invariants offline (zero network,
temporary SQLite databases strictly under ``tmp_path`` / ``data/QuoteBak``):
1. Adjustment factors & return semantics (forward/backward + official
   reference-price & original shareholder-return backtest modes 13e0d6bb/13e1d833).
2. Financial point-in-time (PIT) ``available_at`` truncation (no look-ahead).
3. Three-state equity trading calendar admission (open/closed/unknown,
   ``conflict_blocked:``, rejection of heuristic/non-authoritative sources).
4. Delisting / suspension point-in-time universe filtering & boundary guards.
5. Canonical instrument code normalization & exchange mapping consistency.
"""

from __future__ import annotations

from datetime import date, datetime

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from database.models import Base, DailyQuoteDB, InstrumentDB
from database.operations import DatabaseOperations
from research.backtest_data.financial_store import FinancialVintageStore
from utils.adjustment import AdjustmentEngine
from utils.code_utils import (
    code_converter,
    convert_to_database_format,
    convert_to_standard_format,
    is_valid_database_format,
    is_valid_standard_format,
)
from utils.equity_trading_calendar import (
    CALENDAR_CONFLICT_PREFIX,
    assess_required_calendar_dates,
    filter_daily_quotes_by_calendar,
    merge_calendar_evidence_records,
    resolve_calendar_row_status,
)
from utils.exchange_utils import (
    exchange_mapper,
    get_exchanges_from_region,
    get_region_from_exchange,
    normalize_supported_exchanges,
)

pytestmark = pytest.mark.golden


# ---------------------------------------------------------------------------
# 1. Adjustment factors & shareholder-return semantics
# ---------------------------------------------------------------------------


class TestGoldenAdjustmentFactors:
    """AdjustmentEngine forward/backward and official reference-price invariants."""

    def test_forward_and_backward_adjust_preserve_return_ratio(self):
        quotes = [
            {"time": "2024-06-13", "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 1000},
            {"time": "2024-06-14", "open": 9.0, "high": 9.0, "low": 9.0, "close": 9.0, "volume": 1000},
        ]
        # Pure cash dividend of 1.0 RMB on 2024-06-14 -> factor = 10 / 9
        cum = round(10.0 / 9.0, 6)
        factors = [
            {"ex_date": "2024-06-14", "factor": cum, "cumulative_factor": cum},
        ]

        qfq = AdjustmentEngine.forward_adjust(quotes, factors)
        hfq = AdjustmentEngine.backward_adjust(quotes, factors)

        # Economic return across a pure ex-dividend price drop must be 0%.
        assert qfq[0]["close"] == pytest.approx(qfq[1]["close"], abs=1e-3)
        assert qfq[1]["close"] == pytest.approx(9.0, abs=1e-3)
        assert hfq[0]["close"] == pytest.approx(hfq[1]["close"], abs=1e-3)
        assert hfq[0]["close"] == pytest.approx(10.0, abs=1e-3)
        # Forward factor inversely scales volume to preserve notional turnover.
        assert qfq[0]["volume"] * qfq[0]["close"] == pytest.approx(
            quotes[0]["volume"] * quotes[0]["close"], rel=1e-2
        )

    def test_shareholder_return_mode_neutralizes_official_reference_price_factor(self):
        quotes = [
            {"time": "2024-05-09", "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 1000},
            {"time": "2024-05-10", "open": 8.0, "high": 8.0, "low": 8.0, "close": 8.0, "volume": 1000},
            {"time": "2024-05-13", "open": 7.2, "high": 7.2, "low": 7.2, "close": 7.2, "volume": 1000},
        ]
        # Event 1: non-shareholder official reference-price adjustment (1.25x)
        # Event 2: ordinary shareholder cash dividend (1.10x) -> raw cum = 1.375
        factors = [
            {
                "ex_date": "2024-05-10",
                "factor": 1.25,
                "cumulative_factor": 1.25,
                "factor_basis": "official_reference_price",
            },
            {
                "ex_date": "2024-05-13",
                "factor": 1.10,
                "cumulative_factor": 1.375,
                "factor_basis": "dividend",
            },
        ]

        converted = AdjustmentEngine.to_original_shareholder_return_factors(factors)
        assert converted[0]["factor"] == pytest.approx(1.0)
        assert converted[0]["original_factor"] == pytest.approx(1.25)
        assert converted[0]["cumulative_factor"] == pytest.approx(1.0)
        assert converted[1]["cumulative_factor"] == pytest.approx(1.10)

        # Standard backward adjustment retains both events (1.375x).
        hfq_raw = AdjustmentEngine.backward_adjust(quotes, factors)
        assert hfq_raw[-1]["factor"] == pytest.approx(1.375, abs=1e-5)

        # Original shareholder-return backtest mode removes the 1.25x dilution factor.
        hfq_holder = AdjustmentEngine.backward_adjust(
            quotes,
            factors,
            exclude_reference_price_adjustments=True,
        )
        assert hfq_holder[0]["factor"] == pytest.approx(1.0, abs=1e-5)
        assert hfq_holder[1]["factor"] == pytest.approx(1.0, abs=1e-5)
        assert hfq_holder[2]["factor"] == pytest.approx(1.10, abs=1e-5)
        assert hfq_holder[1]["close"] == pytest.approx(8.0, abs=1e-4)

        # Input list must not be mutated.
        assert factors[0]["factor"] == pytest.approx(1.25)

    def test_shareholder_return_batch_conversion_isolates_instruments(self):
        mixed_factors = [
            {
                "instrument_id": "000001.SZ",
                "ex_date": "2024-03-01",
                "factor": 2.0,
                "cumulative_factor": 2.0,
                "factor_basis": "official_reference_price",
            },
            {
                "instrument_id": "600000.SH",
                "ex_date": "2024-03-02",
                "factor": 1.1,
                "cumulative_factor": 1.1,
                "factor_basis": "dividend",
            },
        ]

        converted = AdjustmentEngine.to_original_shareholder_return_factors(mixed_factors)
        assert converted[0]["instrument_id"] == "000001.SZ"
        assert converted[0]["cumulative_factor"] == pytest.approx(1.0)
        # 600000.SH must NOT be divided by 000001.SZ's 2.0x reference-price factor.
        assert converted[1]["instrument_id"] == "600000.SH"
        assert converted[1]["cumulative_factor"] == pytest.approx(1.1)


# ---------------------------------------------------------------------------
# 2. Financial PIT available_at truncation (anti-look-ahead)
# ---------------------------------------------------------------------------


class TestGoldenFinancialPitAvailability:
    """FinancialVintageStore point-in-time cutoff strictly prevents future leakage."""

    def test_pit_resolution_truncates_future_filings_and_revisions(self, tmp_path):
        store = FinancialVintageStore(tmp_path / "golden_financial_pit.db")
        store.initialize()

        store.append_filing(
            {
                "source_file_id": "file-2023-ar-v1",
                "filing_id": "filing-2023-ar",
                "instrument_id": "000001.SZ",
                "exchange": "SZSE",
                "report_period": "2023-12-31",
                "report_type": "annual",
                "published_at": "2024-03-20T18:00:00+08:00",
                "available_at": "2024-03-20T18:00:00+08:00",
                "availability_quality": "actual_publication_timestamp",
                "source": "cninfo",
                "source_mode": "official",
                "source_profile": "cninfo_xbrl",
            }
        )
        store.append_parse_revision(
            {
                "parse_revision_id": "parse-v1",
                "source_file_id": "file-2023-ar-v1",
                "parser_version": "v1",
                "parsed_available_at": "2024-03-20T18:00:00+08:00",
            },
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period": "2023-12-31",
                    "report_type": "annual",
                    "statement_family": "income",
                    "fact_name": "revenue",
                    "canonical_fact_name": "revenue",
                    "unit": "CNY",
                    "fact_value": 100.0,
                    "period_start": "2023-01-01",
                    "period_end": "2023-12-31",
                    "available_at": "2024-03-20T18:00:00+08:00",
                }
            ],
        )

        # Before available_at: report period has ended, but filing is NOT yet known.
        before = store.resolve_facts(
            instrument_id="000001.SZ",
            known_at="2024-03-20T17:59:59+08:00",
            report_period="2023-12-31",
            fact_name="revenue",
        )
        assert before["items"] == []

        # Exactly at available_at: filing becomes visible.
        at_release = store.resolve_facts(
            instrument_id="000001.SZ",
            known_at="2024-03-20T18:00:00+08:00",
            report_period="2023-12-31",
            fact_name="revenue",
        )
        assert len(at_release["items"]) == 1
        assert at_release["items"][0]["fact_value"] == pytest.approx(100.0)

        # Restated filing published later must NOT leak back to earlier as_of dates.
        store.append_filing(
            {
                "source_file_id": "file-2023-ar-v2",
                "filing_id": "filing-2023-ar",
                "instrument_id": "000001.SZ",
                "exchange": "SZSE",
                "report_period": "2023-12-31",
                "report_type": "annual",
                "published_at": "2024-05-10T18:00:00+08:00",
                "available_at": "2024-05-10T18:00:00+08:00",
                "availability_quality": "actual_publication_timestamp",
                "source": "cninfo",
                "source_mode": "official",
                "source_profile": "cninfo_xbrl",
            }
        )
        store.append_parse_revision(
            {
                "parse_revision_id": "parse-v2",
                "source_file_id": "file-2023-ar-v2",
                "parser_version": "v1",
                "parsed_available_at": "2024-05-10T18:00:00+08:00",
            },
            [
                {
                    "instrument_id": "000001.SZ",
                    "report_period": "2023-12-31",
                    "report_type": "annual",
                    "statement_family": "income",
                    "fact_name": "revenue",
                    "canonical_fact_name": "revenue",
                    "unit": "CNY",
                    "fact_value": 95.0,
                    "period_start": "2023-01-01",
                    "period_end": "2023-12-31",
                    "available_at": "2024-05-10T18:00:00+08:00",
                }
            ],
        )
        store.append_relationship(
            {
                "decision_id": "rel-v1-v2",
                "predecessor_source_file_id": "file-2023-ar-v1",
                "successor_source_file_id": "file-2023-ar-v2",
                "relation_type": "correction",
                "status": "confirmed",
                "decision_available_at": "2024-05-10T18:00:00+08:00",
                "source_profile": "cninfo_xbrl",
            }
        )

        # In April, only the original 100.0 value was known.
        in_april = store.resolve_facts(
            instrument_id="000001.SZ",
            known_at="2024-04-15T12:00:00+08:00",
            report_period="2023-12-31",
            fact_name="revenue",
        )
        assert len(in_april["items"]) == 1
        assert in_april["items"][0]["fact_value"] == pytest.approx(100.0)

        # After the May correction, only the corrected 95.0 value is active.
        after_correction = store.resolve_facts(
            instrument_id="000001.SZ",
            known_at="2024-05-11T09:00:00+08:00",
            report_period="2023-12-31",
            fact_name="revenue",
        )
        assert len(after_correction["items"]) == 1
        assert after_correction["items"][0]["fact_value"] == pytest.approx(95.0)


# ---------------------------------------------------------------------------
# 3. Three-state equity trading calendar admission
# ---------------------------------------------------------------------------


class TestGoldenEquityTradingCalendar:
    """Three-state open/closed/unknown calendar rules and conflict blocking."""

    def test_three_state_resolution_rejects_heuristic_and_conflict_blocked(self):
        d = date(2024, 1, 2)

        assert resolve_calendar_row_status(
            "SSE", d, {"is_trading_day": True, "source": "exchange_official"}
        ).status == "open"
        assert resolve_calendar_row_status(
            "SSE", d, {"is_trading_day": False, "source": "baostock"}
        ).status == "closed"
        assert resolve_calendar_row_status("SSE", d, None).status == "unknown"

        # Heuristic / unqualified sources MUST stay unknown.
        heuristic = resolve_calendar_row_status(
            "SSE", d, {"is_trading_day": True, "source": "weekday_heuristic"}
        )
        assert heuristic.status == "unknown"
        assert heuristic.reason == "unqualified_calendar_source"

        # Durable conflict_blocked: ALWAYS blocks strict admission.
        blocked = resolve_calendar_row_status(
            "SSE",
            d,
            {
                "is_trading_day": True,
                "source": "baostock",
                "reason": f"{CALENDAR_CONFLICT_PREFIX}baostock=open|akshare_sina_verified=closed",
            },
        )
        assert blocked.status == "unknown"
        assert blocked.conflict_blocked is True

    def test_merge_marks_equal_tier_conflict_and_blocks_weak_overwrite(self):
        d = date(2024, 5, 1)
        existing = {
            d: {
                "is_trading_day": True,
                "source": "baostock",
                "session_type": "full_day",
                "reason": None,
            }
        }

        # Weak heuristic source is ignored.
        rows_weak, stats_weak = merge_calendar_evidence_records(
            "SSE",
            existing,
            [{"date": d, "is_trading_day": False, "source": "akshare_local_holidays"}],
        )
        assert rows_weak == []
        assert stats_weak["ignored_weak"] == 1

        # Equal-tier conflict preserves stored bool and sets conflict_blocked:.
        rows_conflict, stats_conflict = merge_calendar_evidence_records(
            "SSE",
            existing,
            [{"date": d, "is_trading_day": False, "source": "akshare_sina_verified"}],
        )
        assert stats_conflict["conflicts_marked"] == 1
        assert rows_conflict[0]["is_trading_day"] is True
        assert rows_conflict[0]["reason"].startswith(CALENDAR_CONFLICT_PREFIX)

        # Quote admission rejects closed and unknown rows, admitting only open.
        statuses = {
            date(2024, 1, 2): resolve_calendar_row_status(
                "SSE", date(2024, 1, 2), {"is_trading_day": True, "source": "exchange_official"}
            ),
            date(2024, 1, 1): resolve_calendar_row_status(
                "SSE", date(2024, 1, 1), {"is_trading_day": False, "source": "exchange_official"}
            ),
            date(2024, 1, 3): resolve_calendar_row_status(
                "SSE", date(2024, 1, 3), {"is_trading_day": True, "source": "weekday_heuristic"}
            ),
        }
        quotes = [
            {"instrument_id": "600000.SH", "time": "2024-01-01"},
            {"instrument_id": "600000.SH", "time": "2024-01-02"},
            {"instrument_id": "600000.SH", "time": "2024-01-03"},
        ]
        filtered = filter_daily_quotes_by_calendar(
            quotes,
            statuses_by_exchange={"SSE": statuses},
        )
        assert [row["time"] for row in filtered.admitted] == ["2024-01-02"]
        assert filtered.closed_dates == [date(2024, 1, 1)]
        assert filtered.unknown_dates == [date(2024, 1, 3)]

        assessment = assess_required_calendar_dates("SSE", list(statuses.keys()), statuses)
        assert assessment.has_calendar_blocker is True
        assert assessment.can_advance_watermark is False


# ---------------------------------------------------------------------------
# 4. Delisting / suspension point-in-time universe filtering
# ---------------------------------------------------------------------------


class TestGoldenDelistingAndSuspensionFiltering:
    """Universe and daily coverage enforce listed_date/delisted_date/tradestatus boundaries."""

    @pytest.mark.asyncio
    async def test_pit_coverage_and_delisted_lifecycle_bounds(self, tmp_path):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'golden_universe.db'}"
        )
        try:
            async with engine.begin() as conn:
                await conn.execute(text("PRAGMA synchronous=OFF"))
                await conn.execute(text("PRAGMA journal_mode=MEMORY"))
                await conn.run_sync(
                    lambda sync_conn: Base.metadata.create_all(
                        sync_conn,
                        tables=[InstrumentDB.__table__, DailyQuoteDB.__table__],
                    )
                )
                await conn.execute(
                    InstrumentDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "000001.SZ",
                            "symbol": "000001",
                            "name": "正常交易",
                            "exchange": "SZSE",
                            "type": "stock",
                            "currency": "CNY",
                            "listed_date": datetime(2020, 1, 1),
                            "delisted_date": None,
                            "status": "active",
                            "is_active": True,
                            "trading_status": 1,
                        },
                        {
                            "instrument_id": "000002.SZ",
                            "symbol": "000002",
                            "name": "已退市",
                            "exchange": "SZSE",
                            "type": "stock",
                            "currency": "CNY",
                            "listed_date": datetime(2015, 1, 1),
                            "delisted_date": datetime(2024, 3, 1),
                            "status": "delisted",
                            "is_active": False,
                            "trading_status": 0,
                        },
                        {
                            "instrument_id": "000003.SZ",
                            "symbol": "000003",
                            "name": "未来上市",
                            "exchange": "SZSE",
                            "type": "stock",
                            "currency": "CNY",
                            "listed_date": datetime(2024, 6, 1),
                            "delisted_date": None,
                            "status": "active",
                            "is_active": True,
                            "trading_status": 1,
                        },
                        {
                            "instrument_id": "000004.SZ",
                            "symbol": "000004",
                            "name": "停牌股",
                            "exchange": "SZSE",
                            "type": "stock",
                            "currency": "CNY",
                            "listed_date": datetime(2021, 1, 1),
                            "delisted_date": None,
                            "status": "suspended",
                            "is_active": True,
                            "trading_status": 0,
                        },
                    ],
                )
                await conn.execute(
                    DailyQuoteDB.__table__.insert(),
                    [
                        {
                            "time": datetime(2024, 2, 1),
                            "instrument_id": "000001.SZ",
                            "open": 10.0,
                            "high": 10.2,
                            "low": 9.9,
                            "close": 10.1,
                            "volume": 1000,
                            "amount": 10100.0,
                            "tradestatus": 1,
                            "factor": 1.0,
                        },
                        {
                            "time": datetime(2024, 2, 1),
                            "instrument_id": "000002.SZ",
                            "open": 1.0,
                            "high": 1.0,
                            "low": 0.9,
                            "close": 0.95,
                            "volume": 500,
                            "amount": 475.0,
                            "tradestatus": 1,
                            "factor": 1.0,
                        },
                        {
                            "time": datetime(2024, 4, 1),
                            "instrument_id": "000001.SZ",
                            "open": 10.5,
                            "high": 10.8,
                            "low": 10.4,
                            "close": 10.7,
                            "volume": 1100,
                            "amount": 11770.0,
                            "tradestatus": 1,
                            "factor": 1.0,
                        },
                    ],
                )

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            ops = DatabaseOperations(auto_initialize=False)
            ops.get_async_session = sessions

            # Before 2024-03-01 delisting: 000001, 000002, 000004 are listed (not 000003).
            feb_cov = await ops.get_daily_coverage(date(2024, 2, 1), exchange="SZSE")
            assert feb_cov["listed_count"] == 3
            assert feb_cov["quoted_count"] == 2

            # After 2024-03-01 delisting (before 2024-06-01 IPO): only 000001 & 000004.
            apr_cov = await ops.get_daily_coverage(date(2024, 4, 1), exchange="SZSE")
            assert apr_cov["listed_count"] == 2
            assert apr_cov["quoted_count"] == 1

            # tradable_only excludes both delisted and suspended instruments.
            tradable = await ops.get_active_instruments(
                exchange="SZSE", tradable_only=True
            )
            tradable_ids = {row["instrument_id"] for row in tradable}
            assert "000001.SZ" in tradable_ids
            assert "000002.SZ" not in tradable_ids
            assert "000004.SZ" not in tradable_ids

            # Defensively enforce delisted status invariant on expired delisted_date.
            fake_record = type(
                "Rec",
                (),
                {
                    "delisted_date": date(2020, 1, 1),
                    "is_active": True,
                    "status": "active",
                    "trading_status": 1,
                },
            )()
            DatabaseOperations._apply_delisted_status(fake_record)
            assert fake_record.status == "delisted"
            assert fake_record.is_active is False
            assert fake_record.trading_status == 0
        finally:
            await engine.dispose()


# ---------------------------------------------------------------------------
# 5. Canonical instrument code normalization & exchange mapping
# ---------------------------------------------------------------------------


class TestGoldenCodeAndExchangeNormalization:
    """Round-trip consistency across standard/database instrument formats and regions."""

    @pytest.mark.parametrize(
        ("standard", "database", "exchange", "symbol"),
        [
            ("000001.SZSE", "000001.SZ", "SZSE", "000001"),
            ("600000.SSE", "600000.SH", "SSE", "600000"),
            ("830799.BSE", "830799.BJ", "BSE", "830799"),
            ("00700.HKEX", "00700.HK", "HKEX", "00700"),
        ],
    )
    def test_code_format_roundtrip(self, standard, database, exchange, symbol):
        assert convert_to_database_format(standard) == database
        assert convert_to_standard_format(database) == standard
        assert code_converter.extract_symbol(database) == symbol
        assert code_converter.extract_exchange(standard) == exchange
        assert is_valid_database_format(database) is True

    def test_standard_format_validation_and_exchange_region_consistency(self):
        assert is_valid_standard_format("000001.SZSE") is True
        assert is_valid_standard_format("600000.SSE") is True
        assert is_valid_standard_format("830799.BSE") is True
        assert is_valid_standard_format("00700.HKEX") is True
        assert is_valid_standard_format("000001.SZ") is False
        assert is_valid_standard_format("830799.BJ") is False
        assert is_valid_standard_format("00700.HK") is False
        assert is_valid_standard_format("AAPL.US") is False

        cn_exchanges = get_exchanges_from_region("CN")
        if cn_exchanges:
            for ex in cn_exchanges:
                assert get_region_from_exchange(ex) == "CN"
            normalized = normalize_supported_exchanges(["CN"])
            assert set(cn_exchanges) == set(normalized)

        assert exchange_mapper.get_region_from_exchange("SSE") == exchange_mapper.get_region_from_exchange("SZSE")
        assert exchange_mapper.get_region_from_exchange("") is None
