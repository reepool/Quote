"""Financial PIT panel store tests: availability chain, as-of semantics, derivations."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pytest

from research.financial_pit_panel import (
    FinancialPitPanelStore,
    statutory_deadline,
)

FINANCIALS_DDL = """
CREATE TABLE financial_facts (
    instrument_id TEXT, symbol TEXT, exchange TEXT, report_period TEXT,
    report_type TEXT, currency TEXT, publish_date TEXT, updated_at TEXT,
    lineage_json TEXT,
    revenue REAL, gross_profit REAL, operating_profit REAL, pre_tax_profit REAL,
    net_income REAL, operating_cf REAL, total_cf REAL, total_assets REAL,
    total_liabilities REAL, equity REAL, current_assets REAL,
    current_liabilities REAL, inventory REAL, receivables REAL,
    fixed_assets REAL, intangible_assets REAL, shares_outstanding REAL,
    PRIMARY KEY (instrument_id, report_period)
);
CREATE TABLE financial_indicator_snapshots (
    instrument_id TEXT, report_period TEXT,
    gross_margin REAL, operating_margin REAL, net_margin REAL, roe REAL,
    roa REAL, current_ratio REAL, quick_ratio REAL, asset_liability_ratio REAL,
    revenue_per_share REAL, book_value_per_share REAL,
    PRIMARY KEY (instrument_id, report_period)
);
CREATE TABLE financial_disclosure_event_state (
    instrument_id TEXT, report_period TEXT, announcement_time TEXT,
    classification TEXT, selection_reasons_json TEXT
);
CREATE TABLE financial_numeric_facts_hot (
    instrument_id TEXT, report_period TEXT, canonical_fact_name TEXT,
    fact_name TEXT, fact_value REAL, updated_at TEXT
);
CREATE TABLE data_change_log (
    sequence_id INTEGER PRIMARY KEY, domain TEXT, dataset TEXT,
    change_type TEXT, business_key_json TEXT, instrument_id TEXT,
    series_id TEXT, observation_date TEXT, period TEXT,
    old_hash TEXT, new_hash TEXT, row_version INTEGER, source TEXT,
    source_mode TEXT, source_profile TEXT, ingestion_run_id TEXT,
    batch_id TEXT, changed_at TEXT
);
"""

QUOTES_DDL = """
CREATE TABLE instruments (
    instrument_id TEXT PRIMARY KEY, type TEXT, exchange TEXT,
    listed_date TEXT, delisted_date TEXT
);
CREATE TABLE trading_calendar (
    exchange TEXT, date TEXT, is_trading_day INTEGER
);
"""

LINEAGE_PARENT = (
    '{"core_fact_alias_matches": {'
    '"net_income": {"alias_semantic": "parent_attributable_net_profit"},'
    '"equity": {"alias_semantic": "parent_attributable_equity"}}}'
)
LINEAGE_UNMARKED = '{"core_fact_alias_matches": {}}'
LINEAGE_MIXED = (
    '{"core_fact_alias_matches": {'
    '"net_income": {"alias_semantic": "consolidated_net_profit"},'
    '"equity": {"alias_semantic": "parent_attributable_equity"}}}'
)


VALUATION_DDL = """
CREATE TABLE valuation_history (
    instrument_id TEXT, as_of_date TEXT, close_price REAL, market_cap REAL
);
"""


def _make_dbs(tmp_path: Path) -> tuple[Path, Path, Path]:
    financials = tmp_path / "financials.db"
    quotes = tmp_path / "quotes.db"
    valuation = tmp_path / "valuation.db"
    with sqlite3.connect(financials) as conn:
        conn.executescript(FINANCIALS_DDL)
    with sqlite3.connect(quotes) as conn:
        conn.executescript(QUOTES_DDL)
    with sqlite3.connect(valuation) as conn:
        conn.executescript(VALUATION_DDL)
    return financials, quotes, valuation


@pytest.mark.parametrize("operation", ["refresh_pairs", "build_full"])
@pytest.mark.parametrize("broken_source", ["calendar", "valuation", "both"])
def test_ordinary_panel_writes_use_legacy_fallback_for_optional_sql_failure(tmp_path, operation, broken_source):
    financials, quotes, valuation = _make_dbs(tmp_path)
    pair = ("600001.SH", "2025-12-31")
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *pair)
        conn.execute("""
            INSERT INTO financial_numeric_facts_hot
                (instrument_id, report_period, canonical_fact_name, fact_name, fact_value)
            VALUES (?, ?, 'share_capital_amount', 'equity', 80)
        """, pair)
    with closing(sqlite3.connect(quotes)) as conn, conn:
        conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-05', 1)")
        if broken_source != "valuation":
            conn.execute("ALTER TABLE trading_calendar RENAME COLUMN is_trading_day TO legacy_flag")
    with closing(sqlite3.connect(valuation)) as conn, conn:
        conn.execute("INSERT INTO valuation_history VALUES (?, '2026-01-01', 10, 1000)", (pair[0],))
        if broken_source != "calendar":
            conn.execute("ALTER TABLE valuation_history RENAME COLUMN market_cap TO legacy_cap")

    if operation == "refresh_pairs":
        assert store.refresh_pairs([pair])["refreshed"] == 1
    else:
        assert store.build_full()["rows"] == 1
    with closing(store.connect()) as conn:
        row = conn.execute("SELECT effective_at, shares_outstanding, share_basis, bps, share_candidates_json FROM financial_pit_panel").fetchone()
    assert row["effective_at"] == ("2026-05-05" if broken_source == "valuation" else None)
    assert row["shares_outstanding"] == 80
    assert row["share_basis"] == "ths_share_capital"
    assert row["bps"] == pytest.approx(500 / 80)
    valuation_anchor = json.loads(row["share_candidates_json"])["anchors"]["valuation_implied"]
    assert valuation_anchor["value"] == (100 if broken_source == "calendar" else None)


def _insert_fact(
    conn: sqlite3.Connection,
    instrument_id: str,
    report_period: str,
    *,
    net_income: float | None = 100.0,
    revenue: float | None = 1000.0,
    equity: float | None = 500.0,
    operating_cf: float | None = 80.0,
    publish_date: str | None = None,
    lineage: str = LINEAGE_PARENT,
    exchange: str = "SSE",
    updated_at: str = "2026-01-01T00:00:00+08:00",
) -> None:
    conn.execute(
        """
        INSERT INTO financial_facts (
            instrument_id, symbol, exchange, report_period, report_type,
            currency, publish_date, updated_at, lineage_json,
            revenue, net_income, equity, operating_cf
        ) VALUES (?, ?, ?, ?, 'quarterly', 'CNY', ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            instrument_id,
            instrument_id.split(".")[0],
            exchange,
            report_period,
            publish_date,
            updated_at,
            lineage,
            revenue,
            net_income,
            equity,
            operating_cf,
        ),
    )


def _add_change(
    conn: sqlite3.Connection,
    sequence_id: int,
    instrument_id: str,
    period: str,
    changed_at: str,
    *,
    substantive: bool = True,
    dataset: str = "financial_facts",
) -> None:
    new_hash = "bbb" if substantive else "aaa"
    old_hash = "aaa"
    conn.execute(
        """
        INSERT INTO data_change_log (
            sequence_id, domain, dataset, change_type, instrument_id, period,
            old_hash, new_hash, changed_at
        ) VALUES (?, 'financial', ?, 'update', ?, ?, ?, ?, ?)
        """,
        (sequence_id, dataset, instrument_id, period, old_hash, new_hash, changed_at),
    )


@pytest.fixture()
def store(tmp_path: Path) -> FinancialPitPanelStore:
    financials, quotes, valuation = _make_dbs(tmp_path)
    with sqlite3.connect(financials) as conn:
        # exact publish date
        _insert_fact(
            conn,
            "600001.SH",
            "2024-12-31",
            net_income=100.0,
            publish_date="2025-03-10",
        )
        _insert_fact(
            conn,
            "600001.SH",
            "2025-03-31",
            net_income=110.0,
            publish_date="2025-04-20",
        )
        # no publish date -> statutory deadline fallback (2024-06-30 -> 2025-08-31)
        _insert_fact(
            conn,
            "600002.SZ",
            "2024-06-30",
            net_income=200.0,
            publish_date=None,
            exchange="SZSE",
        )
        # unmarked lineage with values -> unverified
        _insert_fact(
            conn,
            "600003.SH",
            "2024-12-31",
            net_income=300.0,
            publish_date="2025-04-01",
            lineage=LINEAGE_UNMARKED,
        )
        # consolidated net_income semantic -> mixed
        _insert_fact(
            conn,
            "600004.SH",
            "2024-12-31",
            net_income=400.0,
            publish_date="2025-04-02",
            lineage=LINEAGE_MIXED,
        )
        # no values -> parent default
        _insert_fact(
            conn,
            "600005.SH",
            "2024-12-31",
            net_income=None,
            revenue=None,
            equity=None,
            operating_cf=None,
            publish_date="2025-04-03",
        )
        # sparse period before bulk window
        _insert_fact(
            conn,
            "600001.SH",
            "2022-12-31",
            net_income=90.0,
            publish_date="2023-04-28",
        )
        # revision: substantive change after announcement pushes availability
        _insert_fact(
            conn,
            "600001.SH",
            "2024-09-30",
            net_income=95.0,
            publish_date="2024-10-30",
        )
        _add_change(conn, 1, "600001.SH", "2024-09-30", "2024-11-20")
        # non-substantive update must NOT push
        _insert_fact(
            conn,
            "600001.SH",
            "2024-06-30",
            net_income=93.0,
            publish_date="2024-08-30",
        )
        _add_change(conn, 2, "600001.SH", "2024-06-30", "2024-09-15", substantive=False)
        # delayed filer: no publish date, delay event recorded
        _insert_fact(
            conn,
            "600006.SH",
            "2024-12-31",
            net_income=600.0,
            publish_date=None,
        )
        conn.execute(
            """
            INSERT INTO financial_disclosure_event_state (
                instrument_id, report_period, announcement_time,
                classification, selection_reasons_json
            ) VALUES ('600006.SH', '2024-12-31', '2026-05-10T16:00:00+00:00',
                      'periodic_report_delayed_or_suspended', '["periodic_report_delayed"]')
            """
        )
        # reported EPS + share capital facts in the long table
        conn.executemany(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name, fact_value
            ) VALUES (?, ?, ?, ?, ?)
            """,
            [
                ("600001.SH", "2024-12-31", "profit_sheet.basic_eps", "profit_sheet.basic_eps", 1.25),
                ("600001.SH", "2024-12-31", "share_capital_amount", "equity", 80.0),
                ("600001.SH", "2023-12-31", "profit_sheet.basic_eps", "profit_sheet.basic_eps", 1.10),
            ],
        )
        # indicator rows store fractions; panel contract is percent
        conn.execute(
            """
            INSERT INTO financial_indicator_snapshots (
                instrument_id, report_period, gross_margin, roe, current_ratio
            ) VALUES ('600001.SH', '2024-12-31', 0.914, 0.0267, 1.9)
            """
        )
        # YoY/TTM history for 600001: 2023 annual + 2024 periods
        _insert_fact(
            conn,
            "600001.SH",
            "2023-12-31",
            net_income=90.0,
            revenue=900.0,
            publish_date="2024-04-26",
        )
        _insert_fact(
            conn,
            "600001.SH",
            "2024-03-31",
            net_income=20.0,
            revenue=210.0,
            publish_date="2024-04-26",
        )
        conn.commit()

    with sqlite3.connect(quotes) as conn:
        conn.executemany(
            """
            INSERT INTO instruments (instrument_id, type, exchange, listed_date, delisted_date)
            VALUES (?, 'stock', ?, ?, ?)
            """,
            [
                ("600001.SH", "SSE", "2000-01-01", None),
                ("600002.SZ", "SZSE", "2001-01-01", None),
                ("600003.SH", "SSE", "2002-01-01", None),
                ("600004.SH", "SSE", "2002-01-01", None),
                ("600005.SH", "SSE", "2002-01-01", None),
                ("600006.SH", "SSE", "2002-01-01", None),
                ("600100.SH", "SSE", "2025-06-01", None),
            ],
        )
        # Trading days around the announcement dates; horizon ends 2026-12-31.
        conn.executemany(
            "INSERT INTO trading_calendar (exchange, date, is_trading_day) VALUES (?, ?, 1)",
            [
                ("SSE", "2025-03-10"),
                ("SSE", "2025-03-11"),
                ("SSE", "2025-04-21"),
                ("SSE", "2025-04-22"),
                ("SSE", "2026-12-31"),
            ],
        )
        conn.commit()
    # 600007.SH: mis-mapped THS share fact (3.2x off from the valuation and
    # EPS anchors). Unquarantined -> denominator stays on the THS anchor but
    # the row is flagged discrepancy (annotations, not silent substitution).
    # A quarantined copy (share_capital_suspect) is ignored by anchor assembly.
    with sqlite3.connect(financials) as conn:
        _insert_fact(
            conn,
            "600007.SH",
            "2024-12-31",
            net_income=700.0,
            equity=4800.0,
            publish_date="2025-04-01",
        )
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600007.SH', '2024-12-31', 'share_capital_amount', 'equity',
                      1000.0, '2025-04-01T20:00:00')
            """
        )
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600007.SH', '2024-12-31', 'share_capital_suspect', 'equity',
                      1000.0, '2025-04-01T20:00:00')
            """
        )
        # reported EPS from the original disclosure implies 700/0.21875 = 3200
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600007.SH', '2024-12-31', 'profit_sheet.basic_eps',
                      'profit_sheet.basic_eps', 0.21875, '2025-04-01T20:00:00')
            """
        )
        # 600008.SH: par-value mismatch case - THS and valuation agree, the
        # paid-in-capital CNY amount (par != 1) disagrees -> unit_mismatch
        # note without flipping consensus
        _insert_fact(
            conn,
            "600008.SH",
            "2024-12-31",
            net_income=800.0,
            equity=5000.0,
            publish_date="2025-04-05",
        )
        conn.executemany(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES (?, ?, 'share_capital_amount', ?, ?, '2025-04-05T20:00:00')
            """,
            [
                ("600008.SH", "2024-12-31", "equity", 2000.0),
                ("600008.SH", "2024-12-31", "实收资本(或股本)", 200.0),
            ],
        )
        # 600009.SH: quarantined THS + paid-in-capital agreement only
        # -> single_source on paid-in-capital with par assumption label
        _insert_fact(
            conn,
            "600009.SH",
            "2024-12-31",
            net_income=900.0,
            equity=3600.0,
            publish_date="2025-04-06",
        )
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600009.SH', '2024-12-31', 'share_capital_suspect', 'equity',
                      1.0, '2025-04-06T20:00:00')
            """
        )
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600009.SH', '2024-12-31', 'share_capital_amount',
                      '实收资本(或股本)', 900.0, '2025-04-06T20:00:00')
            """
        )
        conn.commit()
    with sqlite3.connect(valuation) as vconn:
        vconn.executemany(
            """
            INSERT INTO valuation_history (
                instrument_id, as_of_date, close_price, market_cap
            ) VALUES (?, ?, ?, ?)
            """,
            [
                # 600001: consistent with its fact (80.0)
                ("600001.SH", "2025-01-10", 10.0, 800.0),
                # 600007: true shares 3200.0, fact says 1000.0 (3.2x off)
                ("600007.SH", "2025-01-10", 5.0, 16000.0),
                # 600008: 2000.0 shares agrees with its THS fact; paid-in
                # capital 200.0 CNY is the non-unit-par mismatch case
                ("600008.SH", "2025-01-10", 10.0, 20000.0),
                # 600009: no valuation row -> paid-in capital is the only
                # live validator/value (par assumption label expected)
            ],
        )
        vconn.commit()

    store = FinancialPitPanelStore(
        str(financials), str(quotes), str(valuation)
    )
    store.initialize()
    return store


def test_statutory_deadline_mapping() -> None:
    assert statutory_deadline("2024-03-31") == "2024-04-30"
    assert statutory_deadline("2024-06-30") == "2024-08-31"
    assert statutory_deadline("2024-09-30") == "2024-10-31"
    assert statutory_deadline("2024-12-31") == "2025-04-30"
    assert statutory_deadline("bad") is None


def test_full_build_and_idempotency(store: FinancialPitPanelStore) -> None:
    stats = store.build_full("test-v1")
    assert stats["rows"] == 15
    with store.connect() as conn:
        first = conn.execute(
            "SELECT COUNT(*), SUM(revenue) FROM financial_pit_panel"
        ).fetchone()
    store.build_full("test-v1")
    with store.connect() as conn:
        second = conn.execute(
            "SELECT COUNT(*), SUM(revenue) FROM financial_pit_panel"
        ).fetchone()
    assert first == second


def test_availability_chain_qualities(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        rows = {
            (r["instrument_id"], r["report_period"]): r
            for r in conn.execute(
                "SELECT instrument_id, report_period, available_at, "
                "announcement_available_at, available_at_quality, "
                "revised_after_publish, last_value_change_at FROM financial_pit_panel"
            )
        }
    # exact publish date
    row = rows[("600001.SH", "2024-12-31")]
    assert row["available_at"] == "2025-03-10"
    assert row["available_at_quality"] == "exact"
    # statutory fallback never precedes the deadline
    row = rows[("600002.SZ", "2024-06-30")]
    assert row["available_at"] == "2024-08-31"
    assert row["available_at_quality"] == "statutory_deadline"
    # substantive change after announcement pushes availability
    row = rows[("600001.SH", "2024-09-30")]
    assert row["available_at"] == "2024-11-20"
    assert row["revised_after_publish"] == 1
    assert row["last_value_change_at"] == "2024-11-20"
    # non-substantive update does not push
    row = rows[("600001.SH", "2024-06-30")]
    assert row["available_at"] == "2024-08-30"
    assert row["revised_after_publish"] == 0
    # delayed filer: announcement_time is the delay-notice date, not the
    # financials publication date -> delayed_estimate, never exact_event
    row = rows[("600006.SH", "2024-12-31")]
    assert row["available_at_quality"] == "delayed_estimate"
    assert row["available_at"] >= "2025-04-30"


def test_delayed_estimate_uses_event_plus_grace(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT available_at FROM financial_pit_panel
            WHERE instrument_id = '600006.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    # event 2026-05-10 + 90 days grace, vs deadline 2025-04-30 -> max is 2026-08-08
    assert row["available_at"] == "2026-08-08"


def test_cross_section_visibility_and_fallback(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    result = store.query_cross_section("20250401", exchanges="SSE")
    by_instrument = {item["instrument_id"]: item for item in result["items"]}
    # 2024 annual visible from 2025-03-10
    assert by_instrument["600001.SH"]["report_period"] == "20241231"
    # revision-guarded row invisible on 2024-11-01: falls back to 2024-06-30
    strict = store.query_cross_section("20241101")
    strict_map = {item["instrument_id"]: item for item in strict["items"]}
    assert strict_map["600001.SH"]["report_period"] == "20240630"
    # guard is strict-only: measured thresholds were not exceeded, so the
    # lenient parameter is intentionally not implemented (spec scenario)
    assert strict["guard"] == "strict"
    with pytest.raises(TypeError):
        store.query_cross_section("20241101", revision_guard="lenient")
    # no future data: 2025Q1 invisible before its publish date
    assert "20250331" not in {
        item["report_period"] for item in result["items"]
    }


def test_cross_section_stats_and_universe_note(
    store: FinancialPitPanelStore,
) -> None:
    store.build_full("test-v1")
    result = store.query_cross_section("20260101")
    # 600006 delayed_estimate (2026-08-08) is correctly invisible at 2026-01-01
    assert result["total"] == 8
    assert "period_lag_distribution" in result["stats"]
    assert result["stats"]["available_at_quality"].get("exact", 0) >= 1
    assert "delisted not covered" in result["universe_note"]
    later = store.query_cross_section("20260901")
    assert later["total"] == 9  # delayed filer becomes visible after estimate


def test_attribution_quality_marking(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        rows = {
            (r["instrument_id"], r["report_period"]): r["attribution_quality"]
            for r in conn.execute(
                "SELECT instrument_id, report_period, attribution_quality "
                "FROM financial_pit_panel"
            )
        }
    assert rows[("600001.SH", "2024-12-31")] == "parent"
    assert rows[("600003.SH", "2024-12-31")] == "unverified"
    assert rows[("600004.SH", "2024-12-31")] == "mixed"
    assert rows[("600005.SH", "2024-12-31")] == "parent"  # no values -> default


def test_per_share_derivations_use_reported_facts(
    store: FinancialPitPanelStore,
) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT eps, bps, ocfps, shares_outstanding,
                   roe, gross_margin, current_ratio
            FROM financial_pit_panel
            WHERE instrument_id = '600001.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["eps"] == 1.25  # reported basic EPS preferred
    assert row["bps"] == pytest.approx(500.0 / 80.0)
    assert row["ocfps"] == pytest.approx(80.0 / 80.0)
    # percent-semantic ratios rescaled to percent; multiples stay as-is
    assert row["roe"] == pytest.approx(2.67)
    assert row["gross_margin"] == pytest.approx(91.4)
    assert row["current_ratio"] == pytest.approx(1.9)
    # consistent fact kept (600001 fact 80.0 == valuation-implied 80.0)
    assert row["shares_outstanding"] == pytest.approx(80.0)


def test_unquarantined_mismatch_is_flagged_not_corrected(
    store: FinancialPitPanelStore,
) -> None:
    """Annotations, not silent substitution (user direction).

    600007.SH carries a mis-mapped THS fact (3.2x off). While unquarantined,
    the THS anchor still wins by preference, but the row is flagged
    discrepancy with the dissenting anchors visible in share_candidates.
    """
    store.build_full("test-v1")
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT shares_outstanding, bps, share_validation, share_basis,
                   share_candidates_json FROM financial_pit_panel
            WHERE instrument_id = '600007.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["share_validation"] == "discrepancy"
    assert row["share_basis"] == "ths_share_capital"
    assert row["shares_outstanding"] == pytest.approx(1000.0)
    assert row["bps"] == pytest.approx(4800.0 / 1000.0)
    candidates = json.loads(row["share_candidates_json"])
    assert candidates["anchors"]["valuation_implied"]["value"] == 3200.0
    assert candidates["anchors"]["eps_implied"]["value"] == pytest.approx(3200.0)


def test_micro_margin_revenue_skips_eps_anchor(
    store: FinancialPitPanelStore,
) -> None:
    """Design risk-table guard: when profit is a negligible fraction of
    revenue the net/eps division amplifies noise, so the EPS anchor is
    skipped (600007 keeps THS + valuation agreement -> consensus)."""
    store.build_full("test-v1")
    with sqlite3.connect(store.db_path) as conn:
        # net income above the absolute floor (30 >= 1.0 yuan) but only 0.3%
        # of revenue (10,000): the absolute guard alone would NOT skip the
        # eps anchor here - only the revenue-ratio guard does
        conn.execute(
            """
            UPDATE financial_facts SET net_income = 30.0, revenue = 10000.0
            WHERE instrument_id = '600001.SH' AND report_period = '2024-12-31'
            """
        )
        conn.commit()
    store.refresh_pairs([("600001.SH", "2024-12-31")])
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT share_candidates_json FROM financial_pit_panel
            WHERE instrument_id = '600001.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    candidates = json.loads(row["share_candidates_json"])
    assert (
        candidates["anchors"]["eps_implied"]["note"]
        == "skipped_near_zero_net_income_or_eps"
    )


def test_eps_lone_drift_stays_consensus(store: FinancialPitPanelStore) -> None:
    """Measured tuning (tasks section 5): weighted-vs-period-end drift has
    median 21% - a lone EPS dissent must not flip consensus (mirrors the
    paid-in-capital layered rule); it records an advisory note instead."""
    store.build_full("test-v1")
    with sqlite3.connect(store.db_path) as conn:
        # 600001: ths=80, val=80 agree; inject reported eps implying 104
        # (30% weighted drift) - above the absolute and revenue floors
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600001.SH', '2024-12-31', 'profit_sheet.basic_eps',
                      'profit_sheet.basic_eps', 0.9615, '2025-01-02T09:00:00')
            """
        )
        conn.commit()
    store.refresh_pairs([("600001.SH", "2024-12-31")])
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT share_validation, share_candidates_json
            FROM financial_pit_panel
            WHERE instrument_id = '600001.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["share_validation"] == "consensus"
    candidates = json.loads(row["share_candidates_json"])
    # anchor-level notes sit inside the candidates block (as with
    # paid_in_capital_note), beside the adopted anchor
    assert (
        candidates["anchors"]["eps_anchor_note"]
        == "eps_weighted_drift_advisory"
    )
    assert candidates["anchors"]["eps_implied"]["value"] == pytest.approx(
        104.0, rel=1e-3
    )


def test_unrecognized_share_fact_name_is_observable(
    store: FinancialPitPanelStore, caplog: pytest.LogCaptureFixture
) -> None:
    """A new source field name under share_capital_amount must not vanish
    silently: the anchor is excluded but the name is logged once so source
    drift is detectable."""
    import logging

    with sqlite3.connect(store.db_path) as conn:
        conn.execute(
            """
            INSERT INTO financial_numeric_facts_hot (
                instrument_id, report_period, canonical_fact_name, fact_name,
                fact_value, updated_at
            ) VALUES ('600001.SH', '2024-12-31', 'share_capital_amount',
                      'zzz_unrecognized_probe_field', 123.0,
                      '2025-01-03T09:00:00')
            """
        )
        conn.commit()
    with store.connect() as sconn:
        entry = FinancialPitPanelStore._load_single_share_facts(
            sconn, "600001.SH", "2024-12-31"
        )
    # the unrecognized name contributes no slot of its own; existing valid
    # anchors (ths from the fixture) are unaffected
    assert set((entry or {}).keys()) <= {"sos", "ths", "pic", "reported_eps"}
    assert "pic" not in (entry or {})
    with caplog.at_level(logging.WARNING, logger="research.financial_pit_panel"):
        # re-classify directly: the once-per-name log already fired above in
        # this process, so run the classifier through a fresh name
        FinancialPitPanelStore._classify_share_anchor_row(
            "share_capital_amount", "zzz_unrecognized_probe_field_2", 5.0
        )
    assert any(
        "zzz_unrecognized_probe_field_2" in record.message
        for record in caplog.records
    )


def test_repeated_queries_do_not_leak_file_handles(
    store: FinancialPitPanelStore,
) -> None:
    """Incident 2026-11-01: bare `with sqlite3.connect(...)` never closed
    connections and exhausted the production app's fd limit (579 handles,
    454 on quotes.db). Regression test: repeated query/coverage/anchor-load
    cycles must keep the process fd count stable."""
    import os
    import sys

    if sys.platform != "linux" or not os.path.isdir("/proc/self/fd"):
        pytest.skip("fd accounting requires Linux /proc")

    store.build_full("test-v1")

    def _fd_count() -> int:
        return len(os.listdir("/proc/self/fd"))

    _fd_count()  # warm up lazily-created resources
    baseline = _fd_count()
    for _ in range(25):
        store.query_cross_section("20260101", limit=5)
        store.query_panel(limit=5)
        store.coverage()
        store.changes(limit=2)
    store._load_trading_days()
    store._load_valuation_shares(["600001.SH"])
    after = _fd_count()
    assert after <= baseline + 2, (
        f"file handles leaked across repeated panel queries: "
        f"{baseline} -> {after}"
    )


def test_quarantined_ths_degrades_to_single_source(
    store: FinancialPitPanelStore,
) -> None:
    """Quarantined THS rows drop out of anchor assembly (design D3).

    600009.SH: THS quarantined, no valuation row -> paid-in-capital CNY is
    the only live value with the par-assumption basis label.
    """
    store.build_full("test-v1")
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT shares_outstanding, bps, share_validation, share_basis
            FROM financial_pit_panel
            WHERE instrument_id = '600009.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["share_validation"] == "single_source"
    assert row["share_basis"] == "paid_in_capital_cny_par_assumption"
    assert row["shares_outstanding"] == pytest.approx(900.0)
    assert row["bps"] == pytest.approx(4.0)


def test_unit_mismatch_does_not_flip_consensus(
    store: FinancialPitPanelStore,
) -> None:
    """Non-unit par company: share-count anchors agree; the CNY
    paid-in-capital validator's disagreement records a unit_mismatch note
    without flipping the status (design D1 layered rule)."""
    store.build_full("test-v1")
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT shares_outstanding, share_validation, share_candidates_json
            FROM financial_pit_panel
            WHERE instrument_id = '600008.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["share_validation"] == "consensus"
    assert row["shares_outstanding"] == pytest.approx(2000.0)
    candidates = json.loads(row["share_candidates_json"])
    assert (
        candidates["anchors"]["paid_in_capital_cny"]["value"] == 200.0
    )
    assert candidates["anchors"]["paid_in_capital_cny"]["value"] != row[
        "shares_outstanding"
    ]
    # the note sits beside the adopted anchor inside the candidates block
    assert "paid_in_capital_note" in candidates["anchors"]
    assert "unit_mismatch" in candidates["anchors"]["paid_in_capital_note"]
    # missing share facts -> null per-share, never zero placeholders
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT eps, bps, ocfps FROM financial_pit_panel
            WHERE instrument_id = '600003.SH' AND report_period = '2024-12-31'
            """
        ).fetchone()
    assert row["eps"] is None and row["bps"] is None and row["ocfps"] is None


def test_yoy_and_ttm_boundaries(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        rows = {
            r["report_period"]: r
            for r in conn.execute(
                """
                SELECT report_period, rev_yoy, np_yoy, ttm_revenue, ttm_net_income
                FROM financial_pit_panel WHERE instrument_id = '600001.SH'
                """
            )
        }
    # 2024 annual vs 2023 annual -> YoY computable, TTM computable
    annual = rows["2024-12-31"]
    assert annual["rev_yoy"] == pytest.approx((1000.0 / 900.0 - 1.0) * 100.0)
    assert annual["np_yoy"] == pytest.approx((100.0 / 90.0 - 1.0) * 100.0)
    assert annual["ttm_revenue"] == pytest.approx(1000.0 + 900.0 - 900.0)
    # 2022 annual has no 2021 prior -> null boundaries
    assert rows["2022-12-31"]["rev_yoy"] is None
    assert rows["2022-12-31"]["ttm_revenue"] is None


def test_effective_at_next_trading_day(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with store.connect() as conn:
        rows = {
            r["report_period"]: r["effective_at"]
            for r in conn.execute(
                """
                SELECT report_period, effective_at FROM financial_pit_panel
                WHERE instrument_id = '600001.SH'
                """
            )
        }
    # published 2025-03-10 (trading day in fixture) -> next trading day after
    assert rows["2024-12-31"] == "2025-03-11"
    # published 2025-04-20 -> next trading day 2025-04-21 (fixture trading day)
    assert rows["2025-03-31"] == "2025-04-21"


def test_coverage_expected_gap_and_sparse(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    result = store.coverage()
    by_period = {p["report_period"]: p for p in result["periods"]}
    bulk = by_period["20241231"]
    assert bulk["is_bulk_period"] is True
    assert bulk["expected_count"] == 6  # lifecycle universe at 2024-12-31
    # 600007/600008/600009 are outside the lifecycle universe: actual
    # 8 = 5 in-universe + 3 extra; the set-based gap still counts the true
    # missing name (600002) instead of being masked by the extra rows, and
    # the extras surface as a reverse discrepancy
    assert bulk["actual_count"] == 8
    assert bulk["gap_count"] == 1
    assert bulk["reverse_discrepancy_count"] == 3
    assert bulk["is_complete"] is True  # deadline 2025-04-30 already passed
    sparse = by_period["20221231"]
    assert sparse.get("sparse") is True
    assert sparse["expected_count"] is None
    assert sparse["reverse_discrepancy_count"] is None
    assert result["expected_count_derivation"]
    # reverse discrepancy: 600001.SH is in the lifecycle universe, but the
    # 2024-12-31 panel set also includes instruments listed later (none in
    # this fixture) -> 0; expected/gap/reverse all populated on bulk periods
    assert "recent_source_change_count" in bulk
    # every panel endpoint carries the universe note (spec: any panel API)
    assert "delisted not covered" in result["universe_note"]
    panel_resp = store.query_panel(limit=1)
    assert "delisted not covered" in panel_resp["universe_note"]
    changes_resp = store.changes(limit=1)
    assert "delisted not covered" in changes_resp["universe_note"]


def test_changes_cursor_is_monotonic_and_replayable(
    store: FinancialPitPanelStore,
) -> None:
    page = store.changes(limit=1)
    assert len(page["entries"]) == 1
    first = page["entries"][0]
    replay = store.changes(cursor=page["cursor"], limit=1)
    assert replay["entries"] == page["entries"]  # idempotent replay
    following = store.changes(cursor=page["next_cursor"], limit=10)
    assert all(
        entry["sequence_id"] > first["sequence_id"]
        for entry in following["entries"]
    )


def test_measure_revision_impact_thresholds(
    store: FinancialPitPanelStore,
) -> None:
    store.build_full("test-v1")
    impact = store.measure_revision_impact()
    assert impact["revised_rows"] == 1
    assert impact["total_rows"] == 15
    # 1/12 = 8.3% > 5% ratio threshold -> guard required even without quarter crossing
    assert impact["guard_required"] is True


def test_refresh_pairs_updates_single_row(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    with sqlite3.connect(store.db_path) as conn:
        conn.execute(
            """
            UPDATE financial_facts SET net_income = 999.0
            WHERE instrument_id = '600002.SZ' AND report_period = '2024-06-30'
            """
        )
        conn.commit()
    result = store.refresh_pairs([("600002.SZ", "2024-06-30")])
    assert result["refreshed"] == 1
    with store.connect() as conn:
        row = conn.execute(
            """
            SELECT net_income, share_validation, share_basis
            FROM financial_pit_panel
            WHERE instrument_id = '600002.SZ' AND report_period = '2024-06-30'
            """
        ).fetchone()
    assert row["net_income"] == 999.0
    # incremental refresh applies the same anchor assembly as a full rebuild
    # (spec scenario): 600002 carries no share facts in the fixture, so the
    # denominator resolves to null through the same rules
    assert row["share_validation"] == "null"
    assert row["share_basis"] is None


@pytest.mark.parametrize("failure", [None, "delete", "commit"])
def test_refresh_pairs_deletes_rows_missing_from_source(
    store: FinancialPitPanelStore, monkeypatch, failure: str | None,
) -> None:
    store.build_full("test-v1")
    pair = ("600002.SZ", "2024-06-30")
    with sqlite3.connect(store.db_path) as conn:
        conn.execute(
            "DELETE FROM financial_facts WHERE instrument_id = ? AND report_period = ?",
            pair,
        )
        if failure == "delete":
            conn.executescript("""
                CREATE TRIGGER fail_pit_delete BEFORE DELETE ON financial_pit_panel
                BEGIN SELECT RAISE(ABORT, 'PIT delete failed'); END;
                """)
        elif failure == "commit":
            conn.executescript("""
                CREATE TABLE pit_reference (
                    instrument_id TEXT, report_period TEXT,
                    FOREIGN KEY(instrument_id, report_period)
                        REFERENCES financial_pit_panel(instrument_id, report_period)
                        DEFERRABLE INITIALLY DEFERRED
                );
                """)
            conn.execute("INSERT INTO pit_reference VALUES (?, ?)", pair)

    if failure == "commit":
        connect = store.connect

        def connect_with_foreign_keys():
            connection = connect()
            connection.execute("PRAGMA foreign_keys=ON")
            return connection

        monkeypatch.setattr(store, "connect", connect_with_foreign_keys)

    def unexpected_shared_read(*args):
        pytest.fail("A fact-free refresh must not load calendar or valuation inputs")

    monkeypatch.setattr(store, "_load_trading_days", unexpected_shared_read)
    monkeypatch.setattr(store, "_load_valuation_shares", unexpected_shared_read)
    if failure:
        match = "PIT delete failed" if failure == "delete" else "FOREIGN KEY constraint failed"
        with pytest.raises(sqlite3.IntegrityError, match=match):
            store.refresh_pairs([pair])
    else:
        result = store.refresh_pairs([pair])
        assert result["refreshed"] == 0
        assert result["built_at"]

    with sqlite3.connect(store.db_path) as conn:
        remaining = conn.execute(
            "SELECT COUNT(*) FROM financial_pit_panel WHERE instrument_id = ? AND report_period = ?",
            pair,
        ).fetchone()[0]
    assert remaining == int(failure is not None)


def test_sibling_periods_batch_preserves_order_snapshot_selection_and_absence(
    store: FinancialPitPanelStore,
) -> None:
    instrument = "600001.SH"
    with sqlite3.connect(store.db_path) as conn:
        # The earlier period is inserted last. A timestamped fact key sorts after
        # the date-only variant, but both use the exact date-only indicator key.
        _insert_fact(conn, instrument, "2024-12-31T10:00:00", revenue=2345.0)
        _insert_fact(conn, instrument, "2021-12-31")
        conn.executemany(
            """
            INSERT INTO financial_indicator_snapshots
                (instrument_id, report_period, gross_margin)
            VALUES (?, ?, ?)
            """,
            [
                (instrument, "2024-12-31T10:00:00", 0.02),
                (instrument, "2023-12-31", None),
                (instrument, "2020-12-31", 0.05),
                ("600002.SZ", "2024-03-31", 0.09),
            ],
        )

    statements = []
    with closing(store.connect()) as conn:
        conn.set_trace_callback(statements.append)
        siblings = store._load_sibling_periods(conn, instrument)

    assert list(siblings) == [
        "2021-12-31", "2022-12-31", "2023-12-31", "2024-03-31", "2024-06-30",
        "2024-09-30", "2024-12-31", "2025-03-31",
    ]
    assert siblings["2024-12-31"]["revenue"] == 2345.0
    assert siblings["2024-12-31"]["gross_margin"] == 0.914
    assert siblings["2023-12-31"]["gross_margin"] is None
    assert "gross_margin" not in siblings["2024-03-31"]
    assert len(statements) == 1


def test_refresh_pairs_mixed_scope_matches_single_pair_output(
    store: FinancialPitPanelStore, monkeypatch,
) -> None:
    monkeypatch.setattr(
        "research.financial_pit_panel.get_shanghai_time",
        lambda: datetime.fromisoformat("2026-06-01T12:00:00+08:00"),
    )
    stale_pair = ("600002.SZ", "2024-06-30")
    fact_pairs = [
        ("600001.SH", "2024-12-31"),
        ("600001.SH", "2025-03-31"),
        ("600006.SH", "2024-12-31"),
        ("600007.SH", "2024-12-31"),
    ]
    pairs = [stale_pair, *fact_pairs, ("600001.SH", "2021-12-31")]

    def snapshot():
        with sqlite3.connect(store.db_path) as conn:
            return conn.execute(
                "SELECT * FROM financial_pit_panel ORDER BY instrument_id, report_period"
            ).fetchall()

    store.build_full("before")
    with sqlite3.connect(store.db_path) as conn:
        stale_row = conn.execute(
            "SELECT * FROM financial_pit_panel WHERE instrument_id = ? AND report_period = ?",
            stale_pair,
        ).fetchone()
        conn.execute(
            "DELETE FROM financial_facts WHERE instrument_id = ? AND report_period = ?",
            stale_pair,
        )
    for pair in pairs:
        store.refresh_pairs([pair], "after")
    expected = snapshot()
    assert len(expected) == 14
    with sqlite3.connect(store.db_path) as conn:
        conn.execute(
            f"INSERT INTO financial_pit_panel VALUES ({','.join('?' for _ in stale_row)})",
            stale_row,
        )
        conn.execute("UPDATE financial_pit_panel SET panel_version = 'before'")

    calendar_reads = []
    valued_instruments = []
    sibling_instruments = []
    load_calendar = store._load_trading_days
    load_valuations = store._load_valuation_shares
    load_siblings = store._load_sibling_periods

    def read_calendar(**kwargs):
        calendar_reads.append(True)
        return load_calendar(**kwargs)

    def read_valuations(instrument_ids, **kwargs):
        valued_instruments.extend(instrument_ids)
        return load_valuations(instrument_ids, **kwargs)

    def read_siblings(conn, instrument_id):
        sibling_instruments.append(instrument_id)
        return load_siblings(conn, instrument_id)

    monkeypatch.setattr(store, "_load_sibling_periods", read_siblings)
    monkeypatch.setattr(store, "_load_trading_days", read_calendar)
    monkeypatch.setattr(store, "_load_valuation_shares", read_valuations)
    result = store.refresh_pairs(pairs, "after")
    assert result["refreshed"] == len(fact_pairs)
    assert snapshot() == expected
    assert calendar_reads == [True]
    expected_instruments = sorted({instrument_id for instrument_id, _ in fact_pairs})
    assert sorted(valued_instruments) == expected_instruments
    assert sorted(sibling_instruments) == expected_instruments


def test_panel_raw_access_and_filters(store: FinancialPitPanelStore) -> None:
    store.build_full("test-v1")
    result = store.query_panel(instrument_id="600001.SH", limit=100)
    assert result["total"] >= 6
    periods = {item["report_period"] for item in result["items"]}
    assert "20241231" in periods
    filtered = store.query_panel(
        report_period="20240630", available_at_lte="20250101"
    )
    # 600001 (published 2024-08-30) + 600002 (statutory 2024-08-31) both visible
    assert filtered["total"] == 2


def test_quality_filters_apply_after_latest_selection_and_before_paging(store):
    store.build_full("repair-fixture")
    before = store.query_cross_section("20250501", limit=2000)
    assert before["filter_stats"]["before_count"] == before["total"]
    with sqlite3.connect(store.db_path) as connection:
        connection.execute("UPDATE financial_pit_panel SET attribution_quality='unverified' WHERE instrument_id='600001.SH' AND report_period='2025-03-31'")
        connection.commit()
    filtered = store.query_cross_section("20250501", exclude_unverified=True, limit=2000)
    assert not any(row["instrument_id"] == "600001.SH" for row in filtered["items"])
    assert filtered["filter_stats"]["excluded_count"] > 0
    page = store.query_cross_section("20250501", exclude_unverified=True, limit=1)
    assert page["filter_stats"] == filtered["filter_stats"]
    assert page["total"] == filtered["total"]
    exact = store.query_cross_section("20250501", available_at_quality=["exact"], fields=["revenue"], limit=2000)
    assert all(set(row) == {"instrument_id", "report_period", "revenue", "units"} for row in exact["items"])
    assert set(exact["filter_stats"]["after"]["available_at_quality"]) <= {"exact"}
    with pytest.raises(ValueError, match="available_at_quality"):
        store.query_cross_section("20250501", available_at_quality=["invented"])


def test_pit_decimal_aliases_preserve_legacy_units_and_projection(store):
    store.build_full("repair-fixture")
    result = store.query_cross_section("20250415", limit=2000)
    row = next(item for item in result["items"] if item["instrument_id"] == "600001.SH")
    assert row["roe"] == row["roe_pct"] == pytest.approx(2.67)
    assert row["ratios"]["roe"] == pytest.approx(.0267)
    assert row["units"]["roe"] == row["units"]["roe_pct"] == "percent"
    assert row["units"]["ratios.roe"] == "ratio"
    assert row["units"]["current_ratio"] == "multiple"
    sparse = store.query_cross_section("20250415", fields=["roe_pct", "ratios.roe"], limit=2000)
    selected = next(item for item in sparse["items"] if item["instrument_id"] == "600001.SH")
    assert "roe" not in selected and selected["roe_pct"] == pytest.approx(2.67)
    assert selected["ratios"] == {"roe": pytest.approx(.0267)}


@pytest.mark.asyncio
async def test_pit_quality_and_aliases_over_http_preserve_sparse_shape(store, monkeypatch):
    from fastapi import FastAPI
    from api import routes
    from tests.unit.test_api.test_data_consumption_contract import get

    store.build_full("repair-http")
    monkeypatch.setattr(routes, "_pit_panel_store", lambda: store)
    app = FastAPI()
    app.include_router(routes.router, prefix="/api/v1")
    response = await get(app, "/research/financials/pit/cross-section", as_of="20250415",
                         fields="roe_pct,ratios.roe", available_at_quality="exact", limit=2000)
    assert response.status_code == 200, response.text
    result = response.json()
    row = next(item for item in result["items"] if item["instrument_id"] == "600001.SH")
    assert row["roe_pct"] == pytest.approx(2.67) and row["ratios"]["roe"] == pytest.approx(.0267)
    assert "roe" not in row and "gross_margin" not in row
    assert result["filter_stats"]["after_count"] == result["total"]
    invalid = await get(app, "/research/financials/pit/cross-section", as_of="20250415", available_at_quality="bad")
    assert invalid.status_code == 422
    assert invalid.json()["error_code"] == "invalid_query_parameter"
    assert app.openapi()["components"]["schemas"]["FinancialPitItemResponse"]["properties"]["roe"]["deprecated"] is True
