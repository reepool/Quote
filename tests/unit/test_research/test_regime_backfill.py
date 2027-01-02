"""Offline unit tests for ST lifecycle intervals and derived A-share daily price limits."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from research.backtest_data.quote_store import BacktestQuoteStore
from research.backtest_data.regime_backfill import (
    DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY,
    sync_derived_price_limit_revisions,
    sync_security_state_intervals,
)


def _seed_quotes_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE instruments (
            instrument_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            name TEXT NOT NULL,
            exchange TEXT NOT NULL,
            type TEXT NOT NULL,
            currency TEXT NOT NULL,
            listed_date TEXT,
            delisted_date TEXT,
            market TEXT,
            status TEXT NOT NULL,
            is_active INTEGER,
            is_st INTEGER,
            trading_status INTEGER,
            source TEXT,
            updated_at TEXT
        );
        CREATE TABLE daily_quotes (
            time TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume INTEGER NOT NULL,
            amount REAL NOT NULL,
            pre_close REAL,
            PRIMARY KEY (time, instrument_id)
        );
        """
    )
    instruments = [
        ("AAA_MAIN.SH", "MAIN01", "主板示例", "SSE", "stock", "CNY", "2010-01-04", None, "MAIN", "active", 1, 0, 1, "test", "2026-01-05 18:00:00"),
        ("BBB_ST.SZ", "ST0001", "*ST示例", "SZSE", "stock", "CNY", "2015-03-02", None, "MAIN", "active", 1, 1, 1, "test", "2026-01-05 18:00:00"),
        ("CCC_CYB.SZ", "CYB001", "创业示例", "SZSE", "stock", "CNY", "2019-06-01", None, "CHINEXT", "active", 1, 0, 1, "test", "2026-01-05 18:00:00"),
        ("DDD_KCB.SH", "KCB001", "科创示例", "SSE", "stock", "CNY", "2021-01-10", None, "STAR", "active", 1, 0, 1, "test", "2026-01-05 18:00:00"),
        ("EEE_BSE.BJ", "BSE001", "北交示例", "BSE", "stock", "CNY", "2023-05-08", None, "BSE", "active", 1, 0, 1, "test", "2026-01-05 18:00:00"),
    ]
    conn.executemany("INSERT INTO instruments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", instruments)
    quotes = [
        ("2025-12-31 00:00:00", "AAA_MAIN.SH", 10.0, 10.0, 10.0, 10.0, 1000, 10000.0, None),
        ("2026-01-05 00:00:00", "AAA_MAIN.SH", 10.0, 10.5, 9.9, 10.2, 1000, 10200.0, None),  # uses prior close 10.0 -> 11.00 / 9.00
        ("2026-01-05 00:00:00", "BBB_ST.SZ", 10.0, 10.3, 9.8, 10.1, 1000, 10100.0, 10.0),   # 5% -> 10.50 / 9.50
        ("2026-01-05 00:00:00", "CCC_CYB.SZ", 20.0, 21.0, 19.5, 20.5, 1000, 20500.0, 20.0), # 20% -> 24.00 / 16.00
        ("2026-01-05 00:00:00", "DDD_KCB.SH", 50.0, 52.0, 49.0, 51.0, 1000, 51000.0, 50.0), # 20% -> 60.00 / 40.00
        ("2026-01-05 00:00:00", "EEE_BSE.BJ", 10.0, 11.0, 9.5, 10.5, 1000, 10500.0, 10.0),  # 30% -> 13.00 / 7.00
    ]
    conn.executemany("INSERT INTO daily_quotes VALUES (?,?,?,?,?,?,?,?,?)", quotes)
    conn.commit()
    conn.close()


def _seed_research_announcements(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE announcement_audit (
            announcement_key TEXT,
            source_announcement_id TEXT,
            source TEXT,
            instrument_id TEXT,
            symbol TEXT,
            exchange TEXT,
            published_at TEXT,
            title TEXT,
            raw_payload_json TEXT,
            created_at TEXT,
            updated_at TEXT
        );
        CREATE TABLE official_announcements (
            announcement_id TEXT PRIMARY KEY,
            source TEXT,
            source_announcement_id TEXT,
            title TEXT,
            instrument_id TEXT,
            exchange TEXT,
            published_at TEXT,
            metadata_json TEXT,
            created_at TEXT,
            updated_at TEXT
        );
        """
    )
    conn.execute(
        "INSERT INTO announcement_audit VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (
            "ak-1",
            "sa-1",
            "cninfo",
            "BBB_ST.SZ",
            "ST0001",
            "SZSE",
            "2025-05-06T08:00:00+08:00",
            "关于公司股票被实施其他风险警示的公告",
            "{}",
            "2025-05-06T08:30:00+08:00",
            "2025-05-06T08:30:00+08:00",
        ),
    )
    conn.execute(
        "INSERT INTO official_announcements VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            "oa-1",
            "cninfo",
            "sa-2",
            "关于公司股票交易停牌的公告",
            "AAA_MAIN.SH",
            "SSE",
            "2025-08-10T08:00:00+08:00",
            '{"effective_date": "2025-08-11"}',
            "2025-08-10T09:00:00+08:00",
            "2025-08-10T09:00:00+08:00",
        ),
    )
    conn.execute(
        "INSERT INTO official_announcements VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            "oa-2",
            "cninfo",
            "sa-3",
            "关于公司股票交易复牌的公告",
            "AAA_MAIN.SH",
            "SSE",
            "2025-08-15T08:00:00+08:00",
            '{"effective_date": "2025-08-16"}',
            "2025-08-15T09:00:00+08:00",
            "2025-08-15T09:00:00+08:00",
        ),
    )
    conn.commit()
    conn.close()


def test_sync_derived_price_limits_all_boards_and_idempotent(tmp_path: Path) -> None:
    quotes_db = tmp_path / "quotes.db"
    _seed_quotes_db(quotes_db)

    res1 = sync_derived_price_limit_revisions(
        quotes_db,
        start_date="2026-01-05",
        end_date="2026-01-05",
    )
    assert res1["status"] == "success"
    assert res1["inserted"] == 5
    assert res1["unchanged"] == 0
    assert res1["network_requests"] == 0

    store = BacktestQuoteStore(quotes_db)
    expected = {
        "AAA_MAIN.SH": (11.00, 9.00, "main_10pct"),
        "BBB_ST.SZ": (10.50, 9.50, "main_st_5pct"),
        "CCC_CYB.SZ": (24.00, 16.00, "chinext_reg_20pct"),
        "DDD_KCB.SH": (60.00, 40.00, "star_20pct"),
        "EEE_BSE.BJ": (13.00, 7.00, "bse_30pct"),
    }
    for inst_id, (up, down, rule_id) in expected.items():
        got = store.resolve_price_limit(
            inst_id,
            trade_date="2026-01-05",
            known_at="2026-01-05T15:00:00+08:00",
            strict=True,
        )
        assert got["status"] == "success", inst_id
        ev = got["evidence"]
        assert ev["limit_up"] == up
        assert ev["limit_down"] == down
        assert ev["rule_version"] == rule_id
        assert ev["availability_quality"] == DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY

    # Re-running is fully idempotent.
    res2 = sync_derived_price_limit_revisions(
        quotes_db,
        start_date="2026-01-05",
        end_date="2026-01-05",
    )
    assert res2["inserted"] == 0
    assert res2["unchanged"] == 5


def test_sync_security_state_intervals_projects_events_and_resolves_strict(tmp_path: Path) -> None:
    quotes_db = tmp_path / "quotes.db"
    research_db = tmp_path / "research.db"
    _seed_quotes_db(quotes_db)
    _seed_research_announcements(research_db)

    res1 = sync_security_state_intervals(quotes_db, research_db_path=research_db)
    assert res1["status"] == "success"
    assert res1["events_discovered"] == 3
    assert res1["events_inserted"] == 3
    assert res1["intervals_inserted"] >= 5

    store = BacktestQuoteStore(quotes_db)
    st_res = store.resolve_security_state(
        "BBB_ST.SZ",
        effective_date="2025-06-01",
        known_at="2025-06-01T15:00:00+08:00",
        strict=True,
    )
    assert st_res["status"] == "success"
    assert st_res["state"] == "st"

    susp_res = store.resolve_security_state(
        "AAA_MAIN.SH",
        effective_date="2025-08-12",
        known_at="2025-08-12T15:00:00+08:00",
        strict=True,
    )
    assert susp_res["status"] == "success"
    assert susp_res["state"] == "suspended"

    resumed_res = store.resolve_security_state(
        "AAA_MAIN.SH",
        effective_date="2025-08-20",
        known_at="2025-08-20T15:00:00+08:00",
        strict=True,
    )
    assert resumed_res["status"] == "success"
    assert resumed_res["state"] == "normal"

    # Idempotent repeat run.
    res2 = sync_security_state_intervals(quotes_db, research_db_path=research_db)
    assert res2["events_inserted"] == 0
    assert res2["intervals_inserted"] == 0


def test_unverified_st_not_backfilled_and_repair_clamps_polluted_rows(tmp_path: Path) -> None:
    from research.backtest_data.regime_backfill import repair_unverified_historical_st_intervals

    quotes_db = tmp_path / "quotes_polluted.db"
    _seed_quotes_db(quotes_db)

    # Fresh backfill without events must NOT project current ST back to listed_date
    res = sync_security_state_intervals(quotes_db)
    assert res["status"] == "success"
    with sqlite3.connect(str(quotes_db)) as conn:
        conn.row_factory = sqlite3.Row
        row = dict(
            conn.execute(
                "SELECT valid_from, availability_quality, confidence FROM security_state_interval_revisions "
                "WHERE instrument_id = 'BBB_ST.SZ'"
            ).fetchone()
        )
    assert row["valid_from"] == "2026-01-05"
    assert row["valid_from"] != "2015-03-02"
    assert row["availability_quality"] == "current_master_snapshot_only"

    # Inject a legacy IPO-backfilled ST row and verify repair clamps it idempotently
    with sqlite3.connect(str(quotes_db)) as conn:
        conn.execute(
            "INSERT INTO security_state_interval_revisions ("
            "interval_revision_id, interval_key, instrument_id, state, "
            "valid_from, valid_to_exclusive, decision_available_at, "
            "availability_quality, confidence, status, input_event_ids_json, "
            "evidence_json, semantic_hash, created_at"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "ssi_legacy_polluted",
                "ZZZ_ST.SH:1997-06-06",
                "ZZZ_ST.SH",
                "st",
                "1997-06-06",
                None,
                "2027-01-02T00:15:42+08:00",
                "local_master_backfilled_not_pit_verified",
                "medium_master_baseline",
                "confirmed",
                "[]",
                '{"source":"regime_backfill.v1"}',
                "old_hash",
                "2027-01-02T12:00:00+08:00",
            ),
        )
        conn.commit()

    dry = repair_unverified_historical_st_intervals(quotes_db, dry_run=True)
    assert dry["matched"] == 1
    assert dry["updated"] == 1
    assert dry["remaining_polluted"] == 1

    applied = repair_unverified_historical_st_intervals(quotes_db, dry_run=False)
    assert applied["matched"] == 1
    assert applied["updated"] == 1
    assert applied["remaining_polluted"] == 0

    with sqlite3.connect(str(quotes_db)) as conn:
        conn.row_factory = sqlite3.Row
        repaired = dict(
            conn.execute(
                "SELECT valid_from, interval_key, availability_quality FROM security_state_interval_revisions "
                "WHERE interval_revision_id = 'ssi_legacy_polluted'"
            ).fetchone()
        )
    assert repaired["valid_from"] == "2027-01-02"
    assert repaired["interval_key"] == "ZZZ_ST.SH:2027-01-02"
    assert repaired["availability_quality"] == "current_master_snapshot_only"

    # Re-running is idempotent
    rerun = repair_unverified_historical_st_intervals(quotes_db, dry_run=False)
    assert rerun["matched"] == 0
    assert rerun["updated"] == 0
