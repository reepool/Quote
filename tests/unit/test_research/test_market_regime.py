"""Unit tests for PIT macro regime evaluation and ST/price-limit resolution."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from research.backtest_data.quote_store import BacktestQuoteStore
from research.market_regime import (
    MacroObservation,
    compute_a_share_price_limits,
    evaluate_macro_regime,
    resolve_st_and_price_limits,
)


def test_macro_regime_excludes_future_and_missing_published_at():
    obs = [
        MacroObservation(
            series_id="china_mfg_pmi",
            period="2026-02",
            value=49.8,
            published_at="2026-03-01",
            source="NBS",
        ),
        MacroObservation(
            series_id="china_mfg_pmi",
            period="2026-03",
            value=51.2,
            published_at="2026-04-01",
            source="NBS",
        ),
        MacroObservation(
            series_id="china_cpi_yoy",
            period="2026-02",
            value=0.7,
            published_at="2026-03-09",
            source="NBS",
        ),
        MacroObservation(
            series_id="china_cpi_yoy",
            period="2026-03",
            value=0.4,
            published_at="2026-04-09",
            source="NBS",
        ),
        # Earlier statistical period, but published AFTER as_of_date -> MUST be excluded
        MacroObservation(
            series_id="china_mfg_pmi",
            period="2026-04",
            value=45.0,
            published_at="2026-05-05",
            source="NBS",
        ),
        # Missing published_at -> MUST be excluded in production mode
        MacroObservation(
            series_id="china_ppi_yoy",
            period="2026-03",
            value=5.0,
            published_at=None,
            source="NBS",
        ),
    ]
    res = evaluate_macro_regime(obs, as_of_date="2026-04-30", research_mode=False)
    assert res.excluded_future_observations == 1
    assert res.excluded_missing_published_at == 1
    assert "macro_observation_missing_published_at" in res.warnings
    assert res.snapshots["china_mfg_pmi"].latest_value == pytest.approx(51.2)
    assert res.snapshots["china_cpi_yoy"].momentum == pytest.approx(-0.3)
    assert res.regime == "expansion"
    assert res.data_available_cutoff == "2026-04-09"


def test_a_share_board_price_limit_rules_and_half_up_rounding():
    # Main Board normal: 10%
    main = compute_a_share_price_limits(10.05, exchange="SSE", board="MAIN", is_st=False, trade_date="2026-04-01")
    assert main["limit_ratio"] == pytest.approx(0.10)
    assert main["limit_up"] == pytest.approx(11.06)  # 10.05*1.1=11.055 -> HALF_UP 11.06
    assert main["limit_down"] == pytest.approx(9.05)  # 10.05*0.9=9.045 -> HALF_UP 9.05

    # Main Board ST: 5%
    st = compute_a_share_price_limits(10.00, exchange="SZSE", board="MAIN", is_st=True, trade_date="2026-04-01")
    assert st["limit_ratio"] == pytest.approx(0.05)
    assert st["limit_up"] == pytest.approx(10.50)
    assert st["limit_down"] == pytest.approx(9.50)

    # STAR (科创板) including ST: 20%
    star_st = compute_a_share_price_limits(20.00, exchange="SSE", board="STAR", is_st=True, trade_date="2026-04-01")
    assert star_st["limit_ratio"] == pytest.approx(0.20)
    assert star_st["limit_up"] == pytest.approx(24.00)

    # ChiNext pre- vs post-2020-08-24 registration reform
    cyb_pre = compute_a_share_price_limits(10.00, exchange="SZSE", board="CHINEXT", is_st=False, trade_date="2020-08-21")
    assert cyb_pre["limit_ratio"] == pytest.approx(0.10)
    cyb_post = compute_a_share_price_limits(10.00, exchange="SZSE", board="CHINEXT", is_st=True, trade_date="2020-08-24")
    assert cyb_post["limit_ratio"] == pytest.approx(0.20)

    # BSE: 30%
    bse = compute_a_share_price_limits(10.00, exchange="BSE", board="BSE", is_st=False, trade_date="2026-04-01")
    assert bse["limit_ratio"] == pytest.approx(0.30)
    assert bse["limit_up"] == pytest.approx(13.00)
    assert bse["limit_down"] == pytest.approx(7.00)


def test_resolve_st_and_price_limits_prefers_authoritative_revisions_and_falls_back(tmp_path: Path):
    db_path = tmp_path / "quotes_test.db"
    store = BacktestQuoteStore(db_path)
    store.initialize()

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE instruments (
                instrument_id TEXT PRIMARY KEY,
                name TEXT,
                exchange TEXT,
                market TEXT,
                is_st INTEGER,
                status TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE daily_quotes (
                time TEXT,
                instrument_id TEXT,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                pre_close REAL
            )
            """
        )
        conn.execute(
            "INSERT INTO instruments VALUES (?, ?, ?, ?, ?, ?)",
            ("600001.SH", "*ST示例", "SSE", "MAIN", 1, "active"),
        )
        conn.execute(
            "INSERT INTO daily_quotes VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("2026-04-09 00:00:00", "600001.SH", 10.0, 10.2, 9.9, 10.0, 10.0),
        )
        conn.execute(
            "INSERT INTO daily_quotes VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("2026-04-10 00:00:00", "600001.SH", 10.50, 10.50, 10.50, 10.50, 10.0),
        )
        conn.commit()

    # Fallback mode when revision tables are empty
    fb = resolve_st_and_price_limits(
        "600001.SH",
        trade_date="2026-04-10",
        as_of_date="2026-04-10",
        quotes_db_path=db_path,
    )
    assert fb.status == "success"
    assert fb.availability_quality == "rule_derived_from_local_quotes"
    assert fb.is_st is True
    assert fb.limit_up == pytest.approx(10.50)
    assert fb.limit_up_hit is True
    assert fb.limit_locked is True
    assert "st_status_from_current_instrument_master" in fb.warnings

    # Authoritative revision mode takes precedence when populated
    store.append_price_limit(
        {
            "revision_id": "rev-limit-20260410-1",
            "instrument_id": "600001.SH",
            "trade_date": "2026-04-10",
            "reference_price": 10.0,
            "limit_up": 10.48,
            "limit_down": 9.52,
            "rule_version": "sse_special_notice",
            "quality": "confirmed",
            "source": "SSE",
            "source_mode": "official",
            "source_profile": "exchange",
            "decision_available_at": "2026-04-10T09:00:00+08:00",
            "availability_quality": "confirmed_pit",
        }
    )
    auth = resolve_st_and_price_limits(
        "600001.SH",
        trade_date="2026-04-10",
        as_of_date="2026-04-10",
        quotes_db_path=db_path,
    )
    assert auth.availability_quality == "authoritative_revision"
    assert auth.limit_up == pytest.approx(10.48)
    assert auth.limit_ratio == pytest.approx(0.048)
    assert auth.rule_id == "sse_special_notice"
    assert "st_status_from_current_instrument_master" in auth.warnings
