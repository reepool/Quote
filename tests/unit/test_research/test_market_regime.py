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


def test_macro_regime_auto_loads_pit_macro_and_yield_curve_readonly(tmp_path: Path):
    from research.repositories.schemas.interests_schema import create_interests_schema

    db_path = tmp_path / "interests.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE ingestion_runs (id INTEGER PRIMARY KEY AUTOINCREMENT)")
        create_interests_schema(conn)
        now = "2026-04-20T10:00:00+08:00"
        # Populate yield curve tenors (including a future row that must be excluded)
        for sid in (
            "china_treasury_1y",
            "china_treasury_2y",
            "china_treasury_5y",
            "china_treasury_10y",
            "china_aaa_mtn_5y",
        ):
            conn.execute(
                "INSERT INTO risk_free_rate_series (series_id, name, rate_type, created_at, updated_at) "
                "VALUES (?, ?, 'test', ?, ?)",
                (sid, sid, now, now),
            )
        curve_rows = [
            ("china_treasury_1y", "2026-04-10", 1.30),
            ("china_treasury_2y", "2026-04-10", 1.45),
            ("china_treasury_5y", "2026-04-10", 1.60),
            ("china_treasury_10y", "2026-04-10", 1.90),
            ("china_aaa_mtn_5y", "2026-04-10", 2.25),
            # Future observation MUST be excluded at as_of_date=2026-04-15
            ("china_treasury_10y", "2026-05-01", 9.99),
        ]
        for sid, obs_date, val in curve_rows:
            conn.execute(
                "INSERT INTO risk_free_rate_observations "
                "(series_id, observation_date, source_profile, value, revision_id, created_at, updated_at) "
                "VALUES (?, ?, 'default', ?, 'latest', ?, ?)",
                (sid, obs_date, val, now, now),
            )

        # Populate macro prosperity series (including future release published after cutoff)
        conn.execute(
            "INSERT INTO macro_prosperity_series "
            "(series_id, name, indicator_type, frequency, unit, release_lag_policy, source, source_profile, created_at, updated_at) "
            "VALUES ('cn_pmi_manufacturing', 'PMI', 'growth', 'monthly', 'index_50', 'month_end', 'akshare', 'p', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO macro_prosperity_series "
            "(series_id, name, indicator_type, frequency, unit, release_lag_policy, source, source_profile, created_at, updated_at) "
            "VALUES ('cn_cpi_yoy', 'CPI', 'inflation', 'monthly', 'percent_yoy', 'next_month_day_15', 'akshare', 'p', ?, ?)",
            (now, now),
        )
        macro_rows = [
            ("cn_pmi_manufacturing", "2026-02", 49.5, "2026-02-28"),
            ("cn_pmi_manufacturing", "2026-03", 51.0, "2026-03-31"),
            # Future release: published_at 2026-04-30 > cutoff 2026-04-15
            ("cn_pmi_manufacturing", "2026-04", 44.0, "2026-04-30"),
            ("cn_cpi_yoy", "2026-02", 0.6, "2026-03-15"),
            ("cn_cpi_yoy", "2026-03", 0.3, "2026-04-15"),
        ]
        for sid, period, val, pub_at in macro_rows:
            conn.execute(
                "INSERT INTO macro_prosperity_observations "
                "(series_id, period, source_profile, revision_id, value, published_at, published_at_basis, source, created_at, updated_at) "
                "VALUES (?, ?, 'p', 'latest', ?, ?, 'conservative', 'akshare', ?, ?)",
                (sid, period, val, pub_at, now, now),
            )
        conn.commit()

    res = evaluate_macro_regime([], as_of_date="2026-04-15", interests_db_path=db_path)
    assert res.excluded_future_observations == 1
    assert res.snapshots["cn_pmi_manufacturing"].latest_value == pytest.approx(51.0)
    assert res.snapshots["cn_cpi_yoy"].latest_value == pytest.approx(0.3)
    assert res.regime == "expansion"
    assert res.yield_curve is not None
    assert res.yield_curve["tenors"]["treasury_10y"] == pytest.approx(1.90)
    assert res.yield_curve["term_spread_10y_2y"] == pytest.approx(0.45)
    assert res.yield_curve["term_spread_10y_1y"] == pytest.approx(0.60)
    assert res.yield_curve["credit_spread_aaa_5y"] == pytest.approx(0.65)


def test_resolve_st_refuses_current_master_on_historical_date_and_flags_ohlc_violation(tmp_path: Path):
    db_path = tmp_path / "quotes_hist.db"
    store = BacktestQuoteStore(db_path)
    store.initialize()
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "CREATE TABLE instruments (instrument_id TEXT PRIMARY KEY, name TEXT, exchange TEXT, market TEXT, is_st INTEGER, status TEXT, updated_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE daily_quotes (time TEXT, instrument_id TEXT, open REAL, high REAL, low REAL, close REAL, pre_close REAL)"
        )
        conn.execute(
            "INSERT INTO instruments VALUES ('600079.SH', '*ST示例', 'SSE', 'MAIN', 1, 'active', '2027-01-02 00:00:00')"
        )
        conn.execute(
            "INSERT INTO daily_quotes VALUES ('2020-04-03 00:00:00', '600079.SH', 14.96, 14.96, 14.96, 14.96, 13.60)"
        )
        conn.commit()

    # Historical date must NOT assume current *ST status
    hist = resolve_st_and_price_limits(
        "600079.SH",
        trade_date="2020-04-03",
        as_of_date="2020-04-03",
        quotes_db_path=db_path,
    )
    assert hist.status == "unavailable"
    assert hist.is_st is None
    assert hist.availability_quality == "historical_st_unknown"
    assert "historical_st_state_unavailable" in hist.warnings
    assert "current_master_st_not_used_for_historical_date" in hist.warnings

    # Explicit is_st=True against +10% close triggers OHLC inconsistency flag
    viol = resolve_st_and_price_limits(
        "600079.SH",
        trade_date="2020-04-03",
        as_of_date="2020-04-03",
        quotes_db_path=db_path,
        is_st=True,
    )
    assert viol.availability_quality == "inconsistent_with_ohlc"
    assert "ohlc_violates_computed_price_limit" in viol.warnings

