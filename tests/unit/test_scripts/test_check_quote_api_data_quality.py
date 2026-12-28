"""Unit tests for scripts/check_quote_api_data_quality.py (REQ-04.3 / REQ-03.1)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from scripts.check_quote_api_data_quality import (
    inspect_financial_publish_dates,
    inspect_quotes_pre_close,
    main,
)


def _build_fixture_dbs(tmp_path: Path) -> tuple[Path, Path]:
    quotes_db = tmp_path / "quotes.db"
    con = sqlite3.connect(quotes_db)
    con.execute("CREATE TABLE instruments (instrument_id TEXT PRIMARY KEY, exchange TEXT)")
    con.execute("CREATE TABLE daily_quotes (instrument_id TEXT, time TEXT, pre_close REAL)")
    con.executemany(
        "INSERT INTO instruments VALUES (?, ?)",
        [("600000.SH", "SSE"), ("000001.SZ", "SZSE")],
    )
    con.executemany(
        "INSERT INTO daily_quotes VALUES (?, ?, ?)",
        [
            ("600000.SH", "2026-01-02", 10.0),
            ("600000.SH", "2026-01-03", None),
            ("000001.SZ", "2026-01-02", 12.0),
            ("000001.SZ", "2026-01-03", 12.1),
        ],
    )
    con.commit()
    con.close()

    financials_db = tmp_path / "financials.db"
    con = sqlite3.connect(financials_db)
    con.execute(
        "CREATE TABLE financial_core_facts_hot (publish_date TEXT, data_available_date TEXT)"
    )
    con.execute(
        "CREATE TABLE financial_facts (publish_date TEXT, data_available_date TEXT)"
    )
    con.executemany(
        "INSERT INTO financial_core_facts_hot VALUES (?, ?)",
        [(None, "2026-04-30"), ("", "2026-04-30"), ("2026-04-28", "2026-04-28")],
    )
    con.executemany(
        "INSERT INTO financial_facts VALUES (?, ?)",
        [("2026-04-28", "2026-04-28"), (None, "2026-04-30")],
    )
    con.commit()
    con.close()
    return quotes_db, financials_db


def test_inspect_quotes_and_financials_read_only(tmp_path: Path, capsys) -> None:
    quotes_db, financials_db = _build_fixture_dbs(tmp_path)

    q = inspect_quotes_pre_close(quotes_db)
    assert q["present"] is True
    assert q["total_rows"] == 4
    assert q["pre_close_null_rows"] == 1
    assert q["pre_close_null_pct"] == 25.0
    assert q["by_exchange"]["SSE"]["pre_close_null_rows"] == 1
    assert q["by_exchange"]["SZSE"]["pre_close_null_rows"] == 0

    f = inspect_financial_publish_dates(financials_db)
    assert f["financial_core_facts_hot"]["publish_date_null_rows"] == 2
    assert f["financial_core_facts_hot"]["data_available_date_null_rows"] == 0
    assert f["financial_core_facts_history"]["present"] is False
    assert f["financial_facts"]["publish_date_null_rows"] == 1
    assert f["financial_facts"]["data_available_date_null_rows"] == 0

    rc = main(
        [
            "--quotes-db",
            str(quotes_db),
            "--financials-db",
            str(financials_db),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["daily_quotes_pre_close"]["pre_close_null_rows"] == 1
    assert payload["financial_publish_date"]["financial_facts"]["publish_date_null_rows"] == 1
