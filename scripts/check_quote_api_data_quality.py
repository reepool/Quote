#!/usr/bin/env python3
"""Read-only data quality checkup for Quote System API contracts (REQ-04.3 / REQ-03.1).

Computes:
1. ``daily_quotes.pre_close`` null rate in ``quotes.db`` (overall and by exchange).
2. ``publish_date`` and ``data_available_date`` null rates in ``financials.db``
   across ``financial_core_facts_hot``, ``financial_core_facts_history``, and
   ``financial_facts`` (if present).

Strictly opens SQLite files in read-only URI mode (``?mode=ro``).
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any


def _connect_ro(path: Path) -> sqlite3.Connection:
    resolved = path.resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"SQLite database not found: {resolved}")
    return sqlite3.connect(f"file:{resolved}?mode=ro", uri=True)


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def inspect_quotes_pre_close(quotes_db: Path) -> dict[str, Any]:
    conn = _connect_ro(quotes_db)
    try:
        if not _table_exists(conn, "daily_quotes"):
            return {"table": "daily_quotes", "present": False}
        total, null_count = conn.execute(
            "SELECT COUNT(*), SUM(CASE WHEN pre_close IS NULL THEN 1 ELSE 0 END) "
            "FROM daily_quotes"
        ).fetchone()
        total = int(total or 0)
        null_count = int(null_count or 0)
        null_rate = (null_count / total) if total else 0.0

        by_exchange: dict[str, dict[str, Any]] = {}
        if _table_exists(conn, "instruments"):
            rows = conn.execute(
                """
                SELECT COALESCE(i.exchange, 'UNKNOWN') AS exch,
                       COUNT(*) AS total,
                       SUM(CASE WHEN q.pre_close IS NULL THEN 1 ELSE 0 END) AS null_cnt
                FROM daily_quotes q
                LEFT JOIN instruments i ON q.instrument_id = i.instrument_id
                GROUP BY exch
                ORDER BY exch
                """
            ).fetchall()
            for exch, ex_total, ex_null in rows:
                ex_total_i = int(ex_total or 0)
                ex_null_i = int(ex_null or 0)
                by_exchange[str(exch)] = {
                    "total_rows": ex_total_i,
                    "pre_close_null_rows": ex_null_i,
                    "pre_close_null_ratio": round(
                        (ex_null_i / ex_total_i) if ex_total_i else 0.0, 6
                    ),
                }

        return {
            "table": "daily_quotes",
            "present": True,
            "total_rows": total,
            "pre_close_null_rows": null_count,
            "pre_close_null_ratio": round(null_rate, 6),
            "pre_close_null_pct": round(null_rate * 100.0, 4),
            "by_exchange": by_exchange,
        }
    finally:
        conn.close()


def inspect_financial_publish_dates(financials_db: Path) -> dict[str, Any]:
    conn = _connect_ro(financials_db)
    try:
        tables_result: dict[str, dict[str, Any]] = {}
        for table in (
            "financial_core_facts_hot",
            "financial_core_facts_history",
            "financial_facts",
        ):
            if not _table_exists(conn, table):
                tables_result[table] = {"present": False}
                continue
            cols = _table_columns(conn, table)
            has_pub = "publish_date" in cols
            has_avail = "data_available_date" in cols
            pub_expr = (
                "SUM(CASE WHEN publish_date IS NULL OR TRIM(publish_date) = '' THEN 1 ELSE 0 END)"
                if has_pub
                else "NULL"
            )
            avail_expr = (
                "SUM(CASE WHEN data_available_date IS NULL OR TRIM(data_available_date) = '' THEN 1 ELSE 0 END)"
                if has_avail
                else "NULL"
            )
            total, pub_null, avail_null = conn.execute(
                f"SELECT COUNT(*), {pub_expr}, {avail_expr} FROM {table}"
            ).fetchone()
            total_i = int(total or 0)
            entry: dict[str, Any] = {"present": True, "total_rows": total_i}
            if has_pub:
                pub_null_i = int(pub_null or 0)
                entry["publish_date_null_rows"] = pub_null_i
                entry["publish_date_null_pct"] = round(
                    ((pub_null_i / total_i) * 100.0) if total_i else 0.0, 4
                )
            if has_avail:
                avail_null_i = int(avail_null or 0)
                entry["data_available_date_null_rows"] = avail_null_i
                entry["data_available_date_null_pct"] = round(
                    ((avail_null_i / total_i) * 100.0) if total_i else 0.0, 4
                )
            tables_result[table] = entry
        return tables_result
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quotes-db", default="data/quotes.db")
    parser.add_argument("--financials-db", default="data/financials.db")
    parser.add_argument("--format", choices=("json", "markdown"), default="json")
    args = parser.parse_args(argv)

    report = {
        "quotes_db": str(Path(args.quotes_db)),
        "financials_db": str(Path(args.financials_db)),
        "daily_quotes_pre_close": inspect_quotes_pre_close(Path(args.quotes_db)),
        "financial_publish_date": inspect_financial_publish_dates(Path(args.financials_db)),
    }
    if args.format == "json":
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        q = report["daily_quotes_pre_close"]
        print("## Quote API Read-Only Data Quality Checkup\n")
        if q.get("present"):
            print(
                f"- `daily_quotes.pre_close` 缺失率：{q['pre_close_null_rows']:,} / "
                f"{q['total_rows']:,}（{q['pre_close_null_pct']:.4f}%）"
            )
            for exch, info in (q.get("by_exchange") or {}).items():
                print(
                    f"  - {exch}: {info['pre_close_null_rows']:,} / {info['total_rows']:,} "
                    f"({info['pre_close_null_ratio'] * 100:.4f}%)"
                )
        for tbl, info in report["financial_publish_date"].items():
            if not info.get("present"):
                continue
            print(
                f"- `{tbl}` (total={info['total_rows']:,}): "
                f"`publish_date` 空值 {info.get('publish_date_null_rows', 0):,} "
                f"({info.get('publish_date_null_pct', 0.0):.4f}%), "
                f"`data_available_date` 空值 {info.get('data_available_date_null_rows', 0):,} "
                f"({info.get('data_available_date_null_pct', 0.0):.4f}%)"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
