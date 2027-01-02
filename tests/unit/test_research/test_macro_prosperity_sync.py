"""Offline unit tests for PIT China macro prosperity series sync."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from research.macro_prosperity_sync import (
    MACRO_PROSPERITY_SERIES,
    MacroProsperitySyncService,
    _normalize_month_period,
    compute_conservative_published_at,
)
from research.repositories.schemas.interests_schema import create_interests_schema


def test_period_parser_and_conservative_statutory_published_at() -> None:
    assert _normalize_month_period("2026年11月份") == "2026-11"
    assert _normalize_month_period("202611") == "2026-11"
    assert _normalize_month_period("2026-11") == "2026-11"
    assert _normalize_month_period("2026-11-01") == "2026-11"

    assert compute_conservative_published_at("2026-02", "month_end") == "2026-02-28"
    assert compute_conservative_published_at("2024-02", "month_end") == "2024-02-29"
    assert compute_conservative_published_at("2026-12", "next_month_day_15") == "2027-01-15"
    assert compute_conservative_published_at("2026-11", "next_month_day_16") == "2026-12-16"
    assert compute_conservative_published_at("2026-11", "next_month_day_20") == "2026-12-20"


def test_macro_prosperity_sync_idempotent_on_preexisting_interests_db(tmp_path: Path) -> None:
    db_path = tmp_path / "interests.db"
    # Simulate pre-existing interests.db that initially lacks macro_prosperity_* tables.
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "CREATE TABLE ingestion_runs (id INTEGER PRIMARY KEY AUTOINCREMENT)"
        )
        conn.execute(
            "CREATE TABLE schema_meta (version TEXT PRIMARY KEY, migrated_at TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO schema_meta VALUES ('research.v1:interests', '2026-01-01T00:00:00+00:00')"
        )
        # Create only old risk_free_rate tables without macro_prosperity_*
        create_interests_schema(conn)
        conn.execute("DROP TABLE macro_prosperity_observations")
        conn.execute("DROP TABLE macro_prosperity_series")
        conn.commit()

    assert len(MACRO_PROSPERITY_SERIES) == 8
    fake_fetchers = {
        sid: (lambda s=sid: [{"period": "2026年03月份", "value": 50.5 if "pmi" in s else 1.2}])
        for sid in MACRO_PROSPERITY_SERIES
    }

    svc = MacroProsperitySyncService(db_path, fetchers=fake_fetchers)
    first = svc.sync(data_as_of="2026-04-25T10:00:00+08:00")
    assert first["status"] == "ok"
    assert first["series_synced"] == 8
    assert first["total_inserted"] == 8
    assert first["total_updated"] == 0
    assert first["total_unchanged"] == 0

    # Re-run is strictly idempotent
    second = svc.sync(data_as_of="2026-04-26T10:00:00+08:00")
    assert second["status"] == "ok"
    assert second["total_inserted"] == 0
    assert second["total_updated"] == 0
    assert second["total_unchanged"] == 8

    # Verify conservative statutory published_at dates stored in DB
    with sqlite3.connect(db_path) as conn:
        pub_map = dict(
            conn.execute(
                "SELECT series_id, published_at FROM macro_prosperity_observations WHERE period='2026-03'"
            ).fetchall()
        )
    assert pub_map["cn_pmi_manufacturing"] == "2026-03-31"
    assert pub_map["cn_pmi_non_manufacturing"] == "2026-03-31"
    assert pub_map["cn_cpi_yoy"] == "2026-04-15"
    assert pub_map["cn_ppi_yoy"] == "2026-04-15"
    assert pub_map["cn_m1_yoy"] == "2026-04-16"
    assert pub_map["cn_m2_yoy"] == "2026-04-16"
    assert pub_map["cn_social_financing_flow"] == "2026-04-16"
    assert pub_map["cn_industrial_value_added_yoy"] == "2026-04-20"
