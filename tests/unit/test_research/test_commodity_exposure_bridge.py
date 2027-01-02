"""Offline unit tests for Phase 1 V3 profile -> company_commodity_exposures bridge."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from research.commodity_exposure_bridge import (
    BRIDGE_POLICY_VERSION,
    sync_company_commodity_exposures_from_v3,
)
from research.knowledge.company_profile_adapter import (
    COMMON_CORE_NAMESPACE,
    READ_INDEX_FILENAME,
)


def _seed_futures_db(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        CREATE TABLE futures_instruments (instrument_id TEXT PRIMARY KEY, active INTEGER NOT NULL);
        CREATE TABLE commodity_price_series (series_id TEXT PRIMARY KEY, active INTEGER NOT NULL);
        """
    )
    conn.executemany(
        "INSERT INTO futures_instruments VALUES (?, ?)",
        [
            ("CNF.ZC.CZCE", 1),
            ("CNF.CU.SHFE", 1),
            ("CNF.PP.DCE", 1),
        ],
    )
    conn.executemany(
        "INSERT INTO commodity_price_series VALUES (?, ?)",
        [
            ("CMD.CN.COAL.THERMAL.SHANXI_BLEND_5500.NBS.TEN_DAY", 1),
            ("CMD.METAL.COPPER.LME3M.DAILY", 1),
            ("CMD.CN.CHEMICAL.POLYPROPYLENE.SPOT.100PPI.DAILY", 1),
        ],
    )
    conn.commit()
    conn.close()


def _seed_research_db(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE business_profile_evidence (
            evidence_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            source_document_id TEXT NOT NULL,
            source_institution TEXT,
            source_tier TEXT NOT NULL,
            document_type TEXT,
            title TEXT,
            document_hash TEXT NOT NULL,
            report_period TEXT,
            publish_date TEXT,
            data_available_date TEXT NOT NULL,
            availability_quality TEXT NOT NULL,
            evidence_text_hash TEXT NOT NULL,
            extraction_method TEXT NOT NULL,
            parser_version TEXT,
            confidence REAL NOT NULL,
            review_status TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE company_commodity_exposures (
            exposure_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            report_period TEXT NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id TEXT NOT NULL,
            commodity_id TEXT NOT NULL,
            exposure_role TEXT NOT NULL,
            direction TEXT NOT NULL,
            materiality TEXT,
            mapping_basis TEXT NOT NULL,
            price_series_id TEXT,
            lag_days_legacy_not_null INTEGER NOT NULL DEFAULT 0,
            evidence_id TEXT NOT NULL,
            data_available_date TEXT NOT NULL,
            confidence REAL NOT NULL,
            review_status TEXT NOT NULL,
            effective_from TEXT,
            version INTEGER NOT NULL DEFAULT 1,
            lineage_hash TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            knowledge_from TEXT,
            fact_ids_json TEXT NOT NULL DEFAULT '[]',
            build_policy_version TEXT,
            FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
        );
        CREATE TABLE data_change_log (
            sequence_id INTEGER PRIMARY KEY AUTOINCREMENT,
            domain TEXT NOT NULL,
            dataset TEXT NOT NULL,
            change_type TEXT NOT NULL,
            business_key_json TEXT NOT NULL,
            new_hash TEXT,
            source TEXT,
            source_mode TEXT,
            source_profile TEXT,
            changed_at TEXT NOT NULL
        );
        """
    )
    # Seed a human-approved row that must NEVER be overwritten.
    conn.execute(
        "INSERT INTO business_profile_evidence VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "ev-approved-1", "TEST_CO.SH", "doc-1", "cninfo", "official_filing",
            "annual_report", "2025年年度报告", "h1", "2025-12-31", "2026-03-30",
            "2026-03-30", "actual", "th1", "manual", "v1", 1.0, "approved", "{}",
            "2026-03-30T10:00:00+08:00", "2026-03-30T10:00:00+08:00",
        ),
    )
    conn.execute(
        "INSERT INTO company_commodity_exposures VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "approved-pp-1", "TEST_CO.SH", "2025-12-31", "company", "TEST_CO.SH",
            "COMMODITY.polymer.polypropylene", "revenue", "positive", None,
            "product_catalog:approved", None, 0, "ev-approved-1", "2026-03-30",
            1.0, "approved", "2025-12-31", 1, "lh1", "{}",
            "2026-03-30T10:00:00+08:00", "2026-03-30T10:00:00+08:00",
            "2026-03-30", "[]", "manual.v1",
        ),
    )
    conn.commit()
    conn.close()


def _seed_v3_corpus(corpus_root: Path) -> None:
    ns_dir = corpus_root / COMMON_CORE_NAMESPACE
    ns_dir.mkdir(parents=True, exist_ok=True)
    record_file = "bp-work-test-001.json"
    payload = {
        "work_id": "bp-work-test-001",
        "workpaper": {
            "elements": {
                "products_services": {
                    "facts": [
                        {"fact_id": "f-1", "text": "公司核心主营产品包括动力煤销售与聚丙烯化工品。"},
                        {"fact_id": "f-2", "text": "阴极铜产量同比增长。"},
                    ]
                },
                "operations_and_inputs": {
                    "facts": [
                        {"fact_id": "f-3", "text": "主要原材料及燃料采购为煤炭与阴极铜。"},
                    ]
                },
            }
        },
    }
    (ns_dir / record_file).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

    idx_conn = sqlite3.connect(str(corpus_root / READ_INDEX_FILENAME))
    idx_conn.execute(
        """
        CREATE TABLE record_files (
            filename TEXT PRIMARY KEY,
            source_sha256 TEXT,
            work_id TEXT,
            instrument_id TEXT,
            report_period TEXT,
            fiscal_year INTEGER,
            review_status TEXT,
            is_enrichment INTEGER DEFAULT 0,
            is_review_recovery INTEGER DEFAULT 0,
            published_at TEXT,
            effective_knowledge_date TEXT
        )
        """
    )
    idx_conn.execute(
        "INSERT INTO record_files VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (
            record_file,
            "sha256-test-001",
            "bp-work-test-001",
            "TEST_CO.SH",
            "2025-12-31",
            2025,
            "completed",
            0,
            0,
            "2026-03-30T00:00:00+08:00",
            "2026-03-30",
        ),
    )
    idx_conn.commit()
    idx_conn.close()


def test_commodity_bridge_maps_revenue_cost_protects_approved_and_skips_unchanged(
    tmp_path: Path,
) -> None:
    research_db = tmp_path / "research.db"
    futures_db = tmp_path / "futures.db"
    corpus_root = tmp_path / "corpus"
    _seed_research_db(research_db)
    _seed_futures_db(futures_db)
    _seed_v3_corpus(corpus_root)

    first = sync_company_commodity_exposures_from_v3(
        research_db_path=research_db,
        futures_db_path=futures_db,
        corpus_root=corpus_root,
        skip_if_unchanged=True,
    )
    assert first["status"] == "success"
    assert first["network_requests"] == 0
    assert first["profiles_scanned"] == 1
    assert first["skipped_approved"] == 1
    assert first["exposures_written"] >= 3

    conn = sqlite3.connect(str(research_db))
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute("SELECT * FROM company_commodity_exposures").fetchall()]
    conn.close()

    by_key = {(r["commodity_id"], r["exposure_role"]): r for r in rows}
    # Approved row untouched.
    approved = by_key[("COMMODITY.polymer.polypropylene", "revenue")]
    assert approved["exposure_id"] == "approved-pp-1"
    assert approved["review_status"] == "approved"
    assert approved["price_series_id"] is None

    # Derived revenue & cost rows linked to real futures.db series with strict PIT date.
    coal_rev = by_key[("COMMODITY.coal.thermal_coal", "revenue")]
    assert coal_rev["direction"] == "positive"
    assert coal_rev["review_status"] == "derived_from_v3_profile"
    assert coal_rev["price_series_id"] == "CMD.CN.COAL.THERMAL.SHANXI_BLEND_5500.NBS.TEN_DAY"
    assert coal_rev["data_available_date"] == "2026-03-30"
    assert coal_rev["build_policy_version"] == BRIDGE_POLICY_VERSION

    cu_cost = by_key[("COMMODITY.metal.copper", "cost")]
    assert cu_cost["direction"] == "negative"
    assert cu_cost["price_series_id"] == "CMD.METAL.COPPER.LME3M.DAILY"

    # Unchanged index watermark skips immediately.
    second = sync_company_commodity_exposures_from_v3(
        research_db_path=research_db,
        futures_db_path=futures_db,
        corpus_root=corpus_root,
        skip_if_unchanged=True,
    )
    assert second["status"] == "skipped_unchanged"
    assert second["profiles_scanned"] == 0
    assert second["exposures_written"] == 0
