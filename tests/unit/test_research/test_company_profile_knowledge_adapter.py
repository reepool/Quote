"""Unit tests for Phase 1 annual company profile knowledge adapter (kb.company_profile_annual.v1)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from research.knowledge import (
    CompanyProfileKnowledgeAdapter,
    KNOWLEDGE_MODULE_ID,
    READ_INDEX_FILENAME,
)


def _create_mock_corpus(root: Path, *, effective_knowledge_date: str = "2026-04-17") -> Path:
    root.mkdir(parents=True, exist_ok=True)
    ns_dir = root / "company_profile_common_core.v1"
    ns_dir.mkdir(parents=True, exist_ok=True)
    filename = "bp-work-test-600519.json"
    record = {
        "schema_version": "company_profile_common_core_runtime.v3",
        "work_id": "bp-work-test-600519",
        "report": {
            "instrument_id": "600519.SH",
            "report_period": "2025-12-31",
            "published_at": "2026-04-16T16:00:00+00:00",
            "document_type": "annual_report",
            "document_version": "docver-abc",
        },
        "workpaper": {
            "elements": {
                "business_structure": {
                    "status": "observed",
                    "facts": [{"fact_id": "bs-1", "text": "贵州茅台酒股份有限公司", "subject_scope": "consolidated_group", "period": "2025年度", "evidence_ids": ["source-1"], "metrics": []}],
                },
                "products_services": {
                    "status": "observed",
                    "facts": [{"fact_id": "ps-1", "text": "茅台酒与系列酒", "subject_scope": "business_segment", "period": "2025年度", "evidence_ids": ["source-2"], "metrics": [{"name": "茅台酒营业收入", "value": "146499906480.49", "unit": "元"}]}],
                },
                "operations_and_inputs": {
                    "status": "observed",
                    "facts": [{"fact_id": "oi-1", "text": "设计产能46395吨", "subject_scope": "business_segment", "period": "2025年度", "evidence_ids": ["source-3"], "metrics": []}],
                },
            },
            "evidence": [{"evidence_id": "source-1", "page": 1, "excerpt": "公司中文名称"}],
        },
    }
    (ns_dir / filename).write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")

    db_path = root / READ_INDEX_FILENAME
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE record_files (
                filename TEXT PRIMARY KEY,
                size_bytes INTEGER NOT NULL DEFAULT 0,
                mtime_ns INTEGER NOT NULL DEFAULT 0,
                st_ino INTEGER NOT NULL DEFAULT 0,
                source_sha256 TEXT NOT NULL DEFAULT '',
                parse_status TEXT NOT NULL DEFAULT 'valid_header',
                schema_version TEXT,
                work_id TEXT,
                instrument_id TEXT,
                exchange TEXT,
                report_period TEXT,
                fiscal_year INTEGER,
                document_type TEXT,
                document_version TEXT,
                review_status TEXT,
                is_enrichment INTEGER NOT NULL DEFAULT 0,
                is_review_recovery INTEGER NOT NULL DEFAULT 0,
                has_independent_release INTEGER NOT NULL DEFAULT 0,
                fact_count INTEGER NOT NULL DEFAULT 0,
                metric_count INTEGER NOT NULL DEFAULT 0,
                non_null_metric_count INTEGER NOT NULL DEFAULT 0,
                published_at TEXT,
                effective_knowledge_date TEXT,
                audit_opinion_type TEXT
            )
            """
        )
        conn.execute(
            """
            INSERT INTO record_files (
                filename, source_sha256, parse_status, schema_version,
                work_id, instrument_id, exchange, report_period,
                fiscal_year, document_type, document_version,
                fact_count, metric_count, non_null_metric_count,
                published_at, effective_knowledge_date
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                filename,
                "sha-test",
                "valid_header",
                "company_profile_common_core_runtime.v3",
                "bp-work-test-600519",
                "600519.SH",
                "SH",
                "2025-12-31",
                2025,
                "annual_report",
                "docver-abc",
                3,
                1,
                1,
                "2026-04-16T16:00:00+00:00",
                effective_knowledge_date,
            ),
        )
    return root


def test_adapter_resolves_pit_profile_and_excludes_future(tmp_path):
    corpus = _create_mock_corpus(tmp_path / "corpus", effective_knowledge_date="2026-04-17")
    adapter = CompanyProfileKnowledgeAdapter(corpus_root=corpus)

    ready = adapter.get_profile_context("600519.SH", as_of_date="2026-05-01")
    assert ready["status"] == "ready"
    assert ready["knowledge_module_id"] == KNOWLEDGE_MODULE_ID
    assert ready["data_available_cutoff"] == "2026-04-17"
    assert ready["document_version"] == "docver-abc"
    assert len(ready["segment_profiles"]) == 1
    assert "legacy_business_profile_retired" not in ready["warnings"]
    assert ready["lineage_hash"]

    future_excluded = adapter.get_profile_context("600519.SH", as_of_date="2026-03-01")
    assert future_excluded["status"] == "not_ready"
    assert "company_profile_pit_cutoff_excluded" in future_excluded["warnings"]
    assert future_excluded["source_lineage"]["earliest_future_knowledge_date"] == "2026-04-17"


def test_adapter_degrades_cleanly_when_index_missing(tmp_path):
    adapter = CompanyProfileKnowledgeAdapter(corpus_root=tmp_path / "missing_corpus")
    result = adapter.get_profile_context("600519.SH", as_of_date="2026-05-01")
    assert result["status"] == "not_ready"
    assert "company_profile_index_not_found" in result["warnings"]
