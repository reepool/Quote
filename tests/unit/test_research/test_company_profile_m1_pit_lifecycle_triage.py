"""Offline unit tests for Phase 2 Milestone 1:
- Read Index schema v2 & scoped multi-year/PIT pruning
- Strict PIT (as_of) & multi-year logical profile resolution
- Five-dimensional orthogonal freshness/risk/lifecycle overlay (IPO/A+H/S5a-S5f/S4e)
- Read-only /history endpoint & extended API filters
- Deterministic 0-LLM ChangeTriageEngine & batch triage_only / include_delisted_backfill
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI

from api.company_profile_routes import annual_profile_reader, router
from research.company_profile.batch_service import (
    discover_batch_candidates,
    format_batch_progress_message,
    run_company_profile_annual_batch,
)
from research.company_profile.change_triage import (
    TRIAGE_POLICY_VERSION,
    ChangeTriageEngine,
    summarize_triage_reports,
)
from research.company_profile.lifecycle_overlay import compute_lifecycle_overlays
from research.company_profile.logical_view import (
    EVOLUTION_STORAGE_NAMESPACE,
    compute_effective_knowledge_date,
    parse_shanghai_date,
    validate_as_of_date,
)
from research.company_profile.read_index import READ_INDEX_FILENAME, READ_INDEX_SCHEMA_VERSION
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import (
    CompanyProfileResearchWriter,
    CompanyProfileRuntimeRecordV3,
    CompanyProfileStageRuntime,
)
from research.company_profile.workpaper_llm import workpaper_processing_identity
from tests.unit.test_research.test_company_profile_workpaper import _Provider, _report, PAGES
from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review


def _make_record(
    writer: CompanyProfileResearchWriter,
    *,
    work_id: str,
    instrument_id: str,
    report_period: str = "2025-12-31",
    published_at: str = "2026-04-20T00:00:00+00:00",
    document_version: str | None = None,
    document_type: str = "annual_report",
    review_status: str | None = "completed",
    extra_proc_identity: dict | None = None,
) -> CompanyProfileRuntimeRecordV3:
    runtime = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    report = _report().model_copy(
        update={
            "instrument_id": instrument_id,
            "report_period": report_period,
            "published_at": published_at,
            "document_type": document_type,
            "document_version": document_version or f"doc-{work_id}",
        }
    )
    proc_id = workpaper_processing_identity(real=False)
    if extra_proc_identity:
        proc_id = {**proc_id, **extra_proc_identity}
    item = {
        "work_id": work_id,
        "report": report,
        "pages": PAGES,
        "processing_identity": proc_id,
    }
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    record = CompanyProfileRuntimeRecordV3.model_validate_json(
        writer.latest_path().read_bytes()
    )
    if review_status is not None:
        paper = model_review(record.workpaper, status=review_status)
        record = record.model_copy(update={"workpaper": paper})
        writer.persist(record)
    return record


def _init_mock_dbs(db_dir: Path) -> tuple[Path, Path, Path]:
    db_dir.mkdir(parents=True, exist_ok=True)
    quotes_db = db_dir / "quotes.db"
    research_db = db_dir / "research.db"
    financials_db = db_dir / "financials.db"

    with sqlite3.connect(str(quotes_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE instruments (
                instrument_id TEXT PRIMARY KEY,
                name TEXT,
                exchange TEXT,
                type TEXT,
                status TEXT,
                is_active INTEGER,
                is_st INTEGER,
                listed_date TEXT,
                delisted_date TEXT
            );
            """
        )
        conn.commit()

    with sqlite3.connect(str(research_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE effective_annual_reports (
                asset_id TEXT,
                instrument_id TEXT,
                fiscal_year INTEGER,
                report_period TEXT,
                announcement_id TEXT,
                attachment_id TEXT,
                version_id TEXT,
                content_hash TEXT,
                source TEXT,
                source_announcement_id TEXT,
                published_at TEXT,
                document_family TEXT,
                variant TEXT,
                is_full_report INTEGER,
                decision_state TEXT,
                availability TEXT,
                visibility_state TEXT
            );
            CREATE TABLE official_document_blobs (
                content_hash TEXT PRIMARY KEY,
                canonical_path TEXT,
                content_length INTEGER,
                integrity_status TEXT,
                signature_status TEXT,
                first_available_at TEXT
            );
            CREATE TABLE official_asset_universe_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                snapshot_at TEXT
            );
            CREATE TABLE official_asset_coverage (
                universe_snapshot_id TEXT,
                instrument_id TEXT,
                fiscal_year INTEGER,
                expected_fiscal_year INTEGER,
                status TEXT,
                as_of TEXT,
                last_reconciled_at TEXT
            );
            CREATE TABLE official_annual_report_decisions (
                decision_sequence INTEGER PRIMARY KEY,
                decision_id TEXT,
                instrument_id TEXT,
                fiscal_year INTEGER,
                decision_kind TEXT,
                predecessor_content_hash TEXT,
                replacement_content_hash TEXT,
                decision_state TEXT,
                activated_at TEXT
            );
            CREATE TABLE official_announcements (
                announcement_id TEXT PRIMARY KEY,
                source_announcement_id TEXT,
                instrument_id TEXT,
                title TEXT,
                published_at TEXT,
                status TEXT
            );
            CREATE TABLE industry_classification_history (
                instrument_id TEXT,
                official_industry_code TEXT,
                official_start_date TEXT,
                official_update_time TEXT
            );
            CREATE TABLE shareholder_control_changes (
                instrument_id TEXT,
                change_date TEXT,
                actual_controller_name TEXT,
                direct_controller_name TEXT
            );
            """
        )
        conn.commit()

    with sqlite3.connect(str(financials_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE financial_pit_panel (
                instrument_id TEXT,
                fiscal_year INTEGER,
                fiscal_quarter INTEGER,
                report_type TEXT,
                revenue REAL,
                gross_profit REAL,
                total_assets REAL,
                intangible_assets REAL,
                gross_margin REAL,
                rev_yoy REAL
            );
            """
        )
        conn.commit()

    return quotes_db, research_db, financials_db


def _fake_artifact(texts: list[str], *, engine_profile: str = "pdfium_native", scanned: bool = False):
    pages = [
        SimpleNamespace(
            text=t,
            native_text_status="ocr" if scanned else "extracted",
        )
        for t in texts
    ]
    return SimpleNamespace(
        pages=pages,
        page_count=len(pages),
        engine_profile=engine_profile,
        diagnostics={"document_zero_native_text": scanned},
    )


def test_shanghai_pit_date_normalization():
    assert parse_shanghai_date("2026-12-27T16:00:00+00:00") == "2026-12-28"
    assert parse_shanghai_date("2026-04-20T00:00:00Z") == "2026-04-20"
    assert parse_shanghai_date("2026-03-20 00:00:00.000000") == "2026-03-20"
    assert parse_shanghai_date("") is None
    assert parse_shanghai_date(None) is None
    assert parse_shanghai_date("not-a-date") is None
    assert compute_effective_knowledge_date(
        "2026-04-20T00:00:00+00:00",
        [{"published_at": "2026-05-10T16:30:00+00:00"}],
    ) == "2026-05-11"
    assert compute_effective_knowledge_date(None, None) is None
    assert validate_as_of_date("2026-05-01") == "2026-05-01"
    with pytest.raises(ValueError):
        validate_as_of_date("2026/05/01")
    with pytest.raises(ValueError):
        validate_as_of_date("2026-13-01")


def test_read_index_v2_upgrade_evolution_and_scoped_pruning(tmp_path, monkeypatch):
    out = tmp_path / "output"
    writer = CompanyProfileResearchWriter(out)
    _make_record(
        writer, work_id="w-2024", instrument_id="600000.SH",
        report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00",
        extra_proc_identity={"update_mode": "initial", "change_tier": "initial"},
    )
    _make_record(
        writer, work_id="w-2025-v1", instrument_id="600000.SH",
        report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00",
        document_version="hash-2025-v1",
        extra_proc_identity={"update_mode": "I1", "change_tier": "tier_1_routine"},
    )
    _make_record(
        writer, work_id="w-2025-v2", instrument_id="600000.SH",
        report_period="2025-12-31", published_at="2026-06-15T00:00:00+00:00",
        document_version="hash-2025-v2",
        document_type="annual_report_correction",
        extra_proc_identity={"update_mode": "R1", "change_tier": "tier_4_revision"},
    )

    evo_dir = out / EVOLUTION_STORAGE_NAMESPACE
    evo_dir.mkdir(parents=True)
    evo_payload = {
        "schema_version": EVOLUTION_STORAGE_NAMESPACE,
        "evolution_id": "evo-1",
        "instrument_id": "600000.SH",
        "evolution_kind": "cross_year",
        "from_fiscal_year": 2024,
        "to_fiscal_year": 2025,
        "from_work_id": "w-2024",
        "to_work_id": "w-2025-v1",
        "reconciliation_policy_version": "reconcile.v1",
        "summary": {"carried_unchanged_count": 3},
    }
    (evo_dir / "evo-1.json").write_text(json.dumps(evo_payload), encoding="utf-8")

    # Simulate legacy v1 SQLite index -> must atomically rebuild to v2 without mutating JSONs.
    json_hashes_before = {
        p: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in writer.output_root.glob("*.json")
    }
    db_path = out / READ_INDEX_FILENAME
    with sqlite3.connect(str(db_path)) as conn:
        conn.executescript(
            """
            CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO meta VALUES ('schema_version', '1');
            CREATE TABLE record_files (filename TEXT PRIMARY KEY);
            """
        )
        conn.commit()

    reader = CompanyProfileReadService(out)
    stats = reader.ensure_index()
    assert stats["schema_version"] == READ_INDEX_SCHEMA_VERSION == "2"
    assert stats["evolution_files"] == 1
    assert json_hashes_before == {
        p: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in writer.output_root.glob("*.json")
    }

    with sqlite3.connect(str(db_path)) as conn:
        idx_names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        assert "idx_record_files_pit" in idx_names
        assert "idx_evolution_pair" in idx_names
        cols = {r[1] for r in conn.execute("PRAGMA table_info(record_files)")}
        for col in (
            "published_at", "effective_knowledge_date", "update_mode", "change_tier",
            "regime_id", "is_transition_year", "audit_opinion_type",
            "same_period_predecessor_work_id", "prior_fiscal_year_work_id",
        ):
            assert col in cols

    # Scoped pruning: reading FY2024 or as_of=2026-03-01 must NOT read FY2025 JSONs.
    opened: list[str] = []
    real_read_bytes = Path.read_bytes

    def spy_read_bytes(self: Path) -> bytes:
        if self.suffix == ".json" and self.parent.resolve() == writer.output_root.resolve():
            opened.append(self.name)
        return real_read_bytes(self)

    monkeypatch.setattr(Path, "read_bytes", spy_read_bytes)

    p24 = reader.research_profile("600000.SH", fiscal_year=2024)
    assert p24["base_work_id"] == "w-2024"
    assert opened == ["w-2024.json"]

    opened.clear()
    p_pit_24 = reader.research_profile("600000.SH", as_of="2026-03-01")
    assert p_pit_24["base_work_id"] == "w-2024"
    assert opened == ["w-2024.json"]

    # Steady-state index read opens ZERO JSON files.
    opened.clear()
    idx_res = reader.research_profile_index(as_of="2026-05-01", latest_only=True)
    assert opened == []
    assert idx_res["total"] == 1
    assert idx_res["profiles"][0]["work_id"] == "w-2025-v1"

    # Pre-revision vs post-revision PIT resolution.
    assert reader.research_profile("600000.SH", as_of="2026-05-01")["base_work_id"] == "w-2025-v1"
    assert reader.research_profile("600000.SH", as_of="2026-06-20")["base_work_id"] == "w-2025-v2"
    assert reader.research_profile("600000.SH", as_of="2026-05-01", include_evolution=True)["evolution"]["evolution_id"] == "evo-1"

    # Before FY2024 disclosure -> 404 / structured batch reason.
    with pytest.raises(FileNotFoundError):
        reader.research_profile("600000.SH", as_of="2025-01-01")
    batch = reader.research_profiles(["600000.SH"], as_of="2025-01-01")
    assert batch["missing"] == [{"instrument_id": "600000.SH", "reason": "no_profile_published_as_of_date"}]

    # Undated record (unparseable published_at) never leaks into strict as_of queries.
    _make_record(
        writer, work_id="w-undated", instrument_id="600000.SH",
        report_period="2026-12-31", published_at="undated-not-iso",
    )
    assert reader.research_profile("600000.SH", as_of="2028-01-01")["base_work_id"] == "w-2025-v2"

    # Explicit historical work_id marked superseded.
    old_view = reader.research_profile("600000.SH", work_id="w-2025-v1")
    assert old_view["superseded_by_revision"] is True
    assert old_view["superseded_by_work_id"] == "w-2025-v2"

    # Verify exact equivalence between SQLite index and direct-scan fallback.
    indexed_cat = reader.research_profile_index(as_of="2026-05-01", latest_only=True)
    direct_total, direct_items = reader._direct_profile_headers(as_of="2026-05-01", latest_only=True)
    assert indexed_cat["total"] == direct_total
    assert indexed_cat["profiles"] == direct_items


def test_five_dimensional_lifecycle_overlay_and_pit_masking(tmp_path):
    quotes_db, research_db, _ = _init_mock_dbs(tmp_path)
    with sqlite3.connect(str(quotes_db)) as conn:
        conn.executemany(
            "INSERT INTO instruments VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("600101.SH", "新上市股", "SSE", "stock", "active", 1, 0, "2026-02-10 00:00:00", None),
                ("600102.SH", "AH双上市", "SSE", "stock", "active", 1, 0, "2010-01-01", None),
                ("600103.SH", "*ST逾期", "SSE", "stock", "active", 1, 1, "2012-01-01", None),
                ("600104.SH", "未来退市", "SSE", "stock", "delisted", 0, 0, "2012-01-01", "2026-07-01"),
                ("600105.SH", "歧义撤回", "SSE", "stock", "active", 1, 0, "2012-01-01", None),
            ],
        )
        conn.commit()
    with sqlite3.connect(str(research_db)) as conn:
        conn.execute("INSERT INTO official_asset_universe_snapshots VALUES ('snap-1', '2026-05-10T00:00:00+00:00')")
        conn.executemany(
            "INSERT INTO official_asset_coverage VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                ("snap-1", "600101.SH", None, 2025, "confirmed_missing", "2026-05-10", "2026-05-10"),
                ("snap-1", "600102.SH", None, 2025, "incomplete", "2026-05-10", "2026-05-10"),
            ],
        )
        conn.executemany(
            "INSERT INTO effective_annual_reports VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("a1", "600102.SH", 2025, "2025-12-31", "n1", "at1", "v1", "h-ah", "cninfo", "sn1",
                 "2026-05-05T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
                ("a2", "600104.SH", 2025, "2025-12-31", "n2", "at2", "v1", "h-del", "cninfo", "sn2",
                 "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
                ("a3", "600105.SH", 2025, "2025-12-31", "n3", "at3", "v1", "h-amb", "cninfo", "sn3",
                 "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "ambiguous", "local_valid", "production"),
            ],
        )
        conn.execute(
            "INSERT INTO official_annual_report_decisions VALUES (1, 'dec-amb', '600105.SH', 2025, 'projection_update', '', 'h-amb', 'ambiguous', '2026-04-25T00:00:00+00:00')"
        )
        conn.commit()

    overlays = compute_lifecycle_overlays(
        ["600101.SH", "600102.SH", "600103.SH", "600104.SH", "600105.SH"],
        as_of="2026-05-15",
        quotes_db=quotes_db,
        research_db=research_db,
        profile_versions={"600102.SH": (2025, "h-ah")},
        audit_opinions={"600103.SH": "disclaimer"},
    )

    # Statutory IPO guard overrides confirmed_missing.
    ipo = overlays["600101.SH"]
    assert ipo["freshness_status"] == "newly_listed_not_applicable"
    assert ipo["is_stale"] is False
    assert ipo["overdue_days"] == 0

    # A+H local_valid overrides incomplete AND records late_filing (May 5 > Apr 30).
    ah = overlays["600102.SH"]
    assert ah["freshness_status"] == "current"
    assert ah["late_filing"] is True
    assert ah["filed_after_deadline_days"] == 5

    # Orthogonal composition: overdue + *ST + disclaimer audit opinion.
    st_ov = overlays["600103.SH"]
    assert st_ov["freshness_status"] == "stale_overdue_missing_annual_report"
    assert st_ov["is_stale"] is True
    assert st_ov["overdue_days"] == 15
    assert st_ov["listing_risk_status"] == "unknown"
    assert st_ov["audit_opinion_type"] == "disclaimer"
    assert st_ov["source_reliability_warning"] is True

    current_st = compute_lifecycle_overlays(
        ["600103.SH"], quotes_db=quotes_db, research_db=research_db
    )["600103.SH"]
    assert current_st["listing_risk_status"] == "star_st_delisting_risk"

    # Future delisting masked under as_of="2026-05-15".
    del_pit = overlays["600104.SH"]
    assert del_pit["profile_lifecycle_state"] == "active"
    assert del_pit["delisted_date"] is None
    assert del_pit["listing_risk_status"] == "unknown"
    assert del_pit["listing_risk_basis"] == "historical_evidence_unavailable"

    # Without future masking (2026-08-01), delisting is visible.
    del_now = compute_lifecycle_overlays(
        ["600104.SH"], as_of="2026-08-01", quotes_db=quotes_db, research_db=research_db
    )["600104.SH"]
    assert del_now["profile_lifecycle_state"] == "frozen_delisted"
    assert del_now["delisted_date"] == "2026-07-01"

    # Ambiguous decision surfaces update_blocked_reason.
    amb = overlays["600105.SH"]
    assert amb["freshness_status"] == "stale_ambiguous_asset"
    assert amb["update_blocked_reason"] == "effective_asset_ambiguous"

    # A5: awaiting_statutory_filing before April 30 deadline & no-DB isolated root stays current.
    wait_ov = compute_lifecycle_overlays(
        ["600103.SH"], as_of="2026-03-15", quotes_db=quotes_db, research_db=research_db
    )["600103.SH"]
    assert wait_ov["freshness_status"] == "awaiting_statutory_filing"
    no_db_ov = compute_lifecycle_overlays(
        ["600109.SH"], profile_versions={"600109.SH": (2026, "h-iso")}
    )["600109.SH"]
    assert no_db_ov["freshness_status"] == "current"
    assert no_db_ov["is_stale"] is False


@pytest.mark.asyncio
async def test_api_history_and_extended_pit_routes(tmp_path):
    out = tmp_path / "output"
    writer = CompanyProfileResearchWriter(out)
    _make_record(
        writer, work_id="w-2024", instrument_id="600000.SH",
        report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00",
    )
    _make_record(
        writer, work_id="w-2025-v1", instrument_id="600000.SH",
        report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00",
        document_version="h1",
        extra_proc_identity={"change_tier": "tier_1_routine"},
    )
    _make_record(
        writer, work_id="w-2025-v2", instrument_id="600000.SH",
        report_period="2025-12-31", published_at="2026-06-15T00:00:00+00:00",
        document_version="h2",
        document_type="annual_report_correction",
        extra_proc_identity={"change_tier": "tier_4_revision"},
    )

    reader = CompanyProfileReadService(out)
    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    app.dependency_overrides[annual_profile_reader] = lambda: reader

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # History full vs PIT cutoff.
        r_hist = await client.get("/api/v1/research/company/600000.SH/annual-profile/history")
        assert r_hist.status_code == 200
        body = r_hist.json()
        assert body["available_fiscal_years"] == [2024, 2025]
        assert body["fiscal_years"][1]["revision_count"] == 2

        r_hist_pit = await client.get("/api/v1/research/company/600000.SH/annual-profile/history?as_of=2026-05-01")
        assert r_hist_pit.status_code == 200
        assert r_hist_pit.json()["fiscal_years"][1]["revision_count"] == 1

        # Invalid as_of -> 422.
        assert (await client.get("/api/v1/research/company/600000.SH/annual-profile/history?as_of=bad-date")).status_code == 422
        assert (await client.get("/api/v1/research/company/600000.SH/annual-profile?as_of=bad-date")).status_code == 422

        # Single & batch PIT queries.
        r_single = await client.get("/api/v1/research/company/600000.SH/annual-profile?as_of=2026-05-01")
        assert r_single.status_code == 200
        assert r_single.json()["base_work_id"] == "w-2025-v1"

        r_batch = await client.post(
            "/api/v1/research/company/annual-profiles/query",
            json={"instrument_ids": ["600000.SH"], "as_of": "2026-03-01"},
        )
        assert r_batch.status_code == 200
        assert r_batch.json()["profiles"][0]["base_work_id"] == "w-2024"

        # Catalog filter by change_tier.
        r_cat = await client.get("/api/v1/research/company/annual-profiles?change_tier=tier_4_revision")
        assert r_cat.status_code == 200
        assert r_cat.json()["total"] == 1
        assert r_cat.json()["profiles"][0]["work_id"] == "w-2025-v2"

        # A6: Invalid filter enum values return HTTP 422.
        for bad_q in (
            "change_tier=invalid_tier",
            "freshness_status=bogus_state",
            "listing_risk_status=unknown_risk",
            "audit_opinion_type=bad_opinion",
        ):
            assert (await client.get(f"/api/v1/research/company/annual-profiles?{bad_q}")).status_code == 422


def test_change_triage_engine_all_scenarios_and_guards():
    engine = ChangeTriageEngine(pdf_diff_mode="off")
    healthy_base = {"work_id": "w-base", "review_status": "completed", "core_complete": True, "open_core_gaps": 0}
    normal_rep = {"availability": "local_valid", "variant": "original", "decision_state": "current", "content_hash": "h-new"}
    routine_fin = {"revenue": 100.0, "gross_profit": 30.0, "total_assets": 200.0, "intangible_assets": 10.0, "gross_margin": 30.0}
    stable_pdf = _fake_artifact(["第一节 释义\n第二节 公司简介\n第三节 管理层讨论\n主营业务分产品\n产品A 60.00 10%\n产品B 40.00 10%\n重大资产和股权出售 □适用 ☑不适用\n报告期内重大资产重组情况：不适用"])

    # 1. Routine + boilerplate negation guard -> I1 (no false trigger).
    r_i1 = engine.triage_one(
        "600201.SH", fiscal_year=2025,
        master={"name": "稳健公司", "is_active": 1, "is_st": 0},
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=stable_pdf, prior_artifact=stable_pdf,
    )
    assert r_i1.planned_update_mode == "I1"
    assert r_i1.change_tier == "tier_1_routine"
    assert "重大资产重组" in r_i1.negated_boilerplate_hits

    # 2. S3 restructuring (non-negated phrase / SW L1 change) -> F2.
    r_f2 = engine.triage_one(
        "600202.SH", fiscal_year=2025,
        master={"name": "重组公司", "is_active": 1, "is_st": 0},
        industry_history=[
            {"official_industry_code": "440101", "official_start_date": "2020-01-01", "official_update_time": "2020-01-01"},
            {"official_industry_code": "280601", "official_start_date": "2025-06-01", "official_update_time": "2025-06-01"},
        ],
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
    )
    assert r_f2.planned_update_mode == "F2"
    assert r_f2.change_tier == "tier_3_regime_reset"

    # 3. S2 structural (|rev_yoy| >= 50%) -> F1.
    r_f1 = engine.triage_one(
        "600203.SH", fiscal_year=2025,
        master={"name": "成长公司", "is_active": 1, "is_st": 0},
        current_financial={**routine_fin, "revenue": 160.0},
        prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
    )
    assert r_f1.planned_update_mode == "F1"
    assert r_f1.change_tier == "tier_2_structural"

    # 4. Async financial-lag degradation: stable PDF -> I1 (degraded); missing PDF -> F1.
    r_lag_ok = engine.triage_one(
        "600204.SH", fiscal_year=2025,
        master={"name": "滞后有PDF", "is_active": 1, "is_st": 0},
        current_financial=None, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=stable_pdf, prior_artifact=stable_pdf,
    )
    assert r_lag_ok.planned_update_mode == "I1"
    assert "financial_mutations" in r_lag_ok.degraded_dimensions

    r_lag_no_pdf = engine.triage_one(
        "600205.SH", fiscal_year=2025,
        master={"name": "滞后无PDF", "is_active": 1, "is_st": 0},
        current_financial=None, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
    )
    assert r_lag_no_pdf.planned_update_mode == "F1"
    assert "financial_mutations" in r_lag_no_pdf.degraded_dimensions

    # 5. Same-year revisions: R0 (non-OCR identical) vs R1 (OCR or changed).
    rev_rep = {**normal_rep, "variant": "correction"}
    r_r0 = engine.triage_one(
        "600206.SH", fiscal_year=2025,
        master={"name": "修订无字变", "is_active": 1, "is_st": 0},
        target_report=rev_rep, existing_target_versions={"h-old"},
        baseline=healthy_base, target_artifact=stable_pdf, prior_artifact=stable_pdf,
    )
    assert r_r0.planned_update_mode == "R0"
    assert r_r0.change_tier == "tier_4_revision"

    ocr_pdf = _fake_artifact(["第一节 释义"], scanned=True)
    r_r1 = engine.triage_one(
        "600207.SH", fiscal_year=2025,
        master={"name": "修订扫描版", "is_active": 1, "is_st": 0},
        target_report=rev_rep, existing_target_versions={"h-old"},
        baseline=healthy_base, target_artifact=ocr_pdf, prior_artifact=ocr_pdf,
    )
    assert r_r1.planned_update_mode == "R1"

    # 6. Missing baseline -> F2 (initial); ambiguous/delisted -> L0.
    r_init = engine.triage_one(
        "600208.SH", fiscal_year=2025,
        master={"name": "新股", "is_active": 1, "is_st": 0},
        target_report=normal_rep, baseline=None,
    )
    assert r_init.planned_update_mode == "F2"
    assert r_init.change_tier == "initial"

    r_l0 = engine.triage_one(
        "600209.SH", fiscal_year=2025,
        master={"name": "已退市", "is_active": 0, "status": "delisted", "delisted_date": "2026-06-01"},
        target_report=normal_rep, baseline=healthy_base,
    )
    assert r_l0.planned_update_mode == "L0"
    assert r_l0.change_tier == "lifecycle_only"

    summary = summarize_triage_reports([r_i1, r_f2, r_f1, r_lag_ok, r_r0, r_r1, r_init, r_l0])
    assert summary["policy_version"] == TRIAGE_POLICY_VERSION
    assert summary["total_evaluated"] == 8
    assert summary["by_mode"]["F2"] == 2
    assert summary["by_mode"]["L0"] == 1


@pytest.mark.asyncio
async def test_batch_triage_only_and_delisted_backfill(tmp_path):
    db_dir = tmp_path / "db"
    quotes_db, research_db, financials_db = _init_mock_dbs(db_dir)
    pdf_a = tmp_path / "a.pdf"
    pdf_d = tmp_path / "d.pdf"
    pdf_a.write_bytes(b"%PDF-1.4\nactive")
    pdf_d.write_bytes(b"%PDF-1.4\ndelisted")
    ha = hashlib.sha256(pdf_a.read_bytes()).hexdigest()
    hd = hashlib.sha256(pdf_d.read_bytes()).hexdigest()

    with sqlite3.connect(str(quotes_db)) as conn:
        conn.executemany(
            "INSERT INTO instruments VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("600301.SH", "正常股", "SSE", "stock", "active", 1, 0, "2015-01-01", None),
                ("600302.SH", "退市股", "SSE", "stock", "delisted", 0, 0, "2015-01-01", "2026-06-01"),
                ("600303.SH", "缺报股", "SSE", "stock", "active", 1, 0, "2015-01-01", None),
            ],
        )
        conn.commit()
    with sqlite3.connect(str(research_db)) as conn:
        conn.executemany(
            "INSERT INTO official_document_blobs VALUES (?, ?, ?, 'valid', 'valid_pdf', '2026-04-20')",
            [(ha, str(pdf_a), pdf_a.stat().st_size), (hd, str(pdf_d), pdf_d.stat().st_size)],
        )
        conn.executemany(
            "INSERT INTO effective_annual_reports VALUES (?, ?, 2025, '2025-12-31', 'n', 'at', 'v1', ?, 'cninfo', 'sn', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')",
            [("aa", "600301.SH", ha), ("ad", "600302.SH", hd)],
        )
        conn.commit()

    # Default excludes delisted & missing PDF; include_delisted_backfill=True includes delisted.
    c_default = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir, base_dir=tmp_path)
    assert [c.instrument_id for c in c_default] == ["600301.SH"]
    c_backfill = discover_batch_candidates(
        fiscal_year=2025, db_dir=db_dir, include_delisted_backfill=True, base_dir=tmp_path
    )
    assert [c.instrument_id for c in c_backfill] == ["600301.SH", "600302.SH"]

    ckpt = tmp_path / "ckpt"
    res = await run_company_profile_annual_batch(
        fiscal_year=2025,
        update_strategy="triage_only",
        dry_run=True,
        db_dir=db_dir,
        output_root=tmp_path / "out",
        checkpoint_root=ckpt,
        notify_on_complete=False,
        base_dir=tmp_path,
    )
    assert res["status"] == "dry_run"
    # A3: active triage_only keeps missing-PDF active stock as L0.
    assert res["triage_summary"]["total_evaluated"] == 2
    assert res["triage_summary"]["by_mode"]["L0"] == 1
    assert (ckpt / "batch_progress.json").is_file()
    # Explicit IDs also classify delisted stock as L0.
    res_explicit = await run_company_profile_annual_batch(
        fiscal_year=2025,
        instrument_ids=["600301.SH", "600302.SH", "600303.SH"],
        update_strategy="triage_only",
        dry_run=True,
        db_dir=db_dir,
        output_root=tmp_path / "out",
        checkpoint_root=ckpt,
        notify_on_complete=False,
        base_dir=tmp_path,
    )
    assert res_explicit["triage_summary"]["total_evaluated"] == 3
    assert res_explicit["triage_summary"]["by_mode"]["L0"] == 2
    card = format_batch_progress_message(res_explicit)
    assert "`ST/*ST`" in card
    assert "`financial_lag=" in card
    assert "`negated_boilerplate=" in card


def test_round1_audit_regressions_a1_a2_a3_a4_a5_a7(tmp_path):
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    from research.company_profile.workpaper_review import workpaper_hash
    from tests.unit.test_research.test_company_profile_workpaper_delivery import use_review

    # A1: Positive checkmark after previous section's ☑不适用 MUST trigger F2!
    engine = ChangeTriageEngine(pdf_diff_mode="off")
    healthy_base = {"work_id": "w-base", "review_status": "completed", "core_complete": True, "open_core_gaps": 0}
    normal_rep = {"availability": "local_valid", "variant": "original", "decision_state": "current", "content_hash": "h-new"}
    routine_fin = {"revenue": 100.0, "gross_profit": 30.0, "total_assets": 200.0, "intangible_assets": 10.0, "gross_margin": 30.0}
    tricky_positive = _fake_artifact(["六、重大资产出售 □适用 ☑不适用\n七、重大资产重组 ☑适用 □不适用"])
    r_pos = engine.triage_one(
        "600401.SH", fiscal_year=2025,
        master={"name": "真重组", "is_active": 1, "is_st": 0},
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=tricky_positive,
    )
    assert r_pos.planned_update_mode == "F2"
    assert r_pos.change_tier == "tier_3_regime_reset"

    tricky_neg = _fake_artifact(["七、重大资产重组 □适用 ☑不适用"])
    r_neg = engine.triage_one(
        "600402.SH", fiscal_year=2025,
        master={"name": "无重组", "is_active": 1, "is_st": 0},
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=tricky_neg, prior_artifact=tricky_neg,
    )
    assert r_neg.planned_update_mode == "I1"
    assert "重大资产重组" in r_neg.negated_boilerplate_hits

    # A2: top_replaced -> replaced triggers F2; rank swap triggers F1.
    p_rev = _fake_artifact(["主营业务分产品\n老业务A 60.00 10%\n老业务B 40.00 10%"])
    t_replaced = _fake_artifact(["主营业务分产品\n全新主业X 60.00 10%\n老业务B 40.00 10%"])
    t_swapped = _fake_artifact(["主营业务分产品\n老业务B 60.00 10%\n老业务A 40.00 10%"])
    r_rep = engine.triage_one(
        "600403.SH", fiscal_year=2025,
        master={"name": "换主业", "is_active": 1, "is_st": 0},
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=t_replaced, prior_artifact=p_rev,
    )
    assert r_rep.planned_update_mode == "F2"
    r_swp = engine.triage_one(
        "600404.SH", fiscal_year=2025,
        master={"name": "换首位", "is_active": 1, "is_st": 0},
        current_financial=routine_fin, prior_financial=routine_fin,
        target_report=normal_rep, baseline=healthy_base,
        target_artifact=t_swapped, prior_artifact=p_rev,
    )
    assert r_swp.planned_update_mode == "F1"

    # A3: Baseline loader prefers reviewed recovery over unreviewed base (indexed + direct).
    out = tmp_path / "base_out"
    writer = CompanyProfileResearchWriter(out)
    unrev = _make_record(
        writer, work_id="w-24-unrev", instrument_id="600405.SH",
        report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00",
        review_status=None,
    )
    rev_paper = model_review(unrev.workpaper, status="completed")
    rev_link = {
        "request_id": "rec-24", "base_work_id": unrev.work_id,
        "base_workpaper_sha256": workpaper_hash(unrev.workpaper),
        "report": unrev.report.model_dump(mode="json"), "plan_sha256": "a" * 64,
    }
    rev_rec = unrev.model_copy(
        update={
            "work_id": "w-24-rev",
            "workpaper": rev_paper,
            "execution": unrev.execution.model_copy(
                update={"input_identity": unrev.execution.input_identity.model_copy(
                    update={"processing_identity": {
                        **unrev.execution.input_identity.processing_identity,
                        "workpaper_review_recovery": rev_link,
                    }}
                )}
            ),
        }
    )
    writer.persist(rev_rec)
    triage_with_root = ChangeTriageEngine(output_root=out, pdf_diff_mode="off")
    b_map, _ = triage_with_root._bulk_load_index_baselines(["600405.SH"], fiscal_year=2025, prior_fy=2024)
    assert b_map["600405.SH"]["review_status"] == "completed"
    assert b_map["600405.SH"]["work_id"] == "w-24-rev"

    # A4: independent_research_release promotion parity across default / fiscal_year / as_of.
    rel_out = tmp_path / "rel_out"
    rel_writer = CompanyProfileResearchWriter(rel_out)
    r_prev = _make_record(
        rel_writer, work_id="z-rel-prev", instrument_id="600406.SH",
        report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00",
        document_version="doc-rel", review_status="completed",
    )
    r_parent = r_prev.model_copy(update={"work_id": "a-rel-parent"})
    rel_writer.persist(r_parent)
    rel_paper = bind_workpaper_use_review(
        r_parent.workpaper, use_review(r_parent.workpaper, {"revenue": "source_checked"})
    )
    rel_proc = {
        **r_parent.execution.input_identity.processing_identity,
        "workpaper_review_recovery": {
            "request_id": "rel-rec", "base_work_id": r_parent.work_id,
            "base_workpaper_sha256": workpaper_hash(r_parent.workpaper),
            "report": r_parent.report.model_dump(mode="json"), "plan_sha256": "b" * 64,
        },
        "independent_research_release": {
            "release_id": "rel-1",
            "previous_root_work_id": r_prev.work_id,
            "previous_root_workpaper_sha256": workpaper_hash(r_prev.workpaper),
            "previous_reading_work_id": r_prev.work_id,
            "previous_reading_workpaper_sha256": workpaper_hash(r_prev.workpaper),
        },
        "addendum_sources": [{"published_at": "2026-05-10T00:00:00+00:00"}],
    }
    r_rel = r_parent.model_copy(
        update={
            "work_id": "w-rel-succ",
            "workpaper": rel_paper,
            "execution": r_parent.execution.model_copy(
                update={"input_identity": r_parent.execution.input_identity.model_copy(
                    update={"processing_identity": rel_proc}
                )}
            ),
        }
    )
    rel_writer.persist(r_rel)
    rel_reader = CompanyProfileReadService(rel_out)
    assert rel_reader.research_profile("600406.SH")["base_work_id"] == "w-rel-succ"
    assert rel_reader.research_profile("600406.SH", fiscal_year=2025)["base_work_id"] == "w-rel-succ"
    assert rel_reader.research_profile("600406.SH", as_of="2026-05-01")["base_work_id"] == "z-rel-prev"
    assert rel_reader.research_profile("600406.SH", as_of="2026-05-20")["base_work_id"] == "w-rel-succ"

    # A5: pending_revision_update filter works via list_profile_headers(include_metadata=True).
    db_dir = tmp_path / "pend_db"
    qdb, rdb, _ = _init_mock_dbs(db_dir)
    with sqlite3.connect(str(qdb)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600406.SH', '修订股', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb)) as conn:
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('ax', '600406.SH', 2025, '2025-12-31', 'n', 'at', 'v2', 'doc-newer', 'cninfo', 'sn', '2026-06-01T00:00:00+00:00', 'annual_report', 'correction', 1, 'current', 'local_valid', 'production')"
        )
        conn.commit()
    pend_reader = CompanyProfileReadService(rel_out, db_dir=db_dir)
    pend_cat = pend_reader.research_profile_index(
        freshness_status="pending_revision_update",
        as_of="2026-07-01",
        latest_only=True,
    )
    assert pend_cat["total"] == 1
    assert pend_reader.research_profile_history("600406.SH", as_of="2026-07-01")["freshness_and_lifecycle"]["pending_revision_update"] is True

    # A7: /history direct-scan fallback preserves evolution_records identically.
    evo_dir = rel_out / EVOLUTION_STORAGE_NAMESPACE
    evo_dir.mkdir(parents=True)
    (evo_dir / "evo-rel.json").write_text(
        json.dumps({
            "schema_version": EVOLUTION_STORAGE_NAMESPACE,
            "evolution_id": "evo-rel",
            "instrument_id": "600406.SH",
            "evolution_kind": "same_year_revision",
            "from_fiscal_year": 2025,
            "to_fiscal_year": 2025,
            "from_work_id": "w-rel-base",
            "to_work_id": "w-rel-succ",
            "summary": {"updated_metrics_count": 1},
        }),
        encoding="utf-8",
    )
    indexed_hist = pend_reader.research_profile_history("600406.SH")
    assert len(indexed_hist["evolution_records"]) == 1
    # Remove index & force read-only fallback via monkeypatch.
    import os
    for p in rel_out.glob(f"{READ_INDEX_FILENAME}*"):
        p.unlink()
    os.chmod(rel_out, 0o555)
    try:
        ro_hist = CompanyProfileReadService(rel_out, db_dir=db_dir).research_profile_history("600406.SH")
        assert ro_hist["evolution_records"] == indexed_hist["evolution_records"]
    finally:
        os.chmod(rel_out, 0o755)


def test_round2_audit_regressions_r2_a1_r2_a2(tmp_path, monkeypatch):
    # R2-A2: processing_identity.addendum_sources & audit_opinion parity across ALL 4 read paths.
    out = tmp_path / "r2_out"
    writer = CompanyProfileResearchWriter(out)
    _make_record(
        writer,
        work_id="w-r2-v1",
        instrument_id="600501.SH",
        report_period="2025-12-31",
        published_at="2026-04-20T00:00:00+00:00",
        document_version="h-r2-v1",
        review_status="completed",
        extra_proc_identity={
            "addendum_sources": [{"published_at": "2026-05-10T00:00:00+00:00"}],
            "audit_opinion": {"opinion_type": "qualified"},
            "regime": {"regime_id": "reg-2025", "is_transition_year": True},
            "update_metadata": {"update_mode": "R1", "change_tier": "tier_4_revision"},
        },
    )
    _make_record(
        writer,
        work_id="w-r2-v2",
        instrument_id="600501.SH",
        report_period="2025-12-31",
        published_at="2026-06-15T00:00:00+00:00",
        document_version="h-r2-v2",
        document_type="annual_report_correction",
        review_status="completed",
        extra_proc_identity={
            "audit_opinion": {"opinion_type": "disclaimer"},
            "change_tier": "tier_4_revision",
        },
    )

    reader = CompanyProfileReadService(out)
    stats = reader.ensure_index()
    assert stats["total_files"] == 2
    with sqlite3.connect(str(out / READ_INDEX_FILENAME)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM record_files WHERE work_id = 'w-r2-v1'").fetchone()
        assert row["effective_knowledge_date"] == "2026-05-10"
        assert row["audit_opinion_type"] == "qualified"
        assert row["regime_id"] == "reg-2025"
        assert row["is_transition_year"] == 1
        assert row["update_mode"] == "R1"
        assert row["change_tier"] == "tier_4_revision"

    # Masked before 2026-05-10 across all 4 read paths.
    with pytest.raises(FileNotFoundError):
        reader.research_profile("600501.SH", as_of="2026-05-01")
    assert reader.research_profiles(["600501.SH"], as_of="2026-05-01")["delivered"] == 0
    assert reader.research_profile_index(as_of="2026-05-01")["total"] == 0
    assert reader.research_profile_history("600501.SH", as_of="2026-05-01")["available_fiscal_years"] == []

    # Visible on 2026-05-10 with audit_opinion_type='qualified' across all 4 read paths (v2 still hidden).
    p_single = reader.research_profile("600501.SH", as_of="2026-05-10")
    assert p_single["base_work_id"] == "w-r2-v1"
    assert p_single["freshness_and_lifecycle"]["audit_opinion_type"] == "qualified"
    p_batch = reader.research_profiles(["600501.SH"], as_of="2026-05-10")
    assert p_batch["profiles"][0]["base_work_id"] == "w-r2-v1"
    assert p_batch["profiles"][0]["freshness_and_lifecycle"]["audit_opinion_type"] == "qualified"
    p_idx = reader.research_profile_index(as_of="2026-05-10", audit_opinion_type="qualified")
    assert p_idx["total"] == 1
    assert p_idx["profiles"][0]["work_id"] == "w-r2-v1"
    indexed_hist = reader.research_profile_history("600501.SH", as_of="2026-05-10")
    assert indexed_hist["freshness_and_lifecycle"]["audit_opinion_type"] == "qualified"
    assert indexed_hist["fiscal_years"][0]["revision_count"] == 1

    # R2-A1: /history direct-scan fallback (synced=False) must NOT leak future v2 into overlay.
    db_dir = tmp_path / "r2_db"
    qdb, rdb, _ = _init_mock_dbs(db_dir)
    with sqlite3.connect(str(qdb)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600501.SH', '二审股', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb)) as conn:
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a1', '600501.SH', 2025, '2025-12-31', 'n', 'at', 'v1', 'h-r2-v1', 'cninfo', 'sn', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')"
        )
        conn.commit()
    db_reader = CompanyProfileReadService(out, db_dir=db_dir)
    idx_hist_db = db_reader.research_profile_history("600501.SH", as_of="2026-05-10")
    assert idx_hist_db["freshness_and_lifecycle"]["audit_opinion_type"] == "qualified"
    assert idx_hist_db["freshness_and_lifecycle"]["pending_revision_update"] is False

    monkeypatch.setattr(db_reader._read_index(), "sync_with_details", lambda **kwargs: (False, ()))
    direct_hist_db = db_reader.research_profile_history("600501.SH", as_of="2026-05-10")
    assert direct_hist_db == idx_hist_db


def test_audit_fix_2_r2_a2_a3_decisions_and_current_filter(tmp_path):
    """Audit-Fix-2 R2-A2 & R2-A3: decision contract + no historical lock-in + decision_state='current' filter."""
    from research.company_profile.batch_candidates import discover_batch_candidates
    from research.company_profile.change_triage import ChangeTriageEngine
    from research.company_profile.lifecycle_overlay import compute_lifecycle_overlays
    from research.company_profile.read_index import _CompanyProfileReadIndex

    db_dir = tmp_path / "af2_db"
    out = tmp_path / "af2_out"
    out.mkdir(parents=True, exist_ok=True)
    pdf = tmp_path / "af2.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    qdb, rdb, _ = _init_mock_dbs(db_dir)

    with sqlite3.connect(str(qdb)) as conn:
        conn.executemany(
            "INSERT INTO instruments VALUES (?,?,?,?,?,?,?,?,?)",
            [
                ("600901.SH", "撤回股", "SSE", "stock", "active", 1, 0, "2015-01-01", None),
                ("600902.SH", "解歧股", "SSE", "stock", "active", 1, 0, "2015-01-01", None),
                ("600903.SH", "未决股", "SSE", "stock", "active", 1, 0, "2015-01-01", None),
            ],
        )
        conn.commit()

    with sqlite3.connect(str(rdb)) as conn:
        conn.executemany(
            "INSERT INTO official_document_blobs VALUES (?,?,?,?,?,?)",
            [
                ("h-902", str(pdf), 100, "valid", "valid_pdf", "2026-04-20"),
                ("h-903", str(pdf), 100, "valid", "valid_pdf", "2026-04-20"),
            ],
        )
        # 600901.SH has NO row in effective_annual_reports (deleted on withdrawal tombstone).
        # 600902.SH is recovered to decision_state='current'.
        # 600903.SH is local_valid but decision_state='ambiguous' -> MUST NOT be candidate or effective version.
        conn.executemany(
            "INSERT INTO effective_annual_reports VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                ("a-902", "600902.SH", 2025, "2025-12-31", "n2", "t2", "v2", "h-902", "cninfo", "s2", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
                ("a-903", "600903.SH", 2025, "2025-12-31", "n3", "t3", "v3", "h-903", "cninfo", "s3", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "ambiguous", "local_valid", "production"),
            ],
        )
        conn.executemany(
            "INSERT INTO official_annual_report_decisions VALUES (?,?,?,?,?,?,?,?,?)",
            [
                # Production tombstone shape: decision_kind='withdrawn_without_replacement', decision_state='withdrawn'
                (1, "d-901", "600901.SH", 2025, "withdrawn_without_replacement", "h-901", None, "withdrawn", "2026-05-05T00:00:00+00:00"),
                # Historical ambiguous superseded by higher decision_sequence current decision
                (2, "d-902-old", "600902.SH", 2025, "conflict", None, None, "ambiguous", "2026-04-25T00:00:00+00:00"),
                (3, "d-902-new", "600902.SH", 2025, "replacement", None, "h-902", "current", "2026-04-28T00:00:00+00:00"),
            ],
        )
        conn.commit()

    overlays = compute_lifecycle_overlays(
        ["600901.SH", "600902.SH"],
        db_dir=db_dir,
        output_root=out,
        as_of="2026-06-01",
        profile_versions={"600901.SH": (2025, "h-901"), "600902.SH": (2025, "h-902")},
    )
    assert overlays["600901.SH"]["freshness_status"] == "stale_withdrawn_without_replacement"
    assert overlays["600902.SH"]["freshness_status"] != "stale_ambiguous_asset"

    triage_rows = {
        r.instrument_id: r
        for r in ChangeTriageEngine(db_dir=db_dir, output_root=out).triage_batch(
            ["600901.SH", "600902.SH"], fiscal_year=2025
        )
    }
    assert triage_rows["600901.SH"].planned_update_mode == "L0"
    assert "withdrawn_without_replacement" in triage_rows["600901.SH"].reasons
    assert "ambiguous_asset_conflict" not in triage_rows["600902.SH"].reasons

    # R2-A3: ambiguous/non-current row excluded from candidates and read_index.effective_versions()
    cands = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir, st_inclusion_policy="all_active_st")
    assert [c.instrument_id for c in cands] == ["600902.SH"]
    idx = _CompanyProfileReadIndex(out, research_db=rdb)
    eff = idx.effective_versions({"600902.SH", "600903.SH"})
    assert eff == {("600902.SH", "2025-12-31"): "h-902"}
