"""Offline unit tests for Phase 2 Milestone 2:
- Backward-compatible V3 addendum fields & byte-identical legacy serialization
- versioned_work_identity_hash addendum digest isolation
- Prior same-report reading chain consolidation (enrichment + recovery)
- Deterministic PDF section diff, OCR guard, unread restatement guard, companion notice dedup
- Mode R0 0-LLM shifted-page re-anchoring, UseReview preservation, R0 -> R1 escalation
- Mode R1 S4a-1 targeted patch, local verification, modified-fact UseReview warning, R1 -> F1
- S4b standalone correction notice (addendum_sources, isolated work_id, precedence, no_impact/pending)
- S4c skipped_intermediate_versions, S4d retroactive prior-year isolation
- Decoupled evolution persistence failure resilience & GET /annual-profile/diff (200/404/422)
- Batch update_strategy='revisions_only'
"""

from __future__ import annotations

import copy
import hashlib
import os
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from api.company_profile_routes import annual_profile_reader, router
from research.company_profile.batch_service import run_company_profile_annual_batch
from research.company_profile.evolution import (
    EVOLUTION_SCHEMA_VERSION,
    build_same_year_revision_evolution,
    load_profile_evolution_diff,
)
from research.company_profile.read_index import READ_INDEX_FILENAME
from research.company_profile.read_plans import _record_processing_identity
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.revision_diff import (
    consolidate_prior_snapshot_for_revision,
    discover_correction_notices,
    plan_same_year_revision,
    screen_correction_notice_impact,
)
from research.company_profile.revision_executor import (
    execute_mode_r0_reanchor,
    execute_mode_r1_targeted_patch,
    execute_s4b_correction_addendum,
    run_same_year_revision,
)
from research.company_profile.runtime import (
    CompanyProfileResearchWriter,
    CompanyProfileRuntimeRecordV3,
    CompanyProfileStageRuntime,
)
from research.company_profile.work_repository import versioned_work_identity_hash
from research.company_profile.workpaper_delivery import (
    bind_workpaper_use_review,
    project_workpaper_delivery,
)
from research.company_profile.workpaper_llm import workpaper_processing_identity
from research.company_profile.workpaper_review import workpaper_hash
from research.company_profile.workpaper_schema import (
    CompanyProfileWorkpaper,
    WorkpaperAddendumSource,
)
from research.company_profile.workpaper_validation import WorkpaperEvidence, WorkpaperSpan
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _Provider, _report
from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review, use_review


def _make_base_record(
    writer: CompanyProfileResearchWriter,
    *,
    work_id: str,
    instrument_id: str = "600601.SH",
    report_period: str = "2025-12-31",
    published_at: str = "2026-04-20T00:00:00+00:00",
    document_version: str = "hash-orig-v1",
    with_use_review: bool = True,
) -> CompanyProfileRuntimeRecordV3:
    runtime = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    report = _report().model_copy(
        update={
            "instrument_id": instrument_id,
            "report_period": report_period,
            "published_at": published_at,
            "document_version": document_version,
        }
    )
    item = {
        "work_id": work_id,
        "report": report,
        "pages": PAGES,
        "processing_identity": workpaper_processing_identity(real=False),
    }
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    rec = CompanyProfileRuntimeRecordV3.model_validate_json(writer.latest_path().read_bytes())
    paper = model_review(rec.workpaper, status="completed")
    if with_use_review:
        paper = bind_workpaper_use_review(paper, use_review(paper, {"revenue": "source_checked"}))
    rec = rec.model_copy(update={"workpaper": paper})
    writer.persist(rec)
    return rec


def _shift_pages(pages: list[dict[str, Any]], *, extra_cover_pages: int = 2) -> list[dict[str, Any]]:
    shifted: list[dict[str, Any]] = []
    for idx in range(extra_cover_pages):
        shifted.append({"page": idx + 1, "text": f"封面及目录调整页 {idx + 1}\n无实质内容变化。\n"})
    for p in pages:
        shifted.append({**p, "page": int(p["page"]) + extra_cover_pages})
    return shifted


class _FakeRevisionProvider:
    def __init__(self, repair_resp: dict[str, Any], verify_resp: dict[str, Any]) -> None:
        self._repair_resp = repair_resp
        self._verify_resp = verify_resp
        self.calls: list[str] = []

    def repair(self, request: dict[str, Any]) -> dict[str, Any]:
        self.calls.append("repair")
        return copy.deepcopy(self._repair_resp)

    def verify(self, request: dict[str, Any]) -> dict[str, Any]:
        self.calls.append("verify")
        return copy.deepcopy(self._verify_resp)


def _init_rev_db(db_dir: Path) -> tuple[Path, Path]:
    db_dir.mkdir(parents=True, exist_ok=True)
    quotes_db = db_dir / "quotes.db"
    research_db = db_dir / "research.db"
    with sqlite3.connect(str(quotes_db)) as conn:
        conn.execute(
            "CREATE TABLE instruments (instrument_id TEXT PRIMARY KEY, name TEXT, exchange TEXT, type TEXT, status TEXT, is_active INTEGER, is_st INTEGER, listed_date TEXT, delisted_date TEXT)"
        )
        conn.commit()
    with sqlite3.connect(str(research_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE effective_annual_reports (
                asset_id TEXT, instrument_id TEXT, fiscal_year INTEGER, report_period TEXT,
                announcement_id TEXT, attachment_id TEXT, version_id TEXT, content_hash TEXT,
                source TEXT, source_announcement_id TEXT, published_at TEXT, document_family TEXT,
                variant TEXT, is_full_report INTEGER, decision_state TEXT, availability TEXT,
                visibility_state TEXT
            );
            CREATE TABLE official_announcements (
                announcement_id TEXT PRIMARY KEY, source_announcement_id TEXT,
                instrument_id TEXT, title TEXT, published_at TEXT, status TEXT
            );
            CREATE TABLE official_announcement_attachments (
                attachment_id TEXT PRIMARY KEY, announcement_id TEXT, metadata_json TEXT
            );
            CREATE TABLE official_document_blobs (
                content_hash TEXT PRIMARY KEY, canonical_path TEXT, content_length INTEGER,
                integrity_status TEXT, signature_status TEXT, first_available_at TEXT
            );
            """
        )
        conn.commit()
    return quotes_db, research_db


def test_legacy_v3_serialization_and_work_identity_hash_invariance(tmp_path):
    writer = CompanyProfileResearchWriter(tmp_path / "out")
    rec = _make_base_record(writer, work_id="w-legacy-1")
    dumped = rec.workpaper.model_dump(mode="json")
    assert "addendum_sources" not in dumped
    for ev in dumped["evidence"]:
        assert "evidence_source_kind" not in ev
        assert "addendum_announcement_id" not in ev
    assert hashlib.sha256(rec.workpaper.model_dump_json().encode()).hexdigest() == workpaper_hash(rec.workpaper)

    # versioned_work_identity_hash stays identical when addendum_hashes is empty.
    h_base = versioned_work_identity_hash("proc-abc", "600601.SH", "doc-v1")
    h_empty = versioned_work_identity_hash("proc-abc", "600601.SH", "doc-v1", addendum_hashes=())
    h_add1 = versioned_work_identity_hash("proc-abc", "600601.SH", "doc-v1", addendum_hashes=("add-a",))
    h_add2 = versioned_work_identity_hash("proc-abc", "600601.SH", "doc-v1", addendum_hashes=("add-b", "add-a"))
    assert h_base == h_empty
    assert h_add1 != h_base
    assert h_add2 != h_add1


def test_mode_r0_shifted_pages_enrichment_consolidation_and_guards(tmp_path):
    out = tmp_path / "out"
    writer = CompanyProfileResearchWriter(out)
    base_rec = _make_base_record(writer, work_id="w-r0-base")

    # Add a same-report enrichment reading to verify consolidation.
    e_raw = base_rec.workpaper.model_dump(mode="json")
    extra_fact = copy.deepcopy(e_raw["elements"]["business_structure"]["facts"][0])
    extra_fact["fact_id"] = "supp-fact-1"
    for el in e_raw["elements"].values():
        el.update(status="unclear", facts=[], limitations=["非目标"])
    e_raw["elements"]["products_services"] = {"status": "observed", "facts": [extra_fact], "limitations": []}
    e_raw.pop("use_review", None)
    e_raw.pop("quality_review", None)
    e_paper = CompanyProfileWorkpaper.model_validate(e_raw)
    base_proc = _record_processing_identity(base_rec)
    e_plan = {
        "schema_version": "company_profile_enrichment.v1",
        "request_id": "req-e1",
        "base_work_id": base_rec.work_id,
        "base_workpaper_sha256": workpaper_hash(base_rec.workpaper),
        "report": base_rec.report.model_dump(mode="json"),
        "targets": [{"element": "products_services", "question": "产品?"}],
    }
    e_rec = base_rec.model_copy(
        update={
            "work_id": "w-r0-supp",
            "workpaper": e_paper,
            "execution": base_rec.execution.model_copy(
                update={"input_identity": base_rec.execution.input_identity.model_copy(
                    update={"processing_identity": {**base_proc, "workpaper_enrichment": e_plan}}
                )}
            ),
        }
    )
    writer.persist(e_rec)

    consolidated = consolidate_prior_snapshot_for_revision(
        [base_rec, e_rec], base_rec, record_identity_fn=_record_processing_identity
    )
    assert set(consolidated.absorbed_predecessor_work_ids) == {"w-r0-base", "w-r0-supp"}

    # Shifted pages (zero text change in read sections) -> Mode R0 (0 LLM)!
    shifted = _shift_pages(PAGES, extra_cover_pages=2)
    new_report = base_rec.report.model_copy(
        update={
            "document_version": "hash-corr-v2",
            "document_type": "annual_report_correction",
            "published_at": "2026-06-15T00:00:00+00:00",
        }
    )
    plan = plan_same_year_revision(
        consolidated,
        prior_pages=PAGES,
        new_pages=shifted,
        new_document_version=new_report.document_version,
        fiscal_year=2025,
        companion_notices_absorbed=[{"announcement_id": "ann-comp-1"}],
        skipped_intermediate_versions=["hash-inter-v1.5"],
        asset_decision_id="dec-rep-1",
    )
    assert plan.recommended_mode == "R0"
    assert plan.revision_diff_scope == "outside_reading_scope"

    res = execute_mode_r0_reanchor(
        consolidated, plan, new_report=new_report, new_pages=shifted, writer=writer
    )
    assert res.status == "completed"
    assert res.actual_mode == "R0"
    assert res.llm_calls == 0
    assert res.reconciliation_status == "completed"
    assert res.companion_notices_absorbed == ("ann-comp-1",)
    assert res.skipped_intermediate_versions == ("hash-inter-v1.5",)

    # Verify byte-level spans, UseReview preservation, and /diff evolution record.
    saved = CompanyProfileRuntimeRecordV3.model_validate_json(Path(res.snapshot_path).read_bytes())
    saved.workpaper.validate_pages(shifted)
    assert all(e.document_version == "hash-corr-v2" for e in saved.workpaper.evidence)
    assert saved.workpaper.use_review is not None
    assert saved.workpaper.use_review.report == new_report
    assert project_workpaper_delivery(saved.workpaper)["counts"] == project_workpaper_delivery(consolidated.paper)["counts"]

    diff = load_profile_evolution_diff(out, "600601.SH")
    assert diff["schema_version"] == EVOLUTION_SCHEMA_VERSION
    assert diff["evolution_kind"] == "same_year_revision"
    assert diff["companion_notices_absorbed"] == ["ann-comp-1"]
    assert diff["skipped_intermediate_versions"] == ["hash-inter-v1.5"]
    assert diff["summary"]["carried_unchanged_count"] >= 2

    # OCR guard blocks R0 -> F1.
    ocr_plan = plan_same_year_revision(
        consolidated, prior_pages=PAGES, new_pages=shifted,
        new_document_version="hash-ocr", fiscal_year=2025, ocr_recovered=True,
    )
    assert ocr_plan.recommended_mode == "F1"
    assert ocr_plan.r0_blocked_reason == "ocr_scan_revision"

    # Unread restatement heading blocks R0 -> R1.
    restated_pages = [*shifted, {"page": 99, "text": "第十一节 前期会计差错更正\n本节披露重大重述事项。\n"}]
    rs_plan = plan_same_year_revision(
        consolidated, prior_pages=PAGES, new_pages=restated_pages,
        new_document_version="hash-rs", fiscal_year=2025,
    )
    assert rs_plan.recommended_mode == "R1"
    assert rs_plan.r0_blocked_reason == "unread_restatement_heading"

    # Broken cited quote escalates directly to F1 because all read sections changed.
    broken_pages = copy.deepcopy(shifted)
    assert "存贷款" in broken_pages[3]["text"]
    broken_pages[3]["text"] = broken_pages[3]["text"].replace("存贷款", "存贷业务")
    esc_res = run_same_year_revision(
        consolidated, new_report=new_report, prior_pages=PAGES,
        new_pages=broken_pages, writer=writer, provider=None,
    )
    assert esc_res.status == "escalated_to_f1"
    assert esc_res.reason == "read_section_text_changed"

    # R0 runtime validation failure escalates with escalated_from="R0".
    import research.company_profile.revision_executor as _rev_exec

    orig_r0 = _rev_exec.execute_mode_r0_reanchor

    def _boom(*args, **kwargs):
        raise ValueError("simulated_r0_validation_failure")

    _rev_exec.execute_mode_r0_reanchor = _boom
    try:
        r0_esc = run_same_year_revision(
            consolidated, new_report=new_report, prior_pages=PAGES,
            new_pages=shifted, writer=writer, provider=None,
        )
    finally:
        _rev_exec.execute_mode_r0_reanchor = orig_r0
    assert r0_esc.status == "escalated_to_f1"
    assert r0_esc.escalated_from == "R0"
    assert "simulated_r0_validation_failure" in r0_esc.reason


def test_mode_r1_s4a1_s4b_and_use_review_warning(tmp_path):
    out = tmp_path / "out"
    writer = CompanyProfileResearchWriter(out)
    base_rec = _make_base_record(writer, work_id="w-r1-base", with_use_review=True)
    consolidated = consolidate_prior_snapshot_for_revision(
        [base_rec], base_rec, record_identity_fn=_record_processing_identity
    )
    # Pick a fact that has a UseReview decision so we verify re-review warning.
    first_dec = base_rec.workpaper.use_review.decisions[0]
    target_fid = first_dec.fact_id
    target_elem = next(
        en for en, el in base_rec.workpaper.elements.model_dump().items()
        if any(f["fact_id"] == target_fid for f in el["facts"])
    )
    orig_fact = next(
        f for f in getattr(base_rec.workpaper.elements, target_elem).facts
        if f.fact_id == target_fid
    )
    # Add extra fact count > 3 so 1 modified fact stays <= 30% threshold.
    # For S4a-1, test >30% escalation first when only 2 facts exist.
    new_report = base_rec.report.model_copy(
        update={
            "document_version": "hash-r1-v2",
            "document_type": "annual_report_correction",
            "published_at": "2026-06-20T00:00:00+00:00",
        }
    )
    modified_fact = orig_fact.model_copy(update={"text": orig_fact.text + "（更正补充说明）"})
    provider = _FakeRevisionProvider(
        repair_resp={"updated_facts": [{"element": target_elem, "fact": modified_fact.model_dump(mode="json")}]},
        verify_resp={"accepted_fact_ids": [target_fid]},
    )
    plan = plan_same_year_revision(
        consolidated, prior_pages=PAGES, new_pages=PAGES,
        new_document_version=new_report.document_version, fiscal_year=2025,
    )
    # Inject >30% vs <=30% scenario cleanly: pad base with 3 extra dummy facts sharing same evidence.
    padded_dict = base_rec.workpaper.model_dump(mode="json")
    for i in range(4):
        df = orig_fact.model_dump(mode="json")
        df["fact_id"] = f"pad-{i}"
        padded_dict["elements"][target_elem]["facts"].append(df)
    padded_dict.pop("use_review", None)
    padded_paper = CompanyProfileWorkpaper.model_validate(padded_dict)
    padded_paper = bind_workpaper_use_review(
        padded_paper, use_review(padded_paper, {"revenue": "source_checked", "main": "source_checked"})
    )
    padded_rec = base_rec.model_copy(update={"workpaper": padded_paper})
    padded_cons = consolidate_prior_snapshot_for_revision(
        [padded_rec], padded_rec, record_identity_fn=_record_processing_identity
    )
    r1_res = execute_mode_r1_targeted_patch(
        padded_cons, plan, new_report=new_report, new_pages=PAGES,
        provider=provider, writer=writer,
    )
    assert r1_res.status == "completed"
    assert r1_res.actual_mode == "R1"
    assert r1_res.llm_calls == 2
    assert any("原人工限用对应原文已修订" in n for n in r1_res.affected_use_review_notices)
    saved_r1 = CompanyProfileRuntimeRecordV3.model_validate_json(Path(r1_res.snapshot_path).read_bytes())
    assert all(d.fact_id != target_fid for d in saved_r1.workpaper.use_review.decisions)

    # S4b standalone correction notice: pending_pdf_acquisition & no_profile_impact.
    assert screen_correction_notice_impact(None, local_pdf_exists=False)["disposition"] == "pending_pdf_acquisition"
    assert screen_correction_notice_impact("公司董事简历排版错别字更正。", local_pdf_exists=True)["disposition"] == "no_profile_impact"

    # S4b impact_confirmed creates isolated work_id & outranks original on default read!
    notice_text = "关于2025年年度报告营业收入与主营业务表述的更正公告：\n" + orig_fact.text
    notice_pages = [{"page": 1, "text": notice_text}]
    n_span = WorkpaperSpan(page=1, start=0, end=len(notice_text), quote=notice_text)
    s4b_fact = orig_fact.model_copy(
        update={"text": orig_fact.text + "（公告更正）", "evidence_ids": ("ev-add-1",)}
    )
    s4b_ev = WorkpaperEvidence(
        evidence_id="ev-add-1",
        document_version="hash-notice-1",
        section_path=("更正公告",),
        physical_pages=(1,),
        source_spans=(n_span,),
        evidence_source_kind="correction_addendum",
        addendum_announcement_id="ann-s4b-1",
    )
    s4b_provider = _FakeRevisionProvider(
        repair_resp={
            "new_evidence": [s4b_ev.model_dump(mode="json")],
            "updated_facts": [{"element": target_elem, "fact": s4b_fact.model_dump(mode="json")}],
        },
        verify_resp={"accepted_fact_ids": [target_fid]},
    )
    s4b_res = execute_s4b_correction_addendum(
        padded_cons,
        notice={
            "announcement_id": "ann-s4b-1",
            "content_hash": "hash-notice-1",
            "title": "2025年年度报告（更正公告）",
            "published_at": "2026-06-25T00:00:00+00:00",
        },
        primary_pages=PAGES,
        notice_pages=notice_pages,
        provider=s4b_provider,
        writer=writer,
    )
    assert s4b_res.status == "completed"
    assert s4b_res.work_id != padded_rec.work_id
    saved_s4b = CompanyProfileRuntimeRecordV3.model_validate_json(Path(s4b_res.snapshot_path).read_bytes())
    assert saved_s4b.workpaper.addendum_sources is not None
    assert saved_s4b.report.document_version == base_rec.report.document_version
    saved_s4b.workpaper.validate_pages(PAGES, addendum_pages={"hash-notice-1": notice_pages})

    # Verify non-as_of default read & latest_only catalog prefer S4b successor by effective_knowledge_date!
    reader = CompanyProfileReadService(out)
    reader.ensure_index()
    assert reader.research_profile("600601.SH")["base_work_id"] == s4b_res.work_id
    assert reader.research_profile_index(latest_only=True)["profiles"][0]["work_id"] == s4b_res.work_id
    # Strict PIT before addendum date returns unpatched base!
    assert reader.research_profile("600601.SH", as_of="2026-05-01")["base_work_id"] == base_rec.work_id
    # Verify WorkpaperAddendumSource round-trip cleanly.
    assert isinstance(saved_s4b.workpaper.addendum_sources[0], WorkpaperAddendumSource)


def test_companion_dedup_s4d_isolation_and_evolution_failure_resilience(tmp_path, monkeypatch):
    db_dir = tmp_path / "db"
    _, rdb = _init_rev_db(db_dir)
    with sqlite3.connect(str(rdb)) as conn:
        conn.executemany(
            "INSERT INTO official_announcements VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("ann-c1", "s1", "600601.SH", "2025年年度报告（更正公告）", "2026-12-27T16:00:00+00:00", "published"),
                ("ann-s1", "s2", "600601.SH", "2025年年度报告（补充公告）", "2026-12-30T16:00:00+00:00", "published"),
            ],
        )
        conn.commit()
    absorbed, standalone = discover_correction_notices(
        rdb, "600601.SH", 2025, full_replacement_published_at="2026-12-27T16:00:00+00:00"
    )
    assert [n["announcement_id"] for n in absorbed] == ["ann-c1"]
    assert absorbed[0]["status"] == "companion_notice_absorbed_by_full_revision"
    assert [n["announcement_id"] for n in standalone] == ["ann-s1"]

    # S4d retroactive prior-year revision must never displace FY2025 default profile.
    out = tmp_path / "s4d_out"
    writer = CompanyProfileResearchWriter(out)
    r24 = _make_base_record(
        writer, work_id="w-24-orig", report_period="2024-12-31",
        published_at="2025-04-20T00:00:00+00:00", document_version="h24-v1",
    )
    _make_base_record(
        writer, work_id="w-25-cur", report_period="2025-12-31",
        published_at="2026-04-20T00:00:00+00:00", document_version="h25-v1",
    )
    cons24 = consolidate_prior_snapshot_for_revision(
        [r24], r24, record_identity_fn=_record_processing_identity
    )
    shifted = _shift_pages(PAGES, extra_cover_pages=1)
    rep24_v2 = r24.report.model_copy(
        update={"document_version": "h24-v2", "published_at": "2026-07-01T00:00:00+00:00"}
    )
    # Simulate evolution persistence failure -> snapshot MUST stay intact!
    def boom(_record):
        raise OSError("disk full on evolution")
    monkeypatch.setattr(writer, "persist_evolution", boom)
    res24 = run_same_year_revision(
        cons24, new_report=rep24_v2, prior_pages=PAGES, new_pages=shifted,
        writer=writer, is_retroactive_prior_year=True,
    )
    assert res24.status == "completed"
    assert res24.reconciliation_status == "failed_pending_retry"
    assert Path(res24.snapshot_path).is_file()

    reader = CompanyProfileReadService(out)
    assert reader.research_profile("600601.SH")["base_work_id"] == "w-25-cur"
    assert reader.research_profile("600601.SH", fiscal_year=2024)["base_work_id"] == res24.work_id


@pytest.mark.asyncio
async def test_api_diff_endpoint_and_batch_revisions_only(tmp_path):
    out = tmp_path / "diff_out"
    writer = CompanyProfileResearchWriter(out)
    r1 = _make_base_record(writer, work_id="w-d1", document_version="hd1")
    r2 = _make_base_record(writer, work_id="w-d2", document_version="hd2", published_at="2026-06-15T00:00:00+00:00")
    evo = build_same_year_revision_evolution(
        instrument_id="600601.SH", from_work_id=r1.work_id, from_paper=r1.workpaper,
        to_work_id=r2.work_id, to_paper=r2.workpaper, update_mode="R0",
    )
    writer.persist_evolution(evo)
    reader = CompanyProfileReadService(out)
    reader.ensure_index()

    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    app.dependency_overrides[annual_profile_reader] = lambda: reader

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/api/v1/research/company/600601.SH/annual-profile/diff")).status_code == 200
        assert (await client.get(
            f"/api/v1/research/company/600601.SH/annual-profile/diff?from_work_id={r1.work_id}&to_work_id={r2.work_id}"
        )).status_code == 200
        assert (await client.get(
            "/api/v1/research/company/600601.SH/annual-profile/diff?from_fiscal_year=2025&to_fiscal_year=2025"
        )).status_code == 200
        # 422 on half-specified or mixed pair params; 404 on unknown stock.
        assert (await client.get("/api/v1/research/company/600601.SH/annual-profile/diff?from_fiscal_year=2025")).status_code == 422
        assert (await client.get(
            f"/api/v1/research/company/600601.SH/annual-profile/diff?from_fiscal_year=2025&to_fiscal_year=2025&from_work_id={r1.work_id}&to_work_id={r2.work_id}"
        )).status_code == 422
        assert (await client.get("/api/v1/research/company/999999.SH/annual-profile/diff")).status_code == 404

    # Read-only direct-scan fallback parity.
    for p in out.glob(f"{READ_INDEX_FILENAME}*"):
        p.unlink()
    os.chmod(out, 0o555)
    try:
        ro_diff = CompanyProfileReadService(out).research_profile_diff("600601.SH")
        assert ro_diff["evolution_id"] == evo.evolution_id
    finally:
        os.chmod(out, 0o755)

    # Batch update_strategy='revisions_only' dry-run.
    db_dir = tmp_path / "b_db"
    qdb, rdb = _init_rev_db(db_dir)
    with sqlite3.connect(str(qdb)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600601.SH', '修订测试', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb)) as conn:
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a1', '600601.SH', 2025, '2025-12-31', 'n', 'at', 'v3', 'hd3-new', 'cninfo', 'sn', '2026-07-01T00:00:00+00:00', 'annual_report', 'correction', 1, 'current', 'local_valid', 'production')"
        )
        conn.commit()
    batch_res = await run_company_profile_annual_batch(
        fiscal_year=2025, update_strategy="revisions_only", dry_run=True,
        db_dir=db_dir, output_root=out, checkpoint_root=tmp_path / "ckpt",
        notify_on_complete=False, base_dir=tmp_path,
    )
    assert batch_res["status"] == "dry_run"
    assert batch_res["revisions_summary"]["pending_full_revision_count"] == 1


def test_round1_audit_regressions_a1_a2_a3_a4_a5_a6_a7(tmp_path, monkeypatch):
    """Comprehensive Round 1 audit regression test covering A1–A7."""
    from research.company_profile import revision_executor as rev_exec
    from research.company_profile.workpaper_schema import WorkpaperGapDecision, WorkpaperReviewFinding

    # --- A1: official_attachment_versions join & extended title regex (修订说明/更正说明) ---
    db_a1 = tmp_path / "db_a1"
    db_a1.mkdir()
    rdb_a1 = db_a1 / "research.db"
    pdf_stub = tmp_path / "notice.pdf"
    pdf_stub.write_bytes(b"%PDF-1.4\n")
    with sqlite3.connect(str(rdb_a1)) as conn:
        conn.execute(
            "CREATE TABLE official_announcements (announcement_id TEXT, source_announcement_id TEXT, instrument_id TEXT, title TEXT, published_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_announcement_attachments (attachment_id TEXT, announcement_id TEXT, metadata_json TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_attachment_versions (version_id TEXT, attachment_id TEXT, content_hash TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_document_blobs (content_hash TEXT, canonical_path TEXT)"
        )
        conn.execute(
            "INSERT INTO official_announcements VALUES ('ann-r1', 'sr1', '600601.SH', '2025年年度报告修订说明', '2026-07-02T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO official_announcements VALUES ('ann-r2', 'sr2', '600601.SH', '关于2025年年报的更正说明', '2026-07-03T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO official_announcement_attachments VALUES ('att-1', 'ann-r1', '{}')"
        )
        conn.execute(
            "INSERT INTO official_attachment_versions VALUES ('v1', 'att-1', 'hash-notice-ver')"
        )
        conn.execute(
            "INSERT INTO official_document_blobs VALUES ('hash-notice-ver', ?)", (str(pdf_stub),)
        )
        conn.commit()
    _, standalone_a1 = discover_correction_notices(rdb_a1, "600601.SH", 2025, full_replacement_published_at=None)
    assert len(standalone_a1) == 2
    hit_ver = next(n for n in standalone_a1 if n["announcement_id"] == "ann-r1")
    assert hit_ver["content_hash"] == "hash-notice-ver"
    assert hit_ver["canonical_path"] == str(pdf_stub)

    # --- A2: revisions_only dry_run=False executes R0, skips ambiguous, absorbs covered replacement companion ---
    out_a2 = tmp_path / "out_a2"
    w_a2 = CompanyProfileResearchWriter(out_a2)
    _make_base_record(w_a2, work_id="w-a2-base", document_version="h-a2-orig")
    _make_base_record(
        w_a2, work_id="w-a2-cov", instrument_id="600602.SH", document_version="h-a2-cov-rep"
    )
    db_a2 = tmp_path / "db_a2"
    qdb_a2, rdb_a2 = _init_rev_db(db_a2)
    old_pdf = tmp_path / "old.pdf"
    new_pdf = tmp_path / "new.pdf"
    old_pdf.write_bytes(b"%PDF-1.4\n")
    new_pdf.write_bytes(b"%PDF-1.4\n")
    with sqlite3.connect(str(qdb_a2)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600601.SH', '甲', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600602.SH', '乙', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600603.SH', '丙', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb_a2)) as conn:
        conn.execute(
            "CREATE TABLE official_annual_report_decisions (decision_id TEXT, instrument_id TEXT, fiscal_year INTEGER, decision_kind TEXT, predecessor_content_hash TEXT, replacement_content_hash TEXT)"
        )
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-a2-orig', ?, 10, 'valid', 'ok', '2026-04-20')", (str(old_pdf),))
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-a2-new', ?, 10, 'valid', 'ok', '2026-06-20')", (str(new_pdf),))
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a1', '600601.SH', 2025, '2025-12-31', 'n', 'at', 'v2', 'h-a2-new', 'cninfo', 'sn', '2026-06-20T00:00:00+00:00', 'annual_report', 'correction', 1, 'current', 'local_valid', 'production')"
        )
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a2', '600602.SH', 2025, '2025-12-31', 'n', 'at', 'v2', 'h-a2-cov-rep', 'cninfo', 'sn', '2026-06-20T00:00:00+00:00', 'annual_report', 'correction', 1, 'current', 'local_valid', 'production')"
        )
        # Ambiguous row MUST be excluded from pending_full_revisions.
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a3', '600603.SH', 2025, '2025-12-31', 'n', 'at', 'v2', 'h-a2-amb', 'cninfo', 'sn', '2026-06-20T00:00:00+00:00', 'annual_report', 'correction', 1, 'ambiguous', 'local_valid', 'production')"
        )
        conn.execute(
            "INSERT INTO official_annual_report_decisions VALUES ('d1', '600601.SH', 2025, 'replacement', 'h-a2-orig', 'h-a2-new')"
        )
        # Same-day companion notice for already-covered 600602.SH must NOT appear as standalone.
        conn.execute(
            "INSERT INTO official_announcements VALUES ('ann-cov', 'sc', '600602.SH', '2025年年度报告更正公告', '2026-06-20T00:00:00+00:00', 'active')"
        )
        conn.commit()
    shifted = _shift_pages(PAGES, extra_cover_pages=2)
    monkeypatch.setattr(
        rev_exec,
        "_extract_native_and_layout_pages",
        lambda path, sel_pages=(), **_kwargs: list(PAGES) if Path(path) == old_pdf else list(shifted),
    )
    run_res = rev_exec.discover_and_run_revisions_batch(
        fiscal_year=2025, db_dir=db_a2, output_root=out_a2, dry_run=False
    )
    assert run_res["pending_full_revision_count"] == 1
    assert run_res["pending_standalone_notice_count"] == 0
    assert run_res["executed_r0_count"] == 1
    assert run_res["results"][0]["actual_mode"] == "R0"
    assert run_res["results"][0]["status"] == "completed"

    # --- A3: empty accepted_fact_ids=[] never auto-approves; R1/S4b preserve unaffected reviewed count ---
    out_a3 = tmp_path / "out_a3"
    w_a3 = CompanyProfileResearchWriter(out_a3)
    base_a3 = _make_base_record(w_a3, work_id="w-a3-base", document_version="h-a3-orig", with_use_review=False)
    padded_d = base_a3.workpaper.model_dump(mode="json")
    orig_rev = base_a3.workpaper.elements.scale_and_mix.facts[0]
    for i in range(4):
        df = orig_rev.model_dump(mode="json")
        df["fact_id"] = f"pad-{i}"
        padded_d["elements"]["scale_and_mix"]["facts"].append(df)
    padded_d.pop("quality_review", None)
    padded_paper = model_review(CompanyProfileWorkpaper.model_validate(padded_d), status="completed")
    padded_d = padded_paper.model_dump(mode="json")
    # Attach an existing finding on revenue so we confirm stale findings are pruned on update.
    padded_d["quality_review"]["findings"] = [
        WorkpaperReviewFinding(
            finding_id="f-old-rev",
            element="scale_and_mix",
            severity="minor",
            issue_type="other",
            affected_fact_id="revenue",
            evidence_ids=orig_rev.evidence_ids,
            explanation="old finding on revenue",
            resolution="unresolved",
            original_fact=orig_rev,
        ).model_dump(mode="json")
    ]
    padded_paper = CompanyProfileWorkpaper.model_validate(padded_d)
    padded_rec = base_a3.model_copy(update={"workpaper": padded_paper})
    cons_a3 = consolidate_prior_snapshot_for_revision(
        [padded_rec], padded_rec, record_identity_fn=_record_processing_identity
    )
    new_rep_a3 = base_a3.report.model_copy(update={"document_version": "h-a3-r1", "published_at": "2026-06-22T00:00:00+00:00"})
    shifted_a3 = _shift_pages(PAGES, extra_cover_pages=2)
    plan_a3 = plan_same_year_revision(
        cons_a3, prior_pages=PAGES, new_pages=shifted_a3, new_document_version="h-a3-r1", fiscal_year=2025
    )
    mod_rev = orig_rev.model_copy(update={"text": orig_rev.text + "（驳回测试）"})
    rej_provider = _FakeRevisionProvider(
        repair_resp={"updated_facts": [{"element": "scale_and_mix", "fact": mod_rev.model_dump(mode="json")}]},
        verify_resp={"accepted_fact_ids": []},
    )
    r1_rej = execute_mode_r1_targeted_patch(
        cons_a3, plan_a3, new_report=new_rep_a3, new_pages=shifted_a3, provider=rej_provider, writer=w_a3
    )
    assert r1_rej.status == "completed"
    saved_rej = CompanyProfileRuntimeRecordV3.model_validate_json(Path(r1_rej.snapshot_path).read_bytes())
    assert "revenue" not in (saved_rej.workpaper.quality_review.checked_fact_hashes or {})
    assert "revenue" not in (saved_rej.workpaper.quality_review.checked_fact_ids or ())
    # Unaffected 5 facts MUST remain 'reviewed' even after page shift (+2)!
    assert project_workpaper_delivery(saved_rej.workpaper)["counts"]["reviewed"] == 5

    # S4b preserves unaffected reviewed count despite correction_addendum page numbers.
    notice_txt = "2025年年度报告营业收入更正公告：\n" + orig_rev.text
    notice_pgs = [{"page": 99, "text": notice_txt}]
    n_ev = WorkpaperEvidence(
        evidence_id="ev-s4b-a3",
        document_version="h-s4b-a3",
        section_path=("更正公告",),
        physical_pages=(99,),
        source_spans=(WorkpaperSpan(page=99, start=0, end=len(notice_txt), quote=notice_txt),),
        evidence_source_kind="correction_addendum",
        addendum_announcement_id="ann-s4b-a3",
    )
    s4b_fact = orig_rev.model_copy(update={"text": orig_rev.text + "（增补）", "evidence_ids": ("ev-s4b-a3",)})
    s4b_prov = _FakeRevisionProvider(
        repair_resp={
            "new_evidence": [n_ev.model_dump(mode="json")],
            "updated_facts": [{"element": "scale_and_mix", "fact": s4b_fact.model_dump(mode="json")}],
        },
        verify_resp={"accepted_fact_ids": ["revenue"]},
    )
    s4b_a3 = execute_s4b_correction_addendum(
        cons_a3,
        notice={"announcement_id": "ann-s4b-a3", "content_hash": "h-s4b-a3", "title": "2025年年报更正公告", "published_at": "2026-06-25T00:00:00+00:00"},
        primary_pages=PAGES, notice_pages=notice_pgs, provider=s4b_prov, writer=w_a3,
    )
    assert s4b_a3.status == "completed"
    saved_s4b_a3 = CompanyProfileRuntimeRecordV3.model_validate_json(Path(s4b_a3.snapshot_path).read_bytes())
    assert project_workpaper_delivery(saved_s4b_a3.workpaper)["counts"]["reviewed"] == 6

    # --- A4: gap_decisions in UseReview must not crash Mode R0 ---
    out_a4 = tmp_path / "out_a4"
    w_a4 = CompanyProfileResearchWriter(out_a4)
    base_a4 = _make_base_record(w_a4, work_id="w-a4-base", document_version="h-a4-orig", with_use_review=True)
    gap_ur = base_a4.workpaper.use_review.model_copy(
        update={
            "gap_decisions": (
                WorkpaperGapDecision(
                    parent_report=base_a4.report,
                    parent_work_id=base_a4.work_id,
                    parent_workpaper_sha256="a" * 64,
                    parent_gap_sha256="b" * 64,
                    status="unresolved",
                    reason="test gap decision",
                ),
            )
        }
    )
    a4_rec = base_a4.model_copy(update={"workpaper": base_a4.workpaper.model_copy(update={"use_review": gap_ur})})
    cons_a4 = consolidate_prior_snapshot_for_revision(
        [a4_rec], a4_rec, record_identity_fn=_record_processing_identity
    )
    plan_a4 = plan_same_year_revision(
        cons_a4, prior_pages=PAGES, new_pages=shifted_a3, new_document_version="h-a4-new", fiscal_year=2025
    )
    r0_a4 = execute_mode_r0_reanchor(
        cons_a4, plan_a4,
        new_report=base_a4.report.model_copy(update={"document_version": "h-a4-new", "published_at": "2026-06-21T00:00:00+00:00"}),
        new_pages=shifted_a3, writer=w_a4,
    )
    assert r0_a4.status == "completed"

    # --- A5: companion notice with profile impact blocks R0 -> R1; page-scoped <=30% stays R1 ---
    plan_comp = plan_same_year_revision(
        cons_a4, prior_pages=PAGES, new_pages=shifted_a3,
        new_document_version="h-a5-comp", fiscal_year=2025,
        companion_notices_absorbed=[{"announcement_id": "c1", "text": "本期营业收入与主营业务口径发生重大更正"}],
    )
    assert plan_comp.recommended_mode == "R1"
    assert plan_comp.r0_blocked_reason == "companion_notice_indicates_profile_impact"

    # --- A6: two same-year revisions deterministically return latest by effective_date ---
    out_a6 = tmp_path / "out_a6"
    w_a6 = CompanyProfileResearchWriter(out_a6)
    e1 = build_same_year_revision_evolution(
        instrument_id="600601.SH", from_work_id="w1", from_paper=base_a4.workpaper,
        to_work_id="w2", to_paper=base_a4.workpaper, update_mode="R0", effective_date="2026-06-01",
    )
    e2 = build_same_year_revision_evolution(
        instrument_id="600601.SH", from_work_id="w2", from_paper=base_a4.workpaper,
        to_work_id="w3", to_paper=base_a4.workpaper, update_mode="R0", effective_date="2026-12-01",
    )
    w_a6.persist_evolution(e1)
    w_a6.persist_evolution(e2)
    latest_diff = load_profile_evolution_diff(out_a6, "600601.SH")
    assert latest_diff["evolution_id"] == e2.evolution_id
    assert latest_diff["effective_date"] == "2026-12-01"

    # --- A7: persist_evolution idempotent on identical bytes & raises ValueError on conflict ---
    p_same = w_a6.persist_evolution(e2)
    assert p_same.is_file()
    e2_conflict = e2.model_copy(update={"update_mode": "R1"})
    with pytest.raises(ValueError, match="immutable evolution record conflict"):
        w_a6.persist_evolution(e2_conflict)


def test_round2_audit_regressions_r2_a1_r2_a2_r2_a3(tmp_path, monkeypatch):
    """Round 2 audit regression test covering R2-A1, R2-A2, and R2-A3."""
    from research.company_profile import revision_diff as rev_diff
    from research.company_profile import revision_executor as rev_exec
    from research.company_profile.workpaper_review_policy import (
        WORKPAPER_FOCUSED_REVIEW_POLICY,
        initial_review_calls_valid,
    )
    from research.company_profile.workpaper_schema import (
        WorkpaperModelCall,
        WorkpaperQualityReview,
        workpaper_fact_hash,
    )

    # --- R2-A1: discover_pending_revisions reads 0 JSON files when no standalone notices exist ---
    out_r1 = tmp_path / "out_r1"
    w_r1 = CompanyProfileResearchWriter(out_r1)
    _make_base_record(w_r1, work_id="w-r2a1-a", instrument_id="600601.SH", document_version="h-r2a1-a")
    _make_base_record(w_r1, work_id="w-r2a1-b", instrument_id="600602.SH", document_version="h-r2a1-b")
    db_r1 = tmp_path / "db_r1"
    qdb_r1, rdb_r1 = _init_rev_db(db_r1)
    with sqlite3.connect(str(qdb_r1)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600601.SH', '甲', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600602.SH', '乙', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb_r1)) as conn:
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a1', '600601.SH', 2025, '2025-12-31', 'n', 'at', 'v1', 'h-r2a1-a', 'cninfo', 'sn', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')"
        )
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a2', '600602.SH', 2025, '2025-12-31', 'n', 'at', 'v1', 'h-r2a1-b', 'cninfo', 'sn', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')"
        )
        conn.commit()
    CompanyProfileReadService(out_r1).ensure_index()
    json_reads: list[str] = []
    orig_read_text = Path.read_text

    def _counting_read_text(self: Path, *args, **kwargs):
        if self.suffix == ".json" and "company_profile_common_core.v1" in str(self):
            json_reads.append(str(self))
        return orig_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _counting_read_text)
    disc_r1 = rev_exec.discover_pending_revisions(
        fiscal_year=2025, db_dir=db_r1, output_root=out_r1
    )
    monkeypatch.setattr(Path, "read_text", orig_read_text)
    assert disc_r1["skipped_current"] == 2
    assert disc_r1["pending_standalone_notices"] == []
    assert json_reads == []

    # --- R2-A2: v19 WORKPAPER_FOCUSED_REVIEW_POLICY preserves 100% reviewed after S4b addendum ---
    out_r2 = tmp_path / "out_r2"
    w_r2 = CompanyProfileResearchWriter(out_r2)
    base_r2 = _make_base_record(w_r2, work_id="w-r2a2-base", document_version="h-r2a2-orig", with_use_review=False)
    wp_r2 = base_r2.workpaper.model_copy(update={"origin": "llm_generated"})
    sec_ids = tuple(s.section_id for s in wp_r2.reading_scope.sections)
    primary_pgs = tuple(sorted({s.page for e in wp_r2.evidence for s in e.source_spans}))
    bound_hashes = {
        f.fact_id: workpaper_fact_hash(f)
        for elem in (wp_r2.elements.business_structure, wp_r2.elements.scale_and_mix)
        for f in elem.facts
    }
    macro_call = WorkpaperModelCall(
        purpose="review_profile_workpaper", request_id="r2a2:workpaper:review:macro",
        model="synthetic-model", source_label="synthetic:source", contract_status="accepted",
        response_hash="a" * 64, finish_reason="stop", scope_kind="selected_source_sections",
        section_ids=sec_ids, physical_pages=primary_pgs,
    )
    shard_call = WorkpaperModelCall(
        purpose="review_profile_workpaper", request_id="r2a2:workpaper:review:shard-01",
        model="synthetic-model", source_label="synthetic:source", contract_status="accepted",
        response_hash="b" * 64, finish_reason="stop", scope_kind="selected_source_sections",
        section_ids=sec_ids, physical_pages=primary_pgs,
    )
    v19_qr = WorkpaperQualityReview(
        policy_version=WORKPAPER_FOCUSED_REVIEW_POLICY,
        status="completed",
        original_draft_hash=workpaper_hash(wp_r2),
        checked_fact_ids=tuple(bound_hashes),
        checked_fact_hashes=bound_hashes,
        calls=(macro_call, shard_call),
    )
    wp_r2 = wp_r2.model_copy(update={"quality_review": v19_qr})
    assert initial_review_calls_valid(wp_r2) is True
    rec_r2 = base_r2.model_copy(update={"workpaper": wp_r2})
    cons_r2 = consolidate_prior_snapshot_for_revision(
        [rec_r2], rec_r2, record_identity_fn=_record_processing_identity
    )
    orig_rev = wp_r2.elements.scale_and_mix.facts[0]
    notice_txt = "2025年年度报告营业收入更正公告：\n" + orig_rev.text
    notice_pgs = [{"page": 99, "text": notice_txt}]
    n_ev = WorkpaperEvidence(
        evidence_id="ev-r2a2-add",
        document_version="h-r2a2-notice",
        section_path=("更正公告",),
        physical_pages=(99,),
        source_spans=(WorkpaperSpan(page=99, start=0, end=len(notice_txt), quote=notice_txt),),
        evidence_source_kind="correction_addendum",
        addendum_announcement_id="ann-r2a2",
    )
    s4b_fact = orig_rev.model_copy(update={"text": orig_rev.text + "（v19增补）", "evidence_ids": ("ev-r2a2-add",)})
    prov_r2 = _FakeRevisionProvider(
        repair_resp={
            "new_evidence": [n_ev.model_dump(mode="json")],
            "updated_facts": [{"element": "scale_and_mix", "fact": s4b_fact.model_dump(mode="json")}],
        },
        verify_resp={"accepted_fact_ids": ["revenue"]},
    )
    res_r2 = execute_s4b_correction_addendum(
        cons_r2,
        notice={"announcement_id": "ann-r2a2", "content_hash": "h-r2a2-notice", "title": "2025年年报更正公告", "published_at": "2026-06-26T00:00:00+00:00"},
        primary_pages=PAGES, notice_pages=notice_pgs, provider=prov_r2, writer=w_r2,
    )
    assert res_r2.status == "completed"
    saved_r2 = CompanyProfileRuntimeRecordV3.model_validate_json(Path(res_r2.snapshot_path).read_bytes())
    assert initial_review_calls_valid(saved_r2.workpaper) is True
    assert project_workpaper_delivery(saved_r2.workpaper)["counts"]["reviewed"] == 2

    # --- R2-A3: batch picks reviewed root over unreviewed first read, sets annual_report_correction & maps target_sections ---
    out_r3 = tmp_path / "out_r3"
    w_r3 = CompanyProfileResearchWriter(out_r3)
    reviewed_r3 = _make_base_record(w_r3, work_id="w-r2a3-rev", instrument_id="600601.SH", document_version="h-r2a3-orig")
    # Also persist a later-sorted unreviewed first read with identical document_version.
    unrev_r3 = reviewed_r3.model_copy(
        update={
            "work_id": "z-r2a3-unrev",
            "workpaper": reviewed_r3.workpaper.model_copy(update={"quality_review": None, "use_review": None}),
        }
    )
    w_r3.persist(unrev_r3)
    db_r3 = tmp_path / "db_r3"
    qdb_r3, rdb_r3 = _init_rev_db(db_r3)
    old_pdf = tmp_path / "r3_old.pdf"
    new_pdf = tmp_path / "r3_new.pdf"
    old_pdf.write_bytes(b"%PDF-1.4\n")
    new_pdf.write_bytes(b"%PDF-1.4\n")
    with sqlite3.connect(str(qdb_r3)) as conn:
        conn.execute("INSERT INTO instruments VALUES ('600601.SH', '丙', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb_r3)) as conn:
        conn.execute(
            "CREATE TABLE official_annual_report_decisions (decision_id TEXT, instrument_id TEXT, fiscal_year INTEGER, decision_kind TEXT, predecessor_content_hash TEXT, replacement_content_hash TEXT)"
        )
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-r2a3-orig', ?, 10, 'valid', 'ok', '2026-04-20')", (str(old_pdf),))
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-r2a3-new', ?, 10, 'valid', 'ok', '2026-06-28')", (str(new_pdf),))
        conn.execute(
            "INSERT INTO effective_annual_reports VALUES ('a1', '600601.SH', 2025, '2025-12-31', 'n', 'at', 'v2', 'h-r2a3-new', 'cninfo', 'sn', '2026-06-28T00:00:00+00:00', 'annual_report', 'correction', 1, 'current', 'local_valid', 'production')"
        )
        conn.execute(
            "INSERT INTO official_annual_report_decisions VALUES ('d-r3', '600601.SH', 2025, 'replacement', 'h-r2a3-orig', 'h-r2a3-new')"
        )
        conn.commit()
    shifted_r3 = _shift_pages(PAGES, extra_cover_pages=2)
    extract_calls: list[dict[str, Any]] = []

    def _fake_extract(pdf_path: Path, *, sel_pages=(), target_sections=(), preserve_note_markers=False, prior_page_count=None):
        extract_calls.append({"path": Path(pdf_path), "has_targets": bool(target_sections), "prior_count": prior_page_count})
        return list(PAGES) if Path(pdf_path) == old_pdf else list(shifted_r3)

    monkeypatch.setattr(rev_exec, "_extract_native_and_layout_pages", _fake_extract)
    monkeypatch.setattr(rev_diff, "extract_native_and_layout_pages_for_revision", _fake_extract)
    batch_r3 = rev_exec.discover_and_run_revisions_batch(
        fiscal_year=2025, db_dir=db_r3, output_root=out_r3, dry_run=False
    )
    assert batch_r3["executed_r0_count"] == 1
    assert any(c["path"] == new_pdf and c["has_targets"] and c["prior_count"] == len(PAGES) for c in extract_calls)
    out_wid = batch_r3["results"][0]["work_id"]
    out_rec = CompanyProfileReadService(out_r3).research_profile("600601.SH", work_id=out_wid)
    assert out_rec["report"]["document_type"] == "annual_report_correction"
    # Reviewed root selected -> quality_review & UseReview preserved (not wiped by unreviewed z-r2a3-unrev)!
    from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE

    saved_r3 = CompanyProfileRuntimeRecordV3.model_validate_json(
        (out_r3 / COMMON_CORE_STORAGE_NAMESPACE / f"{out_wid}.json").read_bytes()
    )
    assert saved_r3.workpaper.quality_review is not None
    assert saved_r3.workpaper.use_review is not None


def test_r1_partial_reanchor_preserves_prior_pages_disambiguated_evidence(tmp_path):
    """M4 post-eval fix: R1 keeps partial_reanchored_evidence instead of dropping all spans."""
    out = tmp_path / "out_partial"
    w = CompanyProfileResearchWriter(out)
    base_rec = _make_base_record(w, work_id="w-part-base", document_version="h-part-old", with_use_review=False)
    wp = base_rec.workpaper
    orig_ev = wp.evidence[0]
    orig_span = orig_ev.source_spans[0]
    # Add 3 unaffected facts (total 4 facts -> 1 failed fact = 25% <= 30% -> stays R1!)
    # citing a repeated quote that appears TWICE in new_pages and requires prior_pages context to disambiguate.
    dup_quote = "公司主营工业自动化控制产品研发与销售"
    p_dup_text = f"第三节 经营分析\n【背景甲】{dup_quote}【说明甲】\n"
    p_fail_old_text = "第四节 财务补充\n旧版应收账款周转天数123天。\n"
    p_fail_new_text = "第四节 财务补充\n新版应收账款周转天数145天（已修订）。\n"
    prior_pages = [
        {"page": 1, "text": p_dup_text},
        {"page": 2, "text": p_fail_old_text},
    ]
    new_pages = [
        {"page": 1, "text": f"第三节 经营分析\n【背景甲】{dup_quote}【说明甲】\n"},
        {"page": 2, "text": p_fail_new_text},
        {"page": 3, "text": f"附录重复\n【背景乙】{dup_quote}【说明乙】\n"},
    ]
    from research.company_profile.workpaper_sections import index_sections

    new_secs = index_sections(prior_pages)
    ev_dup = WorkpaperEvidence(
        evidence_id="ev-dup-ctx",
        document_version="h-part-old",
        section_path=("第三节 经营分析",),
        physical_pages=(1,),
        source_spans=(
            WorkpaperSpan(
                page=1,
                start=p_dup_text.index(dup_quote),
                end=p_dup_text.index(dup_quote) + len(dup_quote),
                quote=dup_quote,
            ),
        ),
    )
    ev_fail = WorkpaperEvidence(
        evidence_id="ev-fail-old",
        document_version="h-part-old",
        section_path=("第四节 财务补充",),
        physical_pages=(2,),
        source_spans=(
            WorkpaperSpan(
                page=2,
                start=p_fail_old_text.index("旧版应收账款周转天数123天。"),
                end=p_fail_old_text.index("旧版应收账款周转天数123天。") + len("旧版应收账款周转天数123天。"),
                quote="旧版应收账款周转天数123天。",
            ),
        ),
    )
    del orig_span
    wp_payload = wp.model_dump(mode="json")
    wp_payload["reading_scope"]["sections"] = [
        {
            "section_id": s.section_id,
            "section_path": list(s.section_path),
            "start_page": s.start_page,
            "end_page": s.end_page,
            "rationale": "core section",
        }
        for s in new_secs[:2]
    ]
    wp_payload["evidence"] = [ev_dup.model_dump(mode="json"), ev_fail.model_dump(mode="json")]
    wp_payload["elements"]["business_structure"]["facts"] = [
        {"fact_id": "BS-1", "text": dup_quote, "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["ev-dup-ctx"], "metrics": []},
        {"fact_id": "BS-2", "text": "核心客户覆盖新能源装备领域", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["ev-dup-ctx"], "metrics": []},
        {"fact_id": "BS-3", "text": "保持直营与经销双渠道模式", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["ev-dup-ctx"], "metrics": []},
    ]
    wp_payload["elements"]["scale_and_mix"]["facts"] = [
        {"fact_id": "SM-FAIL", "text": "旧版应收账款周转天数123天。", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": ["ev-fail-old"], "metrics": []},
    ]
    wp_payload["generation"] = None
    wp_payload["quality_review"] = None
    rec = base_rec.model_copy(update={"workpaper": CompanyProfileWorkpaper.model_validate(wp_payload)})
    cons = consolidate_prior_snapshot_for_revision([rec], rec, record_identity_fn=_record_processing_identity)

    plan = plan_same_year_revision(
        cons,
        prior_pages=prior_pages,
        new_pages=new_pages,
        new_document_version="h-part-new",
        fiscal_year=2025,
    )
    assert plan.recommended_mode == "R1"
    assert plan.reanchored_evidence is None
    assert len(plan.partial_reanchored_evidence) == 1
    assert plan.partial_reanchored_evidence[0].evidence_id == "ev-dup-ctx"

    # Without prior_pages, calling reanchor_evidence_spans directly fails with ambiguous_multi_match.
    from research.company_profile.revision_diff import reanchor_evidence_spans

    direct_fail, direct_errs = reanchor_evidence_spans(
        [ev_dup], new_pages, new_document_version="h-part-new", return_partial=True
    )
    assert direct_fail == ()
    assert direct_errs[0]["reason"] == "ambiguous_multi_match"

    # With partial_reanchored_evidence + prior_pages forwarded by run_same_year_revision, R1 succeeds!
    new_ev_fix = WorkpaperEvidence(
        evidence_id="ev-fail-new",
        document_version="h-part-new",
        section_path=("第四节 财务补充",),
        physical_pages=(2,),
        source_spans=(
            WorkpaperSpan(
                page=2,
                start=p_fail_new_text.index("新版应收账款周转天数145天（已修订）。"),
                end=p_fail_new_text.index("新版应收账款周转天数145天（已修订）。") + len("新版应收账款周转天数145天（已修订）。"),
                quote="新版应收账款周转天数145天（已修订）。",
            ),
        ),
    )
    prov = _FakeRevisionProvider(
        repair_resp={
            "new_evidence": [new_ev_fix.model_dump(mode="json")],
            "updated_facts": [
                {
                    "element": "scale_and_mix",
                    "fact": {
                        "fact_id": "SM-FAIL",
                        "text": "新版应收账款周转天数145天（已修订）。",
                        "subject_scope": "consolidated_group",
                        "period": "2025",
                        "evidence_ids": ["ev-fail-new"],
                        "metrics": [],
                    },
                }
            ],
        },
        verify_resp={"accepted_fact_ids": ["SM-FAIL"]},
    )
    new_rep = base_rec.report.model_copy(
        update={"document_version": "h-part-new", "document_type": "annual_report_correction", "published_at": "2026-07-01T00:00:00+00:00"}
    )
    res = run_same_year_revision(
        cons,
        new_report=new_rep,
        prior_pages=prior_pages,
        new_pages=new_pages,
        writer=w,
        provider=prov,
    )
    assert res.status == "completed"
    assert res.actual_mode == "R1"
    assert res.reason is None


def test_audit_fix_1_a3_r1_s4b_context_and_quote_anchoring(tmp_path):
    """Audit-Fix-1 A3: R1/S4b supply bounded source context, anchor verbatim quotes, reject forged quotes."""
    from research.company_profile.revision_executor import execute_s4b_correction_addendum

    out = tmp_path / "out_a3"
    w = CompanyProfileResearchWriter(out)
    base_rec = _make_base_record(w, work_id="w-a3-base")
    orig_pages = list(PAGES)
    # Add 2 unaffected facts so modifying 1 revenue fact stays <= 30% (Mode R1, not broad F1).
    ev0_id = base_rec.workpaper.evidence[0].evidence_id
    wp_d = base_rec.workpaper.model_dump(mode="json")
    wp_d["elements"]["business_structure"]["facts"].extend([
        {"fact_id": "bs-extra-1", "text": "提供结算服务。", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": [ev0_id], "metrics": []},
        {"fact_id": "bs-extra-2", "text": "经营受利率环境影响。", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": [ev0_id], "metrics": []},
    ])
    wp_d["quality_review"] = None
    base_rec = base_rec.model_copy(update={"workpaper": CompanyProfileWorkpaper.model_validate(wp_d)})
    w.persist(base_rec)

    # Modify page 3 so revenue quote fails reanchor and triggers Mode R1.
    p3_new = orig_pages[2]["text"].replace("100.00", "118.00（更正）")
    new_pages = [orig_pages[0], orig_pages[1], {"page": 3, "text": p3_new}, orig_pages[3]]
    cons = consolidate_prior_snapshot_for_revision([base_rec], base_rec, record_identity_fn=_record_processing_identity)
    new_rep = base_rec.report.model_copy(
        update={"document_version": "h-a3-new", "document_type": "annual_report_correction", "published_at": "2026-07-02T00:00:00+00:00"}
    )

    seen_calls: list[tuple[str, dict[str, Any]]] = []
    verbatim_quote = "营业收入    118.00（更正）    90.00"

    class _ContextSpyProvider:
        def __init__(self, quote_to_return: str) -> None:
            self._quote = quote_to_return

        def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
            seen_calls.append(("repair", payload))
            return {
                "new_evidence": [{
                    "evidence_id": "ev-a3-new",
                    "section_path": ["第三节 经营分析"],
                    "source_spans": [{"page": 3, "quote": self._quote}],  # NO start/end!
                }],
                "updated_facts": [{
                    "element": "scale_and_mix",
                    "fact": {
                        "fact_id": payload["affected_fact_ids"][0],
                        "text": f"修订后：{self._quote}",
                        "subject_scope": "consolidated_group",
                        "period": "2025",
                        "evidence_ids": ["ev-a3-new"],
                        "metrics": [],
                    },
                }],
            }

        def verify(self, payload: dict[str, Any]) -> dict[str, Any]:
            seen_calls.append(("verify", payload))
            return {"accepted_fact_ids": [payload["patch_summary"][0]["fact"]["fact_id"]]}

    # 1) Verbatim quote-only evidence anchors cleanly and R1 succeeds with full context.
    good_res = run_same_year_revision(
        cons, new_report=new_rep, prior_pages=orig_pages, new_pages=new_pages,
        writer=w, provider=_ContextSpyProvider(verbatim_quote),
    )
    assert good_res.status == "completed" and good_res.actual_mode == "R1", good_res.reason
    rep_p = next(p for s, p in seen_calls if s == "repair")
    ver_p = next(p for s, p in seen_calls if s == "verify")
    assert "affected_facts" in rep_p and rep_p["source_pages"] and "available_evidence_ids" in rep_p
    assert ver_p["new_evidence"] and ver_p["source_pages"]

    # 2) Forged non-verbatim quote MUST fail validation and escalate to F1.
    forged_res = run_same_year_revision(
        cons, new_report=new_rep, prior_pages=orig_pages, new_pages=new_pages,
        writer=w, provider=_ContextSpyProvider("报告中不存在的伪造引文9999亿元"),
    )
    assert forged_res.status == "escalated_to_f1" and forged_res.actual_mode == "F1"

    # 3) S4b sends existing_facts + notice_pages and auto-anchors verbatim addendum quote.
    notice_pages = [{"page": 1, "text": "关于2025年年度报告更正公告：现将主营业务收入更正为120亿元，请投资者注意。"}]
    s4b_calls: list[tuple[str, dict[str, Any]]] = []
    from research.company_profile.workpaper_validation import workpaper_elements

    target_fid = next(iter(f.fact_id for e in workpaper_elements(cons.paper).values() for f in e.facts))

    class _S4bSpyProvider:
        def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
            s4b_calls.append(("repair", payload))
            return {
                "new_evidence": [{
                    "evidence_id": "ev-s4b-quote",
                    "section_path": ["更正公告"],
                    "source_spans": [{"page": 1, "quote": "主营业务收入更正为120亿元"}],
                }],
                "updated_facts": [{
                    "element": "scale_and_mix",
                    "fact": {
                        "fact_id": target_fid,
                        "text": "更正公告披露主营业务收入更正为120亿元。",
                        "subject_scope": "consolidated_group",
                        "period": "2025",
                        "evidence_ids": ["ev-s4b-quote"],
                        "metrics": [],
                    },
                }],
            }

        def verify(self, payload: dict[str, Any]) -> dict[str, Any]:
            s4b_calls.append(("verify", payload))
            return {"accepted_fact_ids": [target_fid]}

    s4b_res = execute_s4b_correction_addendum(
        cons,
        notice={
            "announcement_id": "ann-a3-1",
            "content_hash": "hash-a3-notice-01",
            "published_at": "2026-07-05T00:00:00+00:00",
            "title": "2025年年度报告更正公告",
        },
        primary_pages=orig_pages,
        notice_pages=notice_pages,
        provider=_S4bSpyProvider(),
        writer=w,
    )
    assert s4b_res.status == "completed" and s4b_res.actual_mode == "R1", s4b_res.reason
    s4b_rep = next(p for s, p in s4b_calls if s == "repair")
    assert s4b_rep["existing_facts"] and s4b_rep["notice_pages"]


def test_audit_fix_2_r2_a1_a4_section_remap_withdraw_and_i1_cap(tmp_path):
    """Audit-Fix-2 R2-A1 (remapped section_ids), R2-A4a (withdraw last fact), R2-A4b (I1 cap ValueError)."""
    from research.company_profile.revision_diff import RevisionPlan
    from research.company_profile.revision_executor import execute_mode_r1_targeted_patch
    from research.company_profile.workpaper_llm import run_workpaper
    from research.company_profile.workpaper_schema import WorkpaperSection

    out = tmp_path / "out_af2"
    w = CompanyProfileResearchWriter(out)
    base_rec = _make_base_record(w, work_id="w-af2-base")
    ev0_id = base_rec.workpaper.evidence[0].evidence_id
    wp_d = base_rec.workpaper.model_dump(mode="json")
    wp_d["elements"]["business_structure"]["facts"].extend([
        {"fact_id": "bs-e1", "text": "提供结算服务。", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": [ev0_id], "metrics": []},
        {"fact_id": "bs-e2", "text": "经营受利率环境影响。", "subject_scope": "consolidated_group", "period": "2025", "evidence_ids": [ev0_id], "metrics": []},
    ])
    wp_d["quality_review"] = None
    base_rec = base_rec.model_copy(update={"workpaper": CompanyProfileWorkpaper.model_validate(wp_d)})
    w.persist(base_rec)
    cons = consolidate_prior_snapshot_for_revision([base_rec], base_rec, record_identity_fn=_record_processing_identity)

    # R2-A1: old sec-02 remapped to new sec-01; new PDF ALSO has an unrelated sec-02 on page 4.
    new_pages = [
        {"page": 1, "text": "MAPPED_SEC_01_TARGET 经营分析\n公司提供存贷款和结算服务。\n"},
        {"page": 2, "text": "营业收入 100.00 90.00\n"},
        {"page": 3, "text": "辅助页\n"},
        {"page": 4, "text": "UNRELATED_NEW_SEC_02_MUST_NOT_LEAK\n"},
    ]
    new_rep = base_rec.report.model_copy(
        update={"document_version": "h-af2-new", "document_type": "annual_report_correction", "published_at": "2026-07-03T00:00:00+00:00"}
    )
    reanchored_secs = (
        WorkpaperSection(section_id="sec-01", section_path=("经营分析",), start_page=1, end_page=1, rationale="mapped"),
        WorkpaperSection(section_id="sec-02", section_path=("无关新章",), start_page=4, end_page=4, rationale="unrelated"),
    )
    ev0_quote = "公司提供存贷款和结算服务。"
    ev0_re = WorkpaperEvidence(
        evidence_id=ev0_id,
        document_version=new_rep.document_version,
        section_path=("经营分析",),
        physical_pages=(1,),
        source_spans=(
            WorkpaperSpan(
                page=1,
                start=new_pages[0]["text"].index(ev0_quote),
                end=new_pages[0]["text"].index(ev0_quote) + len(ev0_quote),
                quote=ev0_quote,
            ),
        ),
    )
    plan = RevisionPlan(
        instrument_id=new_rep.instrument_id,
        fiscal_year=2025,
        recommended_mode="R1",
        revision_diff_scope="targeted_sections",
        changed_section_ids=("sec-02",),
        affected_fact_ids=("revenue",),
        affected_ratio=0.25,
        reanchored_evidence=(ev0_re,),
        reanchored_sections=reanchored_secs,
        section_id_map={"sec-02": "sec-01"},
    )
    seen_pages: list[int] = []

    class _WithdrawSpyProvider:
        def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
            seen_pages.extend(int(p["page"]) for p in payload.get("source_pages") or ())
            # R2-A4a: withdraw the sole fact in scale_and_mix -> must downgrade bucket to unclear + limitations.
            return {"withdraw_fact_ids": ["revenue"]}

        def verify(self, _payload: dict[str, Any]) -> dict[str, Any]:
            return {"accepted_fact_ids": []}

    r1_res = execute_mode_r1_targeted_patch(
        cons, plan, new_report=new_rep, new_pages=new_pages, provider=_WithdrawSpyProvider(), writer=w,
    )
    assert r1_res.status == "completed" and r1_res.actual_mode == "R1", r1_res.reason
    assert 1 in seen_pages and 4 not in seen_pages
    saved = CompanyProfileRuntimeRecordV3.model_validate_json(Path(r1_res.snapshot_path).read_bytes())
    assert saved.workpaper.elements.scale_and_mix.status == "unclear"
    assert saved.workpaper.elements.scale_and_mix.facts == ()
    assert saved.workpaper.elements.scale_and_mix.limitations

    # R2-A4b: deterministic I1 selection exceeding aggregate budget raises clear ValueError (never UnboundLocalError).
    from types import SimpleNamespace as _NS
    from unittest.mock import patch as _patch
    from research.company_profile.workpaper_sections import index_sections

    big_pages = (
        {"page": 1, "text": "第三节 经营分析\n" + "甲" * 120},
        {"page": 2, "text": "第四节 财务报告\n" + "乙" * 120},
    )
    big_idx = index_sections(big_pages, legacy_numbered_only=False)
    fake_plan = _NS(
        reuse_accepted=True,
        selected_section_ids=tuple(s.section_id for s in big_idx[:2]),
        title_coverage=1.0,
        appended_new_subsection_ids=(),
        escalation_mode=None,
    )
    with (
        _patch("research.company_profile.cross_year_strategy.plan_i1_navigation_reuse", return_value=fake_plan),
        pytest.raises(ValueError, match="deterministic I1 selection exceeds aggregate character budget"),
    ):
        run_workpaper(
            work_id="w-af2-i1-cap",
            report=base_rec.report,
            pages=big_pages,
            provider=_Provider(),
            processing_identity={
                **workpaper_processing_identity(real=False),
                "max_section_characters": 500,
                "max_selected_total_characters": 50,
                "cross_year_strategy": {
                    "mode": "I1",
                    "prior_sections": [{"section_id": "s1", "section_path": ["第三节 经营分析"]}],
                },
            },
        )
