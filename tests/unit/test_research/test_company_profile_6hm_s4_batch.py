"""6.HM offline unit tests: zero-text PDF detection, v5 prompt clarity, and S4 batch service."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import sys
import time
from dataclasses import asdict
from datetime import date
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pypdf import PdfWriter
from pypdf.generic import DictionaryObject, NameObject, StreamObject

from research.document_processing.annual_report_pdf_artifacts import (
    DEFAULT_ZERO_TEXT_DISCOVERY_PAGES,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
)
from research.company_profile import batch_service, task_entry
from research.company_profile.batch_service import (
    COMPANY_BUDGET,
    REQUIRED_BATCH_POLICIES,
    WORKER_SPEC_SCHEMA_VERSION,
    BatchCandidate,
    CompanyBatchOutcome,
    _build_worker_subprocess_env,
    _execute_single_company_default,
    _PinnedPdfArtifactStore,
    _preparse_candidate_pdf,
    _publish_staged_v3_outputs,
    _run_single_company_worker,
    build_company_task_plan,
    discover_batch_candidates,
    find_existing_document_versions,
    format_batch_progress_message,
    run_company_profile_annual_batch,
)
from research.company_profile.record_models import (
    CompanyProfileCoreAssessment,
    CoreDimensionAssessment,
)
from research.company_profile.execution import (
    CompanyProfileExecutionRecord,
    CompanyProfileInputIdentity,
    CompanyProfileTokenBudget,
)
from research.company_profile.models import ReportIdentity
from research.company_profile.runtime import (
    COMMON_CORE_STORAGE_NAMESPACE,
    CompanyProfileResearchWriter,
    CompanyProfileRuntimeRecordV3,
)
from research.company_profile.task_entry import logical_route_snapshot
from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    WORKPAPER_STAGE_PROMPT_VERSION,
    WorkpaperDraftResponse,
    WorkpaperGenerationMetadata,
    WorkpaperModelCall,
    WorkpaperQualityReview,
    bind_workpaper_draft,
    normalize_workpaper_draft,
    workpaper_validation_context,
)
from research.company_profile.workpaper_llm import (
    EXACT_DECIMAL_METRIC_INSTRUCTIONS,
    run_workpaper,
    workpaper_processing_identity,
)
from research.company_profile.workpaper_metric_format import (
    EXACT_DECIMAL_METRIC_FORMAT_POLICY as V5,
)
from research.company_profile.workpaper_metric_format import (
    LOCAL_METRIC_PRESERVATION_POLICY as V4,
)
from research.company_profile.workpaper_sections import (
    build_section_packet,
    index_sections,
)
from tests.unit.test_research.test_company_profile_workpaper import (
    PAGES,
    _draft,
    _report,
    _selection,
)
from utils import worker_context
from utils.llm.models import LlmConfig


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.HM offline unit tests must never touch the network")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def _pdf_bytes(page_texts: list[str]) -> bytes:
    writer = PdfWriter()
    for text in page_texts:
        page = writer.add_blank_page(width=612, height=792)
        if text:
            font = DictionaryObject(
                {
                    NameObject("/Type"): NameObject("/Font"),
                    NameObject("/Subtype"): NameObject("/Type1"),
                    NameObject("/BaseFont"): NameObject("/Helvetica"),
                }
            )
            page[NameObject("/Resources")] = DictionaryObject(
                {
                    NameObject("/Font"): DictionaryObject(
                        {NameObject("/F1"): writer._add_object(font)}
                    )
                }
            )
            escaped = (
                str(text).replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            )
            stream = StreamObject()
            stream.set_data(f"BT /F1 12 Tf 72 720 Td ({escaped}) Tj ET".encode("latin-1"))
            page[NameObject("/Contents")] = writer._add_object(stream)
    buf = BytesIO()
    writer.write(buf)
    return buf.getvalue()


def _persist_valid_v3_record(
    output_root: Path,
    *,
    instrument_id: str,
    document_version: str,
    report_id: str,
    work_id: str,
    review_status: str | None = "completed_with_open_findings",
) -> Path:
    report = ReportIdentity(
        instrument_id=instrument_id,
        report_id=report_id,
        document_version=document_version,
        report_period="2025-12-31",
        published_at="2026-04-20T00:00:00+00:00",
        document_type="annual_report",
    )
    sections = index_sections(PAGES)
    packet = build_section_packet(report, PAGES, sections, _selection(sections))
    raw_draft = _draft(packet).model_dump(mode="json")
    normalized = normalize_workpaper_draft(
        raw_draft,
        metric_format_policy=V5,
        business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        prompt_version=WORKPAPER_STAGE_PROMPT_VERSION,
    )
    validated = WorkpaperDraftResponse.model_validate(
        normalized,
        context=workpaper_validation_context(WORKPAPER_STAGE_PROMPT_VERSION, V5),
    )
    selected_ids = tuple(s.section_id for s in packet.reading_scope.sections)
    source_pages = tuple(
        sorted({sp.page for e in packet.evidence for sp in e.source_spans})
    )
    generation = WorkpaperGenerationMetadata(
        prompt_version=WORKPAPER_STAGE_PROMPT_VERSION,
        preprocessing_version="toc_sections_native_layout.v9.nested-parenthetical-items",
        selection=WorkpaperModelCall(
            purpose="select_profile_sections",
            request_id=f"req-sel-{work_id}",
            scope_kind="report_heading_index",
            contract_status="accepted",
            section_ids=selected_ids,
        ),
        extraction=WorkpaperModelCall(
            purpose="extract_profile_workpaper",
            request_id=f"req-ext-{work_id}",
            scope_kind="selected_source_sections",
            contract_status="accepted",
            section_ids=selected_ids,
            physical_pages=source_pages,
        ),
        local_metric_format_policy=V5,
    )
    workpaper = bind_workpaper_draft(
        validated,
        report=report,
        reading_scope=packet.reading_scope,
        evidence=packet.evidence,
        origin="controlled_fixture",
        generation=generation,
    )
    if review_status is not None:
        workpaper = workpaper.model_copy(
            update={
                "quality_review": WorkpaperQualityReview(
                    status=review_status,
                    original_draft_hash="0" * 64,
                )
            }
        )
    assessment = CompanyProfileCoreAssessment(
        report=report,
        principal_business=CoreDimensionAssessment(
            dimension_id="principal_business",
            answered=False,
            missing_reason="no_accepted_evidence",
        ),
        products_services=CoreDimensionAssessment(
            dimension_id="products_services",
            answered=False,
            missing_reason="no_accepted_evidence",
        ),
        revenue_model=CoreDimensionAssessment(
            dimension_id="revenue_model",
            answered=False,
            missing_reason="no_accepted_evidence",
        ),
        core_complete=False,
    )
    record = CompanyProfileRuntimeRecordV3(
        work_id=work_id,
        report=report,
        assessment=assessment,
        activated_chapters=(),
        evidence_gap_codes=(),
        provider_calls=(),
        provider_blocked=False,
        workpaper=workpaper,
        execution=CompanyProfileExecutionRecord(
            input_identity=CompanyProfileInputIdentity(
                instrument_id=instrument_id,
                report_id=report_id,
                document_version=document_version,
                report_period="2025-12-31",
                policy_version="company_profile_common_core.v1",
                processing_identity={"reading_strategy": "workpaper_v1"},
            ),
            token_budget=CompanyProfileTokenBudget(
                total_token_budget=1000,
                extract_max_output_tokens=500,
                verify_max_output_tokens=500,
                tokens_used=100,
                tokens_remaining=900,
            ),
            transport_retries=0,
        ),
    )
    writer = CompanyProfileResearchWriter(output_root)
    return writer.persist(record)


def _build_fixture_dbs(
    tmp_path: Path,
    entries: list[dict[str, object]],
) -> tuple[Path, dict[str, Path]]:
    db_dir = tmp_path / "data"
    pdf_dir = tmp_path / "pdfs"
    db_dir.mkdir(parents=True, exist_ok=True)
    pdf_dir.mkdir(parents=True, exist_ok=True)

    qconn = sqlite3.connect(db_dir / "quotes.db")
    qconn.execute(
        """
        CREATE TABLE instruments (
            instrument_id TEXT PRIMARY KEY,
            name TEXT,
            exchange TEXT,
            type TEXT,
            status TEXT,
            is_active INTEGER,
            is_st INTEGER,
            delisted_date TEXT
        )
        """
    )
    rconn = sqlite3.connect(db_dir / "research.db")
    rconn.execute(
        """
        CREATE TABLE effective_annual_reports (
            asset_id TEXT PRIMARY KEY,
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
        )
        """
    )
    rconn.execute(
        """
        CREATE TABLE official_document_blobs (
            content_hash TEXT PRIMARY KEY,
            canonical_path TEXT,
            content_length INTEGER,
            integrity_status TEXT,
            signature_status TEXT,
            first_available_at TEXT
        )
        """
    )

    pdf_paths: dict[str, Path] = {}
    for idx, entry in enumerate(entries):
        code = str(entry["instrument_id"])
        name = str(entry.get("name", f"测试公司{idx}"))
        exchange = code.split(".")[-1]
        qconn.execute(
            "INSERT INTO instruments VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                code,
                name,
                exchange,
                str(entry.get("type", "stock")),
                str(entry.get("status", "active")),
                int(entry.get("is_active", 1)),
                int(entry.get("is_st", 0)),
                entry.get("delisted_date"),
            ),
        )
        page_texts = entry.get(
            "page_texts",
            [f"Principal Business native text for {code} annual report 2025."],
        )
        pdf_bytes = _pdf_bytes(list(page_texts))
        digest = hashlib.sha256(pdf_bytes).hexdigest()
        pdf_path = pdf_dir / f"{code}.pdf"
        if entry.get("write_pdf", True):
            pdf_path.write_bytes(pdf_bytes)
        pdf_paths[code] = pdf_path
        rconn.execute(
            "INSERT INTO effective_annual_reports VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                f"asset_{idx}_{code}",
                code,
                int(entry.get("fiscal_year", 2025)),
                f"{int(entry.get('fiscal_year', 2025))}-12-31",
                f"ann_{idx}",
                f"att_{idx}",
                f"ver_{idx}",
                digest,
                "cninfo",
                f"src_{idx}",
                str(entry.get("published_at", "2026-04-20T00:00:00+00:00")),
                "annual_report",
                str(entry.get("variant", "original")),
                int(entry.get("is_full_report", 1)),
                "current",
                str(entry.get("availability", "local_valid")),
                str(entry.get("visibility_state", "production")),
            ),
        )
        rconn.execute(
            "INSERT OR REPLACE INTO official_document_blobs VALUES (?,?,?,?,?,?)",
            (
                digest,
                str(pdf_path),
                len(pdf_bytes),
                str(entry.get("integrity_status", "valid")),
                str(entry.get("signature_status", "valid_pdf")),
                "2026-04-20T00:00:00+00:00",
            ),
        )
    qconn.commit()
    qconn.close()
    rconn.commit()
    rconn.close()
    return db_dir, pdf_paths


# ---------------------------------------------------------------------------
# 6.HM1: Pure zero-text scanned PDF detection
# ---------------------------------------------------------------------------


def test_hm1_synthetic_zero_text_pdf_detected_with_bounded_discovery_pages():
    content = _pdf_bytes([""] * 50)
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native")

    artifact = extractor.extract_bytes(content, source_file_id="scan-50p")

    assert artifact.page_count == 50
    assert artifact.status == "ocr_required"
    assert artifact.recovery_state == "document_ocr_required"
    assert artifact.diagnostics["document_zero_native_text"] is True
    assert artifact.diagnostics["native_text_page_count"] == 0
    assert artifact.diagnostics["empty_text_page_count"] == 50
    expected_pages = list(range(1, DEFAULT_ZERO_TEXT_DISCOVERY_PAGES + 1))
    assert artifact.ocr_required_pages == expected_pages
    assert [p.page_number for p in artifact.pages if p.ocr_required] == expected_pages
    assert all(not p.ocr_required for p in artifact.pages[40:])

    zero_diags = [
        d for d in artifact.parser_diagnostics if d.outcome == "document_zero_native_text"
    ]
    assert len(zero_diags) == 1
    assert zero_diags[0].stage == "page_text"
    assert zero_diags[0].page_numbers == expected_pages
    assert zero_diags[0].retryable is True

    # Verify page_artifact_hash consistency after marking ocr_required=True.
    for page in artifact.pages:
        payload = page.to_dict()
        payload.pop("text")
        payload.pop("page_artifact_hash")
        assert page.page_artifact_hash == extractor._stable_hash(payload)


def test_hm1_zero_text_pdf_with_explicit_target_pages():
    content = _pdf_bytes([""] * 10)
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native")

    artifact = extractor.extract_bytes(
        content, source_file_id="scan-10p", target_page_numbers=[3, 7]
    )

    assert artifact.status == "ocr_required"
    assert artifact.recovery_state == "document_ocr_required"
    assert artifact.diagnostics["document_zero_native_text"] is True
    assert artifact.ocr_required_pages == [3, 7]
    zero_diag = next(
        d for d in artifact.parser_diagnostics if d.outcome == "document_zero_native_text"
    )
    assert zero_diag.page_numbers == [3, 7]


def test_hm1_normal_pdf_with_blank_divider_pages_unchanged():
    content = _pdf_bytes(
        [
            "",
            "Principal Business overview with sufficient native text content for parsing.",
            "",
            "Segment Information revenue and operating profit breakdown details.",
            "Business model and customer channel explanation text.",
        ]
    )
    extractor = BusinessProfilePdfArtifactExtractor(
        engine_profile="pypdf_native", low_text_character_threshold=10
    )

    artifact = extractor.extract_bytes(content, source_file_id="normal-5p")

    assert artifact.status == "parsed"
    assert artifact.recovery_state == "native_ready"
    assert artifact.diagnostics["document_zero_native_text"] is False
    assert artifact.diagnostics["native_text_page_count"] == 3
    assert artifact.diagnostics["empty_text_page_count"] == 2
    assert artifact.ocr_required_pages == []
    assert not any(
        d.outcome == "document_zero_native_text" for d in artifact.parser_diagnostics
    )


def test_hm1_real_300773_pdf_detected_as_document_ocr_required():
    research_db = Path("data/research.db")
    if not research_db.is_file():
        pytest.skip("local data/research.db not present")
    conn = sqlite3.connect(f"{research_db.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            """
            SELECT e.asset_id, b.canonical_path
            FROM effective_annual_reports e
            JOIN official_document_blobs b ON b.content_hash = e.content_hash
            WHERE e.instrument_id = '300773.SZ'
              AND e.fiscal_year = 2025
              AND e.document_family = 'annual_report'
              AND e.visibility_state = 'production'
            LIMIT 1
            """
        ).fetchone()
    finally:
        conn.close()
    if row is None or not Path(row["canonical_path"]).is_file():
        pytest.skip("local 300773.SZ 2025 annual report PDF not present")

    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")
    artifact = extractor.extract_file(
        Path(row["canonical_path"]), source_file_id=str(row["asset_id"])
    )

    assert artifact.page_count > 40
    assert artifact.status == "ocr_required"
    assert artifact.recovery_state == "document_ocr_required"
    assert artifact.diagnostics["document_zero_native_text"] is True
    assert artifact.diagnostics["native_text_page_count"] == 0
    assert len(artifact.ocr_required_pages) == 40
    assert artifact.ocr_required_pages == list(range(1, 41))
    assert any(
        d.outcome == "document_zero_native_text" and d.retryable is True
        for d in artifact.parser_diagnostics
    )


# ---------------------------------------------------------------------------
# 6.HM2: Bank parent-vs-consolidated & finance-lease sales-mode v5 prompt clarity
# ---------------------------------------------------------------------------


def test_hm2_v5_prompt_includes_bank_parent_consolidated_and_finance_lease_clauses():
    assert "融资租赁销售/分期付款销售" in EXACT_DECIMAL_METRIC_INSTRUCTIONS
    assert "本行" in EXACT_DECIMAL_METRIC_INSTRUCTIONS
    assert "合并" in EXACT_DECIMAL_METRIC_INSTRUCTIONS
    assert "母公司" in EXACT_DECIMAL_METRIC_INSTRUCTIONS
    assert "consolidated_group" in EXACT_DECIMAL_METRIC_INSTRUCTIONS
    assert "issuer" in EXACT_DECIMAL_METRIC_INSTRUCTIONS

    sections = index_sections(PAGES)
    sel = _selection(sections)
    packet = build_section_packet(_report(), PAGES, sections, sel)
    draft_payload = _draft(packet).model_dump(mode="json")

    def _capture_instructions(policy: str | None) -> str:
        from copy import deepcopy

        for elem in draft_payload["elements"].values():
            elem["narrative_facts"] = []

        class _CapturingProvider:
            offline_only = True

            def __init__(self):
                self.calls: list[dict[str, object]] = []
                self.workpaper_receipts: list[dict[str, object]] = []

            def workpaper_request(self, **kwargs):
                self.calls.append(kwargs)
                if kwargs["purpose"] == "select_profile_sections":
                    return sel.model_dump(mode="json")
                return deepcopy(draft_payload)

        prov = _CapturingProvider()
        ident = workpaper_processing_identity(
            real=False,
            review=True,
            subject_scope_limits=True,
            business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
            compact_high_output=True,
            metric_format_policy=policy,
        )
        run_workpaper(
            report=_report(),
            pages=PAGES,
            processing_identity=ident,
            provider=prov,
            work_id=f"wk-hm2-{policy or 'none'}",
        )
        extract_call = next(
            c for c in prov.calls if c["purpose"] == "extract_profile_workpaper"
        )
        return str(extract_call["instructions"])

    instr_none = _capture_instructions(None)
    instr_v4 = _capture_instructions(V4)
    instr_v5 = _capture_instructions(V5)

    for older in (instr_none, instr_v4):
        assert "融资租赁销售/分期付款销售" not in older
        assert "本行" not in older
        assert EXACT_DECIMAL_METRIC_INSTRUCTIONS not in older

    assert EXACT_DECIMAL_METRIC_INSTRUCTIONS in instr_v5
    assert "融资租赁销售/分期付款销售" in instr_v5
    assert "本行" in instr_v5
    assert "母公司" in instr_v5


# ---------------------------------------------------------------------------
# 6.HM3: Authoritative batch service, progress, circuit breaker, /stop, scheduler
# ---------------------------------------------------------------------------


def test_hm3_candidate_discovery_filters_st_delisted_inactive_and_exchanges(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [
            {"instrument_id": "600519.SH", "name": "贵州茅台", "variant": "original"},
            {"instrument_id": "000001.SZ", "name": "平安银行", "variant": "revision"},
            {"instrument_id": "830799.BJ", "name": "艾融软件"},
            {"instrument_id": "600001.SH", "name": "*ST测试", "is_st": 1},
            {"instrument_id": "600002.SH", "name": "ST名称过滤"},
            {"instrument_id": "600003.SH", "name": "某退市股"},
            {"instrument_id": "600004.SH", "name": "已退市", "delisted_date": "2025-06-01"},
            {"instrument_id": "600005.SH", "name": "非活跃", "is_active": 0},
            {"instrument_id": "600006.SH", "name": "缺失PDF", "write_pdf": False},
            {"instrument_id": "600007.SH", "name": "摘要非全文", "is_full_report": 0},
            {"instrument_id": "600008.SH", "name": "状态退市", "status": "delisted"},
        ],
    )

    # Default policy is all_active_st: active ST/*ST are included while delisted/inactive/退 are excluded.
    all_cands = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)
    by_id = {c.instrument_id: c for c in all_cands}
    assert [c.instrument_id for c in all_cands] == [
        "000001.SZ",
        "600001.SH",
        "600002.SH",
        "600519.SH",
        "830799.BJ",
    ]
    assert by_id["000001.SZ"].is_st is False
    assert by_id["600001.SH"].is_st is True
    assert by_id["600002.SH"].is_st is True
    assert by_id["600519.SH"].is_st is False
    assert by_id["000001.SZ"].document_type == "annual_report_correction"
    assert by_id["000001.SZ"].to_asset_dict()["is_correction"] is True
    assert by_id["600519.SH"].document_type == "annual_report"
    assert by_id["600519.SH"].to_asset_dict()["is_correction"] is False

    # Worker spec backward compatibility: legacy dict without is_st still deserializes cleanly.
    legacy_payload = asdict(by_id["600519.SH"])
    legacy_payload.pop("is_st")
    assert BatchCandidate(**legacy_payload).is_st is False

    # Phase 1 compatibility mode excludes all ST/*ST.
    no_st = discover_batch_candidates(
        fiscal_year=2025, db_dir=db_dir, st_inclusion_policy="exclude_st"
    )
    assert [c.instrument_id for c in no_st] == [
        "000001.SZ",
        "600519.SH",
        "830799.BJ",
    ]

    # existing_profiled_st only includes ST stocks present in explicit allowlist or output_root.
    only_profiled_st = discover_batch_candidates(
        fiscal_year=2025,
        db_dir=db_dir,
        st_inclusion_policy="existing_profiled_st",
        existing_profiled_instruments={"600001.SH"},
    )
    assert [c.instrument_id for c in only_profiled_st] == [
        "000001.SZ",
        "600001.SH",
        "600519.SH",
        "830799.BJ",
    ]
    empty_profiled_st = discover_batch_candidates(
        fiscal_year=2025,
        db_dir=db_dir,
        st_inclusion_policy="existing_profiled_st",
        existing_profiled_instruments=set(),
    )
    assert [c.instrument_id for c in empty_profiled_st] == [
        "000001.SZ",
        "600519.SH",
        "830799.BJ",
    ]

    output_root = tmp_path / "profiled_root"
    _persist_valid_v3_record(
        output_root,
        instrument_id="600002.SH",
        document_version=by_id["600002.SH"].content_hash,
        report_id=by_id["600002.SH"].asset_id,
        work_id="bp-work-st-existing",
    )
    from_output_root = discover_batch_candidates(
        fiscal_year=2025,
        db_dir=db_dir,
        st_inclusion_policy="existing_profiled_st",
        output_root=output_root,
    )
    assert [c.instrument_id for c in from_output_root] == [
        "000001.SZ",
        "600002.SH",
        "600519.SH",
        "830799.BJ",
    ]

    with pytest.raises(ValueError, match="Unsupported st_inclusion_policy"):
        discover_batch_candidates(
            fiscal_year=2025, db_dir=db_dir, st_inclusion_policy="unknown_policy"
        )
    with pytest.raises(ValueError, match="Unsupported st_inclusion_policy"):
        discover_batch_candidates(
            fiscal_year=2025, db_dir=db_dir, st_inclusion_policy=True  # type: ignore[arg-type]
        )

    sh_sz = discover_batch_candidates(
        fiscal_year=2025, db_dir=db_dir, exchanges="SSE,SZ"
    )
    assert [c.instrument_id for c in sh_sz] == [
        "000001.SZ",
        "600001.SH",
        "600002.SH",
        "600519.SH",
    ]

    explicit = discover_batch_candidates(
        fiscal_year=2025, db_dir=db_dir, instrument_ids="830799.BJ,600519.SH"
    )
    assert [c.instrument_id for c in explicit] == ["830799.BJ", "600519.SH"]


def test_m0_batch_st_inclusion_policies_breakdown_and_telegram_markdown(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [
            {"instrument_id": "600519.SH", "name": "贵州茅台"},
            {"instrument_id": "000001.SZ", "name": "平安银行"},
            {"instrument_id": "600001.SH", "name": "*ST测试", "is_st": 1},
            {"instrument_id": "600002.SH", "name": "ST演示", "is_st": 1},
        ],
    )
    cands = {
        c.instrument_id: c
        for c in discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)
    }
    output_root = tmp_path / "output"
    checkpoint_root = tmp_path / "checkpoints"

    # Pre-profile one non-ST (600519.SH) and one *ST (600001.SH).
    _persist_valid_v3_record(
        output_root,
        instrument_id="600519.SH",
        document_version=cands["600519.SH"].content_hash,
        report_id=cands["600519.SH"].asset_id,
        work_id="bp-work-nonst-1",
    )
    _persist_valid_v3_record(
        output_root,
        instrument_id="600001.SH",
        document_version=cands["600001.SH"].content_hash,
        report_id=cands["600001.SH"].asset_id,
        work_id="bp-work-st-1",
    )

    # 1) Default all_active_st dry_run splits non-ST vs ST counts cleanly.
    res_all = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            dry_run=True,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
        )
    )
    assert res_all["st_inclusion_policy"] == "all_active_st"
    assert res_all["parameters"]["st_inclusion_policy"] == "all_active_st"
    assert res_all["total_candidates"] == 4
    assert res_all["non_st_candidates"] == 2
    assert res_all["st_candidates"] == 2
    assert res_all["skipped_existing"] == 2
    assert res_all["non_st_skipped_existing"] == 1
    assert res_all["st_skipped_existing"] == 1
    assert res_all["target_count"] == 2
    assert res_all["non_st_target_count"] == 1
    assert res_all["st_target_count"] == 1
    summary = res_all["summary"]
    assert "`ST/*ST`" in summary
    assert "`all_active_st`" in summary
    # Verify no bare unescaped *ST outside backticks (Telegram legacy Markdown safety).
    outside_code = "".join(summary.split("`")[::2])
    assert "*ST" not in outside_code
    assert outside_code.count("*") % 2 == 0

    # 2) exclude_st filters out both ST stocks.
    res_excl = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            st_inclusion_policy="exclude_st",
            dry_run=True,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
        )
    )
    assert res_excl["st_inclusion_policy"] == "exclude_st"
    assert res_excl["total_candidates"] == 2
    assert res_excl["non_st_candidates"] == 2
    assert res_excl["st_candidates"] == 0
    assert res_excl["skipped_existing"] == 1
    assert res_excl["target_count"] == 1
    assert res_excl["non_st_target_count"] == 1
    assert res_excl["st_target_count"] == 0

    # 3) existing_profiled_st discovers only already-profiled ST stock 600001.SH.
    res_exist_skip = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            st_inclusion_policy="existing_profiled_st",
            skip_existing=True,
            dry_run=True,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
        )
    )
    assert res_exist_skip["total_candidates"] == 3
    assert res_exist_skip["st_candidates"] == 1
    assert res_exist_skip["st_skipped_existing"] == 1
    assert res_exist_skip["st_target_count"] == 0
    assert res_exist_skip["target_count"] == 1

    res_exist_rerun = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            st_inclusion_policy="existing_profiled_st",
            skip_existing=False,
            dry_run=True,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
        )
    )
    assert res_exist_rerun["total_candidates"] == 3
    assert res_exist_rerun["st_candidates"] == 1
    assert res_exist_rerun["st_skipped_existing"] == 0
    assert res_exist_rerun["st_target_count"] == 1
    assert res_exist_rerun["target_count"] == 3

    # 4) Actual mock run tracks st_succeeded / st_failed and renders ST progress line.
    seen_codes: list[str] = []

    async def _mock_exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        seen_codes.append(cand.instrument_id)
        if cand.is_st:
            return CompanyBatchOutcome(
                cand.instrument_id, cand.name, "succeeded", 0.02, physical_requests=5
            )
        return CompanyBatchOutcome(
            cand.instrument_id, cand.name, "succeeded", 0.02, physical_requests=4
        )

    res_run = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            concurrency=2,
            launch_stagger_seconds=0.0,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
            company_executor=_mock_exec,
        )
    )
    assert sorted(seen_codes) == ["000001.SZ", "600002.SH"]
    assert res_run["status"] == "success"
    assert res_run["succeeded"] == 2
    assert res_run["st_succeeded"] == 1
    assert res_run["st_failed"] == 0
    assert res_run["st_ocr_skipped"] == 0
    assert "`ST/*ST` 进度: 成功 `1`" in res_run["summary"]

    # 5) Invalid policy fails fast.
    with pytest.raises(ValueError, match="Unsupported st_inclusion_policy"):
        asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025,
                st_inclusion_policy="bad_mode",
                dry_run=True,
                db_dir=db_dir,
                output_root=output_root,
                checkpoint_root=checkpoint_root,
            )
        )


def test_hm3_skip_existing_idempotency_and_dry_run(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [
            {"instrument_id": "600519.SH", "name": "贵州茅台"},
            {"instrument_id": "000001.SZ", "name": "平安银行"},
            {"instrument_id": "830799.BJ", "name": "艾融软件"},
        ],
    )
    cands = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)
    output_root = tmp_path / "output"
    checkpoint_root = tmp_path / "checkpoints"

    # Persist valid v3 record for 000001.SZ matching exact document_version.
    first = cands[0]
    _persist_valid_v3_record(
        output_root,
        instrument_id=first.instrument_id,
        document_version=first.content_hash,
        report_id=first.asset_id,
        work_id="bp-work-existing-1",
    )

    executed: list[str] = []

    async def _never_called(cand: BatchCandidate, out: Path, ckpt: Path):
        executed.append(cand.instrument_id)
        return CompanyBatchOutcome(cand.instrument_id, cand.name, "succeeded", 0.01)

    notifications: list[str] = []

    result = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year="2025",
            concurrency="16",
            skip_existing="true",
            dry_run="true",
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
            company_executor=_never_called,
            progress_callback=notifications.append,
        )
    )

    assert result["status"] == "dry_run"
    assert result["phase"] == "dry_run"
    assert result["total_candidates"] == 3
    assert result["skipped_existing"] == 1
    assert result["target_count"] == 2
    assert executed == []
    assert len(notifications) == 1
    assert "预检" in notifications[0]

    progress_doc = json.loads((checkpoint_root / "batch_progress.json").read_text())
    assert progress_doc["phase"] == "dry_run"
    assert progress_doc["skipped_existing"] == 1
    assert progress_doc["target_count"] == 2


def test_hm3_concurrent_stagger_progress_logging_and_callbacks(tmp_path, caplog):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [
            {"instrument_id": f"60000{i}.SH", "name": f"公司{i}"}
            for i in range(1, 7)
        ],
    )
    output_root = tmp_path / "output"
    checkpoint_root = tmp_path / "checkpoints"

    launch_times: list[float] = []
    in_flight_now = 0
    max_in_flight = 0

    async def _mock_exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        nonlocal in_flight_now, max_in_flight
        launch_times.append(time.monotonic())
        in_flight_now += 1
        max_in_flight = max(max_in_flight, in_flight_now)
        try:
            await asyncio.sleep(0.08)
        finally:
            in_flight_now -= 1
        return CompanyBatchOutcome(
            instrument_id=cand.instrument_id,
            name=cand.name,
            outcome="succeeded",
            elapsed_seconds=0.08,
            physical_requests=12,
            conservative_tokens=250_000,
            recoveries=1,
            review_status="completed",
        )

    messages: list[str] = []

    async def _cb(text: str) -> None:
        messages.append(text)

    state = worker_context.WorkerRunState(
        job_id="company_profile_annual_batch_sync",
        run_id="test-run",
    )

    async def _run():
        worker_context.bind_current_run(state)
        return await run_company_profile_annual_batch(
            fiscal_year=2025,
            concurrency=3,
            launch_stagger_seconds=0.03,
            progress_every_companies=2,
            log_every_companies=2,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
            company_executor=_mock_exec,
            progress_callback=_cb,
        )

    with caplog.at_level(logging.INFO, logger=batch_service.__name__):
        result = asyncio.run(_run())

    assert result["status"] == "success"
    assert result["completed"] == 6
    assert result["succeeded"] == 6
    assert result["failed"] == 0
    assert result["physical_requests"] == 72
    assert result["conservative_tokens"] == 1_500_000
    assert result["recoveries"] == 6
    assert 2 <= max_in_flight <= 3
    # Verify launch stagger between consecutive early launches.
    assert launch_times[1] - launch_times[0] >= 0.025
    assert launch_times[2] - launch_times[1] >= 0.025

    # Progress file atomically written with final totals.
    saved = json.loads((checkpoint_root / "batch_progress.json").read_text())
    assert saved["completed"] == 6
    assert saved["phase"] == "completed"
    assert saved["physical_requests"] == 72

    # Structured INFO logs emitted for companies and periodic summaries.
    info_msgs = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.INFO]
    assert sum("company_done" in msg for msg in info_msgs) == 6
    assert sum("[CompanyProfileBatch] summary" in msg for msg in info_msgs) >= 3

    # Start + periodic (2, 4, 6) + completion messages delivered.
    assert len(messages) >= 4
    assert "公司画像批量处理" in messages[0]

    # WorkerRunState captured final progress for Telegram /status.
    snap = state.snapshot()
    assert snap["phase"] == "completed"
    assert snap["progress"]["completed"] == 6
    assert snap["progress"]["total"] == 6
    assert snap["progress"]["succeeded"] == 6


def test_hm3_zero_text_pdf_preparse_skips_without_llm_and_no_breaker_penalty(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [
            {"instrument_id": "300773.SZ", "name": "拉卡拉", "page_texts": ["", "", ""]},
            {"instrument_id": "600519.SH", "name": "贵州茅台"},
        ],
    )
    cands = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)
    scan_cand = next(c for c in cands if c.instrument_id == "300773.SZ")

    parsed = _preparse_candidate_pdf(scan_cand, ocr_fallback_enabled=False)
    assert parsed["status"] == "ocr_required_skipped"
    assert parsed["ocr_required_pages"] == 3

    executed: list[str] = []

    async def _exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        executed.append(cand.instrument_id)
        return CompanyBatchOutcome(cand.instrument_id, cand.name, "succeeded", 0.01)

    result = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            concurrency=2,
            launch_stagger_seconds=0.0,
            max_consecutive_failures=1,
            ocr_fallback_enabled=False,
            db_dir=db_dir,
            output_root=tmp_path / "output",
            checkpoint_root=tmp_path / "checkpoints",
            company_executor=_exec,
            pdf_preparser=lambda c, ocr_on: _preparse_candidate_pdf(
                c, ocr_fallback_enabled=ocr_on
            ),
        )
    )

    assert result["status"] == "success"
    assert result["ocr_skipped"] == 1
    assert result["succeeded"] == 1
    assert result["failed"] == 0
    assert result["consecutive_failures"] == 0
    assert executed == ["600519.SH"]


@pytest.mark.parametrize(
    ("ocr_profile", "second_chunk_code", "expected_status"),
    [
        ("pdfium_paddleocr_gpu", "native_worker_crashed", "parse_failed"),
        ("pdfium_paddleocr_gpu", "native_render_error", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_worker_crashed", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_timeout", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_worker_malformed_response", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_render_failure", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_worker_startup_failed", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_model_unhealthy", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_runtime_unavailable", "parse_failed"),
        ("pdfium_paddleocr_gpu", "ocr_runtime_unavailable", "ocr_required_skipped"),
        ("pdfium_paddleocr_gpu", "ocr_empty", "ready"),
        ("pdfium_paddleocr_gpu", "ocr_low_confidence", "ready"),
        ("pdfium_paddleocr_gpu", "ocr_primary_runtime_failed", "ready"),
        ("pdfium_paddleocr_cpu", None, "ready"),
    ],
)
def test_hm3_scan_ocr_preparse_handles_later_chunk_failures(
    tmp_path, monkeypatch, ocr_profile, second_chunk_code, expected_status
):
    from research.document_processing import pdf
    from research.document_processing.pdf.core import OcrPage, PdfDiagnostic

    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [{"instrument_id": "300773.SZ", "page_texts": [""] * 42}],
    )
    candidate = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)[0]

    class ChunkOcr:
        name = "paddleocr"

        def __init__(self):
            self.calls = []

        def extract_pages(self, content, pages, *, request):
            self.calls.append(tuple(pages))
            if (
                len(self.calls) == 1 and expected_status != "ocr_required_skipped"
                or second_chunk_code == "ocr_primary_runtime_failed"
            ):
                diagnostic = (
                    (PdfDiagnostic("ocr_primary_runtime_failed"),) if len(self.calls) > 1 else ()
                )
                page = OcrPage("年度报告主要业务和经营情况。" * 4, confidence=0.95, diagnostics=diagnostic)
            elif second_chunk_code == "ocr_low_confidence":
                page = OcrPage("可能识别的文本", confidence=0.2)
            else:
                page = OcrPage("", diagnostics=(PdfDiagnostic(second_chunk_code, severity="error"),))
            return dict.fromkeys(pages, page)

    ocr = ChunkOcr()
    monkeypatch.setattr(batch_service, "_resolve_ocr_engine_profile", lambda: ocr_profile)
    monkeypatch.setattr(
        pdf,
        "build_router",
        lambda profile: pdf.PdfRouter(
            native=pdf.PdfiumNativeAdapter(),
            ocr=ocr if profile.name == ocr_profile else None,
        ),
    )

    parsed = _preparse_candidate_pdf(candidate)

    expected_calls = [tuple(range(1, 21))]
    if ocr_profile == "pdfium_paddleocr_gpu" and expected_status != "ocr_required_skipped":
        expected_calls.append(tuple(range(21, 41)))
    assert ocr.calls == expected_calls
    assert parsed["status"] == expected_status
    assert parsed["page_count"] == 42
    if expected_status == "parse_failed":
        expected_reason = "pdf_extraction_incomplete" if second_chunk_code.startswith("native_") else second_chunk_code
        assert parsed["reason"] == expected_reason
        assert "artifact" not in parsed
    elif expected_status == "ocr_required_skipped":
        assert parsed["reason"] == "ocr_runtime_unavailable"
        assert parsed["ocr_required_pages"] == 40
    else:
        assert parsed["ocr_recovered"]
        assert parsed["artifact"].pages[0].native_text_status == "ocr"


def test_hm3_circuit_breaker_trips_on_max_consecutive_failures(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [{"instrument_id": f"60001{i}.SH", "name": f"失败{i}"} for i in range(6)],
    )
    attempted: list[str] = []

    async def _always_fail(cand: BatchCandidate, _out: Path, _ckpt: Path):
        attempted.append(cand.instrument_id)
        return CompanyBatchOutcome(
            cand.instrument_id, cand.name, "failed", 0.01, error="provider_503"
        )

    alerts: list[str] = []
    result = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            concurrency=1,
            launch_stagger_seconds=0.0,
            max_consecutive_failures=3,
            db_dir=db_dir,
            output_root=tmp_path / "output",
            checkpoint_root=tmp_path / "checkpoints",
            company_executor=_always_fail,
            progress_callback=alerts.append,
        )
    )

    assert result["status"] == "circuit_broken"
    assert result["phase"] == "circuit_broken"
    assert result["failed"] == 3
    assert result["completed"] == 3
    assert len(attempted) == 3
    assert "circuit_breaker" in str(result["stop_reason"])
    assert any("circuit_breaker" in msg for msg in alerts)


def test_hm3_cancel_stop_and_resume_skips_completed_companies(tmp_path):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [{"instrument_id": f"60002{i}.SH", "name": f"续跑{i}"} for i in range(4)],
    )
    output_root = tmp_path / "output"
    checkpoint_root = tmp_path / "checkpoints"
    wave1_runs: list[str] = []
    two_done = asyncio.Event()

    async def _wave1_exec(cand: BatchCandidate, out: Path, _ckpt: Path):
        wave1_runs.append(cand.instrument_id)
        if len(wave1_runs) > 2:
            # Hold 3rd item before persisting so cancellation lands mid-flight.
            await asyncio.sleep(10.0)
        _persist_valid_v3_record(
            out,
            instrument_id=cand.instrument_id,
            document_version=cand.content_hash,
            report_id=cand.asset_id,
            work_id=f"bp-work-{cand.instrument_id}",
        )
        if len(wave1_runs) == 2:
            two_done.set()
            await asyncio.sleep(0.01)
        return CompanyBatchOutcome(cand.instrument_id, cand.name, "succeeded", 0.01)

    async def _run_and_cancel():
        task = asyncio.create_task(
            run_company_profile_annual_batch(
                fiscal_year=2025,
                concurrency=1,
                launch_stagger_seconds=0.0,
                db_dir=db_dir,
                output_root=output_root,
                checkpoint_root=checkpoint_root,
                company_executor=_wave1_exec,
            )
        )
        await asyncio.wait_for(two_done.wait(), timeout=5.0)
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_and_cancel())

    stopped_doc = json.loads((checkpoint_root / "batch_progress.json").read_text())
    assert stopped_doc["phase"] == "stopped"
    assert stopped_doc["succeeded"] == 2
    assert stopped_doc["stop_reason"] == "operator_stop_or_cancelled"

    # Wave 2 resume: only remaining 2 companies must execute; first 2 skipped!
    wave2_runs: list[str] = []

    async def _wave2_exec(cand: BatchCandidate, out: Path, _ckpt: Path):
        wave2_runs.append(cand.instrument_id)
        _persist_valid_v3_record(
            out,
            instrument_id=cand.instrument_id,
            document_version=cand.content_hash,
            report_id=cand.asset_id,
            work_id=f"bp-work-resume-{cand.instrument_id}",
        )
        return CompanyBatchOutcome(cand.instrument_id, cand.name, "succeeded", 0.01)

    resumed = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025,
            concurrency=2,
            launch_stagger_seconds=0.0,
            skip_existing=True,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
            company_executor=_wave2_exec,
        )
    )

    assert resumed["status"] == "success"
    assert resumed["total_candidates"] == 4
    assert resumed["skipped_existing"] == 2
    assert resumed["target_count"] == 2
    assert resumed["succeeded"] == 2
    assert set(wave2_runs) == {"600022.SH", "600023.SH"}
    assert not (set(wave2_runs) & {"600020.SH", "600021.SH"})


def test_hm3_build_company_task_plan_binds_v2_v5_policies_and_budget(tmp_path):
    llm_raw = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))
    llm_cfg = LlmConfig.from_mapping(llm_raw["llm"])
    extract_snap = logical_route_snapshot(
        llm_cfg, "semantic_extraction", member_timeout_envelope=True
    )
    review_snap = logical_route_snapshot(
        llm_cfg, "workpaper_review", member_timeout_envelope=True
    )
    cand = BatchCandidate(
        instrument_id="600519.SH",
        name="贵州茅台",
        exchange="SH",
        fiscal_year=2025,
        asset_id="asset_test_600519",
        report_period="2025-12-31",
        announcement_id="ann_1",
        attachment_id="att_1",
        version_id="ver_1",
        content_hash="a" * 64,
        source="cninfo",
        source_announcement_id="123456",
        published_at="2026-04-20T00:00:00+00:00",
        variant="original",
        canonical_path=str(tmp_path / "dummy.pdf"),
        content_length=1024,
        integrity_status="valid",
        signature_status="valid_pdf",
        first_available_at="2026-04-20T00:00:00+00:00",
    )

    plan = build_company_task_plan(
        batch_run_id="cp-batch-2025-test",
        candidate=cand,
        output_root=tmp_path / "output",
        company_checkpoint_root=tmp_path / "ckpt",
        extract_snapshot=extract_snap,
        review_snapshot=review_snap,
        knowledge_cutoff="2026-12-10",
    )
    dumped = plan.model_dump(mode="json")

    assert plan.schema_version == "company_profile_task_plan.v2"
    assert plan.action == "run"
    assert plan.authorization_status == "authorized"
    assert plan.approval_reference == "telegram_batch:company_profile_annual_batch_sync"
    assert plan.instrument_ids == ("600519.SH",)
    assert plan.document_versions == {"600519.SH": "a" * 64}
    assert dumped["budget"] == COMPANY_BUDGET
    assert dumped["budget"]["max_per_logical_request"] == 2
    for key, expected_val in REQUIRED_BATCH_POLICIES.items():
        assert dumped[key] == expected_val


def test_hm3_scheduler_config_registration_and_thin_task_forwarding(monkeypatch):
    raw = json.loads(Path("config/05_scheduler.json").read_text(encoding="utf-8"))
    job = raw["scheduler_config"]["jobs"]["company_profile_annual_batch_sync"]

    assert job["enabled"] is True
    assert job["manual_only"] is False
    assert job["category"] == "prod_daily"
    assert job["trigger"] == {
        "type": "cron",
        "day_of_week": "mon-sun",
        "hour": 1,
        "minute": 30,
        "second": 0,
        "timezone": "Asia/Shanghai",
    }
    assert job["report"] is True
    assert job["pre_run_notify"] is True
    assert job["max_instances"] == 1
    assert job["coalesce"] is True
    params = job["parameters"]
    assert params["run_on_main_loop"] is False
    assert params["fiscal_year"] == "auto"
    assert params["update_strategy"] == "auto"
    assert params["change_tiers"] is None
    assert params["concurrency"] == 16
    assert params["pdf_workers"] == 4
    assert params["launch_stagger_seconds"] == 20.0
    assert params["st_inclusion_policy"] == "all_active_st"
    assert params["include_delisted_backfill"] is False
    assert params["include_correction_notices"] is True
    assert params["include_prior_year_revisions"] is True
    assert params["skip_existing"] is True
    assert params["dry_run"] is False
    assert params["max_runtime_seconds"] == 864000

    # JobConfigManager parses it as an automatic daily cron job (01:30 Asia/Shanghai).
    from scheduler.job_config import JobConfigManager
    from utils.config_manager import UnifiedConfigManager

    mgr = JobConfigManager(UnifiedConfigManager("config"))
    loaded = mgr.load_job_configs()
    cfg = loaded["company_profile_annual_batch_sync"]
    assert cfg.manual_only is False
    assert cfg.trigger is not None
    trig_fields = {f.name: str(f) for f in cfg.trigger.fields}
    assert trig_fields["hour"] == "1" and trig_fields["minute"] == "30"
    assert cfg.enabled is True

    # ScheduledTasks.company_profile_annual_batch_sync forwards cleanly.
    from scheduler.tasks import ScheduledTasks

    tasks_obj = ScheduledTasks.__new__(ScheduledTasks)
    tasks_obj._active_tasks = set()
    tasks_obj.telegram_enabled = True
    tasks_obj.bot = SimpleNamespace(send_task_notification=AsyncMock())
    tasks_obj._send_task_report = AsyncMock(return_value=True)

    called_kwargs: dict[str, object] = {}

    async def _fake_batch(**kwargs):
        called_kwargs.update(kwargs)
        cb = kwargs.get("progress_callback")
        if cb is not None:
            await cb("progress-ping")
        return {
            "status": "dry_run",
            "phase": "dry_run",
            "summary": format_batch_progress_message(
                {
                    "phase": "dry_run",
                    "fiscal_year": 2025,
                    "run_id": "cp-test",
                    "total_candidates": 10,
                    "skipped_existing": 2,
                    "target_count": 8,
                    "completed": 0,
                    "estimated_hours": 0.4,
                }
            ),
        }

    monkeypatch.setattr(
        batch_service, "run_company_profile_annual_batch", _fake_batch
    )

    out = asyncio.run(
        tasks_obj.company_profile_annual_batch_sync(
            job_config=cfg,
            dry_run=True,
            limit=50,
            concurrency=16,
            st_inclusion_policy="exclude_st",
        )
    )
    assert out["status"] == "dry_run"
    assert called_kwargs["dry_run"] is True
    assert called_kwargs["limit"] == 50
    assert called_kwargs["concurrency"] == 16
    assert called_kwargs["st_inclusion_policy"] == "exclude_st"
    assert called_kwargs["notify_on_complete"] is False
    tasks_obj.bot.send_task_notification.assert_awaited_once()
    tasks_obj._send_task_report.assert_awaited_once()

    # Telegram help/docs expose the new command.
    for rel_path in (
        "utils/task_manager/handler_modules/system_handlers.py",
        "utils/task_manager/task_manager.py",
        "docs/telegram_task_manager.md",
    ):
        content = Path(rel_path).read_text(encoding="utf-8")
        assert "company_profile_annual_batch_sync" in content


# ---------------------------------------------------------------------------
# 6.HM hotfix: review-status skip, atomic staged publish, subprocess worker,
#              and isolated LlmClient registries
# ---------------------------------------------------------------------------


def test_hm3_find_existing_document_versions_requires_complete_review_status(tmp_path):
    output_root = tmp_path / "output"
    _persist_valid_v3_record(
        output_root,
        instrument_id="600519.SH",
        document_version="1" * 64,
        report_id="rep-completed",
        work_id="wk-completed",
        review_status="completed",
    )
    _persist_valid_v3_record(
        output_root,
        instrument_id="000001.SZ",
        document_version="2" * 64,
        report_id="rep-open-findings",
        work_id="wk-open-findings",
        review_status="completed_with_open_findings",
    )
    _persist_valid_v3_record(
        output_root,
        instrument_id="000002.SZ",
        document_version="3" * 64,
        report_id="rep-unreviewed",
        work_id="wk-unreviewed",
        review_status=None,
    )
    _persist_valid_v3_record(
        output_root,
        instrument_id="300750.SZ",
        document_version="4" * 64,
        report_id="rep-incomplete",
        work_id="wk-incomplete",
        review_status="incomplete",
    )
    _persist_valid_v3_record(
        output_root,
        instrument_id="688981.SH",
        document_version="5" * 64,
        report_id="rep-failed",
        work_id="wk-failed",
        review_status="failed",
    )
    # Stray checkpoint file under namespace subdir must never be scanned.
    ckpt_dir = output_root / COMMON_CORE_STORAGE_NAMESPACE / "checkpoints"
    ckpt_dir.mkdir(parents=True, exist_ok=True)
    (ckpt_dir / "nested.json").write_text("{}", encoding="utf-8")

    existing = find_existing_document_versions(output_root)
    assert existing == {
        "600519.SH": {"1" * 64},
        "000001.SZ": {"2" * 64},
    }


def test_hm3_publish_staged_v3_outputs_atomic_and_rejects_unreviewed(tmp_path):
    staged_root = tmp_path / "staged"
    output_root = tmp_path / "authoritative"
    doc_ver = "a" * 64

    # Only an unreviewed draft + checkpoints subdir: must refuse and keep output_root untouched.
    _persist_valid_v3_record(
        staged_root,
        instrument_id="600519.SH",
        document_version=doc_ver,
        report_id="rep-draft",
        work_id="wk-draft-only",
        review_status=None,
    )
    staged_ckpt = staged_root / COMMON_CORE_STORAGE_NAMESPACE / "checkpoints"
    staged_ckpt.mkdir(parents=True, exist_ok=True)
    (staged_ckpt / "resume.json").write_text('{"checkpoint": true}', encoding="utf-8")

    with pytest.raises(ValueError, match="complete quality_review"):
        _publish_staged_v3_outputs(
            staged_root,
            output_root,
            expected_instrument_id="600519.SH",
            expected_document_version=doc_ver,
        )
    assert not output_root.exists()

    # Add a reviewed record: identity mismatch must still reject before writing anything.
    _persist_valid_v3_record(
        staged_root,
        instrument_id="600519.SH",
        document_version=doc_ver,
        report_id="rep-reviewed",
        work_id="wk-reviewed",
        review_status="completed_with_open_findings",
    )
    with pytest.raises(ValueError, match="identity mismatch"):
        _publish_staged_v3_outputs(
            staged_root,
            output_root,
            expected_instrument_id="000001.SZ",
            expected_document_version=doc_ver,
        )
    assert not output_root.exists()

    # Valid publish: copies both top-level JSONs atomically and skips checkpoints/.
    published = _publish_staged_v3_outputs(
        staged_root,
        output_root,
        expected_instrument_id="600519.SH",
        expected_document_version=doc_ver,
    )
    assert published == 2
    dest_ns = output_root / COMMON_CORE_STORAGE_NAMESPACE
    published_files = sorted(p.name for p in dest_ns.iterdir())
    assert published_files == ["wk-draft-only.json", "wk-reviewed.json"]
    assert not (dest_ns / "checkpoints").exists()
    assert find_existing_document_versions(output_root) == {"600519.SH": {doc_ver}}

    # A retry for the same report can replace its earlier draft.
    draft = dest_ns / "wk-draft-only.json"
    draft.write_bytes(draft.read_bytes() + b"\n")
    assert _publish_staged_v3_outputs(
        staged_root,
        output_root,
        expected_instrument_id="600519.SH",
        expected_document_version=doc_ver,
    ) == 2
    staged_draft = staged_root / COMMON_CORE_STORAGE_NAMESPACE / draft.name
    assert draft.read_bytes() == staged_draft.read_bytes()


@pytest.mark.parametrize(
    ("existing_inst", "existing_version"),
    [("600519.SH", "b" * 64), ("000001.SZ", "a" * 64)],
)
def test_publish_staged_checks_all_destination_identities_before_writing(
    tmp_path, existing_inst, existing_version
):
    staged_root = tmp_path / "staged"
    output_root = tmp_path / "authoritative"
    existing = _persist_valid_v3_record(
        output_root,
        instrument_id=existing_inst,
        document_version=existing_version,
        report_id="rep-existing",
        work_id="wk-draft",
        review_status=None,
    )
    original = existing.read_bytes()
    for work_id, status in (("wk-a-reviewed", "completed"), ("wk-draft", None)):
        _persist_valid_v3_record(
            staged_root,
            instrument_id="600519.SH",
            document_version="a" * 64,
            report_id="rep-stage",
            work_id=work_id,
            review_status=status,
        )

    with pytest.raises(ValueError, match="destination record identity mismatch in wk-draft.json"):
        _publish_staged_v3_outputs(
            staged_root,
            output_root,
            expected_instrument_id="600519.SH",
            expected_document_version="a" * 64,
        )
    assert existing.read_bytes() == original
    assert not (existing.parent / "wk-a-reviewed.json").exists()
    assert find_existing_document_versions(output_root) == {}


def test_hm3_worker_roundtrip_and_pdf_cache_reuse(tmp_path, monkeypatch):
    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [{"instrument_id": "600519.SH", "name": "贵州茅台"}],
    )
    cand = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)[0]
    parsed = _preparse_candidate_pdf(cand, ocr_fallback_enabled=False)
    assert parsed["status"] == "ready"
    artifact = parsed["artifact"]

    comp_dir = tmp_path / "comp_work"
    comp_checkpoints = comp_dir / "checkpoints"
    staged_output = comp_dir / "staged_output"
    output_root = tmp_path / "authoritative_output"
    write_res = BusinessProfilePdfArtifactStore().write(
        artifact, source_pdf_path=comp_dir / "pdf_cache" / "source.pdf"
    )

    llm_raw = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))
    llm_cfg = LlmConfig.from_mapping(llm_raw["llm"])
    for profile in llm_cfg.profiles.values():
        if profile.api_key_env:
            monkeypatch.setenv(profile.api_key_env, "offline-test-only")
    extract_snap = logical_route_snapshot(
        llm_cfg, "semantic_extraction", member_timeout_envelope=True
    )
    review_snap = logical_route_snapshot(
        llm_cfg, "workpaper_review", member_timeout_envelope=True
    )
    plan = build_company_task_plan(
        batch_run_id="cp-worker-test",
        candidate=cand,
        output_root=staged_output,
        company_checkpoint_root=comp_checkpoints,
        extract_snapshot=extract_snap,
        review_snapshot=review_snap,
        knowledge_cutoff=date(2026, 12, 10),
    )
    plan_file = comp_dir / "authorized-plan.json"
    plan_file.parent.mkdir(parents=True, exist_ok=True)
    plan_file.write_text(plan.model_dump_json(indent=2), encoding="utf-8")

    result_path = comp_dir / "worker_result.json"
    spec_path = comp_dir / "worker_spec.json"
    spec_path.write_text(
        json.dumps(
            {
                "schema_version": WORKER_SPEC_SCHEMA_VERSION,
                "batch_run_id": "cp-worker-test",
                "action": plan.action,
                "candidate": asdict(cand),
                "comp_dir": str(comp_dir),
                "staged_output_root": str(staged_output),
                "comp_checkpoints": str(comp_checkpoints),
                "plan_file": str(plan_file),
                "plan_run_id": plan.run_id,
                "artifact_path": write_res.artifact_path,
                "result_path": str(result_path),
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    observed: dict[str, object] = {}

    async def _fake_execute(**kwargs):
        observed["action"] = kwargs["action"]
        observed["plan_file"] = kwargs["execution_plan_file"]
        observed["artifact_store"] = kwargs["page_source"].artifact_store
        loaded_plan = json.loads(Path(kwargs["execution_plan_file"]).read_text(encoding="utf-8"))
        assert Path(loaded_plan["output_root"]) == staged_output.resolve()
        ledger = comp_checkpoints / "executions" / plan.run_id / "budget.json"
        ledger.parent.mkdir(parents=True, exist_ok=True)
        ledger.write_text(
            json.dumps({"physical_requests": 9, "charged_tokens": 123456, "recoveries": [1]}),
            encoding="utf-8",
        )
        _persist_valid_v3_record(
            staged_output,
            instrument_id=cand.instrument_id,
            document_version=cand.content_hash,
            report_id=cand.asset_id,
            work_id="wk-worker-ok",
            review_status="completed",
        )
        return {
            "state": "completed",
            "review_batch": {"items": [{"review_status": "completed"}]},
        }

    monkeypatch.setattr(task_entry, "execute_configured_task", _fake_execute)
    rc = _run_single_company_worker(spec_path, llm_config=llm_cfg)
    assert rc == 0
    assert isinstance(observed["artifact_store"], _PinnedPdfArtifactStore)
    cached_artifact = observed["artifact_store"].read_artifact(write_res.artifact_path)
    assert cached_artifact.artifact_hash == artifact.artifact_hash
    assert not output_root.exists()

    worker_res = json.loads(result_path.read_text(encoding="utf-8"))
    assert worker_res["outcome"] == "succeeded"
    assert worker_res["review_status"] == "completed"
    assert worker_res["physical_requests"] == 9
    assert worker_res["conservative_tokens"] == 123456
    assert worker_res["recoveries"] == 1

    count = _publish_staged_v3_outputs(
        staged_output,
        output_root,
        expected_instrument_id=cand.instrument_id,
        expected_document_version=cand.content_hash,
    )
    assert count == 1
    assert find_existing_document_versions(output_root) == {
        cand.instrument_id: {cand.content_hash}
    }

    # Failure path: exception inside task_entry yields rc=1 and structured worker_result.json.
    async def _failing_execute(**kwargs):
        del kwargs
        raise RuntimeError("offline_simulated_worker_error")

    monkeypatch.setattr(task_entry, "execute_configured_task", _failing_execute)
    rc_fail = _run_single_company_worker(spec_path, llm_config=llm_cfg)
    assert rc_fail == 1
    failed_res = json.loads(result_path.read_text(encoding="utf-8"))
    assert failed_res["outcome"] == "failed"
    assert "offline_simulated_worker_error" in str(failed_res["error"])


def test_hm3_subprocess_worker_cli_smoke_and_graceful_cancel(tmp_path, monkeypatch):
    # Verify worker env defaults to QuoteBak temp dirs without clobbering explicit values.
    monkeypatch.delenv("TMPDIR", raising=False)
    monkeypatch.delenv("SQLITE_TMPDIR", raising=False)
    worker_env = _build_worker_subprocess_env()
    assert worker_env["TMPDIR"].endswith("data/QuoteBak")
    assert worker_env["SQLITE_TMPDIR"].endswith("data/QuoteBak")
    assert worker_env["PYTHONUNBUFFERED"] == "1"

    db_dir, _ = _build_fixture_dbs(
        tmp_path,
        [{"instrument_id": "600519.SH", "name": "贵州茅台"}],
    )
    cand = discover_batch_candidates(fiscal_year=2025, db_dir=db_dir)[0]
    llm_raw = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))
    llm_cfg = LlmConfig.from_mapping(llm_raw["llm"])
    for profile in llm_cfg.profiles.values():
        if profile.api_key_env:
            monkeypatch.setenv(profile.api_key_env, "offline-test-only")
    extract_snap = logical_route_snapshot(
        llm_cfg, "semantic_extraction", member_timeout_envelope=True
    )
    review_snap = logical_route_snapshot(
        llm_cfg, "workpaper_review", member_timeout_envelope=True
    )

    # Part 1: Real subprocess invocation of `python -m research.company_profile.batch_service --worker`
    # with an intentionally altered route fingerprint so task_entry fails fast offline (0 network).
    bad_extract = {**extract_snap, "config_fingerprint": "0" * 64}
    output_root = tmp_path / "output_smoke"
    ckpt_root = tmp_path / "ckpt_smoke"

    outcome = asyncio.run(
        _execute_single_company_default(
            batch_run_id="cp-subproc-smoke",
            candidate=cand,
            output_root=output_root,
            checkpoint_root=ckpt_root,
            extract_snapshot=bad_extract,
            review_snapshot=review_snap,
            llm_config=llm_cfg,
            knowledge_cutoff=date(2026, 12, 10),
            pdf_semaphore=asyncio.Semaphore(1),
            ocr_fallback_enabled=False,
            pdf_preparser=lambda _c, _o: {"status": "ready"},
        )
    )
    assert outcome.outcome == "failed"
    assert outcome.error
    comp_dir = ckpt_root / "runs" / "cp-subproc-smoke" / cand.instrument_id
    assert (comp_dir / "worker.log").is_file()
    assert (comp_dir / "worker_result.json").is_file()
    assert not output_root.exists()

    # Part 2: Real subprocess cancellation -> SIGTERM cleans up child with 0 orphans.
    real_create_subprocess_exec = asyncio.create_subprocess_exec
    spawned: dict[str, object] = {}
    started_event = asyncio.Event()

    async def _spawning_sleep(*args, **kwargs):
        del args
        proc = await real_create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(60)",
            cwd=kwargs.get("cwd"),
            env=kwargs.get("env"),
            stdout=kwargs.get("stdout"),
            stderr=kwargs.get("stderr"),
        )
        spawned["proc"] = proc
        spawned["pid"] = proc.pid
        started_event.set()
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _spawning_sleep)

    async def _run_and_cancel_child():
        task = asyncio.create_task(
            _execute_single_company_default(
                batch_run_id="cp-subproc-cancel",
                candidate=cand,
                output_root=tmp_path / "output_cancel",
                checkpoint_root=tmp_path / "ckpt_cancel",
                extract_snapshot=extract_snap,
                review_snapshot=review_snap,
                llm_config=llm_cfg,
                knowledge_cutoff=date(2026, 12, 10),
                pdf_semaphore=asyncio.Semaphore(1),
                ocr_fallback_enabled=False,
                pdf_preparser=lambda _c, _o: {"status": "ready"},
            )
        )
        await asyncio.wait_for(started_event.wait(), timeout=5.0)
        pid = int(spawned["pid"])
        os.kill(pid, 0)  # Child process is alive before cancel.
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        proc = spawned["proc"]
        assert proc.returncode is not None
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    asyncio.run(_run_and_cancel_child())
    assert not (tmp_path / "output_cancel").exists()


def test_hm3_task_entry_constructs_isolated_llm_client_registries(tmp_path, monkeypatch):
    from utils.llm.client import (
        _GLOBAL_LIMITERS,
        _GLOBAL_POOL_COORDINATORS,
        _GLOBAL_PROVIDER_COORDINATORS,
    )
    from utils.llm.orchestration import (
        LlmPoolCoordinatorRegistry,
        ProviderCoordinatorRegistry,
    )
    from utils.llm.rate_limit import ProfileLimiterRegistry

    llm_raw = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))
    llm_cfg = LlmConfig.from_mapping(llm_raw["llm"])
    for profile in llm_cfg.profiles.values():
        if profile.api_key_env:
            monkeypatch.setenv(profile.api_key_env, "offline-test-only")
    extract_snap = logical_route_snapshot(
        llm_cfg, "semantic_extraction", member_timeout_envelope=True
    )
    review_snap = logical_route_snapshot(
        llm_cfg, "workpaper_review", member_timeout_envelope=True
    )
    cand = BatchCandidate(
        instrument_id="600519.SH",
        name="贵州茅台",
        exchange="SH",
        fiscal_year=2025,
        asset_id="asset_reg_test",
        report_period="2025-12-31",
        announcement_id="ann_1",
        attachment_id="att_1",
        version_id="ver_1",
        content_hash="b" * 64,
        source="cninfo",
        source_announcement_id="123456",
        published_at="2026-04-20T00:00:00+00:00",
        variant="original",
        canonical_path=str(tmp_path / "dummy.pdf"),
        content_length=1024,
        integrity_status="valid",
        signature_status="valid_pdf",
        first_available_at="2026-04-20T00:00:00+00:00",
    )

    captured_clients: list[object] = []

    async def _capture_execute(**kwargs):
        captured_clients.append(kwargs["provider"]._client)
        return {"state": "controlled_registry_check"}

    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    monkeypatch.setattr(task_entry, "execute_published_task", _capture_execute)

    for idx in range(2):
        plan = build_company_task_plan(
            batch_run_id=f"cp-reg-check-{idx}",
            candidate=cand,
            output_root=tmp_path / f"out_{idx}",
            company_checkpoint_root=tmp_path / f"ckpt_{idx}",
            extract_snapshot=extract_snap,
            review_snapshot=review_snap,
            knowledge_cutoff=date(2026, 12, 10),
        )
        plan_file = tmp_path / f"plan_{idx}.json"
        plan_file.write_text(plan.model_dump_json(indent=2), encoding="utf-8")
        res = asyncio.run(
            task_entry.execute_configured_task(
                action="run",
                storage=object(),
                execution_plan_file=plan_file,
                llm_config=llm_cfg,
            )
        )
        assert res["state"] == "controlled_registry_check"

    assert len(captured_clients) == 2
    for client in captured_clients:
        assert isinstance(client.limiter_registry, ProfileLimiterRegistry)
        assert isinstance(client.provider_coordinator_registry, ProviderCoordinatorRegistry)
        assert isinstance(client.pool_coordinator_registry, LlmPoolCoordinatorRegistry)
        assert client.limiter_registry is not _GLOBAL_LIMITERS
        assert client.provider_coordinator_registry is not _GLOBAL_PROVIDER_COORDINATORS
        assert client.pool_coordinator_registry is not _GLOBAL_POOL_COORDINATORS

    assert captured_clients[0].limiter_registry is not captured_clients[1].limiter_registry
    assert (
        captured_clients[0].provider_coordinator_registry
        is not captured_clients[1].provider_coordinator_registry
    )
    assert (
        captured_clients[0].pool_coordinator_registry
        is not captured_clients[1].pool_coordinator_registry
    )


def test_hm1_resolve_ocr_engine_profile_prefers_gpu_over_cpu(monkeypatch):
    monkeypatch.delenv("QUOTE_PDF_ENGINE_PROFILE", raising=False)
    monkeypatch.delenv("QUOTE_PDF_GPU_OCR_WORKER", raising=False)
    monkeypatch.delenv("QUOTE_PDF_GPU_CANARY_APPROVED", raising=False)
    assert batch_service._resolve_ocr_engine_profile() == "pdfium_paddleocr_cpu"

    monkeypatch.setenv("QUOTE_PDF_GPU_OCR_WORKER", "/opt/gpu/bin/python ocr_worker.py")
    monkeypatch.setenv("QUOTE_PDF_GPU_CANARY_APPROVED", "1")
    assert batch_service._resolve_ocr_engine_profile() == "pdfium_paddleocr_gpu"

    monkeypatch.setenv("QUOTE_PDF_ENGINE_PROFILE", "pdfium_paddleocr_cpu")
    assert batch_service._resolve_ocr_engine_profile() == "pdfium_paddleocr_cpu"

    monkeypatch.setenv("QUOTE_PDF_ENGINE_PROFILE", "pdfium_paddleocr_gpu")
    assert batch_service._resolve_ocr_engine_profile() == "pdfium_paddleocr_gpu"

    # Non-OCR native profile falls through to GPU worker availability check.
    monkeypatch.setenv("QUOTE_PDF_ENGINE_PROFILE", "pdfium_native")
    assert batch_service._resolve_ocr_engine_profile() == "pdfium_paddleocr_gpu"


def test_hm3_publish_staged_upserts_read_index_and_find_existing_uses_index(
    tmp_path, monkeypatch
):
    from research.company_profile.reads import (
        READ_INDEX_FILENAME,
        CompanyProfileReadService,
    )

    output_root = tmp_path / "output"
    staged_root = tmp_path / "staged"
    doc_ver_1 = "1" * 64
    doc_ver_2 = "2" * 64

    _persist_valid_v3_record(
        output_root,
        instrument_id="600519.SH",
        document_version=doc_ver_1,
        report_id="rep-1",
        work_id="wk-600519-1",
        review_status="completed",
    )
    reader = CompanyProfileReadService(output_root)
    reader.ensure_index()
    assert (output_root / READ_INDEX_FILENAME).is_file()

    # Stage a second company's reviewed V3 output and publish atomically.
    _persist_valid_v3_record(
        staged_root,
        instrument_id="000001.SZ",
        document_version=doc_ver_2,
        report_id="rep-2",
        work_id="wk-000001-1",
        review_status="completed_with_open_findings",
    )
    published = _publish_staged_v3_outputs(
        staged_root,
        output_root,
        expected_instrument_id="000001.SZ",
        expected_document_version=doc_ver_2,
    )
    assert published == 1

    # find_existing_document_versions must use the read index with ZERO JSON file reads.
    observed_json_reads: list[Path] = []
    real_read_bytes = Path.read_bytes

    def spy_read_bytes(self: Path) -> bytes:
        if self.suffix == ".json":
            observed_json_reads.append(self)
        return real_read_bytes(self)

    monkeypatch.setattr(Path, "read_bytes", spy_read_bytes)
    existing = find_existing_document_versions(output_root)
    assert observed_json_reads == []
    assert existing == {
        "600519.SH": {doc_ver_1},
        "000001.SZ": {doc_ver_2},
    }


def test_layout_whitespace_bloat_falls_back_only_bloated_page_and_preserves_normal_tables(
    monkeypatch,
):
    from research.company_profile.workpaper_sections import (
        _is_layout_whitespace_bloated,
        extract_selected_layout,
    )
    from research.document_processing.pdf.core import (
        NativePage,
        NativeResult,
    )
    from research.document_processing.pdf import NativeWorkerPool

    normal_native = "营业收入（元） 41,756,479,557.71 34,596,123,962.95 20.70%\n" * 25
    normal_layout = ("营业收入（元）      41,756,479,557.71      34,596,123,962.95      20.70%\n") * 25
    assert not _is_layout_whitespace_bloated(normal_layout, normal_native)

    bloated_native = "六、主要会计数据和财务指标\n营业收入（元） 41,756,479,557.71 34,596,123,962.95\n" * 15
    bloated_layout = ("六、主要会计数据和财务指标" + (" " * 1400) + "\n") * 16
    assert _is_layout_whitespace_bloated(bloated_layout, bloated_native)

    def _fake_extract(self, content, engine, *, target_pages=(), **kwargs):
        return NativeResult(
            2,
            (
                NativePage(1, normal_layout, 0.01, ()),
                NativePage(2, bloated_layout, 0.01, ()),
            ),
            (),
            "test",
        )

    monkeypatch.setattr(NativeWorkerPool, "extract", _fake_extract)
    out = extract_selected_layout(
        b"%PDF-1.4 dummy",
        (1, 2),
        native_pages=(
            {"page_number": 1, "text": normal_native},
            {"page_number": 2, "text": bloated_native},
        ),
    )
    assert out[0]["page"] == 1
    assert out[0]["text"] == normal_layout  # Normal table layout untouched byte-for-byte.
    assert out[0]["extraction_method"] == "shared-pdf-pypdf-layout.v1"
    assert "layout_limitation" not in out[0]

    assert out[1]["page"] == 2
    assert out[1]["text"] == bloated_native  # Bloated page falls back to clean native text.
    assert out[1]["extraction_method"] == "shared-native-text-fallback.v1"
    assert "布局空格异常膨胀" in out[1]["layout_limitation"]


def test_numeric_table_row_filters_multi_column_financial_rows_and_preserves_headings():
    from research.company_profile.workpaper_sections import _numeric_table_row

    assert _numeric_table_row(
        "一、上年年末余额 4,573,796,639.00 16,519,038,914.74 405,138,429.06"
    )
    assert _numeric_table_row(
        "（4）资产总额 88,017,918,649.84 812,815,944.34 -6,092,315.42"
    )
    assert _numeric_table_row("（1）毛利率 12.34% 15.67% 18.90%")
    # Real headings must never be filtered.
    assert not _numeric_table_row("第三节 管理层讨论与分析")
    assert not _numeric_table_row("一、2025年营业收入与利润情况")
    assert not _numeric_table_row("（一）主营业务分产品情况（2024-2025年）")
    assert not _numeric_table_row("3.7 研发投入情况")


def test_selection_section_rows_prunes_tiny_deep_bullets_only_when_oversized():
    from research.company_profile.workpaper_llm import _selection_section_rows
    from research.company_profile.workpaper_sections import IndexedSection

    def _sec(sid: str, path: tuple[str, ...], level: int, chars: int) -> IndexedSection:
        return IndexedSection(
            section_id=sid,
            section_path=path,
            start_page=1,
            start_offset=0,
            end_page=1,
            end_offset=chars,
            characters=chars,
            level=level,
        )

    parent = _sec("section-0001", ("第三节 管理层讨论与分析",), 0, 20_000)
    sub = _sec("section-0002", ("第三节 管理层讨论与分析", "1、业务资格"), 3, 5_000)
    big_deep = _sec(
        "section-0003",
        ("第三节 管理层讨论与分析", "1、业务资格", "（1）核心分部说明"),
        5,
        2_500,
    )
    tiny_bullets = [
        _sec(
            f"section-{i + 4:04d}",
            (
                "第三节 管理层讨论与分析",
                "1、业务资格",
                f"（{i + 2}）子公司持有编号为 {i:08d} 的经营证券期货业务许可证备案登记表",
            ),
            5,
            80,
        )
        for i in range(60)
    ]
    index = (parent, sub, big_deep, *tiny_bullets)
    path_ids = {s.section_path: s.section_id for s in index}

    # Under budget: exact full list preserved including tiny deep bullets.
    full = _selection_section_rows(index, path_ids, include_deep=True, max_bytes=500_000)
    assert len(full) == len(index)

    # Over budget: tiny level>=4 bullets pruned; level<=3 + substantial level>=4 preserved.
    pruned = _selection_section_rows(index, path_ids, include_deep=True, max_bytes=1_000)
    pruned_ids = [row[0] for row in pruned]
    assert pruned_ids == ["section-0001", "section-0002", "section-0003"]
    assert pruned[2][1] == "section-0002"


def test_hm1_near_zero_scanned_pdf_with_electronic_toc_triggers_ocr_skipping_native_page():
    # Simulate 000420.SZ: 25-page scanned PDF where ONLY page 3 has native electronic TOC text.
    page_texts = [""] * 25
    page_texts[2] = "Annual Report 2025 Table of Contents Section 1 Section 2 Section 3 MD&A."
    content = _pdf_bytes(page_texts)
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native")

    artifact = extractor.extract_bytes(content, source_file_id="near-zero-25p")

    assert artifact.page_count == 25
    assert artifact.status == "ocr_required"
    assert artifact.recovery_state == "document_ocr_required"
    assert artifact.diagnostics["document_zero_native_text"] is True
    assert artifact.diagnostics["near_zero_native_text"] is True
    assert artifact.diagnostics["native_text_page_count"] == 1
    assert artifact.diagnostics["empty_text_page_count"] == 24
    expected_pages = [p for p in range(1, 26) if p != 3]
    assert artifact.ocr_required_pages == expected_pages
    assert artifact.pages[2].ocr_required is False

    # Normal PDF with >=4 native text pages (even with blank dividers) must NOT trigger.
    mixed = [""] * 20
    for idx in (0, 2, 5, 10):
        mixed[idx] = f"Principal Business native content page {idx + 1} with sufficient text."
    normal_art = extractor.extract_bytes(_pdf_bytes(mixed), source_file_id="mixed-20p")
    assert normal_art.status == "parsed"
    assert normal_art.diagnostics["document_zero_native_text"] is False
    assert normal_art.diagnostics["near_zero_native_text"] is False


def test_focused_review_retries_shard_once_when_limit_payload_omitted():
    from research.company_profile.workpaper_review import (
        WORKPAPER_FOCUSED_REVIEW_POLICY,
        review_workpaper,
        workpaper_fact_hash,
    )

    report = _report()
    sections = index_sections(PAGES)
    packet = build_section_packet(report, PAGES, sections, _selection(sections))
    raw_draft = _draft(packet).model_dump(mode="json")
    normalized = normalize_workpaper_draft(
        raw_draft,
        metric_format_policy=V5,
        business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        prompt_version=WORKPAPER_STAGE_PROMPT_VERSION,
    )
    validated = WorkpaperDraftResponse.model_validate(
        normalized,
        context=workpaper_validation_context(WORKPAPER_STAGE_PROMPT_VERSION, V5),
    )
    paper = bind_workpaper_draft(
        validated,
        report=report,
        reading_scope=packet.reading_scope,
        evidence=packet.evidence,
        origin="controlled_fixture",
    )
    # Pick first fact that has at least one metric to exercise limit_metrics retry.
    target_elem, target_fact = next(
        (name, fact)
        for name in (
            "business_structure",
            "products_services",
            "revenue_model",
            "scale_and_mix",
            "operations_and_inputs",
            "customers_channels_markets",
            "operating_drivers",
            "material_changes",
        )
        for fact in getattr(paper.elements, name).facts
        if fact.metrics
    )
    target_hash = workpaper_fact_hash(target_fact)

    class _RetryStubProvider:
        offline_only = True

        def __init__(self, *, fix_on_retry: bool):
            self.fix_on_retry = fix_on_retry
            self.calls: list[dict[str, object]] = []
            self.workpaper_receipts: list[dict[str, object]] = []

        def workpaper_request(self, **kwargs):
            req_id = str(kwargs["request_id"])
            self.calls.append({"request_id": req_id, "instructions": kwargs["instructions"]})
            draft = kwargs["payload"]["draft"]
            shard_fids = [
                f["fact_id"]
                for el in (draft.get("elements") or {}).values()
                for f in (el.get("facts") or [])
            ]
            if req_id.endswith(":macro"):
                resp = {"reviewed_fact_ids": [], "findings": []}
            elif target_fact.fact_id in shard_fids:
                finding = {
                    "finding_id": "f-limit-1",
                    "element": target_elem,
                    "severity": "material",
                    "issue_type": "wrong_subject",
                    "action": "limit_metrics",
                    "affected_fact_id": target_fact.fact_id,
                    "evidence_ids": list(target_fact.evidence_ids),
                    "explanation": "metric scope limited to segment",
                }
                if req_id.endswith(":retry-1") and self.fix_on_retry:
                    finding["metric_limit"] = {
                        "fact_sha256": target_hash,
                        "metric_indices": [0],
                        "narrative_supported": True,
                    }
                resp = {"reviewed_fact_ids": shard_fids, "findings": [finding]}
            else:
                resp = {"reviewed_fact_ids": shard_fids, "findings": []}
            raw = json.dumps(resp, ensure_ascii=False)
            self.workpaper_receipts.append(
                {
                    "request_id": req_id,
                    "purpose": kwargs["purpose"],
                    "contract_status": "accepted",
                    "model": "stub-reviewer",
                    "source_label": "stub",
                    "response_hash": hashlib.sha256(raw.encode()).hexdigest(),
                    "request_hash": hashlib.sha256(req_id.encode()).hexdigest(),
                    "raw_content": raw,
                    "response_payload": resp,
                    "finish_reason": "stop",
                }
            )
            return resp

    ident = {
        **workpaper_processing_identity(
            real=False,
            review=True,
            subject_scope_limits=True,
            business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
            compact_high_output=True,
            metric_format_policy=V5,
        ),
        "workpaper_review_policy": WORKPAPER_FOCUSED_REVIEW_POLICY,
        "focused_review_shard_size": 10,
    }

    # Case 1: Retry supplies missing metric_limit -> completed_with_open_findings (NOT incomplete).
    prov_ok = _RetryStubProvider(fix_on_retry=True)
    reviewed_ok, _ = review_workpaper(
        paper, packet=packet, provider=prov_ok, work_id="wk-retry-ok", identity=ident
    )
    retry_calls = [c for c in prov_ok.calls if str(c["request_id"]).endswith(":retry-1")]
    assert len(retry_calls) == 1
    assert "f-limit-1(limit_metrics)" in str(retry_calls[0]["instructions"])
    assert reviewed_ok.quality_review is not None
    assert reviewed_ok.quality_review.status == "completed_with_open_findings"
    assert reviewed_ok.quality_review.error is None
    assert any(f.resolution == "metrics_limited" for f in reviewed_ok.quality_review.findings)

    # Case 2: Retry STILL omits metric_limit -> existing strict quarantine + incomplete safety net holds.
    prov_bad = _RetryStubProvider(fix_on_retry=False)
    reviewed_bad, _ = review_workpaper(
        paper, packet=packet, provider=prov_bad, work_id="wk-retry-bad", identity=ident
    )
    assert len([c for c in prov_bad.calls if str(c["request_id"]).endswith(":retry-1")]) == 1
    assert reviewed_bad.quality_review is not None
    assert reviewed_bad.quality_review.status == "incomplete"
    assert any(f.resolution == "quarantined" for f in reviewed_bad.quality_review.findings)


