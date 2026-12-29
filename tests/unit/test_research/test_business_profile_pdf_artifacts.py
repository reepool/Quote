from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path

import pytest
from pypdf import PdfWriter
from pypdf.generic import DictionaryObject, NameObject, StreamObject

from research.document_processing.annual_report_pdf_artifacts import (
    BUSINESS_PROFILE_PDF_ARTIFACT_SCHEMA_VERSION,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    BusinessProfilePdfPageCache,
    build_not_disclosed_diagnostic,
    build_table_parse_failure_diagnostic,
    build_unsupported_template_diagnostic,
    ensure_archived_pdf_page_artifact,
    merge_business_profile_pdf_artifacts,
)
from scripts.research_business_profile_pdf_artifact import build_pdf_artifact


def _pdf_bytes(page_texts, *, encrypted=False):
    writer = PdfWriter()
    for text in page_texts:
        page = writer.add_blank_page(width=612, height=792)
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
    if encrypted:
        writer.encrypt("secret")
    output = BytesIO()
    writer.write(output)
    return output.getvalue()


def test_extracts_page_text_heading_density_and_hashes():
    content = _pdf_bytes(
        [
            "Principal Business and business model with enough native text for analysis",
            "Segment Information revenue and cost analysis with product details",
        ]
    )
    extractor = BusinessProfilePdfArtifactExtractor(low_text_character_threshold=10)

    artifact = extractor.extract_bytes(content, source_file_id="source-1")

    assert artifact.schema_version == BUSINESS_PROFILE_PDF_ARTIFACT_SCHEMA_VERSION
    assert artifact.status == "parsed"
    assert artifact.page_count == 2
    assert artifact.pages[0].native_text_status == "extracted"
    assert artifact.pages[0].text_density_per_square_inch > 0
    assert artifact.pages[0].text_hash
    assert artifact.pages[0].page_artifact_hash
    assert {item.heading_type for item in artifact.heading_index} >= {
        "principal_business",
        "business_model",
        "segment_information",
    }
    assert artifact.artifact_hash


def test_low_text_only_enters_ocr_queue_when_page_is_targeted():
    content = _pdf_bytes(["x", "y"])
    extractor = BusinessProfilePdfArtifactExtractor(low_text_character_threshold=10)

    artifact = extractor.extract_bytes(content, target_page_numbers=[2])

    assert artifact.low_text_pages == [2]
    assert artifact.ocr_required_pages == [2]
    assert artifact.pages[0].page_number == 2
    assert artifact.pages[0].field_relevant is True
    assert artifact.pages[0].ocr_required is True
    assert artifact.status == "ocr_required"


def test_target_pages_are_forwarded_to_shared_router_and_profile_is_cache_identity():
    content = _pdf_bytes(["first page native text", "second page native text"])
    native = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native")
    ocr = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_paddleocr_cpu")

    targeted = native.extract_bytes(content, target_page_numbers=[2])

    assert [page.page_number for page in targeted.pages] == [2]
    assert native._parameter_hash({2}) != ocr._parameter_hash({2})


def test_page_cache_round_trip_and_recovery_merge(tmp_path):
    content = _pdf_bytes(["Principal Business native text", "bad"])
    base = BusinessProfilePdfArtifactExtractor(low_text_character_threshold=10).extract_bytes(
        content, target_page_numbers=[1]
    )
    recovered = BusinessProfilePdfArtifactExtractor(low_text_character_threshold=10).extract_bytes(
        content, target_page_numbers=[2], ocr_mode="section_extract", recovery_policy="force_ocr"
    )
    merged = merge_business_profile_pdf_artifacts(base, recovered)
    assert merged.page_count == 2
    assert [page.page_number for page in merged.pages] == [1, 2]

    cache = BusinessProfilePdfPageCache(tmp_path / "cache")
    identity = {"content_hash": "a" * 64, "physical_page_number": 2, "profile": "test"}
    cache.put(identity, {"selected_method": "ocr", "selected_text": "cached"})
    assert cache.get(identity)["selected_text"] == "cached"


def test_artifact_page_preserves_ocr_method_confidence_and_provenance(monkeypatch):
    from research.document_processing.pdf import PdfDocumentResult, PdfPageResult

    class FakeRouter:
        def parse(self, request):
            page = PdfPageResult(
                page_number=2,
                text="OCR extracted disclosure",
                extraction_method="ocr",
                quality_status="ocr_success",
                text_hash="text-hash",
                page_result_hash="page-hash",
                confidence=0.97,
                provenance=({"engine": "paddleocr"},),
            )
            return PdfDocumentResult(
                "shared_pdf.v1", "test", request.profile.name,
                request.content_hash, request.parameter_hash, 2, (page,), "success",
                requested_pages=(2,),
            )

    monkeypatch.setattr("research.document_processing.pdf.build_router", lambda profile: FakeRouter())
    artifact = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native").extract_bytes(
        _pdf_bytes(["unused", "native fallback"]), target_page_numbers=[2]
    )

    page = artifact.pages[0]
    assert page.extraction_method == "ocr"
    assert page.ocr_confidence == 0.97
    assert page.extraction_provenance == [{"engine": "paddleocr"}]
    assert artifact.diagnostics["extraction_methods"] == ["ocr"]


def test_failure_classes_cover_invalid_malformed_and_encrypted_pdf():
    extractor = BusinessProfilePdfArtifactExtractor()

    invalid = extractor.extract_bytes(b"not a pdf")
    malformed = extractor.extract_bytes(b"%PDF-1.7\nnot-valid")
    encrypted = extractor.extract_bytes(_pdf_bytes(["secret"], encrypted=True))

    assert invalid.status == "parse_failed"
    assert invalid.diagnostics["failure_class"] == "invalid_pdf_signature"
    assert invalid.parser_diagnostics[0].outcome == "unsupported"
    assert malformed.diagnostics["failure_class"] == "malformed_pdf"
    assert malformed.parser_diagnostics[0].outcome == "malformed"
    assert encrypted.encrypted is True
    assert encrypted.diagnostics["failure_class"] == "encrypted_password_required"
    assert encrypted.parser_diagnostics[0].outcome == "encrypted"


def test_glyph_decoding_failure_is_distinct_and_queues_target_page_for_ocr():
    content = _pdf_bytes(["Principal Business \x01\x02\x03 corrupted glyphs"])
    artifact = BusinessProfilePdfArtifactExtractor(
        low_text_character_threshold=1,
        glyph_decoding_ratio_threshold=0.01,
    ).extract_bytes(content, target_page_numbers=[1])

    assert artifact.pages[0].native_text_status == "glyph_decoding_error"
    assert artifact.pages[0].suspicious_glyph_count == 3
    assert artifact.diagnostics["glyph_decoding_pages"] == [1]
    assert artifact.ocr_required_pages == [1]
    assert [item.outcome for item in artifact.parser_diagnostics] == [
        "glyph_decoding",
        "ocr_required",
    ]


def test_mojibake_letters_are_detected_without_heading_match():
    # This resembles a broken ToUnicode map: valid Unicode letters from
    # unrelated scripts, with no Chinese glyphs and no replacement character.
    content = _pdf_bytes(["àáâä 2025 çéêë ìíîï"])
    artifact = BusinessProfilePdfArtifactExtractor(
        low_text_character_threshold=1,
        glyph_decoding_ratio_threshold=0.05,
    ).extract_bytes(content)

    assert artifact.pages[0].native_text_status == "glyph_decoding_error"
    assert artifact.pages[0].ocr_required is True
    assert artifact.pages[0].field_relevant is False
    assert artifact.diagnostics["glyph_decoding_pages"] == [1]


def test_downstream_diagnostics_keep_parse_failures_separate_from_not_disclosed():
    table_failure = build_table_parse_failure_diagnostic(
        page_numbers=[8, 7, 8],
        field_name="segment_revenue",
        detail="merged header spans pages",
    )
    unsupported = build_unsupported_template_diagnostic(
        page_numbers=[12],
        detail="issuer-specific reserve table",
    )
    not_disclosed = build_not_disclosed_diagnostic(
        field_name="hedge_quantity",
        section_parse_succeeded=True,
        page_numbers=[30],
    )

    assert table_failure.outcome == "table_parse_failure"
    assert table_failure.page_numbers == [7, 8]
    assert table_failure.blocks_numeric_candidates is True
    assert unsupported.outcome == "unsupported_template"
    assert not_disclosed.outcome == "not_disclosed"
    assert not_disclosed.blocks_numeric_candidates is True


def test_not_disclosed_requires_successful_section_parse_and_evidence():
    with pytest.raises(ValueError, match="successfully parsed"):
        build_not_disclosed_diagnostic(
            field_name="unit_cost",
            section_parse_succeeded=False,
            page_numbers=[20],
        )
    with pytest.raises(ValueError, match="evidence pages"):
        build_not_disclosed_diagnostic(
            field_name="unit_cost",
            section_parse_succeeded=True,
            page_numbers=[],
        )


def test_table_parse_failure_requires_evidence_pages():
    with pytest.raises(ValueError, match="requires evidence pages"):
        build_table_parse_failure_diagnostic(
            page_numbers=[],
            detail="merged header spans pages",
        )


def test_artifact_store_writes_gzip_beside_original_and_short_circuits(tmp_path):
    source_path = (
        tmp_path
        / "SSE"
        / "600309"
        / "2025-12-31"
        / "original"
        / "announcement_hash.pdf"
    )
    source_path.parent.mkdir(parents=True)
    source_path.write_bytes(_pdf_bytes(["Principal Business native text"]))
    artifact = BusinessProfilePdfArtifactExtractor(
        low_text_character_threshold=5
    ).extract_file(source_path, source_file_id="source-1")
    store = BusinessProfilePdfArtifactStore()

    first = store.write(artifact)
    second = store.write(artifact)
    stored = store.read(first.artifact_path)

    assert first.status == "written"
    assert second.status == "unchanged"
    assert Path(first.artifact_path).parent.parent.name == "derived"
    assert stored["artifact_hash"] == artifact.artifact_hash
    assert stored["source_file_id"] is None
    assert stored["source_pdf_path"] is None
    assert stored["pages"][0]["text"].startswith("Principal Business")


def test_artifact_identity_and_layout_are_stable(tmp_path):
    content = _pdf_bytes(["Principal Business native text"])
    extractor = BusinessProfilePdfArtifactExtractor(low_text_character_threshold=5)
    first = extractor.extract_bytes(content, source_pdf_path="/old/report.pdf")
    second = extractor.extract_bytes(
        content,
        source_file_id="another-source",
        source_pdf_path="/new/report.pdf",
    )
    targeted = extractor.extract_bytes(content, target_page_numbers=[1])
    source_path = tmp_path / "original" / "report.pdf"
    store = BusinessProfilePdfArtifactStore()

    assert first.artifact_hash == second.artifact_hash
    assert first.parameter_hash == second.parameter_hash
    assert targeted.parameter_hash != first.parameter_hash
    assert (
        store.artifact_path(
            source_path,
            source_content_hash=first.source_content_hash,
            extractor_version="table-parser.v1",
            parameter_hash=first.parameter_hash,
            artifact_kind="tables",
        ).parts[-3]
        == "tables"
    )
    assert (
        store.artifact_path(
            source_path,
            source_content_hash=first.source_content_hash,
            extractor_version="ocr-worker.v1",
            parameter_hash=first.parameter_hash,
            artifact_kind="ocr",
        ).parts[-3]
        == "ocr"
    )


def test_concurrent_identical_artifact_writes_are_atomic(tmp_path):
    source_path = tmp_path / "original" / "report.pdf"
    source_path.parent.mkdir(parents=True)
    source_path.write_bytes(_pdf_bytes(["Principal Business native text"]))
    artifact = BusinessProfilePdfArtifactExtractor(
        low_text_character_threshold=5
    ).extract_file(source_path, source_file_id="source-1")
    store = BusinessProfilePdfArtifactStore()

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _index: store.write(artifact), range(16)))

    assert {result.artifact_hash for result in results} == {artifact.artifact_hash}
    assert {result.status for result in results} <= {"written", "unchanged"}
    assert sum(result.status == "written" for result in results) == 1
    assert not list(tmp_path.rglob("*.part"))


def test_diagnostics_only_command_helper_does_not_write_artifact(tmp_path):
    source_path = tmp_path / "original" / "report.pdf"
    source_path.parent.mkdir(parents=True)
    source_path.write_bytes(_pdf_bytes(["Principal Business native text"]))

    payload = build_pdf_artifact(
        source_pdf=source_path,
        diagnostics_only=True,
        low_text_character_threshold=5,
    )

    assert payload["status"] == "parsed"
    assert payload["artifact_path"] is None
    assert payload["parameter_hash"]
    assert payload["parser_diagnostics"] == []
    assert not (tmp_path / "derived").exists()


def test_archived_manifest_page_artifact_is_hash_bound_and_reused(tmp_path):
    source_path = tmp_path / "original" / "report.pdf"
    source_path.parent.mkdir(parents=True)
    content = _pdf_bytes(["Principal Business native text"])
    source_path.write_bytes(content)
    manifest = {
        "source_file_id": "source-1",
        "archive_path": str(source_path),
        "content_hash": __import__("hashlib").sha256(content).hexdigest(),
    }

    class CountingExtractor(BusinessProfilePdfArtifactExtractor):
        def __init__(self):
            super().__init__(low_text_character_threshold=5)
            self.calls = 0

        def extract_bytes(self, *args, **kwargs):
            self.calls += 1
            return super().extract_bytes(*args, **kwargs)

    extractor = CountingExtractor()
    first = ensure_archived_pdf_page_artifact(manifest, extractor=extractor)
    second = ensure_archived_pdf_page_artifact(manifest, extractor=extractor)

    assert first["status"] == "written"
    assert second["status"] == "unchanged"
    assert first["cache_status"] == "miss"
    assert second["cache_status"] == "hit"
    assert extractor.calls == 1
    assert first["artifact_hash"] == second["artifact_hash"]
    assert second["artifact"].source_file_id == "source-1"

    source_path.write_bytes(content + b"changed")
    with pytest.raises(RuntimeError, match="hash mismatch"):
        ensure_archived_pdf_page_artifact(manifest)


def test_failed_artifact_cache_does_not_block_explicit_retry(tmp_path):
    source_path = tmp_path / "original" / "report.pdf"
    source_path.parent.mkdir(parents=True)
    content = _pdf_bytes(["Principal Business native text"])
    source_path.write_bytes(content)
    manifest = {
        "source_file_id": "source-1",
        "archive_path": str(source_path),
        "content_hash": __import__("hashlib").sha256(content).hexdigest(),
    }

    class FailOnceExtractor(BusinessProfilePdfArtifactExtractor):
        def __init__(self):
            super().__init__(low_text_character_threshold=5)
            self.calls = 0

        def extract_bytes(self, raw, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return self._failure_artifact(
                    source_file_id=kwargs.get("source_file_id"),
                    source_pdf_path=kwargs.get("source_pdf_path"),
                    source_content_hash=manifest["content_hash"],
                    parameter_hash=self._parameter_hash(
                        self._normalize_target_pages(kwargs.get("target_page_numbers") or ()),
                        ocr_mode=kwargs.get("ocr_mode") or "none",
                        recovery_policy=kwargs.get("recovery_policy") or "native_first",
                    ),
                    failure_class="native_worker_exit",
                    error=RuntimeError("native worker exited with code 1"),
                )
            return super().extract_bytes(raw, **kwargs)

    extractor = FailOnceExtractor()
    failed = ensure_archived_pdf_page_artifact(manifest, extractor=extractor)
    blocked = ensure_archived_pdf_page_artifact(manifest, extractor=extractor)
    calls_after_block = extractor.calls
    recovered = ensure_archived_pdf_page_artifact(
        manifest,
        extractor=extractor,
        retry_failed_artifact=True,
    )

    assert failed["artifact"].status == "parse_failed"
    assert blocked["cache_status"] == "hit"
    assert blocked["artifact"].status == "parse_failed"
    assert recovered["cache_status"] == "miss"
    assert recovered["artifact"].status == "parsed"
    assert recovered["artifact"].page_count > 0
    assert extractor.calls == calls_after_block + 1
    assert source_path.read_bytes() == content
    retained = list(tmp_path.rglob("*.parse_failed.*"))
    assert len(retained) == 1
    import gzip

    retained_text = gzip.decompress(retained[0].read_bytes()).decode("utf-8")
    assert "native worker exited with code 1" in retained_text


def test_archived_artifact_cache_is_separate_for_engine_profiles(tmp_path):
    source_path = tmp_path / "original" / "report.pdf"
    source_path.parent.mkdir(parents=True)
    content = _pdf_bytes(["Principal Business native text"])
    source_path.write_bytes(content)
    manifest = {
        "source_file_id": "source-1",
        "archive_path": str(source_path),
        "content_hash": __import__("hashlib").sha256(content).hexdigest(),
    }
    store = BusinessProfilePdfArtifactStore()
    native = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native", low_text_character_threshold=5)
    ocr = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_paddleocr_cpu", low_text_character_threshold=5)

    first = ensure_archived_pdf_page_artifact(manifest, extractor=native, store=store)
    second = ensure_archived_pdf_page_artifact(manifest, extractor=ocr, store=store)

    assert first["cache_status"] == "miss"
    assert second["cache_status"] == "miss"
    assert first["artifact_path"] != second["artifact_path"]


def test_600036_mapping_corruption_is_recovered_natively_not_ocr():
    path = Path("data/filings/announcements/blobs/ab/abe612a273468072b176dd51ea460c1e1596f8ca729cbc6db3fa28ba9a57ea79.pdf")
    if not path.exists():
        pytest.skip("optional archived 600036.SH fixture is not present")
    artifact = BusinessProfilePdfArtifactExtractor().extract_file(path, source_file_id="600036.SH")
    assert artifact.status == "parsed"
    assert artifact.page_count == 350
    assert sum(page.native_text_status == "glyph_decoding_error" for page in artifact.pages) == 0
    assert len(artifact.heading_index) > 0
    assert not any(d.outcome == "not_disclosed" for d in artifact.parser_diagnostics)


@pytest.mark.parametrize("page_count", [0, 2])
def test_worker_timeout_creates_retryable_failure_artifact(monkeypatch, page_count):
    from types import SimpleNamespace

    from research.document_processing.pdf import PdfDiagnostic, PdfDocumentResult, PdfPageResult

    result = PdfDocumentResult(
        "shared_pdf.v1", "test", "pypdf_native", "", "", page_count,
        (PdfPageResult(1, "partial heading", "native_text", "usable", "", ""),)
        if page_count else (),
        "partial" if page_count else "failed",
        (PdfDiagnostic("native_worker_timeout", "native worker timed out"),),
    )
    monkeypatch.setattr(
        "research.document_processing.pdf.build_router",
        lambda profile: SimpleNamespace(parse=lambda request: result),
    )

    artifact = BusinessProfilePdfArtifactExtractor(engine_profile="pypdf_native").extract_bytes(
        _pdf_bytes(["partial heading", "missing content"])
    )

    assert artifact.status == "parse_failed"
    assert artifact.diagnostics["failure_class"] == "native_worker_timeout"
    assert artifact.parser_diagnostics[0].outcome == "extraction_failure"
    assert artifact.parser_diagnostics[0].retryable
