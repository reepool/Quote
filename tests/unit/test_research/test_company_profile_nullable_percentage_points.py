"""Nullable percentage-point synonyms survive the complete binding/readback path."""
from copy import deepcopy
import hashlib
import json

import pytest

from research.company_profile.workpaper import CompanyProfileWorkpaper, standardize_workpaper_metrics, render_workpaper
from research.company_profile.workpaper_metric_format import LOCAL_PRESERVATION_REASON
from research.company_profile.workpaper_metric_format import LOCAL_METRIC_PRESERVATION_POLICY, METRIC_FORMAT_FLAG
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_sections import index_sections
from tests.unit.test_research.test_company_profile_6gk_metric_preservation import bind, material
from tests.unit.test_research.test_company_profile_workpaper import _selection


@pytest.mark.parametrize("raw", ["1.35", "1", "28"])
@pytest.mark.parametrize("unit,source_unit", [("个百分点", None), ("百分点", "个百分点")])
def test_nullable_percentage_point_synonyms_bind_standardize_and_json_readback(raw, unit, source_unit):
    pages, packet, payload = material(raw + "个百分点", None, unit=unit, source_unit=source_unit)
    metric = payload["elements"]["scale_and_mix"]["facts"][0]["metrics"][5]
    metric["raw_value"] = raw
    metric.pop("value")  # Real compact responses omit this optional field.
    before = deepcopy(payload)
    paper = bind(packet, payload)  # Original bind calls the original standardizer.
    paper = standardize_workpaper_metrics(paper)
    loaded = CompanyProfileWorkpaper.model_validate_json(paper.model_dump_json())
    fact = loaded.elements.scale_and_mix.facts[0]
    assert len(fact.metrics) == 6 and [m.value for m in fact.metrics[:5]] == ["100.00"] * 5
    kept = fact.metrics[5]
    assert kept.raw_value == raw and kept.value is None
    assert (kept.unit, kept.source_unit) == ("百分点", "个百分点")
    assert LOCAL_PRESERVATION_REASON in kept.uncertainty_reason
    assert (kept.subject_scope, kept.period) == ("consolidated_group", "2025")
    assert loaded.evidence == paper.evidence == packet.evidence and payload == before
    loaded.validate_pages(pages)


@pytest.mark.parametrize("changes", [
    {"unit": "百分点", "source_unit": "%"},
    {"unit": "百分点", "source_unit": "％"},
    {"unit": "亿元", "source_unit": "万元"},
    {"value": "2.35"},
    {"subject_scope": "not_a_valid_subject"},
    {"raw_value": "999999"},
])
def test_percentage_point_synonym_fix_keeps_conflicting_fact_isolated_after_json_readback(changes):
    _, packet, payload = material("1.35个百分点", None, unit="个百分点", source_unit="个百分点")
    metric = payload["elements"]["scale_and_mix"]["facts"][0]["metrics"][5]
    metric.update({"raw_value": "1.35", "uncertainty_reason": LOCAL_PRESERVATION_REASON, **changes})
    paper = bind(packet, payload)
    loaded = CompanyProfileWorkpaper.model_validate_json(standardize_workpaper_metrics(paper).model_dump_json())
    assert not loaded.elements.scale_and_mix.facts
    assert loaded.elements.business_structure.facts


def test_percentage_point_nullable_fix_keeps_narrative_and_evidence_checks():
    _, packet, payload = material("1.35个百分点", None, unit="个百分点", source_unit="个百分点")
    fact = payload["elements"]["scale_and_mix"]["facts"][0]
    fact["metrics"][5]["raw_value"] = "1.35"
    wrong_narrative = deepcopy(payload)
    wrong_narrative["elements"]["scale_and_mix"]["facts"][0]["text"] = "本期收入999999元。"
    paper = bind(packet, wrong_narrative)
    assert not CompanyProfileWorkpaper.model_validate_json(paper.model_dump_json()).elements.scale_and_mix.facts
    fact["evidence_ids"] = ["wrong-source"]
    with pytest.raises(ValueError, match="outside"):
        bind(packet, payload)


@pytest.mark.parametrize("mode,status", [("local_complete_response", "rejected"),
    ("local_accepted_binding_response", "accepted")])
def test_local_consumption_keeps_original_status_hash_usage_and_legacy_shape(mode, status):
    pages, packet, payload = material("1.35个百分点", None, unit="个百分点", source_unit=None)
    payload["elements"]["scale_and_mix"]["facts"][0]["metrics"][5]["raw_value"] = "1.35"
    if status == "accepted":
        payload.pop("schema_version")  # The real compact accepted response omits this default.
    raw = json.dumps(payload, ensure_ascii=False)
    raw_hash = hashlib.sha256(raw.encode()).hexdigest()
    selected = _selection(index_sections(pages)).model_dump(mode="json")
    selected_raw = json.dumps(selected, ensure_ascii=False)
    identity = workpaper_processing_identity(real=False)
    identity[METRIC_FORMAT_FLAG] = LOCAL_METRIC_PRESERVATION_POLICY
    common = dict(model="fixture-author", source_label="fixture-source", selected_profile="fixture-profile",
        finish_reason="stop", usage={"input_tokens": 10, "output_tokens": 20, "total_tokens": 30})
    resume = dict(mode=mode, document_version=packet.report.document_version,
        original_processing_identity=identity,
        selection_response=selected,
        selection_receipt=dict(**common, purpose="select_profile_sections", request_id="original-selection",
            scope_kind="report_heading_index", contract_status="accepted", raw_content=selected_raw,
            response_hash=hashlib.sha256(selected_raw.encode()).hexdigest(), response_payload=selected),
        failed_response=dict(content=raw, content_sha256=raw_hash, finish_reason="stop"),
        failed_call=dict(**common, purpose="extract_profile_workpaper", request_id="original-extraction",
            scope_kind="selected_source_sections", contract_status=status, response_hash=raw_hash,
            section_ids=tuple(s.section_id for s in packet.reading_scope.sections),
            physical_pages=tuple(sorted({span.page for e in packet.evidence for span in e.source_spans}))),
        original_failed_physical_attempt={"status": "success", "usage": common["usage"]})
    local_identity = {**identity, "local_format_only": True,
        "workpaper_extraction_resume_hash": hashlib.sha256(json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()).hexdigest()}
    result = run_workpaper(report=packet.report, pages=pages, processing_identity=local_identity,
        provider=None, work_id="local-only-status", extraction_resume=resume)
    loaded = CompanyProfileWorkpaper.model_validate_json(result.workpaper.model_dump_json())
    assert loaded.generation.extraction.contract_status == result.receipts[-1]["contract_status"] == status
    assert loaded.generation.extraction.response_hash == raw_hash
    assert loaded.generation.extraction.usage.total_tokens == 30
    assert f"原抽取合同仍为{status}" in render_workpaper(loaded)
    assert loaded.quality_review is None
    consumption = loaded.generation.local_complete_consumption.model_dump(mode="json")
    assert ("original_contract_status" in consumption) is (status == "accepted")
    assert result.receipts[-1]["raw_content"] == raw
    invalid = {**resume, "failed_call": {**resume["failed_call"], "contract_status": "rejected" if status == "accepted" else "accepted"}}
    invalid_identity = {**local_identity, "workpaper_extraction_resume_hash": hashlib.sha256(json.dumps(
        invalid, ensure_ascii=False, sort_keys=True).encode()).hexdigest()}
    with pytest.raises(ValueError, match="original extraction attribution"):
        run_workpaper(report=packet.report, pages=pages, processing_identity=invalid_identity,
            provider=None, work_id="wrong-status", extraction_resume=invalid)
