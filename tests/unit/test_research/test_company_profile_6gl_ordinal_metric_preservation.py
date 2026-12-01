"""6.GL ordinal spelling preserves sourced facts without numeric promotion."""
from copy import deepcopy

import pytest

from research.company_profile.models import ReportIdentity
from research.company_profile.workpaper import (
    ELEMENT_LABELS, WorkpaperDraftResponse, bind_workpaper_draft,
    normalize_workpaper_draft, workpaper_validation_context,
)
from research.company_profile.workpaper_delivery import project_workpaper_delivery
from research.company_profile.workpaper_metric_format import (
    GROUPED_DECIMAL_METRIC_FORMAT_POLICY, LOCAL_METRIC_PRESERVATION_POLICY,
    LOCAL_PRESERVATION_REASON, RAW_NULL_METRIC_FORMAT_POLICY,
)
from research.company_profile.workpaper_sections import (
    SectionSelection, build_section_packet, index_sections,
)


@pytest.fixture(autouse=True)
def no_external_io(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GL ordinal tests must not use network or databases")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("sqlite3.connect", denied)


@pytest.fixture
def material():
    # Controlled source fixture, not a replacement for the frozen report/wire.
    text = "公司开展证券研究服务，公募佣金收入行业排名第17位，同比提升6位。"
    pages = (
        {"page": 61, "text": "第三节 经营分析\n一、研究业务\n2025年上半年\n" + text + "\n"},
        {"page": 62, "text": "第四节 其他\n本次未读。\n"},
    )
    report = ReportIdentity(instrument_id="000750.SZ", report_id="ordinal-fixture",
        document_version="ordinal-fixture-document", report_period="2025-12-31",
        published_at="2026-04-01T16:00:00+00:00")
    index = index_sections(pages)
    selection = SectionSelection(
        selected_section_ids=tuple(s.section_id for s in index
            if s.level == 0 and "经营分析" in s.section_path[-1]),
        rationale="研究业务有源格式验证。", stop_reason="仅验证小型来源。")
    packet = build_section_packet(report, pages, index, selection)
    metric = dict(name="公募佣金收入行业排名", raw_value="第17位", value="17", unit="位",
        source_unit="位", subject_scope="consolidated_group", period="2025H1")
    elements = {name: dict(status="unclear", facts=[], limitations=["本fixture未覆盖。"])
        for name in ELEMENT_LABELS}
    elements["revenue_model"] = dict(status="observed", limitations=[], facts=[dict(
        fact_id="od-001", text=text, subject_scope="consolidated_group", period="2025H1",
        evidence_ids=[e.evidence_id for e in packet.evidence], metrics=[metric,
            {**metric, "name": "公募佣金收入行业排名提升", "raw_value": "6", "value": "6"}])])
    return pages, packet, dict(elements=elements)


def bind(packet, payload, policy=LOCAL_METRIC_PRESERVATION_POLICY):
    normalized = normalize_workpaper_draft(payload, metric_format_policy=policy)
    typed = WorkpaperDraftResponse.model_validate(normalized,
        context=workpaper_validation_context(metric_format_policy=policy))
    return bind_workpaper_draft(typed, report=packet.report, reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin="controlled_fixture")


def test_v4_preserves_ordinal_at_original_index_and_valid_sibling(material):
    pages, packet, payload = material
    before = deepcopy(payload)
    paper = bind(packet, payload)
    original = before["elements"]["revenue_model"]["facts"][0]
    fact, = paper.elements.revenue_model.facts
    ordinal, sibling = fact.metrics
    assert fact.fact_id == original["fact_id"] and fact.text == original["text"]
    assert list(fact.evidence_ids) == original["evidence_ids"]
    assert ordinal.model_dump() == {**original["metrics"][0], "value": None,
        "currency": None, "comparison_basis": None, "qualifier": "exact",
        "uncertainty_reason": LOCAL_PRESERVATION_REASON}
    assert sibling.raw_value == sibling.value == "6" and sibling.unit == "位"
    assert sibling.uncertainty_reason is None
    assert payload == before and paper.evidence == packet.evidence
    assert any("metrics.0" in note for note in paper.elements.revenue_model.limitations)
    assert paper.generation is None and paper.quality_review is None
    assert project_workpaper_delivery(paper)["facts"][0]["review_basis"] == "not_reviewed"
    paper.validate_pages(pages)


@pytest.mark.parametrize("policy", [RAW_NULL_METRIC_FORMAT_POLICY, GROUPED_DECIMAL_METRIC_FORMAT_POLICY])
def test_v2_v3_keep_rejecting_non_decimal_ordinal(material, policy):
    _, packet, payload = material
    before = deepcopy(payload)
    paper = bind(packet, payload, policy)
    assert not paper.elements.revenue_model.facts
    assert any("decimal strings" in note for note in paper.elements.revenue_model.limitations)
    assert payload == before


@pytest.mark.parametrize("changes", [
    {"value": "18"}, {"value": "-17"}, {"value": 17},
    {"unit": "元"}, {"source_unit": "元"},
    {"currency": "USD", "unit": "人民币元", "source_unit": "人民币元"},
    {"raw_value": "第-17位", "value": "-17"},
    {"raw_value": "第+17位"}, {"raw_value": "第17.0位"},
    {"raw_value": "第十七位"}, {"raw_value": "第第17位"},
    {"raw_value": "第17%", "unit": "百分点", "source_unit": "%"},
    {"subject_scope": "invalid_scope"},
])
def test_conflicting_proposals_and_non_literal_ordinals_stay_rejected(material, changes):
    _, packet, payload = material
    payload["elements"]["revenue_model"]["facts"][0]["metrics"][0].update(changes)
    before = deepcopy(payload)
    assert not bind(packet, payload).elements.revenue_model.facts
    assert payload == before


@pytest.mark.parametrize("case", ["missing_raw", "wrong_narrative", "unknown_reference", "source_coordinates"])
def test_ordinal_null_retains_original_source_checks(material, case):
    pages, packet, payload = material
    fact = payload["elements"]["revenue_model"]["facts"][0]
    if case == "missing_raw":
        fact["metrics"][0].update(raw_value="第18位", value="18")
    elif case == "wrong_narrative":
        fact["text"] = "公司公募佣金收入999999万元。"
    elif case == "unknown_reference":
        fact["evidence_ids"] = ["unknown"]
    before = deepcopy(payload)
    if case == "unknown_reference":
        with pytest.raises(ValueError, match="outside"):
            bind(packet, payload)
    else:
        paper = bind(packet, payload)
        if case == "source_coordinates":
            altered = tuple({**p, "text": p["text"].replace("第17位", "第18位")} for p in pages)
            with pytest.raises(ValueError, match="source span"):
                paper.validate_pages(altered)
        else:
            assert not paper.elements.revenue_model.facts
            assert paper.standardization_notes
    assert payload == before
