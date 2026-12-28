"""6.GK: local format salvage is neither a semantic nor a source verdict."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    CompanyProfileWorkpaper, WorkpaperDraftResponse, WorkpaperFact, bind_workpaper_draft,
    normalize_workpaper_draft, workpaper_elements, workpaper_validation_context, render_workpaper,
)
from research.company_profile.workpaper_delivery import project_workpaper_delivery
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_metric_format import (
    GROUPED_DECIMAL_METRIC_FORMAT_POLICY, LOCAL_METRIC_PRESERVATION_POLICY as POLICY,
    LOCAL_PRESERVATION_REASON, METRIC_FORMAT_FLAG, normalize_directional_metric_format,
)
from research.company_profile.workpaper_review import review_workpaper
from research.company_profile.workpaper_sections import SectionPacket, build_section_packet, index_sections
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _draft, _report, _selection
from tests.unit.test_research.test_company_profile_workpaper_review import Provider

ROOT = Path(__file__).resolve().parents[3]
GJ = ROOT / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-core-closeout-20261201"


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GK preservation tests must not use the network")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def material(raw="12.5%", value="12.5%", **updates):
    pages = tuple({**p, "text": ("单位：元\n" if p["page"] == 3 else "") + p["text"]
        + (f"指标{raw}。\n" if p["page"] == 3 else "")} for p in PAGES)
    packet = build_section_packet(_report(), pages, index_sections(pages), _selection(index_sections(pages)))
    draft = _draft(packet).model_dump(mode="json")
    fact = draft["elements"]["scale_and_mix"]["facts"][0]
    valid = fact["metrics"][0]
    fact["metrics"] = [{**valid, "name": f"合法指标{i}"} for i in range(5)] + [
        {**valid, "name": "待标准化", "raw_value": raw, "value": value,
         "unit": "%", "source_unit": "%", "currency": None, **updates}]
    return pages, packet, draft


def bind(packet, raw, policy=POLICY):
    return bind_workpaper_draft(WorkpaperDraftResponse.model_validate(
        normalize_workpaper_draft(raw, metric_format_policy=policy, business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY),
        context=workpaper_validation_context(metric_format_policy=policy)),
        report=packet.report, reading_scope=packet.reading_scope, evidence=packet.evidence,
        origin="controlled_fixture")


@pytest.mark.parametrize("raw,value,updates", [
    ("12.5%", "12.5%", {}), ("12.5%", "12.5%%", {}),
    ("约100元", "100", {"unit": "元", "source_unit": "元", "qualifier": "exact"}),
    ("近100元", "100", {"unit": "元", "source_unit": "元", "qualifier": "exact"}),
    ("超过90%", "90", {"qualifier": "greater_than"}),
    ("突破90%", "90%", {"qualifier": "greater_than"}),
    ("2,000余场", "2000", {"unit": "场", "source_unit": "场", "qualifier": "greater_than"}),
    ("1,971万", "1971", {"unit": "万人次", "source_unit": None}),
    ("-", "-", {"unit": None, "source_unit": None}),
    ("不适用", None, {"unit": None, "source_unit": None}),
    ("扭亏", "扭亏", {"unit": None, "source_unit": None}),
])
def test_compound_five_valid_metrics_survive_one_source_format_problem(raw, value, updates):
    pages, packet, payload = material(raw, value, **updates)
    before = deepcopy(payload)
    paper = bind(packet, payload)
    fact = paper.elements.scale_and_mix.facts[0]
    assert len(fact.metrics) == 6
    assert [m.value for m in fact.metrics[:5]] == ["100.00"] * 5
    preserved = fact.metrics[5]
    assert preserved.value is None and preserved.raw_value == raw
    assert preserved.source_unit == updates.get("source_unit", "%")
    assert preserved.period == "2025" and preserved.subject_scope == "consolidated_group"
    assert LOCAL_PRESERVATION_REASON in preserved.uncertainty_reason
    assert payload == before
    assert any("metrics.5" in n for n in paper.elements.scale_and_mix.limitations)
    assert paper.quality_review is None
    assert project_workpaper_delivery(paper)["facts"][1]["review_basis"] == "not_reviewed"
    paper.validate_pages(pages)


@pytest.mark.parametrize("unit,currency", [("美元", "USD"), ("港元", "HKD")])
def test_foreign_currency_suffix_preserves_valid_metrics_and_source(unit, currency):
    pages, packet, payload = material(f"100{unit}", "100", unit=unit, source_unit=unit, currency=currency)
    before = deepcopy(payload)
    old = bind(packet, payload, GROUPED_DECIMAL_METRIC_FORMAT_POLICY)
    paper = bind(packet, payload)
    fact = paper.elements.scale_and_mix.facts[0]
    assert fact == old.elements.scale_and_mix.facts[0]
    assert [m.value for m in fact.metrics] == ["100.00"] * 5 + ["100"]
    assert fact.metrics[5].raw_value == f"100{unit}"
    assert fact.metrics[5].unit == fact.metrics[5].source_unit == unit
    assert fact.metrics[5].currency == currency
    assert fact.metrics[5].uncertainty_reason is None
    assert payload == before and paper.evidence == packet.evidence
    assert paper.generation is None and paper.quality_review is None
    paper.validate_pages(pages)


@pytest.mark.parametrize("value,reason", [
    (None, "保留原文，未作精确标准化"),
    ("100万元", None),
])
def test_nullable_inline_amount_owns_unit_after_an_earlier_table_header(value, reason):
    pages, packet, payload = material("100万元", value, unit="万元", source_unit="万元",
        currency="CNY", uncertainty_reason=reason)
    before = deepcopy(payload)
    paper = bind(packet, payload)
    fact = paper.elements.scale_and_mix.facts[0]
    metric = fact.metrics[5]
    assert [m.value for m in fact.metrics[:5]] == ["100.00"] * 5
    assert metric.raw_value == "100万元" and metric.value is None
    assert metric.unit == metric.source_unit == "万元" and metric.currency == "CNY"
    assert LOCAL_PRESERVATION_REASON in metric.uncertainty_reason
    if reason:
        assert reason in metric.uncertainty_reason
        assert bind(packet, payload, GROUPED_DECIMAL_METRIC_FORMAT_POLICY).elements.scale_and_mix.facts
    assert payload == before and paper.evidence == packet.evidence
    assert paper.generation is None and paper.quality_review is None
    paper.validate_pages(pages)


@pytest.mark.parametrize("value", [None, "100"])
def test_amount_without_inline_unit_still_obeys_source_table_header(value):
    _, packet, payload = material("100", value, unit="万元", source_unit="万元",
        currency="CNY", uncertainty_reason="保留原文，未作精确标准化" if value is None else None)
    paper = bind(packet, payload)
    assert not paper.elements.scale_and_mix.facts
    assert any("source monetary unit conflict" in note for note in paper.standardization_notes)
    assert paper.elements.business_structure.facts and paper.evidence == packet.evidence


@pytest.mark.parametrize("changes", [
    {"value": "13.5%"}, {"value": "-12.5%"},
    {"unit": "万元", "source_unit": "元", "raw_value": "100", "value": None, "uncertainty_reason": "模型未标准化"},
    {"unit": "亿元", "source_unit": "万元", "raw_value": "100", "value": "100"},
    {"unit": "人民币元", "source_unit": "人民币元", "currency": "USD", "raw_value": "100", "value": None},
    {"value": True}, {"value": "wrong_number"},
    {"raw_value": "-", "value": "0"}, {"raw_value": "不适用", "value": "0"},
    {"raw_value": "扭亏", "value": "0"},
    {"raw_value": "12,34.00", "value": "1234", "unit": "元", "source_unit": "元"},
    {"raw_value": "100万元", "value": None, "unit": "元", "source_unit": "元", "uncertainty_reason": "模型未标准化"},
    {"raw_value": "12.5%", "value": "12.5%", "unit": "百分点", "source_unit": "%"},
    {"qualifier": "approximate"},
    {"raw_value": "人民币100元", "value": None, "unit": "元", "source_unit": "元", "currency": "USD"},
])
def test_explicit_conflicts_and_unrecognized_formats_are_not_laundered(changes):
    _, packet, payload = material()
    payload["elements"]["scale_and_mix"]["facts"][0]["metrics"][5].update(changes)
    paper = bind(packet, payload)
    assert not paper.elements.scale_and_mix.facts
    assert paper.elements.business_structure.facts


@pytest.mark.parametrize("case", ["unknown_reference", "missing_raw", "wrong_narrative", "source_unit"])
def test_nullable_salvage_retains_binding_and_source_checks(case):
    _, packet, payload = material("超过90%", "90", qualifier="greater_than")
    fact = payload["elements"]["scale_and_mix"]["facts"][0]
    if case == "unknown_reference":
        fact["evidence_ids"] = ["unknown"]
        with pytest.raises(ValueError, match="outside"):
            bind(packet, payload)
        return
    if case == "missing_raw":
        fact["metrics"][5]["raw_value"] = "超过99%"
        fact["metrics"][5]["value"] = "99"
    elif case == "wrong_narrative":
        fact["text"] = "本期收入999999元。"
    else:
        fact["metrics"][5].update(raw_value="100.00", value=None, unit="万元", source_unit="万元")
    paper = bind(packet, payload)
    assert not paper.elements.scale_and_mix.facts


def test_v4_inherits_grouping_but_old_policy_is_unchanged():
    _, _, payload = material("1,234.50元", "1,234.50", unit="元", source_unit="元")
    fact = payload["elements"]["scale_and_mix"]["facts"][0]
    old, notes = normalize_directional_metric_format(fact, policy=GROUPED_DECIMAL_METRIC_FORMAT_POLICY)
    new, new_notes = normalize_directional_metric_format(fact, policy=POLICY)
    assert new == old and new_notes == notes and new["metrics"][5]["value"] == "1234.50"
    _, _, p = material()
    assert not WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(
        p, metric_format_policy=GROUPED_DECIMAL_METRIC_FORMAT_POLICY)).elements.scale_and_mix.facts
    # The existing typed rate/point contract remains authoritative for valid
    # numeric proposals; v4 must not add a new rule to unrelated valid metrics.
    metric = {**fact["metrics"][0], "raw_value": "12.5", "value": "12.5", "unit": "百分点", "source_unit": "%"}
    WorkpaperFact.model_validate({**fact, "metrics": [metric]}, context=workpaper_validation_context(metric_format_policy=POLICY))


def test_saved_gj_movie_exact_wire_replay_restores_three_source_bound_facts():
    from research.document_processing.annual_report_pdf_artifacts import BusinessProfilePdfArtifactExtractor
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper_review import prepare_review_recovery

    wire = json.loads((GJ / "execution/600977.SH/run/wires/002.json").read_text())
    raw = json.loads(wire["response"]["choices"][0]["message"]["content"])
    api = json.loads((GJ / "execution/600977.SH/run/first-api.json").read_text())
    record = json.loads((GJ / "raw6/company_profile_common_core.v1" / (api["base_work_id"] + ".json")).read_text())
    checkpoint = json.loads((GJ / "raw6/company_profile_common_core.v1/checkpoints" / (api["base_work_id"] + ".json")).read_text())
    packet = SectionPacket.model_validate(checkpoint["workpaper_packet"])
    old = bind(packet, raw, GROUPED_DECIMAL_METRIC_FORMAT_POLICY)
    new = bind(packet, raw)
    facts = {f.fact_id: f for e in workpaper_elements(new).values() for f in e.facts}
    old_ids = {f.fact_id for e in workpaper_elements(old).values() for f in e.facts}
    targets = {"OI-F3": 3, "CC-F2": 1, "CC-F4": 0}
    assert set(targets) <= facts.keys() - old_ids
    for fid, index in targets.items():
        assert facts[fid].metrics[index].value is None
        assert LOCAL_PRESERVATION_REASON in facts[fid].metrics[index].uncertainty_reason
    assert [m.value for m in facts["OI-F3"].metrics[:3]] == ["121", "914", "7.69"]
    assert "CC-F3" not in facts  # Its incomplete source citation is not a format problem.
    assert new.quality_review is None and record["workpaper"]["generation"]["prompt_version"]
    pdf = Path(checkpoint["source_pdf_path"])
    assert hashlib.sha256(pdf.read_bytes()).hexdigest() == packet.report.document_version
    native = BusinessProfilePdfArtifactExtractor().extract_file(pdf)
    pages = tuple({"page": p.page_number, "text": p.text,
        "readable": p.native_text_status == "extracted" and bool(p.text.strip())} for p in native.pages)
    receipts = {r["purpose"]: r for r in record["workpaper_receipts"]}
    class Replay:
        offline_only = True
        def __init__(self):
            self.workpaper_receipts = []
        def workpaper_request(self, **kwargs):
            receipt = deepcopy(receipts[kwargs["purpose"]])
            assert kwargs["request_id"] == receipt["request_id"]
            if kwargs["purpose"] == "extract_profile_workpaper":
                assert kwargs["payload"]["source_text"] == packet.model_text()
            self.workpaper_receipts.append(receipt)
            return deepcopy(receipt["response_payload"])
    identity = {**record["execution"]["input_identity"]["processing_identity"],
        "execution_mode": "offline_fake", METRIC_FORMAT_FLAG: POLICY}
    result = run_workpaper(report=packet.report, pages=pages, processing_identity=identity,
        provider=Replay(), work_id=record["work_id"], source_pdf_path=str(pdf))
    assert result.packet == packet
    assert result.workpaper.generation.local_metric_format_policy == POLICY
    assert CompanyProfileWorkpaper.model_validate_json(result.workpaper.model_dump_json()) == result.workpaper
    assert set(targets) <= {f.fact_id for e in workpaper_elements(result.workpaper).values() for f in e.facts}
    restored_record = deepcopy(record)
    restored_record["workpaper"] = result.workpaper.model_dump(mode="json")
    restored_record["workpaper_receipts"] = result.receipts
    restored_record["execution"]["input_identity"]["processing_identity"] = identity
    reloaded = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(restored_record))
    seed, resume, kept = prepare_review_recovery(reloaded)
    assert seed == result.workpaper and resume is None and len(kept) == 2


@pytest.mark.parametrize("accept_final", [True, False])
def test_old_author_new_v4_repair_own_final_persist_and_fresh(tmp_path, accept_final):
    from research.company_profile.workpaper import WorkpaperGenerationMetadata, WorkpaperModelCall
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileStageRuntime
    from research.company_profile.workpaper_review import workpaper_hash, current_review_binding, CURRENT_DRAFT_REVIEW_POLICY

    pages, packet, payload = material("2,000余场", "2000", unit="场", source_unit="场", qualifier="greater_than")
    # The legacy seed has not authored this new candidate.
    seed_payload = _draft(packet).model_dump(mode="json")
    seed = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(seed_payload), report=packet.report,
        reading_scope=packet.reading_scope, evidence=packet.evidence, origin="controlled_fixture")
    call = dict(request_id="old", request_hash="old-hash", response_hash="old-response", logical_profile="old",
        selected_profile="old", source_label="fixture", model="old-model", contract_status="accepted", finish_reason="stop")
    generation = WorkpaperGenerationMetadata(prompt_version="company_profile_workpaper.2026-11-29.v22",
        preprocessing_version="old", selection=WorkpaperModelCall(**call, purpose="select_profile_sections", scope_kind="report_heading_index"),
        extraction=WorkpaperModelCall(**call, purpose="extract_profile_workpaper",
            scope_kind="selected_source_sections",
            section_ids=tuple(s.section_id for s in packet.reading_scope.sections),
            physical_pages=tuple(sorted({s.page for e in packet.evidence for s in e.source_spans}))))
    seed = seed.model_copy(update={"generation": generation})
    old_dump = seed.model_dump(mode="json")
    candidate = payload["elements"]["scale_and_mix"]["facts"][0]
    issue = dict(finding_id="correct", element="scale_and_mix", severity="material", issue_type="wrong_column",
        action="correct", affected_fact_id="revenue", evidence_ids=candidate["evidence_ids"], explanation="补充正确源指标。")
    replies = [dict(reviewed_fact_ids=["main", "revenue"], findings=[issue]), dict(repaired_facts=[candidate]),
        dict(checked_fact_ids=["revenue"], checks=[dict(fact_id="revenue", accepted=accept_final,
            evidence_ids=candidate["evidence_ids"], explanation="原文支持此候选。")])]
    identity = {**workpaper_processing_identity(real=False, review=True), METRIC_FORMAT_FLAG: POLICY,
        "review_existing_draft_hash": workpaper_hash(seed), "source_recheck_policy": CURRENT_DRAFT_REVIEW_POLICY,
        "current_review_binding": current_review_binding(seed)}
    provider = Provider(replies)
    runtime = CompanyProfileStageRuntime(writer=CompanyProfileResearchWriter(tmp_path / "output"), provider=provider)
    item = dict(work_id="v4-review-old-seed", report=packet.report, pages=pages,
        review_seed=old_dump, processing_identity=identity)
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    reader = CompanyProfileReadService(tmp_path / "output")
    query = reader.query(("600000.SH",))
    export = reader.export(("600000.SH",), tmp_path / "export")
    fresh = CompanyProfileReadService(tmp_path / "output").query(("600000.SH",))
    assert query["profiles"] == export["profiles"] == fresh["profiles"]
    paper = CompanyProfileWorkpaper.model_validate(query["profiles"][0]["workpaper"])
    assert paper.generation.model_dump(mode="json") == old_dump["generation"]
    assert paper.quality_review.local_metric_format_policy == POLICY
    assert paper.quality_review.status == ("completed" if accept_final else "completed_with_open_findings")
    finding = paper.quality_review.findings[0]
    assert finding.resolution == ("corrected_pending_trust" if accept_final else "repair_rejected")
    assert finding.revised_fact.metrics[5].qualifier == "greater_than"
    assert finding.revised_fact.metrics[5].value is None
    if accept_final:
        assert paper.elements.scale_and_mix.facts[0].metrics[5].value is None
    else:
        assert not paper.elements.scale_and_mix.facts
    assert len(provider.calls) == 3 and provider.calls[-1]["purpose"] == "verify_profile_workpaper_repair"
    assert "2,000余场" in render_workpaper(paper)
    assert seed.model_dump(mode="json") == old_dump


def test_old_raw_null_qualifier_is_not_reinterpreted_by_new_review_metadata():
    from research.company_profile.workpaper import WorkpaperQualityReview
    _, packet, payload = material("2,000余场", None, unit="场", source_unit="场", qualifier="exact",
        uncertainty_reason="旧作者未标准化")
    old = bind(packet, payload, GROUPED_DECIMAL_METRIC_FORMAT_POLICY)
    old_metric = old.elements.scale_and_mix.facts[0].metrics[5]
    updated = old.model_copy(update={"quality_review": WorkpaperQualityReview(status="completed",
        original_draft_hash="old", local_metric_format_policy=POLICY)})
    fresh = CompanyProfileWorkpaper.model_validate_json(updated.model_dump_json())
    assert fresh.elements.scale_and_mix.facts[0].metrics[5] == old_metric
    assert old_metric.qualifier == "exact"
