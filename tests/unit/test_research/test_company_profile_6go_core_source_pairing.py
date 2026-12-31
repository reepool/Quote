"""6.GO source-choice wiring and guards; no real-model quality measurement."""
from copy import deepcopy
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile import workpaper_llm as llm
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper_sections import (
    SectionSelection, build_section_packet, index_sections,
)
from tests.unit.test_research import test_company_profile_6gl_earning_consideration as gl
from tests.unit.test_research import test_company_profile_6gm_source_review as gm
from tests.unit.test_research import test_company_profile_stage_bound_contract as gh
from tests.unit.test_research.test_company_profile_workpaper import _draft, _report
from tests.unit.test_research.test_company_profile_workpaper_review import Provider

ROOT = Path(__file__).resolve().parents[3]
GM = ROOT / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/b-run-evidence"
V9 = llm.CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION
BASE_IDENTITY = gh.identity


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GO B1 forbids network/model calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


def identity():
    value = BASE_IDENTITY()
    value["section_guide_version"] = V9
    return value


def test_gm_saved_request_confirms_unread_conditional_and_available_income_sources():
    path = GM / "checkpoint/executions/profile-http-9ec602e005480264e7667c0570ff0bbe/receipts/003.json"
    original = path.read_bytes()
    wire = json.loads(original)
    request = json.loads(wire["request"]["messages"][-1]["content"])
    selected = json.loads(wire["response"]["choices"][0]["message"]["content"])
    assert request["section_guide_version"] == llm.EVIDENCE_REVIEW_SECTION_GUIDE_VERSION
    assert request["section_columns"] == ["section_id", "parent_id", "title", "characters"]
    assert "source_text" not in request
    assert all(len(row) == 4 for row in request["sections"])
    instructions = "\n".join(m["content"] for m in wire["request"]["messages"] if m["role"] == "system")
    assert "When these\nonly list modes or performance" in instructions
    assert "业务章节若只列" in request["reading_questions"][0]["sources"]
    rows = {row[0]: row for row in request["sections"]}
    assert rows["section-0903"][2:] == ["40、 利息净收入", 856]
    assert rows["section-0904"][2:] == ["41、 手续费及佣金净收入", 1814]
    assert {"section-0903", "section-0904"}.isdisjoint(selected["selected_section_ids"])
    # Check the original actual extraction input, not a reconstructed prompt.
    extraction = json.loads((path.parent / "004.json").read_text())
    source_text = json.loads(extraction["request"]["messages"][-1]["content"])["source_text"]
    assert "物理页 250\n" not in source_text and "物理页 251\n" not in source_text
    source = next(s for s in json.loads((GM / "b-sources.json").read_text())
                  if s["instrument_id"] == "000750.SZ")
    cache_bytes = Path(source["cache_path"]).read_bytes()
    assert hashlib.sha256(cache_bytes).hexdigest() == source["cache_sha256"]
    pages = json.loads(gzip.decompress(cache_bytes))["pages"]
    interest = next(p["text"] for p in pages if p.get("page", p.get("page_number")) == 250)
    assert "融资融券利息收入" in interest and "596,104,589.09" in interest
    assert path.read_bytes() == original


@pytest.mark.parametrize("guide,expected", [
    (llm.SECTION_GUIDE_VERSION, [
        "dbafa76647cbdec79396b63ff6517d5606ae3b79a70cfdc0508306137c74d017",
        "0708e912e25877b5722c4e0db5dfb3a06f08c3557fee66e7774cad3e957c9496",
        "526bca328d4b385b7e5810c6967c75f5bd2df71883cf883cf3f36f96d7b8bfa7",
        "d40bde23fc015d66cdce83ee3806c251ab1d6cb14eeab5852f70c429b7982052",
        "028151efb081dd6065c63700fb35b59d5f6aea4698c0f652e2eda04183255ba3",
    ]),
    (llm.EVIDENCE_REVIEW_SECTION_GUIDE_VERSION, [
        "1e7bfaf8fc27b64e6b6712390c47f362be0fd744ca77e618f0a8478a0c5ada73",
        "666e1d3b58f20ff637819a287367a8748a11e089e0f4fb3741b49df58b783799",
        "7fa33acde09febafcee7ed7889b38a1d6676401605808e3dc49e688a51bf977b",
        "de20e7fbb049d68bcb1ff9f2062aea466aca1c4bb88b9e6a4b8c45825f461d3e",
        "b9ef92f73ea174bae2ca015ffc808db5865eca8e837d22ca6c7ec9021c14f4db",
    ]),
])
def test_old_complete_provider_wires_remain_byte_identical(guide, expected):
    _, result, calls = gl.exercise(guide, gateway_json_object=False)
    assert result.quality_review.status == "completed"
    # From pre-edit source/payloads, including all five schemas and source packets.
    assert [hashlib.sha256(json.dumps(c["payload"], ensure_ascii=False, sort_keys=True).encode()).hexdigest()
            for c in calls] == expected


def test_v9_only_replaces_first_selection_guidance_and_inherits_v8_semantic_wires():
    extracted, result, calls = gl.exercise(V9)
    _, _, old_calls = gl.exercise(llm.EVIDENCE_REVIEW_SECTION_GUIDE_VERSION)
    assert V9 == "company_profile_section_guide.2026-12-03.core-source-pairing.v9"
    assert extracted.workpaper.generation.section_guide_version == V9
    assert result.quality_review.status == "completed" and len(calls) == 5
    assert result.elements.revenue_model.facts[0].fact_id == "review-add:missing-role"
    assert [c["payload"] for c in calls[1:]] == [c["payload"] for c in old_calls[1:]]
    first = deepcopy(calls[0]["payload"])
    message = first["messages"][0]
    assert message["content"].count(llm.CORE_SOURCE_PAIRING_SELECTION_INSTRUCTIONS) == 1
    assert "When these\nonly list modes or performance" not in message["content"]
    assert "headings and sizes, not section bodies" in message["content"]
    assert llm.EARNING_CONSIDERATION_INSTRUCTIONS not in message["content"]
    message["content"] = message["content"].replace(
        llm.CORE_SOURCE_PAIRING_SELECTION_INSTRUCTIONS, llm.EVIDENCE_SELECTION_INSTRUCTIONS)
    body = json.loads(first["messages"][-1]["content"])
    old_body = json.loads(old_calls[0]["payload"]["messages"][-1]["content"])
    assert body["reading_questions"] == list(llm.CORE_SOURCE_PAIRING_SECTION_GUIDE)
    body.update(section_guide_version=old_body["section_guide_version"],
                reading_questions=old_body["reading_questions"])
    assert body == old_body  # no new source/answer fields or schema
    first["messages"][-1]["content"] = old_calls[0]["payload"]["messages"][-1]["content"]
    assert first == old_calls[0]["payload"]
    assert llm.workpaper_processing_identity()["section_guide_version"] == llm.SECTION_GUIDE_VERSION


@pytest.mark.parametrize("pair_income", [False, True])
def test_v9_consumes_model_selected_pair_or_honest_gap_without_forcing_notes(pair_income):
    pages = (
        {"page": 1, "text": "释义\n本公司指上市公司。\n"},
        {"page": 2, "text": "第一节 业务情况\n一、主要业务\n公司提供存贷款和结算服务。\n二、其他事项\n其他。\n"},
        {"page": 3, "text": "第九节 财务报告\n一、收入方法\n(一) 服务收入\n结算服务按合同收取服务费。\n(二) 其他政策\n其他。\n"},
    )
    index = index_sections(pages, nested_parenthetical_items=True, include_report_definitions=True)
    business = next(s for s in index if s.section_path[-1] == "一、主要业务")
    income = next(s for s in index if s.section_path[-1] == "(一) 服务收入")
    selection = SectionSelection(selected_section_ids=(business.section_id, income.section_id)
        if pair_income else (business.section_id,), rationale="模型选择本报告互补子节。",
        deferred=() if pair_income else ("本次未读收入方法，赚钱方式仍待核。",), stop_reason="本次范围到此。")
    packet = build_section_packet(_report(), pages, index, selection)
    raw = _draft(packet).model_dump(mode="json")
    raw["elements"]["scale_and_mix"].update(status="unclear", facts=[], limitations=["本次未获取数字。"])
    if pair_income:
        evidence = next(e for e in packet.evidence
                        if any("结算服务按合同收取服务费。" in span.quote for span in e.source_spans))
        raw["elements"]["revenue_model"].update(status="observed", limitations=[], facts=[dict(
            fact_id="income-role", text="结算服务按合同收取服务费。", period="2025",
            subject_scope="consolidated_group", evidence_ids=[evidence.evidence_id], metrics=[])])
    provider = Provider([selection.model_dump(mode="json"), raw])
    result = llm.run_workpaper(report=_report(), pages=pages, processing_identity=identity(),
        provider=provider, work_id="6go-autonomous-source-pair")
    assert len(provider.calls) == 2
    assert any(row[2] == "释义" for row in provider.calls[0]["payload"]["sections"])
    assert [s.section_id for s in result.packet.reading_scope.sections] == list(selection.selected_section_ids)
    assert result.workpaper.elements.business_structure.facts
    assert bool(result.workpaper.elements.revenue_model.facts) is pair_income
    assert ("结算服务按合同收取服务费。" in provider.calls[1]["payload"]["source_text"]) is pair_income
    assert result.workpaper.company_features is None and result.workpaper.supply_chain is None


def test_v9_definitions_and_saved_seed_reconstruction_share_the_same_index(monkeypatch):
    monkeypatch.setattr(gm, "V8", V9)
    gm.test_v8_actual_definition_heading_is_selectable_and_seed_remaps_its_own_index()


def test_v9_exposes_compact_income_child_below_oversized_parent():
    pages = [dict(page=1, text="第十节 财务报告\n" + "财务原文" * 45000 +
        "\n一、会计政策\n(一) 收入\n1、收入确认原则\n(1) 具体收入确认\n按合同电费逐月确认收入。\n2、其他政策\n其他。")]
    provider = Provider([ValueError("controlled stop after navigation")])
    with pytest.raises(ValueError, match="controlled stop"):
        llm.run_workpaper(report=_report(), pages=pages, processing_identity=identity(),
            provider=provider, work_id="6go-compact-child")
    request, = provider.calls
    rows = request["payload"]["sections"]
    assert any(r[2] == "第十节 财务报告" and r[3] > 160000 for r in rows)
    child, = [r for r in rows if r[2] == "(1) 具体收入确认"]
    assert child[1] is not None and 0 < child[3] < 160000
    assert request["payload"]["section_guide_version"] == V9


def test_v9_author_limitations_are_checked_and_only_exact_note_is_suspended(monkeypatch):
    monkeypatch.setattr(gm, "V8", V9)
    gm.test_v8_scope_findings_suspend_only_exact_author_note_in_same_review()


@pytest.mark.parametrize("fault", ["new_fact", "partial_note", "unknown_source", "existing_fact"])
def test_v9_author_note_findings_cannot_escape_scope(monkeypatch, fault):
    monkeypatch.setattr(gm, "V8", V9)
    gm.test_v8_gap_target_cannot_escape_scope(fault)


@pytest.mark.parametrize("prior", ["current_draft", "independent", "model"])
def test_v9_never_treats_prior_review_notes_as_author_answers(monkeypatch, prior):
    monkeypatch.setattr(gm, "V8", V9)
    gm.test_v8_never_sends_prior_review_notes_as_author_answers(prior)


@pytest.mark.parametrize("final", [True, "unbound_final", "extra_known", "missing_own"])
def test_v9_clause_binding_repair_still_requires_its_own_final(tmp_path, monkeypatch, final):
    monkeypatch.setattr(gm, "V8", V9)
    gm.test_saved_movie_review_and_citation_repair_own_final(tmp_path, final)


@pytest.mark.parametrize("fault", ["unknown", "duplicate", "no_final", "bad_final", "extra_lane"])
def test_v9_target_and_own_final_guards(monkeypatch, fault):
    monkeypatch.setattr(gh, "identity", identity)
    gh.test_new_repair_target_and_own_final_guards_stay_strict(fault)


@pytest.mark.parametrize("fault", ["number", "evidence"])
def test_v9_keeps_source_value_and_reference_guards(fault):
    extracted, result, calls = gl.exercise(V9, fault)
    assert not result.elements.revenue_model.facts
    assert result.elements.business_structure.facts == extracted.workpaper.elements.business_structure.facts
    assert result.quality_review.findings[0].resolution == "repair_rejected" and len(calls) == 4


def test_v9_nonempty_first_read_saved_plan_fresh_review_query_export(tmp_path, monkeypatch):
    monkeypatch.setattr(gh, "identity", identity)
    gh.test_original_taskservice_saved_plan_new_instance_on_v24(tmp_path, monkeypatch)
    records = [json.loads(p.read_text()) for p in (tmp_path / "output/company_profile_common_core.v1").glob("bp-work-*.json")]
    assert len(records) == 2
    assert all(r["workpaper"]["generation"]["section_guide_version"] == V9 for r in records)
    reviewed, = [r["workpaper"] for r in records if r["workpaper"]["quality_review"]]
    assert reviewed["elements"]["business_structure"]["facts"]
    assert reviewed["elements"]["revenue_model"]["facts"][0]["fact_id"] == "review-add:missing-role"
    assert len(reviewed["quality_review"]["calls"]) == 3
    fresh = CompanyProfileReadService(tmp_path / "output")
    assert fresh.query(("600000.SH",))["profiles"]
