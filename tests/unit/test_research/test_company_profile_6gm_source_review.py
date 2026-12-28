"""6.GM saved GL causes and offline consumption; no model-quality claim."""
from copy import deepcopy
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile import workpaper_llm as llm
from research.company_profile.workpaper import (
    CompanyProfileWorkpaper, WorkpaperDraftResponse, bind_workpaper_draft,
    normalize_workpaper_draft, workpaper_elements, workpaper_validation_context,
)
from research.company_profile.workpaper_metric_format import LOCAL_METRIC_PRESERVATION_POLICY, METRIC_FORMAT_FLAG
from research.company_profile.workpaper_review import (
    CURRENT_DRAFT_REVIEW_POLICY, current_review_draft, review_workpaper, seed_material,
)
from research.company_profile.workpaper_sections import SectionPacket, index_sections
from tests.unit.test_research import test_company_profile_stage_bound_contract as gh
from tests.unit.test_research import test_company_profile_6gl_earning_consideration as gl
from tests.unit.test_research.test_company_profile_workpaper_review import Provider

ROOT = Path(__file__).resolve().parents[3]
GL = ROOT / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201"
V8 = llm.EVIDENCE_REVIEW_SECTION_GUIDE_VERSION
BASE_IDENTITY = gh.identity


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GM B2 forbids network/model calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


def identity():
    value = BASE_IDENTITY()
    value.update(section_guide_version=V8)
    value[METRIC_FORMAT_FLAG] = LOCAL_METRIC_PRESERVATION_POLICY
    return value


def wire(pool, code, number):
    data = json.loads((GL / pool / "b-execution" / code / "run/wires" / f"{number:03d}.json").read_text())
    request = json.loads(data["request"]["messages"][-1]["content"])
    return request, json.loads(data["response"]["choices"][0]["message"]["content"])


def author_seed(pool, code):
    records = GL / pool / "b-output/company_profile_common_core.v1"
    for path in sorted(records.glob("bp-work-*.json")):
        record = json.loads(path.read_text())
        if record["report"]["instrument_id"] != code or record["workpaper"]["quality_review"] is not None:
            continue
        stored = CompanyProfileWorkpaper.model_validate(record["workpaper"])
        raw = next(r["response_payload"] for r in record["workpaper_receipts"]
                   if r["purpose"] == "extract_profile_workpaper")
        before = deepcopy(raw)
        current = identity()
        normalized = normalize_workpaper_draft(raw, metric_format_policy=current[METRIC_FORMAT_FLAG],
            business_role_policy=current["workpaper_business_role_review_policy"],
            prompt_version=current["prompt_version"])
        paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalized,
            context=workpaper_validation_context(current["prompt_version"], current[METRIC_FORMAT_FLAG])),
            report=stored.report, reading_scope=stored.reading_scope, evidence=stored.evidence,
            origin=stored.origin, generation=stored.generation)
        assert raw == before
        return paper, SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    raise AssertionError(f"Missing original author seed: {code}")


def all_facts(paper):
    return {f.fact_id: f for e in workpaper_elements(paper).values() for f in e.facts}


def test_saved_payloads_confirm_selection_binding_and_hidden_gap_causes():
    h, hr = wire("b-r1-run-evidence", "601688.SH", 3)
    hn, _ = wire("b-r1-run-evidence", "601688.SH", 1)
    assert not any(row[2] == "释义" for row in hn["sections"])
    assert "物理页 6\n" not in h["source_text"] and "3,906" in h["source_text"]
    assert not any(f["affected_fact_id"] == "F11" for f in hr["findings"])
    m, _ = wire("b-r1-run-evidence", "600977.SH", 1)
    mf = next(f for e in m["draft"]["elements"].values() for f in e["facts"] if f["fact_id"] == "RM-N2")
    assert mf["evidence_ids"] == ["source-0014"]
    assert "制作完成并交付" in mf["text"]
    assert "[[source-0015]]" in m["source_text"] and "物理页 139" in m["source_text"]
    g, _ = wire("b-r1-run-evidence", "000750.SZ", 4)
    assert all(f"物理页 {p}\n" not in g["source_text"] for p in (250, 251))
    for pool, code, marker in [("b-run-evidence", "000058.SZ", "成本"),
                               ("b-r1-run-evidence", "600820.SH", "PPP项目回报机制")]:
        old, _ = wire(pool, code, 3)
        paper, _ = author_seed(pool, code)
        notes = [*paper.limitations, *(n for e in workpaper_elements(paper).values() for n in e.limitations)]
        assert any(marker in n for n in notes)
        assert old["draft"]["limitations"] == []
        assert all(e["limitations"] == [] for e in old["draft"]["elements"].values())


def test_v8_actual_definition_heading_is_selectable_and_seed_remaps_its_own_index():
    source = json.loads((GL / "b-r1-run-evidence/b-sources.json").read_text())[0]
    cache = json.loads(gzip.decompress(Path(source["cache_path"]).read_bytes()))
    pages = cache["pages"]
    old = index_sections(pages, nested_parenthetical_items=True)
    new = index_sections(pages, nested_parenthetical_items=True, include_report_definitions=True)
    glossary, = [s for s in new if s.start_page == 6 and s.section_path[-1] == "释义"]
    assert 0 < glossary.characters < 160000
    assert not any(s.section_path[-1] == "释义" for s in old)
    paper, _ = author_seed("b-r1-run-evidence", "601688.SH")
    calls = []
    class Selection:
        offline_only = True
        def workpaper_request(self, **kwargs):
            calls.append(kwargs)
            if kwargs["purpose"] == "select_profile_sections":
                assert any(row[0] == glossary.section_id and row[2] == "释义" for row in kwargs["payload"]["sections"])
                return dict(selected_section_ids=[glossary.section_id], rationale="仅验证释义供源。", stop_reason="离线验证。")
            # A small sourced control; no issuer/group conclusion is inferred by code.
            assert "本集团" in kwargs["payload"]["source_text"]
            raw = gh.v3_material()[2][1]
            for element in raw["elements"].values():
                element.update(status="unclear", facts=[], narrative_facts=[], limitations=["本离线对照未读取业务正文。"])
            return raw
    current = identity()
    current["preprocessing_version"] = llm.NESTED_NUMBERING_PREPROCESSING_VERSION
    result = llm.run_workpaper(report=paper.report, pages=pages, source_pdf_path=source["pdf"],
        processing_identity=current, provider=Selection(), work_id="6gm-definition-packet")
    rebound, packet, _ = seed_material(result.workpaper, report=paper.report,
        source_pdf_path=source["pdf"], real=False, native_pages=pages)
    assert rebound.evidence == result.workpaper.evidence
    assert "本公司及下属控股公司" in packet.model_text()
    assert result.workpaper.generation.section_guide_version == V8 and len(calls) == 2


@pytest.mark.parametrize("new_finding", [False, True, "unbound_final", "extra_known", "missing_own"])
def test_saved_movie_review_and_citation_repair_own_final(tmp_path, new_finding):
    paper, packet = author_seed("b-run-evidence", "600977.SH")
    _, initial = wire("b-r1-run-evidence", "600977.SH", 1)
    _, repair = wire("b-r1-run-evidence", "600977.SH", 2)
    _, final = wire("b-r1-run-evidence", "600977.SH", 3)
    original = all_facts(paper)["RM-N2"]
    candidate = original.model_dump(mode="json")
    candidate["evidence_ids"].append("source-0015")
    if new_finding:
        initial["findings"].append(dict(finding_id="6gm-continuation", element="revenue_model",
            severity="material", issue_type="unsupported_claim", action="correct", affected_fact_id="RM-N2",
            evidence_ids=["source-0014", "source-0015"], explanation="完整制作交付子句只在同包续文；须补绑定引文。"))
        repair["repaired_facts"].append(candidate)
        final["checked_fact_ids"].append("RM-N2")
        final["checks"].append(dict(fact_id="RM-N2", accepted=True,
            evidence_ids=list(candidate["evidence_ids"]), explanation="该候选自身已绑定原文及续文。"))
        if new_finding == "unbound_final":
            final["checks"][-1]["evidence_ids"] = ["source-0001"]
        elif new_finding == "extra_known":
            final["checks"][-1]["evidence_ids"].append("source-0001")
        elif new_finding == "missing_own":
            final["checks"][-1]["evidence_ids"] = ["source-0014", "source-0001"]
    replies = [initial, repair, final]
    before = deepcopy(replies)
    provider = Provider(replies)
    result, _ = review_workpaper(paper, packet=packet, provider=provider,
        work_id="6gm-saved-movie", identity=identity())
    assert len(provider.calls) == 3 and replies == before
    if new_finding in ("unbound_final", "missing_own"):
        assert result.quality_review.status == "completed_with_open_findings"
        assert result.quality_review.error is None
        assert "RM-N2" not in all_facts(result)
        findings = {f.finding_id: f for f in result.quality_review.findings}
        assert findings["6gm-continuation"].resolution == "verification_failed"
        assert findings["rev-MC-N1-citation"].resolution == "corrected_pending_trust"
        assert all_facts(result)["MC-N1"].model_dump(mode="json") == repair["repaired_facts"][0]
        assert any("RM-N2未覆盖候选自身全部引文" in n for n in result.standardization_notes)
        return
    assert result.quality_review.status == "completed_with_open_findings"
    actual = all_facts(result)["RM-N2"]
    assert actual.model_dump(mode="json") == (candidate if new_finding else original.model_dump(mode="json"))
    assert actual.text == original.text and paper.generation == result.generation
    # Persist/reload the actual normalized/reviewed object, not rebuilt model replies.
    path = tmp_path / "reviewed.json"
    path.write_text(result.model_dump_json(), encoding="utf-8")
    assert CompanyProfileWorkpaper.model_validate_json(path.read_text()) == result


def test_v8_scope_findings_suspend_only_exact_author_note_in_same_review():
    paper, packet = author_seed("b-r1-run-evidence", "600820.SH")
    note = next(n for n in paper.elements.revenue_model.limitations if "PPP项目回报机制" in n)
    issue = dict(finding_id="6gm-gap", element="limitations", affected_fact_id=None,
        severity="material", issue_type="contradicts_source", action="human_review",
        evidence_ids=["source-0015"], explanation=f"原说明：{note}；同包已给出回报机制，具体合同参数仍未核。")
    provider = Provider([dict(reviewed_fact_ids=list(all_facts(paper)), findings=[issue])])
    result, _ = review_workpaper(paper, packet=packet, provider=provider,
        work_id="6gm-author-gap", identity=identity())
    sent = provider.calls[0]["payload"]["draft"]
    assert note in sent["elements"]["revenue_model"]["limitations"]
    assert sent["limitations"] == list(paper.limitations)
    assert all_facts(result) == all_facts(paper) and len(provider.calls) == 1
    assert note not in result.elements.revenue_model.limitations
    assert result.elements.scale_and_mix.limitations == paper.elements.scale_and_mix.limitations
    assert result.limitations == paper.limitations
    assert not result.quality_review.findings[0].revised_fact
    assert result.quality_review.status == "completed_with_open_findings"


@pytest.mark.parametrize("fault", ["new_fact", "partial_note", "unknown_source", "existing_fact"])
def test_v8_gap_target_cannot_escape_scope(fault):
    paper, packet = author_seed("b-r1-run-evidence", "600820.SH")
    note = paper.elements.revenue_model.limitations[0]
    issue = dict(finding_id="bad-gap", element="limitations", affected_fact_id=None,
        severity="material", issue_type="contradicts_source", action="human_review",
        evidence_ids=["source-0015"], explanation=note)
    if fault == "new_fact": issue["action"] = "possible_omission"
    elif fault == "partial_note": issue["explanation"] = "PPP"
    elif fault == "unknown_source": issue["evidence_ids"] = ["unknown"]
    else: issue["affected_fact_id"] = next(iter(all_facts(paper)))
    provider = Provider([dict(reviewed_fact_ids=list(all_facts(paper)), findings=[issue])])
    result, _ = review_workpaper(paper, packet=packet, provider=provider, work_id="6gm-scope-guard", identity=identity())
    assert result.quality_review.status == "incomplete" and len(provider.calls) == 1
    assert result.elements.revenue_model.limitations == paper.elements.revenue_model.limitations
    assert not any(f.revised_fact for f in result.quality_review.findings)


@pytest.mark.parametrize("prior", ["current_draft", "independent", "model"])
def test_v8_never_sends_prior_review_notes_as_author_answers(prior):
    paper, packet = author_seed("b-run-evidence", "600977.SH")
    current = identity()
    if prior == "current_draft": current["source_recheck_policy"] = CURRENT_DRAFT_REVIEW_POLICY
    else: current["workpaper_review_recovery"] = {"prior_use_review" if prior == "independent" else "prior_quality_review": {"answer": "DO_NOT_SEND"}}
    paper = paper.model_copy(update={"limitations": (*paper.limitations, "DO_NOT_SEND")})
    provider = Provider([dict(reviewed_fact_ids=list(all_facts(paper)), findings=[])])
    review_workpaper(paper, packet=packet, provider=provider, work_id="6gm-no-prior-answers", identity=current)
    sent = provider.calls[0]["payload"]["draft"]
    assert sent["limitations"] == [] and "DO_NOT_SEND" not in json.dumps(provider.calls[0]["payload"])
    assert all(e["limitations"] == [] for e in sent["elements"].values())
    assert current_review_draft(paper)["limitations"] == []


def test_nonempty_ordinary_task_saved_plan_fresh_read_uses_v8(tmp_path, monkeypatch):
    monkeypatch.setattr(gh, "identity", identity)
    gh.test_original_taskservice_saved_plan_new_instance_on_v24(tmp_path, monkeypatch)
    records = [json.loads(p.read_text()) for p in (tmp_path / "output/company_profile_common_core.v1").glob("bp-work-*.json")]
    assert records and all(r["workpaper"]["generation"]["section_guide_version"] == V8 for r in records)
    assert any(r["workpaper"]["quality_review"] and r["workpaper"]["elements"]["revenue_model"]["facts"] for r in records)


def test_v7_complete_provider_wire_fingerprints_are_unchanged():
    _, _, calls = gl.exercise(llm.EARNING_CONSIDERATION_SECTION_GUIDE_VERSION)
    assert [hashlib.sha256(json.dumps(c["payload"], ensure_ascii=False, sort_keys=True).encode()).hexdigest() for c in calls] == [
        "ae9aae0550f709f7e328aad0d128dbf8180ac94f2c8490059d57bdb6a90aa5f4",
        "c7582ca41dd9f960de9c8f33e11060f0da798dbaea09143538cc94274cd44cc8",
        "6b801e3c8e234a7cd55dd1ff5d4ec64bba0fd07e059ffe637e383423f670b811",
        "b5757cf39b9266d3211688e86d1b482ee20cd4e5742e02e4fa0363521d0a6fe8",
        "3a22477daaf8940e776c034da2e0a63bf6b247b6243bcbc2aeb3925e2ddf0a8e",
    ]


def test_v8_replaces_stage_guides_on_all_five_provider_wires():
    from research.company_profile import workpaper_review as review
    extracted, result, calls = gl.exercise(V8)
    assert result.quality_review.status == "completed" and len(calls) == 5
    assert extracted.workpaper.generation.section_guide_version == V8
    expected = [llm.EVIDENCE_SELECTION_INSTRUCTIONS, llm.EVIDENCE_EXTRACTION_INSTRUCTIONS,
                review.EVIDENCE_REVIEW_INSTRUCTIONS, review.EVIDENCE_REPAIR_INSTRUCTIONS,
                review.EVIDENCE_VERIFY_INSTRUCTIONS]
    for call, instruction in zip(calls, expected):
        system = call["payload"]["messages"][0]["content"]
        assert system.count(instruction) == 1
        assert llm.EARNING_CONSIDERATION_INSTRUCTIONS not in system
        assert llm.EARNING_FIRST_INSTRUCTIONS not in system
    initial = json.loads(calls[2]["payload"]["messages"][-1]["content"])
    assert initial["draft"]["elements"]["revenue_model"]["limitations"]


@pytest.mark.parametrize("fault", ["unknown", "duplicate", "no_final", "bad_final", "extra_lane"])
def test_v8_keeps_existing_target_and_own_final_guards(monkeypatch, fault):
    monkeypatch.setattr(gh, "identity", identity)
    gh.test_new_repair_target_and_own_final_guards_stay_strict(fault)


@pytest.mark.parametrize("fault", ["number", "evidence"])
def test_v8_keeps_source_value_and_reference_guards(fault):
    extracted, reviewed, calls = gl.exercise(V8, fault)
    assert not reviewed.elements.revenue_model.facts
    assert reviewed.elements.business_structure.facts == extracted.workpaper.elements.business_structure.facts
    assert reviewed.quality_review.findings[0].resolution == "repair_rejected" and len(calls) == 4
