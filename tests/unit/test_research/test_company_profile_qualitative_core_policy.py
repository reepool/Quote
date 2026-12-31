"""6.GB offline wiring/consumption only; scripted replies are not semantic evidence."""
import asyncio
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.workpaper import (
    BUSINESS_ROLE_REVIEW_FLAG, BUSINESS_ROLE_REVIEW_POLICY,
    BUSINESS_ROLE_QUALITATIVE_CORE_POLICY, WORKPAPER_BUSINESS_ROLE_INSTRUCTIONS,
    WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS, WorkpaperDraftResponse,
    WorkpaperFact, CompanyProfileWorkpaper, _check_fact_source,
    bind_workpaper_draft, workpaper_draft_wire_schema,
)
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_review import review_workpaper, _source_validation_feedback
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from tests.unit.test_research.test_company_profile_business_role_review_policy import (
    material, exercise, sha, OLD_SCHEMA_HASHES,
)
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_workpaper import _report
from tests.unit.test_research.test_company_profile_workpaper_delivery import use_review
from tests.unit.test_research.test_company_profile_workpaper_review import Provider, material as column_material
from tests.unit.test_utils.test_llm_gateway import _response

ROOT = Path(__file__).resolve().parents[3]
CHANGE = ROOT / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
GA = CHANGE / "workpaper-complete-auto-prospective20-20261129"


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GB forbids real model/network calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def identity(policy=BUSINESS_ROLE_QUALITATIVE_CORE_POLICY):
    value = workpaper_processing_identity(real=False, review=True, subject_scope_limits=True,
        business_role_review_policy=policy)
    value.update(quality_review_profile="review", repair_profile="test")
    return value


def wire_exercise():
    """Original gateway/transport, with one actually source-rejected extraction fact."""
    pages, packet, replies = material()
    bad = deepcopy(replies[1]["elements"]["scale_and_mix"]["facts"][0])
    bad.update(fact_id="rejected-role", text="公司商品购销收入777.00元。")
    bad["metrics"][0].update(name="商品购销收入", raw_value="777.00", value="777.00")
    replies[1]["elements"]["revenue_model"]["facts"].append(bad)
    provider, _, transport, client, budget = gateway([_response(r) for r in replies])
    try:
        extracted = run_workpaper(report=_report(), pages=pages, processing_identity=identity(),
            provider=provider, work_id="qualitative-wire")
        original = extracted.workpaper
        assert original.elements.business_structure.facts and original.elements.scale_and_mix.facts
        assert any("事实rejected-role已隔离" in n for n in original.standardization_notes)
        independent = use_review(original, {"main": "source_checked"})
        independent["decisions"][0]["reason"] = "A_ANSWER_DO_NOT_SEND"
        guarded = bind_workpaper_use_review(original, independent)
        guarded = guarded.model_copy(update={
            "standardization_notes": (*guarded.standardization_notes, "FREE_NOTE_DO_NOT_SEND"),
            "limitations": (*guarded.limitations, "FREE_LIMITATION_DO_NOT_SEND"),
        })
        reviewed, _ = review_workpaper(guarded, packet=packet, provider=provider,
            work_id="qualitative-wire", identity=identity())
        assert len(transport.calls) == budget.snapshot()["physical_requests"] == 5
        assert reviewed.quality_review.status == "completed"
        assert reviewed.quality_review.findings[0].resolution == "corrected_pending_trust"
        assert reviewed.elements.business_structure == original.elements.business_structure
        assert reviewed.elements.scale_and_mix == original.elements.scale_and_mix
        assert reviewed.elements.revenue_model.facts[0].metrics == ()
        assert "777" not in reviewed.elements.revenue_model.facts[0].text
        return transport.calls, reviewed
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("code", ["600377.SH", "601007.SH", "601398.SH", "601818.SH"])
def test_saved_four_rejection_ids_causes_and_unchanged_source_check(code):
    diagnostics = json.loads((GA / "b-saved-rejection-diagnostics.json").read_text())
    row = next(r for r in diagnostics["companies"] if r["instrument_id"] == code)
    # One real first-source failure per company is sufficient; no broad semantic replay.
    target = row["local_rejected_targets"][0]
    path = Path(target["saved_path"])
    if not path.exists():
        marker = "/openspec/changes/restore-company-profile-llm-led-generalization/"
        _, suffix = str(path).split(marker, 1)
        path = CHANGE / suffix
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    raw = json.loads(path.read_text())
    paper = CompanyProfileWorkpaper.model_validate(raw["workpaper"])
    feedback = _source_validation_feedback(paper)
    item = next(r for r in feedback["rejections"] if r["fact_id"] == target["fact_id"])
    assert item["stage"] == "extraction" and item["reason"] == target["saved_replay_error"]
    fact = raw
    for part in target["json_pointer"].strip("/").split("/"):
        fact = fact[int(part)] if isinstance(fact, list) else fact[part]
    with pytest.raises(ValueError, match="absent from cited source") as failure:
        _check_fact_source(WorkpaperFact.model_validate(fact),
            {e.evidence_id: e for e in paper.evidence}, check_units=True)
    assert str(failure.value) == target["saved_replay_error"]
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before == target["saved_sha256"]
    # A located literal is NOT a judgment about its economic meaning/scope.


@pytest.mark.parametrize("policy", [None, BUSINESS_ROLE_REVIEW_POLICY, BUSINESS_ROLE_QUALITATIVE_CORE_POLICY])
def test_feedback_is_opt_in_and_omitted_without_real_program_note(policy):
    _, packet, replies = material()
    paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(replies[1]), report=_report(),
        reading_scope=packet.reading_scope, evidence=packet.evidence, origin="controlled_fixture")
    notes = ("FREE_NOTE_DO_NOT_SEND", "复核意见隔离：OLD_REVIEW_DO_NOT_SEND",
        "事实fake已隔离，未作为结论采用：A_ANSWER_DO_NOT_SEND",
        "前缀事实fake已隔离，未作为结论采用：metric number is absent from cited source: not-program")
    assert _source_validation_feedback(paper.model_copy(update={"standardization_notes": notes})) is None
    genuine = "修订源检查隔离：review-add:role未进入最终再核或正文；ValueError: metric number is absent from cited source: 业务收入"
    feedback = _source_validation_feedback(paper.model_copy(update={"standardization_notes": (*notes, genuine, genuine)}))
    assert feedback["rejections"] == [{"fact_id": "review-add:role", "stage": "repair",
                                       "reason": "metric number is absent from cited source: 业务收入"}]
    # For v2, arbitrary notes are not sent, even if no separate current-draft flag was set.
    for has_note in (False, True):
        provider = Provider([{"reviewed_fact_ids": ["main", "revenue"], "findings": []}])
        value = paper.model_copy(update={"standardization_notes": (*notes, genuine) if has_note else notes})
        review_workpaper(value, packet=packet, provider=provider, identity=identity(policy), work_id="feedback")
        content = provider.calls[0]["payload"]
        assert ("source_validation_feedback" in content) is (has_note and policy == BUSINESS_ROLE_QUALITATIVE_CORE_POLICY)
        assert "A_ANSWER_DO_NOT_SEND" not in json.dumps(content)


def saved_controlled_review(final="accepted", candidate_fault=None):
    """Replay the complete saved initial review; only repair/final are controlled."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper_sections import SectionPacket

    first = CompanyProfileRuntimeRecordV3.model_validate_json((GA / "raw20/company_profile_common_core.v1/bp-work-47b5259ef469de5cda580fee.json").read_text())
    saved = json.loads((GA / "raw20/company_profile_common_core.v1/bp-work-e945342197507b7b96490b47.json").read_text())
    by_purpose = {r["purpose"]: r for r in saved["workpaper_receipts"]}
    initial = by_purpose["review_profile_workpaper"]["response_payload"]
    repair = deepcopy(by_purpose["repair_profile_workpaper"]["response_payload"])
    target = "review-add:f-omission-revenue-mix"
    qualitative = next(f for f in repair["repaired_facts"] if f["fact_id"] == target)
    qualitative.update(text="集团经营收入包括利息净收入和非利息收入，非利息收入包括手续费及佣金净收入。", metrics=[])
    if candidate_fault == "locatable_wrong_account":
        qualitative["text"] = "本集团手续费及佣金净收入838,270百万元。"
    elif candidate_fault == "bad_prose":
        qualitative["text"] += "营业收入777.00百万元。"
    elif candidate_fault == "unknown_evidence":
        qualitative["evidence_ids"] = ["unknown-source"]
    elif candidate_fault in {"bad_amount", "known_wrong_null"}:
        metric = deepcopy(by_purpose["repair_profile_workpaper"]["response_payload"]["repaired_facts"][-2]["metrics"][0])
        metric.update(raw_value="777.00", value=None if candidate_fault == "known_wrong_null" else "777.00",
                      uncertainty_reason="未知不能遮罩已知坏数" if candidate_fault == "known_wrong_null" else None)
        qualitative["metrics"] = [metric]
    old_final = by_purpose["verify_profile_workpaper_repair"]["response_payload"]
    controlled_final = deepcopy(old_final)
    # Explicit new simulated verdicts; never consume the old saved final for changed text.
    for check in controlled_final["checks"]:
        check["explanation"] = "CONTROLLED ONLY: 工程消费证明，不是新模型源判。"
        if check["fact_id"] == target:
            check["accepted"] = final != "rejected"
            if candidate_fault == "locatable_wrong_account":
                check["accepted"] = False
                check["explanation"] = "CONTROLLED REJECTION: 838,270是营业收入，不能写成手续费及佣金净收入；定位成功不等于经济语义正确。"
    if candidate_fault and candidate_fault != "locatable_wrong_account":
        controlled_final["checked_fact_ids"].remove(target)
        controlled_final["checks"] = [c for c in controlled_final["checks"] if c["fact_id"] != target]
    if final == "wrong_id":
        controlled_final["checked_fact_ids"] = ["old-unrelated-candidate"]
    final_reply = ValueError("CONTROLLED: final unavailable; old final must not be reused") if final == "unavailable" else controlled_final
    provider = Provider([deepcopy(initial), repair, final_reply])
    # Carry an actual old accepted review locally to challenge accidental fallback.
    # The original factual seed is unchanged; old review/answers must not enter the wire.
    old_quality = CompanyProfileWorkpaper.model_validate(saved["workpaper"]).quality_review
    paper = first.workpaper.model_copy(update={"origin": "controlled_fixture", "quality_review": old_quality})
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope,
        evidence=paper.evidence, transcription_version=paper.reading_scope.transcription_version)
    before = first.model_dump_json()
    reviewed, receipts = review_workpaper(paper, packet=packet, provider=provider,
        work_id="controlled-6gb", identity=identity())
    assert first.model_dump_json() == before
    assert provider.calls[0]["payload"]["source_text"] == packet.model_text()
    assert "quality_review" not in provider.calls[0]["payload"]["draft"]
    assert provider.calls[0]["payload"]["source_validation_feedback"]["rejections"][0]["fact_id"] == "rm-001"
    assert len(provider.calls) == 3
    return first, reviewed, receipts, provider, target


@pytest.mark.parametrize("final", ["accepted", "rejected", "unavailable", "wrong_id"])
def test_saved_full_review_controlled_qualitative_repair_needs_own_final_and_persists(tmp_path, final):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements

    original, reviewed, receipts, provider, target = saved_controlled_review(final)
    finding = next(f for f in reviewed.quality_review.findings if f.finding_id == "f-omission-revenue-mix")
    delivered = {f.fact_id: f for e in workpaper_elements(reviewed).values() for f in e.facts}
    assert (target in delivered) is (final == "accepted")
    assert finding.resolution == {"accepted": "corrected_pending_trust", "rejected": "repair_rejected",
                                  "unavailable": "verification_failed", "wrong_id": "verification_failed"}[final]
    # Correct preexisting core is never emptied just because an optional amount failed.
    unaffected = original.workpaper.elements.business_structure.facts[0]
    assert delivered[unaffected.fact_id] == unaffected
    if final != "accepted":
        return
    assert delivered[target].metrics == ()
    assert not any(c.isdigit() for c in delivered[target].text)
    execution = original.execution.model_copy(update={"input_identity": original.execution.input_identity.model_copy(
        update={"processing_identity": identity()})})
    record = original.model_copy(update={"work_id": "controlled-6gb", "workpaper": reviewed,
        "workpaper_receipts": receipts, "execution": execution})
    writer = CompanyProfileResearchWriter(tmp_path / "research")
    saved_path = writer.persist(record)
    fresh_record = CompanyProfileRuntimeRecordV3.model_validate_json(saved_path.read_text())
    assert fresh_record.workpaper == reviewed and fresh_record.workpaper.origin == "controlled_fixture"
    reader = CompanyProfileReadService(tmp_path / "research")
    query = reader.query(("601398.SH",))["profiles"][0]
    exported = reader.export(("601398.SH",), export_directory=tmp_path / "export")
    assert exported["profiles"][0] == query
    assert CompanyProfileReadService(tmp_path / "research").query(("601398.SH",))["profiles"][0] == query
    profile = reader.research_profile("601398.SH")
    visible = next(f for f in profile["facts"] if f["fact_id"] == target)
    assert visible["fact"]["text"] == delivered[target].text and visible["fact"]["metrics"] == []
    assert provider.calls[-1]["payload"]["candidates"]  # Real final branch, not injected trust.


@pytest.mark.parametrize("fault", ["bad_prose", "bad_amount", "unknown_evidence", "known_wrong_null"])
def test_v2_keeps_original_number_unit_evidence_and_null_hard_constraints(fault):
    _, reviewed, _, provider, target = saved_controlled_review(candidate_fault=fault)
    finding = next(f for f in reviewed.quality_review.findings if f.finding_id == "f-omission-revenue-mix")
    assert finding.resolution == "repair_rejected"
    assert target not in [f["fact_id"] for f in provider.calls[-1]["payload"]["candidates"]]
    assert any(n.startswith("修订源检查隔离：" + target) for n in reviewed.standardization_notes)


def test_v2_keeps_unambiguous_same_table_monetary_unit_conflict_rejected():
    from tests.unit.test_research.test_company_profile_workpaper import PAGES

    pages = tuple({**p, "text": "单位：元\n" + p["text"]} if p["page"] == 3 else p for p in PAGES)
    original, packet, fixed, review, _ = column_material(pages)
    fixed["metrics"][0].update(unit="万元", source_unit="万元")
    provider = Provider([review, {"repaired_facts": [fixed]}])
    reviewed, _ = review_workpaper(original, packet=packet, provider=provider,
        work_id="unit-conflict", identity=identity())
    assert len(provider.calls) == 2  # Source failure never reaches final, no extra repair round.
    assert reviewed.quality_review.findings[0].resolution == "repair_rejected"
    assert any("source monetary unit conflict" in n for n in reviewed.standardization_notes)


def test_empty_metrics_do_not_let_locatable_but_wrong_numeric_prose_escape_final():
    original, reviewed, _, provider, target = saved_controlled_review(candidate_fault="locatable_wrong_account")
    candidate = next(c for c in provider.calls[-1]["payload"]["candidates"] if c["fact_id"] == target)
    assert candidate["metrics"] == [] and "838,270" in candidate["text"]
    # Program accepts the source literal, NOT the false economic attribution.
    _check_fact_source(WorkpaperFact.model_validate(candidate),
        {e.evidence_id: e for e in original.workpaper.evidence}, check_units=True)
    finding = next(f for f in reviewed.quality_review.findings if f.finding_id == "f-omission-revenue-mix")
    assert finding.resolution == "repair_rejected"
    assert target not in [f.fact_id for f in reviewed.elements.revenue_model.facts]
    assert provider.calls[-1]["purpose"] == "verify_profile_workpaper_repair"


def test_small_actual_four_stage_wire_and_only_program_rejections():
    calls, _ = wire_exercise()
    assert WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS not in calls[0]["payload"]["messages"][0]["content"]
    feedbacks = []
    for index, call in enumerate(calls[1:]):
        wire = call["payload"]
        instructions = wire["messages"][0]["content"]
        assert instructions.endswith("\n" + WORKPAPER_BUSINESS_ROLE_INSTRUCTIONS + "\n" + WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS)
        assert instructions.count(WORKPAPER_QUALITATIVE_CORE_INSTRUCTIONS) == 1
        schema = workpaper_draft_wire_schema() if index == 0 else wire["response_format"]["json_schema"]["schema"]
        assert sha(schema) == OLD_SCHEMA_HASHES[index]
        body = json.loads(wire["messages"][-1]["content"])
        assert all(marker not in json.dumps(body) for marker in (
            "A_ANSWER_DO_NOT_SEND", "FREE_NOTE_DO_NOT_SEND", "FREE_LIMITATION_DO_NOT_SEND"))
        assert "use_review" not in body and "quality_review" not in body
        if index in (1, 2):
            feedbacks.append(body["source_validation_feedback"])
        else:
            assert "source_validation_feedback" not in body
    assert feedbacks[0] == feedbacks[1] == {
        "trust": "untrusted_program_diagnostics_not_source_evidence",
        "rejections": [{"fact_id": "rejected-role", "stage": "extraction",
                        "reason": "metric number is absent from cited source: 商品购销收入"}],
    }
    repair_body = json.loads(calls[3]["payload"]["messages"][-1]["content"])
    assert [t["target_fact_id"] for t in repair_body["repair_targets"]] == ["review-add:missing-role"]
    assert "rejected-role" not in [t["target_fact_id"] for t in repair_body["repair_targets"]]


@pytest.mark.parametrize("enabled,label", [(False, "none"), (True, "v1")])
def test_legacy_full_wire_hashes_and_identity_are_exact(enabled, label):
    # Frozen old_wire hashes from 6.GB b-baseline.json (Git blob 8416b3fe5c031313b7ce6bd695f91e724e88ddf4).
    baseline = {
        "none": {
            "payload_sha256": [
                "dbafa76647cbdec79396b63ff6517d5606ae3b79a70cfdc0508306137c74d017",
                "88b996d5c4b058454421bf180b19efda02c731aaa2ce1c2d7810db027ccf1e06",
                "b445abc214a8217cf0d356a05a45112f48d7f62e462946890cbfa848bde26a72",
                "926a25de2d5f4747949e871301a6b63d92d7145e40b591e3f9503d6768b0c0b1",
                "2c110877ae9b4bd49ac3e8cd19bb024cd981d2816777f512418e8ae0bab23557"
            ],
            "identity_sha256": "f4f9ba24f7c87e64fdb30ab4ab2111b5b8f5012516db5d8e7bf9185bf22a1c6f"
        },
        "v1": {
            "payload_sha256": [
                "dbafa76647cbdec79396b63ff6517d5606ae3b79a70cfdc0508306137c74d017",
                "6bf8c9dfcfdd0d3b07ce41f564db2f1e4abc1fb56ab405d834a3a03ab01ee3c8",
                "a2befb97812586d871b897c26271d42d5aa63d6389466d89ab8e1730b27be69a",
                "2b1d6ee1556a2f6eaa7aed227e4d712ef2c2c6a3cb235ef0aa2f5b1040593cc2",
                "e538145369c2aed98d34f2c563f8e1c206e27699cd2564d58e49e21422cbb0cf"
            ],
            "identity_sha256": "1a02ea0b149d67f60ddcb7120bad7f91abec7d71f35322dc0ff5625358b05915"
        }
    }[label]
    calls, old_identity, _ = exercise(enabled, gateway_json_object=False)
    assert [sha(c["payload"]) for c in calls] == baseline["payload_sha256"]
    assert sha(old_identity) == baseline["identity_sha256"]
    assert all("source_validation_feedback" not in c["payload"]["messages"][-1]["content"] for c in calls)


@pytest.mark.parametrize("policy", ["source_business_roles.v2", "", False, "source_business_roles.v3"])
def test_unknown_policy_rejected_before_factory_or_wire(policy):
    pages, packet, replies = material()
    with pytest.raises(ValueError, match="business role review policy"):
        identity(policy)
    bad_identity = identity()
    bad_identity[BUSINESS_ROLE_REVIEW_FLAG] = policy
    provider, _, transport, client, _ = gateway([])
    paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(replies[1]), report=_report(),
        reading_scope=packet.reading_scope, evidence=packet.evidence, origin="controlled_fixture")
    try:
        with pytest.raises(ValueError, match="business role review policy"):
            run_workpaper(report=_report(), pages=pages, processing_identity=bad_identity, provider=provider, work_id="unknown")
        with pytest.raises(ValueError, match="business role review policy"):
            review_workpaper(paper, packet=packet, provider=provider, identity=bad_identity, work_id="unknown")
        assert not transport.calls
    finally:
        asyncio.run(client.close())
