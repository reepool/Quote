"""6.GP B1: existing review stages, source metadata isolation and content binding.

All providers/transports are controlled offline responses, not model-quality tests.
"""
from copy import deepcopy
import asyncio
import hashlib
import json

import pytest

from research.company_profile.workpaper import (
    SOURCE_ACQUISITION_FLAG, SOURCE_ACQUISITION_POLICY, SOURCE_FOLLOW_UP_FLAG,
    SOURCE_REQUEST_CONTEXT_FLAG, CompanyProfileWorkpaper,
    WorkpaperQualityReview, WorkpaperRepairVerificationResponse, WorkpaperReviewResponse,
    WorkpaperSourceOutcome, WorkpaperSourceRequest, WorkpaperSubjectReviewResponse,
    bind_workpaper_draft, workpaper_elements, workpaper_fact_hash,
)
from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
from research.company_profile.workpaper_llm import workpaper_processing_identity
from research.company_profile.workpaper_review import review_workpaper, workpaper_hash
from research.company_profile.workpaper_source_requests import (
    bind_source_request_outcomes, normalize_source_requests, source_request_context,
    source_response_type, validated_source_request_outcomes,
)
from tests.unit.test_research.test_company_profile_workpaper import _draft
from tests.unit.test_research.test_company_profile_workpaper_review import Provider, material


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GP B1 forbids network/model calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


def request(question="请核清公司交付的服务及取得对价的合同机制。", **kwargs):
    return dict(element="revenue_model", question=question, reason="当前所选材料不足以解释对价。",
                priority="core", **kwargs)


def seed():
    paper, packet, *_ = material()
    return bind_workpaper_draft(_draft(packet), report=paper.report, reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin="llm_generated"), packet


def facts(paper):
    return {f.fact_id: f for e in workpaper_elements(paper).values() for f in e.facts}


def identity(paper, *, follow_up=False, subjects=False):
    value = workpaper_processing_identity(real=False, review=True, subject_scope_limits=subjects)
    value[SOURCE_ACQUISITION_FLAG] = SOURCE_ACQUISITION_POLICY
    if follow_up:
        requests, _ = normalize_source_requests([request()], report=paper.report, work_id="parent")
        plan = WorkpaperEnrichmentPlan(request_id="6gp-follow-up", base_work_id="parent",
            base_workpaper_sha256="a" * 64, report=paper.report,
            targets=[dict(element=r.element, question=r.question) for r in requests])
        value.update(workpaper_enrichment=plan.model_dump(mode="json"))
        value[SOURCE_REQUEST_CONTEXT_FLAG] = dict(parent_work_id="parent", parent_workpaper_sha256="a" * 64,
            report=paper.report.model_dump(mode="json"), requests=[r.model_dump(mode="json") for r in requests])
        value[SOURCE_FOLLOW_UP_FLAG] = True
    return value


def outcome(current, ids=("main",), status="resolved", **kwargs):
    return dict(request_id=current[SOURCE_REQUEST_CONTEXT_FLAG]["requests"][0]["request_id"],
        status=status, supporting_fact_ids=list(ids), reason="依据当前原文及已核事实作出的问题判定。", **kwargs)


class CompleteProvider(Provider):
    def workpaper_request(self, **kwargs):
        reply = super().workpaper_request(**kwargs)
        raw = json.dumps(reply, ensure_ascii=False, sort_keys=True)
        digest = hashlib.sha256(raw.encode()).hexdigest()
        self.workpaper_receipts[-1].update(finish_reason="stop", response_hash=digest, request_hash=digest,
            raw_content=raw, response_payload=deepcopy(reply))
        return reply


def invoke(paper, packet, replies, current):
    provider = CompleteProvider(replies)
    result, receipts = review_workpaper(paper, packet=packet, provider=provider,
        work_id="6gp-b1-review", identity=current)
    return result, provider, receipts


def test_constants_and_persistent_names_are_the_shared_contract():
    assert SOURCE_ACQUISITION_POLICY == "source_acquisition.v1"
    assert SOURCE_ACQUISITION_FLAG == "workpaper_source_acquisition_policy"
    assert SOURCE_REQUEST_CONTEXT_FLAG == "workpaper_source_request_context"
    assert SOURCE_FOLLOW_UP_FLAG == "workpaper_source_follow_up"
    assert set(WorkpaperSourceRequest.model_fields) == {"request_id", "element", "question", "reason", "priority"}
    assert set(WorkpaperSourceOutcome.model_fields) == {
        "request_id", "status", "supporting_fact_ids", "supporting_fact_hashes", "reason", "remaining_question",
        "judgment_request_id"}


@pytest.mark.parametrize("subjects, expected_hash", [
    (False, "118ca8f8c1c81f6db711ed86a6a1d68db42d716b04a503154ccecf2c32623283"),
    (True, "edc8c0b04a2ccac2075e796b629f704ba11357abe5e999157cc9d4623805f94d"),
])
def test_legacy_wire_and_hash_do_not_call_dynamic_extension(monkeypatch, subjects, expected_hash):
    paper, packet = seed()
    def denied(*args):
        raise AssertionError("legacy mode must use its exact old response base")
    monkeypatch.setattr("research.company_profile.workpaper_review.source_response_type", denied)
    current = workpaper_processing_identity(real=False, review=True, subject_scope_limits=subjects)
    result, provider, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[])], current)
    assert provider.calls[0]["response_model"] is (WorkpaperSubjectReviewResponse if subjects else WorkpaperReviewResponse)
    schemas = {WorkpaperReviewResponse: "7271b7ff330a44ecbaa867757f11bd6eff550721547bacab4d7dacc21a225dcb",
        WorkpaperSubjectReviewResponse: "e233b2cfdac6c81016f717af60acd768d4d0a53b93e875a94fdf39beb4bdb25f",
        WorkpaperRepairVerificationResponse: "10b47ba18e02e4f236d84a1c1eaa4a0956f318901088d24718e929e4549054e5"}
    for model, expected in schemas.items():
        schema = model.model_json_schema()
        assert "source_requests" not in schema["properties"]
        assert hashlib.sha256(json.dumps(schema, sort_keys=True).encode()).hexdigest() == expected
    wire = result.model_dump(mode="json")
    assert not any(k.startswith("source_") for k in wire["quality_review"])
    raw = result.model_dump_json()
    assert workpaper_hash(result) == hashlib.sha256(raw.encode()).hexdigest()
    # Frozen from the exact pre-B1 owner files; no self-derived new expectation.
    assert workpaper_hash(result) == expected_hash
    restored = CompanyProfileWorkpaper.model_validate_json(raw)
    assert restored.model_dump_json() == raw
    quality = WorkpaperQualityReview(status="completed", original_draft_hash="legacy")
    assert quality.model_dump(mode="json") == {
        "status": "completed", "policy_version": "company_profile_workpaper_review.v1",
        "original_draft_hash": "legacy", "findings": [], "checked_fact_ids": [], "calls": [],
        "retained_request_ids": [], "locally_revalidated_request_ids": [], "error": None}


@pytest.mark.parametrize("base", [WorkpaperReviewResponse, WorkpaperSubjectReviewResponse,
                                  WorkpaperRepairVerificationResponse])
def test_dynamic_source_wire_preserves_every_selected_base_field(base):
    extended = source_response_type(base)
    before = base.model_json_schema()
    after = extended.model_json_schema()
    assert issubclass(extended, base)
    for name, field in before["properties"].items():
        assert after["properties"][name] == field
    assert set(after["properties"]) == set(before["properties"]) | {"source_requests", "source_request_outcomes"}
    assert after.get("$defs") == before.get("$defs")


def test_stable_ids_exact_question_dedup_six_limit_and_item_isolation():
    paper, _ = seed()
    raw = [None, request(), request(), request("x" * 1201),
           {**request(), "element": "unknown"}, {**request(), "priority": "mandatory"},
           {**request(), "reason": " "}, *[request(f"请独立核第{i}项具体服务的对价？") for i in range(6)]]
    before = deepcopy(raw)
    requests, notes = normalize_source_requests(raw, report=paper.report, work_id="parent")
    assert len(requests) == 6 and len(notes) == 7 and raw == before
    again, _ = normalize_source_requests([request()], report=paper.report, work_id="parent")
    assert requests[0].request_id == again[0].request_id
    other, _ = normalize_source_requests([request()], report=paper.report, work_id="different")
    assert requests[0].request_id != other[0].request_id
    changed_reason, _ = normalize_source_requests([{**request(), "reason": "另一具体原因"}], report=paper.report, work_id="parent")
    assert requests[0].request_id == changed_reason[0].request_id
    assert len(normalize_source_requests({}, report=paper.report, work_id="parent")[1]) == 1


def test_nonempty_existing_review_repairs_fact_despite_bad_source_metadata(tmp_path):
    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, subjects=True)
    initial.update(source_requests=[request(), None, {**request(), "element": "fake"}], source_request_outcomes="bad")
    final.update(source_request_outcomes=[None])
    result, provider, _ = invoke(paper, packet, [initial, {"repaired_facts": [fixed]}, final], current)
    assert len(provider.calls) == 3 and result.quality_review.status == "completed"
    assert result.quality_review.findings[0].resolution == "corrected_pending_trust"
    assert facts(result)["revenue"].metrics[0].name == "营业收入"
    assert facts(result)["main"] == facts(paper)["main"]
    assert len(result.quality_review.source_requests) == 1 and len(result.quality_review.source_request_notes) == 4
    assert issubclass(provider.calls[0]["response_model"], WorkpaperSubjectReviewResponse)
    assert provider.calls[1]["response_model"].__name__ == "WorkpaperRepairResponse"
    assert "subject_scope_limit" in provider.calls[0]["response_model"].model_json_schema()["$defs"]["WorkpaperSubjectReviewFindingDraft"]["properties"]
    assert "consideration/earning mechanism" in provider.calls[0]["instructions"]
    saved = tmp_path / "source-review.json"
    saved.write_text(result.model_dump_json(), encoding="utf-8")
    assert CompanyProfileWorkpaper.model_validate_json(saved.read_text()) == result


@pytest.mark.parametrize("status", ["resolved", "partial", "unresolved"])
def test_follow_up_initial_binds_current_checked_content_and_never_repeats_requests(status):
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    extra = {"remaining_question": "请核清尚未确定的合同收款条件。"} if status == "partial" else {}
    raw = outcome(current, status=status, supporting_fact_hashes={"main": "model-must-not-bind-hashes"}, **extra)
    initial = dict(reviewed_fact_ids=list(facts(paper)), findings=[], source_requests=[request()], source_request_outcomes=[raw])
    result, provider, _ = invoke(paper, packet, [initial], current)
    assert len(provider.calls) == 1 and not result.quality_review.source_requests
    bound, = result.quality_review.source_request_outcomes
    assert bound.status == status and bound.supporting_fact_hashes == {"main": workpaper_fact_hash(facts(result)["main"])}
    assert bound.judgment_request_id == provider.calls[0]["request_id"]
    assert validated_source_request_outcomes(result) == (bound,)
    sent = provider.calls[0]["payload"]["source_request_context"]
    assert sent == current[SOURCE_REQUEST_CONTEXT_FLAG]
    assert any("outcomes" in n for n in result.quality_review.source_request_notes)


@pytest.mark.parametrize("defect", ["unknown", "missing", "partial_no_remaining", "duplicate", "nonscalar", "unreviewed"])
def test_bad_outcomes_leave_valid_findings_and_current_facts_usable(defect):
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    raw = outcome(current)
    reviewed = list(facts(paper))
    if defect == "unknown":
        raw["request_id"] = "unknown-parent-request"
    elif defect == "missing":
        raw["supporting_fact_ids"] = ["not-in-current-source"]
    elif defect == "partial_no_remaining":
        raw["status"] = "partial"
    elif defect == "nonscalar":
        raw["request_id"] = []
    elif defect == "unreviewed":
        reviewed.remove("main")
    raws = [raw, deepcopy(raw)] if defect == "duplicate" else [raw]
    initial = dict(reviewed_fact_ids=reviewed, findings=[], source_request_outcomes=raws)
    result, provider, _ = invoke(paper, packet, [initial], current)
    assert len(provider.calls) == 1 and facts(result) == facts(paper)
    assert not result.quality_review.source_request_outcomes and result.quality_review.source_request_notes
    assert result.quality_review.status == ("incomplete" if defect == "unreviewed" else "completed")


@pytest.mark.parametrize("new_final", [False, True, "invalid", "timeout"])
def test_changed_content_requires_its_own_final_and_new_outcome(new_final):
    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=True)
    initial["source_request_outcomes"] = [outcome(current, ids=("revenue",))]
    replies = [initial, {"repaired_facts": [fixed]}]
    if new_final is True:
        final["source_request_outcomes"] = [outcome(current, ids=("revenue",))]
    elif new_final == "invalid":
        final["source_request_outcomes"] = [outcome(current, ids=("unseen-id",))]
    replies.append(ValueError("final timed out") if new_final == "timeout" else final)
    result, provider, _ = invoke(paper, packet, replies, current)
    assert len(provider.calls) == 3
    if new_final is True:
        bound, = validated_source_request_outcomes(result)
        assert bound.judgment_request_id == provider.calls[-1]["request_id"]
        assert bound.supporting_fact_hashes == {"revenue": workpaper_fact_hash(facts(result)["revenue"])}
        assert bound.supporting_fact_hashes["revenue"] != workpaper_fact_hash(facts(paper)["revenue"])
        wrong_call = bound.model_copy(update={"judgment_request_id": provider.calls[0]["request_id"]})
        wrong_review = result.quality_review.model_copy(update={"source_request_outcomes": (wrong_call,)})
        assert not validated_source_request_outcomes(result.model_copy(update={"quality_review": wrong_review}))
    else:
        assert not result.quality_review.source_request_outcomes
    if new_final == "timeout":
        assert "revenue" not in facts(result) and facts(result)["main"] == facts(paper)["main"]


def test_saved_resolved_outcome_cannot_survive_content_change_even_with_new_checked_hash():
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    result, _, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_request_outcomes=[outcome(current)])], current)
    assert len(validated_source_request_outcomes(result)) == 1
    payload = result.model_dump(mode="json")
    payload["elements"]["business_structure"]["facts"][0]["text"] = "公司提供结算及存贷款服务。"
    changed = CompanyProfileWorkpaper.model_validate(payload)
    assert not validated_source_request_outcomes(changed)
    hashes = {fid: workpaper_fact_hash(f) for fid, f in facts(changed).items()}
    assert not validated_source_request_outcomes(changed, checked_fact_hashes=hashes)
    changed = changed.model_copy(update={"quality_review": changed.quality_review.model_copy(update={"checked_fact_hashes": hashes})})
    assert not validated_source_request_outcomes(changed)


@pytest.mark.parametrize("bad_final", ["rejected", "unknown_evidence", "missing", "missing_own_evidence", "duplicate"])
def test_independent_fact_can_close_question_while_other_local_repair_fails(bad_final):
    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=True)
    final["source_request_outcomes"] = [outcome(current)]
    if bad_final == "rejected":
        final["checks"][0]["accepted"] = False
    elif bad_final == "unknown_evidence":
        final["checks"][0]["evidence_ids"] = ["unknown"]
    elif bad_final == "missing_own_evidence":
        final["checks"][0]["evidence_ids"] = [fixed["evidence_ids"][0]]
    elif bad_final == "duplicate":
        final["checks"].append(deepcopy(final["checks"][0]))
    else:
        final.update(checked_fact_ids=[], checks=[])
    result, provider, _ = invoke(paper, packet, [initial, {"repaired_facts": [fixed]}, final], current)
    bound, = validated_source_request_outcomes(result)
    assert bound.supporting_fact_ids == ("main",) and "revenue" not in facts(result)
    assert facts(result)["main"] == facts(paper)["main"] and len(provider.calls) == 3
    assert [f["fact_id"] for f in provider.calls[-1]["payload"]["source_outcome_facts"]] == ["main"]


@pytest.mark.parametrize("defect", ["empty_origin", "nonhex_hash", "short_hash", "report", "plan_report", "target", "missing_plan"])
def test_context_binding_rejects_invalid_origin_structure_report_or_target_without_breaking_review(defect):
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    if defect == "empty_origin":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["parent_work_id"] = " "
    elif defect == "nonhex_hash":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["parent_workpaper_sha256"] = "g" * 64
    elif defect == "short_hash":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["parent_workpaper_sha256"] = "a" * 63
    elif defect == "report":
        current[SOURCE_REQUEST_CONTEXT_FLAG]["report"]["document_version"] = "other-report"
    elif defect == "plan_report":
        current["workpaper_enrichment"]["report"]["document_version"] = "other-report"
    elif defect == "target":
        current["workpaper_enrichment"]["targets"][0]["question"] = "不同问题"
    else:
        current.pop("workpaper_enrichment")
    requests, notes = source_request_context(current, report=paper.report)
    assert requests == () and notes
    result, _, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_requests=[request()], source_request_outcomes=[outcome(current)])], current)
    assert result.quality_review.status == "completed" and facts(result) == facts(paper)
    # New standalone suggestions do not relax the rejected parent/outcome binding.
    assert len(result.quality_review.source_requests) == 1
    assert not result.quality_review.source_request_outcomes


@pytest.mark.parametrize("known_origin", [True, False])
def test_ancestor_origin_context_can_differ_from_direct_base_without_weakening_outcome_binding(known_origin):
    from types import SimpleNamespace
    from research.company_profile.workpaper_enrichment import apply_source_request_outcomes

    paper, packet = seed()
    current = identity(paper, follow_up=True)
    context = current[SOURCE_REQUEST_CONTEXT_FLAG]
    origin_paper = paper.model_copy(update={"quality_review": WorkpaperQualityReview(status="completed",
        original_draft_hash=workpaper_hash(paper), source_acquisition_policy=SOURCE_ACQUISITION_POLICY,
        source_requests=[WorkpaperSourceRequest.model_validate(r) for r in context["requests"]])})
    context["parent_workpaper_sha256"] = workpaper_hash(origin_paper)
    current["workpaper_enrichment"].update(base_work_id="latest-child-reading", base_workpaper_sha256=workpaper_hash(paper))
    requests, notes = source_request_context(current, report=paper.report)
    assert len(requests) == 1 and not notes
    assert requests[0].request_id == current[SOURCE_REQUEST_CONTEXT_FLAG]["requests"][0]["request_id"]
    result, provider, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_request_outcomes=[outcome(current)])], current)
    assert result.quality_review.status == "completed" and len(provider.calls) == 1
    assert provider.calls[0]["payload"]["source_request_context"] == current[SOURCE_REQUEST_CONTEXT_FLAG]
    bound, = validated_source_request_outcomes(result)
    assert bound.judgment_request_id == provider.calls[0]["request_id"]
    assert bound.supporting_fact_hashes == {"main": workpaper_fact_hash(facts(result)["main"])}

    def record(work_id, workpaper, processing_identity=None):
        return SimpleNamespace(work_id=work_id, workpaper=workpaper, report=workpaper.report,
            execution=SimpleNamespace(input_identity=SimpleNamespace(processing_identity=processing_identity or {})))

    records = {"latest-child-reading": record("latest-child-reading", paper),
        "current-reading": record("current-reading", result, current)}
    if known_origin:
        records["parent"] = record("parent", origin_paper)
    gaps = [dict(reading_work_id="parent", source_request_id=bound.request_id, active=True)]
    suggestions = deepcopy(gaps)
    supported = [dict(reading_work_id="current-reading", fact_id="main", fact=facts(result)["main"],
        state="reviewed", review_basis="model_source_check")]
    errors = apply_source_request_outcomes(records, supported, gaps, suggestions, set())
    if known_origin:
        assert not errors and not gaps[0]["active"] and not suggestions[0]["active"]
        assert gaps[0]["gap_resolution"]["review_basis"] == "model_source_acquisition"
    else:
        assert len(errors) == 1 and gaps[0]["active"] and suggestions[0]["active"]
        assert "gap_resolution" not in gaps[0]


def test_good_outcome_sibling_survives_bad_one_without_requiring_unread_evidence():
    paper, _ = seed()
    requests, _ = normalize_source_requests([request(), request("请核清另一主要服务交付边界？")], report=paper.report, work_id="parent")
    raw = [dict(request_id=requests[0].request_id, status="partial", supporting_fact_ids=["main"],
                reason="已核服务交付，合同对价仍未确认。", remaining_question="请取得对价条款。"),
           dict(request_id=requests[1].request_id, status="resolved", supporting_fact_ids=["unknown"], reason="无效")]
    bound, notes = bind_source_request_outcomes(raw, requests=requests,
        checked_fact_hashes={"main": workpaper_fact_hash(facts(paper)["main"])})
    assert len(bound) == len(notes) == 1 and bound[0].status == "partial"
    assert not hasattr(requests[0], "evidence_ids")


def test_gateway_response_decoder_accepts_bad_source_item_but_consumes_valid_review():
    from tests.unit.test_research.test_company_profile_review_failures import gateway
    from tests.unit.test_utils.test_llm_gateway import _response

    paper, packet = seed()
    provider, current, transport, client, _ = gateway([_response(dict(
        reviewed_fact_ids=list(facts(paper)), findings=[], source_requests=[None, request()]))])
    current[SOURCE_ACQUISITION_FLAG] = SOURCE_ACQUISITION_POLICY
    try:
        result, _ = review_workpaper(paper, packet=packet, provider=provider,
            work_id="6gp-actual-decoder", identity=current)
        assert result.quality_review.status == "completed" and len(facts(result)) == 2, result.quality_review.error
        assert len(result.quality_review.source_requests) == len(result.quality_review.source_request_notes) == 1
        assert len(transport.calls) == 1
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("defect", ["missing_id", "other_call", "not_stopped", "rejected", "other_pages", "changed_candidate_initial_call"])
def test_outcome_requires_the_exact_successful_judgment_call(defect):
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    result, _, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_request_outcomes=[outcome(current, judgment_request_id="model-fake-id")])], current)
    bound, = validated_source_request_outcomes(result)
    assert bound.judgment_request_id == "6gp-b1-review:workpaper:review"
    review = result.quality_review
    if defect in {"missing_id", "other_call"}:
        review = review.model_copy(update={"source_request_outcomes": (
            bound.model_copy(update={"judgment_request_id": None if defect == "missing_id" else "different-call"}),)})
    elif defect == "changed_candidate_initial_call":
        # Even a newly checked current fact hash cannot rebind an old initial judgment.
        review = review.model_copy(update={"checked_fact_hashes": {"main": "b" * 64}})
    else:
        change = {"not_stopped": {"finish_reason": "length"}, "rejected": {"contract_status": "rejected"},
                  "other_pages": {"physical_pages": (999,)}}[defect]
        review = review.model_copy(update={"calls": (review.calls[0].model_copy(update=change),)})
    changed = result.model_copy(update={"quality_review": review})
    assert not validated_source_request_outcomes(changed)


def test_resolved_without_program_judgment_is_isolated_but_unconfirmed_can_persist():
    paper, _ = seed()
    current = identity(paper, follow_up=True)
    requests, _ = source_request_context(current, report=paper.report)
    raw = outcome(current)
    bound, notes = bind_source_request_outcomes([raw], requests=requests,
        checked_fact_hashes={"main": workpaper_fact_hash(facts(paper)["main"])})
    assert not bound and notes
    raw.update(status="unresolved", supporting_fact_ids=[])
    bound, notes = bind_source_request_outcomes([raw], requests=requests, checked_fact_hashes={})
    assert len(bound) == 1 and not notes and bound[0].judgment_request_id is None


def test_gateway_nonempty_findings_repair_final_and_source_outcome_share_original_calls(tmp_path):
    from tests.unit.test_research.test_company_profile_review_failures import gateway
    from tests.unit.test_utils.test_llm_gateway import _response

    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=True, subjects=True)
    current.update(quality_review_profile="review", repair_profile="test")
    initial.update(source_requests=[None], source_request_outcomes=[outcome(current, ids=("revenue",))])
    final.update(source_request_outcomes=[outcome(current, ids=("revenue",))])
    # The actual gateway decoder consumes these responses; only transport is replaced.
    provider, _, transport, client, _ = gateway([
        _response(initial), _response({"repaired_facts": [fixed]}), _response(final)])
    try:
        result, receipts = review_workpaper(paper, packet=packet, provider=provider,
            work_id="6gp-nonempty-gateway", identity=current)
        assert result.quality_review.status == "completed", result.quality_review.error
        assert len(transport.calls) == len(receipts) == 3
        assert len(result.quality_review.findings) == 1
        assert result.quality_review.findings[0].resolution == "corrected_pending_trust"
        bound, = validated_source_request_outcomes(result)
        assert bound.judgment_request_id == receipts[-1]["request_id"]
        assert bound.supporting_fact_hashes == {"revenue": workpaper_fact_hash(facts(result)["revenue"])}
        path = tmp_path / "final.json"
        path.write_text(result.model_dump_json(), encoding="utf-8")
        restored = CompanyProfileWorkpaper.model_validate_json(path.read_text())
        assert validated_source_request_outcomes(restored) == (bound,)
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("follow_up", [False, True])
def test_source_metadata_survives_saved_initial_and_repair_for_final_only_resume(follow_up):
    from research.company_profile.workpaper_review import plan_review_follow_up, _retained_review_reply
    from utils.llm.errors import LlmError

    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=follow_up)
    if follow_up:
        initial.update(source_request_outcomes=[outcome(current, ids=("revenue",))])
    else:
        initial.update(source_requests=[request()])
    failed, _, receipts = invoke(paper, packet, [initial, {"repaired_facts": [fixed]},
        LlmError("deadline_exceeded", "controlled final timeout")], current)
    plan = plan_review_follow_up(failed, receipts)
    assert plan["state"] == "planned" and plan["resume_mode"] == "verify_only", plan
    if follow_up:
        final["source_request_outcomes"] = [outcome(current, ids=("revenue",))]
    resume = dict(mode="verify_only", original_draft_hash=workpaper_hash(paper),
        document_version=paper.report.document_version, receipts=receipts,
        review_response=initial, repair_response={"repaired_facts": [fixed]})
    provider = CompleteProvider([final])
    result, final_receipts = review_workpaper(paper, packet=packet, provider=provider,
        work_id="6gp-source-resume", identity=current, resume=resume)
    assert result.quality_review.status == "completed" and len(provider.calls) == 1
    if follow_up:
        bound, = validated_source_request_outcomes(result)
        assert bound.judgment_request_id == "6gp-source-resume:workpaper:repair-verify"
    else:
        assert result.quality_review.source_requests == failed.quality_review.source_requests
    _retained_review_reply(result.quality_review, final_receipts,
        "verify_profile_workpaper_repair", WorkpaperRepairVerificationResponse)


@pytest.mark.parametrize("bad_neighbor", ["candidate", "final"])
def test_a_valid_repaired_fact_can_resolve_while_other_repair_is_isolated(bad_neighbor):
    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=True)
    original = facts(paper)["main"]
    other = original.model_copy(update={"text": "公司提供结算及存贷款服务。"}).model_dump(mode="json")
    initial["findings"].append(dict(finding_id="other-correction", element="business_structure",
        severity="material", issue_type="other", action="correct", affected_fact_id="main",
        evidence_ids=list(original.evidence_ids), explanation="受控修订接点。"))
    if bad_neighbor == "candidate":
        other["evidence_ids"] = ["unknown-source"]
    else:
        final["checked_fact_ids"].append("main")
        final["checks"].append(dict(fact_id="main", accepted=True,
            evidence_ids=["unknown-source"], explanation="受控无效终核。"))
    final["source_request_outcomes"] = [outcome(current, ids=("revenue",))]
    result, _, _ = invoke(paper, packet, [initial, {"repaired_facts": [fixed, other]}, final], current)
    bound, = validated_source_request_outcomes(result)
    assert bound.supporting_fact_ids == ("revenue",)
    assert facts(result)["revenue"].metrics[0].name == "营业收入" and "main" not in facts(result)


def test_independent_use_restriction_prevents_model_source_outcome_consumption():
    from research.company_profile.workpaper import WorkpaperUseReview

    paper, packet = seed()
    current = identity(paper, follow_up=True)
    result, _, _ = invoke(paper, packet, [dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_request_outcomes=[outcome(current)])], current)
    assert len(validated_source_request_outcomes(result)) == 1
    use = WorkpaperUseReview(report=paper.report, reviewer="independent-fixture",
        reference="offline-source-review", reference_sha256="a" * 64,
        decisions=[dict(fact_id="main", fact_sha256=workpaper_fact_hash(facts(result)["main"]),
            disposition="source_only", evidence_ids=list(facts(result)["main"].evidence_ids),
            reason="独立限制不由模型解除。")])
    limited = CompanyProfileWorkpaper.model_validate({**result.model_dump(mode="json"), "use_review": use})
    assert not validated_source_request_outcomes(limited)


@pytest.mark.parametrize("follow_up", [False, True])
def test_initial_and_own_final_keep_distinct_autonomous_suggestions_without_extra_calls(tmp_path, follow_up):
    paper, packet, fixed, initial, final = material()
    paper = paper.model_copy(update={"origin": "llm_generated"})
    current = identity(paper, follow_up=follow_up)
    first = {**request("请核清独特资源对公司服务交付的约束？"), "element": "company_features"}
    second = {**request("请进一步核清公司有何独特经营约束？"), "element": "company_features"}
    other_element = {**second, "element": "operations_and_inputs"}
    initial["source_requests"] = [first, request()]
    final["source_requests"] = [first, second, deepcopy(second), other_element, request(), None]
    if follow_up:
        final["source_request_outcomes"] = [outcome(current, ids=("revenue",))]
    result, provider, receipts = invoke(paper, packet, [initial, {"repaired_facts": [fixed]}, final], current)
    assert len(provider.calls) == len(receipts) == 3
    assert result.quality_review.status == "completed"
    assert result.quality_review.findings[0].resolution == "corrected_pending_trust"
    pairs = [(r.element, r.question) for r in result.quality_review.source_requests]
    expected = [(r["element"], r["question"]) for r in (first, second, other_element)]
    if not follow_up:
        expected.insert(1, (request()["element"], request()["question"]))
    assert pairs == expected
    assert len({r.request_id for r in result.quality_review.source_requests}) == len(expected)
    for call in (provider.calls[0], provider.calls[-1]):
        assert "does not trigger a second" in call["instructions"]
        assert "autonomous company features" in call["instructions"]
    if follow_up:
        bound, = validated_source_request_outcomes(result)
        assert bound.judgment_request_id == provider.calls[-1]["request_id"]
        assert bound.supporting_fact_hashes == {"revenue": workpaper_fact_hash(facts(result)["revenue"])}
    saved = tmp_path / "suggestions.json"
    saved.write_text(result.model_dump_json(), encoding="utf-8")
    assert CompanyProfileWorkpaper.model_validate_json(saved.read_text()) == result


def test_follow_false_retains_new_initial_suggestion_alongside_strict_original_outcome():
    paper, packet = seed()
    current = identity(paper, follow_up=True)
    current[SOURCE_FOLLOW_UP_FLAG] = False
    suggestion = {**request("请核清报告中独特资产的使用限制？"), "element": "company_features"}
    initial = dict(reviewed_fact_ids=list(facts(paper)), findings=[],
        source_requests=[request(), suggestion], source_request_outcomes=[outcome(current)])
    result, provider, _ = invoke(paper, packet, [initial], current)
    assert len(provider.calls) == 1
    assert [r.question for r in result.quality_review.source_requests] == [suggestion["question"]]
    bound, = validated_source_request_outcomes(result)
    assert bound.judgment_request_id == provider.calls[0]["request_id"]
