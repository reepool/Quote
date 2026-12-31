"""6.GL v7 wiring/compatibility only; scripted replies prove no semantic improvement."""
import asyncio
from copy import deepcopy
import hashlib
import json

import pytest

from research.company_profile import workpaper_llm as llm
from research.company_profile.workpaper_review import review_workpaper
from tests.unit.test_research import test_company_profile_stage_bound_contract as gh


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GL B2 forbids real network/model calls")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def identity(guide=None, *, gateway_json_object=True):
    current = gh.identity()
    if not gateway_json_object:
        current.pop(llm.GATEWAY_JSON_CONTRACT_FLAG, None)
    if guide is not None:
        current["section_guide_version"] = guide
    return current


def exercise(guide=None, fault=None, *, gateway_json_object=True):
    pages, packet, replies = gh.v3_material()
    replies[3] = {"repaired_facts": replies[3]["narrative_facts"]}
    if fault is not None:
        candidate = deepcopy(replies[1]["elements"]["scale_and_mix"]["facts"][0])
        candidate["fact_id"] = "review-add:missing-role"
        metric = candidate["metrics"][0]
        if fault == "number":
            metric.update(raw_value="777.00", value="777.00")
        elif fault == "raw":
            metric["raw_value"] = "999.00"
        elif fault == "typed":
            metric["value"] = "not-a-decimal"
        elif fault == "evidence":
            candidate["evidence_ids"] = ["not-a-source"]
        elif fault == "period":
            metric["period"] = ""
        else:
            raise AssertionError(fault)
        replies[3]["repaired_facts"] = [candidate]
    original = deepcopy(replies)
    provider, _, transport, client, _ = gh.gateway([gh._response(r) for r in replies])
    current = identity(guide, gateway_json_object=gateway_json_object)
    try:
        extracted = llm.run_workpaper(report=gh._report(), pages=pages,
            processing_identity=current, provider=provider, work_id="6gl-consideration-controlled")
        reviewed, _ = review_workpaper(extracted.workpaper, packet=packet, provider=provider,
            work_id="6gl-consideration-controlled", identity=current)
        assert replies == original
        return extracted, reviewed, transport.calls
    finally:
        asyncio.run(client.close())


# Full provider payload fingerprints captured BEFORE the v7 source edits.
# Includes original messages, schemas and source-bearing user content, all five calls.
@pytest.mark.parametrize("guide,expected", [
    (None, [
        "b45ffd6637af0e458b7b22c3a160a9d56fbe486a4e0bd45d03d813eb5ab98024",
        "0708e912e25877b5722c4e0db5dfb3a06f08c3557fee66e7774cad3e957c9496",
        "526bca328d4b385b7e5810c6967c75f5bd2df71883cf883cf3f36f96d7b8bfa7",
        "d40bde23fc015d66cdce83ee3806c251ab1d6cb14eeab5852f70c429b7982052",
        "028151efb081dd6065c63700fb35b59d5f6aea4698c0f652e2eda04183255ba3",
    ]),
    (llm.EARNING_FIRST_SECTION_GUIDE_VERSION, [
        "09f4ecdf19694d4a4302ef74193470dee2fb46e8555cc012c642af9966c4e0c4",
        "f37c8773b1df195271945c9cabceb2416059e6d6e749168c8c0a8c77b781acdb",
        "be9b764819688163a139eba87c57c7f14928d6127a35a610324f1cbf44d2b2ca",
        "d40bde23fc015d66cdce83ee3806c251ab1d6cb14eeab5852f70c429b7982052",
        "028151efb081dd6065c63700fb35b59d5f6aea4698c0f652e2eda04183255ba3",
    ]),
])
def test_default_and_v6_provider_payloads_remain_byte_identical(guide, expected):
    _, reviewed, calls = exercise(guide, gateway_json_object=False)
    assert reviewed.quality_review.status == "completed"
    assert [hashlib.sha256(json.dumps(call["payload"], ensure_ascii=False,
        sort_keys=True).encode()).hexdigest() for call in calls] == expected


def test_explicit_v7_reaches_selection_and_all_four_semantic_wires_only():
    guide = llm.EARNING_CONSIDERATION_SECTION_GUIDE_VERSION
    extracted, reviewed, calls = exercise(guide)
    _, _, old_calls = exercise()
    assert identity()["section_guide_version"] == llm.STAGE_SECTION_GUIDE_VERSION
    assert extracted.workpaper.generation.section_guide_version == guide
    assert len(calls) == 5
    assert reviewed.quality_review.status == "completed"
    assert reviewed.elements.business_structure.facts == extracted.workpaper.elements.business_structure.facts
    assert reviewed.elements.revenue_model.facts[0].fact_id == "review-add:missing-role"
    assert reviewed.quality_review.findings[0].resolution == "corrected_pending_trust"
    assert [c.purpose for c in reviewed.quality_review.calls] == [
        "review_profile_workpaper", "repair_profile_workpaper", "verify_profile_workpaper_repair"]
    for index, (call, old_call) in enumerate(zip(calls, old_calls)):
        wire = deepcopy(call["payload"])
        messages = wire["messages"]
        assert messages[0]["content"].count(llm.EARNING_CONSIDERATION_INSTRUCTIONS) == 1
        assert llm.EARNING_FIRST_INSTRUCTIONS not in messages[0]["content"]
        messages[0]["content"] = messages[0]["content"].replace(
            "\n" + llm.EARNING_CONSIDERATION_INSTRUCTIONS, "")
        body = json.loads(messages[-1]["content"])
        old_body = json.loads(old_call["payload"]["messages"][-1]["content"])
        if index == 0:
            assert body["section_guide_version"] == guide
            assert body["reading_questions"] == list(llm.EARNING_CONSIDERATION_SECTION_GUIDE)
            body.update(section_guide_version=old_body["section_guide_version"],
                reading_questions=old_body["reading_questions"])
            # Keep the original serialization when comparing the remaining wire bytes.
            messages[-1]["content"] = old_call["payload"]["messages"][-1]["content"]
        else:
            assert body["source_text"] == old_body["source_text"]
        assert body == old_body
        assert wire == old_call["payload"]  # no new fields, schema or hard-contract changes
    assert "repair_targets" in json.loads(calls[3]["payload"]["messages"][-1]["content"])
    assert "Use each target_fact_id exactly once in repaired_facts" in calls[3]["payload"]["messages"][0]["content"]


def test_v7_navigation_keeps_compact_financial_children(monkeypatch):
    current = identity(llm.EARNING_CONSIDERATION_SECTION_GUIDE_VERSION)
    monkeypatch.setattr(gh, "identity", lambda: current)
    gh.test_heading_request_keeps_readable_financial_child_when_parent_is_oversized(True)


@pytest.mark.parametrize("fault", ["unknown", "duplicate", "no_final", "bad_final", "extra_lane"])
def test_v7_keeps_original_target_schema_and_own_final_guards(monkeypatch, fault):
    current = identity(llm.EARNING_CONSIDERATION_SECTION_GUIDE_VERSION)
    monkeypatch.setattr(gh, "identity", lambda: current)
    gh.test_new_repair_target_and_own_final_guards_stay_strict(fault)


@pytest.mark.parametrize("fault", ["number", "raw", "typed", "evidence", "period"])
def test_v7_does_not_promote_bad_source_or_typed_repair(fault):
    extracted, reviewed, calls = exercise(llm.EARNING_CONSIDERATION_SECTION_GUIDE_VERSION, fault)
    assert not reviewed.elements.revenue_model.facts
    assert reviewed.elements.business_structure.facts == extracted.workpaper.elements.business_structure.facts
    assert reviewed.quality_review.status == "completed_with_open_findings"
    assert reviewed.quality_review.findings[0].resolution == "repair_rejected"
    assert any("修订源检查隔离：review-add:missing-role" in note
        for note in reviewed.standardization_notes)
    assert len(calls) == 4  # invalid candidate cannot reach final verification
