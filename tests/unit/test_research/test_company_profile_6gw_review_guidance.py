"""6.GW direct review-guidance regression; controlled transport, no model quality claim."""
import json

import pytest

from research.company_profile import workpaper_llm as llm
from research.company_profile import workpaper_review as review
from tests.unit.test_research import test_company_profile_6gl_earning_consideration as fixture


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GW guidance regression forbids network/model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


def test_v10_review_repair_and_final_receive_existing_own_citation_guidance():
    # This fixture executes run_workpaper -> review_workpaper and replaces only
    # external transport replies; it records the actual outgoing provider wires.
    _, result, calls = fixture.exercise(llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION)
    assert result.quality_review.status == "completed"
    assert [call.purpose for call in result.quality_review.calls] == [
        "review_profile_workpaper", "repair_profile_workpaper", "verify_profile_workpaper_repair",
    ]
    assert len(calls) == 5  # selection, extraction, initial review, repair, own final
    assert result.elements.revenue_model.facts[0].fact_id == "review-add:missing-role"
    assert result.quality_review.findings[0].resolution == "corrected_pending_trust"

    stages = [
        (review.EVIDENCE_REVIEW_INSTRUCTIONS, "in that fact's OWN bound evidence_ids"),
        (review.EVIDENCE_REPAIR_INSTRUCTIONS, "to this candidate's OWN evidence_ids"),
        (review.EVIDENCE_VERIFY_INSTRUCTIONS, "against THIS candidate's OWN bound evidence_ids"),
    ]
    source_texts = []
    for call, (instructions, own_citation_clause) in zip(calls[2:], stages):
        messages = call["payload"]["messages"]
        system = "\n".join(message["content"] for message in messages if message["role"] == "system")
        assert system.count(instructions) == 1
        assert own_citation_clause in " ".join(system.split())
        source_texts.append(json.loads(messages[-1]["content"])["source_text"])
    assert source_texts[0] and source_texts == [source_texts[0]] * 3


def test_v9_existing_semantic_wires_still_inherit_v8_unchanged():
    # V9 changed selection guidance only; its complete semantic payloads keep
    # the existing V8 contract. Do not update the separate historical hashes.
    _, result, calls = fixture.exercise(llm.CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION)
    _, old_result, old_calls = fixture.exercise(llm.EVIDENCE_REVIEW_SECTION_GUIDE_VERSION)
    assert result.quality_review.status == old_result.quality_review.status == "completed"
    assert len(calls) == len(old_calls) == 5
    assert [call["payload"] for call in calls[1:]] == [call["payload"] for call in old_calls[1:]]
