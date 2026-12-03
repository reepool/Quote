"""6.GP default facts consumption; inline controls and offline provider transport."""
import asyncio
from copy import deepcopy

import pytest
from pydantic import ValidationError

from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    BUSINESS_ROLE_QUALITATIVE_CORE_POLICY,
    BUSINESS_ROLE_REVIEW_FLAG,
    BUSINESS_ROLE_REVIEW_POLICY,
    WORKPAPER_STAGE_PROMPT_VERSION,
    WorkpaperDraftResponse,
    bind_workpaper_draft,
    normalize_workpaper_draft,
)
from research.company_profile.workpaper_sections import build_section_packet, index_sections
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _draft, _report, _selection


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GP narrative default tests forbid real network/model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


def material():
    index = index_sections(PAGES)
    packet = build_section_packet(_report(), PAGES, index, _selection(index))
    raw = _draft(packet).model_dump(mode="json")
    for element in raw["elements"].values():
        element["narrative_facts"] = []
    core = raw["elements"]["business_structure"]
    core["narrative_facts"] = core.pop("facts")
    return raw, packet


def consume(raw, packet, *, policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY):
    normalized = normalize_workpaper_draft(raw, business_role_policy=policy,
        prompt_version=WORKPAPER_STAGE_PROMPT_VERSION)
    draft = WorkpaperDraftResponse.model_validate(normalized)
    return bind_workpaper_draft(draft, report=packet.report, reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin="controlled_fixture")


@pytest.mark.parametrize("explicit_empty", [False, True])
def test_omitted_or_explicit_empty_facts_retains_authored_narrative_and_independent_metric(explicit_empty):
    raw, packet = material()
    if explicit_empty:
        raw["elements"]["business_structure"]["facts"] = []
    before = deepcopy(raw)
    paper = consume(raw, packet)
    main, = paper.elements.business_structure.facts
    assert main.model_dump(mode="json") == before["elements"]["business_structure"]["narrative_facts"][0]
    assert main.text == "公司提供存贷款和结算服务。" and main.metrics == ()
    revenue, = paper.elements.scale_and_mix.facts
    assert revenue.fact_id == "revenue" and revenue.metrics[0].value == "100.00"
    assert "narrative_facts" not in paper.elements.business_structure.model_dump(mode="json")
    paper.validate_pages(PAGES)
    assert raw == before


@pytest.mark.parametrize("invalid_facts", [None, "not-an-array"])
def test_explicit_bad_facts_cannot_take_the_omitted_default(invalid_facts):
    raw, packet = material()
    raw["elements"]["business_structure"]["facts"] = invalid_facts
    before = deepcopy(raw)
    with pytest.raises(ValidationError) as error:
        consume(raw, packet)
    assert ("elements", "business_structure", "facts") in {e["loc"] for e in error.value.errors()}
    assert raw == before


def test_metric_bearing_narrative_is_locally_withheld_without_dropping_valid_siblings():
    raw, packet = material()
    bad = deepcopy(raw["elements"]["business_structure"]["narrative_facts"][0])
    bad.update(fact_id="bad-metric-narrative", metrics=deepcopy(raw["elements"]["scale_and_mix"]["facts"][0]["metrics"]))
    raw["elements"]["business_structure"]["narrative_facts"].append(bad)
    before = deepcopy(raw)
    paper = consume(raw, packet)
    assert [f.fact_id for f in paper.elements.business_structure.facts] == ["main"]
    assert [f.fact_id for f in paper.elements.scale_and_mix.facts] == ["revenue"]
    assert any("bad-metric-narrative" in note for note in paper.elements.business_structure.limitations)
    assert raw == before and raw["elements"]["business_structure"]["narrative_facts"][1]["metrics"]


@pytest.mark.parametrize("policy", [None, BUSINESS_ROLE_REVIEW_POLICY, BUSINESS_ROLE_QUALITATIVE_CORE_POLICY])
def test_old_policy_does_not_flatten_independent_narrative_wire(policy):
    raw, packet = material()
    before = deepcopy(raw)
    normalized = normalize_workpaper_draft(raw, business_role_policy=policy)
    assert "facts" not in normalized["elements"]["business_structure"]
    assert normalized["elements"]["business_structure"]["narrative_facts"] == before["elements"]["business_structure"]["narrative_facts"]
    with pytest.raises(ValidationError) as error:
        consume(raw, packet, policy=policy)
    assert any(e["loc"] == ("elements", "business_structure", "narrative_facts")
               and e["type"] == "extra_forbidden" for e in error.value.errors())
    assert raw == before


@pytest.mark.parametrize("bad_narrative", [False, True])
def test_common_gateway_consumes_omitted_facts_through_original_decoder_and_preserves_raw_receipt(bad_narrative):
    from tests.unit.test_research.test_company_profile_review_failures import gateway
    from tests.unit.test_utils.test_llm_gateway import _response

    raw, packet = material()
    if bad_narrative:
        bad = deepcopy(raw["elements"]["business_structure"]["narrative_facts"][0])
        bad.update(fact_id="bad-metric-narrative", metrics=deepcopy(raw["elements"]["scale_and_mix"]["facts"][0]["metrics"]))
        raw["elements"]["business_structure"]["narrative_facts"].append(bad)
    before = deepcopy(raw)
    provider, _, transport, client, _ = gateway([_response(raw)])
    try:
        result = provider.workpaper_request(request_id="6gp-narrative-default-consumption",
            purpose="extract_profile_workpaper", report=packet.report,
            payload={"report": packet.report.model_dump(mode="json"), "source_text": packet.model_text(),
                BUSINESS_ROLE_REVIEW_FLAG: BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
                "workpaper_prompt_version": WORKPAPER_STAGE_PROMPT_VERSION},
            instructions="Read the supplied source; this is an offline decoder regression.",
            response_model=WorkpaperDraftResponse, max_output_tokens=4000, timeout_seconds=20)
        draft = WorkpaperDraftResponse.model_validate(result)
        paper = bind_workpaper_draft(draft, report=packet.report, reading_scope=packet.reading_scope,
            evidence=packet.evidence, origin="controlled_fixture")
        assert [f.fact_id for f in paper.elements.business_structure.facts] == ["main"]
        assert paper.elements.business_structure.facts[0].text == "公司提供存贷款和结算服务。"
        assert paper.elements.scale_and_mix.facts[0].metrics[0].value == "100.00"
        assert bool(paper.elements.business_structure.limitations) == bad_narrative
        assert len(transport.calls) == len(provider.workpaper_receipts) == 1
        receipt, = provider.workpaper_receipts
        assert receipt["contract_status"] == "accepted" and receipt["finish_reason"] == "stop"
        assert receipt["response_payload"] == before
        assert "facts" not in receipt["response_payload"]["elements"]["business_structure"]
        assert raw == before
    finally:
        asyncio.run(client.close())
