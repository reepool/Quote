"""6.GS4 offline gateway recovery; saved failures never become model passes."""
import asyncio
from collections import Counter
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import time

import pytest

from research.company_profile.contracts import SemanticProviderError
from research.company_profile.gateway_provider import CommonGatewaySemanticProvider
from research.company_profile.workpaper import WorkpaperDraftResponse
from research.company_profile.workpaper_llm import (
    EXTRACTION_INSTRUCTIONS, GATEWAY_JSON_CONTRACT_FLAG, GATEWAY_JSON_OBJECT_CONTRACT,
    run_workpaper, workpaper_processing_identity,
)
from research.company_profile.workpaper_metric_format import (
    LOCAL_METRIC_PRESERVATION_POLICY, METRIC_FORMAT_FLAG,
)
from research.company_profile.workpaper_sections import build_section_packet, index_sections
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _draft, _report, _selection
from tests.unit.test_research.test_company_profile_6gk_metric_preservation import material
from tests.unit.test_utils.test_llm_gateway import _config, _response
from tests.unit.test_utils.test_llm_physical_budget import _budget, _client
from utils.llm.budget import LogicalRecoveryPolicy
from utils.llm.testing import ScriptedTransport


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GS4 uses scripted transport only")
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def _valid():
    packet = build_section_packet(_report(), PAGES, index_sections(PAGES), _selection(index_sections(PAGES)))
    return _draft(packet).model_dump(mode="json")


def _envelope(content, finish="stop"):
    response = _response(None, choices=[{"message": {"content": content}, "finish_reason": finish}])
    response["usage"] = {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
    return response


def _setup(responses, *, requests=3, recoveries=1, retries=1):
    transport = ScriptedTransport(responses)
    budget = _budget(
        deadline=time.monotonic() + 120, max_tokens=500_000, max_requests=requests,
        run_authorization="company_profile_workpaper_development.2026-11-11",
        recovery_policy=LogicalRecoveryPolicy(max_recoveries=recoveries, max_per_logical_request=recoveries),
    )
    config = _config(structured_output_mode="json_object", supported_structured_output_modes=["json_object"],
        max_schema_repair_attempts=1, max_retries=retries, timeout_seconds=120)
    client = _client(transport, budget, config)
    provider = CommonGatewaySemanticProvider(client=client, profile="test", max_output_tokens=12000, timeout_seconds=120)
    provider.offline_only = True
    return client, provider, transport, budget


def _extract(provider, *, contract=GATEWAY_JSON_OBJECT_CONTRACT):
    return provider.workpaper_request(
        request_id="6gs-offline:extract", purpose="extract_profile_workpaper", report=_report(),
        payload={"source_text": "受控工程输入，不是两家原年报的恢复运行。"},
        instructions=EXTRACTION_INSTRUCTIONS, response_model=WorkpaperDraftResponse,
        max_output_tokens=12000, timeout_seconds=120, local_format_recovery=True,
        **({"gateway_json_contract": contract} if contract is not None else {}),
    )


def _saved(symbol):
    root = os.environ.get("QUOTE_6GS_RECEIPT_ROOT")
    if not root:
        pytest.skip("set QUOTE_6GS_RECEIPT_ROOT for read-only original-response replay")
    tasks = {
        "601169.SH": ("profile-http-535527661f1c11e90d9c1fbeebf14253", "4e320f779b4b98a180c7a94eddc56bcad841b3008b07508f05c7591ead09ff5b"),
        "600755.SH": ("profile-http-d0885ac7208f975f3eeca6e1c3e71c9e", "1974e2d0e8a9fd8496a1e3fb80a3019873aca774bdfba7d6ae58558852e601a3"),
    }
    task, expected = tasks[symbol]
    path = Path(root) / "checkpoints" / "executions" / task / "receipts" / "002.json"
    original = path.read_bytes()
    response = json.loads(original)["response"]
    content = response["choices"][0]["message"]["content"]
    assert hashlib.sha256(content.encode()).hexdigest() == expected
    return response, path, hashlib.sha256(original).hexdigest()


@pytest.mark.parametrize("symbol", ["601169.SH", "600755.SH"])
@pytest.mark.parametrize("finish", ["length", "stop"])
def test_original_bad_content_reaches_existing_gateway_recovery(symbol, finish):
    response, path, original_hash = _saved(symbol)
    raw = response["choices"][0]["message"]["content"]
    response = deepcopy(response)
    # length preserves the real envelope; stop is a separate syntax-repair control.
    response["choices"][0]["finish_reason"] = finish
    if finish == "stop":
        response["stream_summary"]["finish_reason"] = finish
    client, provider, transport, budget = _setup([response, _envelope(json.dumps(_valid()))])
    try:
        result = _extract(provider)
        assert result["elements"]["scale_and_mix"]["facts"][0]["metrics"][0]["value"] == "100.00"
        assert len(transport.calls) == budget.snapshot()["physical_requests"] == 2
        first, second = [c["payload"] for c in transport.calls]
        assert first["response_format"] == {"type": "json_object"}
        assert '"type":"object"' in first["messages"][0]["content"]
        assert '"$defs"' not in first["messages"][0]["content"]
        if finish == "length":
            assert first == second  # Existing truncation retry uses the clean base payload.
            assert budget.snapshot()["attempts"][0]["error_code"] == "response_truncated"
        else:
            correction = json.loads(second["messages"][-1]["content"])
            assert correction["prior_response"] == raw
            assert "validation_error" in correction
        assert len(provider.workpaper_receipts) == 1
        assert provider.workpaper_receipts[0]["raw_content"] != raw
        assert hashlib.sha256(path.read_bytes()).hexdigest() == original_hash
    finally:
        asyncio.run(client.close())


def test_new_identity_runs_real_gateway_and_preserves_local_null_and_siblings():
    pages, _, draft = material("12.5%", "12.5%")
    before = deepcopy(draft)
    selection = _selection(index_sections(pages)).model_dump(mode="json")
    client, provider, transport, budget = _setup([
        _envelope(json.dumps(selection)), _envelope(json.dumps(draft)),
    ])
    identity = workpaper_processing_identity(real=False)
    identity[METRIC_FORMAT_FLAG] = LOCAL_METRIC_PRESERVATION_POLICY
    try:
        paper = run_workpaper(report=_report(), pages=pages, processing_identity=identity,
            provider=provider, work_id="6gs-controlled-null").workpaper
        fact = paper.elements.scale_and_mix.facts[0]
        assert fact.text == draft["elements"]["scale_and_mix"]["facts"][0]["text"]
        assert len(fact.metrics) == 6
        assert [m.value for m in fact.metrics[:5]] == ["100.00"] * 5
        assert fact.metrics[5].raw_value == "12.5%" and fact.metrics[5].value is None
        assert fact.metrics[5].source_unit == "%" and fact.metrics[5].uncertainty_reason
        assert paper.quality_review is None and paper.origin == "controlled_fixture"
        assert transport.calls[1]["payload"]["response_format"] == {"type": "json_object"}
        assert budget.snapshot()["physical_requests"] == 2 and draft == before
    finally:
        asyncio.run(client.close())


def test_legacy_identity_hash_and_text_failure_path_remain_distinct():
    old = workpaper_processing_identity(real=False, gateway_json_object=False)
    new = workpaper_processing_identity(real=False)
    assert {k: v for k, v in new.items() if k != GATEWAY_JSON_CONTRACT_FLAG} == old
    assert GATEWAY_JSON_CONTRACT_FLAG not in old
    assert hashlib.sha256(json.dumps(old, sort_keys=True).encode()).digest() != hashlib.sha256(json.dumps(new, sort_keys=True).encode()).digest()
    client, provider, transport, _ = _setup([_envelope('{"elements":', "length")])
    try:
        with pytest.raises(SemanticProviderError, match="gateway response violates"):
            _extract(provider, contract=None)
        assert len(transport.calls) == 1
        assert "response_format" not in transport.calls[0]["payload"]
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("contract", [None, GATEWAY_JSON_OBJECT_CONTRACT])
def test_valid_old_and_new_requests_keep_business_content(contract):
    client, provider, transport, _ = _setup([_envelope(json.dumps(_valid()))])
    try:
        assert _extract(provider, contract=contract)["elements"]["business_structure"]["facts"][0]["fact_id"] == "main"
        assert len(transport.calls) == 1
        assert ("response_format" in transport.calls[0]["payload"]) == (contract is not None)
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize("requests", [1, 4])
def test_persistent_bad_json_stops_at_original_physical_or_recovery_limit(requests):
    bad = _envelope('{"elements":', "length")
    client, provider, transport, budget = _setup([bad] * 6, requests=requests, retries=5)
    try:
        with pytest.raises(SemanticProviderError):
            _extract(provider)
        ledger = budget.snapshot()
        assert len(transport.calls) == ledger["physical_requests"] == min(requests, 2)
        counts = Counter(x["logical_request_id"] for x in ledger["attempts"])
        assert sum(n - 1 for n in counts.values()) <= 1
        if requests == 1:
            assert ledger["stopped_reason"] == "physical_request_token_context_or_cost_budget_exhausted"
            assert ledger["denied_request"]["remaining_requests"] == 0
        else:
            assert ledger["denied_request"]["reason"] == "logical_recovery_already_used"
        assert ledger["charged_tokens"] > 0
        assert not provider.workpaper_receipts  # Gateway never returned a valid draft.
    finally:
        asyncio.run(client.close())


def test_gateway_object_contract_does_not_accept_array_or_approve_business_fields():
    client, provider, transport, _ = _setup([
        _envelope("[]"), _envelope('{"elements": {}}'),
    ])
    try:
        with pytest.raises(SemanticProviderError):
            _extract(provider)
        assert len(transport.calls) == 2  # Array repaired by gateway; business schema rejected locally.
        assert not any(r["contract_status"] == "accepted" for r in provider.workpaper_receipts)
    finally:
        asyncio.run(client.close())
