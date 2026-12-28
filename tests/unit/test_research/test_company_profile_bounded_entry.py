"""Entry scope includes blocking source work; authorization precedes real calls."""

import json
import subprocess
import sys
import time

import pytest

from research.company_profile.bounded_entry import (
    digest,
    prepare_gateway,
    supervise,
    validate_binding,
)


def test_worker_failure_keeps_the_entry_receipt(tmp_path):
    from research.company_profile.bounded_entry import finish_worker

    def fail():
        raise RuntimeError("Event loop is closed")

    with pytest.raises(RuntimeError, match="Event loop is closed"):
        finish_worker(tmp_path, fail)
    receipt = json.loads((tmp_path / "entry-result.json").read_text())
    assert receipt["status"] == "failed"
    assert receipt["error_type"] == "RuntimeError"
    assert "Event loop is closed" in receipt["error"]


def test_whole_entry_deadline_kills_blocking_worker_and_its_child(tmp_path):
    child_pid = tmp_path / "child.pid"
    code = (
        "import subprocess,sys,time; from pathlib import Path; "
        "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
        f"Path({str(child_pid)!r}).write_text(str(p.pid)); time.sleep(60)"
    )
    started = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        supervise(
            [sys.executable, "-c", code],
            deadline=started + 0.5,
            log_path=tmp_path / "entry.log",
        )
    assert time.monotonic() - started < 3
    # A killed descendant may remain a zombie until the container reaps it.
    from pathlib import Path

    state = Path(f"/proc/{int(child_pid.read_text())}/stat")
    if state.exists():
        assert state.read_text().split()[2] in {"Z", "X"}


def test_real_binding_requires_price_feasibility_and_exact_A_authorization(tmp_path):
    source = tmp_path / "source.pdf"
    source.write_bytes(b"offline source")
    binding = {
        "file_hashes": {},
        "asset": {"archive_path": str(source), "content_hash": digest(source)},
        "max_elapsed_seconds": 900,
    }
    validate_binding(binding, real=False, authorization={}, binding_hash="frozen")
    with pytest.raises(ValueError, match="authorization"):
        validate_binding(binding, real=True, authorization={}, binding_hash="frozen")
    authorization = {
        "status": "authorized",
        "binding_sha256": "frozen",
        "document_version": digest(source),
        "attempt": "first",
        "approval_reference": "unit-test-only",
    }
    with pytest.raises(ValueError, match="price/context"):
        validate_binding(
            binding, real=True, authorization=authorization, binding_hash="frozen"
        )
    binding.update(price={"basis": "synthetic"}, resource_feasibility_passed=True)
    validate_binding(
        binding, real=True, authorization=authorization, binding_hash="frozen"
    )
    authorization["binding_sha256"] = "stale"
    with pytest.raises(ValueError, match="authorization"):
        validate_binding(
            binding, real=True, authorization=authorization, binding_hash="frozen"
        )


def test_changed_code_cannot_use_frozen_execution_binding(tmp_path):
    source = tmp_path / "source"
    source.write_bytes(b"v1")
    binding = {"file_hashes": {str(source): digest(source)}}
    source.write_bytes(b"v2")
    with pytest.raises(ValueError, match="changed"):
        validate_binding(binding, real=False, authorization={}, binding_hash="test")


@pytest.fixture
def pool_binding():
    from dataclasses import asdict

    from tests.unit.test_utils.test_llm_routed_client import _config

    config = _config(timeout_seconds=10, attempt_timeout_seconds=5)
    binding = {
        "profile": "semantic",
        "pool": "semantic-pool",
        "route_fingerprint": config.route_fingerprint("semantic"),
        "fallback_allowed": True,
        "sources": [
            {
                "profile": p.name,
                "model": p.model,
                "provider_resource": config.resource_for_profile(p).name,
                "price": {
                    "input_cny_per_million": "1",
                    "output_cny_per_million": "2",
                    "basis": "synthetic unit test only",
                    "context_tokens": 120_000,
                },
            }
            for p in config.concrete_profiles_for("semantic")
        ],
    }
    return binding, asdict(config)


def test_bounded_pool_keeps_failover_and_charges_both_physical_sources(pool_binding):
    import asyncio

    from tests.unit.test_utils.test_llm_physical_budget import _client
    from tests.unit.test_utils.test_llm_routed_client import _request
    from utils.llm import LlmTransientTransportError
    from utils.llm.budget import LlmRunBudget
    from utils.llm.testing import ScriptedTransport

    binding, raw = pool_binding
    config, prices = prepare_gateway(binding, raw, real=True)
    assert config.route_fingerprint("semantic") == binding["route_fingerprint"]
    budget = LlmRunBudget(deadline=time.monotonic() + 10, prices=prices)
    transport = ScriptedTransport(
        [
            LlmTransientTransportError("offline failure"),
            {"data": {"choices": [{"message": {"content": '{"label":"ok"}'}}]}},
        ]
    )
    asyncio.run(
        _client(transport, budget, config).complete(_request(max_output_tokens=100))
    )
    attempts = budget.snapshot()["attempts"]
    assert len(transport.calls) == len(attempts) == 2
    assert {a["provider_resource"] for a in attempts} == {
        s["provider_resource"] for s in binding["sources"]
    }
    assert attempts[0]["usage_status"] == "unknown_reserved"


@pytest.mark.parametrize(
    "change", ["weight", "model", "resource", "missing_source", "fallback"]
)
def test_pool_binding_rejects_route_or_source_drift_before_client(pool_binding, change):
    binding, raw = pool_binding
    if change == "weight":
        raw["pools"]["semantic-pool"]["members"][0]["weight"] += 1
    elif change == "model":
        raw["profiles"]["semantic__grok"]["model"] = "other-model"
    elif change == "resource":
        binding["sources"][0]["provider_resource"] = "other-resource"
    elif change == "missing_source":
        binding["sources"].pop()
    else:
        binding["fallback_allowed"] = False
    with pytest.raises(ValueError, match="binding mismatch"):
        prepare_gateway(binding, raw, real=False)


def test_deepseek_process_uses_documented_max_tokens_only(pool_binding):
    import asyncio

    from tests.unit.test_utils.test_llm_physical_budget import _client
    from tests.unit.test_utils.test_llm_routed_client import _request
    from utils.llm import LlmConfig
    from utils.llm.budget import LlmRunBudget
    from utils.llm.testing import ScriptedTransport

    binding, raw = pool_binding
    raw["provider_resources"]["deepseek"] = {
        **raw["provider_resources"]["grok-resource"],
        "quota_bucket": "deepseek",
    }
    raw["profiles"]["semantic__deepseek"] = {
        **raw["profiles"]["semantic__grok"],
        "name": "semantic__deepseek",
        "source_label": "deepseek:deepseek-flash",
        "model": "deepseek-flash",
        "provider_resource": "deepseek",
        "max_output_tokens_field": "max_completion_tokens",
    }
    raw["profiles"]["semantic__deepseek_other"] = {
        **raw["profiles"]["semantic__grok"],
        "name": "semantic__deepseek_other",
        "source_label": "deepseek:other",
        "model": "deepseek-flash",
        "provider_resource": "deepseek",
        "max_output_tokens_field": "max_completion_tokens",
    }
    raw["profiles"]["semantic__alias"] = {
        **raw["profiles"]["semantic__grok"],
        "name": "semantic__alias",
        "source_label": "pipio:deepseek-flash",
        "model": "deepseek-flash",
        "provider_resource": "grok-resource",
        "max_output_tokens_field": "max_completion_tokens",
    }
    binding["task_route_labels"] = ["deepseek:deepseek-flash"]
    binding["task_route_first_only"] = True
    binding["sources"] = [
        {
            "profile": "semantic__deepseek",
            "model": "deepseek-flash",
            "provider_resource": "deepseek",
            "price": binding["sources"][0]["price"],
        }
    ]
    raw["pools"]["semantic-pool"]["members"] = [
        {
            "source_label": "deepseek:deepseek-flash",
            "weight": 1,
            "profiles": {"semantic": "semantic__deepseek"},
        }
    ]
    binding["route_fingerprint"] = LlmConfig.from_mapping(raw).route_fingerprint("semantic")
    config, prices = prepare_gateway(binding, raw, real=False)
    assert config.profiles["semantic__deepseek"].max_output_tokens_field == "max_tokens"
    assert config.profiles["semantic__deepseek"].disable_thinking is True
    assert config.profiles["semantic__alias"].max_output_tokens_field == "max_completion_tokens"
    assert config.profiles["semantic__alias"].disable_thinking is False
    assert config.profiles["semantic__deepseek_other"].disable_thinking is False
    budget = LlmRunBudget(deadline=time.monotonic() + 10, prices=prices)
    transport = ScriptedTransport(
        [{"data": {"choices": [{"message": {"content": '{"label":"ok"}'}, "finish_reason": "stop"}]}}]
    )
    asyncio.run(
        _client(transport, budget, config).complete(_request(max_output_tokens=100))
    )
    sent = transport.calls[0]["payload"]
    assert sent["max_tokens"] == 100
    assert sent["thinking"] == {"type": "disabled"}
    assert "max_completion_tokens" not in sent
    from research.company_profile.bounded_entry import _meter_profile

    meter = _meter_profile(config, binding)
    assert meter["disable_thinking"] is True
    from research.company_profile.contracts import ReportSemanticRequestV3
    from research.company_profile.reading_budget import _meter_payload
    from research.company_profile.stage5_provider import CommonGatewaySemanticProvider
    from tests.unit.test_research.test_company_profile_llm_led import _report

    report = _report()
    staged = ScriptedTransport(
        [
            {"data": {"choices": [{"message": {"content": "{}"}, "finish_reason": "stop"}]}}
        ] * 3
    )
    provider = CommonGatewaySemanticProvider(
        client=_client(staged, budget, config),
        profile="semantic",
        max_output_tokens=4000,
        timeout_seconds=30,
    )
    for purpose, scope, output in (
        ("source_inventory", "page_map", 1000),
        ("source_inventory", "full_context", 4000),
        ("synthesize_views", "full_context", 2500),
    ):
        reading = ReportSemanticRequestV3(
            request_id=f"mode-{purpose}-{scope}",
            purpose=purpose,
            report=report,
            processing_identity={"chapter_select": True, "meter_profile": meter},
            source_pages=({"page": 9, "text": "公司主营业务。", "readable": True},),
            source_scope=scope,
            max_output_tokens=output,
            timeout_seconds=30,
        )
        try:
            provider.interpret(reading)
        except Exception:
            pass
        wire = staged.calls[-1]["payload"]
        assert wire["thinking"] == {"type": "disabled"}
        assert wire["max_tokens"] == output
        assert wire == _meter_payload(reading, meter)


def test_length_finish_is_not_a_complete_reading():
    from research.company_profile.contracts import (
        ReportSemanticRequestV3,
        SemanticProviderError,
    )
    from research.company_profile.stage5_provider import CommonGatewaySemanticProvider
    from tests.unit.test_research.test_company_profile_llm_led import _report
    from utils.llm.models import LlmResponse

    report = _report()
    request = ReportSemanticRequestV3(
        request_id="length-1",
        purpose="source_inventory",
        report=report,
        processing_identity={"execution_mode": "offline_fake", "chapter_select": True},
        source_pages=({"page": 9, "text": "公司主营造纸。", "readable": True},),
        source_scope="full_context",
        max_output_tokens=4000,
        timeout_seconds=30,
    )

    class _Client:
        def __init__(self):
            self.requests = []

        async def complete(self, gateway_request):
            self.requests.append(gateway_request)
            return LlmResponse(
                status="ok",
                raw_content="{}",
                data={
                    "schema_version": "company_profile_report_response.v3",
                    "request_id": request.request_id,
                    "purpose": "source_inventory",
                    "requested_pages": [],
                    "source_conditions": [],
                },
                finish_reason="length",
                usage=None,
                request_id="gateway-1",
                provider_request_id=None,
                request_hash="a" * 64,
                response_hash="b" * 64,
                schema_name=gateway_request.schema_name,
                schema_version=gateway_request.schema_version,
                structured_output_mode="json_object",
                latency_ms=1,
                attempt_count=1,
                provider="deepseek",
                model="deepseek-flash",
                selected_profile="semantic_extraction__deepseek",
                source_label="deepseek:deepseek-flash",
                failover_count=0,
                attempts=(),
                warnings=(),
            )

    provider = CommonGatewaySemanticProvider(
        client=_Client(),
        profile="semantic_extraction",
        max_output_tokens=4000,
        timeout_seconds=30,
    )
    with pytest.raises(SemanticProviderError, match="finish_reason=length"):
        provider.interpret(request)


def test_task_route_first_only_binds_the_preferred_source_alone(pool_binding):
    binding, raw = pool_binding
    labels = [member["source_label"] for member in raw["pools"]["semantic-pool"]["members"]]
    binding["task_route_labels"] = labels
    binding["task_route_first_only"] = True
    config, _prices = prepare_gateway(binding, raw, real=False)
    pool = config.pools["semantic-pool"]
    assert [member.source_label for member in pool.members] == [labels[0]]


def test_same_source_retry_override_does_not_change_route_fingerprint(pool_binding):
    binding, raw = pool_binding
    fingerprint = binding["route_fingerprint"]
    binding["same_source_max_retries"] = 0
    config, _prices = prepare_gateway(binding, raw, real=False)
    assert config.route_fingerprint("semantic") == fingerprint
    assert {profile.max_retries for profile in config.profiles.values()} == {0}


def test_unpriced_pool_member_blocks_real_preparation_but_not_offline(pool_binding):
    binding, raw = pool_binding
    binding["sources"][1]["price"] = None
    with pytest.raises(ValueError, match="every physical source"):
        prepare_gateway(binding, raw, real=True)
    _, prices = prepare_gateway(binding, raw, real=False)
    assert len(prices) == 2
    assert all("OFFLINE SYNTHETIC" in p.basis for p in prices.values())


def test_existing_direct_binding_still_excludes_pool_routes(pool_binding):
    binding, raw = pool_binding
    direct = {**binding["sources"][0], "fallback_allowed": False}
    config, prices = prepare_gateway(direct, raw, real=False)
    assert not config.routes and not config.pools
    assert list(config.profiles) == [direct["profile"]]
    assert list(prices) == [(direct["provider_resource"], direct["model"])]


def test_e1_budget_stops_at_the_authorized_physical_cap():
    import time

    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget
    from utils.llm.errors import LlmDeadlineExceededError

    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=240_000,
            max_requests=24,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("an unauthorized 240000 ledger was accepted")
    budget = LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=240_000,
        max_requests=1,
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_e1.2026-10-20",
    )
    payload = {"messages": [{"role": "user", "content": "测"}], "max_tokens": 8}
    assert (
        budget.reserve(
            resource="offline",
            model="offline",
            profile="semantic_extraction",
            payload=payload,
            request_id="first",
            attempt=1,
        )
        == 0
    )
    try:
        budget.reserve(
            resource="offline",
            model="offline",
            profile="semantic_extraction",
            payload=payload,
            request_id="second",
            attempt=1,
        )
    except LlmDeadlineExceededError as exc:
        assert "budget_exhausted" in str(exc)
    else:
        raise AssertionError("the authorized window accepted a request past its cap")


def test_e2_budget_is_separate_from_the_e1_authorization():
    import time
    from decimal import Decimal

    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget

    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=180_000,
            max_requests=20,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("an unauthorized 180000 ledger was accepted")
    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=180_000,
            max_requests=20,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization="company_profile_e1.2026-10-20",
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("the E1 marker unlocked the E2 window")
    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=240_000,
            max_requests=24,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization="company_profile_e2.2026-10-20",
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("the E2 marker unlocked the E1 window")
    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=180_000,
        max_requests=20,
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_e2.2026-10-20",
    )
    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=400_000,
        max_requests=40,
        max_cost_cny=Decimal(50),
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_company_core.2026-10-21",
    )
    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=300_000,
            max_requests=32,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization="company_profile_e1.2026-10-20",
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("the E1 marker unlocked the company-core window")


def test_an_oversized_payload_does_not_stop_the_remaining_ledger():
    import time

    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget
    from utils.llm.errors import LlmDeadlineExceededError

    budget = LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=100_000,
        max_requests=4,
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_company_evidence.2026-10-22",
    )
    huge = "甲" * 60_000
    try:
        budget.reserve(
            resource="grok",
            model="grok",
            profile="semantic",
            payload={"model": "grok", "max_tokens": 16, "messages": [{"content": huge}]},
            request_id="too-big",
            attempt=1,
            logical_request_id="logical-big",
            source_label="grok",
        )
    except LlmDeadlineExceededError as exc:
        assert str(exc) == "payload_not_admitted"
    else:
        raise AssertionError("a payload over 60000 bytes was admitted")
    assert budget._stopped is None
    ticket = budget.reserve(
        resource="grok",
        model="grok",
        profile="semantic",
        payload={"model": "grok", "max_tokens": 16},
        request_id="still-legal",
        attempt=1,
        logical_request_id="logical-small",
        source_label="grok",
    )
    assert ticket == 0


def test_window1_verified_claim_reloads_and_empty_query_does_not_clear_it():
    import json
    from pathlib import Path

    from research.company_profile.bounded_entry import logical_recovery_count
    from research.company_profile.contracts import ReportViewClaim

    query = json.loads(
        Path(
            "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-g2-evidence/window1-query.json"
        ).read_text()
    )
    claim = next(
        item
        for view in query["profiles"][0]["three_views"]["views"].values()
        for item in view["claims"]
        if item["review_state"] == "verified"
    )
    loaded = ReportViewClaim.model_validate_json(
        json.dumps({key: value for key, value in claim.items() if key != "review_state"})
    )
    assert loaded.status == "observed"
    budget = json.loads(
        Path(
            "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-g2-evidence/window1-budget-final.json"
        ).read_text()
    )
    assert logical_recovery_count(budget["attempts"]) == 2
    from research.company_profile.bounded_entry import company_window_limits

    binding = {"run_authorization": "company_profile_g2.2026-10-20"}
    try:
        company_window_limits({"run_authorization": "company_profile_e1.2026-10-20"}, {})
    except ValueError as exc:
        assert str(exc) == "g2_authorization_required"
    else:
        raise AssertionError("another authorization opened the G2 company task")
    tokens, requests = company_window_limits(binding, {"charged_tokens": 150000, "physical_requests": 20, "windows_used": 1})
    assert tokens == 90000
    assert requests == 12
    try:
        company_window_limits(binding, {"windows_used": 2})
    except ValueError as exc:
        assert str(exc) == "g2_company_window_cap"
    else:
        raise AssertionError("a third window was admitted")


def test_f1_authorization_is_required_for_the_candidate_window():
    import time

    from research.company_profile.bounded_entry import assert_f1_candidate_window
    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget

    window = {
        "accepted_candidate_query": "query.json",
        "max_tokens": 90_000,
        "max_physical_requests": 13,
        "max_elapsed_seconds": 900,
    }
    for auth in (None, "company_profile_e1.2026-10-20", "company_profile_e2.2026-10-20"):
        try:
            assert_f1_candidate_window({**window, "run_authorization": auth})
        except ValueError as exc:
            assert str(exc) == "f1_authorization_required"
        else:
            raise AssertionError(auth)
    assert_f1_candidate_window(
        {**window, "run_authorization": "company_profile_f1.2026-10-20"}
    )
    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=90_000,
        max_requests=13,
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_f1.2026-10-20",
    )
    try:
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=180_000,
            max_requests=20,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization="company_profile_f1.2026-10-20",
        )
    except ValueError as exc:
        assert str(exc) == "invalid bounded run limits"
    else:
        raise AssertionError("F1 opened the E2 window")


def test_layered_entry_refuses_old_semantic_receipts():
    from research.company_profile.bounded_entry import (
        refuse_layered_semantic_continuation,
    )

    binding = {"reading_strategy": "layered_v3", "continuation_checkpoint": "old.json"}
    try:
        refuse_layered_semantic_continuation(binding)
    except ValueError as exc:
        assert str(exc) == "layered_v3_refuses_semantic_continuation"
    else:
        raise AssertionError("old semantic continuation was admitted")
    refuse_layered_semantic_continuation({"reading_strategy": "layered_v3"})


def test_direct_chain_entry_completes_and_keeps_a_verified_package():
    """Current chapter entry, network replaced. Not a company score.

    v8 order: locate selected chapters, read the necessary body and
    continuation, then draft. A later unread continuation still blocks.
    """
    import hashlib
    import json
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S16_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "b1-pool-direct1-binding.json").read_text())
    source["file_hashes"]["research/company_profile/direct_reading.py"] = ""
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }

    def run(protocol: str, folder: str) -> dict:
        run_root = root / "data/QuoteBak" / folder
        if run_root.exists():
            shutil.rmtree(run_root)
        binding = dict(source)
        binding["offline_protocol"] = protocol
        binding["chapter_select"] = True
        binding["run_authorization"] = S16_AUTHORIZATION
        binding["max_elapsed_seconds"] = 400
        binding["max_tokens"] = 120_000
        binding["max_physical_requests"] = 16
        binding["max_recoveries"] = 2
        for retired in (
            "accepted_navigation_query",
            "accepted_source_query",
            "accepted_draft_query",
            "accepted_candidate_query",
            "navigation_query",
            "continuation_checkpoint",
        ):
            binding.pop(retired, None)
        path = root / "data/QuoteBak" / f"{folder}-binding.json"
        path.write_text(json.dumps(binding, ensure_ascii=False))
        import sys

        argv = sys.argv
        sys.argv = [
            "bounded_entry",
            "--binding",
            str(path),
            "--run-root",
            str(run_root),
        ]
        try:
            assert main() == 0
        finally:
            sys.argv = argv
        query = json.loads((run_root / "query.json").read_text())
        exported = json.loads((run_root / "export.json").read_text())
        reloaded = CompanyProfileReadService(run_root / "output").query(
            (binding["asset"]["instrument_id"],)
        )
        assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
        return query

    success = run("direct_chain_v1", "s16-chapter-success")
    profile = success["profiles"][0]["three_views"]
    claims = [
        claim
        for view in profile["views"].values()
        for claim in view["claims"]
        if claim["status"] == "observed"
    ]
    assert success["delivered"] == 1
    assert claims
    for view in profile["views"].values():
        view_ids = [claim["claim_id"] for claim in view.get("claims") or []]
        assert len(view_ids) == len(set(view_ids))
    work_path = next(
        (root / "data/QuoteBak/s16-chapter-success/output").rglob("bp-work-*.json")
    )
    stored = json.loads(work_path.read_text())
    interpretation = stored.get("report_interpretation") or stored
    assert interpretation.get("processing_identity", {}).get("chapter_select") is True
    stored_ids = [claim["claim_id"] for claim in interpretation.get("claims") or []]
    assert stored_ids and len(stored_ids) == len(set(stored_ids))
    assert profile["draft_complete"] is True
    assert profile["real_semantic_complete"] is False
    assert all(
        profile["views"][name]["claims"]
        for name in (
            "company_profile",
            "product_exposure",
            "supply_chain_position",
        )
    )
    assert not any(gap.startswith("necessary_unread:") for gap in profile["gaps"])
    kinds = [
        "page_map" if item.get("source_scope") == "page_map" else item.get("purpose")
        for item in profile["call_receipts"]
        if item.get("physical_request", True)
    ]
    assert "page_map" in kinds
    assert "source_inventory" in kinds
    assert "synthesize_views" in kinds and "verify_views" in kinds
    assert kinds.index("page_map") < kinds.index("source_inventory")
    assert kinds.index("source_inventory") < kinds.index("synthesize_views")
    assert kinds.index("synthesize_views") < max(
        index for index, kind in enumerate(kinds) if kind == "verify_views"
    )
    body_pages = [
        page
        for item in profile["call_receipts"]
        if item.get("source_scope") == "full_context" and item.get("physical_request", True)
        for page in item.get("source_pages") or []
    ]
    assert len(set(body_pages)) >= 2
    coverage = next(iter(profile["views"].values())).get("checked_pages") or []
    assert any(item.get("status") == "not_read" for item in coverage)
    assert any(item.get("status") == "read" for item in coverage)

    failed = run("direct_chain_fail_v1", "s16-chapter-fail")
    failed_profile = failed["profiles"][0]["three_views"]
    kept = [
        claim
        for view in failed_profile["views"].values()
        for claim in view["claims"]
        if claim["status"] == "observed"
    ]
    assert failed["delivered"] == 1
    assert kept
    assert failed_profile["draft_complete"] is False
    for view in failed_profile["views"].values():
        failed_ids = [claim["claim_id"] for claim in view.get("claims") or []]
        assert len(failed_ids) == len(set(failed_ids))
    assert any(
        gap.startswith("direct_core_package_stopped:")
        or gap.startswith("necessary_unread:")
        or gap.startswith("direct_core_gap_check_stopped:")
        or gap.startswith("claim_not_verified:")
        or gap.startswith("core_dimension_missing:")
        or gap.startswith("view_not_substantive:")
        for gap in failed_profile["gaps"]
    )
    stages = json.loads(
        (root / "data/QuoteBak/s16-chapter-success/entry-stages.json").read_text()
    )
    transport = json.loads(
        (root / "data/QuoteBak/s16-chapter-success/offline-transport.json").read_text()
    )
    budget = json.loads(
        (root / "data/QuoteBak/s16-chapter-success/budget-final.json").read_text()
    )
    assert stages["transport_sends"] == budget["physical_requests"]
    assert stages["transport_sends"] == len(transport["requests"])
    assert budget["charged_tokens"] == 120 * budget["physical_requests"]
    assert stages["execute_done"] > stages["execute_start"]
    assert stages["pages_loaded"] >= stages["client_ready"]


def test_s16_authorization_binds_paper_and_bank_windows(tmp_path):
    from research.company_profile.bounded_entry import S16_AUTHORIZATION

    source = tmp_path / "source.pdf"
    source.write_bytes(b"offline source")
    binding = {
        "file_hashes": {},
        "asset": {"archive_path": str(source), "content_hash": digest(source)},
        "run_authorization": S16_AUTHORIZATION,
        "max_elapsed_seconds": 1200,
        "max_tokens": 160_000,
        "max_physical_requests": 16,
        "max_recoveries": 2,
    }
    validate_binding(binding, real=False, authorization={}, binding_hash="frozen")
    binding.update(
        max_elapsed_seconds=1800,
        max_tokens=240_000,
        max_physical_requests=24,
        max_recoveries=3,
    )
    validate_binding(binding, real=False, authorization={}, binding_hash="frozen")
    binding["max_elapsed_seconds"] = 1801
    with pytest.raises(ValueError, match="entry deadline exceeds the card"):
        validate_binding(binding, real=False, authorization={}, binding_hash="frozen")
    binding.update(max_elapsed_seconds=1200, max_tokens=400_001, max_recoveries=3)
    with pytest.raises(ValueError, match="entry deadline exceeds the card"):
        validate_binding(binding, real=False, authorization={}, binding_hash="frozen")
    sneak = {
        "file_hashes": {},
        "asset": {"archive_path": str(source), "content_hash": digest(source)},
        "max_elapsed_seconds": 1200,
    }
    with pytest.raises(ValueError, match="entry deadline exceeds the card"):
        validate_binding(sneak, real=False, authorization={}, binding_hash="frozen")
    from decimal import Decimal

    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget

    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=160_000,
        max_requests=16,
        max_cost_cny=Decimal(20),
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization=S16_AUTHORIZATION,
    )
    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=240_000,
        max_requests=24,
        max_cost_cny=Decimal(20),
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization=S16_AUTHORIZATION,
    )
    with pytest.raises(ValueError, match="invalid bounded run limits"):
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=400_001,
            max_requests=24,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization=S16_AUTHORIZATION,
        )


def test_s17_authorization_binds_continuation_windows(tmp_path):
    from research.company_profile.bounded_entry import S17_AUTHORIZATION

    source = tmp_path / "source.pdf"
    source.write_bytes(b"offline source")
    paper = {
        "file_hashes": {},
        "asset": {"archive_path": str(source), "content_hash": digest(source)},
        "run_authorization": S17_AUTHORIZATION,
        "max_elapsed_seconds": 400,
        "max_tokens": 35_000,
        "max_physical_requests": 6,
        "max_recoveries": 1,
    }
    validate_binding(paper, real=False, authorization={}, binding_hash="frozen")
    bank = dict(
        paper,
        max_elapsed_seconds=900,
        max_tokens=80_000,
        max_physical_requests=14,
        max_recoveries=2,
    )
    validate_binding(bank, real=False, authorization={}, binding_hash="frozen")
    over = dict(bank, max_elapsed_seconds=1301)
    with pytest.raises(ValueError, match="entry deadline exceeds the card"):
        validate_binding(over, real=False, authorization={}, binding_hash="frozen")
    from decimal import Decimal

    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget

    LlmRunBudget(
        deadline=time.monotonic() + 30,
        prices={},
        max_tokens=80_000,
        max_requests=14,
        max_cost_cny=Decimal(20),
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization=S17_AUTHORIZATION,
    )
    with pytest.raises(ValueError, match="invalid bounded run limits"):
        LlmRunBudget(
            deadline=time.monotonic() + 30,
            prices={},
            max_tokens=115_001,
            max_requests=14,
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            run_authorization=S17_AUTHORIZATION,
        )


def test_admission_wait_exhausts_business_deadline_without_a_send():
    """The 120s entry error is budget-wrapped admission wait, not local persist."""
    import asyncio

    from tests.unit.test_utils.test_llm_gateway import _config, _request, _response
    from utils.llm import LlmClient, LlmDeadlineExceededError
    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget
    from utils.llm.orchestration import (
        LlmPoolCoordinatorRegistry,
        ProviderCoordinatorRegistry,
    )
    from utils.llm.rate_limit import ProfileLimiterRegistry
    from utils.llm.testing import ScriptedTransport

    shared_limiters = ProfileLimiterRegistry()
    config = _config(max_concurrency=1, timeout_seconds=8, queue_timeout_seconds=8)
    holder_started = asyncio.Event()

    class HoldingTransport(ScriptedTransport):
        async def send(self, *args, **kwargs):
            holder_started.set()
            await asyncio.sleep(3)
            return await super().send(*args, **kwargs)

    async def hold_slot():
        client = LlmClient(
            config,
            transport=HoldingTransport([_response({"label": "hold", "score": 1})]),
            environment={"TEST_LLM_KEY": "fake"},
            limiter_registry=shared_limiters,
            provider_coordinator_registry=ProviderCoordinatorRegistry(),
            pool_coordinator_registry=LlmPoolCoordinatorRegistry(),
        )
        await client.complete(_request())

    async def waiter():
        await holder_started.wait()
        started = time.monotonic()
        budget = LlmRunBudget(
            deadline=started + 1.2,
            prices={},
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        )
        client = LlmClient(
            config,
            transport=ScriptedTransport([_response({"label": "late", "score": 1})]),
            environment={"TEST_LLM_KEY": "fake"},
            physical_budget=budget,
            limiter_registry=shared_limiters,
            provider_coordinator_registry=ProviderCoordinatorRegistry(),
            pool_coordinator_registry=LlmPoolCoordinatorRegistry(),
        )
        with pytest.raises(LlmDeadlineExceededError, match="business entry"):
            await client.complete(_request())
        assert time.monotonic() - started < 2.5
        assert budget.snapshot()["physical_requests"] == 0

    async def isolated_send():
        budget = LlmRunBudget(
            deadline=time.monotonic() + 2,
            prices={},
            billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        )
        client = LlmClient(
            config,
            transport=ScriptedTransport([_response({"label": "ok", "score": 1})]),
            environment={"TEST_LLM_KEY": "fake"},
            physical_budget=budget,
            limiter_registry=ProfileLimiterRegistry(),
            provider_coordinator_registry=ProviderCoordinatorRegistry(),
            pool_coordinator_registry=LlmPoolCoordinatorRegistry(),
        )
        await client.complete(_request(max_output_tokens=100))
        assert budget.snapshot()["physical_requests"] == 1

    async def together():
        await asyncio.gather(hold_slot(), waiter())

    asyncio.run(together())
    asyncio.run(isolated_send())


def test_s17w2_disk_entry_sends_unread_role_body_and_keeps_eight_claims():
    """S17w2 checkpoint through the real entry. Transport only is replaced."""
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s17w2-binding.json").read_text())
    source["offline_protocol"] = "gap_loop_v1"
    source["max_elapsed_seconds"] = 295
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s18-paper-gap-loop"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s18-paper-gap-loop-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = [
        "bounded_entry",
        "--binding",
        str(path),
        "--run-root",
        str(run_root),
    ]
    try:
        code = main()
    finally:
        sys.argv = argv
    stages = json.loads((run_root / "entry-stages.json").read_text())
    transport = json.loads((run_root / "offline-transport.json").read_text())
    sent_pages = [
        int(page)
        for item in transport.get("requests") or []
        for page in item.get("pages") or []
    ]
    if code != 0:
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(
            "entry failed before query: "
            f"code={code} error={result.get('error')} "
            f"sent_pages={sorted(set(sent_pages))} "
            f"tokens={stages.get('ledger_charged_tokens')} "
            f"physical={stages.get('ledger_physical_requests')}"
        )
    query = json.loads((run_root / "query.json").read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    assert 11 in sent_pages
    claims = []
    seen = set()
    profile = query["profiles"][0]["three_views"]
    for view in profile["views"].values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen:
                continue
            seen.add(claim.get("claim_id"))
            claims.append(claim)
    kept = {
        "claim_principal_business_2025",
        "claim_sales_model_2025",
        "claim_product_revenue_cost_2025",
        "claim_operating_revenue_2025",
        "claim_products_services_2025",
        "claim_input_cost_exposure_2025",
        "claim_cost_input_composition_2025",
        "claim_customer_supplier_concentration_2025",
    }
    assert kept <= {claim["claim_id"] for claim in claims}
    role = next(
        (
            claim
            for claim in claims
            if claim["claim_id"] == "operating-role-from-sent-body"
        ),
        None,
    )
    gaps = profile.get("gaps") or []
    if role is None:
        assert any(
            gap.startswith("direct_core_ledger_hold")
            or "direct_core_admission_stopped" in gap
            for gap in gaps
        )
        assert stages.get("ledger_charged_tokens") == 120
        assert transport.get("real_calls") == 0
        return
    assert "自主生产" in str(role.get("answer") or "") or "经营模式" in str(
        role.get("answer") or ""
    ) or "生产线" in str(role.get("answer") or "")
    if profile.get("draft_complete"):
        assert "core_dimension_missing:operating_role" not in gaps


def test_fresh_chapter_core_package_drafts_and_verifies_under_conservative_usage():
    """New chapter run, transport replaced. Unknown usage keeps each reservation.

    This is the success proof: a pending core draft is saved and a nonempty
    covering verify is sent. An admission refusal is not a pass.
    """
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S19_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_source_query",
        "accepted_draft_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "compatible_continue",
        "prior_charged_tokens",
        "verification_history_queries",
    ):
        source.pop(retired, None)
    source["offline_protocol"] = "core_package_v1"
    source["chapter_select"] = True
    source["run_authorization"] = S19_AUTHORIZATION
    source["max_elapsed_seconds"] = 900
    source["max_tokens"] = 120_000
    source["max_physical_requests"] = 16
    source["max_recoveries"] = 2
    source["max_cost_cny"] = "20"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s19-paper-core-offline"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s19-paper-core-offline-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
    finally:
        sys.argv = argv
    transport = json.loads((run_root / "offline-transport.json").read_text())
    purposes = [item.get("purpose") for item in transport.get("requests") or []]
    stages = json.loads((run_root / "entry-stages.json").read_text())
    if code != 0:
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(
            f"entry failed code={code} error={result.get('error')} purposes={purposes}"
        )
    query = json.loads((run_root / "query.json").read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    profile = query["profiles"][0]["three_views"]
    gaps = profile.get("gaps") or []
    assert "synthesize_views" in purposes, gaps
    assert "verify_views" in purposes, gaps
    verify_pages = [
        item.get("pages")
        for item in transport["requests"]
        if item.get("purpose") == "verify_views"
    ]
    assert verify_pages
    claims = []
    seen = set()
    for view in profile["views"].values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen:
                continue
            seen.add(claim.get("claim_id"))
            claims.append(claim)
    dimensions = {claim.get("dimension") for claim in claims if claim.get("status") == "observed"}
    assert {"principal_business", "products_services", "revenue_model"} <= dimensions, (
        dimensions,
        gaps,
    )
    assert "supply_chain_role" in dimensions, (dimensions, gaps)
    assert not any(gap.startswith("direct_core_ledger_hold") for gap in gaps), gaps
    assert not any("direct_core_admission_stopped" in gap for gap in gaps), gaps
    assert profile.get("draft_complete") is True, gaps
    charged = int(stages.get("ledger_charged_tokens") or 0)
    assert charged > 120 * len(purposes)
    assert transport.get("real_calls") == 0


def test_saved_s19_sources_draft_in_groups_and_keep_earlier_after_timeout():
    """Reuse the real S19 source receipts. First request is a draft, not a reread.

    One controlled timeout keeps its reservation. A later group failure does
    not remove the draft already saved. Route is DeepSeek alone.
    """
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S20_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_draft_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    source["accepted_source_query"] = str(
        root / "data/QuoteBak/s19-paper-core-20261031/query.json"
    )
    source["expected_source_conditions"] = 14
    source["chapter_select"] = True
    source["compatible_continue"] = True
    source["saved_source_draft"] = True
    source["task_route_labels"] = [
        "deepseek:deepseek-flash",
        "scorpio:grok-4.7",
    ]
    source["task_route_first_only"] = True
    source["same_source_max_retries"] = 0
    source["offline_protocol"] = "group_recover_v1"
    source["run_authorization"] = S20_AUTHORIZATION
    source["max_elapsed_seconds"] = 900
    source["max_tokens"] = 120_000
    source["max_physical_requests"] = 16
    source["max_recoveries"] = 2
    source["max_cost_cny"] = "20"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s20-paper-draft-offline"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s20-paper-draft-offline-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
    finally:
        sys.argv = argv
    budget = json.loads((run_root / "budget-final.json").read_text())
    labels = [item.get("source_label") for item in budget.get("attempts") or []]
    query_path = run_root / "query.json"
    if code != 0 or not query_path.is_file():
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(
            f"entry failed code={code} error={result.get('error')} labels={labels}"
        )
    query = json.loads(query_path.read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    profile = query["profiles"][0]["three_views"]
    physical = [
        item
        for item in profile.get("call_receipts") or []
        if item.get("physical_request")
    ]
    assert physical, profile.get("gaps")
    assert physical[0].get("purpose") == "synthesize_views"
    assert not any(item.get("purpose") == "source_inventory" for item in physical)
    assert labels
    assert set(labels) == {"deepseek:deepseek-flash"}
    assert any(item.get("status") != "success" for item in budget.get("attempts") or [])
    claims = []
    seen = set()
    for view in profile["views"].values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen:
                continue
            seen.add(claim.get("claim_id"))
            claims.append(claim)
    dimensions = {
        claim.get("dimension")
        for claim in claims
        if claim.get("status") == "observed"
    }
    assert "principal_business" in dimensions, (dimensions, profile.get("gaps"))
    assert "revenue_model" in dimensions, (dimensions, profile.get("gaps"))
    gaps = profile.get("gaps") or []
    assert any("input" in gap or "package_stopped" in gap for gap in gaps), gaps
    assert not any(
        "concentration" in gap or gap.endswith("by_region") for gap in gaps
    ), gaps


def test_s20_disk_closeout_keeps_verified_answers_and_fills_the_total():
    """Saved S20 draft through the real entry. Transport only is replaced."""
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S21_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    saved = str(root / "data/QuoteBak/s20-paper-draft-20261031/query.json")
    source["accepted_source_query"] = saved
    source["accepted_draft_query"] = saved
    source["expected_source_conditions"] = 14
    source["chapter_select"] = True
    source["compatible_continue"] = True
    source["saved_source_draft"] = True
    source["task_route_labels"] = ["deepseek:deepseek-flash", "scorpio:grok-4.7"]
    source["task_route_first_only"] = True
    source["same_source_max_retries"] = 0
    source["offline_protocol"] = "closeout_v1"
    source["run_authorization"] = S21_AUTHORIZATION
    source["max_elapsed_seconds"] = 900
    source["max_tokens"] = 80_000
    source["max_physical_requests"] = 8
    source["max_recoveries"] = 2
    source["max_cost_cny"] = "20"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s21-paper-closeout-offline"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s21-paper-closeout-offline-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
    finally:
        sys.argv = argv
    query_path = run_root / "query.json"
    if code != 0 or not query_path.is_file():
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(f"entry failed code={code} error={result.get('error')}")
    query = json.loads(query_path.read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    profile = query["profiles"][0]["three_views"]
    physical = [
        item
        for item in profile.get("call_receipts") or []
        if item.get("physical_request")
    ]
    assert physical and physical[0].get("purpose") != "source_inventory"
    assert not any(item.get("purpose") == "source_inventory" for item in physical)
    budget = json.loads((run_root / "budget-final.json").read_text())
    labels = {item.get("source_label") for item in budget.get("attempts") or []}
    assert labels == {"deepseek:deepseek-flash"}
    kept = {
        "claim-principal-business",
        "claim-products-services",
        "claim_revenue_by_industry",
        "claim_revenue_by_sales_model",
        "claim_revenue_composition_by_product",
        "claim-supply-chain-role",
    }
    answers = []
    seen = set()
    for view in profile["views"].values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen:
                continue
            seen.add(claim.get("claim_id"))
            if claim.get("review_state") == "verified" or (
                claim.get("status") == "observed" and not claim.get("limitation")
            ):
                answers.append(claim)
    assert kept <= {claim["claim_id"] for claim in answers}
    text = "\n".join(str(claim.get("answer") or "") for claim in answers)
    assert "2,418,990,221.17" in text or "2418990221.17" in text.replace(",", "")
    gaps = profile.get("gaps") or []
    assert "core_dimension_missing:operating_role" not in gaps
    assert profile.get("draft_complete") is True, gaps


def test_s21_disk_retracts_the_split_product_and_sends_total_context():
    """S21 disk state through the real entry. Transport only is replaced."""
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S22_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    source["accepted_source_query"] = str(
        root / "data/QuoteBak/s19-paper-core-20261031/query.json"
    )
    source["accepted_draft_query"] = str(
        root / "data/QuoteBak/s21-paper-closeout-20261031/query.json"
    )
    source["expected_source_conditions"] = 14
    source["chapter_select"] = True
    source["compatible_continue"] = True
    source["saved_source_draft"] = True
    source["task_route_labels"] = ["deepseek:deepseek-flash", "scorpio:grok-4.7"]
    source["task_route_first_only"] = True
    source["same_source_max_retries"] = 0
    source["offline_protocol"] = "closeout_v1"
    source["run_authorization"] = S22_AUTHORIZATION
    source["max_elapsed_seconds"] = 600
    source["max_tokens"] = 40_000
    source["max_physical_requests"] = 4
    source["max_recoveries"] = 1
    source["max_cost_cny"] = "10"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s22-paper-core-offline"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s22-paper-core-offline-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
    finally:
        sys.argv = argv
    query_path = run_root / "query.json"
    if code != 0 or not query_path.is_file():
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(f"entry failed code={code} error={result.get('error')}")
    query = json.loads(query_path.read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    profile = query["profiles"][0]["three_views"]
    answers = []
    seen = set()
    for view in profile["views"].values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen:
                continue
            seen.add(claim.get("claim_id"))
            if claim.get("review_state") == "verified" or (
                claim.get("status") == "observed" and not claim.get("limitation")
            ):
                answers.append(claim)
    ids = {claim["claim_id"] for claim in answers}
    assert "claim-002-products-services" not in ids
    assert "claim-products-services" in ids
    assert "claim-006-input-exposure-bamboo-pulp" in ids
    assert "claim-supply-chain-role" in ids
    text = "\n".join(str(claim.get("answer") or "") for claim in answers)
    assert "伸性纸袋纸" in text
    assert "2,418,990,221.17" in text
    assert "未显示金额单位" not in text
    quotes = [
        str((evidence.get("anchor") or {}).get("bounded_quote") or "")
        for claim in answers
        for evidence in claim.get("evidence") or []
    ]
    assert all("单位：元 营业收入" not in quote for quote in quotes)
    total = next(
        claim
        for claim in answers
        if "2,418,990,221.17" in str(claim.get("answer") or "")
    )
    total_quotes = [
        str((evidence.get("anchor") or {}).get("bounded_quote") or "")
        for evidence in total.get("evidence") or []
    ]
    assert any(
        "营业收入 2,418,990,221.17" in quote
        and "本期数" in quote
        and "单位：元" in quote
        and "单位：元 营业收入" not in quote
        for quote in total_quotes
    )
    gaps = profile.get("gaps") or []
    assert any(gap.startswith("retracted_cross_page_fragment:claim-002") for gap in gaps)
    assert not any(gap.startswith("claim_pending:claim-006") for gap in gaps)
    assert profile.get("draft_complete") is True, gaps


def test_s22_reread_aligns_supply_chain_with_completion_without_rewriting():
    """Stored S22 receipts. No model call and no write back to that root."""
    from pathlib import Path

    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote/data/QuoteBak/s22-paper-core-20261031")
    before = (root / "query.json").read_bytes()
    reloaded = CompanyProfileReadService(root / "output").query(("600103.SH",))
    profile = reloaded["profiles"][0]
    views = profile["three_views"]["views"]
    assert profile["core_complete"] is True
    assert profile["three_views"]["draft_complete"] is True
    assert views["supply_chain_position"]["assessment_status"] == "assessed"
    assert all(
        view["assessment_status"] == "assessed" for view in views.values()
    )
    gaps = profile["three_views"].get("gaps") or []
    assert any(gap.startswith("retracted_cross_page_fragment:claim-002") for gap in gaps)
    assert (root / "query.json").read_bytes() == before


def test_fresh_s23_chapter_package_keeps_view_status_with_completion():
    """A new chapter run loads no saved answers. Transport only is replaced."""
    import hashlib
    import shutil
    from pathlib import Path

    from research.company_profile.bounded_entry import S23_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_source_query",
        "accepted_draft_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "compatible_continue",
        "saved_source_draft",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    source["offline_protocol"] = "core_package_v1"
    source["chapter_select"] = True
    source["task_route_labels"] = ["deepseek:deepseek-flash", "scorpio:grok-4.7"]
    source["task_route_first_only"] = True
    source["same_source_max_retries"] = 0
    source["run_authorization"] = S23_AUTHORIZATION
    source["max_elapsed_seconds"] = 900
    source["max_tokens"] = 120_000
    source["max_physical_requests"] = 16
    source["max_recoveries"] = 2
    source["max_cost_cny"] = "10"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak/s23-paper-fresh-offline"
    if run_root.exists():
        shutil.rmtree(run_root)
    path = root / "data/QuoteBak/s23-paper-fresh-offline-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
    finally:
        sys.argv = argv
    if code != 0 or not (run_root / "query.json").is_file():
        result = json.loads((run_root / "entry-result.json").read_text())
        raise AssertionError(f"entry failed code={code} error={result.get('error')}")
    query = json.loads((run_root / "query.json").read_text())
    exported = json.loads((run_root / "export.json").read_text())
    reloaded = CompanyProfileReadService(run_root / "output").query(
        (source["asset"]["instrument_id"],)
    )
    assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
    profile = query["profiles"][0]
    views = profile["three_views"]["views"]
    gaps = profile["three_views"].get("gaps") or []
    assert profile["three_views"].get("draft_complete") is True, gaps
    assert {
        name: view["assessment_status"] for name, view in views.items()
    } == {name: "assessed" for name in views}, gaps
    transport = json.loads((run_root / "offline-transport.json").read_text())
    purposes = [item.get("purpose") for item in transport.get("requests") or []]
    assert "source_inventory" in purposes
    assert "synthesize_views" in purposes
    assert transport.get("real_calls") == 0


def test_empty_role_response_keeps_the_question_unanswered():
    """Read text still raises the role question. An empty answer does not finish it."""
    profile, gaps = _replay_chapter("withheld", "s27-role-withheld-offline")
    assert any(
        item.get("purpose") == "synthesize_views"
        and any(
            "operating-role" in str(target.get("target_id") or "")
            for target in item.get("request_targets") or []
        )
        for item in profile.get("call_receipts") or []
    ), gaps
    assert profile.get("draft_complete") is False, gaps
    assert (
        profile["views"]["supply_chain_position"]["assessment_status"]
        == "extraction_failed"
    )
    assert any("operating-role" in gap or gap.startswith("core_dimension_missing:operating_role") for gap in gaps)


def test_sourced_operating_passage_enters_the_draft_and_records_the_shortfall():
    """The operating passage is drafted. The next core package does not fit."""
    profile, gaps = _replay_chapter("present", "s27-role-present-boundary-offline")
    assert any(
        11 in (item.get("source_pages") or [])
        for item in profile.get("call_receipts") or []
        if item.get("purpose") == "synthesize_views"
    ), gaps
    verified_and_pending = [
        claim
        for view in profile["views"].values()
        for claim in view.get("claims") or []
    ]
    blob = "\n".join(
        str(claim.get("answer") or "")
        + "\n"
        + "\n".join(
            str((item.get("anchor") or {}).get("bounded_quote") or "")
            for item in claim.get("evidence") or []
        )
        for claim in verified_and_pending
    )
    assert "自主生产的经营模式" in blob
    assert "产品直销，以销定产" in blob
    assert "木竹片采购" in blob
    assert "2,418,990,221.17" in blob
    assert profile.get("draft_complete") is False, gaps
    shortfalls = [
        gap for gap in gaps if gap.startswith("necessary_fragment:") and "shortfall=" in gap
    ]
    assert shortfalls, gaps
    assert any("operating-role" in gap for gap in gaps)


def _replay_chapter(
    role_sample: str,
    directory: str,
    *,
    tokens: int = 120_000,
    requests: int = 16,
    authorization: str | None = None,
    replay_name: str = "s23-paper-chapter-20261101",
    unmatched_inventory: str | None = None,
    company_spans: bool = False,
):
    """Isolated replay. The output directory is unique and removed on exit."""
    import hashlib
    import shutil
    import uuid
    from pathlib import Path

    from research.company_profile.bounded_entry import S23_AUTHORIZATION, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    protected = (
        root / "data/QuoteBak/s28-paper-observation-20261101/query.json",
        root / "data/QuoteBak/s29-selected-core-offline/query.json",
    )
    sentinels = {path: path.read_bytes() for path in protected}
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_source_query",
        "accepted_draft_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "compatible_continue",
        "saved_source_draft",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    source["offline_protocol"] = "s23_follow_v1"
    source["offline_role_sample"] = role_sample
    source["offline_replay_query"] = str(root / "data/QuoteBak" / replay_name / "query.json")
    if unmatched_inventory:
        source["offline_unmatched_inventory"] = unmatched_inventory
    if company_spans:
        source["offline_company_spans"] = True
    source["chapter_select"] = True
    source["task_route_labels"] = ["deepseek:deepseek-flash", "scorpio:grok-4.7"]
    source["task_route_first_only"] = True
    source["same_source_max_retries"] = 0
    source["run_authorization"] = authorization or S23_AUTHORIZATION
    source["max_elapsed_seconds"] = 900
    source["max_tokens"] = tokens
    source["max_physical_requests"] = requests
    source["max_recoveries"] = 2
    source["max_cost_cny"] = "10"
    source["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in source["file_hashes"]
    }
    run_root = root / "data/QuoteBak" / f"{directory}-{uuid.uuid4().hex[:8]}"
    if run_root.exists():
        raise AssertionError(f"isolated output already exists: {run_root}")
    path = root / "data/QuoteBak" / f"{run_root.name}-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
        if code != 0 or not (run_root / "query.json").is_file():
            result = json.loads((run_root / "entry-result.json").read_text())
            raise AssertionError(f"entry failed code={code} error={result.get('error')}")
        query = json.loads((run_root / "query.json").read_text())
        exported = json.loads((run_root / "export.json").read_text())
        reloaded = CompanyProfileReadService(run_root / "output").query(
            (source["asset"]["instrument_id"],)
        )
        assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
        for sentinel, raw in sentinels.items():
            assert sentinel.read_bytes() == raw
        profile = query["profiles"][0]["three_views"]
        gaps = profile.get("gaps") or []
        inventories = [
            item.get("source_pages")
            for item in profile.get("call_receipts") or []
            if item.get("purpose") == "source_inventory" and item.get("source_scope") != "page_map"
        ]
        assert any(11 in (pages or []) for pages in inventories), inventories
        assert not any("schema validation failed" in gap for gap in gaps), gaps
        assert "synthesize_views" in [
            item.get("purpose")
            for item in profile.get("call_receipts") or []
            if item.get("physical_request")
        ]
        return profile, gaps
    finally:
        sys.argv = argv
        path.unlink(missing_ok=True)
        shutil.rmtree(run_root, ignore_errors=True)
        for sentinel, raw in sentinels.items():
            if sentinel.read_bytes() != raw:
                raise AssertionError(f"protected evidence changed: {sentinel}")


def test_diagnostic_budget_delivers_the_whole_core_offline():
    """Normal sample, offline only, with room to finish coverage."""
    from research.company_profile.bounded_entry import S27_OFFLINE_DIAGNOSTIC

    profile, gaps = _replay_chapter(
        "present",
        "s27-core-diagnostic-offline",
        tokens=480_000,
        requests=32,
        authorization=S27_OFFLINE_DIAGNOSTIC,
    )
    assert profile.get("draft_complete") is True, gaps
    assert all(
        view["assessment_status"] == "assessed" for view in profile["views"].values()
    ), gaps
    blob = "\n".join(
        str(claim.get("answer") or "")
        + "\n"
        + "\n".join(
            str((item.get("anchor") or {}).get("bounded_quote") or "")
            for item in claim.get("evidence") or []
        )
        for view in profile["views"].values()
        for claim in view.get("claims") or []
        if claim.get("review_state") == "verified"
    )
    assert "自主生产的经营模式" in blob
    assert "产品直销，以销定产" in blob
    assert "木竹片采购" in blob
    assert "2,418,990,221.17" in blob
    covered = []
    for item in profile.get("call_receipts") or []:
        if item.get("purpose") != "verify_views":
            continue
        for check in (item.get("response_payload") or {}).get("checks") or []:
            if check.get("target_type") == "condition" and check.get("covers_target_id"):
                covered.append(str(check.get("target_id")))
    assert any("operating-role" in item for item in covered), covered
    assert not any(gap.startswith("major_condition_not_verified:") for gap in gaps), gaps


def test_regular_budget_keeps_a_partial_core():
    """Same sample inside 120000. A shortfall stays visible."""
    profile, gaps = _replay_chapter("present", "s27-core-budget-offline")
    verified = [
        claim
        for view in profile["views"].values()
        for claim in view.get("claims") or []
        if claim.get("review_state") == "verified"
    ]
    assert verified
    if profile.get("draft_complete") is not True:
        assert any(
            gap.startswith(("necessary_fragment:", "major_condition_not_verified:"))
            for gap in gaps
        ), gaps


def test_company_sentences_finish_one_isolated_core():
    """Selected pages, complete company sentences, and the review roots stay put."""
    from pathlib import Path

    from research.company_profile.bounded_entry import S27_OFFLINE_DIAGNOSTIC

    protected = Path("/home/python/Quote/data/QuoteBak/s29-selected-core-offline")
    before = (protected / "query.json").read_bytes()
    profile, gaps = _replay_chapter(
        "present",
        "s30-company-span",
        tokens=480_000,
        requests=32,
        authorization=S27_OFFLINE_DIAGNOSTIC,
        replay_name="s28-paper-observation-20261101",
        company_spans=True,
    )
    assert (protected / "query.json").read_bytes() == before
    inventories = [
        item.get("source_pages") or []
        for item in profile.get("call_receipts") or []
        if item.get("purpose") == "source_inventory" and item.get("source_scope") != "page_map"
    ]
    sent = {page for pages in inventories for page in pages}
    assert {9, 11, 16, 18} <= sent, inventories
    assert profile.get("draft_complete") is True, gaps
    assert profile.get("real_semantic_complete") is False
    assert all(
        view["assessment_status"] == "assessed" for view in profile["views"].values()
    ), gaps
    claims = {
        claim["claim_id"]: claim
        for view in profile["views"].values()
        for claim in view.get("claims") or []
        if claim.get("review_state") == "verified"
    }
    answers = [str(claim.get("answer") or "") for claim in claims.values()]
    joined = "\n".join(answers)
    assert "14,186.7" not in joined
    assert "2,418,990,221.17" in joined
    assert "2,028,696,061.86" in joined
    assert "受原辅材料价格变动及产品结构调整" in joined
    assert "企业行列" in joined
    assert "伸性纸袋纸" in joined
    assert "国内木竹片采购" in joined
    assert "自主生产的经营模式" in joined
    assert "以销定产" in joined
    assert not any(answer.rstrip().endswith("-9.") or answer.rstrip().endswith("纸箱") for answer in answers)
    covered = []
    for item in profile.get("call_receipts") or []:
        if item.get("purpose") != "verify_views":
            continue
        for check in (item.get("response_payload") or {}).get("checks") or []:
            if check.get("target_type") != "condition" or not check.get("covers_target_id"):
                continue
            target = str(check["covers_target_id"])
            match = next(
                (
                    claim
                    for claim_id, claim in claims.items()
                    if claim_id == target or claim_id.endswith(target) or target.endswith(claim_id)
                ),
                None,
            )
            assert match is not None, target
            covered.append((str(check.get("target_id")), str(match.get("answer") or "")))
    assert any("period-operating-revenue" in target and "2,418,990,221.17" in answer for target, answer in covered)
    assert any("operating-role" in target and "国内木竹片采购" in answer for target, answer in covered)
    assert not any("14,186.7" in answer for _target, answer in covered)
    assert not any(gap.startswith("necessary_unread:") for gap in gaps), gaps


def test_s30_coverage_continuation_closes_answered_conditions_offline():
    """Reuse the real S30 disk result. Do not reread, redraft, or rewrite it."""
    import hashlib
    import shutil
    import uuid
    from pathlib import Path

    from research.company_profile.bounded_entry import S27_OFFLINE_DIAGNOSTIC, main
    from research.company_profile.reads import CompanyProfileReadService

    root = Path("/home/python/Quote")
    source_query = root / "data/QuoteBak/s30-paper-observation-20261102/query.json"
    before = source_query.read_bytes()
    binding = json.loads(
        (root / "data/QuoteBak/s30-paper-observation-binding.json").read_text()
    )
    for key in (
        "offline_protocol",
        "offline_role_sample",
        "offline_replay_query",
        "offline_unmatched_inventory",
        "offline_company_spans",
    ):
        binding.pop(key, None)
    binding["offline_protocol"] = "coverage_repair_v1"
    binding["accepted_source_query"] = str(source_query)
    binding["accepted_draft_query"] = str(source_query)
    binding["saved_source_draft"] = True
    binding["compatible_continue"] = True
    binding["chapter_select"] = True
    binding["run_authorization"] = S27_OFFLINE_DIAGNOSTIC
    binding["max_elapsed_seconds"] = 900
    binding["max_tokens"] = 480_000
    binding["max_physical_requests"] = 32
    binding["max_recoveries"] = 2
    binding["file_hashes"] = {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest()
        for name in binding["file_hashes"]
    }
    run_root = root / "data/QuoteBak" / f"s31-coverage-offline-{uuid.uuid4().hex[:8]}"
    path = root / "data/QuoteBak" / f"{run_root.name}-binding.json"
    path.write_text(json.dumps(binding, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
        assert code == 0, run_root
        query = json.loads((run_root / "query.json").read_text())
        exported = json.loads((run_root / "export.json").read_text())
        reloaded = CompanyProfileReadService(run_root / "output").query(("600103.SH",))
        assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
        profile = query["profiles"][0]["three_views"]
        assert source_query.read_bytes() == before
        physical = [
            item
            for item in profile.get("call_receipts") or []
            if item.get("physical_request")
        ]
        assert physical
        assert {item.get("purpose") for item in physical} == {"verify_views"}
        assert profile.get("draft_complete") is True, profile.get("gaps")
        assert profile.get("real_semantic_complete") is False
        claims = {
            claim["claim_id"]: claim
            for view in profile["views"].values()
            for claim in view.get("claims") or []
        }
        assert claims["products-services"].get("review_state") != "verified"
        covered = []
        for item in physical:
            for check in (item.get("response_payload") or {}).get("checks") or []:
                if check.get("target_type") == "condition" and check.get("status") == "pass":
                    covered.append(
                        (
                            str(check.get("target_id")),
                            str(check.get("covers_target_id")),
                        )
                    )
        assert any(
            "downstream_applications" in target and cover == "claim-002"
            for target, cover in covered
        ), covered
        assert any(
            "revenue_by_industry_composition" in target and cover == "revenue-by-industry"
            for target, cover in covered
        ), covered
        assert not any(str(cover).startswith("reading:") for _target, cover in covered)
    finally:
        sys.argv = argv
        path.unlink(missing_ok=True)
        shutil.rmtree(run_root, ignore_errors=True)
        assert source_query.read_bytes() == before


def test_fixed_core_does_not_pass_an_unsupported_or_omitted_answer():
    from research.company_profile.bounded_entry import _fixed_core_reply

    objects = [
        {
            "condition_id": "claim-001",
            "dimension": "principal_business",
            "page": 9,
            "quote": "公司主要从事竹木浆、纸袋纸和医药产品。",
            "answer": "公司主要从事竹木浆、纸袋纸和医药产品。",
        },
        {
            "condition_id": "core-question:period-operating-revenue",
            "dimension": "revenue_model",
            "page": 16,
            "quote": "营业收入 2,418,990,221.17",
            "answer": "本期营业收入 2,418,990,221.17元。",
        },
    ]
    sent = {
        "request_id": "t",
        "purpose": "verify_views",
        "source_pages": [
            {"page": 9, "text": objects[0]["quote"], "readable": True},
            {"page": 16, "text": "单位：元 " + objects[1]["quote"], "readable": True},
        ],
        "claims": [
            {
                "claim_id": "bad",
                "answer": "全国造纸行业收入14,186.7亿元。",
                "evidence": [{"page": 999, "quote": "全国造纸行业收入14,186.7亿元。"}],
            }
        ],
        "source_conditions": [],
    }
    refused = _fixed_core_reply(sent, {"fixed_core_objects": objects})
    assert all(check["status"] != "pass" for check in refused["checks"])
    omitted = _fixed_core_reply(
        {
            "request_id": "t2",
            "purpose": "source_inventory",
            "source_scope": "full_context",
            "source_pages": sent["source_pages"],
        },
        {"fixed_core_objects": objects, "fixed_core_omit": "claim-001"},
    )
    assert any(item["condition_id"] == "claim-001" for item in omitted["source_conditions"])
    drafted = _fixed_core_reply(
        {
            "request_id": "t3",
            "purpose": "synthesize_views",
            "source_pages": sent["source_pages"],
            "source_conditions": omitted["source_conditions"],
        },
        {"fixed_core_objects": objects, "fixed_core_omit": "claim-001"},
    )
    assert all("claim-001" not in claim["claim_id"] for claim in drafted["claims"])
    assert any(claim["answer"].startswith("本期营业收入") for claim in drafted["claims"])


def _fixed_core_objects():
    import json
    from pathlib import Path

    query = json.loads(
        Path(
            "/home/python/Quote/openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/s30-s32-receipts/s31/query.json"
        ).read_text()
    )
    wanted = {
        "principal-business-integrated",
        "claim-001",
        "claim-002",
        "claim-005",
        "revenue-total",
        "procurement",
        "self-production",
        "sales-model-customer-relationships",
    }
    found = {}
    for view in query["profiles"][0]["three_views"]["views"].values():
        for claim in view.get("claims") or []:
            cid = claim.get("claim_id")
            if cid not in wanted or cid in found:
                continue
            evidence = (claim.get("evidence") or [{}])[0]
            quote = (evidence.get("anchor") or {}).get("bounded_quote") or ""
            if not quote:
                continue
            found[cid] = {
                "condition_id": cid,
                "dimension": claim["dimension"],
                "page": int(evidence["page"]),
                "quote": quote,
                "answer": claim["answer"],
            }
    assert wanted <= set(found)
    found["self-production"]["condition_id"] = "core-question:operating-role"
    found["revenue-total"]["condition_id"] = "core-question:period-operating-revenue"
    return [found[cid] for cid in wanted]


def test_fixed_core_entry_checks_each_reviewed_object():
    """Official paper entry. Answers must match the reviewed text, not a nonempty quote."""
    import hashlib
    import shutil
    import uuid
    from pathlib import Path

    from research.company_profile.bounded_entry import S27_OFFLINE_DIAGNOSTIC, main
    from research.company_profile.reads import CompanyProfileReadService

    objects = _fixed_core_objects()
    root = Path("/home/python/Quote")
    change = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization"
    source = json.loads((change / "s1-pool-s1-600103-s16-binding.json").read_text())
    for retired in (
        "accepted_navigation_query",
        "accepted_source_query",
        "accepted_draft_query",
        "accepted_candidate_query",
        "navigation_query",
        "continuation_checkpoint",
        "company_task_state",
        "continuation_budget",
        "compatible_continue",
        "saved_source_draft",
        "prior_charged_tokens",
        "verification_history_queries",
        "offline_protocol",
    ):
        source.pop(retired, None)
    source.update(
        {
            "offline_protocol": "fixed_core_v1",
            "fixed_core_objects": objects,
            "chapter_select": True,
            "task_route_labels": ["deepseek:deepseek-flash", "scorpio:grok-4.7"],
            "task_route_first_only": True,
            "same_source_max_retries": 0,
            "run_authorization": S27_OFFLINE_DIAGNOSTIC,
            "max_elapsed_seconds": 900,
            "max_tokens": 480_000,
            "max_physical_requests": 32,
            "max_recoveries": 2,
            "max_cost_cny": "10",
            "file_hashes": {
                name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                for name in source["file_hashes"]
            },
        }
    )
    run_root = root / "data/QuoteBak" / f"s34-fixed-core-{uuid.uuid4().hex[:8]}"
    path = root / "data/QuoteBak" / f"{run_root.name}-binding.json"
    path.write_text(json.dumps(source, ensure_ascii=False))
    argv = sys.argv
    sys.argv = ["bounded_entry", "--binding", str(path), "--run-root", str(run_root)]
    try:
        code = main()
        result_path = run_root / "entry-result.json"
        result = json.loads(result_path.read_text()) if result_path.is_file() else {}
        if code != 0 or not (run_root / "query.json").is_file():
            raise AssertionError(f"entry failed code={code} error={result.get('error')}")
        query = json.loads((run_root / "query.json").read_text())
        exported = json.loads((run_root / "export.json").read_text())
        reloaded = CompanyProfileReadService(run_root / "output").query(
            (source["asset"]["instrument_id"],)
        )
        assert query["profiles"] == exported["profiles"] == reloaded["profiles"]
        profile = query["profiles"][0]["three_views"]
        claims = {
            claim.get("answer"): claim
            for view in profile["views"].values()
            for claim in view.get("claims") or []
        }
        checks = [
            check
            for receipt in profile.get("call_receipts") or []
            for check in (receipt.get("response_payload") or {}).get("checks") or []
            if check.get("status") == "pass" and check.get("covers_target_type") == "claim"
        ]
        covered = {check.get("covers_target_id") for check in checks}
        for item in objects:
            claim = claims.get(item["answer"])
            assert claim is not None, item["condition_id"]
            quote = (claim.get("evidence") or [{}])[0].get("anchor", {}).get("bounded_quote")
            if quote is None:
                quote = (claim.get("evidence") or [{}])[0].get("quote")
            assert quote == item["quote"]
            assert claim.get("claim_id") in covered
        assert any("2,418,990,221.17" in item["answer"] for item in objects)
        assert any("医药" in item["answer"] for item in objects)
        assert profile.get("draft_complete") is True, profile.get("gaps")
    finally:
        sys.argv = argv
        path.unlink(missing_ok=True)
        shutil.rmtree(run_root, ignore_errors=True)


def test_chapter_core_package_fits_the_routine_ledger():
    import gzip
    from pathlib import Path

    from research.company_profile.direct_reading import chapter_core_admission
    from research.company_profile.models import ReportIdentity
    from research.company_profile.report_interpretation import direct_core_processing_identity

    def pages(path):
        data = json.loads(gzip.decompress(Path(path).read_bytes()))
        return [
            {"page": page["page_number"], "text": page["text"], "readable": True}
            for page in data["pages"]
        ]

    root = Path("/home/python/Quote/data/filings/announcements/blobs")
    paper = pages(
        root
        / "68/derived/business_profile_pdfium_recovery.v4/6865d58c27331e60d4db83632076baa3cf237769994df6c2aa6dfe51e97fc63c_57e1dd4f16ef40ff.json.gz"
    )
    bank = pages(
        root
        / "e4/derived/business_profile_pdfium_recovery.v4/e4d1cff0461c0ef24d26551ca68e31ad323a1b3eadd8a3c03f00feada364de22_57e1dd4f16ef40ff.json.gz"
    )
    identity = direct_core_processing_identity()
    identity["chapter_select"] = True
    report = ReportIdentity(
        instrument_id="600103.SH",
        report_id="size",
        document_version="v",
        report_period="2025-12-31",
        published_at="2026-04-13T16:00:00+00:00",
        document_type="annual_report",
    )
    for name, chosen in (
        ("paper", [page for page in paper if page["page"] in range(9, 23)]),
        ("bank", [page for page in bank if page["page"] in range(32, 77)]),
    ):
        admitted = chapter_core_admission(
            chosen, report, identity, ledger=120_000, limit=65_536
        )
        assert admitted["fits_ledger"], (name, admitted)
        assert admitted["total_units"] <= 120_000
        assert admitted["first_pages"]
