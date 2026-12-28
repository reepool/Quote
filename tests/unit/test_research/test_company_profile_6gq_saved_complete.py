"""6.GQ consumes retained real bytes locally; no supplier replay or model calls."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
from research.company_profile import task_entry
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.saved_draft_input import load_saved_draft_input
from research.company_profile.workpaper import SOURCE_ACQUISITION_FLAG, SOURCE_ACQUISITION_POLICY, SOURCE_FOLLOW_UP_FLAG, workpaper_elements
from research.company_profile.workpaper_llm import run_workpaper
from tests.unit.test_research.test_company_profile_operations import _OfficialAssetAccess
from tests.unit.test_research.test_company_profile_review_execution import storage_for

ROOT = Path(__file__).resolve().parents[3]
GP = ROOT / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-gap-follow-up-20261203"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.GQ local consumption forbids supplier calls/configuration/budgets")
    for name in ("LlmClient", "LlmRunBudget", "UnifiedConfigManager", "load_project_environment"):
        monkeypatch.setattr(task_entry, name, denied)
    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setattr("research.company_profile.operations.load_official_task_candidate_registry", denied)


def reference(path):
    return {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    return reference(path)


def local_plan(root):
    required = [GP / name for name in ("a-source-and-execution-freeze.json", "recovered-draft.json",
        "original/execution-plan.json", "original/budget.json", "original/receipts/001.json", "original/receipts/002.json")]
    missing = [p for p in required if not p.is_file()]
    if missing:
        pytest.skip(f"6.GQ local integration requires retained public GP input: {missing[0]}")
    source = json.loads((GP / "a-source-and-execution-freeze.json").read_text())["source"]
    for name in ("pdf", "cache_path"):
        if not Path(source[name]).is_file():
            pytest.skip(f"6.GQ local integration requires local public {name}: {source[name]}")
    author = json.loads((GP / "recovered-draft.json").read_text())
    descriptor = {"schema_version": "company_profile_saved_complete_source.v1", "report": author["report"],
        "source_pdf_path": source["pdf"], "native_cache": reference(Path(source["cache_path"])),
        "author_workpaper": reference(GP / "recovered-draft.json"),
        "frozen_plan": reference(GP / "original/execution-plan.json")}
    descriptor_ref = save(root / "derived-source.json", descriptor)
    plan = dict(schema_version="company_profile_local_task_plan.v1", run_id="gq-complete-local",
        authorization_status="authorized", approval_reference="6.GQ offline local-consumption test",
        action="run", instrument_ids=[author["report"]["instrument_id"]],
        document_versions={author["report"]["instrument_id"]: author["report"]["document_version"]},
        knowledge_cutoff="2026-11-25", output_root=str(root / "output"), checkpoint_root=str(root / "checkpoints"),
        max_elapsed_seconds=180, consumption_mode="local_complete_response", saved_draft=dict(
            source_descriptor=descriptor_ref, selection_receipt=reference(GP / "original/receipts/001.json"),
            failed_receipt=reference(GP / "original/receipts/002.json"), ledger=reference(GP / "original/budget.json"),
            selection_sequence=1, failed_sequence=2))
    return plan, descriptor


def test_complete_loader_preserves_original_rejection_author_usage_and_disables_follow_up(tmp_path):
    plan, _ = local_plan(tmp_path)
    parsed = task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(plan))
    bound = load_saved_draft_input(parsed, ROOT)
    assert bound.resume["original_processing_identity"][SOURCE_FOLLOW_UP_FLAG] is True
    assert SOURCE_FOLLOW_UP_FLAG not in bound.identity
    assert bound.identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
    assert not bound.identity.get("workpaper_review_policy") and bound.identity["local_format_only"]
    assert bound.resume["failed_call"]["contract_status"] == "rejected"
    assert bound.resume["selection_receipt"]["model"] == "deepseek-v4-flash"
    assert bound.resume["selection_receipt"]["reported_model"] == "deepseek-v4.1-flash-1017"
    assert bound.resume["failed_call"]["usage"]["total_tokens"] == 51153
    assert bound.resume["original_failed_physical_attempt"]["status"] == "success"
    assert bound.resume["original_failed_physical_attempt"]["charged_cost_cny"] == "unknown"


@pytest.mark.asyncio
async def test_nonempty_original_configured_entry_writer_three_reads_and_idempotency(tmp_path):
    plan, descriptor = local_plan(tmp_path)
    report = descriptor["report"]
    class AssetAccess(_OfficialAssetAccess):
        def get_effective_asset(self, instrument_id, **kwargs):
            return {**super().get_effective_asset(instrument_id, **kwargs), "published_at": report["published_at"]}
    access = AssetAccess(pdf_path=Path(descriptor["source_pdf_path"]), digest=report["document_version"], announcement_id="gq-gp-saved-report")
    storage = storage_for(tmp_path)
    register_business_profile_shared_annual_report_asset(storage=storage, asset=access.get_effective_asset(report["instrument_id"]))
    path = tmp_path / "local-plan.json"
    save(path, plan)
    result = await task_entry.execute_configured_task(action="run", storage=storage,
        execution_plan_file=path, shared_asset_access=access)
    assert result["state"] == "completed", result
    assert result["execution_plan"]["new_model_requests"] == result["execution_plan"]["added_supplier_usage"] == 0
    reader = CompanyProfileReadService(tmp_path / "output")
    query = reader.query((report["instrument_id"],))
    exported = reader.export((report["instrument_id"],), export_directory=tmp_path / "export")
    fresh = CompanyProfileReadService(tmp_path / "output").query((report["instrument_id"],))
    assert len(query["profiles"]) == 1 and query["profiles"] == exported["profiles"] == fresh["profiles"]
    record = reader._latest_by_instrument()[report["instrument_id"]]
    paper = record.workpaper
    facts = [f for e in workpaper_elements(paper).values() for f in e.facts]
    assert len(facts) == 51 and sum(len(f.metrics) for f in facts) == 67
    assert paper.quality_review is None and paper.generation.extraction.contract_status == "rejected"
    assert paper.generation.local_complete_consumption.original_content_sha256 == paper.generation.extraction.response_hash
    assert paper.generation.selection.reported_model == "deepseek-v4.1-flash-1017"
    assert record.workpaper_receipts[-1]["contract_status"] == "rejected"
    assert record.workpaper_receipts[-1]["original_physical_attempt"]["status"] == "success"
    assert sum(r["original_physical_attempt"]["charged_tokens"] for r in record.workpaper_receipts) == 94645
    assert SOURCE_FOLLOW_UP_FLAG not in record.execution.input_identity.processing_identity
    assert record.execution.input_identity.processing_identity[SOURCE_ACQUISITION_FLAG] == SOURCE_ACQUISITION_POLICY
    review_plan = reader.plan_review_recovery(report["instrument_id"], request_id="gq-next-source-review")
    assert review_plan["state"] == "planned" and not review_plan["review_follow_up"]["execution_started"]
    review_task = json.loads((GP / "original/execution-plan.json").read_text())
    review_task.update(action="review_batch", run_id="gq-next-source-review", output_root=str(tmp_path / "output"),
        checkpoint_root=str(tmp_path / "review-checkpoints"), review_plans=[review_plan])
    selected_guide = task_entry.task_section_guide_version(
        task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(review_task)), tmp_path / "output")
    assert selected_guide == "company_profile_section_guide.2026-12-03.core-source-pairing.v9"
    assert not list((tmp_path / "checkpoints/executions").rglob("budget.json"))
    before = record.model_dump_json()
    assert await task_entry.execute_configured_task(action="run", storage=storage,
        execution_plan_file=path, shared_asset_access=access) == result
    assert reader._latest_by_instrument()[report["instrument_id"]].model_dump_json() == before


@pytest.mark.parametrize("damage", ["raw_hash", "ledger_hash", "cache_hash", "report", "author_report", "descriptor_kind"])
def test_complete_loader_rejects_broken_explicit_bindings_before_dispatch(tmp_path, damage):
    plan, descriptor = local_plan(tmp_path)
    if damage == "raw_hash":
        plan["saved_draft"]["failed_receipt"]["sha256"] = "0" * 64
    elif damage == "ledger_hash":
        plan["saved_draft"]["ledger"]["sha256"] = "0" * 64
    else:
        if damage == "cache_hash":
            descriptor["native_cache"]["sha256"] = "0" * 64
        elif damage == "report":
            descriptor["report"]["instrument_id"] = "600000.SH"
        elif damage == "author_report":
            descriptor["report"]["report_id"] = "wrong-report"
        else:
            descriptor["schema_version"] = "old-checkpoint-pretence"
        plan["saved_draft"]["source_descriptor"] = save(tmp_path / "bad-source.json", descriptor)
    parsed = task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(plan))
    with pytest.raises(ValueError):
        load_saved_draft_input(parsed, ROOT)
    assert not (tmp_path / "checkpoints").exists()


def test_complete_source_packet_mismatch_cannot_be_consumed(tmp_path):
    plan, _ = local_plan(tmp_path)
    bound = load_saved_draft_input(task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(plan)), ROOT)
    resume = {**bound.resume, "expected_source_packet_sha256": "0" * 64}
    identity = {**bound.identity, "workpaper_extraction_resume_hash": hashlib.sha256(
        json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()).hexdigest()}
    with pytest.raises(ValueError, match="source packet differs"):
        run_workpaper(report=bound.report, pages=bound.pages, processing_identity=identity,
            provider=None, work_id="gq-wrong-packet", source_pdf_path=bound.source_pdf_path, extraction_resume=resume)


@pytest.mark.parametrize("mode", ["local_format_only", "local_enrichment_schema_only"])
def test_old_local_modes_reject_new_descriptor_and_keep_old_serialized_plan(mode, tmp_path):
    from tests.unit.test_research.test_company_profile_saved_draft_job import local_plan as legacy_plan

    old = legacy_plan(tmp_path)
    old["consumption_mode"] = mode
    assert task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(old)).model_dump(mode="json") == old
    current, _ = local_plan(tmp_path)
    current["consumption_mode"] = mode
    with pytest.raises(ValueError, match="complete saved response"):
        task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(current))


def test_old_schema_only_keeps_original_binding_with_execution_identity():
    from types import SimpleNamespace
    from research.company_profile.workpaper_review import prepare_review_recovery
    from tests.unit.test_research.test_company_profile_enrichment_schema_recovery import source
    from tests.unit.test_research.test_company_profile_workpaper import PAGES, _report

    raw, _, resume, identity = source()
    result = run_workpaper(report=_report(), pages=PAGES, processing_identity=identity,
        provider=None, work_id="gq-old-schema-only", extraction_resume=resume)
    record = SimpleNamespace(workpaper=result.workpaper, workpaper_receipts=result.receipts,
        execution=SimpleNamespace(input_identity=SimpleNamespace(processing_identity=identity)))
    seed, continuation, receipts = prepare_review_recovery(record)
    assert continuation is None and seed.elements == result.workpaper.elements
    assert seed.generation.extraction.contract_status == "rejected"
    assert seed.generation.local_complete_consumption is None
    assert seed.generation.local_schema_normalization == result.workpaper.generation.local_schema_normalization
    assert receipts[-1]["raw_content"] == raw


@pytest.fixture(scope="module")
def complete_review_record(tmp_path_factory):
    """Bind original GP bytes once, without the configured-run/database stages."""
    from types import SimpleNamespace

    root = tmp_path_factory.mktemp("gq-complete-review")
    plan, _ = local_plan(root)
    bound = load_saved_draft_input(task_entry.CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(plan)), ROOT)
    result = run_workpaper(report=bound.report, pages=bound.pages, processing_identity=bound.identity,
        provider=None, work_id="gq-prepare-seed", source_pdf_path=bound.source_pdf_path, extraction_resume=bound.resume)
    return SimpleNamespace(work_id="gq-prepare-seed", report=bound.report, workpaper=result.workpaper,
        workpaper_receipts=result.receipts,
        source_pdf_path=bound.source_pdf_path, pages=bound.pages,
        execution=SimpleNamespace(input_identity=SimpleNamespace(processing_identity=bound.identity)))


@pytest.mark.parametrize("prior_review", [False, True])
def test_complete_prepare_review_restores_exact_current_seed_and_retained_rejection(complete_review_record, prior_review):
    from research.company_profile.workpaper import WorkpaperQualityReview
    from research.company_profile.workpaper_review import prepare_review_recovery, workpaper_hash

    record = deepcopy(complete_review_record)
    current = record.workpaper
    if prior_review:
        current = current.model_copy(update={
            "limitations": (*current.limitations, "本地显示限用；未增加公司事实。"),
            "standardization_notes": (*current.standardization_notes, "保存稿显示说明应随原hash保留。"),
        })
        record.workpaper = current.model_copy(update={"quality_review": WorkpaperQualityReview(status="failed",
            original_draft_hash=workpaper_hash(current), error="LLM response message content is empty")})
    seed, continuation, receipts = prepare_review_recovery(record)
    assert continuation is None and seed.quality_review is None
    assert workpaper_hash(seed) == workpaper_hash(current)
    assert seed.elements == current.elements and seed.standardization_notes == current.standardization_notes
    assert seed.limitations == current.limitations
    assert seed.generation.local_complete_consumption == current.generation.local_complete_consumption
    assert seed.generation.extraction.contract_status == "rejected"
    assert seed.generation.selection.reported_model == "deepseek-v4.1-flash-1017"
    assert len(receipts) == 2 and receipts[-1]["contract_status"] == "rejected"
    assert receipts[-1]["raw_content"] == record.workpaper_receipts[-1]["raw_content"]
    assert receipts[-1]["original_physical_attempt"] == record.workpaper_receipts[-1]["original_physical_attempt"]


@pytest.mark.parametrize("damage", ["raw", "metadata", "original_content_hash", "current_draft_hash", "reported_model"])
def test_complete_prepare_review_rejects_changed_raw_metadata_or_content_binding(complete_review_record, damage):
    from research.company_profile.workpaper import WorkpaperQualityReview
    from research.company_profile.workpaper_review import prepare_review_recovery

    record = deepcopy(complete_review_record)
    if damage in {"raw", "reported_model"}:
        receipts = list(record.workpaper_receipts)
        if damage == "raw":
            receipts[-1]["raw_content"] += "\n"
        else:
            receipts[0]["reported_model"] = "different-reported-model"
        record.workpaper_receipts = tuple(receipts)
    elif damage == "current_draft_hash":
        record.workpaper = record.workpaper.model_copy(update={"quality_review": WorkpaperQualityReview(status="failed",
            original_draft_hash="0" * 64, error="LLM response message content is empty")})
    else:
        generation = record.workpaper.generation
        field = "normalized_object_sha256" if damage == "metadata" else "original_content_sha256"
        consumption = generation.local_complete_consumption.model_copy(update={field: "0" * 64})
        record.workpaper = record.workpaper.model_copy(update={"generation": generation.model_copy(update={
            "local_complete_consumption": consumption})})
    with pytest.raises(ValueError):
        prepare_review_recovery(record)


@pytest.mark.asyncio
async def test_complete_configured_review_batch_reaches_gateway_once_with_v18(complete_review_record, tmp_path, monkeypatch):
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import WORKPAPER_STAGE_REVIEW_POLICY, WorkpaperSubjectReviewResponse
    from research.company_profile.workpaper_review import SUBJECT_LIMIT_FLAG, SUBJECT_LIMIT_POLICY
    from tests.unit.test_research.test_company_profile_6go_member_timeout import member_config, new_plan
    from tests.unit.test_utils.test_llm_gateway import _response
    from tests.unit.test_utils.test_llm_physical_budget import _client
    from utils.llm.budget import LlmRunBudget
    from utils.llm.testing import ScriptedTransport

    seed = complete_review_record
    report = seed.report.model_dump(mode="json")
    identity = seed.execution.input_identity.processing_identity
    dimensions = {name: dict(dimension_id=name, answered=False, missing_reason="no_accepted_evidence")
                  for name in ("principal_business", "products_services", "revenue_model")}
    stored = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(dict(
        schema_version="company_profile_common_core_runtime.v3", work_id=seed.work_id, report=report,
        assessment=dict(report=report, core_complete=False, **dimensions), activated_chapters=[],
        evidence_gap_codes=[], provider_calls=[], provider_blocked=False,
        execution=dict(input_identity={**{k: report[k] for k in (
            "instrument_id", "report_id", "document_version", "report_period")},
            "policy_version": "company_profile_common_core.v1", "processing_identity": identity},
            token_budget=dict(total_token_budget=0, extract_max_output_tokens=0, verify_max_output_tokens=0,
                              tokens_used=0, tokens_remaining=0), transport_retries=0),
        workpaper=seed.workpaper.model_dump(mode="json"), workpaper_receipts=seed.workpaper_receipts)))
    writer = CompanyProfileResearchWriter(tmp_path / "output")
    writer.persist(stored)
    seed_path = writer.latest_path()
    original = seed_path.read_bytes()
    reader = CompanyProfileReadService(tmp_path / "output")
    recovery = reader.plan_review_recovery(seed.report.instrument_id, request_id="gq-review-entry")
    assert recovery["state"] == "planned"
    checked_ids = [f.fact_id for e in workpaper_elements(seed.workpaper).values() for f in e.facts]
    assert len(checked_ids) == 51 and SUBJECT_LIMIT_FLAG in identity and "workpaper_review_policy" not in identity
    config = member_config()
    plan = new_plan(tmp_path, config)
    plan.update(action="review_batch", run_id="gq-review-entry", instrument_ids=[seed.report.instrument_id],
        document_versions={seed.report.instrument_id: seed.report.document_version}, knowledge_cutoff="2026-11-25",
        section_guide_version=seed.workpaper.generation.section_guide_version,
        review_plans=[recovery], source_gap_follow_up=True)
    response = {"reviewed_fact_ids": checked_ids, "findings": []}
    wire = ScriptedTransport([_response(response, usage=dict(prompt_tokens=100, completion_tokens=20, total_tokens=120))])
    captured = {}
    original_provider = task_entry._PlanProvider

    def client_factory(configuration, *, physical_budget):
        captured["budget"] = physical_budget
        return _client(wire, physical_budget, configuration)

    def provider_factory(**kwargs):
        provider = original_provider(**kwargs)
        captured["provider"] = provider
        original_request = provider.workpaper_request

        def observed(**request):
            assert request["purpose"] == "review_profile_workpaper"
            assert issubclass(request["response_model"], WorkpaperSubjectReviewResponse)
            captured.setdefault("purposes", []).append(request["purpose"])
            return original_request(**request)

        provider.workpaper_request = observed
        return provider

    monkeypatch.setenv("TEST_LLM_KEY", "offline-review-fixture-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    monkeypatch.setattr(task_entry, "LlmRunBudget", LlmRunBudget)
    monkeypatch.setattr(task_entry, "LlmClient", client_factory)
    monkeypatch.setattr(task_entry, "_PlanProvider", provider_factory)
    storage = storage_for(tmp_path)
    class AssetAccess(_OfficialAssetAccess):
        def get_effective_asset(self, instrument_id, **kwargs):
            return {**super().get_effective_asset(instrument_id, **kwargs), "published_at": report["published_at"]}
    access = AssetAccess(pdf_path=Path(seed.source_pdf_path), digest=seed.report.document_version,
        announcement_id="gq-review-source")
    register_business_profile_shared_annual_report_asset(storage=storage, asset=access.get_effective_asset(seed.report.instrument_id))
    path = tmp_path / "review-plan.json"
    save(path, plan)
    try:
        result = await task_entry.execute_configured_task(action="review_batch", storage=storage,
            execution_plan_file=path, llm_config=config, shared_asset_access=access,
            page_source=lambda _: dict(report=seed.report, pages=seed.pages, source_pdf_path=seed.source_pdf_path))
        assert result["state"] == "completed", result
        assert captured["purposes"] == ["review_profile_workpaper"] and len(wire.calls) == 1
        reviewed = CompanyProfileReadService(tmp_path / "output")._latest_by_instrument(
            work_id=result["items"][0]["work_id"], include_enrichments=True)[seed.report.instrument_id]
        review = reviewed.workpaper.quality_review
        assert review.status == "completed" and review.policy_version == WORKPAPER_STAGE_REVIEW_POLICY
        assert reviewed.execution.input_identity.processing_identity[SUBJECT_LIMIT_FLAG] == SUBJECT_LIMIT_POLICY
        assert reviewed.execution.input_identity.processing_identity["workpaper_review_policy"] == WORKPAPER_STAGE_REVIEW_POLICY
        assert set(review.checked_fact_ids) == set(checked_ids) and not review.findings and not review.source_requests
        assert len(review.calls) == 1 and review.calls[0].purpose == "review_profile_workpaper"
        receipt, = captured["provider"].workpaper_receipts
        ledger = json.loads(Path(result["execution_plan"]["budget_path"]).read_text())
        attempt, = ledger["attempts"]
        assert ledger == captured["budget"].snapshot() and ledger["physical_requests"] == 1
        assert ledger["charged_tokens"] == 120 and attempt["profile"].startswith("workpaper_review__")
        assert review.calls[0].model == attempt["model"] == receipt["model"]
        assert review.calls[0].source_label == attempt["source_label"] == receipt["source_label"]
        assert review.calls[0].request_id == receipt["request_id"]
        assert review.calls[0].response_hash == receipt["response_hash"]
        assert review.calls[0].contract_status == receipt["contract_status"] == "accepted"
        assert reviewed.workpaper.generation.extraction == seed.workpaper.generation.extraction
        assert seed_path.read_bytes() == original
    finally:
        await wire.close()
