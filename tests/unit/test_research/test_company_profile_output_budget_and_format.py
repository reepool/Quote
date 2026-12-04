"""Unit tests for company-profile 5x-10x output budgets, compact JSON format, section caps, and split fallback."""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from research.company_profile.contracts import ContractErrorCode, SemanticProviderError
from research.company_profile.models import ReportIdentity
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
from research.company_profile.task_entry import (
    CompanyProfileTaskPlan,
    _TaskReceiptTransport,
    execute_configured_task,
    logical_route_snapshot,
)
from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    ELEMENT_LABELS,
    WorkpaperDraftResponse,
    extraction_calls,
    normalize_workpaper_draft,
    render_workpaper,
)
from research.company_profile.workpaper_llm import (
    COMPACT_MINIFIED_OUTPUT_FORMAT,
    OUTPUT_FORMAT_FLAG,
    SPLIT_PHASE_A_ELEMENTS,
    SPLIT_PHASE_B_ELEMENTS,
    run_workpaper,
    workpaper_processing_identity,
)
from research.company_profile.workpaper_metric_format import LOCAL_METRIC_PRESERVATION_POLICY
from utils.llm.errors import LlmResponseTruncatedError
from utils.llm.models import LlmConfig
from utils.llm.transport import TransportResponse


def _report() -> ReportIdentity:
    return ReportIdentity(
        instrument_id="601169.SH",
        report_id="ann-601169-2025",
        document_version="a" * 64,
        report_period="2025",
        published_at="2026-04-20",
    )


def _pages(section_sizes: list[tuple[str, int]]) -> list[dict[str, Any]]:
    pages: list[dict[str, Any]] = []
    for idx, (title, size) in enumerate(section_sizes, 1):
        body = f"营业收入100亿元，利息净收入80亿元。" + ("银行业务说明。" * max(1, size // 7))
        pages.append({"page": idx, "text": f"第三节 {title}\n{body[:size]}"})
    return pages


def _make_phase_draft(elements_present: tuple[str, ...], prefix: str, *, minified_defaults: bool = True) -> dict[str, Any]:
    elements: dict[str, Any] = {}
    for name in ELEMENT_LABELS:
        if name in elements_present:
            fact: dict[str, Any] = {
                "fact_id": f"{prefix}-{name}-01",
                "text": f"公司开展{ELEMENT_LABELS[name]}相关业务，营业收入100亿元。",
                "subject_scope": "consolidated_group",
                "period": "2025年度",
                "evidence_ids": ["source-0001"],
            }
            if name == "scale_and_mix":
                fact["metrics"] = [
                    {
                        "name": "营业收入",
                        "raw_value": "100亿元",
                        "value": "100",
                        "unit": "亿元",
                        "subject_scope": "consolidated_group",
                        "period": "2025年度",
                    }
                ]
                if not minified_defaults:
                    fact["metrics"][0].update(
                        currency=None,
                        comparison_basis=None,
                        qualifier="exact",
                        uncertainty_reason=None,
                    )
            if minified_defaults:
                # Omit optional facts / limitations / metrics keys to test default safety
                if name == "scale_and_mix":
                    elements[name] = {"status": "observed", "facts": [fact]}
                else:
                    elements[name] = {"status": "observed", "narrative_facts": [fact]}
            else:
                elements[name] = {
                    "status": "observed",
                    "facts": [fact] if name == "scale_and_mix" else [],
                    "narrative_facts": [] if name == "scale_and_mix" else [{**fact, "metrics": []}],
                    "limitations": [],
                }
        else:
            elements[name] = {
                "status": "unclear",
                "limitations": [f"Deferred outside {prefix}."],
            }
    return {
        "schema_version": "company_profile_workpaper_draft.v1",
        "elements": elements,
    }


class _ScriptedWorkpaperProvider:
    offline_only = True

    def __init__(self, script):
        self._script = list(script)
        self.calls: list[dict[str, Any]] = []
        self.workpaper_receipts: list[dict[str, Any]] = []

    def workpaper_request(self, **kwargs):
        self.calls.append(kwargs)
        action = self._script.pop(0)
        if callable(action):
            action = action(kwargs)
        req_id = kwargs["request_id"]
        purpose = kwargs["purpose"]
        if isinstance(action, Exception):
            self.workpaper_receipts.append(
                {
                    "request_id": req_id,
                    "purpose": purpose,
                    "request_hash": "r" * 64,
                    "response_hash": "e" * 64,
                    "finish_reason": "length" if isinstance(getattr(action, "__cause__", None), LlmResponseTruncatedError) else "stop",
                    "source_label": "scorpio:deepseek-flash",
                    "model": "deepseek-v4-flash",
                    "selected_profile": "semantic_extraction__scorpio_deepseek",
                    "logical_profile": "semantic_extraction",
                    "contract_status": "rejected",
                    "raw_content": '{"partial":',
                    "usage": {"input_tokens": 1000, "output_tokens": 32768, "total_tokens": 33768},
                }
            )
            raise action
        payload_dict, model, source_label, usage = action
        raw = json.dumps(payload_dict, ensure_ascii=False, separators=(",", ":"))
        self.workpaper_receipts.append(
            {
                "request_id": req_id,
                "purpose": purpose,
                "request_hash": "a" * 64,
                "response_hash": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
                "finish_reason": "stop",
                "source_label": source_label,
                "model": model,
                "selected_profile": "semantic_extraction__scorpio_deepseek",
                "logical_profile": "semantic_extraction",
                "contract_status": "accepted",
                "raw_content": raw,
                "response_payload": payload_dict,
                "usage": usage,
            }
        )
        return payload_dict


def test_compact_high_output_identity_and_legacy_compatibility():
    legacy = workpaper_processing_identity(real=False, review=False)
    assert legacy["workpaper_max_output_tokens"] == 12_000
    assert legacy["logical_request_timeout_seconds"] == 620
    assert OUTPUT_FORMAT_FLAG not in legacy
    assert "max_selected_total_characters" not in legacy

    new_id = workpaper_processing_identity(
        real=False,
        review=True,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        compact_high_output=True,
    )
    assert new_id[OUTPUT_FORMAT_FLAG] == COMPACT_MINIFIED_OUTPUT_FORMAT
    assert new_id["workpaper_max_output_tokens"] == 60_000
    assert new_id["workpaper_long_text_max_output_tokens"] == 120_000
    assert new_id["review_max_output_tokens"] == 60_000
    assert new_id["max_selected_total_characters"] == 80_000
    assert new_id["logical_request_timeout_seconds"] == 1800


def test_minified_json_omitting_all_optional_defaults_validates_cleanly():
    raw = _make_phase_draft(tuple(ELEMENT_LABELS.keys()), "ok", minified_defaults=True)
    normalized = normalize_workpaper_draft(
        raw,
        metric_format_policy=LOCAL_METRIC_PRESERVATION_POLICY,
        business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    )
    parsed = WorkpaperDraftResponse.model_validate(normalized)
    assert parsed.elements.business_structure.facts[0].metrics == ()
    rev_metric = parsed.elements.scale_and_mix.facts[0].metrics[0]
    assert rev_metric.currency is None
    assert rev_metric.comparison_basis is None
    assert rev_metric.qualifier == "exact"

    # Explicit non-empty metrics on narrative_facts is still rejected/isolated (6.GP invariant)
    bad = _make_phase_draft(tuple(ELEMENT_LABELS.keys()), "bad", minified_defaults=True)
    bad["elements"]["business_structure"]["narrative_facts"][0]["metrics"] = [
        {
            "name": "非法指标",
            "raw_value": "100亿元",
            "value": "100",
            "unit": "亿元",
            "subject_scope": "consolidated_group",
            "period": "2025年度",
        }
    ]
    bad_norm = normalize_workpaper_draft(
        bad,
        metric_format_policy=LOCAL_METRIC_PRESERVATION_POLICY,
        business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    )
    assert bad_norm["elements"]["business_structure"]["facts"] == []
    assert any("narrative_facts" in note for note in bad_norm["elements"]["business_structure"]["limitations"])


def test_section_selection_budget_reselects_multi_section_and_allows_indivisible_single():
    report = _report()
    identity = workpaper_processing_identity(
        real=False,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        compact_high_output=True,
    )

    # Case 1: Multi-section > 80K triggers one compression re-selection and succeeds; selection binds to final request_id
    pages_multi = _pages([("章节A", 50_000), ("章节B", 45_000), ("章节C", 25_000)])
    draft = _make_phase_draft(tuple(ELEMENT_LABELS.keys()), "m", minified_defaults=True)
    provider = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001", "section-0002"], "rationale": "初选超限", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            (
                {"selected_section_ids": ["section-0001", "section-0003"], "rationale": "压缩重选", "deferred": ["章节B"], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 110, "output_tokens": 90, "total_tokens": 200},
            ),
            (
                draft,
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 5000, "output_tokens": 8000, "total_tokens": 13000},
            ),
        ]
    )
    run = run_workpaper(report=report, pages=pages_multi, processing_identity=identity, provider=provider, work_id="w-multi")
    assert len(provider.calls) == 3
    assert provider.calls[0]["request_id"] == "w-multi:workpaper:sections"
    assert provider.calls[1]["request_id"] == "w-multi:workpaper:sections:compact"
    assert run.workpaper.generation.selection.request_id == "w-multi:workpaper:sections:compact"
    # Long text (>40K chars) triggered 10x output budget (120_000)
    assert provider.calls[2]["max_output_tokens"] == 120_000
    assert "single-line minified JSON" in provider.calls[2]["instructions"]

    # Case 2: Multi-section re-selection still > 80K fails closed
    provider_fail = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001", "section-0002"], "rationale": "初选", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            (
                {"selected_section_ids": ["section-0001", "section-0002"], "rationale": "未压缩", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
        ]
    )
    with pytest.raises(ValueError, match="aggregate budget"):
        run_workpaper(report=report, pages=pages_multi, processing_identity=identity, provider=provider_fail, work_id="w-fail")

    # Case 3: Single indivisible core subsection (88K <= 160K) proceeds directly without re-selection
    pages_single = _pages([("不可拆分核心经营章", 88_000)])
    provider_single = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001"], "rationale": "单一核心节", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            (
                draft,
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 5000, "output_tokens": 8000, "total_tokens": 13000},
            ),
        ]
    )
    run_single = run_workpaper(report=report, pages=pages_single, processing_identity=identity, provider=provider_single, work_id="w-single")
    assert len(provider_single.calls) == 2
    assert run_single.workpaper.generation.selection.request_id == "w-single:workpaper:sections"
    assert "extraction_phases" not in run_single.workpaper.generation.model_dump(mode="json")


def test_two_phase_split_fallback_cross_model_lineage_and_partial_fail_closed():
    report = _report()
    pages = _pages([("经营讨论", 45_000)])
    identity = workpaper_processing_identity(
        real=False,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        compact_high_output=True,
    )
    trunc_err = SemanticProviderError(ContractErrorCode.CANDIDATE_SCHEMA_INVALID, "truncated")
    trunc_err.__cause__ = LlmResponseTruncatedError(finish_reason="length", requested_output_tokens=65536, observed_output_tokens=65536)

    phase_a_draft = _make_phase_draft(SPLIT_PHASE_A_ELEMENTS, "pa", minified_defaults=True)
    phase_b_draft = _make_phase_draft(SPLIT_PHASE_B_ELEMENTS, "pb", minified_defaults=True)

    provider = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001"], "rationale": "选章", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            trunc_err,
            (
                phase_a_draft,
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 10000, "output_tokens": 12000, "total_tokens": 22000},
            ),
            (
                phase_b_draft,
                "glm-5.3-flash",
                "zai:glm-5.3-flash",
                {"input_tokens": 10000, "output_tokens": 9000, "total_tokens": 19000},
            ),
        ]
    )
    run = run_workpaper(report=report, pages=pages, processing_identity=identity, provider=provider, work_id="w-split")
    gen = run.workpaper.generation
    assert gen is not None
    assert len(gen.extraction_phases) == 2
    assert gen.extraction == gen.extraction_phases[0]
    calls = extraction_calls(gen)
    assert len(calls) == 2
    assert sum(c.usage.total_tokens for c in calls) == 41000  # No double counting Phase A

    # Byte-identical system prompt AND leading user payload prefix for prompt cache reuse
    single_instructions = provider.calls[1]["instructions"]
    pa_instructions = provider.calls[2]["instructions"]
    pb_instructions = provider.calls[3]["instructions"]
    assert single_instructions == pa_instructions == pb_instructions
    pa_payload = provider.calls[2]["payload"]
    pb_payload = provider.calls[3]["payload"]
    assert pa_payload["source_text"] == pb_payload["source_text"]
    assert pa_payload["reading_scope"] == pb_payload["reading_scope"]
    assert list(pa_payload.keys())[:3] == ["report", "reading_scope", "source_text"]
    assert list(pb_payload.keys())[:3] == ["report", "reading_scope", "source_text"]
    pa_wire = json.dumps(pa_payload, ensure_ascii=False, separators=(",", ":"))
    pb_wire = json.dumps(pb_payload, ensure_ascii=False, separators=(",", ":"))
    split_marker = '"split_extraction_phase":'
    assert pa_wire.split(split_marker, 1)[0] == pb_wire.split(split_marker, 1)[0]

    # Markdown and reads.py API projection accurately expose both cross-model authors
    md = render_workpaper(run.workpaper)
    assert "正文抽取-阶段1" in md and "deepseek-v4-flash" in md
    assert "正文抽取-阶段2" in md and "glm-5.3-flash" in md

    from types import SimpleNamespace
    from research.company_profile.core_skeleton import form_core_skeleton
    from research.company_profile.workpaper_review import (
        METRIC_LIMIT_POLICY,
        prepare_review_recovery,
        workpaper_hash,
    )

    record = CompanyProfileRuntimeRecordV3.model_construct(
        work_id="w-split",
        report=report,
        assessment=form_core_skeleton(report=report, pages=pages, task_results=()).assessment,
        activated_chapters=(),
        evidence_gap_codes=(),
        provider_calls=("select_profile_sections", "extract_profile_workpaper"),
        provider_blocked=False,
        workpaper=run.workpaper,
        workpaper_receipts=run.receipts,
        execution=SimpleNamespace(input_identity=SimpleNamespace(processing_identity=identity)),
    )
    proj = CompanyProfileReadService(output_root=Path("data/QuoteBak")).render_profile(record)
    assert proj["workpaper_summary"]["extraction_models"] == ["deepseek-v4-flash", "glm-5.3-flash"]
    assert proj["workpaper_summary"]["extraction_model"] == "deepseek-v4-flash + glm-5.3-flash"

    # prepare_review_recovery accurately reconstructs BOTH Phase A and Phase B into the exact merged draft
    recovery_seed, _, recovery_receipts = prepare_review_recovery(
        record, source_recheck_policy=METRIC_LIMIT_POLICY
    )
    assert workpaper_hash(recovery_seed) == workpaper_hash(run.workpaper)
    assert len(recovery_receipts) == 3  # selection + phase-a + phase-b
    for elem_name in (*SPLIT_PHASE_A_ELEMENTS, *SPLIT_PHASE_B_ELEMENTS):
        assert getattr(recovery_seed.elements, elem_name).status == "observed"

    # Insufficient remaining company budget (< 2 physical requests) skips split fallback fail-closed
    class _TightBudget:
        max_requests = 2
        max_tokens = 10_000_000

        def remaining(self):
            return 600.0

        def snapshot(self):
            return {"physical_requests": 1, "charged_tokens": 1000, "stopped_reason": None}

    provider_tight = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001"], "rationale": "选章", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            trunc_err,
        ]
    )
    provider_tight.run_budget = _TightBudget()
    with pytest.raises(SemanticProviderError):
        run_workpaper(report=report, pages=pages, processing_identity=identity, provider=provider_tight, work_id="w-tight")
    # Never wasted Phase A when only 1 request remained
    assert len(provider_tight.calls) == 2

    # Phase B failure -> fail closed, no half-merged profile
    provider_half_fail = _ScriptedWorkpaperProvider(
        [
            (
                {"selected_section_ids": ["section-0001"], "rationale": "选章", "deferred": [], "stop_reason": "ok"},
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 100, "output_tokens": 100, "total_tokens": 200},
            ),
            trunc_err,
            (
                phase_a_draft,
                "deepseek-v4-flash",
                "scorpio:deepseek-flash",
                {"input_tokens": 10000, "output_tokens": 12000, "total_tokens": 22000},
            ),
            trunc_err,
        ]
    )
    with pytest.raises(SemanticProviderError):
        run_workpaper(report=report, pages=pages, processing_identity=identity, provider=provider_half_fail, work_id="w-half-fail")


def test_task_receipt_transport_strips_reasoning_and_plan_validates_10m_budget_and_missing_cap(tmp_path, monkeypatch):
    # 1. _TaskReceiptTransport strips reasoning_content before persisting receipt JSON
    class _FakeDelegate:
        async def send(self, url, headers, payload, timeout_seconds):
            return TransportResponse(
                status_code=200,
                data={
                    "id": "r1",
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "reasoning_content": "must not be written to disk",
                                "content": '{"ok":true}',
                            },
                        }
                    ],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
                },
                headers={},
                provider_request_id="r1",
            )

        async def close(self):
            return None

    receipt_dir = tmp_path / "receipts"
    wrapper = _TaskReceiptTransport(_FakeDelegate(), receipt_dir)
    asyncio.run(wrapper.send("https://example.com/v1/chat/completions", {}, {"model": "m"}, 30.0))
    saved = json.loads((receipt_dir / "001.json").read_text(encoding="utf-8"))
    assert "must not be written to disk" not in json.dumps(saved, ensure_ascii=False)
    assert "reasoning_content" not in saved["response"]["choices"][0]["message"]
    assert saved["response"]["reasoning_diagnostics"]["reasoning_present"] is True

    # 2. Task plan accepts 10M per-company token budget and fails closed if high_output_compact_mode profile lacks cap
    raw_cfg = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))["llm"]
    # Clear max_output_tokens_cap on one enabled review profile to test fail-closed preflight
    raw_cfg["profiles"]["workpaper_review__scorpio_grok"]["max_output_tokens_cap"] = 0
    cfg = LlmConfig.from_mapping(raw_cfg)
    for prof in cfg.profiles.values():
        if prof.enabled:
            monkeypatch.setenv(prof.api_key_env, "dummy-key")

    plan_dict = {
        "schema_version": "company_profile_task_plan.v2",
        "run_id": "test-10m-cap-check",
        "authorization_status": "authorized",
        "approval_reference": "test-ref",
        "action": "run",
        "instrument_ids": ["601169.SH"],
        "document_versions": {"601169.SH": "a" * 64},
        "knowledge_cutoff": "2026-04-30",
        "output_root": "data/QuoteBak/test-out-cap",
        "checkpoint_root": "data/QuoteBak/test-ckpt-cap",
        "extract": logical_route_snapshot(cfg, "semantic_extraction", member_timeout_envelope=True),
        "review": logical_route_snapshot(cfg, "workpaper_review", member_timeout_envelope=True),
        "budget": {
            "seconds": 24000,
            "tokens": 10_000_000,
            "physical_requests": 40,
            "recoveries": 10,
            "max_per_logical_request": 3,
            "logical_seconds": 2700,
            "priced_cost_cny": "500",
            "billing_mode": "development_unpriced",
        },
        "high_output_compact_mode": True,
    }
    validated = CompanyProfileTaskPlan.model_validate_json(json.dumps(plan_dict, ensure_ascii=False))
    assert validated.budget.tokens == 10_000_000
    assert validated.high_output_compact_mode is True

    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps(plan_dict, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(ValueError, match="max_output_tokens_cap > 0"):
        asyncio.run(
            execute_configured_task(
                action="run",
                storage=object(),
                execution_plan_file=plan_file,
                llm_config=cfg,
            )
        )


def test_http_task_policy_reading_budget_enrichment_omission_and_non2xx_receipt(tmp_path):
    from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy
    from research.company_profile.reading_budget import _effective_output_tokens
    from research.company_profile.workpaper_llm import normalize_retained_enrichment_unread

    # 1. CompanyProfileHttpTaskPolicy accepts 10M budget + extended timeout and preserves high_output_compact_mode
    raw_cfg = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))["llm"]
    cfg = LlmConfig.from_mapping(raw_cfg)
    template = {
        "schema_version": "company_profile_task_plan.v2",
        "run_id": "http-10m-template",
        "authorization_status": "authorized",
        "approval_reference": "test-ref",
        "action": "first_read",
        "instrument_ids": ["601169.SH"],
        "document_versions": {"601169.SH": "b" * 64},
        "knowledge_cutoff": "2026-04-30",
        "output_root": "data/QuoteBak/test-http-out",
        "checkpoint_root": "data/QuoteBak/test-http-ckpt",
        "extract": logical_route_snapshot(cfg, "semantic_extraction", member_timeout_envelope=True),
        "review": logical_route_snapshot(cfg, "workpaper_review", member_timeout_envelope=True),
        "budget": {
            "seconds": 24000,
            "tokens": 10_000_000,
            "physical_requests": 40,
            "recoveries": 10,
            "max_per_logical_request": 3,
            "logical_seconds": 2700,
            "priced_cost_cny": "500",
            "billing_mode": "development_unpriced",
        },
        "high_output_compact_mode": True,
    }
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(
        json.dumps(
            {
                "schema_version": "company_profile_http_task_policy.v1",
                "policy_id": "http-high-budget",
                "allowed_actions": ["first_read", "run"],
                "max_submissions": 2,
                "template": template,
            },
            ensure_ascii=False,
        )
    )
    assert policy.template.budget.tokens == 10_000_000
    assert policy.template.high_output_compact_mode is True
    assert policy.template.model_dump(mode="json")["high_output_compact_mode"] is True

    # 2. reading_budget._effective_output_tokens respects both floor and cap
    assert _effective_output_tokens(12_000, floor=32_768, cap=65_536) == 32_768
    assert _effective_output_tokens(120_000, floor=32_768, cap=65_536) == 65_536
    assert _effective_output_tokens(120_000, floor=32_768, cap=0) == 120_000

    # 3. normalize_retained_enrichment_unread tolerates omitted empty "facts" key
    raw_enrichment = json.dumps(
        {
            "schema_version": "company_profile_workpaper_draft.v1",
            "elements": {
                name: (
                    {"status": "observed", "facts": []}
                    if name == "business_structure"
                    else {"status": "not_read_for_this_task", "limitations": ["本次增补未读此项"]}
                )
                for name in ELEMENT_LABELS
            },
        },
        ensure_ascii=False,
    )
    normalized, unread_meta = normalize_retained_enrichment_unread(raw_enrichment, ["business_structure"])
    assert normalized["elements"]["products_services"]["status"] == "unclear"
    assert "products_services" in unread_meta.normalized_elements

    # 4. _TaskReceiptTransport strips reasoning_content on non-2xx JSON error bodies too
    class _ErrDelegate:
        async def send(self, url, headers, payload, timeout_seconds):
            return TransportResponse(
                status_code=502,
                data={
                    "error": {"message": "bad gateway"},
                    "choices": [{"message": {"reasoning_content": "secret error reasoning", "content": ""}}],
                },
                headers={},
                provider_request_id="err-502",
            )

        async def close(self):
            return None

    err_dir = tmp_path / "err_receipts"
    wrapper = _TaskReceiptTransport(_ErrDelegate(), err_dir)
    asyncio.run(wrapper.send("https://example.com/v1/chat/completions", {}, {"model": "m"}, 30.0))
    saved_err = json.loads((err_dir / "001.json").read_text(encoding="utf-8"))
    assert "secret error reasoning" not in json.dumps(saved_err, ensure_ascii=False)
    assert "reasoning_content" not in saved_err["response"]["choices"][0]["message"]
