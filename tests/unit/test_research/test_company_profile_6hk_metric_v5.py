"""6.HK1: Explicit v5 exact-decimal and unit-spelling metric format policy tests."""
from __future__ import annotations

import asyncio
import json
from copy import deepcopy

import pytest

from research.company_profile import task_entry
from research.company_profile.http_tasks import (
    CompanyProfileHttpTaskRequest,
    CompanyProfileHttpTasks,
)
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    WORKPAPER_STAGE_PROMPT_VERSION,
    CompanyProfileWorkpaper,
    WorkpaperDraftResponse,
    WorkpaperGenerationMetadata,
    WorkpaperModelCall,
    bind_workpaper_draft,
    normalize_workpaper_draft,
    render_workpaper,
    workpaper_validation_context,
)
from research.company_profile.workpaper_llm import (
    EXACT_DECIMAL_METRIC_INSTRUCTIONS,
    run_workpaper,
    workpaper_processing_identity,
)
from research.company_profile.workpaper_metric_format import (
    EXACT_DECIMAL_METRIC_FORMAT_POLICY as V5,
)
from research.company_profile.workpaper_metric_format import (
    LOCAL_METRIC_PRESERVATION_POLICY as V4,
)
from research.company_profile.workpaper_metric_format import (
    LOCAL_PRESERVATION_REASON,
    METRIC_FORMAT_FLAG,
    normalize_directional_metric_format,
)
from research.company_profile.workpaper_review import review_workpaper
from research.company_profile.workpaper_sections import (
    build_section_packet,
    index_sections,
)
from tests.unit.test_research import test_company_profile_6gk_dual_pool_plan as gk
from tests.unit.test_research.test_company_profile_http_tasks import policy_for
from tests.unit.test_research.test_company_profile_workpaper import (
    PAGES,
    _draft,
    _report,
    _selection,
)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("6.HK v5 unit tests must never touch the network")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)


def _table_packet(extra_page3: str = ""):
    table_text = (
        "单位：元\n"
        "项目 2025年 占比\n"
        "营业收入 100,822,903,512.12 100.00%\n"
        "归母净利润 6,572,221,644.27 6.52%\n"
        "汇兑收益 -1,392,363.47 -0.01%\n"
        "综合毛利率 10.5％ 减少5.31个百分点\n"
        "对外按揭销售约40.21亿元，某费用(88,387)元，每股收益3.25元／股。\n"
        "起重机械 20,982,874,717.22 20.81%\n"
        + extra_page3
    )
    pages = tuple(
        {**p, "text": table_text + p["text"]} if p["page"] == 3 else p
        for p in PAGES
    )
    sections = index_sections(pages)
    packet = build_section_packet(_report(), pages, sections, _selection(sections))
    return pages, packet


def _draft_with_metrics(packet, metrics: list[dict], *, text: str = "2025年公司主要财务与业务指标见下。"):
    draft = _draft(packet).model_dump(mode="json")
    fact = draft["elements"]["scale_and_mix"]["facts"][0]
    fact["text"] = text
    fact["metrics"] = metrics
    return draft


def _bind(packet, raw_draft, *, policy=V5, prompt_version=WORKPAPER_STAGE_PROMPT_VERSION):
    normalized = normalize_workpaper_draft(
        raw_draft,
        metric_format_policy=policy,
        business_role_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        prompt_version=prompt_version,
    )
    validated = WorkpaperDraftResponse.model_validate(
        normalized,
        context=workpaper_validation_context(prompt_version, policy),
    )
    selected_ids = tuple(s.section_id for s in packet.reading_scope.sections)
    source_pages = tuple(sorted({sp.page for e in packet.evidence for sp in e.source_spans}))
    generation = WorkpaperGenerationMetadata(
        prompt_version=prompt_version,
        preprocessing_version="toc_sections_native_layout.v9.nested-parenthetical-items",
        selection=WorkpaperModelCall(
            purpose="select_profile_sections",
            request_id="req-sel",
            scope_kind="report_heading_index",
            contract_status="accepted",
            section_ids=selected_ids,
        ),
        extraction=WorkpaperModelCall(
            purpose="extract_profile_workpaper",
            request_id="req-ext",
            scope_kind="selected_source_sections",
            contract_status="accepted",
            section_ids=selected_ids,
            physical_pages=source_pages,
        ),
        local_metric_format_policy=policy if policy in (V4, V5) else None,
    )
    return bind_workpaper_draft(
        validated,
        report=packet.report,
        reading_scope=packet.reading_scope,
        evidence=packet.evidence,
        origin="controlled_fixture",
        generation=generation,
    )


def _metric(
    raw_value: str,
    *,
    name: str = "测试指标",
    value: str | None = None,
    unit: str | None = None,
    source_unit: str | None = None,
    currency: str | None = None,
    qualifier: str = "exact",
    uncertainty_reason: str | None = None,
):
    item = {
        "name": name,
        "raw_value": raw_value,
        "value": value,
        "unit": unit,
        "source_unit": source_unit,
        "currency": currency,
        "subject_scope": "consolidated_group",
        "period": "2025",
        "qualifier": qualifier,
    }
    if uncertainty_reason is not None:
        item["uncertainty_reason"] = uncertainty_reason
    return item


# --- Case A positive tests ---


def test_v5_case_a_grouped_decimal_percent_and_repeated_unit():
    pages, packet = _table_packet()
    metrics = [
        _metric("100,822,903,512.12", name="营业收入", unit="元"),
        _metric("100.00%", name="收入占比", unit="%"),
        _metric("10.5％", name="综合毛利率", unit="%"),
        _metric("6,572,221,644.27元", name="归母净利润", unit="元"),
        _metric("3.25元／股", name="每股收益", unit="元/股", source_unit="元／股"),
    ]
    draft = _draft_with_metrics(packet, metrics)
    before = deepcopy(draft)
    paper = _bind(packet, draft, policy=V5)

    assert draft == before  # input never mutated
    fact = paper.elements.scale_and_mix.facts[0]
    assert [m.value for m in fact.metrics] == [
        "100822903512.12",
        "100.00",
        "10.5",
        "6572221644.27",
        "3.25",
    ]
    assert [m.unit for m in fact.metrics] == ["元", "%", "%", "元", "元/股"]
    assert fact.metrics[2].raw_value == "10.5％"
    assert fact.metrics[3].raw_value == "6,572,221,644.27元"
    v5_notes = [n for n in paper.standardization_notes if "程序格式规范化（v5）：" in n]
    assert len(v5_notes) == 5
    paper.validate_pages(pages)
    # Round-trip JSON readback & Markdown rendering work cleanly.
    reloaded = CompanyProfileWorkpaper.model_validate_json(paper.model_dump_json())
    assert reloaded == paper
    rendered = render_workpaper(paper)
    assert "100,822,903,512.12" in rendered and "10.5％" in rendered


# --- Case B positive tests ---


def test_v5_case_b_omitted_value_and_unit_validated_against_table_header():
    pages, packet = _table_packet()
    metrics = [
        _metric("100,822,903,512.12元", name="营业收入"),
        _metric("-1,392,363.47元", name="汇兑收益"),
        _metric("10.5％", name="综合毛利率"),
        _metric("100.00%", name="占比"),
    ]
    draft = _draft_with_metrics(packet, metrics)
    paper = _bind(packet, draft, policy=V5)

    fact = paper.elements.scale_and_mix.facts[0]
    assert [(m.value, m.unit, m.raw_value) for m in fact.metrics] == [
        ("100822903512.12", "元", "100,822,903,512.12元"),
        ("-1392363.47", "元", "-1,392,363.47元"),
        ("10.5", "%", "10.5％"),
        ("100.00", "%", "100.00%"),
    ]
    assert all(m.uncertainty_reason is None for m in fact.metrics)
    v5_notes = [n for n in paper.standardization_notes if "程序格式规范化（v5）：" in n]
    assert len(v5_notes) == 4
    reloaded = CompanyProfileWorkpaper.model_validate_json(paper.model_dump_json())
    assert reloaded == paper
    paper.validate_pages(pages)


# --- Strict negative tests (MUST STILL REJECT or NOT coerce) ---


def test_v5_still_rejects_fabricated_number_in_source_check():
    _, packet = _table_packet()
    draft = _draft_with_metrics(packet, [_metric("999,999.00元", name="编造营业收入")])
    paper = _bind(packet, draft, policy=V5)
    # Fact MUST be quarantined by _check_fact_source (number absent from source).
    assert paper.elements.scale_and_mix.facts == ()
    assert any("absent from cited source" in note for note in paper.elements.scale_and_mix.limitations)


def test_v5_still_rejects_conflicting_money_unit_against_table_header():
    _, packet = _table_packet()
    # Table header is 单位：元, model wrote 万元 -> Case B extracts unit="万元",
    # then _check_explicit_money_unit MUST hard-reject the conflict!
    draft = _draft_with_metrics(packet, [_metric("100,822,903,512.12万元", name="错单位营业收入")])
    paper = _bind(packet, draft, policy=V5)
    assert paper.elements.scale_and_mix.facts == ()
    assert any("source monetary unit conflict" in note for note in paper.elements.scale_and_mix.limitations)


def test_v5_does_not_coerce_declared_unit_conflict():
    raw_fact = {
        "fact_id": "f-conflict",
        "text": "冲突单位测试",
        "subject_scope": "consolidated_group",
        "period": "2025",
        "evidence_ids": ["source-0001"],
        "metrics": [_metric("100,822,903,512.12万元", name="冲突", unit="元")],
    }
    consumed, notes = normalize_directional_metric_format(raw_fact, policy=V5)
    assert consumed["metrics"][0]["value"] is None
    assert notes == ()


@pytest.mark.parametrize(
    "raw_value,kwargs",
    [
        ("约40.21亿元", {"qualifier": "approximate", "unit": None}),
        ("减少5.31个百分点", {"unit": "百分点"}),
        ("同比增长12.5%", {"unit": "%"}),
        ("(88,387)", {"unit": "元"}),
        ("20,982,874,717.22元；占营业收入20.81%", {"unit": None}),
        ("100,822,903,512.12", {"unit": "元", "uncertainty_reason": "已有显式不确定说明"}),
        ("5.31", {"unit": "百分点", "source_unit": "%"}),
        ("5.31%", {"unit": "百分点", "source_unit": "％"}),
    ],
)
def test_v5_does_not_coerce_non_exact_directional_parens_compound_reason_or_rate_point(raw_value, kwargs):
    raw_fact = {
        "fact_id": "f-neg",
        "text": "边界负例",
        "subject_scope": "consolidated_group",
        "period": "2025",
        "evidence_ids": ["source-0001"],
        "metrics": [_metric(raw_value, **kwargs)],
    }
    consumed, notes = normalize_directional_metric_format(raw_fact, policy=V5)
    assert consumed["metrics"][0]["value"] is None
    assert not any("程序格式规范化（v5）：" in n for n in notes)
    if kwargs.get("unit") == "百分点" and kwargs.get("source_unit") in {"%", "％"}:
        # Must not be auto-coerced or silently salvaged by v4 fallback either.
        assert consumed["metrics"][0].get("uncertainty_reason") is None


def test_v4_backward_compatibility_unchanged():
    _, packet = _table_packet()
    # Under v4, omitted value with unit="元" stays value=None (v4 preservation reason),
    # and omitted value+unit with "100,822,903,512.12元" is quarantined just like before!
    draft_case_a = _draft_with_metrics(packet, [_metric("100,822,903,512.12", name="营业收入", unit="元")])
    paper_v4_a = _bind(packet, draft_case_a, policy=V4)
    m_v4 = paper_v4_a.elements.scale_and_mix.facts[0].metrics[0]
    assert m_v4.value is None
    assert LOCAL_PRESERVATION_REASON in (m_v4.uncertainty_reason or "")
    assert not any("程序格式规范化（v5）：" in n for n in paper_v4_a.standardization_notes)

    draft_case_b = _draft_with_metrics(packet, [_metric("100,822,903,512.12元", name="营业收入")])
    paper_v4_b = _bind(packet, draft_case_b, policy=V4)
    assert paper_v4_b.elements.scale_and_mix.facts == ()


# --- Prompt injection tests (ONLY under v5) ---


def test_v5_prompt_injection_present_only_under_v5_for_extraction_and_repair():
    pages, packet = _table_packet()
    sections = index_sections(pages)
    selection = _selection(sections).model_dump(mode="json")
    draft = _draft(packet).model_dump(mode="json")
    for elem in draft["elements"].values():
        elem["narrative_facts"] = []

    class CaptureExtractProvider:
        offline_only = True

        def __init__(self):
            self.calls = []
            self.workpaper_receipts = []

        def workpaper_request(self, **kwargs):
            self.calls.append(kwargs)
            if kwargs["purpose"] == "select_profile_sections":
                return selection
            return deepcopy(draft)

    def run_with_policy(policy):
        prov = CaptureExtractProvider()
        ident = workpaper_processing_identity(
            real=False,
            review=True,
            subject_scope_limits=True,
            business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
            compact_high_output=True,
            metric_format_policy=policy,
        )
        run = run_workpaper(
            report=packet.report,
            pages=pages,
            processing_identity=ident,
            provider=prov,
            work_id=f"wk-{policy}",
        )
        extract_call = next(c for c in prov.calls if c["purpose"] == "extract_profile_workpaper")
        return extract_call["instructions"], run.workpaper

    instr_v4, paper_v4 = run_with_policy(V4)
    instr_v5, paper_v5 = run_with_policy(V5)

    assert EXACT_DECIMAL_METRIC_INSTRUCTIONS not in instr_v4
    assert "华东/华北/境内/境外" not in instr_v4
    assert paper_v4.generation.local_metric_format_policy == V4

    assert EXACT_DECIMAL_METRIC_INSTRUCTIONS in instr_v5
    assert "华东/华北/境内/境外" in instr_v5
    assert 'subject_scope="unclear"' in instr_v5
    assert paper_v5.generation.local_metric_format_policy == V5

    # Verify repair prompt injection ONLY under v5.
    fact_id = paper_v5.elements.scale_and_mix.facts[0].fact_id
    eids = list(paper_v5.elements.scale_and_mix.facts[0].evidence_ids)
    repaired_fact = paper_v5.elements.scale_and_mix.facts[0].model_dump(mode="json")

    class CaptureReviewProvider:
        offline_only = True

        def __init__(self):
            self.calls = []
            self.workpaper_receipts = []

        def workpaper_request(self, **kwargs):
            self.calls.append(kwargs)
            purpose = kwargs["purpose"]
            if purpose == "review_profile_workpaper":
                all_ids = [
                    f.fact_id
                    for el in (
                        paper_v5.elements.business_structure,
                        paper_v5.elements.products_services,
                        paper_v5.elements.revenue_model,
                        paper_v5.elements.scale_and_mix,
                        paper_v5.elements.operations_and_inputs,
                        paper_v5.elements.customers_channels_markets,
                        paper_v5.elements.operating_drivers,
                        paper_v5.elements.material_changes,
                    )
                    for f in el.facts
                ]
                return {
                    "reviewed_fact_ids": all_ids,
                    "findings": [
                        {
                            "finding_id": "F1",
                            "severity": "material",
                            "issue_type": "wrong_column",
                            "action": "correct",
                            "element": "scale_and_mix",
                            "affected_fact_id": fact_id,
                            "explanation": "需补齐数值",
                            "evidence_ids": eids,
                        }
                    ],
                }
            if purpose == "repair_profile_workpaper":
                return {
                    "repaired_facts": [repaired_fact],
                    "narrative_facts": [],
                }
            return {
                "checked_fact_ids": [fact_id],
                "checks": [
                    {
                        "fact_id": fact_id,
                        "accepted": True,
                        "explanation": "原文核验一致",
                        "evidence_ids": eids,
                    }
                ],
            }

    for policy, expect_injected in ((V4, False), (V5, True)):
        rev_prov = CaptureReviewProvider()
        ident = workpaper_processing_identity(
            real=False,
            review=True,
            subject_scope_limits=True,
            business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
            metric_format_policy=policy,
        )
        reviewed, _ = review_workpaper(
            paper_v5 if policy == V5 else paper_v4,
            packet=packet,
            provider=rev_prov,
            work_id=f"rev-{policy}",
            identity=ident,
        )
        repair_call = next(c for c in rev_prov.calls if c["purpose"] == "repair_profile_workpaper")
        assert (EXACT_DECIMAL_METRIC_INSTRUCTIONS in repair_call["instructions"]) is expect_injected
        assert reviewed.quality_review.local_metric_format_policy == policy


# --- TaskPlan + TaskService + HTTP Tasks v2 wiring ---


def test_task_plan_and_task_service_v5_wiring(tmp_path, monkeypatch):
    cfg = gk.dual_config()
    base_plan = gk.route_plan(tmp_path, cfg)

    # 1. Omitting workpaper_metric_format_policy preserves legacy shape and defaults to v4.
    legacy = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(base_plan))
    assert legacy.workpaper_metric_format_policy is None
    assert METRIC_FORMAT_FLAG not in legacy.model_dump(mode="json")

    # 2. v1 plan MUST reject workpaper_metric_format_policy.
    v1_plan = {
        "schema_version": "company_profile_task_plan.v1",
        "run_id": "v1-bad-metric-policy",
        "authorization_status": "planned",
        "action": "first_read",
        "instrument_ids": ["600000.SH"],
        "document_versions": {"600000.SH": "a" * 64},
        "knowledge_cutoff": "2026-12-09",
        "output_root": str(tmp_path / "out"),
        "checkpoint_root": str(tmp_path / "chk"),
        "extract": {"name": "p1", "model": "m1", "host": "h1", "attempt_seconds": 60},
        "review": {"name": "p2", "model": "m2", "host": "h2", "attempt_seconds": 60},
        "budget": {
            "seconds": 600,
            "tokens": 100000,
            "physical_requests": 10,
            "recoveries": 2,
            "logical_seconds": 120,
            "priced_cost_cny": "10",
            "billing_mode": "development_unpriced",
        },
        METRIC_FORMAT_FLAG: V5,
    }
    with pytest.raises(ValueError, match="v2 task plan"):
        task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(v1_plan))

    # 3. v2 plan with explicit v5 propagates into execute_configured_task & processing_policy.
    v5_plan_dict = {**base_plan, METRIC_FORMAT_FLAG: V5, "run_id": "hk-v5-wiring"}
    v5_plan_file = tmp_path / "v5-plan.json"
    v5_plan_file.write_text(json.dumps(v5_plan_dict, ensure_ascii=False), encoding="utf-8")

    captured = {}

    async def fake_execute(**kwargs):
        captured.update(kwargs)
        return {"action": kwargs["action"], "state": "completed"}

    monkeypatch.setattr(task_entry, "execute_published_task", fake_execute)
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)
    for prof in cfg.profiles.values():
        monkeypatch.setenv(prof.api_key_env, "test-secret")

    result = asyncio.run(
        task_entry.execute_configured_task(
            action="first_read",
            storage=object(),
            execution_plan_file=v5_plan_file,
            llm_config=cfg,
        )
    )
    assert captured["processing_identity"][METRIC_FORMAT_FLAG] == V5
    assert result["execution_plan"]["processing_policy"][METRIC_FORMAT_FLAG] == V5
    assert V5 in task_entry.supported_task_metric_format_policies()

    # 4. HTTP template preserves explicit v5 selection across _plan & JSON reload.
    raw_http = policy_for(tmp_path).model_dump(mode="json")
    raw_http["template"] = {**base_plan, METRIC_FORMAT_FLAG: V5}
    service = object.__new__(CompanyProfileHttpTasks)
    service.policy = type(policy_for(tmp_path)).model_validate_json(json.dumps(raw_http))
    service.reader = CompanyProfileReadService(tmp_path / "output")
    req = CompanyProfileHttpTaskRequest.model_validate_json(
        json.dumps(
            {
                "request_id": "hk-http-v5",
                "action": "first_read",
                "instrument_ids": ["600000.SH"],
            }
        )
    )
    built = service._plan(req, "hk-http-task")
    reloaded = task_entry.CompanyProfileTaskPlan.model_validate_json(built.model_dump_json())
    assert reloaded.workpaper_metric_format_policy == V5
    assert reloaded == built


# --- Restated comparative multi-year summary table wrapped-cell tests (000425.SZ source-0003) ---

RESTATED_SUMMARY_TABLE = (
    "六、主要会计数据和财务指标\n"
    "                                                                      2024   年                     本年比上年                            2023   年\n"
    "                                      2025  年                                                          增减\n"
    "                                                            调整前                  调整后                 调整后                  调整前                   调整后\n"
    "营业收入（元）                           100,822,903,51        91,659,763,82        93,037,413,551               8.37%      92,848,220,501        94,782,876,573\n"
    "                                               2.12                 3.82                   .56                                      .93                   .14\n"
    "归属于上市公司股东的                        6,572,221,644.        5,976,118,332.        6,031,810,430.              8.96%       5,326,470,288.        5,367,469,568.\n"
    "净利润（元）                                           27                   51                    92                                      96                    02\n"
    "归属于上市公司股东的                        6,550,268,856.        5,762,209,959.        5,762,209,959.                          4,496,833,996.        4,496,833,996.\n"
    "扣除非经常性损益的净                                       67                   10                    10          13.68%                      82                    82\n"
    "利润（元）\n"
    "经营活动产生的现金流                        14,142,346,479        5,719,887,031.        5,692,807,622.           148.42%        3,570,913,424.        3,634,279,328.\n"
    "量净额（元）                                          .28                   72                    43                                      62                    80\n"
    "                                                                     2024   年末                     本年末比上                           2023  年末\n"
    "                                     2025  年末                                                       年末增减\n"
    "                                                            调整前                  调整后                 调整后                  调整前                   调整后\n"
    "总资产（元）                            172,078,712,75        160,969,811,6        163,467,382,43               5.27%      161,994,607,61        164,400,823,83\n"
    "                                               5.41               09.42                   6.18                                    2.63                  5.27\n"
    "归属于上市公司股东的                        60,460,686,271        59,308,738,07        59,522,104,170               1.58%      56,144,670,380        56,298,620,643\n"
    "净资产（元）                                          .31                 5.25                   .88                                      .10                   .24\n"
)


def test_v5_restated_multiyear_summary_table_recovers_all_wrapped_amounts():
    from research.company_profile.workpaper import _wrapped_table_cells

    cells = {text for text, _, _ in _wrapped_table_cells(RESTATED_SUMMARY_TABLE)}
    for expected in (
        "100,822,903,512.12",
        "93,037,413,551.56",
        "6,572,221,644.27",
        "6,550,268,856.67",
        "14,142,346,479.28",
        "172,078,712,755.41",
        "160,969,811,609.42",
        "60,460,686,271.31",
        "59,308,738,075.25",
    ):
        assert expected in cells

    pages, packet = _table_packet(extra_page3="\n" + RESTATED_SUMMARY_TABLE)
    metrics = [
        _metric("100,822,903,512.12元", name="营业收入"),
        _metric("6,572,221,644.27元", name="归属于上市公司股东的净利润"),
        _metric("6,550,268,856.67元", name="扣非净利润"),
        _metric("14,142,346,479.28元", name="经营活动产生的现金流量净额"),
        _metric("172,078,712,755.41元", name="总资产"),
        _metric("60,460,686,271.31元", name="归属于上市公司股东的净资产"),
    ]
    draft = _draft_with_metrics(packet, metrics, text="2025年主要财务指标见表。")
    paper = _bind(packet, draft, policy=V5)
    fact = paper.elements.scale_and_mix.facts[0]
    assert [m.value for m in fact.metrics] == [
        "100822903512.12",
        "6572221644.27",
        "6550268856.67",
        "14142346479.28",
        "172078712755.41",
        "60460686271.31",
    ]
    assert all(m.unit == "元" for m in fact.metrics)
    paper.validate_pages(pages)


@pytest.mark.parametrize(
    "bad_quote",
    [
        # Unrelated 2-line integers across >= 3 columns must NEVER be joined.
        (
            "2025年                2024年                2023年\n"
            "项目数量（元）    1,234        2,345        3,456\n"
            "                 567          678          789\n"
        ),
        # Missing comparative year headers must NOT join.
        (
            "项目甲                项目乙                项目丙\n"
            "营业收入（元）    100,822,903,51    91,659,763,82    93,037,413,551\n"
            "                         2.12             3.82               .56\n"
        ),
        # Missing monetary unit context must NOT join.
        (
            "2025年                2024年                2023年\n"
            "营业收入         100,822,903,51    91,659,763,82    93,037,413,551\n"
            "                         2.12             3.82               .56\n"
        ),
        # Stray trailing text after numeric tokens must NOT join.
        (
            "2025年                2024年                2023年\n"
            "营业收入（元）    100,822,903,51    91,659,763,82    93,037,413,551  备注\n"
            "                         2.12             3.82               .56\n"
        ),
    ],
)
def test_restated_summary_table_rejects_unrelated_integers_and_unbounded_shapes(bad_quote):
    from research.company_profile.workpaper import _wrapped_table_cells

    assert _wrapped_table_cells(bad_quote) == []

