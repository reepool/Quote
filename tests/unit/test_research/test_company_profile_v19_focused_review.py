"""Offline tests for v11/v19 focused review, literal advisories, stable prefix, and resume."""
from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from research.business_profile_async_production import ensure_business_profile_storage_ready
from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
from research.company_profile import task_entry
from research.company_profile import workpaper as wp
from research.company_profile import workpaper_delivery as delivery_mod
from research.company_profile import workpaper_llm as llm
from research.company_profile import workpaper_review as rev
from research.company_profile import workpaper_source_requests as src_req
from research.company_profile.models import ReportIdentity
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.stage5_provider import CommonGatewaySemanticProvider
from research.company_profile.workpaper import (
    ELEMENT_LABELS,
    CompanyProfileWorkpaper,
    WorkpaperElement,
    WorkpaperEvidence,
    WorkpaperFact,
    WorkpaperMetric,
    WorkpaperReadingScope,
    WorkpaperSection,
    WorkpaperSpan,
    collect_literal_consistency_advisories,
    workpaper_fact_hash,
)
from research.company_profile.workpaper_sections import SectionPacket
from research.storage import ResearchStorageManager
from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_business_profile_production_operations import _announcement
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import dual_config, route_plan
from tests.unit.test_research.test_company_profile_operations import _OfficialAssetAccess
from tests.unit.test_utils.test_llm_gateway import _response
from tests.unit.test_utils.test_llm_physical_budget import _client
from utils.config_manager import ResearchConfig, ResearchStorageConfig
from utils.llm.testing import ScriptedTransport
from utils.llm.transport import TransportResponse


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("v19 focused review tests forbid live network/model calls")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)
    monkeypatch.setenv("TEST_LLM_KEY", "offline-key")
    monkeypatch.setattr(task_entry, "load_project_environment", lambda: None)


def _make_report(digest: str = "a" * 64) -> ReportIdentity:
    return ReportIdentity(
        instrument_id="600000.SH",
        report_id="ann-v19-test",
        document_version=digest,
        report_period="2025",
        published_at="2026-04-01T16:00:00+00:00",
    )


def _make_evidence(
    eid: str,
    page: int,
    quote: str,
    section_path: tuple[str, ...] = ("第三节 管理层讨论与分析", "一、经营情况讨论与分析"),
    digest: str = "a" * 64,
) -> WorkpaperEvidence:
    return WorkpaperEvidence(
        evidence_id=eid,
        document_version=digest,
        physical_pages=(page,),
        section_path=section_path,
        source_spans=(WorkpaperSpan(page=page, start=0, end=len(quote), quote=quote),),
    )


def _make_workpaper(
    *,
    facts_by_element: dict[str, list[WorkpaperFact]],
    evidence: tuple[WorkpaperEvidence, ...],
    sections: tuple[WorkpaperSection, ...] | None = None,
    limitations: tuple[str, ...] = (),
) -> CompanyProfileWorkpaper:
    report = _make_report()
    if sections is None:
        pages = sorted({span.page for ev in evidence for span in ev.source_spans})
        sections = (
            WorkpaperSection(
                section_id="sec-001",
                section_path=("第三节 管理层讨论与分析",),
                start_page=min(pages),
                end_page=max(pages),
                rationale="核心经营章节",
            ),
        )
    el_payload: dict[str, Any] = {}
    for name in ELEMENT_LABELS:
        items = facts_by_element.get(name, [])
        el_payload[name] = WorkpaperElement(
            status="observed" if items else "unclear",
            facts=tuple(items),
            limitations=() if items else ("未在所选章节定位。",),
        )
    return CompanyProfileWorkpaper(
        report=report,
        origin="llm_generated",
        reading_scope=WorkpaperReadingScope(
            sections=sections,
            selection_rationale="Bounded reading.",
            stop_reason="Complete.",
        ),
        evidence=evidence,
        elements=el_payload,
        limitations=limitations,
    )


def _fact(
    fact_id: str,
    text: str,
    evidence_ids: tuple[str, ...],
    metrics: tuple[WorkpaperMetric, ...] = (),
    subject_scope: str = "consolidated_group",
    period: str = "2025",
) -> WorkpaperFact:
    return WorkpaperFact(
        fact_id=fact_id,
        text=text,
        subject_scope=subject_scope,
        period=period,
        evidence_ids=evidence_ids,
        metrics=metrics,
    )


def test_v11_and_v19_restore_general_semantic_fidelity_rules_and_inherit_v10_v18():
    assert "不适用" in wp.WORKPAPER_SEMANTIC_FIDELITY_INSTRUCTIONS
    assert "约" in wp.WORKPAPER_SEMANTIC_FIDELITY_INSTRUCTIONS
    assert llm.FOCUSED_REVIEW_SECTION_GUIDE_VERSION in task_entry.supported_task_section_guides()
    assert llm.FOCUSED_REVIEW_SECTION_GUIDE_VERSION in llm.EVIDENCE_REVIEW_SECTION_GUIDES
    assert llm.FOCUSED_REVIEW_SECTION_GUIDE_VERSION in llm.CORE_SOURCE_PAIRING_SECTION_GUIDES
    assert llm.FOCUSED_REVIEW_SECTION_GUIDE_VERSION in llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDES

    assert wp.WORKPAPER_FOCUSED_REVIEW_POLICY in task_entry.supported_task_review_policies()
    assert wp.WORKPAPER_FOCUSED_REVIEW_POLICY in rev.SUBJECT_REVIEW_POLICIES
    assert wp.WORKPAPER_FOCUSED_REVIEW_POLICY in wp.CONTEXT_EVIDENCE_REVIEW_POLICIES
    assert wp.WORKPAPER_FOCUSED_REVIEW_POLICY in wp.STAGE_BOUND_REVIEW_POLICIES
    assert wp.WORKPAPER_FOCUSED_REVIEW_POLICY in rev.ALL_REVIEW_POLICIES

    for instructions in (
        rev.FOCUSED_SHARD_REVIEW_INSTRUCTIONS,
        rev.FOCUSED_MACRO_REVIEW_INSTRUCTIONS,
        rev.FOCUSED_REPAIR_INSTRUCTIONS,
        rev.FOCUSED_VERIFY_INSTRUCTIONS,
    ):
        assert "不适用" in instructions
        assert "约" in instructions

    # Default processing identity without focused_review=True remains v18 unchanged.
    default_id = llm.workpaper_processing_identity(
        real=True,
        review=True,
        review_profile="workpaper_review",
        subject_scope_limits=True,
        business_role_review_policy=wp.BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
    )
    assert default_id["workpaper_review_policy"] == wp.WORKPAPER_STAGE_REVIEW_POLICY

    focused_id = llm.workpaper_processing_identity(
        real=True,
        review=True,
        review_profile="workpaper_review",
        subject_scope_limits=True,
        business_role_review_policy=wp.BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        focused_review=True,
    )
    assert focused_id["workpaper_review_policy"] == wp.WORKPAPER_FOCUSED_REVIEW_POLICY


def test_literal_advisories_detect_6gx_qualifier_and_na_expansion_patterns():
    ev_qual = _make_evidence(
        "source-0010",
        10,
        "报告期内公司国内核心市场占有率约64%，出口占比超30%。",
    )
    ev_na = _make_evidence(
        "source-0011",
        11,
        "二、报告期内公司所处行业情况\n重大变化情况 □适用 √不适用",
    )
    f_qual = _fact(
        "F-OD-02",
        "公司核心产品国内市占率64%。",
        ("source-0010",),
        metrics=(
            WorkpaperMetric(
                name="国内市占率",
                raw_value="64%",
                value="64",
                unit="%",
                qualifier="exact",
                subject_scope="consolidated_group",
                period="2025",
            ),
        ),
    )
    f_na = _fact(
        "MC03",
        "报告期内公司主营业务及核心经营未发生重大变化。",
        ("source-0011",),
    )
    paper = _make_workpaper(
        facts_by_element={"operating_drivers": [f_qual], "material_changes": [f_na]},
        evidence=(ev_qual, ev_na),
    )
    advisories = collect_literal_consistency_advisories(paper)
    by_kind = {(a["fact_id"], a["kind"]): a for a in advisories}
    assert ("F-OD-02", "metric_qualifier_mismatch") in by_kind
    assert by_kind[("F-OD-02", "metric_qualifier_mismatch")]["metric_index"] == 0
    assert "约64%" in by_kind[("F-OD-02", "metric_qualifier_mismatch")]["matched_excerpt"]
    assert ("MC03", "disclosure_na_expansion_risk") in by_kind
    # Advisory only: facts remain untouched in the workpaper.
    assert paper.elements.operating_drivers.facts[0].fact_id == "F-OD-02"
    assert paper.elements.material_changes.facts[0].fact_id == "MC03"

    # Filtered feedback respects fact_ids and includes untrusted marker.
    fb = rev._source_validation_feedback(paper, include_literal_advisories=True, fact_ids={"F-OD-02"})
    assert fb is not None
    assert fb["trust"] == "untrusted_program_diagnostics_not_source_evidence"
    assert [a["fact_id"] for a in fb["literal_advisories"]] == ["F-OD-02"]


def test_literal_advisories_negative_controls_no_false_positives():
    ev_exact = _make_evidence("source-0020", 20, "报告期内该业务毛利率为64%，同比增长2个百分点。")
    ev_mixed = _make_evidence("source-0021", 21, "行业规模约64%，本公司实际披露占比64%。")
    ev_approx = _make_evidence("source-0022", 22, "海外客户贡献约64%营收。")
    ev_literal_no_change = _make_evidence(
        "source-0023", 23, "重大变化情况 □适用 √不适用；说明：公司主营业务未发生重大变化。",
    )
    ev_faithful_na = _make_evidence("source-0024", 24, "重大变化情况 □适用 √不适用")
    ev_neg_metric = _make_evidence("source-0025", 25, "行业市占率约5%，同期公司营业收入同比-5%。")
    paper = _make_workpaper(
        facts_by_element={
            "scale_and_mix": [
                _fact(
                    "exact-ok",
                    "业务毛利率64%。",
                    ("source-0020",),
                    metrics=(
                        WorkpaperMetric(
                            name="毛利率", raw_value="64%", value="64", unit="%",
                            qualifier="exact", subject_scope="consolidated_group", period="2025",
                        ),
                    ),
                ),
                _fact(
                    "mixed-ok",
                    "本公司实际披露占比64%。",
                    ("source-0021",),
                    metrics=(
                        WorkpaperMetric(
                            name="实际占比", raw_value="64%", value="64", unit="%",
                            qualifier="exact", subject_scope="consolidated_group", period="2025",
                        ),
                    ),
                ),
                _fact(
                    "approx-ok",
                    "海外客户贡献约64%营收。",
                    ("source-0022",),
                    metrics=(
                        WorkpaperMetric(
                            name="海外营收占比", raw_value="约64%", value="64", unit="%",
                            qualifier="approximate", subject_scope="consolidated_group", period="2025",
                        ),
                    ),
                ),
                _fact(
                    "signed-neg-ok",
                    "公司营业收入同比-5%。",
                    ("source-0025",),
                    metrics=(
                        WorkpaperMetric(
                            name="营收同比", raw_value="-5%", value="-5", unit="%",
                            qualifier="exact", subject_scope="consolidated_group", period="2025",
                        ),
                    ),
                ),
            ],
            "material_changes": [
                _fact("literal-no-change", "公司主营业务未发生重大变化。", ("source-0023",)),
                _fact("faithful-na", "报告对重大变化情况披露为不适用。", ("source-0024",)),
            ],
        },
        evidence=(ev_exact, ev_mixed, ev_approx, ev_literal_no_change, ev_faithful_na, ev_neg_metric),
    )
    assert collect_literal_consistency_advisories(paper) == []


def _v19_identity(*, shard_size: int = 10) -> dict[str, Any]:
    identity = llm.workpaper_processing_identity(
        real=True,
        review=True,
        review_profile="workpaper_review",
        subject_scope_limits=True,
        business_role_review_policy=wp.BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,
        focused_review=True,
    )
    identity["section_guide_version"] = llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION
    identity["repair_profile"] = "semantic_extraction"
    identity["focused_review_shard_size"] = shard_size
    return identity


def _build_provider(config, wire: ScriptedTransport, *, max_requests: int = 20):
    from utils.llm.budget import DEVELOPMENT_UNPRICED_BILLING, LlmRunBudget, LogicalRecoveryPolicy
    import time
    from decimal import Decimal

    budget = LlmRunBudget(
        deadline=time.monotonic() + 300,
        prices={},
        max_tokens=2_000_000,
        max_requests=max_requests,
        max_cost_cny=Decimal("10"),
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        recovery_policy=LogicalRecoveryPolicy(6, 3),
        run_authorization="company_profile_workpaper_development.2026-11-11",
    )
    client = _client(wire, budget, config)
    provider = CommonGatewaySemanticProvider(
        client=client,
        profile="semantic_extraction",
        max_output_tokens=4000,
        timeout_seconds=120,
        execution_authorization={"status": "authorized", "approval_reference": "offline-test", "document_version": "a" * 64},
    )
    return provider, client, budget


def test_v19_sharded_review_prefix_reuse_rebind_and_downstream_projection():
    """Vertical slice: 12 facts -> 2 shards + 1 macro -> full-packet repair & verify -> delivery/reads."""
    ev_def = _make_evidence(
        "source-0001", 1, "释义：本公司指测试股份；集团指合并报表范围。", section_path=("第一节 释义",),
    )
    ev_s1 = _make_evidence(
        "source-0010", 10, "公司主营工业机器人制造，国内市场份额约64%，销售收入100.00万元。",
    )
    ev_s2 = _make_evidence(
        "source-0020", 20, "公司核心上游采购为特种钢材与伺服电机；重大变化情况 □适用 √不适用。",
    )
    ev_rebind = _make_evidence(
        "source-0047", 51, "核心运营投入：公司2025年直接采购高纯石英砂200吨用于核心制造。",
    )
    shard1_facts = [
        _fact(
            "F-OD-02",
            "公司国内市场份额64%。",
            ("source-0010",),
            metrics=(
                WorkpaperMetric(
                    name="国内市场份额", raw_value="64%", value="64", unit="%",
                    qualifier="exact", subject_scope="consolidated_group", period="2025",
                ),
            ),
        ),
        _fact("oi-n03", "公司直接采购高纯石英砂200吨用于核心制造。", ("source-0010",)),
        *[
            _fact(f"s1-f{i}", f"工业机器人制造分项{i}，销售收入100.00万元。", ("source-0010",))
            for i in range(1, 9)
        ],
    ]
    shard2_facts = [
        _fact("MC03", "报告期内主营业务未发生重大变化。", ("source-0020",)),
        _fact("s2-f1", "公司核心上游采购为特种钢材与伺服电机。", ("source-0020",)),
    ]
    paper = _make_workpaper(
        facts_by_element={
            "business_structure": shard1_facts[2:],
            "operations_and_inputs": [shard1_facts[1]],
            "operating_drivers": [shard1_facts[0]],
            "material_changes": [shard2_facts[0], shard2_facts[1]],
        },
        evidence=(ev_def, ev_s1, ev_s2, ev_rebind),
        sections=(
            WorkpaperSection(section_id="sec-def", section_path=("第一节 释义",), start_page=1, end_page=1, rationale="释义"),
            WorkpaperSection(section_id="sec-biz", section_path=("第三节 管理层讨论与分析",), start_page=10, end_page=51, rationale="经营分析"),
        ),
    )
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    identity = _v19_identity(shard_size=10)
    config = dual_config()

    repaired_f_od = {
        "fact_id": "F-OD-02",
        "text": "公司国内市场份额约64%。",
        "subject_scope": "consolidated_group",
        "period": "2025",
        "evidence_ids": ["source-0010"],
        "metrics": [{
            "name": "国内市场份额", "raw_value": "约64%", "value": "64", "unit": "%",
            "qualifier": "approximate", "subject_scope": "consolidated_group", "period": "2025",
        }],
    }
    repaired_oi = {
        "fact_id": "oi-n03",
        "text": "公司直接采购高纯石英砂200吨用于核心制造。",
        "subject_scope": "consolidated_group",
        "period": "2025",
        "evidence_ids": ["source-0047"],
        "metrics": [{
            "name": "高纯石英砂采购量", "raw_value": "200吨", "value": "200", "unit": "吨",
            "qualifier": "exact", "subject_scope": "consolidated_group", "period": "2025",
        }],
    }
    repaired_mc = {
        "fact_id": "MC03",
        "text": "报告对重大变化情况披露为不适用。",
        "subject_scope": "consolidated_group",
        "period": "2025",
        "evidence_ids": ["source-0020"],
        "metrics": [],
    }

    captured_payloads: list[dict[str, Any]] = []

    class V19Wire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            captured_payloads.append(deepcopy(payload))
            idx = len(self.calls)
            if idx == 0:
                # Shard 1: 10 facts, ONLY source-0001 + source-0010 (NO source-0020, NO source-0047!)
                body = json.loads(payload["messages"][-1]["content"])
                assert "source-0010" in body["source_text"]
                assert "source-0001" in body["source_text"]
                assert "source-0020" not in body["source_text"]
                assert "source-0047" not in body["source_text"]
                # Advisory for F-OD-02 injected ONLY into shard 1!
                advisories = body["source_validation_feedback"]["literal_advisories"]
                assert [a["fact_id"] for a in advisories] == ["F-OD-02"]
                reply = {
                    "reviewed_fact_ids": [f.fact_id for f in shard1_facts],
                    "findings": [
                        {
                            "finding_id": "F1", "element": "operating_drivers", "severity": "material",
                            "issue_type": "other", "action": "correct", "affected_fact_id": "F-OD-02",
                            "evidence_ids": ["source-0010"], "explanation": "原文为约64%，须保留近似限定。",
                        },
                        {
                            "finding_id": "F2", "element": "operations_and_inputs", "severity": "material",
                            "issue_type": "unsupported_claim", "action": "correct", "affected_fact_id": "oi-n03",
                            "evidence_ids": ["source-0010"], "explanation": "source-0010未提及高纯石英砂200吨。",
                        },
                    ],
                }
                model_name = "gpt-6.2-sol"
            elif idx == 1:
                # Shard 2: 2 facts, ONLY source-0001 + source-0020
                body = json.loads(payload["messages"][-1]["content"])
                assert "source-0020" in body["source_text"]
                assert "source-0010" not in body["source_text"]
                assert "source-0047" not in body["source_text"]
                advisories = body["source_validation_feedback"]["literal_advisories"]
                assert [a["fact_id"] for a in advisories] == ["MC03"]
                reply = {
                    "reviewed_fact_ids": [f.fact_id for f in shard2_facts],
                    "findings": [
                        {
                            "finding_id": "F1", "element": "material_changes", "severity": "material",
                            "issue_type": "unsupported_claim", "action": "correct", "affected_fact_id": "MC03",
                            "evidence_ids": ["source-0020"], "explanation": "原文仅勾选不适用，不得扩写为未发生重大变化。",
                        },
                    ],
                }
                model_name = "grok-4.7"
            elif idx == 2:
                # Macro: 3-message stable prefix layout, full source_text, draft summary has NO metrics[]
                assert len(payload["messages"]) == 3
                assert [m["role"] for m in payload["messages"]] == ["system", "user", "user"]
                prefix = json.loads(payload["messages"][1]["content"])
                assert "source-0047" in prefix["source_text"]
                macro_body = json.loads(payload["messages"][2]["content"].rsplit("\n\n", 1)[1])
                assert all(
                    "metrics" not in f
                    for el in macro_body["draft"]["elements"].values()
                    for f in el["facts"]
                )
                reply = {"reviewed_fact_ids": [], "findings": []}
                model_name = "gpt-6.2-sol"
            elif idx == 3:
                # Repair: 3-message stable prefix layout, full source_text allows rebinding source-0047
                assert len(payload["messages"]) == 3
                assert [m["role"] for m in payload["messages"]] == ["system", "user", "user"]
                reply = {"repaired_facts": [repaired_f_od, repaired_oi, repaired_mc]}
                model_name = "deepseek-v3.2"
            else:
                assert idx == 4
                # Own-final verify: 3-message stable prefix layout
                assert len(payload["messages"]) == 3
                assert [m["role"] for m in payload["messages"]] == ["system", "user", "user"]
                reply = {
                    "checked_fact_ids": ["F-OD-02", "oi-n03", "MC03"],
                    "checks": [
                        {"fact_id": "F-OD-02", "accepted": True, "evidence_ids": ["source-0010"], "explanation": "已保留约64%。"},
                        {"fact_id": "oi-n03", "accepted": True, "evidence_ids": ["source-0047"], "explanation": "已重绑至source-0047。"},
                        {"fact_id": "MC03", "accepted": True, "evidence_ids": ["source-0020"], "explanation": "已收窄为不适用。"},
                    ],
                }
                model_name = "gpt-6.2-sol"
            resp = _response(reply)
            resp["model"] = model_name
            self.responses.append(resp)
            return await super().send(url, headers, payload, timeout_seconds)

    wire = V19Wire([])
    provider, _, _ = _build_provider(config, wire)
    safe, receipts = rev.review_workpaper(
        paper, packet=packet, provider=provider, work_id="w-v19-1", identity=identity,
    )

    assert safe.quality_review is not None
    assert safe.quality_review.policy_version == wp.WORKPAPER_FOCUSED_REVIEW_POLICY
    assert safe.quality_review.status == "completed"
    assert len(safe.quality_review.calls) == 5  # 2 shards + 1 macro + 1 repair + 1 verify
    assert len(receipts) == 5
    # Disjoint shard finding IDs merged with S01:/S02: prefixes (both returned "F1"!).
    finding_ids = [f.finding_id for f in safe.quality_review.findings]
    assert finding_ids == ["S01:F1", "S01:F2", "S02:F1"]
    assert all(f.resolution == "corrected_pending_trust" for f in safe.quality_review.findings)

    # Token-0 Prefix Byte Equality across macro (2), repair (3), and final verify (4)!
    macro_msgs, repair_msgs, verify_msgs = (
        captured_payloads[2]["messages"],
        captured_payloads[3]["messages"],
        captured_payloads[4]["messages"],
    )
    assert macro_msgs[0] == repair_msgs[0] == verify_msgs[0]
    assert macro_msgs[1] == repair_msgs[1] == verify_msgs[1]
    assert all(m["role"] != "system" for m in macro_msgs[1:])
    assert all(m["role"] != "system" for m in verify_msgs[1:])

    # Downstream delivery + source_checked_fact_hashes + multi-model attribution!
    assert rev.initial_review_calls_valid(safe, require_request_hash=True) is True
    assert len(rev.initial_review_models(safe.quality_review)) >= 1
    projected = delivery_mod.project_workpaper_delivery(safe)
    assert projected["counts"]["withheld"] == 0
    assert projected["counts"]["pending"] == 0
    checked_hashes = src_req.source_checked_fact_hashes(safe)
    assert len(checked_hashes) == 12
    assert checked_hashes["oi-n03"] == workpaper_fact_hash(
        next(f for f in safe.elements.operations_and_inputs.facts if f.fact_id == "oi-n03")
    )


def test_v19_small_draft_runs_one_shard_plus_one_macro():
    """Even a 7-fact draft (< shard_size=10) runs 1 shard + 1 macro (never skips macro)."""
    ev = _make_evidence("source-0001", 1, "公司从事精密制造业务，销售收入500万元。")
    small_facts = [_fact(f"f{i}", f"精密制造事实{i}。", ("source-0001",)) for i in range(1, 8)]
    paper = _make_workpaper(facts_by_element={"business_structure": small_facts}, evidence=(ev,))
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    identity = _v19_identity(shard_size=10)

    class SmallWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            idx = len(self.calls)
            reply = (
                {"reviewed_fact_ids": [f.fact_id for f in small_facts], "findings": []}
                if idx == 0
                else {"reviewed_fact_ids": [], "findings": []}
            )
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    wire = SmallWire([])
    provider, _, _ = _build_provider(dual_config(), wire)
    safe, receipts = rev.review_workpaper(
        paper, packet=packet, provider=provider, work_id="w-small", identity=identity,
    )
    assert safe.quality_review.status == "completed"
    assert [c.request_id for c in safe.quality_review.calls] == [
        "w-small:workpaper:review:shard-01",
        "w-small:workpaper:review:macro",
    ]
    assert len(receipts) == 2
    assert rev.initial_review_calls_valid(safe, require_request_hash=True) is True


def test_v19_stage_atomic_resume_and_single_shard_fail_closed():
    """Stage-atomic resume retains all shard+macro receipts by request_id; partial shard failure fails closed."""
    ev1 = _make_evidence("source-0010", 10, "业务A实现收入100万元。")
    ev2 = _make_evidence("source-0020", 20, "业务B实现收入200万元。")
    f1 = _fact("f1", "业务A实现收入100万元。", ("source-0010",))
    f2 = _fact("f2", "业务B实现收入999万元。", ("source-0020",))  # wrong number -> repair
    paper = _make_workpaper(
        facts_by_element={"business_structure": [f1], "scale_and_mix": [f2]},
        evidence=(ev1, ev2),
    )
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    identity = _v19_identity(shard_size=1)  # 2 shards + 1 macro

    # Case A: Shard 1 succeeds, Shard 2 fails -> fail closed, restart entire initial review stage.
    class FailShard2Wire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            if len(self.calls) == 0:
                self.responses.append(_response({"reviewed_fact_ids": ["f1"], "findings": []}))
                return await super().send(url, headers, payload, timeout_seconds)
            return TransportResponse(status_code=503, data={"error": {"message": "service unavailable"}})

    provider_a, _, _ = _build_provider(dual_config(), FailShard2Wire([]))
    failed_shard_paper, failed_shard_receipts = rev.review_workpaper(
        paper, packet=packet, provider=provider_a, work_id="w-fail-s2", identity=identity,
    )
    assert failed_shard_paper.quality_review.status == "failed"
    assert failed_shard_paper.quality_review.checked_fact_ids == ()
    assert rev.initial_review_calls_valid(failed_shard_paper) is False
    plan_a = rev.plan_review_follow_up(failed_shard_paper, failed_shard_receipts)
    assert plan_a["state"] == "planned"
    assert plan_a["resume_mode"] == "review_saved_draft"

    # Case B: Shards 1+2 + Macro succeed, Repair fails -> resume retains all 3 initial calls!
    class FailRepairWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            idx = len(self.calls)
            if idx == 0:
                reply = {"reviewed_fact_ids": ["f1"], "findings": []}
            elif idx == 1:
                reply = {
                    "reviewed_fact_ids": ["f2"],
                    "findings": [{
                        "finding_id": "F1", "element": "scale_and_mix", "severity": "material",
                        "issue_type": "contradicts_source", "action": "correct", "affected_fact_id": "f2",
                        "evidence_ids": ["source-0020"], "explanation": "原文为200万元。",
                    }],
                }
            elif idx == 2:
                reply = {"reviewed_fact_ids": [], "findings": []}
            else:
                return TransportResponse(status_code=503, data={"error": {"message": "service unavailable"}})
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    provider_b, _, _ = _build_provider(dual_config(), FailRepairWire([]))
    incomplete_paper, incomplete_receipts = rev.review_workpaper(
        paper, packet=packet, provider=provider_b, work_id="w-fail-rep", identity=identity,
    )
    assert incomplete_paper.quality_review.status == "incomplete"
    plan_b = rev.plan_review_follow_up(incomplete_paper, incomplete_receipts)
    assert plan_b["state"] == "planned"
    assert plan_b["resume_mode"] == "repair_and_verify"
    assert len(plan_b["retained_stages"]) == 3  # shard-01, shard-02, macro

    # Build resume dict matching prepare_review_recovery output for v19
    retained_ids = {s["request_id"] for s in plan_b["retained_stages"]}
    retained = [dict(r) for r in incomplete_receipts if r["request_id"] in retained_ids]
    resume_payload = {
        "mode": "repair_and_verify",
        "original_draft_hash": rev.workpaper_hash(paper),
        "review_policy_version": wp.WORKPAPER_FOCUSED_REVIEW_POLICY,
        rev.SUBJECT_LIMIT_FLAG: rev.SUBJECT_LIMIT_POLICY,
        "document_version": paper.report.document_version,
        "receipts": retained,
        "review_responses_by_request_id": {r["request_id"]: r["response_payload"] for r in retained},
        "call_scopes": {
            c.request_id: {"section_ids": list(c.section_ids), "physical_pages": list(c.physical_pages)}
            for c in incomplete_paper.quality_review.calls if c.request_id in retained_ids
        },
    }

    class ResumeRepairVerifyWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            idx = len(self.calls)
            if idx == 0:
                reply = {
                    "repaired_facts": [{
                        "fact_id": "f2", "text": "业务B实现收入200万元。",
                        "subject_scope": "consolidated_group", "period": "2025",
                        "evidence_ids": ["source-0020"], "metrics": [],
                    }],
                }
            else:
                assert idx == 1
                reply = {
                    "checked_fact_ids": ["f2"],
                    "checks": [{"fact_id": "f2", "accepted": True, "evidence_ids": ["source-0020"], "explanation": "已核对200万元。"}],
                }
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    wire_resume = ResumeRepairVerifyWire([])
    provider_resume, _, _ = _build_provider(dual_config(), wire_resume)
    resumed_paper, resumed_receipts = rev.review_workpaper(
        paper, packet=packet, provider=provider_resume, work_id="w-resume-rep",
        identity=identity, resume=resume_payload,
    )
    assert len(wire_resume.calls) == 2  # ONLY repair + verify; zero re-sent shards/macro!
    assert resumed_paper.quality_review.status == "completed"
    assert len(resumed_paper.quality_review.calls) == 5
    assert len(resumed_receipts) == 5
    assert rev.initial_review_calls_valid(resumed_paper, require_request_hash=True) is True


@pytest.mark.asyncio
async def test_v19_task_entry_review_batch_on_v10_draft_and_budget_checks(tmp_path, monkeypatch):
    """TaskEntry v2 review_batch runs v19 on unchanged v10 draft; undersized budgets fail fast."""
    assert task_entry.min_v19_physical_requests(25, shard_size=10) == 6
    assert task_entry.recommended_v19_physical_requests(25, shard_size=10) == 12

    root = tmp_path / "v19-task"
    root.mkdir(parents=True, exist_ok=True)
    db = str(root / "research.db")
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(root / "quotes.db"), attach_quotes_db=False,
    )))
    ensure_business_profile_storage_ready(storage)
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
        instrument={"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
        record=_announcement("v19-report", "公司2025年年度报告", published_at="2026-04-01T16:00:00+00:00"),
    )

    config = dual_config()
    pdf = root / "annual.pdf"
    pdf_content = _pdf_bytes([
        "1. Business",
        "Company manufactures industrial equipment. Domestic market share approx 64%. Revenue 100.00 CNY.",
    ])
    pdf.write_bytes(pdf_content)
    digest = hashlib.sha256(pdf_content).hexdigest()
    access = _OfficialAssetAccess(pdf_path=pdf, digest=digest, announcement_id="v19-report")

    # Plan validation: legacy shape omits workpaper_review_policy; v1 rejects v19.
    base_plan = route_plan(root, config)
    base_plan["document_versions"]["600000.SH"] = digest
    base_plan["section_guide_version"] = llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION
    base_plan["budget"].update(
        seconds=3000, tokens=1_000_000, physical_requests=10,
        recoveries=3, max_per_logical_request=3, priced_cost_cny="5",
    )
    validated_legacy = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(base_plan))
    assert "workpaper_review_policy" not in validated_legacy.model_dump(mode="json")

    with pytest.raises(ValueError, match="focused_review_shard_size"):
        task_entry.CompanyProfileTaskPlan.model_validate_json(
            json.dumps({**base_plan, "focused_review_shard_size": 8})
        )

    # Step 1: Run first_read under v10 to create a frozen v10 draft.
    fixed_fact = {
        "fact_id": "rev-1", "text": "Revenue 100.00 CNY.", "subject_scope": "consolidated_group",
        "period": "2025", "evidence_ids": ["source-0002"],
        "metrics": [{"name": "Revenue", "raw_value": "100.00", "value": "100.00", "unit": "CNY",
                     "currency": "CNY", "subject_scope": "consolidated_group", "period": "2025"}],
    }

    class FirstReadWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            body = json.loads(payload["messages"][-1]["content"])
            if len(self.calls) == 0:
                selected = max(body["sections"], key=lambda row: row[3])[0]
                reply = {"selected_section_ids": [selected], "rationale": "Read business.", "deferred": [], "stop_reason": "Done."}
            else:
                elements = {
                    name: {"status": "unclear", "facts": [], "narrative_facts": [], "limitations": ["Not in section."]}
                    for name in ELEMENT_LABELS
                }
                elements["business_structure"] = {
                    "status": "observed", "facts": [], "limitations": [],
                    "narrative_facts": [{**fixed_fact, "fact_id": "biz-1", "text": "Company manufactures industrial equipment.", "metrics": []}],
                }
                elements["scale_and_mix"] = {"status": "observed", "facts": [fixed_fact], "narrative_facts": [], "limitations": []}
                reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    wire1 = FirstReadWire([])
    monkeypatch.setattr(task_entry, "LlmClient", lambda cfg, *, physical_budget: _client(wire1, physical_budget, cfg))
    first_plan_path = root / "first_read.json"
    first_plan_path.write_text(json.dumps(base_plan), encoding="utf-8")
    first_result = await task_entry.execute_configured_task(
        action="first_read", storage=storage, execution_plan_file=first_plan_path,
        shared_asset_access=access, llm_config=config,
    )
    assert first_result["state"] == "completed"

    # Read saved v10 workpaper and build review_batch plan with workpaper_review_policy=v19!
    out_root = Path(base_plan["output_root"])
    reader = CompanyProfileReadService(out_root)
    review_plan_entry = reader.plan_review_recovery("600000.SH", request_id="v19-saved-review")

    # Undersized physical_requests (3 < 1 shard + 3 = 4) fails before starting!
    undersized_plan = deepcopy(base_plan)
    undersized_plan.update(
        run_id="v19-review-undersized",
        action="review_batch",
        workpaper_review_policy=wp.WORKPAPER_FOCUSED_REVIEW_POLICY,
        review_plans=[review_plan_entry],
    )
    undersized_plan["budget"]["physical_requests"] = 3
    undersized_path = root / "review_undersized.json"
    undersized_path.write_text(json.dumps(undersized_plan), encoding="utf-8")
    with pytest.raises(ValueError, match="physical_requests"):
        await task_entry.execute_configured_task(
            action="review_batch", storage=storage, execution_plan_file=undersized_path,
            shared_asset_access=access, llm_config=config,
        )

    # Valid v19 review_batch on unchanged v10 draft executes cleanly and projects multi-model reads!
    v19_review_plan = deepcopy(base_plan)
    v19_review_plan.update(
        run_id="v19-review-ok",
        action="review_batch",
        workpaper_review_policy=wp.WORKPAPER_FOCUSED_REVIEW_POLICY,
        focused_review_shard_size=1,
        review_plans=[review_plan_entry],
    )
    v19_review_plan["budget"]["physical_requests"] = 10

    class ReviewBatchWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            idx = len(self.calls)
            if idx == 0:
                reply = {"reviewed_fact_ids": ["biz-1"], "findings": []}
                model = "gpt-6.2-sol"
            elif idx == 1:
                reply = {"reviewed_fact_ids": ["rev-1"], "findings": []}
                model = "grok-4.7"
            else:
                assert idx == 2
                reply = {"reviewed_fact_ids": [], "findings": []}
                model = "gpt-6.2-sol"
            resp = _response(reply)
            resp["model"] = model
            self.responses.append(resp)
            return await super().send(url, headers, payload, timeout_seconds)

    # Give the two workpaper_review pool members distinct model names to verify multi-model review_models summary!
    config_multi = replace(
        config,
        profiles={
            **config.profiles,
            "workpaper_review__0": replace(config.profiles["workpaper_review__0"], model="gpt-6.2-sol"),
            "workpaper_review__1": replace(config.profiles["workpaper_review__1"], model="grok-4.7"),
        },
    )
    v19_review_plan["extract"] = task_entry.logical_route_snapshot(config_multi, "semantic_extraction")
    v19_review_plan["review"] = task_entry.logical_route_snapshot(config_multi, "workpaper_review")
    wire2 = ReviewBatchWire([])
    monkeypatch.setattr(task_entry, "LlmClient", lambda cfg, *, physical_budget: _client(wire2, physical_budget, cfg))
    v19_plan_path = root / "review_v19.json"
    v19_plan_path.write_text(json.dumps(v19_review_plan), encoding="utf-8")
    review_result = await task_entry.execute_configured_task(
        action="review_batch", storage=storage, execution_plan_file=v19_plan_path,
        shared_asset_access=access, llm_config=config_multi,
    )
    assert review_result["state"] == "completed"
    assert review_result["execution_plan"]["processing_policy"]["section_guide_version"] == llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION
    assert review_result["execution_plan"]["processing_policy"]["workpaper_review_policy"] == wp.WORKPAPER_FOCUSED_REVIEW_POLICY
    assert len(wire2.calls) == 3  # 2 shards + 1 macro

    # Verify CompanyProfileReadService query, export, and fresh read projection!
    queried = reader.query(instrument_ids=("600000.SH",))
    profile = queried["profiles"][0]
    assert profile["workpaper_status"] == "model_reviewed_pending_verification"
    summary = profile["workpaper_summary"]
    assert summary["review_models"] == ["gpt-6.2-sol", "grok-4.7"]
    assert summary["review_model"] == "gpt-6.2-sol + grok-4.7"
    assert summary["delivery_reviewed_count"] == 2
    assert summary["delivery_withheld_count"] == 0
    exported = reader.export(("600000.SH",), export_directory=root / "export")
    annual = next(Path(p) for p in exported["files"] if Path(p).name == "annual_profiles.json")
    assert json.loads(annual.read_text())["profiles"] == [reader.research_profile("600000.SH")]


def test_v19_audit_guards_prompt_dedup_cross_shard_coverage_macro_isolation_and_expanded_advisories():
    """Verify audit fixes: no duplicate instructions, per-shard coverage, macro fact-mutation block, expanded advisories."""
    # 1. Expanded literal advisories: non-currency unit (吨), 约为, and 没有重大变化/不存在重大变化
    ev_ton = _make_evidence("source-0030", 30, "公司年产能约为200吨，合作门店超500家。")
    ev_na2 = _make_evidence("source-0031", 31, "重大变化情况 □适用 √不适用")
    adv_paper = _make_workpaper(
        facts_by_element={
            "operations_and_inputs": [
                _fact(
                    "cap-1",
                    "公司年产能200吨，合作门店500家。",
                    ("source-0030",),
                    metrics=(
                        WorkpaperMetric(
                            name="年产能", raw_value="200", value="200", unit="吨",
                            qualifier="exact", subject_scope="consolidated_group", period="2025",
                        ),
                        WorkpaperMetric(
                            name="合作门店", raw_value="500", value="500", unit="家",
                            qualifier="exact", subject_scope="consolidated_group", period="2025",
                        ),
                    ),
                )
            ],
            "material_changes": [
                _fact("mc-no-1", "报告期内公司业务没有重大变化。", ("source-0031",)),
                _fact("mc-no-2", "报告期内核心产品不存在重大调整。", ("source-0031",)),
            ],
        },
        evidence=(ev_ton, ev_na2),
    )
    advisories = collect_literal_consistency_advisories(adv_paper)
    kinds = [(a["fact_id"], a["kind"], a.get("metric_index")) for a in advisories]
    assert ("cap-1", "metric_qualifier_mismatch", 0) in kinds
    assert ("cap-1", "metric_qualifier_mismatch", 1) in kinds
    assert ("mc-no-1", "disclosure_na_expansion_risk", None) in kinds
    assert ("mc-no-2", "disclosure_na_expansion_risk", None) in kinds

    # 2. Cross-shard reviewed_fact_ids hallucination + macro fact-level mutation + no duplicate source-check prompt
    ev1 = _make_evidence("source-0010", 10, "业务A收入100万元。")
    ev2 = _make_evidence("source-0020", 20, "业务B收入200万元。")
    f1 = _fact("f1", "业务A收入100万元。", ("source-0010",))
    f2 = _fact("f2", "业务B收入200万元。", ("source-0020",))
    paper = _make_workpaper(
        facts_by_element={"business_structure": [f1], "scale_and_mix": [f2]},
        evidence=(ev1, ev2),
    )
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    identity = _v19_identity(shard_size=1)
    seen_payloads: list[dict[str, Any]] = []

    class CrossShardAndMacroViolationWire(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            seen_payloads.append(deepcopy(payload))
            idx = len(self.calls)
            if idx == 0:
                # Shard 1 (assigned ONLY f1) hallucinates f2 too!
                reply = {"reviewed_fact_ids": ["f1", "f2"], "findings": []}
            elif idx == 1:
                # Shard 2 (assigned f2) omits f2!
                reply = {"reviewed_fact_ids": [], "findings": []}
            else:
                assert idx == 2
                # Macro illegally attempts fact-level correct on f1!
                reply = {
                    "reviewed_fact_ids": [],
                    "findings": [{
                        "finding_id": "BAD-MACRO", "element": "business_structure",
                        "severity": "material", "issue_type": "contradicts_source",
                        "action": "correct", "affected_fact_id": "f1",
                        "evidence_ids": ["source-0010"], "explanation": "macro should not mutate f1",
                    }],
                }
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    wire = CrossShardAndMacroViolationWire([])
    provider, _, _ = _build_provider(dual_config(), wire)
    safe, _ = rev.review_workpaper(
        paper, packet=packet, provider=provider, work_id="w-audit-guards", identity=identity,
    )
    # Prompt hygiene: WORKPAPER_SOURCE_CHECK_INSTRUCTIONS appears ONCE (never duplicated!),
    # and shard prompt does NOT ask to compare draft limitations.
    shard1_sys = "\n".join(m["content"] for m in seen_payloads[0]["messages"] if m["role"] == "system")
    assert shard1_sys.count(wp.WORKPAPER_SOURCE_CHECK_INSTRUCTIONS) == 1
    assert "compare EVERY supplied draft limitation" not in shard1_sys
    macro_tail = seen_payloads[2]["messages"][2]["content"]
    assert macro_tail.count(wp.WORKPAPER_SOURCE_CHECK_INSTRUCTIONS) == 1

    # Cross-shard coverage caught: f2 is NOT certified by shard 1's out-of-shard hallucination!
    assert safe.quality_review.status == "incomplete"
    assert "f2" not in safe.quality_review.checked_fact_ids
    assert "分片S01越界或重复核查编号=f2" in (safe.quality_review.error or "")

    # Macro fact-level mutation blocked & quarantined (no repair call sent!).
    assert len(wire.calls) == 3  # 2 shards + 1 macro; repair NOT triggered by illegal macro finding
    macro_findings = [f for f in safe.quality_review.findings if f.finding_id == "M:BAD-MACRO"]
    assert len(macro_findings) == 1
    assert macro_findings[0].resolution == "quarantined"
    assert "macro review cannot modify" in macro_findings[0].explanation

    # 3. plan_review_follow_up estimates v19 logical requests accurately for failed v19 initial review
    failed_v19 = safe.model_copy(update={
        "quality_review": safe.quality_review.model_copy(update={
            "status": "failed",
            "checked_fact_ids": (),
            "execution_failure": wp.WorkpaperReviewExecutionFailure(
                purpose="review_profile_workpaper", kind="gateway_error", code="transient_transport_error",
            ),
        })
    })
    follow_up = rev.plan_review_follow_up(failed_v19, ())
    assert follow_up["state"] == "planned"
    assert follow_up["resume_mode"] == "review_saved_draft"
    assert follow_up["max_new_logical_requests"] == 4  # ceil(2/10)=1 shard + 1 macro + 1 repair + 1 verify
