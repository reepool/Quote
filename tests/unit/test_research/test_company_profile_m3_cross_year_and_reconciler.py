"""Offline unit tests for Phase 2 Milestone 3:
- S5d PDF-native audit opinion extraction (all 7 types + CSRC checkbox negation guard + Read Index/API propagation)
- Mode I1 navigation reuse (>=85% reuse saves selection LLM call, expansion auto-append, <85% fallback, restructuring/M&A pre-escalation)
- Mode I1 strictly number-free prior entity checklist + open gaps + expected plan hints
- Mode I1 diff-weighted v19 focused review sharding (100% coverage)
- Mode F1 structural-change & accounting_reclassification prompt overlays
- Mode F2 strict zero-prior-context + transition-year BusinessRegime dual-basis metadata
- Upward-only mid-run escalation (I1 -> F1 -> F2; never downgrade F1/F2)
- Independent cross-year semantic reconciler (projected effective facts incl. enrichments & excl. withheld,
  organic_expansion / ma_acquisition / prior_year_coverage_fill, accounting_reclassification comparable=False,
  regime_superseded)
- 0-LLM unexplained_disappearance full-PDF sweep guard (omission / merged_or_renamed / unmentioned)
- Dynamic S4d prior_baseline_revised_after_reconciliation on /diff (immutable JSON untouched)
- Decoupled evolution persistence failure resilience & batch update_strategy='reconcile_only' idempotent backfill
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

import pytest

from research.company_profile.audit_opinion import (
    build_regime_metadata,
    detect_restructuring_transition_year,
    extract_audit_opinion_from_pages,
)
from research.company_profile.batch_service import run_company_profile_annual_batch
from research.company_profile.cross_year_reconciler import (
    extract_projected_effective_facts,
    persist_cross_year_evolution,
    reconcile_cross_year_profiles,
    run_batch_reconcile_only,
    run_unexplained_disappearance_guard,
)
from research.company_profile.cross_year_strategy import (
    NAVIGATION_REUSE_SOURCE_LABEL,
    build_cross_year_processing_context,
    build_i1_prior_context,
    evaluate_mid_run_escalation,
    partition_facts_diff_weighted,
    plan_i1_navigation_reuse,
)
from research.company_profile.evolution import (
    build_same_year_revision_evolution,
    load_profile_evolution_diff,
)
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import (
    CompanyProfileResearchWriter,
    CompanyProfileRuntimeRecordV3,
    CompanyProfileStageRuntime,
)
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_schema import CompanyProfileWorkpaper
from research.company_profile.workpaper_sections import index_sections
from research.company_profile.workpaper_validation import WorkpaperFact, WorkpaperMetric
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _Provider, _report
from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review, use_review


def _make_record(
    writer: CompanyProfileResearchWriter,
    *,
    work_id: str,
    instrument_id: str = "600701.SH",
    report_period: str = "2024-12-31",
    published_at: str = "2025-04-20T00:00:00+00:00",
    document_version: str = "doc-fy24",
    pages: Any = PAGES,
    extra_proc: dict[str, Any] | None = None,
    with_review: bool = True,
) -> CompanyProfileRuntimeRecordV3:
    runtime = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    report = _report().model_copy(
        update={
            "instrument_id": instrument_id,
            "report_period": report_period,
            "published_at": published_at,
            "document_version": document_version,
        }
    )
    proc = dict(workpaper_processing_identity(real=False))
    if extra_proc:
        proc.update(extra_proc)
    item = {"work_id": work_id, "report": report, "pages": pages, "processing_identity": proc}
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    rec = CompanyProfileRuntimeRecordV3.model_validate_json(writer.latest_path().read_bytes())
    if with_review:
        rec = rec.model_copy(update={"workpaper": model_review(rec.workpaper, status="completed")})
        writer.persist(rec)
    return rec


def _make_fact(
    fid: str,
    text: str,
    evidence_ids: tuple[str, ...],
    *,
    metrics: tuple[WorkpaperMetric, ...] = (),
    period: str = "2025",
) -> WorkpaperFact:
    return WorkpaperFact(
        fact_id=fid,
        text=text,
        subject_scope="consolidated_group",
        period=period,
        evidence_ids=evidence_ids,
        metrics=metrics,
    )


def test_audit_opinion_all_7_types_negation_guard_and_runtime_propagation(tmp_path):
    cases = [
        ("disclaimer", [{"page": 2, "text": "会计师事务所出具无法表示意见的审计报告。"}], True, True),
        ("adverse", [{"page": 2, "text": "审计意见类型：否定意见。"}], True, True),
        ("qualified", [{"page": 3, "text": "审计机构出具保留意见的审计报告。"}], True, False),
        (
            "unqualified_with_going_concern",
            [{"page": 2, "text": "我们发表了无保留意见，但提醒关注与持续经营相关的重大不确定性。"}],
            True,
            False,
        ),
        (
            "unqualified_with_emphasis",
            [{"page": 2, "text": "标准无保留意见（带强调事项段的无保留意见）。"}],
            False,
            False,
        ),
        ("unqualified", [{"page": 2, "text": "会计师事务所为本公司出具了标准无保留意见的审计报告。"}], False, False),
        (
            "unqualified",
            [
                {
                    "page": 2,
                    "text": "非标准审计报告的说明 □适用 ☑不适用\n会计师事务所出具了标准无保留意见的审计报告。\n",
                }
            ],
            False,
            False,
        ),
        ("unknown", [{"page": 1, "text": "本期无审计摘要。"}], False, False),
    ]
    for expected_type, pages, exp_warn, exp_disc in cases:
        res = extract_audit_opinion_from_pages(pages)
        assert res.opinion_type == expected_type, (expected_type, res)
        assert res.source_reliability_warning is exp_warn
        assert res.audit_disclaimer_caution is exp_disc
        if expected_type != "unknown":
            assert res.evidence_page is not None and res.excerpt

    # Runtime _publish auto-attaches audit_opinion into processing_identity and surfaces in Read Index/service.
    out = tmp_path / "audit_out"
    writer = CompanyProfileResearchWriter(out)
    audit_pages = tuple(
        [{"page": 1, "text": "重要提示\n本公司被出具保留意见的审计报告。\n"}, *PAGES[1:]]
    )
    _make_record(writer, work_id="w-aud-1", document_version="doc-aud-1", pages=audit_pages)
    reader = CompanyProfileReadService(out)
    reader.ensure_index()
    prof = reader.research_profile("600701.SH")
    assert prof["freshness_and_lifecycle"]["audit_opinion_type"] == "qualified"
    idx_res = reader.research_profile_index(audit_opinion_type="qualified")
    assert idx_res["total"] == 1
    assert idx_res["profiles"][0]["work_id"] == "w-aud-1"


def test_i1_navigation_reuse_number_free_context_and_diff_weighted_sharding():
    # Build prior & new pages with matching section tree + newly added expansion subsection.
    prior_pages = (
        {"page": 1, "text": "目录\n第三节 经营分析........2\n第四节 其他........4\n"},
        {"page": 2, "text": "第三节 经营分析\n一、主要业务\n公司提供半导体封测与智能终端模组服务，2024年营业收入123.45亿元，占比68.9%。\n"},
        {"page": 3, "text": "二、收入分析\n科目 本期 上期\n营业收入 123.45 100.00\n"},
        {"page": 4, "text": "第四节 其他\n其他披露。\n"},
    )
    new_pages = (
        {"page": 1, "text": "目录\n第三节 经营分析........2\n第四节 人工智能业务进展........4\n第五节 其他........5\n"},
        {"page": 2, "text": "第三节 经营分析\n一、主要业务\n公司提供半导体封测与智能终端模组服务。\n"},
        {"page": 3, "text": "二、收入分析\n科目 本期 上期\n营业收入 150.00 123.45\n"},
        {"page": 4, "text": "第四节 人工智能业务进展\n公司拓展AI算力服务器液冷模块业务。\n"},
        {"page": 5, "text": "第五节 其他\n其他披露。\n"},
    )
    p_idx = index_sections(prior_pages)
    n_idx = index_sections(new_pages)
    prior_sel = [s for s in p_idx if "经营分析" in s.section_path[-1]]
    plan = plan_i1_navigation_reuse(prior_sel, n_idx, max_section_characters=80_000, max_selected_total_characters=120_000)
    assert plan.reuse_accepted is True
    assert plan.title_coverage >= 0.85
    assert len(plan.appended_new_subsection_ids) == 1

    # Actual run_workpaper with I1 reuse MUST skip select_profile_sections LLM call!
    prov = _Provider()
    proc = {
        **workpaper_processing_identity(real=False),
        "cross_year_strategy": {
            "mode": "I1",
            "prior_sections": [s.model_dump(mode="json") for s in prior_sel],
        },
    }
    run_res = run_workpaper(
        report=_report().model_copy(update={"document_version": "doc-i1-new"}),
        pages=PAGES,
        processing_identity=proc,
        provider=prov,
        work_id="w-i1-run",
    )
    assert all(c["purpose"] != "select_profile_sections" for c in prov.calls)
    assert run_res.workpaper.generation.selection.source_label == NAVIGATION_REUSE_SOURCE_LABEL

    # Low coverage (<85%) falls back to LLM selection.
    diff_idx = index_sections(({"page": 1, "text": "第三节 完全重组后业务架构\n内容。\n"},))
    low_plan = plan_i1_navigation_reuse(prior_sel, diff_idx)
    assert low_plan.reuse_accepted is False
    assert low_plan.escalation_mode is None

    # New restructuring heading escalates pre-extraction to F2; M&A escalates to F1.
    rs_idx = index_sections((*new_pages, {"page": 6, "text": "第六节 重大资产重组说明\n重组详情。\n"}))
    rs_plan = plan_i1_navigation_reuse(prior_sel, rs_idx)
    assert rs_plan.reuse_accepted is False and rs_plan.escalation_mode == "F2"

    ma_idx = index_sections((*new_pages, {"page": 6, "text": "第六节 非同一控制下企业合并\n并购详情。\n"}))
    ma_plan = plan_i1_navigation_reuse(prior_sel, ma_idx)
    assert ma_plan.reuse_accepted is False and ma_plan.escalation_mode == "F1"

    # Strictly number-free I1 prior checklist.
    i1_ctx = build_i1_prior_context(
        run_res.workpaper,
        prior_open_gaps=("缺失海外客户集中度明细",),
        prior_pending_plans=("预计明年投产晶圆级封测产线",),
    )
    assert i1_ctx.sanitized_verified_no_digits is True
    for ent in i1_ctx.prior_entity_checklist:
        assert not any(ch.isdigit() for ch in ent), ent
    assert len(i1_ctx.prior_open_gaps) == 1
    assert len(i1_ctx.prior_pending_plans) == 1

    # Diff-weighted sharding covers 100% of facts; risky/numeric facts get tight shards.
    wp_d = run_res.workpaper.model_dump(mode="json")
    base_ev = wp_d["evidence"][0]["evidence_id"]
    for i in range(10):
        wp_d["elements"]["business_structure"]["facts"].append(
            _make_fact(f"qual-{i}", f"公司稳定开展业务线名称{chr(65 + i)}。", (base_ev,)).model_dump(mode="json")
        )
    wp_big = CompanyProfileWorkpaper.model_validate(wp_d)
    # Pass wp_big as prior_paper so the 10 unchanged qualitative facts go into a wider shard (> 4).
    shards = partition_facts_diff_weighted(wp_big, wp_big, default_shard_size=4)
    all_ids = [f.fact_id for sh in shards for _e, f in sh]
    assert len(all_ids) == len(set(all_ids)) == 12
    assert any(len(sh) > 4 for sh in shards)  # stable qualitative facts packed in wider shard


def test_f1_f2_regime_transition_and_upward_only_escalation():
    f1_ctx = build_cross_year_processing_context("F1")
    assert f1_ctx.prior_context_omitted is True
    assert "accounting_reclassification" in f1_ctx.extraction_overlay
    assert "partial_period_consolidation" in f1_ctx.extraction_overlay

    is_trans, ttype = detect_restructuring_transition_year(
        fiscal_year=2025, closing_date="2025-07-15", titles=("关于完成重大资产重组的公告",)
    )
    assert is_trans is True and ttype == "major_asset_restructuring"
    regime = build_regime_metadata(
        "600701.SH", 2025, predecessor_regime_id="regime-2024-old",
        regime_transition_type=ttype, effective_date="2025-07-15",
        is_transition_year=True, closing_date="2025-07-15",
    )
    assert regime.predecessor_regime_id == "regime-2024-old"
    assert regime.comparison_basis == "dual_basis_statutory_and_ongoing_post_restructuring"
    assert regime.transition_year_warning is not None

    f2_ctx = build_cross_year_processing_context(
        "F2", regime_id=regime.regime_id, is_transition_year=True,
        transition_year_warning=regime.transition_year_warning,
    )
    assert f2_ctx.prior_context_omitted is True
    assert f2_ctx.i1_prior_context is None
    assert "dual basis" in f2_ctx.extraction_overlay

    # Upward-only escalation: I1 -> F1, I1 -> F2, F1 -> F2; never downgrade F1/F2.
    assert evaluate_mid_run_escalation("I1", new_core_segment=True).target_mode == "F1"
    assert evaluate_mid_run_escalation("I1", core_product_churn_ratio=0.45).target_mode == "F1"
    assert evaluate_mid_run_escalation("I1", primary_category_replaced=True).target_mode == "F1"
    assert evaluate_mid_run_escalation("I1", regime_reset_detected=True).target_mode == "F2"
    assert evaluate_mid_run_escalation("F1").escalated is False
    assert evaluate_mid_run_escalation("F1").target_mode == "F1"
    assert evaluate_mid_run_escalation("F2").escalated is False
    assert evaluate_mid_run_escalation("F2").target_mode == "F2"


def test_cross_year_reconciler_disappearance_guard_and_s4d_staleness(tmp_path, monkeypatch):
    out = tmp_path / "rec_out"
    writer = CompanyProfileResearchWriter(out)
    r24 = _make_record(writer, work_id="w-cy-24", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h24-v1")
    r25 = _make_record(writer, work_id="w-cy-25", report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="h25-v1")

    # Exclude withheld fact from projected effective facts.
    r24_wh = r24.model_copy(
        update={"workpaper": bind_workpaper_use_review(r24.workpaper, use_review(r24.workpaper, {"main": "withheld"}))}
    )
    _p, _wid, eff24 = extract_projected_effective_facts([r24_wh], r24_wh)
    assert "main" not in eff24 and "revenue" in eff24

    # Build rich FY24 & FY25 workpapers for subtype, reclassification & disappearance checks.
    p24_d = r24.workpaper.model_dump(mode="json")
    p25_d = r25.workpaper.model_dump(mode="json")
    ev24 = p24_d["evidence"][0]["evidence_id"]
    ev25 = p25_d["evidence"][0]["evidence_id"]
    p24_d["elements"]["products_services"]["facts"] = [
        _make_fact("omit-prod", "公司生产工业激光切割设备。", (ev24,), period="2024").model_dump(mode="json"),
        _make_fact("silent-prod", "公司经营远洋冷水鱼捕捞业务。", (ev24,), period="2024").model_dump(mode="json"),
        _make_fact("reclass-rev", "贸易业务按总额法确认收入。", (ev24,), period="2024").model_dump(mode="json"),
    ]
    p25_d["elements"]["products_services"]["facts"] = [
        _make_fact("reclass-rev", "贸易业务由总额法变更为净额法确认收入。", (ev25,), period="2025").model_dump(mode="json"),
        _make_fact(
            "cov-fill",
            "智能传感模块营业收入（上年同期90.00元）。",
            tuple(e["evidence_id"] for e in p25_d["evidence"]),
            metrics=(WorkpaperMetric(name="营业收入", raw_value="90.00", value="90.00", unit="元", currency="CNY", subject_scope="consolidated_group", period="2024", comparison_basis="上年同期"),),
        ).model_dump(mode="json"),
        _make_fact("ma-new", "通过非同一控制下企业合并收购半导体测试厂并纳入合并范围。", (ev25,)).model_dump(mode="json"),
        _make_fact("org-new", "新研发固态电池隔膜产品实现量产。", (ev25,)).model_dump(mode="json"),
    ]
    wp24 = CompanyProfileWorkpaper.model_validate(p24_d)
    wp25 = CompanyProfileWorkpaper.model_validate(p25_d)
    full_pages_25 = [
        {"page": 12, "text": "附注：本期工业激光切割设备仍持续销售，客户需求稳定。"},
    ]
    evo = reconcile_cross_year_profiles(
        instrument_id="600701.SH",
        from_work_id=r24.work_id, from_paper=wp24,
        to_work_id=r25.work_id, to_paper=wp25,
        new_full_pages=full_pages_25, update_mode="I1",
    )
    assert evo.evolution_kind == "cross_year"
    assert evo.summary.prior_year_coverage_fill_count == 1
    assert evo.summary.newly_introduced_ma_count == 1
    assert evo.summary.newly_introduced_organic_count == 1
    assert evo.summary.omission_detected_count == 1
    assert evo.summary.unmentioned_disappearance_count == 1
    reclass_item = next(i for i in evo.items if i.logical_entity_key == "reclass-rev")
    assert reclass_item.comparable is False
    assert reclass_item.non_comparable_reason == "accounting_reclassification"
    assert evo.omission_enrichment_targets[0]["reason"] == "prior_core_business_present_in_source_but_omitted"
    assert evo.cross_period_disappearance_alerts[0]["verdict"] == "unmentioned_in_new_report"

    # Full-PDF guard detects merged_or_renamed when current facts overlap strongly and PDF has no separate miss.
    checks, _om, _al = run_unexplained_disappearance_guard(
        [("products_services", _make_fact("old-sw", "企业云计算平台订阅解决方案", (ev24,), period="2024"))],
        [],
        current_facts={"new-sw": ("products_services", _make_fact("new-sw", "企业云计算平台订阅服务解决方案", (ev25,)))},
    )
    assert checks[0]["verdict"] == "merged_or_renamed"

    # Mode F2 regime reset marks prior core facts regime_superseded (no false disappearance alert).
    f2_evo = reconcile_cross_year_profiles(
        instrument_id="600701.SH",
        from_work_id=r24.work_id, from_paper=wp24,
        to_work_id=r25.work_id, to_paper=wp25,
        update_mode="F2", change_tier="tier_3_regime_reset",
        regime_transition_summary={"from_regime": "r24", "to_regime": "r25"},
    )
    assert f2_evo.summary.regime_superseded_count >= 1
    assert f2_evo.summary.unmentioned_disappearance_count == 0
    assert f2_evo.regime_transition_summary == {"from_regime": "r24", "to_regime": "r25"}

    # Persist decoupled: failure never raises.
    def boom(_rec):
        raise OSError("evo disk full")
    monkeypatch.setattr(writer, "persist_evolution", boom)
    _eid, _ep, status, _err = persist_cross_year_evolution(writer, evo)
    assert status == "failed_pending_retry"
    monkeypatch.undo()

    # Dynamic S4d prior_baseline_revised_after_reconciliation on /diff without mutating JSON!
    evo_path = writer.persist_evolution(evo)
    orig_bytes = evo_path.read_bytes()
    # Add a newer reviewed FY2024 revision (h24-v2).
    _make_record(writer, work_id="w-cy-24-v2", report_period="2024-12-31", published_at="2026-08-01T00:00:00+00:00", document_version="h24-v2")
    reader = CompanyProfileReadService(out)
    reader.ensure_index()
    diff = reader.research_profile_diff("600701.SH", from_fiscal_year=2024, to_fiscal_year=2025)
    assert diff["prior_baseline_revised_after_reconciliation"] is True
    assert diff["latest_prior_fiscal_year_document_version"] == "h24-v2"
    assert evo_path.read_bytes() == orig_bytes  # immutable JSON untouched!
    # Verify legacy same_year_revision serialization still omits cross-year empty fields.
    sr = build_same_year_revision_evolution(
        instrument_id="600701.SH", from_work_id="w1", from_paper=r24.workpaper,
        to_work_id="w2", to_paper=r24.workpaper, update_mode="R0",
    )
    sr_json = json.loads(sr.model_dump_json())
    assert "cross_period_disappearance_alerts" not in sr_json
    assert "omission_enrichment_targets" not in sr_json
    assert "regime_transition_summary" not in sr_json
    assert load_profile_evolution_diff(out, "600701.SH")["evolution_id"] == evo.evolution_id


@pytest.mark.asyncio
async def test_batch_reconcile_only_idempotent_backfill(tmp_path):
    out = tmp_path / "rec_batch_out"
    writer = CompanyProfileResearchWriter(out)
    _make_record(writer, work_id="w-b24", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="hb24")
    _make_record(writer, work_id="w-b25", report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="hb25")
    _make_record(writer, work_id="w-single", instrument_id="600702.SH", report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="hbs")

    # Minimal quote/research db for batch_runner wrapper.
    db_dir = tmp_path / "db"
    db_dir.mkdir()
    with sqlite3.connect(str(db_dir / "quotes.db")) as conn:
        conn.execute("CREATE TABLE instruments (instrument_id TEXT PRIMARY KEY, name TEXT, exchange TEXT, type TEXT, status TEXT, is_active INTEGER, is_st INTEGER, listed_date TEXT, delisted_date TEXT)")
        conn.commit()
    with sqlite3.connect(str(db_dir / "research.db")) as conn:
        conn.execute("CREATE TABLE effective_annual_reports (asset_id TEXT, instrument_id TEXT, fiscal_year INTEGER, report_period TEXT, announcement_id TEXT, attachment_id TEXT, version_id TEXT, content_hash TEXT, source TEXT, source_announcement_id TEXT, published_at TEXT, document_family TEXT, variant TEXT, is_full_report INTEGER, decision_state TEXT, availability TEXT, visibility_state TEXT)")
        conn.commit()

    # First run via run_company_profile_annual_batch backfills 1 dual-year company (ignores single-year).
    res1 = await run_company_profile_annual_batch(
        fiscal_year=2025, update_strategy="reconcile_only", dry_run=False,
        db_dir=db_dir, output_root=out, checkpoint_root=tmp_path / "ckpt",
        notify_on_complete=False, base_dir=tmp_path,
    )
    assert res1["status"] == "success"
    assert res1["reconciliation_summary"]["candidate_count"] == 1
    assert res1["reconciliation_summary"]["reconciled_count"] == 1

    # Second run is 100% idempotent (0 candidates, 1 skipped_up_to_date).
    res2 = run_batch_reconcile_only(fiscal_year=2025, output_root=out, dry_run=False)
    assert res2["candidate_count"] == 0
    assert res2["skipped_up_to_date"] == 1


def test_round1_audit_regressions_a1_a2_a3_a4_a5_a6_a7(tmp_path):
    """Comprehensive Round 1 audit regression test covering A1–A7."""
    from research.company_profile.cross_year_strategy import (
        F2_EXTRACTION_OVERLAY,
        build_i1_prior_context,
    )
    from research.company_profile.read_index import READ_INDEX_FILENAME

    # --- A1: blank income statement row does NOT escalate; I1 -> F2 switches overlay & drops i1_prior_context ---
    prior_p = (
        {"page": 1, "text": "第三节 经营分析\n公司主要从事精密制造业务。\n"},
    )
    new_p_blank = (
        {"page": 1, "text": "第三节 经营分析\n公司主要从事精密制造业务。\n"},
        {"page": 2, "text": "第八节 财务报告\n2. 终止经营净利润 - -\n"},
    )
    p_sel = index_sections(prior_p)
    n_idx_blank = index_sections(new_p_blank)
    plan_blank = plan_i1_navigation_reuse(p_sel, n_idx_blank)
    assert plan_blank.escalation_mode is None
    assert plan_blank.reuse_accepted is True

    # Real restructuring heading triggers I1 -> F2 inside run_workpaper and removes i1_prior_context!
    rs_pages = (
        *PAGES,
        {"page": 5, "text": "第五节 重大资产重组说明\n" + "本公司报告期内实施重大资产重组及发行股份购买资产，主营业务发生根本性变化。" * 3 + "\n"},
    )
    rs_prov = _Provider()
    rs_proc = {
        **workpaper_processing_identity(real=False),
        "cross_year_strategy": {
            "mode": "I1",
            "prior_sections": [s.model_dump(mode="json") for s in index_sections(PAGES) if "经营分析" in s.section_path[-1]],
            "i1_prior_context": {"prior_entity_checklist": ["旧壳资产"], "prior_open_gaps": [], "prior_pending_plans": []},
        },
    }
    run_workpaper(
        report=_report().model_copy(update={"document_version": "doc-rs-f2"}),
        pages=rs_pages,
        processing_identity=rs_proc,
        provider=rs_prov,
        work_id="w-rs-f2",
    )
    extract_call = next(c for c in rs_prov.calls if c["purpose"] == "extract_profile_workpaper")
    assert "i1_prior_context" not in extract_call["payload"]
    assert F2_EXTRACTION_OVERLAY[:40] in extract_call["instructions"]

    # --- A2: runtime _semantic extracts audit_opinion BEFORE trimming state.pages ---
    out_a2 = tmp_path / "out_a2"
    w_a2 = CompanyProfileResearchWriter(out_a2)
    full_pages_a2 = (
        {"page": 1, "text": "重要提示\n本公司被出具保留意见的审计报告。\n"},
        *[{"page": int(p["page"]) + 1, "text": p["text"]} for p in PAGES],
    )
    rec_a2 = _make_record(w_a2, work_id="w-a2-aud", document_version="h-a2-aud", pages=full_pages_a2)
    assert rec_a2.execution.input_identity.processing_identity["audit_opinion"]["opinion_type"] == "qualified"

    # --- A3: JSON-safe prior_fact_texts works in partition_facts_diff_weighted ---
    i1_ctx_a3 = build_i1_prior_context(rec_a2.workpaper)
    assert i1_ctx_a3.sanitized_verified_no_digits is True
    wp_d3 = rec_a2.workpaper.model_dump(mode="json")
    ev3 = wp_d3["evidence"][0]["evidence_id"]
    for i in range(6):
        wp_d3["elements"]["business_structure"]["facts"].append(
            _make_fact(f"stable-{i}", f"公司稳定运营模块{chr(65 + i)}。", (ev3,)).model_dump(mode="json")
        )
    wp3 = CompanyProfileWorkpaper.model_validate(wp_d3)
    stable_texts = [f"公司稳定运营模块{chr(65 + i)}。" for i in range(6)]
    shards_a3 = partition_facts_diff_weighted(wp3, prior_fact_texts=stable_texts, default_shard_size=3)
    assert any(len(sh) > 3 for sh in shards_a3)

    # --- A4: semantic pairing across distinct fact_ids & default withheld exclusion ---
    r24_a4 = _make_record(w_a2, work_id="w-a4-24", instrument_id="600709.SH", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h-a4-24")
    r25_a4 = _make_record(w_a2, work_id="w-a4-25", instrument_id="600709.SH", report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="h-a4-25")
    d24 = r24_a4.workpaper.model_dump(mode="json")
    d25 = r25_a4.workpaper.model_dump(mode="json")
    e24 = d24["evidence"][0]["evidence_id"]
    e25 = d25["evidence"][0]["evidence_id"]
    d24["elements"]["products_services"]["facts"] = [
        _make_fact("fy24-laser", "公司制造销售精密数控激光加工机床。", (e24,), period="2024").model_dump(mode="json"),
    ]
    d25["elements"]["products_services"]["facts"] = [
        _make_fact("fy25-laser-newid", "公司持续制造销售精密数控激光加工机床设备。", (e25,), period="2025").model_dump(mode="json"),
    ]
    wp24_a4 = bind_workpaper_use_review(
        CompanyProfileWorkpaper.model_validate(d24),
        use_review(CompanyProfileWorkpaper.model_validate(d24), {"main": "withheld"}),
    )
    wp25_a4 = CompanyProfileWorkpaper.model_validate(d25)
    evo_a4 = reconcile_cross_year_profiles(
        instrument_id="600709.SH", from_work_id="w-a4-24", from_paper=wp24_a4,
        to_work_id="w-a4-25", to_paper=wp25_a4, update_mode="I1",
    )
    # Semantic pairing matched distinct fact_ids -> NOT unexplained disappearance!
    assert evo_a4.summary.unmentioned_disappearance_count == 0
    assert evo_a4.summary.omission_detected_count == 0
    # Default withheld exclusion dropped "main" from prior facts (paired only fy24-laser -> fy25-laser-newid).
    assert not any(i.logical_entity_key == "main" and i.lifecycle_state == "unexplained_disappearance" for i in evo_a4.items)

    # --- A5: merged_or_renamed beats hit_pages; non-core material_changes expire without alert ---
    checks_a5, _om5, _al5 = run_unexplained_disappearance_guard(
        [("products_services", _make_fact("old-cloud", "企业云计算平台订阅解决方案", (e24,), period="2024"))],
        [{"page": 10, "text": "企业云计算平台订阅解决方案升级为企业云计算平台订阅服务。"}],
        current_facts={"new-cloud": ("products_services", _make_fact("new-cloud", "企业云计算平台订阅服务解决方案", (e25,)))},
    )
    assert checks_a5[0]["verdict"] == "merged_or_renamed"

    d24["elements"]["material_changes"]["facts"] = [
        _make_fact("old-evt", "2024年公司实施一次性厂房搬迁补偿。", (e24,), period="2024").model_dump(mode="json")
    ]
    evo_a5 = reconcile_cross_year_profiles(
        instrument_id="600709.SH", from_work_id="w-a4-24", from_paper=CompanyProfileWorkpaper.model_validate(d24),
        to_work_id="w-a4-25", to_paper=wp25_a4, update_mode="I1",
    )
    assert not any(a.get("fact_id") == "old-evt" for a in evo_a5.cross_period_disappearance_alerts)
    assert any(i.logical_entity_key == "old-evt" and i.subtype == "period_expired_event" for i in evo_a5.items)

    # --- A6: direct-scan (no index) S4d staleness check ignores unreviewed drafts ---
    out_a6 = tmp_path / "out_a6"
    w_a6 = CompanyProfileResearchWriter(out_a6)
    p24_6 = _make_record(w_a6, work_id="w-6-24", instrument_id="600710.SH", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h6-24-v1")
    p25_6 = _make_record(w_a6, work_id="w-6-25", instrument_id="600710.SH", report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="h6-25-v1")
    evo_6 = reconcile_cross_year_profiles(
        instrument_id="600710.SH", from_work_id=p24_6.work_id, from_paper=p24_6.workpaper,
        to_work_id=p25_6.work_id, to_paper=p25_6.workpaper, update_mode="I1",
    )
    w_a6.persist_evolution(evo_6)
    # Unreviewed draft MUST NOT trigger prior_baseline_revised_after_reconciliation!
    _make_record(w_a6, work_id="w-6-24-draft", instrument_id="600710.SH", report_period="2024-12-31", published_at="2026-09-01T00:00:00+00:00", document_version="h6-24-draft", with_review=False)
    for p in out_a6.glob(f"{READ_INDEX_FILENAME}*"):
        p.unlink()
    d_unrev = load_profile_evolution_diff(out_a6, "600710.SH", from_fiscal_year=2024, to_fiscal_year=2025)
    assert not d_unrev.get("prior_baseline_revised_after_reconciliation")
    # Reviewed revision MUST trigger it even without read index!
    _make_record(w_a6, work_id="w-6-24-v2", instrument_id="600710.SH", report_period="2024-12-31", published_at="2026-10-01T00:00:00+00:00", document_version="h6-24-v2", with_review=True)
    d_rev = load_profile_evolution_diff(out_a6, "600710.SH", from_fiscal_year=2024, to_fiscal_year=2025)
    assert d_rev.get("prior_baseline_revised_after_reconciliation") is True
    assert d_rev.get("latest_prior_fiscal_year_document_version") == "h6-24-v2"

    # --- A7: reconcile_only picks latest effective_knowledge_date root & preserves F2 regime_superseded ---
    out_a7 = tmp_path / "out_a7"
    w_a7 = CompanyProfileResearchWriter(out_a7)
    # Give v1 a lexicographically LARGER work_id than v2!
    _make_record(w_a7, work_id="z-a7-24-v1", instrument_id="600711.SH", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h7-24-v1")
    _make_record(w_a7, work_id="a-a7-24-v2", instrument_id="600711.SH", report_period="2024-12-31", published_at="2025-08-20T00:00:00+00:00", document_version="h7-24-v2")
    _make_record(
        w_a7, work_id="w-a7-25-f2", instrument_id="600711.SH", report_period="2025-12-31",
        published_at="2026-04-20T00:00:00+00:00", document_version="h7-25-f2",
        extra_proc={"update_mode": "F2", "change_tier": "tier_3_regime_reset", "regime": {"regime_id": "reg-25"}},
    )
    res_a7 = run_batch_reconcile_only(fiscal_year=2025, output_root=out_a7, dry_run=False)
    assert res_a7["reconciled_count"] == 1
    d_a7 = load_profile_evolution_diff(out_a7, "600711.SH", from_fiscal_year=2024, to_fiscal_year=2025)
    assert d_a7["from_document_version"] == "h7-24-v2"
    assert d_a7["update_mode"] == "F2"
    assert d_a7["regime_transition_summary"] == {"regime_id": "reg-25"}


@pytest.mark.asyncio
async def test_round2_audit_regressions_r2_a1_a2_a3(tmp_path):
    """Round 2 audit regressions covering R2-A1, R2-A2, and R2-A3."""
    import hashlib
    from research.company_profile.cross_year_strategy import (
        F1_EXTRACTION_OVERLAY,
        F1_SELECTION_OVERLAY,
        F2_EXTRACTION_OVERLAY,
        F2_SELECTION_OVERLAY,
    )
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan

    # --- R2-A1: leaf-only escalation & accounting-policy template guard ---
    prior_sec = [
        {"section_id": "s1", "section_path": ("第三节 经营分析",), "characters": 200},
        {"section_id": "s2", "section_path": ("第八节 财务报告", "②处置子公司或业务"), "characters": 200},
    ]
    new_idx_r2a1 = [
        {"section_id": "n1", "section_path": ("第三节 经营分析",), "characters": 200},
        {"section_id": "n2", "section_path": ("第八节 财务报告", "②处置子公司或业务"), "characters": 200},
        # Unrelated grandchild under existing parent containing 处置子公司 -> MUST NOT escalate!
        {
            "section_id": "n3",
            "section_path": ("第八节 财务报告", "②处置子公司或业务", "11、金融工具", "（2）货币时间价值"),
            "characters": 300,
        },
        # Accounting-policy boilerplate -> MUST NOT escalate!
        {
            "section_id": "n4",
            "section_path": ("第八节 财务报告", "五、重要会计政策及会计估计", "2.非同一控制下企业合并的会计处理方法"),
            "characters": 300,
        },
    ]
    plan_ok = plan_i1_navigation_reuse(
        prior_sec, new_idx_r2a1,
        prior_index_titles=["经营分析", "②处置子公司或业务"],
    )
    assert plan_ok.escalation_mode is None
    assert plan_ok.reuse_accepted is True

    # Genuine new disposal note outside accounting policy -> MUST still escalate F1!
    new_idx_real_ma = [
        *new_idx_r2a1,
        {
            "section_id": "n5",
            "section_path": ("第八节 财务报告", "一 公司基本情况", "(3) 处置子公司"),
            "characters": 300,
        },
    ]
    plan_ma = plan_i1_navigation_reuse(
        prior_sec, new_idx_real_ma,
        prior_index_titles=["经营分析", "②处置子公司或业务"],
    )
    assert plan_ma.escalation_mode == "F1"
    assert plan_ma.reuse_accepted is False

    # --- R2-A2: enrichment child with larger work_id must NOT shadow base root in reconcile_only ---
    out_r2 = tmp_path / "out_r2a2"
    w_r2 = CompanyProfileResearchWriter(out_r2)
    base24 = _make_record(
        w_r2, work_id="a-base-24", instrument_id="600720.SH",
        report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="hr2-24",
    )
    base25 = _make_record(
        w_r2, work_id="a-base-25", instrument_id="600720.SH",
        report_period="2025-12-31", published_at="2026-04-20T00:00:00+00:00", document_version="hr2-25",
    )
    # Create enrichment child with SAME document_version & published_at, but LARGER work_id ("z-enrich-24").
    base_sha = hashlib.sha256(base24.workpaper.model_dump_json().encode()).hexdigest()
    enrich_plan = WorkpaperEnrichmentPlan(
        request_id="req-enr-1",
        report=base24.report,
        base_work_id=base24.work_id,
        base_workpaper_sha256=base_sha,
        targets=({"element": "products_services", "question": "补充产品线披露"},),
    )
    enr_d = base24.workpaper.model_dump(mode="json")
    ev_enr = enr_d["evidence"][0]["evidence_id"]
    enr_d["elements"]["products_services"]["facts"] = [
        _make_fact("enr-prod", "公司补充披露精密传感器产品。", (ev_enr,), period="2024").model_dump(mode="json")
    ]
    enr_d["elements"]["products_services"]["status"] = "observed"
    enr_d.pop("quality_review", None)
    enr_wp = model_review(CompanyProfileWorkpaper.model_validate(enr_d), status="completed")
    enr_proc = {
        **base24.execution.input_identity.processing_identity,
        "workpaper_enrichment": enrich_plan.model_dump(mode="json"),
    }
    enr_rec = base24.model_copy(
        update={
            "work_id": "z-enrich-24",
            "workpaper": enr_wp,
            "execution": base24.execution.model_copy(
                update={"input_identity": base24.execution.input_identity.model_copy(update={"processing_identity": enr_proc})}
            ),
        }
    )
    w_r2.persist(enr_rec)
    res_r2 = run_batch_reconcile_only(fiscal_year=2025, output_root=out_r2, dry_run=False)
    assert res_r2["reconciled_count"] == 1
    d_r2 = load_profile_evolution_diff(out_r2, "600720.SH", from_fiscal_year=2024, to_fiscal_year=2025)
    assert d_r2["from_work_id"] == base24.work_id  # base root selected, NOT z-enrich-24!
    assert d_r2["to_work_id"] == base25.work_id
    # Enrichment fact MUST also be consolidated & tracked in evolution items.
    assert any(i["from_fact_ids"] == ["enr-prod"] for i in d_r2["items"])

    # --- R2-A3: run_workpaper default overlays for bare {"mode": "F1"/"F2"} & incremental_only/full_only filter ---
    for mode, exp_sel, exp_ext in (
        ("F1", F1_SELECTION_OVERLAY, F1_EXTRACTION_OVERLAY),
        ("F2", F2_SELECTION_OVERLAY, F2_EXTRACTION_OVERLAY),
    ):
        prov = _Provider()
        run_workpaper(
            report=_report().model_copy(update={"document_version": f"doc-bare-{mode}"}),
            pages=PAGES,
            processing_identity={**workpaper_processing_identity(real=False), "cross_year_strategy": {"mode": mode}},
            provider=prov,
            work_id=f"w-bare-{mode}",
        )
        sel_call = next(c for c in prov.calls if c["purpose"] == "select_profile_sections")
        ext_call = next(c for c in prov.calls if c["purpose"] == "extract_profile_workpaper")
        assert exp_sel[:35] in sel_call["instructions"]
        assert exp_ext[:35] in ext_call["instructions"]

    # incremental_only / full_only filtering in batch runner (dry_run).
    db_r3 = tmp_path / "db_r2a3"
    db_r3.mkdir()
    out_r3 = tmp_path / "out_r2a3"
    w_r3 = CompanyProfileResearchWriter(out_r3)
    _make_record(w_r3, work_id="w-i1-24", instrument_id="600721.SH", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h-i1-24")
    _make_record(w_r3, work_id="w-f2-24", instrument_id="600722.SH", report_period="2024-12-31", published_at="2025-04-20T00:00:00+00:00", document_version="h-f2-24")
    with sqlite3.connect(str(db_r3 / "quotes.db")) as conn:
        conn.execute("CREATE TABLE instruments (instrument_id TEXT PRIMARY KEY, name TEXT, exchange TEXT, type TEXT, status TEXT, is_active INTEGER, is_st INTEGER, listed_date TEXT, delisted_date TEXT)")
        conn.execute("INSERT INTO instruments VALUES ('600721.SH', '常规股', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600722.SH', '重组股', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(db_r3 / "research.db")) as conn:
        conn.executescript(
            """
            CREATE TABLE effective_annual_reports (
                asset_id TEXT, instrument_id TEXT, fiscal_year INTEGER, report_period TEXT,
                announcement_id TEXT, attachment_id TEXT, version_id TEXT, content_hash TEXT,
                source TEXT, source_announcement_id TEXT, published_at TEXT, document_family TEXT,
                variant TEXT, is_full_report INTEGER, decision_state TEXT, availability TEXT,
                visibility_state TEXT
            );
            CREATE TABLE official_announcements (
                announcement_id TEXT PRIMARY KEY, source_announcement_id TEXT,
                instrument_id TEXT, title TEXT, published_at TEXT, status TEXT
            );
            CREATE TABLE official_document_blobs (
                content_hash TEXT PRIMARY KEY, canonical_path TEXT, content_length INTEGER,
                integrity_status TEXT, signature_status TEXT, first_available_at TEXT
            );
            """
        )
        pdf_stub = tmp_path / "stub_r3.pdf"
        pdf_stub.write_bytes(b"%PDF-1.4\n")
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-i1-25', ?, 10, 'valid', 'valid_pdf', '2026-04-20')", (str(pdf_stub),))
        conn.execute("INSERT INTO official_document_blobs VALUES ('h-f2-25', ?, 10, 'valid', 'valid_pdf', '2026-04-20')", (str(pdf_stub),))
        conn.execute("INSERT INTO effective_annual_reports VALUES ('a1', '600721.SH', 2025, '2025-12-31', 'n1', 'at1', 'v1', 'h-i1-25', 'cninfo', 's1', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')")
        conn.execute("INSERT INTO effective_annual_reports VALUES ('a2', '600722.SH', 2025, '2025-12-31', 'n2', 'at2', 'v1', 'h-f2-25', 'cninfo', 's2', '2026-04-20T00:00:00+00:00', 'annual_report', 'original', 1, 'current', 'local_valid', 'production')")
        conn.execute("INSERT INTO official_announcements VALUES ('ann-rs', 'sr', '600722.SH', '2025年重大资产重组实施完成公告', '2026-03-01T00:00:00+00:00', 'active')")
        conn.commit()
    with sqlite3.connect(str(db_r3 / "financials.db")) as conn:
        conn.execute(
            "CREATE TABLE financial_pit_panel (instrument_id TEXT, fiscal_year INTEGER, fiscal_quarter INTEGER, report_type TEXT, revenue REAL, gross_profit REAL, total_assets REAL, intangible_assets REAL, gross_margin REAL, rev_yoy REAL)"
        )
        conn.execute("INSERT INTO financial_pit_panel VALUES ('600721.SH', 2024, 4, 'annual', 1000.0, 200.0, 2000.0, 50.0, 20.0, 5.0)")
        conn.execute("INSERT INTO financial_pit_panel VALUES ('600721.SH', 2025, 4, 'annual', 1060.0, 217.0, 2100.0, 52.0, 20.5, 6.0)")
        conn.execute("INSERT INTO financial_pit_panel VALUES ('600722.SH', 2024, 4, 'annual', 1000.0, 200.0, 2000.0, 50.0, 20.0, 5.0)")
        conn.execute("INSERT INTO financial_pit_panel VALUES ('600722.SH', 2025, 4, 'annual', 5000.0, 2750.0, 9000.0, 400.0, 55.0, 400.0)")
        conn.commit()

    inc_res = await run_company_profile_annual_batch(
        fiscal_year=2025, update_strategy="incremental_only", dry_run=True,
        db_dir=db_r3, output_root=out_r3, checkpoint_root=tmp_path / "ckpt_inc",
        notify_on_complete=False, base_dir=tmp_path,
    )
    full_res = await run_company_profile_annual_batch(
        fiscal_year=2025, update_strategy="full_only", dry_run=True,
        db_dir=db_r3, output_root=out_r3, checkpoint_root=tmp_path / "ckpt_full",
        notify_on_complete=False, base_dir=tmp_path,
    )
    assert inc_res["target_count"] == 1
    assert full_res["target_count"] == 1


def test_m4a_audit_opinion_wrapped_lines_and_task_plan_passthrough(tmp_path):
    """M4-A regressions: cross-line Chinese audit opinion parsing & TaskPlan passthrough."""
    import hashlib
    from research.company_profile.batch_candidates import BatchCandidate, build_company_task_plan

    # Wrapped internal-control adverse opinion MUST NOT trigger financial adverse.
    wrapped_ic = [
        {
            "page": 2,
            "text": "三、大华会计师事务所出具了否定意见的内部控\n制审计报告。\n四、本公司财务报告审计意见为标准无保留意见。\n",
        }
    ]
    res_ic = extract_audit_opinion_from_pages(wrapped_ic)
    assert res_ic.opinion_type == "unqualified"
    assert res_ic.source_reliability_warning is False

    # Wrapped going-concern uncertainty MUST upgrade to unqualified_with_going_concern with warning.
    wrapped_gc = [
        {
            "page": 2,
            "text": "三、会计师事务所出具了带有强调事项段、持续经营重大不\n确定性段落的无保留意见的审计报告。\n",
        }
    ]
    res_gc = extract_audit_opinion_from_pages(wrapped_gc)
    assert res_gc.opinion_type == "unqualified_with_going_concern"
    assert res_gc.source_reliability_warning is True

    # Financial disclaimer immediately followed by IC adverse on same paragraph stay separate.
    dual_stmt = [
        {
            "page": 3,
            "text": "一、会计师事务所出具了无法表示意见的审计报告。二、会计师事务所出具了否定意见的内部控制审计报告。",
        }
    ]
    res_dual = extract_audit_opinion_from_pages(dual_stmt)
    assert res_dual.opinion_type == "disclaimer"
    assert res_dual.audit_disclaimer_caution is True

    # CompanyProfileTaskPlan preserves legacy JSON shape when new optional fields are omitted.
    ext_snap = {
        "name": "semantic_extraction",
        "pool": "shared_semantic",
        "route_fingerprint": "a" * 64,
        "config_fingerprint": "c" * 64,
        "logical_seconds": 300.0,
        "members": [{"name": "m1", "resource": "r1", "model": "test-model", "host": "example.invalid"}],
    }
    rev_snap = {
        "name": "workpaper_review",
        "pool": "workpaper_review",
        "route_fingerprint": "d" * 64,
        "config_fingerprint": "e" * 64,
        "logical_seconds": 300.0,
        "members": [{"name": "m2", "resource": "r2", "model": "test-model", "host": "example.invalid"}],
    }
    cand = BatchCandidate(
        instrument_id="600799.SH",
        name="透传测试",
        exchange="SSE",
        is_st=False,
        fiscal_year=2025,
        report_period="2025-12-31",
        asset_id="asset-1",
        announcement_id="ann-1",
        attachment_id="att-1",
        version_id="ver-1",
        content_hash="b" * 64,
        source="cninfo",
        source_announcement_id="src-1",
        published_at="2026-04-20T00:00:00+00:00",
        variant="original",
        canonical_path=str(tmp_path / "dummy.pdf"),
        content_length=10,
        integrity_status="valid",
        signature_status="valid_pdf",
        first_available_at="2026-04-20T00:00:00+00:00",
    )
    plain_plan = build_company_task_plan(
        batch_run_id="m4a-plain",
        candidate=cand,
        output_root=tmp_path / "out",
        company_checkpoint_root=tmp_path / "ckpt",
        extract_snapshot=ext_snap,
        review_snapshot=rev_snap,
        knowledge_cutoff="2026-05-01",
    )
    plain_d = json.loads(plain_plan.model_dump_json())
    assert "cross_year_strategy" not in plain_d
    assert "update_metadata" not in plain_d
    h_plain = hashlib.sha256(plain_plan.model_dump_json().encode()).hexdigest()
    assert h_plain == hashlib.sha256(plain_plan.model_dump_json().encode()).hexdigest()

    cy_plan = build_company_task_plan(
        batch_run_id="m4a-cy",
        candidate=cand,
        output_root=tmp_path / "out",
        company_checkpoint_root=tmp_path / "ckpt",
        extract_snapshot=ext_snap,
        review_snapshot=rev_snap,
        knowledge_cutoff="2026-05-01",
        cross_year_strategy={"mode": "I1", "prior_fact_texts": ["稳定业务"]},
        update_metadata={"change_tier": "tier_1_incremental", "actual_update_mode": "I1"},
        company_budget={
            "seconds": 3600.0,
            "tokens": 900_000,
            "physical_requests": 20,
            "recoveries": 4,
            "logical_seconds": 600.0,
            "priced_cost_cny": "5",
            "billing_mode": "development_unpriced",
            "max_per_logical_request": 2,
        },
    )
    cy_d = json.loads(cy_plan.model_dump_json())
    assert cy_d["cross_year_strategy"]["mode"] == "I1"
    assert cy_d["update_metadata"]["change_tier"] == "tier_1_incremental"
    assert cy_d["budget"]["physical_requests"] == 20


def test_m4a2_audit_opinion_cross_page_ic_and_prior_year_elimination():
    """M4-A2 regressions: cross-page IC adverse & prior-year disclaimer elimination notes."""
    # Cross-page IC report (p50 title + p51 body) MUST NOT override p82 unqualified financial opinion.
    pages_ic_cross = [
        {"page": 2, "text": "华兴会计师事务所出具了否定意见的内部控\n制审计报告。\n"},
        {"page": 50, "text": "十三、内部控制评价报告或内部控制审计报告\n华兴所出具否定意见。\n"},
        {"page": 51, "text": "导致否定意见的事项：子公司存在收入确认暂估不准确情形。\n"},
        {"page": 82, "text": "第八节 财务报告\n一、审计报告\n审计意见类型 标准的无保留意见\n"},
    ]
    res_ic = extract_audit_opinion_from_pages(pages_ic_cross)
    assert res_ic.opinion_type == "unqualified"
    assert res_ic.evidence_page == 82
    assert res_ic.source_reliability_warning is False

    # Prior-year non-standard opinion elimination note (p59) MUST NOT override p83 2025 opinion.
    pages_elim = [
        {
            "page": 59,
            "text": (
                "本公司现就 2024 年度审计报告中非标意见所涉事项的影响消除说明如下："
                "1.大华会计师事务所对公司 2024 年度财务报表出具了无法表示意见审计报告。"
            ),
        },
        {
            "page": 83,
            "text": (
                "第八节 财务报告\n一、审计报告\n"
                "审计意见类型 带持续经营重大不确定性段落的无保留意见\n"
            ),
        },
    ]
    res_elim = extract_audit_opinion_from_pages(pages_elim)
    assert res_elim.opinion_type == "unqualified_with_going_concern"
    assert res_elim.evidence_page == 83
    assert res_elim.source_reliability_warning is True
    assert res_elim.audit_disclaimer_caution is False

    # Direct clause guard when prior-year elimination appears inside pages 1-5.
    pages_top_elim = [
        {
            "page": 2,
            "text": "上年度审计报告中无法表示意见所涉事项的影响已消除。\n",
        },
        {
            "page": 80,
            "text": "一、审计报告\n审计意见类型 标准的无保留意见\n",
        },
    ]
    res_top_elim = extract_audit_opinion_from_pages(pages_top_elim)
    assert res_top_elim.opinion_type == "unqualified"


def test_wave1_fix_runtime_audit_opinion_and_reconciler_cross_bucket(tmp_path):
    """Wave 1 follow-up regressions: runtime audit_opinion survives _bind & 1-to-N reconciler merge."""
    from types import SimpleNamespace
    from unittest.mock import patch

    from research.company_profile.cross_year_reconciler import _extract_keywords

    # 1. Runtime persists audit_opinion extracted from page 1 even after _bind runs for verify/publish
    #    and run_workpaper returns trimmed pages excluding page 1.
    pages = (
        {"page": 1, "text": "第一节 重要提示\n信永中和会计师事务所出具了保留意见的审计报告。\n"},
        *PAGES[1:],
    )
    out = tmp_path / "rt_out"
    writer = CompanyProfileResearchWriter(out)
    base_rec = _make_record(
        writer,
        work_id="w-seed-for-trim",
        document_version="ver_w1_fix",
        pages=PAGES,
        with_review=False,
    )
    ev_pages = {s.page for e in base_rec.workpaper.evidence for s in e.source_spans}
    assert 1 not in ev_pages
    trimmed_pages = tuple(p for p in PAGES if int(p.get("page", 0)) in ev_pages)
    report = base_rec.report
    proc = dict(workpaper_processing_identity(real=False))
    item = {"work_id": "w-audit-cross-stage", "report": report, "pages": pages, "processing_identity": proc}

    fake_res = SimpleNamespace(
        workpaper=base_rec.workpaper,
        packet=None,
        pages=trimmed_pages,
        receipts=(),
    )
    rt = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    with patch("research.company_profile.runtime.run_workpaper", return_value=fake_res):
        for stage in ("acquire", "parse", "semantic", "verify", "publish"):
            assert rt.run_stage(stage, item)["status"] == "success"

    saved = json.loads((writer.output_root / "w-audit-cross-stage.json").read_text(encoding="utf-8"))
    saved_op = saved["execution"]["input_identity"]["processing_identity"].get("audit_opinion")
    assert saved_op is not None
    assert saved_op["opinion_type"] == "qualified"
    assert saved_op["source_reliability_warning"] is True

    # 2. _extract_keywords strips leading single-char time/function affix ("年").
    kws = _extract_keywords("2024年板材、2024年螺纹钢和2024年线材营业收入")
    assert "板材" in kws
    assert "螺纹钢" in kws
    assert "线材" in kws
    assert not any(k.startswith("年") for k in kws)

    # 3. Cross-bucket merge (revenue_model -> scale_and_mix) & 1-to-3 split -> merged_or_renamed;
    #    true omission (keyword in full PDF but absent from current facts) -> extraction_omission_detected!
    prior_rm = _make_fact("RM-F05", "2024年板材营业收入100亿元，占总收入35%。", ("ev1",))
    prior_ps = _make_fact("PS-N01", "三大核心品类：冷轧板卷、高强螺纹钢、高速线材。", ("ev1",))
    prior_omit = _make_fact("BS-MISS", "特高压变压器绝缘套管", ("ev1",))
    cur_facts = {
        "SF-F005": (
            "scale_and_mix",
            _make_fact("SF-F005", "板材收入95亿元。", ("ev2",)),
        ),
        "PS-N002": ("products_services", _make_fact("PS-N002", "冷轧板卷用于家电外壳、汽车车身冲压及精密结构件。", ("ev2",))),
        "PS-N003": ("products_services", _make_fact("PS-N003", "高强螺纹钢用于华南桥梁建设、高铁轨枕及地铁隧道。", ("ev2",))),
        "PS-N004": ("products_services", _make_fact("PS-N004", "高速线材用于弹簧拉丝、标准紧固件及焊条制造。", ("ev2",))),
    }
    full_pages = [{"page": 12, "text": "报告期内公司继续供应特高压变压器绝缘套管产品，冷轧板卷、高强螺纹钢、高速线材正常销售。"}]
    checks, omissions, alerts = run_unexplained_disappearance_guard(
        [("revenue_model", prior_rm), ("products_services", prior_ps), ("business_structure", prior_omit)],
        full_pages,
        current_facts=cur_facts,
    )
    by_id = {c["fact_id"]: c for c in checks}
    assert by_id["RM-F05"]["verdict"] == "merged_or_renamed"
    assert by_id["PS-N01"]["verdict"] == "merged_or_renamed"
    assert set(by_id["PS-N01"].get("covering_fact_ids") or ()) == {"PS-N002", "PS-N003", "PS-N004"}
    assert by_id["BS-MISS"]["verdict"] == "extraction_omission_detected"
    assert len(omissions) == 1 and omissions[0]["prior_fact_id"] == "BS-MISS"
    assert alerts == []


def test_bse_audit_opinion_unchecked_checkbox_filter():
    """BSE summary table unchecked options (□/○/☐) MUST NOT trigger non-standard opinions."""
    # 920039.BJ p74: √无 □强调事项段 □持续经营重大不确定性段落 -> unqualified
    bse_unq = [
        {
            "page": 74,
            "text": (
                "一、审计报告\n"
                "审计意见 无保留意见\n"
                "√无 □强调事项段\n"
                "□持续经营重大不确定性段落\n"
            ),
        }
    ]
    res_unq = extract_audit_opinion_from_pages(bse_unq)
    assert res_unq.opinion_type == "unqualified"
    assert res_unq.source_reliability_warning is False

    # 920748.BJ p78: □无 √强调事项段 □持续经营重大不确定性段落 -> unqualified_with_emphasis
    bse_emp = [
        {
            "page": 78,
            "text": (
                "一、审计报告\n"
                "审计意见 无保留意见\n"
                "□无 √强调事项段\n"
                "□持续经营重大不确定性段落\n"
                "三、强调事项\n"
            ),
        }
    ]
    res_emp = extract_audit_opinion_from_pages(bse_emp)
    assert res_emp.opinion_type == "unqualified_with_emphasis"
    assert res_emp.source_reliability_warning is False

    # Checked going-concern box: √持续经营重大不确定性段落 -> unqualified_with_going_concern
    bse_gc = [
        {
            "page": 75,
            "text": (
                "一、审计报告\n"
                "审计意见 无保留意见\n"
                "□无 □强调事项段\n"
                "√持续经营重大不确定性段落\n"
            ),
        }
    ]
    res_gc = extract_audit_opinion_from_pages(bse_gc)
    assert res_gc.opinion_type == "unqualified_with_going_concern"
    assert res_gc.source_reliability_warning is True
