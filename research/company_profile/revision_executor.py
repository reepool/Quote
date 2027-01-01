"""S4 same-year revision executors (Mode R0, Mode R1, S4b addendum) & batch orchestration.

All executors preserve immutable V3 JSON snapshots, conservatively inherit
human ``WorkpaperUseReview`` decisions on unaffected facts, enforce upward-only
``R0 -> R1 -> F1`` escalation, and decouple ``company_profile_evolution.v1``
persistence so evolution errors never roll back a published profile snapshot.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .contracts import SemanticProvider
from .evolution import build_same_year_revision_evolution
from .lifecycle_overlay import resolve_domain_db_paths
from .logical_view import compute_effective_knowledge_date, fiscal_year_from_period
from .models import ReportIdentity
from .read_plans import _record_processing_identity
from .record_models import CompanyProfileRuntimeRecordV3
from .revision_diff import (
    ConsolidatedPriorSnapshot,
    RevisionPlan,
    anchor_new_evidence_dict,
    bounded_source_pages,
    discover_correction_notices,
    extract_native_and_layout_pages_for_revision,
    load_applied_addendum_keys,
    load_index_reviewed_by_fy,
    plan_same_year_revision,
    reanchor_evidence_spans,
    screen_correction_notice_impact,
)
from .runtime import CompanyProfileResearchWriter
from .work_repository import versioned_work_identity_hash
from .workpaper_delivery import project_workpaper_delivery
from .workpaper_schema import (
    CompanyProfileWorkpaper,
    WorkpaperAddendumSource,
    WorkpaperUseDecision,
    WorkpaperUseReview,
    workpaper_fact_hash,
)
from .workpaper_validation import (
    WorkpaperEvidence,
    WorkpaperFact,
    _check_fact_source,
    workpaper_elements,
)

logger = logging.getLogger("research.company_profile.revision_executor")
_USE_REVIEW_MODIFIED_NOTICE = "原人工限用对应原文已修订，请按需复核"
_MAX_R1_AFFECTED_RATIO = 0.30


@dataclass(frozen=True)
class RevisionExecutionResult:
    status: str  # "completed" | "escalated_to_f1" | "no_profile_impact" | "pending_pdf_acquisition"
    actual_mode: str  # "R0" | "R1" | "F1" | "L0"
    instrument_id: str
    fiscal_year: int
    work_id: str | None = None
    snapshot_path: str | None = None
    evolution_id: str | None = None
    evolution_path: str | None = None
    reconciliation_status: str = "not_applicable"  # "completed" | "failed_pending_retry" | "not_applicable"
    reconciliation_error: str | None = None
    escalated_from: str | None = None
    llm_calls: int = 0
    is_retroactive_prior_year: bool = False
    affected_use_review_notices: tuple[str, ...] = ()
    companion_notices_absorbed: tuple[str, ...] = ()
    skipped_intermediate_versions: tuple[str, ...] = ()
    reason: str | None = None
    details: dict[str, Any] = field(default_factory=dict)


def _canonical_proc_hash(proc_id: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(proc_id, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _invoke_revision_provider(
    provider: SemanticProvider,
    *,
    stage: str,
    purpose: str,
    payload: Mapping[str, Any],
) -> Mapping[str, Any]:
    """Call ``GatewaySemanticProvider.workpaper_request`` or ``SemanticProvider.repair/verify``."""
    if hasattr(provider, "workpaper_request") and callable(provider.workpaper_request):
        resp = provider.workpaper_request(purpose, dict(payload))
    elif stage == "verify" and hasattr(provider, "verify") and callable(provider.verify):
        resp = provider.verify(dict(payload))
    elif hasattr(provider, "repair") and callable(provider.repair):
        resp = provider.repair(dict(payload))
    else:
        raise TypeError(f"provider lacks revision method for stage={stage!r}")
    if isinstance(resp, Mapping):
        return resp
    if hasattr(resp, "model_dump"):
        return resp.model_dump(mode="json")
    raise TypeError(f"unexpected provider response type for purpose={purpose!r}")


def _remap_call_pages_and_sections(
    call_dict: dict[str, Any],
    *,
    section_id_map: Mapping[str, str],
    new_sections: Sequence[Any],
    new_ev_by_id: Mapping[str, WorkpaperEvidence],
    old_ev_by_id: Mapping[str, WorkpaperEvidence],
    all_fact_ev_ids: Mapping[str, tuple[str, ...]],
) -> dict[str, Any]:
    out = dict(call_dict)
    valid_sec_ids = [s.section_id for s in new_sections]
    valid_sec_set = set(valid_sec_ids)
    raw_secs = [str(sid) for sid in (out.get("section_ids") or ())]
    if (
        out.get("purpose") == "extract_profile_workpaper"
        or str(out.get("request_id") or "").endswith(":workpaper:review:macro")
    ):
        remapped_secs = valid_sec_ids
    else:
        remapped_secs = [sid for sid in raw_secs if sid in valid_sec_set] or valid_sec_ids
    out["section_ids"] = list(dict.fromkeys(remapped_secs))

    # For focused-review shards, remap from the union of facts' new evidence pages; otherwise all new primary pages.
    all_primary_pages = sorted(
        {
            sp.page
            for ev in new_ev_by_id.values()
            if ev.evidence_source_kind != "correction_addendum"
            for sp in ev.source_spans
        }
    )
    old_pages_set = set(out.get("physical_pages") or ())
    if out.get("purpose") == "extract_profile_workpaper" or str(out.get("request_id") or "").endswith(":workpaper:review:macro"):
        out["physical_pages"] = all_primary_pages
    elif ":workpaper:review:shard-" in str(out.get("request_id") or ""):
        # Map every old page appearing on the shard to its corresponding re-anchored new pages.
        old_to_new_pages: dict[int, set[int]] = {}
        for eid, old_ev in old_ev_by_id.items():
            new_ev = new_ev_by_id.get(eid)
            if new_ev is None or len(old_ev.source_spans) != len(new_ev.source_spans):
                continue
            for old_sp, new_sp in zip(old_ev.source_spans, new_ev.source_spans):
                old_to_new_pages.setdefault(old_sp.page, set()).add(new_sp.page)
        mapped = {np for op in old_pages_set for np in old_to_new_pages.get(op, ())}
        out["physical_pages"] = sorted(mapped) if mapped else all_primary_pages
    else:
        out["physical_pages"] = all_primary_pages
    return out


def _persist_snapshot_and_evolution(
    writer: CompanyProfileResearchWriter,
    new_record: CompanyProfileRuntimeRecordV3,
    *,
    prior_work_id: str,
    prior_paper: CompanyProfileWorkpaper,
    update_mode: str,
    revision_diff_scope: str,
    companion_notices_absorbed: Sequence[str],
    skipped_intermediate_versions: Sequence[str],
    model_attribution: Mapping[str, Any],
) -> tuple[Path, str | None, str | None, str, str | None]:
    snap_path = writer.persist(new_record)
    evo_id: str | None = None
    evo_path: str | None = None
    recon_status = "completed"
    recon_error: str | None = None
    try:
        evo_record = build_same_year_revision_evolution(
            instrument_id=new_record.report.instrument_id,
            from_work_id=prior_work_id,
            from_paper=prior_paper,
            to_work_id=new_record.work_id,
            to_paper=new_record.workpaper,
            update_mode=update_mode,
            revision_diff_scope=revision_diff_scope,
            companion_notices_absorbed=companion_notices_absorbed,
            skipped_intermediate_versions=skipped_intermediate_versions,
            model_attribution=model_attribution,
            effective_date=compute_effective_knowledge_date(
                new_record.report.published_at,
                [s.model_dump(mode="json") for s in (new_record.workpaper.addendum_sources or ())],
            ),
        )
        evo_id = evo_record.evolution_id
        evo_path = str(writer.persist_evolution(evo_record))
    except Exception as exc:  # noqa: BLE001 - decoupled evolution persistence must not roll back snapshot
        recon_status = "failed_pending_retry"
        recon_error = f"{type(exc).__name__}: {str(exc)[:240]}"
        logger.warning(
            "evolution persistence failed after snapshot commit for %s (%s): %s",
            new_record.work_id,
            new_record.report.instrument_id,
            recon_error,
        )
    return snap_path, evo_id, evo_path, recon_status, recon_error


def _build_revision_record(
    prior_record: CompanyProfileRuntimeRecordV3,
    *,
    new_work_id: str,
    new_report: ReportIdentity,
    new_paper: CompanyProfileWorkpaper,
    proc_identity: Mapping[str, Any],
) -> CompanyProfileRuntimeRecordV3:
    old_identity = prior_record.execution.input_identity
    assert old_identity is not None
    new_identity = old_identity.model_copy(
        update={
            "instrument_id": new_report.instrument_id,
            "report_id": new_report.report_id,
            "document_version": new_report.document_version,
            "report_period": new_report.report_period,
            "processing_identity": dict(proc_identity),
        }
    )
    return prior_record.model_copy(
        update={
            "work_id": new_work_id,
            "report": new_report,
            "assessment": prior_record.assessment.model_copy(update={"report": new_report}),
            "workpaper": new_paper,
            "execution": prior_record.execution.model_copy(update={"input_identity": new_identity}),
        }
    )


def execute_mode_r0_reanchor(
    consolidated: ConsolidatedPriorSnapshot,
    plan: RevisionPlan,
    *,
    new_report: ReportIdentity,
    new_pages: Sequence[Mapping[str, Any]],
    writer: CompanyProfileResearchWriter,
    is_retroactive_prior_year: bool = False,
) -> RevisionExecutionResult:
    """Execute 0-LLM deterministic coordinate re-anchoring (Mode R0)."""
    if plan.r0_blocked_reason or plan.reanchored_evidence is None or plan.reanchored_sections is None:
        raise ValueError(f"Mode R0 blocked: {plan.r0_blocked_reason or 'missing_reanchor_plan'}")

    old_paper = consolidated.paper
    old_ev_by_id = {e.evidence_id: e for e in old_paper.evidence}
    new_ev_by_id = {e.evidence_id: e for e in plan.reanchored_evidence}
    fact_ev_map = {
        f.fact_id: tuple(f.evidence_ids)
        for elem in workpaper_elements(old_paper).values()
        for f in elem.facts
    }

    payload = old_paper.model_dump(mode="json")
    payload["report"] = new_report.model_dump(mode="json")
    payload["reading_scope"]["sections"] = [s.model_dump(mode="json") for s in plan.reanchored_sections]
    payload["evidence"] = [e.model_dump(mode="json") for e in plan.reanchored_evidence]

    if payload.get("generation"):
        payload["generation"]["extraction"] = _remap_call_pages_and_sections(
            payload["generation"]["extraction"],
            section_id_map=plan.section_id_map,
            new_sections=plan.reanchored_sections,
            new_ev_by_id=new_ev_by_id,
            old_ev_by_id=old_ev_by_id,
            all_fact_ev_ids=fact_ev_map,
        )
        if payload["generation"].get("extraction_phases"):
            remapped_phases = [
                _remap_call_pages_and_sections(
                    ph,
                    section_id_map=plan.section_id_map,
                    new_sections=plan.reanchored_sections,
                    new_ev_by_id=new_ev_by_id,
                    old_ev_by_id=old_ev_by_id,
                    all_fact_ev_ids=fact_ev_map,
                )
                for ph in payload["generation"]["extraction_phases"]
            ]
            payload["generation"]["extraction_phases"] = remapped_phases
            payload["generation"]["extraction"] = remapped_phases[0]

    if payload.get("quality_review"):
        payload["quality_review"]["calls"] = [
            _remap_call_pages_and_sections(
                c,
                section_id_map=plan.section_id_map,
                new_sections=plan.reanchored_sections,
                new_ev_by_id=new_ev_by_id,
                old_ev_by_id=old_ev_by_id,
                all_fact_ev_ids=fact_ev_map,
            )
            for c in payload["quality_review"].get("calls") or ()
        ]

    if payload.get("use_review"):
        payload["use_review"]["report"] = new_report.model_dump(mode="json")
        # Drop prior-report gap_decisions whose parent_report no longer matches new_report.
        payload["use_review"].pop("gap_decisions", None)

    new_paper = CompanyProfileWorkpaper.model_validate(payload)
    new_paper.validate_pages(new_pages)

    # Verify exact delivery state preservation (reviewed/limited/withheld/source_only/duplicate).
    old_delivery = {e["fact_id"]: e["state"] for e in project_workpaper_delivery(old_paper)["facts"]}
    new_delivery = {e["fact_id"]: e["state"] for e in project_workpaper_delivery(new_paper)["facts"]}
    if old_delivery != new_delivery:
        raise ValueError("Mode R0 delivery state drift detected after re-anchoring")

    prior_proc = _record_processing_identity(consolidated.prior_record)
    absorbed_notice_ids = tuple(str(n.get("announcement_id") or "") for n in plan.companion_notices_absorbed if n.get("announcement_id"))
    new_proc: dict[str, Any] = {
        **prior_proc,
        "update_mode": "R0",
        "change_tier": "tier_4_revision",
        "update_metadata": {
            "actual_update_mode": "R0",
            "generation_mode": "revision_reanchored",
            "change_tier": "tier_4_revision",
            "revision_diff_scope": plan.revision_diff_scope,
            "is_retroactive_prior_year": is_retroactive_prior_year,
        },
        "lineage": {
            "same_period_predecessor_work_id": consolidated.primary_work_id,
            "absorbed_predecessor_work_ids": list(consolidated.absorbed_predecessor_work_ids),
            "asset_decision_id": plan.asset_decision_id,
            "skipped_intermediate_versions": list(plan.skipped_intermediate_versions),
        },
        "revision_reanchor_provenance": plan.pre_reanchor_provenance,
    }
    work_id_hash = versioned_work_identity_hash(
        _canonical_proc_hash(new_proc), new_report.instrument_id, new_report.document_version
    )
    new_work_id = f"rev-r0-{work_id_hash[:24]}"
    new_record = _build_revision_record(
        consolidated.prior_record,
        new_work_id=new_work_id,
        new_report=new_report,
        new_paper=new_paper,
        proc_identity=new_proc,
    )
    snap_path, evo_id, evo_path, recon_status, recon_error = _persist_snapshot_and_evolution(
        writer,
        new_record,
        prior_work_id=consolidated.primary_work_id,
        prior_paper=old_paper,
        update_mode="R0",
        revision_diff_scope=plan.revision_diff_scope,
        companion_notices_absorbed=absorbed_notice_ids,
        skipped_intermediate_versions=plan.skipped_intermediate_versions,
        model_attribution={"llm_calls": 0, "mode": "R0"},
    )
    return RevisionExecutionResult(
        status="completed",
        actual_mode="R0",
        instrument_id=new_report.instrument_id,
        fiscal_year=plan.fiscal_year,
        work_id=new_work_id,
        snapshot_path=str(snap_path),
        evolution_id=evo_id,
        evolution_path=evo_path,
        reconciliation_status=recon_status,
        reconciliation_error=recon_error,
        llm_calls=0,
        is_retroactive_prior_year=is_retroactive_prior_year,
        companion_notices_absorbed=absorbed_notice_ids,
        skipped_intermediate_versions=plan.skipped_intermediate_versions,
    )


def _apply_patch_operations(
    paper_dict: dict[str, Any],
    *,
    ops_payload: Mapping[str, Any],
    evidence_sources: dict[str, WorkpaperEvidence],
    prior_use_decisions: Mapping[str, WorkpaperUseDecision],
    addendum_announcement_id: str | None = None,
    addendum_doc_version: str | None = None,
    source_pages: Sequence[Mapping[str, Any]] | None = None,
    default_doc_version: str | None = None,
) -> tuple[set[str], list[str], dict[str, WorkpaperFact]]:
    """Apply ``updates``, ``additions``, ``withdrawals`` cleanly and check source numbers."""
    modified_or_added_fids: set[str] = set()
    affected_use_notices: list[str] = []
    verified_candidates: dict[str, WorkpaperFact] = {}
    pages_by_num = (
        {int(p.get("page", p.get("page_number", 0))): str(p.get("text") or "") for p in source_pages}
        if source_pages else {}
    )

    def _register_new_ev(raw_ev: Mapping[str, Any]) -> WorkpaperEvidence:
        ev_dict = anchor_new_evidence_dict(
            raw_ev, pages_by_num, default_doc_version=(addendum_doc_version or default_doc_version)
        )
        if addendum_announcement_id and addendum_doc_version:
            ev_dict["evidence_source_kind"] = "correction_addendum"
            ev_dict["addendum_announcement_id"] = addendum_announcement_id
            ev_dict["document_version"] = addendum_doc_version
        ev_obj = WorkpaperEvidence.model_validate(ev_dict)
        evidence_sources[ev_obj.evidence_id] = ev_obj
        return ev_obj

    for raw_ev in ops_payload.get("new_evidence") or ():
        _register_new_ev(raw_ev)

    def _iter_fact_buckets(root_dict: dict[str, Any]):
        for ename, bucket in (root_dict.get("elements") or {}).items():
            yield ("elements", ename, bucket)
        for sname, bucket in (root_dict.get("supply_chain") or {}).items():
            if isinstance(bucket, dict):
                yield ("supply_chain", sname, bucket)
        if isinstance(root_dict.get("company_features"), dict):
            yield ("company_features", "company_features", root_dict["company_features"])

    def _resolve_target_bucket(root_dict: dict[str, Any], elem_name: str) -> dict[str, Any]:
        if elem_name in (root_dict.get("elements") or {}):
            return root_dict["elements"][elem_name]
        if elem_name.startswith("supply_chain."):
            sc_key = elem_name.split(".", 1)[1]
            root_dict.setdefault("supply_chain", {})
            return root_dict["supply_chain"].setdefault(sc_key, {"status": "unclear", "facts": [], "limitations": []})
        if isinstance(root_dict.get("supply_chain"), dict) and elem_name in root_dict["supply_chain"]:
            return root_dict["supply_chain"][elem_name]
        if elem_name == "company_features":
            return root_dict.setdefault("company_features", {"status": "unclear", "facts": [], "limitations": []})
        raise KeyError(f"unknown workpaper element bucket: {elem_name!r}")

    # Withdrawals across elements, supply_chain, and company_features.
    withdraw_ids = {str(fid).strip() for fid in (ops_payload.get("withdraw_fact_ids") or ()) if str(fid).strip()}
    withdrawn_buckets: list[dict[str, Any]] = []
    if withdraw_ids:
        for _g, _n, elem_data in _iter_fact_buckets(paper_dict):
            before = elem_data.get("facts") or ()
            kept = [f for f in before if f["fact_id"] not in withdraw_ids]
            if len(kept) != len(before):
                elem_data["facts"] = kept
                withdrawn_buckets.append(elem_data)
        for wid in sorted(withdraw_ids):
            if wid in prior_use_decisions:
                affected_use_notices.append(f"{wid}: {_USE_REVIEW_MODIFIED_NOTICE}（已撤回）")
            modified_or_added_fids.add(wid)

    # Updates across elements, supply_chain, and company_features.
    for item in ops_payload.get("updated_facts") or ():
        elem_name = str(item["element"])
        raw_fact = dict(item["fact"])
        fid = str(raw_fact["fact_id"])
        fact_obj = WorkpaperFact.model_validate(raw_fact)
        _check_fact_source(fact_obj, evidence_sources)
        dst_bucket = _resolve_target_bucket(paper_dict, elem_name)
        replaced = False
        for _group, ename, elem_data in _iter_fact_buckets(paper_dict):
            for idx, existing in enumerate(elem_data.get("facts") or ()):
                if existing["fact_id"] == fid:
                    if elem_data is dst_bucket:
                        elem_data["facts"][idx] = fact_obj.model_dump(mode="json")
                    else:
                        elem_data["facts"].pop(idx)
                        dst_bucket["facts"].append(fact_obj.model_dump(mode="json"))
                        dst_bucket["status"] = "observed"
                    replaced = True
                    break
            if replaced:
                break
        if not replaced:
            dst_bucket["facts"].append(fact_obj.model_dump(mode="json"))
            dst_bucket["status"] = "observed"
        verified_candidates[fid] = fact_obj
        modified_or_added_fids.add(fid)
        if fid in prior_use_decisions:
            affected_use_notices.append(f"{fid}: {_USE_REVIEW_MODIFIED_NOTICE}")

    # Additions across elements, supply_chain, and company_features.
    for item in ops_payload.get("added_facts") or ():
        elem_name = str(item["element"])
        fact_obj = WorkpaperFact.model_validate(dict(item["fact"]))
        _check_fact_source(fact_obj, evidence_sources)
        dst_bucket = _resolve_target_bucket(paper_dict, elem_name)
        dst_bucket["facts"].append(fact_obj.model_dump(mode="json"))
        dst_bucket["status"] = "observed"
        verified_candidates[fact_obj.fact_id] = fact_obj
        modified_or_added_fids.add(fact_obj.fact_id)

    for bkt in withdrawn_buckets:
        if not bkt.get("facts") and bkt.get("status") == "observed":
            bkt["status"] = "unclear"
            bkt["limitations"] = bkt.get("limitations") or ["修订版已撤回原事实，本要素暂无剩余有效事实。"]
    paper_dict["evidence"] = [e.model_dump(mode="json") for e in evidence_sources.values()]
    return modified_or_added_fids, affected_use_notices, verified_candidates


def execute_mode_r1_targeted_patch(
    consolidated: ConsolidatedPriorSnapshot,
    plan: RevisionPlan,
    *,
    new_report: ReportIdentity,
    new_pages: Sequence[Mapping[str, Any]],
    provider: SemanticProvider,
    writer: CompanyProfileResearchWriter,
    prior_pages: Sequence[Mapping[str, Any]] | None = None,
    escalated_from: str | None = None,
    is_retroactive_prior_year: bool = False,
) -> RevisionExecutionResult:
    """Execute S4a-1 targeted LLM patch + local source verification (Mode R1)."""
    old_paper = consolidated.paper
    total_facts = sum(len(e.facts) for e in workpaper_elements(old_paper).values())
    if total_facts > 0 and plan.affected_ratio > _MAX_R1_AFFECTED_RATIO:
        return RevisionExecutionResult(status="escalated_to_f1", actual_mode="F1", instrument_id=new_report.instrument_id, fiscal_year=plan.fiscal_year, escalated_from=escalated_from or "R1", reason="affected_facts_exceed_30_percent")

    # Re-anchor unaffected evidence to replacement PDF when available.
    if plan.reanchored_evidence is not None:
        base_ev_list = list(plan.reanchored_evidence)
    elif plan.partial_reanchored_evidence:
        base_ev_list = list(plan.partial_reanchored_evidence)
    else:
        ev_re, _ = reanchor_evidence_spans(
            [e for e in old_paper.evidence if e.evidence_id not in {f["evidence_id"] for f in plan.reanchor_failures}],
            new_pages,
            new_document_version=new_report.document_version,
            prior_pages=prior_pages,
            return_partial=True,
        )
        base_ev_list = list(ev_re or ())
    ev_by_id = {e.evidence_id: e for e in base_ev_list}

    affected_id_set = set(plan.affected_fact_ids)
    affected_facts = [
        {"element": ename, "fact": f.model_dump(mode="json")}
        for ename, elem in workpaper_elements(old_paper).items()
        for f in elem.facts if f.fact_id in affected_id_set
    ]
    target_pgs: set[int] = set()
    priority_pgs: set[int] = set()
    changed_sid_set = {plan.section_id_map.get(s, s) for s in plan.changed_section_ids} if plan.reanchored_sections else set(plan.changed_section_ids)
    for sec in (plan.reanchored_sections or old_paper.reading_scope.sections):
        if sec.section_id in changed_sid_set:
            target_pgs.update(range(int(sec.start_page), int(sec.end_page) + 1))
    old_ev_lookup = {e.evidence_id: e for e in old_paper.evidence}
    for fail in plan.reanchor_failures:
        fev = old_ev_lookup.get(str(fail.get("evidence_id") or ""))
        if fev is not None:
            for sp in fev.source_spans:
                priority_pgs.update((sp.page - 1, sp.page, sp.page + 1))
    repair_source_pages = bounded_source_pages(new_pages, target_pgs, priority_pages=priority_pgs)

    llm_calls = 0
    try:
        patch_resp = _invoke_revision_provider(
            provider,
            stage="repair",
            purpose="patch_revision_workpaper",
            payload={
                "instrument_id": new_report.instrument_id,
                "fiscal_year": plan.fiscal_year,
                "new_document_version": new_report.document_version,
                "affected_fact_ids": list(plan.affected_fact_ids),
                "affected_facts": affected_facts,
                "available_evidence_ids": sorted(ev_by_id),
                "changed_section_ids": list(plan.changed_section_ids),
                "companion_notices": list(plan.companion_notices_absorbed),
                "source_pages": repair_source_pages,
            },
        )
        llm_calls += 1
        verify_pgs: set[int] = set()
        for raw_ev in patch_resp.get("new_evidence") or ():
            for sp in (raw_ev.get("source_spans") or () if isinstance(raw_ev, Mapping) else ()):
                if isinstance(sp, Mapping) and isinstance(sp.get("page"), int):
                    verify_pgs.add(sp["page"])
        for grp in (patch_resp.get("updated_facts") or (), patch_resp.get("added_facts") or ()):
            for it in grp:
                for eid in ((it.get("fact") or {}).get("evidence_ids") or () if isinstance(it, Mapping) else ()):
                    ev_ref = ev_by_id.get(str(eid))
                    if ev_ref is not None:
                        verify_pgs.update(sp.page for sp in ev_ref.source_spans)
        verify_resp = _invoke_revision_provider(
            provider,
            stage="verify",
            purpose="verify_revision_patch",
            payload={
                "instrument_id": new_report.instrument_id,
                "patch_summary": list(patch_resp.get("updated_facts") or ()),
                "new_evidence": list(patch_resp.get("new_evidence") or ()),
                "added_facts": list(patch_resp.get("added_facts") or ()),
                "withdraw_fact_ids": list(patch_resp.get("withdraw_fact_ids") or ()),
                "source_pages": bounded_source_pages(new_pages, verify_pgs),
            },
        )
        llm_calls += 1
    except Exception as exc:  # noqa: BLE001 - provider/contract failure escalates safely to F1
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=new_report.instrument_id,
            fiscal_year=plan.fiscal_year,
            escalated_from=escalated_from or "R1",
            llm_calls=llm_calls,
            reason=f"r1_provider_error:{type(exc).__name__}",
        )

    payload = old_paper.model_dump(mode="json")
    payload["report"] = new_report.model_dump(mode="json")
    if plan.reanchored_sections is not None:
        payload["reading_scope"]["sections"] = [s.model_dump(mode="json") for s in plan.reanchored_sections]

    prior_use_decisions = (
        {d.fact_id: d for d in old_paper.use_review.decisions} if old_paper.use_review else {}
    )
    try:
        modified_fids, affected_notices, verified_candidates = _apply_patch_operations(
            payload,
            ops_payload=patch_resp,
            evidence_sources=ev_by_id,
            prior_use_decisions=prior_use_decisions,
            source_pages=new_pages,
            default_doc_version=new_report.document_version,
        )
    except (ValueError, KeyError, TypeError) as exc:
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=new_report.instrument_id,
            fiscal_year=plan.fiscal_year,
            escalated_from=escalated_from or "R1",
            llm_calls=llm_calls,
            reason=f"r1_patch_validation_failed:{exc}",
        )

    if total_facts > 0 and (len(modified_fids) / total_facts) > _MAX_R1_AFFECTED_RATIO:
        return RevisionExecutionResult(status="escalated_to_f1", actual_mode="F1", instrument_id=new_report.instrument_id, fiscal_year=plan.fiscal_year, escalated_from=escalated_from or "R1", llm_calls=llm_calls, reason="patched_facts_exceed_30_percent")

    # Preserve unaffected UseReview decisions verbatim; do NOT misbind modified facts.
    if old_paper.use_review is not None:
        kept_decisions = [
            d.model_dump(mode="json")
            for d in old_paper.use_review.decisions
            if d.fact_id not in modified_fids
        ]
        if kept_decisions:
            payload["use_review"] = WorkpaperUseReview(
                report=new_report,
                reviewer=old_paper.use_review.reviewer,
                reference=old_paper.use_review.reference,
                reference_sha256=old_paper.use_review.reference_sha256,
                decisions=tuple(WorkpaperUseDecision.model_validate(d) for d in kept_decisions),
            ).model_dump(mode="json")
        else:
            payload.pop("use_review", None)

    if affected_notices:
        payload["standardization_notes"] = list(
            dict.fromkeys([*(payload.get("standardization_notes") or ()), *affected_notices])
        )

    # Record verified hashes strictly: None means invalid verify contract -> escalate; [] means 0 accepted!
    raw_accepted = verify_resp.get("accepted_fact_ids")
    if raw_accepted is None or not isinstance(raw_accepted, (list, tuple, set)):
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=new_report.instrument_id,
            fiscal_year=plan.fiscal_year,
            escalated_from=escalated_from or "R1",
            llm_calls=llm_calls,
            reason="r1_verify_missing_accepted_fact_ids",
        )
    accepted_ids = {str(fid) for fid in raw_accepted}
    if payload.get("quality_review"):
        cur_hashes = dict(payload["quality_review"].get("checked_fact_hashes") or {})
        cur_ids = list(payload["quality_review"].get("checked_fact_ids") or ())
        for fid in modified_fids:
            cur_hashes.pop(fid, None)
            cur_ids = [x for x in cur_ids if x != fid]
        for fid, fact_obj in verified_candidates.items():
            if fid in accepted_ids:
                cur_hashes[fid] = workpaper_fact_hash(fact_obj)
                if fid not in cur_ids:
                    cur_ids.append(fid)
        payload["quality_review"]["checked_fact_hashes"] = cur_hashes
        payload["quality_review"]["checked_fact_ids"] = cur_ids
        # Remove stale findings targeting modified/withdrawn facts or dropped un-reanchorable evidence IDs.
        payload["quality_review"]["findings"] = [
            f
            for f in (payload["quality_review"].get("findings") or ())
            if f.get("affected_fact_id") not in modified_fids
            and set(f.get("evidence_ids") or ()) <= set(ev_by_id)
        ]
        # Remap review call section_ids / physical_pages when replacement PDF shifts page numbers.
        old_ev_by_id = {e.evidence_id: e for e in old_paper.evidence}
        new_ev_by_id = {e.evidence_id: e for e in ev_by_id.values()}
        fact_ev_map = {
            f.fact_id: tuple(f.evidence_ids)
            for elem in workpaper_elements(old_paper).values()
            for f in elem.facts
        }
        new_secs = plan.reanchored_sections or old_paper.reading_scope.sections
        payload["quality_review"]["calls"] = [
            _remap_call_pages_and_sections(
                c,
                section_id_map=plan.section_id_map,
                new_sections=new_secs,
                new_ev_by_id=new_ev_by_id,
                old_ev_by_id=old_ev_by_id,
                all_fact_ev_ids=fact_ev_map,
            )
            for c in (payload["quality_review"].get("calls") or ())
        ]

    if payload.get("generation"):
        new_sec_ids = [s["section_id"] for s in payload["reading_scope"]["sections"]]
        primary_pages = sorted(
            {
                sp["page"]
                for ev in payload["evidence"]
                if ev.get("evidence_source_kind") != "correction_addendum"
                for sp in ev["source_spans"]
            }
        )
        payload["generation"]["extraction"]["section_ids"] = new_sec_ids
        payload["generation"]["extraction"]["physical_pages"] = primary_pages
        if payload["generation"].get("extraction_phases"):
            for ph in payload["generation"]["extraction_phases"]:
                ph["section_ids"] = new_sec_ids
                ph["physical_pages"] = primary_pages

    try:
        from .workpaper_render import standardize_workpaper_metrics

        new_paper = standardize_workpaper_metrics(CompanyProfileWorkpaper.model_validate(payload))
        new_paper.validate_pages(new_pages)
    except ValueError as exc:
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=new_report.instrument_id,
            fiscal_year=plan.fiscal_year,
            escalated_from=escalated_from or "R1",
            llm_calls=llm_calls,
            reason=f"r1_page_or_schema_validation_failed:{exc}",
        )

    prior_proc = _record_processing_identity(consolidated.prior_record)
    absorbed_notice_ids = tuple(str(n.get("announcement_id") or "") for n in plan.companion_notices_absorbed if n.get("announcement_id"))
    new_proc: dict[str, Any] = {
        **prior_proc,
        "update_mode": "R1",
        "change_tier": "tier_4_revision",
        "update_metadata": {
            "actual_update_mode": "R1",
            "generation_mode": "revision_targeted_patch",
            "change_tier": "tier_4_revision",
            "revision_diff_scope": plan.revision_diff_scope,
            "escalated_from": escalated_from,
            "is_retroactive_prior_year": is_retroactive_prior_year,
            "affected_use_review_notices": affected_notices,
        },
        "lineage": {
            "same_period_predecessor_work_id": consolidated.primary_work_id,
            "absorbed_predecessor_work_ids": list(consolidated.absorbed_predecessor_work_ids),
            "asset_decision_id": plan.asset_decision_id,
            "skipped_intermediate_versions": list(plan.skipped_intermediate_versions),
        },
    }
    work_id_hash = versioned_work_identity_hash(
        _canonical_proc_hash(new_proc), new_report.instrument_id, new_report.document_version
    )
    new_work_id = f"rev-r1-{work_id_hash[:24]}"
    new_record = _build_revision_record(
        consolidated.prior_record,
        new_work_id=new_work_id,
        new_report=new_report,
        new_paper=new_paper,
        proc_identity=new_proc,
    )
    snap_path, evo_id, evo_path, recon_status, recon_error = _persist_snapshot_and_evolution(
        writer,
        new_record,
        prior_work_id=consolidated.primary_work_id,
        prior_paper=old_paper,
        update_mode="R1",
        revision_diff_scope=plan.revision_diff_scope,
        companion_notices_absorbed=absorbed_notice_ids,
        skipped_intermediate_versions=plan.skipped_intermediate_versions,
        model_attribution={"llm_calls": llm_calls, "mode": "R1"},
    )
    return RevisionExecutionResult(
        status="completed",
        actual_mode="R1",
        instrument_id=new_report.instrument_id,
        fiscal_year=plan.fiscal_year,
        work_id=new_work_id,
        snapshot_path=str(snap_path),
        evolution_id=evo_id,
        evolution_path=evo_path,
        reconciliation_status=recon_status,
        reconciliation_error=recon_error,
        escalated_from=escalated_from,
        llm_calls=llm_calls,
        is_retroactive_prior_year=is_retroactive_prior_year,
        affected_use_review_notices=tuple(affected_notices),
        companion_notices_absorbed=absorbed_notice_ids,
        skipped_intermediate_versions=plan.skipped_intermediate_versions,
    )


def execute_s4b_correction_addendum(
    consolidated: ConsolidatedPriorSnapshot,
    *,
    notice: Mapping[str, Any],
    primary_pages: Sequence[Mapping[str, Any]],
    notice_pages: Sequence[Mapping[str, Any]] | None,
    provider: SemanticProvider | None,
    writer: CompanyProfileResearchWriter,
    is_retroactive_prior_year: bool = False,
) -> RevisionExecutionResult:
    """Handle standalone S4b correction notice without replacing the primary report."""
    old_paper = consolidated.paper
    inst = old_paper.report.instrument_id
    fy = fiscal_year_from_period(old_paper.report.report_period) or 0
    notice_text = "\n".join(str(p.get("text") or "") for p in (notice_pages or ()))
    screened = screen_correction_notice_impact(
        notice_text, local_pdf_exists=bool(notice_pages)
    )
    if screened["disposition"] in {"pending_pdf_acquisition", "no_profile_impact"}:
        return RevisionExecutionResult(
            status=screened["disposition"],
            actual_mode="L0",
            instrument_id=inst,
            fiscal_year=fy,
            reason=screened["reason"],
            details=screened,
        )
    if provider is None:
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=inst,
            fiscal_year=fy,
            reason="semantic_provider_required_for_s4b_patch",
        )

    notice_hash = str(notice["content_hash"])
    ann_id = str(notice["announcement_id"])
    notice_pub = str(notice["published_at"])
    notice_title = str(notice.get("title") or "年报更正公告")

    existing_facts = [
        {"element": ename, "fact_id": f.fact_id, "text": f.text[:240], "period": f.period, "subject_scope": f.subject_scope}
        for ename, elem in workpaper_elements(old_paper).items()
        for f in elem.facts
    ]
    bounded_notice_pages = [
        {"page": int(p.get("page", p.get("page_number", 0))), "text": str(p.get("text") or "")[:6000]}
        for p in (notice_pages or ())[:25]
    ]
    llm_calls = 0
    try:
        patch_resp = _invoke_revision_provider(
            provider,
            stage="repair",
            purpose="patch_s4b_correction_addendum",
            payload={
                "instrument_id": inst,
                "fiscal_year": fy,
                "notice_title": notice_title,
                "notice_document_version": notice_hash,
                "notice_text": notice_text[:20_000],
                "notice_pages": bounded_notice_pages,
                "existing_facts": existing_facts,
            },
        )
        llm_calls += 1
        verify_resp = _invoke_revision_provider(
            provider,
            stage="verify",
            purpose="verify_s4b_correction_addendum",
            payload={
                "instrument_id": inst,
                "notice_document_version": notice_hash,
                "updated_facts": list(patch_resp.get("updated_facts") or ()),
                "new_evidence": list(patch_resp.get("new_evidence") or ()),
                "added_facts": list(patch_resp.get("added_facts") or ()),
                "withdraw_fact_ids": list(patch_resp.get("withdraw_fact_ids") or ()),
                "notice_text": notice_text[:20_000],
            },
        )
        llm_calls += 1
    except Exception as exc:  # noqa: BLE001 - provider/contract failure escalates safely to F1
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=inst,
            fiscal_year=fy,
            escalated_from="R1",
            llm_calls=llm_calls,
            reason=f"s4b_provider_error:{type(exc).__name__}",
        )

    raw_accepted = verify_resp.get("accepted_fact_ids")
    if raw_accepted is None or not isinstance(raw_accepted, (list, tuple, set)):
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=inst,
            fiscal_year=fy,
            escalated_from="R1",
            llm_calls=llm_calls,
            reason="s4b_verify_missing_accepted_fact_ids",
        )
    accepted_ids = {str(fid) for fid in raw_accepted}

    payload = old_paper.model_dump(mode="json")
    ev_by_id = {e.evidence_id: e for e in old_paper.evidence}
    prior_use_decisions = (
        {d.fact_id: d for d in old_paper.use_review.decisions} if old_paper.use_review else {}
    )
    try:
        modified_fids, affected_notices, verified_candidates = _apply_patch_operations(
            payload,
            ops_payload=patch_resp,
            evidence_sources=ev_by_id,
            prior_use_decisions=prior_use_decisions,
            addendum_announcement_id=ann_id,
            addendum_doc_version=notice_hash,
            source_pages=notice_pages,
            default_doc_version=notice_hash,
        )
    except (ValueError, KeyError, TypeError) as exc:
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=inst,
            fiscal_year=fy,
            escalated_from="R1",
            llm_calls=llm_calls,
            reason=f"s4b_patch_validation_failed:{exc}",
        )
    addendum_ref = WorkpaperAddendumSource(
        announcement_id=ann_id,
        source_announcement_id=notice.get("source_announcement_id"),
        attachment_id=notice.get("attachment_id"),
        content_hash=notice_hash,
        title=notice_title,
        published_at=notice_pub,
        affected_fact_ids=tuple(sorted(modified_fids)),
    )
    existing_addenda = list(payload.get("addendum_sources") or ())
    existing_addenda.append(addendum_ref.model_dump(mode="json"))
    payload["addendum_sources"] = existing_addenda

    if old_paper.use_review is not None:
        kept_decisions = [
            d.model_dump(mode="json")
            for d in old_paper.use_review.decisions
            if d.fact_id not in modified_fids
        ]
        if kept_decisions:
            payload["use_review"]["decisions"] = kept_decisions
        else:
            payload.pop("use_review", None)
    if affected_notices:
        payload["standardization_notes"] = list(
            dict.fromkeys([*(payload.get("standardization_notes") or ()), *affected_notices])
        )
    if payload.get("quality_review"):
        cur_hashes = dict(payload["quality_review"].get("checked_fact_hashes") or {})
        cur_ids = list(payload["quality_review"].get("checked_fact_ids") or ())
        for fid in modified_fids:
            cur_hashes.pop(fid, None)
            cur_ids = [x for x in cur_ids if x != fid]
        for fid, fact_obj in verified_candidates.items():
            if fid in accepted_ids:
                cur_hashes[fid] = workpaper_fact_hash(fact_obj)
                if fid not in cur_ids:
                    cur_ids.append(fid)
        payload["quality_review"]["checked_fact_hashes"] = cur_hashes
        payload["quality_review"]["checked_fact_ids"] = cur_ids
        payload["quality_review"]["findings"] = [
            f
            for f in (payload["quality_review"].get("findings") or ())
            if f.get("affected_fact_id") not in modified_fids
        ]

    try:
        from .workpaper_render import standardize_workpaper_metrics

        new_paper = standardize_workpaper_metrics(CompanyProfileWorkpaper.model_validate(payload))
        new_paper.validate_pages(primary_pages, addendum_pages={notice_hash: list(notice_pages or ())})
    except ValueError as exc:
        return RevisionExecutionResult(
            status="escalated_to_f1",
            actual_mode="F1",
            instrument_id=inst,
            fiscal_year=fy,
            escalated_from="R1",
            llm_calls=llm_calls,
            reason=f"s4b_page_or_schema_validation_failed:{exc}",
        )

    prior_proc = _record_processing_identity(consolidated.prior_record)
    proc_addenda = [*(prior_proc.get("addendum_sources") or ()), addendum_ref.model_dump(mode="json")]
    all_add_hashes = [str(item["content_hash"]) for item in proc_addenda]
    new_proc: dict[str, Any] = {
        **prior_proc,
        "addendum_sources": proc_addenda,
        "update_mode": "R1",
        "change_tier": "tier_4_revision",
        "update_metadata": {
            "actual_update_mode": "R1",
            "generation_mode": "s4b_correction_addendum",
            "change_tier": "tier_4_revision",
            "is_retroactive_prior_year": is_retroactive_prior_year,
            "affected_use_review_notices": affected_notices,
        },
        "lineage": {
            "same_period_predecessor_work_id": consolidated.primary_work_id,
            "absorbed_predecessor_work_ids": list(consolidated.absorbed_predecessor_work_ids),
        },
    }
    work_id_hash = versioned_work_identity_hash(
        _canonical_proc_hash(new_proc),
        inst,
        old_paper.report.document_version,
        addendum_hashes=all_add_hashes,
    )
    new_work_id = f"rev-s4b-{work_id_hash[:24]}"
    new_record = _build_revision_record(
        consolidated.prior_record,
        new_work_id=new_work_id,
        new_report=old_paper.report,
        new_paper=new_paper,
        proc_identity=new_proc,
    )
    snap_path, evo_id, evo_path, recon_status, recon_error = _persist_snapshot_and_evolution(
        writer,
        new_record,
        prior_work_id=consolidated.primary_work_id,
        prior_paper=old_paper,
        update_mode="R1",
        revision_diff_scope="s4b_correction_addendum",
        companion_notices_absorbed=(),
        skipped_intermediate_versions=(),
        model_attribution={"llm_calls": llm_calls, "mode": "R1", "kind": "s4b_addendum"},
    )
    return RevisionExecutionResult(
        status="completed",
        actual_mode="R1",
        instrument_id=inst,
        fiscal_year=fy,
        work_id=new_work_id,
        snapshot_path=str(snap_path),
        evolution_id=evo_id,
        evolution_path=evo_path,
        reconciliation_status=recon_status,
        reconciliation_error=recon_error,
        llm_calls=llm_calls,
        is_retroactive_prior_year=is_retroactive_prior_year,
        affected_use_review_notices=tuple(affected_notices),
    )


def run_same_year_revision(
    consolidated: ConsolidatedPriorSnapshot,
    *,
    new_report: ReportIdentity,
    prior_pages: Sequence[Mapping[str, Any]],
    new_pages: Sequence[Mapping[str, Any]],
    writer: CompanyProfileResearchWriter,
    provider: SemanticProvider | None = None,
    ocr_recovered: bool = False,
    companion_notices_absorbed: Sequence[Mapping[str, Any]] = (),
    skipped_intermediate_versions: Sequence[str] = (),
    asset_decision_id: str | None = None,
    is_retroactive_prior_year: bool = False,
) -> RevisionExecutionResult:
    """Unified S4a entry enforcing upward-only ``R0 -> R1 -> F1`` escalation."""
    fy = fiscal_year_from_period(new_report.report_period) or 0
    plan = plan_same_year_revision(
        consolidated,
        prior_pages=prior_pages,
        new_pages=new_pages,
        new_document_version=new_report.document_version,
        fiscal_year=fy,
        ocr_recovered=ocr_recovered,
        companion_notices_absorbed=companion_notices_absorbed,
        skipped_intermediate_versions=skipped_intermediate_versions,
        asset_decision_id=asset_decision_id,
    )
    if plan.recommended_mode == "R0":
        try:
            return execute_mode_r0_reanchor(
                consolidated,
                plan,
                new_report=new_report,
                new_pages=new_pages,
                writer=writer,
                is_retroactive_prior_year=is_retroactive_prior_year,
            )
        except ValueError as exc:
            logger.warning("Mode R0 failed safely for %s (%s); escalating to R1", new_report.instrument_id, exc)
            if provider is None:
                return RevisionExecutionResult(
                    status="escalated_to_f1",
                    actual_mode="F1",
                    instrument_id=new_report.instrument_id,
                    fiscal_year=fy,
                    escalated_from="R0",
                    reason=f"r0_failed_no_provider:{exc}",
                )
            return execute_mode_r1_targeted_patch(
                consolidated,
                plan,
                new_report=new_report,
                new_pages=new_pages,
                provider=provider,
                writer=writer,
                prior_pages=prior_pages,
                escalated_from="R0",
                is_retroactive_prior_year=is_retroactive_prior_year,
            )
    if plan.recommended_mode == "R1":
        if provider is None:
            return RevisionExecutionResult(
                status="escalated_to_f1",
                actual_mode="F1",
                instrument_id=new_report.instrument_id,
                fiscal_year=fy,
                escalated_from="R1",
                reason="semantic_provider_required_for_r1",
            )
        return execute_mode_r1_targeted_patch(
            consolidated,
            plan,
            new_report=new_report,
            new_pages=new_pages,
            provider=provider,
            writer=writer,
            prior_pages=prior_pages,
            is_retroactive_prior_year=is_retroactive_prior_year,
        )
    return RevisionExecutionResult(
        status="escalated_to_f1",
        actual_mode="F1",
        instrument_id=new_report.instrument_id,
        fiscal_year=fy,
        reason=plan.r0_blocked_reason or "broad_restatement",
        skipped_intermediate_versions=tuple(skipped_intermediate_versions),
    )


def _resolve_blob_path(conn: sqlite3.Connection, content_hash: str | None) -> Path | None:
    if not content_hash:
        return None
    has_blob = (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'official_document_blobs' LIMIT 1"
        ).fetchone()
        is not None
    )
    if not has_blob:
        return None
    row = conn.execute(
        "SELECT canonical_path FROM official_document_blobs WHERE content_hash = ? LIMIT 1",
        (content_hash,),
    ).fetchone()
    if row and row[0]:
        p = Path(str(row[0]))
        return p if p.is_file() else None
    return None


_extract_native_and_layout_pages = extract_native_and_layout_pages_for_revision


def discover_pending_revisions(
    *,
    fiscal_year: int,
    db_dir: str | Path,
    output_root: Path,
    instrument_ids: Sequence[str] = (),
    include_correction_notices: bool = True,
    include_prior_year_revisions: bool = False,
) -> dict[str, Any]:
    """Discover stocks with unprofiled replacement PDFs or standalone S4b notices (0 LLM)."""
    from .read_index import _CompanyProfileReadIndex

    _, r_path, _ = resolve_domain_db_paths(output_root, db_dir=db_dir)
    if r_path is None or not r_path.is_file():
        return {"pending_full_revisions": [], "pending_standalone_notices": [], "skipped_current": 0}

    wanted = {str(x).strip().upper() for x in instrument_ids if str(x).strip()}
    idx = _CompanyProfileReadIndex(output_root, research_db=r_path)
    idx.sync_with_details()
    versions_by_fy, filenames_by_fy = load_index_reviewed_by_fy(idx, wanted=wanted or None)
    addenda_cache: dict[tuple[str, int], set[str]] = {}
    pending_full: list[dict[str, Any]] = []
    pending_notices: list[dict[str, Any]] = []
    skipped_current = 0

    with contextlib.closing(sqlite3.connect(f"{r_path.resolve().as_uri()}?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        has_dec = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'official_annual_report_decisions' LIMIT 1"
            ).fetchone()
            is not None
        )
        eff_cols = {r[1] for r in conn.execute("PRAGMA table_info(effective_annual_reports)").fetchall()}
        dec_state_clause = "AND decision_state = 'current'" if "decision_state" in eff_cols else ""
        asset_col = "asset_id," if "asset_id" in eff_cols else "NULL AS asset_id,"
        fy_cond = "fiscal_year <= ?" if include_prior_year_revisions else "fiscal_year = ?"
        rows = conn.execute(
            f"SELECT {asset_col} instrument_id, fiscal_year, content_hash, published_at, variant"
            " FROM effective_annual_reports"
            " WHERE visibility_state = 'production' AND availability = 'local_valid'"
            "   AND document_family = 'annual_report' AND is_full_report = 1"
            f"   {dec_state_clause}"
            f"   AND {fy_cond}"
            " ORDER BY instrument_id ASC, fiscal_year DESC",
            (int(fiscal_year),),
        ).fetchall()
        for row in rows:
            code = str(row["instrument_id"]).upper()
            row_fy = int(row["fiscal_year"])
            if wanted and code not in wanted:
                continue
            cur_hash = str(row["content_hash"] or "")
            key = (code, row_fy)
            known = versions_by_fy.get(key, set())
            dec_rows = (
                conn.execute(
                    "SELECT decision_id, predecessor_content_hash, replacement_content_hash"
                    " FROM official_annual_report_decisions"
                    " WHERE instrument_id = ? AND fiscal_year = ? AND decision_kind = 'replacement'"
                    " ORDER BY rowid ASC",
                    (code, row_fy),
                ).fetchall()
                if has_dec
                else []
            )
            is_replacement = str(row["variant"] or "") != "original" or bool(dec_rows)
            if cur_hash in known:
                skipped_current += 1
                if include_correction_notices:
                    # Pass replacement published_at so companion notices stay absorbed!
                    rep_pub = str(row["published_at"] or "") if is_replacement else None
                    _, standalone = discover_correction_notices(
                        r_path, code, row_fy, full_replacement_published_at=rep_pub
                    )
                    if standalone:
                        applied_add = load_applied_addendum_keys(
                            output_root, key, filenames_by_fy.get(key, ()), addenda_cache
                        )
                        for n in standalone:
                            if (
                                str(n.get("announcement_id") or "") in applied_add
                                or (n.get("content_hash") and str(n["content_hash"]) in applied_add)
                            ):
                                continue
                            pending_notices.append({"instrument_id": code, "fiscal_year": row_fy, **n})
                continue
            if known and is_replacement:
                absorbed, standalone = (
                    discover_correction_notices(
                        r_path,
                        code,
                        row_fy,
                        full_replacement_published_at=str(row["published_at"] or ""),
                    )
                    if include_correction_notices
                    else ([], [])
                )
                pred_hash = (
                    str(dec_rows[-1]["predecessor_content_hash"] or "") if dec_rows else ""
                )
                if not pred_hash:
                    pred_hash = next(iter(sorted(known)))
                skipped_inter = [
                    str(d["replacement_content_hash"])
                    for d in dec_rows[:-1]
                    if d["replacement_content_hash"] and str(d["replacement_content_hash"]) not in known
                ]
                prior_pdf = _resolve_blob_path(conn, pred_hash)
                new_pdf = _resolve_blob_path(conn, cur_hash)
                pending_full.append(
                    {
                        "instrument_id": code,
                        "fiscal_year": row_fy,
                        "content_hash": cur_hash,
                        "predecessor_content_hash": pred_hash or None,
                        "asset_decision_id": (
                            str(dec_rows[-1]["decision_id"]) if dec_rows else str(row["asset_id"] or "") or None
                        ),
                        "published_at": str(row["published_at"] or ""),
                        "prior_pdf_path": str(prior_pdf) if prior_pdf else None,
                        "new_pdf_path": str(new_pdf) if new_pdf else None,
                        "companion_notices": absorbed,
                        "companion_notices_absorbed": len(absorbed),
                        "skipped_intermediate_versions": skipped_inter,
                        "is_retroactive_prior_year": row_fy < int(fiscal_year),
                    }
                )
                if standalone:
                    applied_add = load_applied_addendum_keys(
                        output_root, key, filenames_by_fy.get(key, ()), addenda_cache
                    )
                    for n in standalone:
                        if (
                            str(n.get("announcement_id") or "") in applied_add
                            or (n.get("content_hash") and str(n["content_hash"]) in applied_add)
                        ):
                            continue
                        pending_notices.append({"instrument_id": code, "fiscal_year": row_fy, **n})
    return {
        "pending_full_revisions": pending_full,
        "pending_standalone_notices": pending_notices,
        "skipped_current": skipped_current,
    }


def discover_and_run_revisions_batch(
    *,
    fiscal_year: int,
    db_dir: str | Path,
    output_root: Path,
    instrument_ids: Sequence[str] = (),
    include_correction_notices: bool = True,
    include_prior_year_revisions: bool = False,
    dry_run: bool = True,
    provider: SemanticProvider | None = None,
) -> dict[str, Any]:
    """Entry point invoked by ``batch_runner`` for ``update_strategy='revisions_only'``."""
    from .read_index import _CompanyProfileReadIndex
    from .record_models import COMMON_CORE_STORAGE_NAMESPACE
    from .revision_diff import consolidate_prior_snapshot_for_revision

    summary = discover_pending_revisions(
        fiscal_year=fiscal_year,
        db_dir=db_dir,
        output_root=output_root,
        instrument_ids=instrument_ids,
        include_correction_notices=include_correction_notices,
        include_prior_year_revisions=include_prior_year_revisions,
    )
    results: list[dict[str, Any]] = []
    executed_r0 = 0
    executed_r1 = 0
    escalated_f1 = 0
    escalated_for_llm = 0

    if not dry_run and summary["pending_full_revisions"]:
        _, r_path, _ = resolve_domain_db_paths(output_root, db_dir=db_dir)
        idx = _CompanyProfileReadIndex(output_root, research_db=r_path)
        idx.sync_with_details()
        ns_dir = output_root / COMMON_CORE_STORAGE_NAMESPACE
        writer = CompanyProfileResearchWriter(output_root)
        for item in summary["pending_full_revisions"]:
            code = item["instrument_id"]
            row_fy = int(item["fiscal_year"])
            prior_pdf_s = item.get("prior_pdf_path")
            new_pdf_s = item.get("new_pdf_path")
            if not prior_pdf_s or not new_pdf_s:
                escalated_f1 += 1
                results.append({"instrument_id": code, "fiscal_year": row_fy, "status": "missing_local_pdf"})
                continue
            conn_idx = idx._connect(idx.db_path, wal=False, readonly=True)
            try:
                frows = conn_idx.execute(
                    "SELECT filename FROM record_files"
                    " WHERE parse_status = 'valid_header' AND instrument_id = ? AND fiscal_year = ?"
                    " ORDER BY filename ASC",
                    (code, row_fy),
                ).fetchall()
            finally:
                conn_idx.close()
            recs = [
                CompanyProfileRuntimeRecordV3.model_validate_json((ns_dir / r["filename"]).read_bytes())
                for r in frows
                if (ns_dir / str(r["filename"] or "")).is_file()
            ]
            pred_h = item.get("predecessor_content_hash")
            pred_recs = [r for r in recs if pred_h and r.report.document_version == pred_h]
            pool = pred_recs or recs
            if not pool:
                escalated_f1 += 1
                results.append({"instrument_id": code, "fiscal_year": row_fy, "status": "missing_prior_record"})
                continue
            def _is_base_root(rec: Any) -> bool:
                pid = _record_processing_identity(rec)
                return (
                    not pid.get("workpaper_enrichment")
                    and not pid.get("workpaper_review_recovery")
                    and not pid.get("independent_research_release")
                )

            def _is_reviewed(rec: Any) -> bool:
                qr = getattr(rec.workpaper, "quality_review", None)
                return bool(qr and qr.status in {"completed", "completed_with_open_findings"})

            base_pool = [r for r in pool if _is_base_root(r)] or list(pool)
            reviewed_bases = [r for r in base_pool if _is_reviewed(r)]
            root = reviewed_bases[-1] if reviewed_bases else base_pool[-1]
            cons = consolidate_prior_snapshot_for_revision(
                recs, root, record_identity_fn=_record_processing_identity
            )
            sel_pages = sorted({s.page for e in cons.paper.evidence for s in e.source_spans})
            gen = cons.paper.generation
            pre_ver = str(getattr(gen, "preprocessing_version", "") or "") if gen else ""
            trans_ver = str(getattr(cons.paper.reading_scope, "transcription_version", "") or "")
            preserve_notes = "structured-note" in pre_ver or "structured-notes" in trans_ver
            prior_pages = _extract_native_and_layout_pages(
                Path(prior_pdf_s), sel_pages=sel_pages, preserve_note_markers=preserve_notes
            )
            new_pages = _extract_native_and_layout_pages(
                Path(new_pdf_s),
                sel_pages=sel_pages,
                target_sections=cons.paper.reading_scope.sections,
                preserve_note_markers=preserve_notes,
                prior_page_count=len(prior_pages),
            )
            new_report = cons.paper.report.model_copy(
                update={
                    "document_version": str(item["content_hash"]),
                    "document_type": "annual_report_correction",
                    "published_at": str(item.get("published_at") or cons.paper.report.published_at),
                }
            )
            res = run_same_year_revision(
                cons,
                new_report=new_report,
                prior_pages=prior_pages,
                new_pages=new_pages,
                writer=writer,
                provider=provider,
                companion_notices_absorbed=item.get("companion_notices") or (),
                skipped_intermediate_versions=item.get("skipped_intermediate_versions") or (),
                asset_decision_id=item.get("asset_decision_id"),
                is_retroactive_prior_year=bool(item.get("is_retroactive_prior_year")),
            )
            if res.status == "completed" and res.actual_mode == "R0":
                executed_r0 += 1
            elif res.status == "completed" and res.actual_mode == "R1":
                executed_r1 += 1
            else:
                escalated_f1 += 1
                if provider is None:
                    escalated_for_llm += 1
            results.append(
                {
                    "instrument_id": code,
                    "fiscal_year": row_fy,
                    "status": res.status,
                    "actual_mode": res.actual_mode,
                    "work_id": res.work_id,
                    "evolution_id": res.evolution_id,
                    "reason": res.reason,
                }
            )

    return {
        "schema_version": "company_profile_revisions_batch.v1",
        "fiscal_year": fiscal_year,
        "dry_run": dry_run,
        "include_correction_notices": include_correction_notices,
        "include_prior_year_revisions": include_prior_year_revisions,
        "pending_full_revision_count": len(summary["pending_full_revisions"]),
        "pending_standalone_notice_count": len(summary["pending_standalone_notices"]),
        "skipped_current": summary["skipped_current"],
        "executed_r0_count": executed_r0,
        "executed_r1_count": executed_r1,
        "escalated_f1_count": escalated_f1,
        "escalated_for_llm_count": escalated_for_llm,
        "results": results,
        "pending_full_revisions": summary["pending_full_revisions"],
        "pending_standalone_notices": summary["pending_standalone_notices"],
    }
