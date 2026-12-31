"""Immutable decoupled ``company_profile_evolution.v1`` ledger & read-only diff loader.

Evolution records live in ``output_root/company_profile_evolution.v1/<evolution_id>.json``
and are persisted exclusively through ``CompanyProfileResearchWriter.persist_evolution``.
An evolution write failure never rolls back an already-published V3 profile snapshot.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_serializer

from .logical_view import EVOLUTION_STORAGE_NAMESPACE, fiscal_year_from_period, parse_shanghai_date
from .workpaper_schema import CompanyProfileWorkpaper, workpaper_fact_hash
from .workpaper_validation import workpaper_elements

EVOLUTION_SCHEMA_VERSION = EVOLUTION_STORAGE_NAMESPACE
RECONCILIATION_POLICY_VERSION = "same_year_revision_reconcile.v1"

EvolutionLifecycleState = Literal[
    "carried_unchanged",
    "updated_metrics_or_details",
    "modified_scope_or_role",
    "newly_introduced",
    "explicitly_retired",
    "regime_superseded",
    "unexplained_disappearance",
]

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class _EvoModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ProfileEvolutionSummary(_EvoModel):
    carried_unchanged_count: int = Field(default=0, ge=0)
    updated_metrics_count: int = Field(default=0, ge=0)
    modified_scope_count: int = Field(default=0, ge=0)
    newly_introduced_organic_count: int = Field(default=0, ge=0)
    newly_introduced_ma_count: int = Field(default=0, ge=0)
    prior_year_coverage_fill_count: int = Field(default=0, ge=0)
    newly_introduced_revision_count: int = Field(default=0, ge=0)
    explicitly_retired_count: int = Field(default=0, ge=0)
    regime_superseded_count: int = Field(default=0, ge=0)
    merged_or_renamed_count: int = Field(default=0, ge=0)
    unmentioned_disappearance_count: int = Field(default=0, ge=0)
    omission_detected_count: int = Field(default=0, ge=0)


class EvolutionItem(_EvoModel):
    element: str = Field(min_length=1)
    lifecycle_state: EvolutionLifecycleState
    subtype: str | None = None
    logical_entity_key: str | None = None
    from_fact_ids: tuple[str, ...] = ()
    to_fact_ids: tuple[str, ...] = ()
    change_summary: str = Field(min_length=1)
    effective_date: str | None = None
    comparable: bool = True
    non_comparable_reason: str | None = None
    evidence_refs: tuple[str, ...] = ()
    full_pdf_check_result: dict[str, Any] | None = None

    @model_serializer(mode="wrap")
    def _omit_empty_m3_fields(self, handler):
        payload = handler(self)
        if self.non_comparable_reason is None:
            payload.pop("non_comparable_reason", None)
        return payload


class ProfileEvolutionRecord(_EvoModel):
    schema_version: Literal["company_profile_evolution.v1"] = EVOLUTION_SCHEMA_VERSION
    evolution_id: str = Field(min_length=1, max_length=128)
    evolution_kind: Literal["same_year_revision", "cross_year"]
    instrument_id: str = Field(min_length=1)
    from_work_id: str = Field(min_length=1)
    from_fiscal_year: int = Field(ge=1990, le=2100)
    from_document_version: str = Field(min_length=1)
    from_workpaper_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    to_work_id: str = Field(min_length=1)
    to_fiscal_year: int = Field(ge=1990, le=2100)
    to_document_version: str = Field(min_length=1)
    to_workpaper_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    reconciliation_policy_version: str = RECONCILIATION_POLICY_VERSION
    model_attribution: dict[str, Any] = Field(default_factory=dict)
    revision_diff_scope: str | None = None
    update_mode: str | None = None
    effective_date: str | None = None
    companion_notices_absorbed: tuple[str, ...] = ()
    skipped_intermediate_versions: tuple[str, ...] = ()
    summary: ProfileEvolutionSummary
    items: tuple[EvolutionItem, ...] = ()
    cross_period_disappearance_alerts: tuple[dict[str, Any], ...] = ()
    omission_enrichment_targets: tuple[dict[str, Any], ...] = ()
    regime_transition_summary: dict[str, Any] | None = None

    @model_serializer(mode="wrap")
    def _omit_empty_cross_year_fields(self, handler):
        payload = handler(self)
        if not self.cross_period_disappearance_alerts:
            payload.pop("cross_period_disappearance_alerts", None)
        if not self.omission_enrichment_targets:
            payload.pop("omission_enrichment_targets", None)
        if self.regime_transition_summary is None:
            payload.pop("regime_transition_summary", None)
        return payload


def workpaper_canonical_sha256(paper: CompanyProfileWorkpaper) -> str:
    payload = json.dumps(
        paper.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_evolution_id(
    *,
    evolution_kind: str,
    from_work_id: str,
    from_workpaper_sha256: str,
    to_work_id: str,
    to_workpaper_sha256: str,
    reconciliation_policy_version: str = RECONCILIATION_POLICY_VERSION,
) -> str:
    canonical = json.dumps(
        {
            "evolution_kind": evolution_kind,
            "from_work_id": from_work_id,
            "from_workpaper_sha256": from_workpaper_sha256,
            "to_work_id": to_work_id,
            "to_workpaper_sha256": to_workpaper_sha256,
            "reconciliation_policy_version": reconciliation_policy_version,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"evo-{digest}"


def _fact_map_by_id(paper: CompanyProfileWorkpaper) -> dict[str, tuple[str, Any]]:
    result: dict[str, tuple[str, Any]] = {}
    for elem_name, elem in workpaper_elements(paper).items():
        for fact in elem.facts:
            result[fact.fact_id] = (elem_name, fact)
    return result


def build_same_year_revision_evolution(
    *,
    instrument_id: str,
    from_work_id: str,
    from_paper: CompanyProfileWorkpaper,
    to_work_id: str,
    to_paper: CompanyProfileWorkpaper,
    update_mode: str,
    revision_diff_scope: str | None = None,
    companion_notices_absorbed: Sequence[str] = (),
    skipped_intermediate_versions: Sequence[str] = (),
    model_attribution: Mapping[str, Any] | None = None,
    reconciliation_policy_version: str = RECONCILIATION_POLICY_VERSION,
    effective_date: str | None = None,
) -> ProfileEvolutionRecord:
    """Deterministically diff consolidated prior vs revised same-year workpapers (0 LLM)."""
    from_fy = fiscal_year_from_period(from_paper.report.report_period)
    to_fy = fiscal_year_from_period(to_paper.report.report_period)
    if from_fy is None or to_fy is None:
        raise ValueError("cannot compute evolution fiscal year from report_period")
    from_sha = workpaper_canonical_sha256(from_paper)
    to_sha = workpaper_canonical_sha256(to_paper)
    evo_id = compute_evolution_id(
        evolution_kind="same_year_revision",
        from_work_id=from_work_id,
        from_workpaper_sha256=from_sha,
        to_work_id=to_work_id,
        to_workpaper_sha256=to_sha,
        reconciliation_policy_version=reconciliation_policy_version,
    )
    eff_date = effective_date or parse_shanghai_date(to_paper.report.published_at)

    prior_facts = _fact_map_by_id(from_paper)
    cur_facts = _fact_map_by_id(to_paper)
    counts: Counter[str] = Counter()
    items: list[EvolutionItem] = []

    for fid in sorted(set(prior_facts) | set(cur_facts)):
        in_prior = fid in prior_facts
        in_cur = fid in cur_facts
        if in_prior and in_cur:
            p_elem, p_fact = prior_facts[fid]
            c_elem, c_fact = cur_facts[fid]
            if workpaper_fact_hash(p_fact) == workpaper_fact_hash(c_fact) and p_elem == c_elem:
                counts["carried_unchanged_count"] += 1
                items.append(
                    EvolutionItem(
                        element=c_elem,
                        lifecycle_state="carried_unchanged",
                        subtype="reanchored_or_unchanged",
                        logical_entity_key=fid,
                        from_fact_ids=(fid,),
                        to_fact_ids=(fid,),
                        change_summary="事实内容与指标未变（已锚定修订版坐标）。",
                        effective_date=eff_date,
                        comparable=True,
                        evidence_refs=tuple(c_fact.evidence_ids),
                    )
                )
            elif (
                p_elem == c_elem
                and p_fact.text == c_fact.text
                and p_fact.subject_scope == c_fact.subject_scope
                and p_fact.metrics != c_fact.metrics
            ):
                counts["updated_metrics_count"] += 1
                items.append(
                    EvolutionItem(
                        element=c_elem,
                        lifecycle_state="updated_metrics_or_details",
                        subtype="revision_metric_update",
                        logical_entity_key=fid,
                        from_fact_ids=(fid,),
                        to_fact_ids=(fid,),
                        change_summary="同一事实表述不变，定量指标已按修订版更新。",
                        effective_date=eff_date,
                        comparable=True,
                        evidence_refs=tuple(c_fact.evidence_ids),
                    )
                )
            else:
                counts["modified_scope_count"] += 1
                items.append(
                    EvolutionItem(
                        element=c_elem,
                        lifecycle_state="modified_scope_or_role",
                        subtype="revision_text_or_scope_update",
                        logical_entity_key=fid,
                        from_fact_ids=(fid,),
                        to_fact_ids=(fid,),
                        change_summary="事实文本、范围或所属要素已按修订版调整。",
                        effective_date=eff_date,
                        comparable=True,
                        evidence_refs=tuple(c_fact.evidence_ids),
                    )
                )
        elif in_cur:
            c_elem, c_fact = cur_facts[fid]
            counts["newly_introduced_revision_count"] += 1
            items.append(
                EvolutionItem(
                    element=c_elem,
                    lifecycle_state="newly_introduced",
                    subtype="revision_addition",
                    logical_entity_key=fid,
                    from_fact_ids=(),
                    to_fact_ids=(fid,),
                    change_summary="修订版或更正公告新增事实。",
                    effective_date=eff_date,
                    comparable=True,
                    evidence_refs=tuple(c_fact.evidence_ids),
                )
            )
        else:
            p_elem, p_fact = prior_facts[fid]
            counts["explicitly_retired_count"] += 1
            items.append(
                EvolutionItem(
                    element=p_elem,
                    lifecycle_state="explicitly_retired",
                    subtype="revision_withdrawal",
                    logical_entity_key=fid,
                    from_fact_ids=(fid,),
                    to_fact_ids=(),
                    change_summary="原事实已按修订版或更正公告撤回。",
                    effective_date=eff_date,
                    comparable=True,
                    evidence_refs=(),
                )
            )

    summary = ProfileEvolutionSummary(
        carried_unchanged_count=int(counts["carried_unchanged_count"]),
        updated_metrics_count=int(counts["updated_metrics_count"]),
        modified_scope_count=int(counts["modified_scope_count"]),
        newly_introduced_revision_count=int(counts["newly_introduced_revision_count"]),
        explicitly_retired_count=int(counts["explicitly_retired_count"]),
    )
    return ProfileEvolutionRecord(
        evolution_id=evo_id,
        evolution_kind="same_year_revision",
        instrument_id=instrument_id.strip().upper(),
        from_work_id=from_work_id,
        from_fiscal_year=from_fy,
        from_document_version=from_paper.report.document_version,
        from_workpaper_sha256=from_sha,
        to_work_id=to_work_id,
        to_fiscal_year=to_fy,
        to_document_version=to_paper.report.document_version,
        to_workpaper_sha256=to_sha,
        reconciliation_policy_version=reconciliation_policy_version,
        model_attribution=dict(model_attribution or {"llm_calls": 0, "mode": update_mode}),
        revision_diff_scope=revision_diff_scope,
        update_mode=update_mode,
        effective_date=eff_date,
        companion_notices_absorbed=tuple(dict.fromkeys(str(n) for n in companion_notices_absorbed if n)),
        skipped_intermediate_versions=tuple(dict.fromkeys(str(v) for v in skipped_intermediate_versions if v)),
        summary=summary,
        items=tuple(items),
    )


def _validate_diff_query_params(
    *,
    from_fiscal_year: int | None,
    to_fiscal_year: int | None,
    from_work_id: str | None,
    to_work_id: str | None,
) -> tuple[str, tuple[Any, ...] | None]:
    has_from_fy = from_fiscal_year is not None
    has_to_fy = to_fiscal_year is not None
    has_from_wid = bool(from_work_id and from_work_id.strip())
    has_to_wid = bool(to_work_id and to_work_id.strip())
    if (has_from_fy or has_to_fy) and (has_from_wid or has_to_wid):
        raise ValueError("cannot mix fiscal_year pair and work_id pair in diff query")
    if has_from_fy != has_to_fy:
        raise ValueError("from_fiscal_year and to_fiscal_year must both be provided")
    if has_from_wid != has_to_wid:
        raise ValueError("from_work_id and to_work_id must both be provided")
    if has_from_fy:
        if from_fiscal_year > to_fiscal_year:  # type: ignore[operator]
            raise ValueError("from_fiscal_year must not exceed to_fiscal_year")
        return "fiscal_year", (int(from_fiscal_year), int(to_fiscal_year))  # type: ignore[arg-type]
    if has_from_wid:
        fw = str(from_work_id).strip()
        tw = str(to_work_id).strip()
        if not _SAFE_ID_RE.fullmatch(fw) or not _SAFE_ID_RE.fullmatch(tw):
            raise ValueError("invalid work_id format in diff query")
        return "work_id", (fw, tw)
    return "latest", None


def load_profile_evolution_diff(
    output_root: Path,
    instrument_id: str,
    *,
    from_fiscal_year: int | None = None,
    to_fiscal_year: int | None = None,
    from_work_id: str | None = None,
    to_work_id: str | None = None,
    read_index: Any | None = None,
) -> dict[str, Any]:
    """Load one immutable ``company_profile_evolution.v1`` record (0 LLM, read-only)."""
    mode, pair = _validate_diff_query_params(
        from_fiscal_year=from_fiscal_year,
        to_fiscal_year=to_fiscal_year,
        from_work_id=from_work_id,
        to_work_id=to_work_id,
    )
    inst = str(instrument_id).strip().upper()
    evo_dir = Path(output_root) / EVOLUTION_STORAGE_NAMESPACE
    headers: list[dict[str, Any]] = []
    used_index = False
    if read_index is not None:
        synced, _ = read_index.sync_with_details()
        if synced:
            used_index = True
            headers = list(read_index.evolution_headers_for_instrument(inst))
    if not used_index and evo_dir.is_dir():
        for path in sorted(evo_dir.glob("*.json")):
            if not path.is_file():
                continue
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(raw, Mapping) or raw.get("schema_version") != EVOLUTION_SCHEMA_VERSION:
                continue
            if str(raw.get("instrument_id") or "").strip().upper() != inst:
                continue
            headers.append(
                {
                    "filename": path.name,
                    "evolution_id": raw.get("evolution_id"),
                    "instrument_id": inst,
                    "from_fiscal_year": raw.get("from_fiscal_year"),
                    "to_fiscal_year": raw.get("to_fiscal_year"),
                    "from_work_id": raw.get("from_work_id"),
                    "to_work_id": raw.get("to_work_id"),
                    "effective_date": raw.get("effective_date"),
                }
            )

    if mode == "fiscal_year" and pair is not None:
        matched = [
            h for h in headers
            if h.get("from_fiscal_year") == pair[0] and h.get("to_fiscal_year") == pair[1]
        ]
    elif mode == "work_id" and pair is not None:
        matched = [
            h for h in headers
            if h.get("from_work_id") == pair[0] and h.get("to_work_id") == pair[1]
        ]
    else:
        matched = list(headers)

    if not matched:
        raise FileNotFoundError(f"no evolution diff record found for {inst}")

    def _effective_date_for_header(h: Mapping[str, Any]) -> str:
        val = str(h.get("effective_date") or "").strip()
        if val:
            return val
        if len(matched) <= 1:
            return ""
        cand = evo_dir / str(h.get("filename") or "")
        if not cand.is_file():
            return ""
        try:
            raw = json.loads(cand.read_text(encoding="utf-8"))
            return str(raw.get("effective_date") or "").strip()
        except (OSError, ValueError):
            return ""

    chosen = sorted(
        matched,
        key=lambda h: (
            int(h.get("to_fiscal_year") or 0),
            int(h.get("from_fiscal_year") or 0),
            _effective_date_for_header(h),
            str(h.get("to_work_id") or ""),
            str(h.get("filename") or ""),
        ),
    )[-1]
    target_path = evo_dir / str(chosen["filename"])
    if not target_path.is_file():
        raise FileNotFoundError(f"evolution diff file missing for {inst}: {target_path.name}")
    payload = json.loads(target_path.read_text(encoding="utf-8"))
    validated = ProfileEvolutionRecord.model_validate(payload)
    result = validated.model_dump(mode="json")
    result["research_only"] = True
    # Dynamic S4d staleness check on cross_year records (reviewed records only, works indexed & direct).
    if validated.evolution_kind == "cross_year":
        latest_prior_ver: str | None = None
        if read_index is not None and used_index:
            try:
                _total, p_headers = read_index.list_profile_headers(
                    instrument_id=inst,
                    fiscal_year=validated.from_fiscal_year,
                    latest_only=False,
                    include_metadata=True,
                )
                reviewed_p = [
                    h
                    for h in p_headers
                    if h.get("review_status") in {"completed", "completed_with_open_findings"}
                    and str(h.get("document_version") or "").strip()
                ]
                if reviewed_p:
                    best_p = sorted(
                        reviewed_p,
                        key=lambda h: (
                            str(h.get("effective_knowledge_date") or ""),
                            str(h.get("work_id") or ""),
                        ),
                    )[-1]
                    latest_prior_ver = str(best_p["document_version"]).strip()
            except (AttributeError, KeyError, ValueError):
                latest_prior_ver = None
        else:
            from .logical_view import compute_effective_knowledge_date
            from .record_models import COMMON_CORE_STORAGE_NAMESPACE

            ns_dir = Path(output_root) / COMMON_CORE_STORAGE_NAMESPACE
            if ns_dir.is_dir():
                cands: list[tuple[str, str, str]] = []
                for p in ns_dir.glob("*.json"):
                    try:
                        rec = json.loads(p.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    rep = rec.get("report") if isinstance(rec, Mapping) else None
                    if not isinstance(rep, Mapping):
                        continue
                    if str(rep.get("instrument_id") or "").strip().upper() != inst:
                        continue
                    if fiscal_year_from_period(str(rep.get("report_period") or "")) != validated.from_fiscal_year:
                        continue
                    qr = (rec.get("workpaper") or {}).get("quality_review") or {}
                    if qr.get("status") not in {"completed", "completed_with_open_findings"}:
                        continue
                    doc_ver = str(rep.get("document_version") or "").strip()
                    proc_add = (
                        ((rec.get("execution") or {}).get("input_identity") or {})
                        .get("processing_identity") or {}
                    ).get("addendum_sources") or ()
                    wp_add = (rec.get("workpaper") or {}).get("addendum_sources") or ()
                    eff = compute_effective_knowledge_date(rep.get("published_at"), (*wp_add, *proc_add)) or ""
                    if doc_ver:
                        cands.append((eff, str(rec.get("work_id") or ""), doc_ver))
                if cands:
                    latest_prior_ver = sorted(cands)[-1][2]
        if latest_prior_ver and latest_prior_ver != validated.from_document_version:
            result["prior_baseline_revised_after_reconciliation"] = True
            result["latest_prior_fiscal_year_document_version"] = latest_prior_ver
    return result
