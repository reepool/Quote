"""Read projections, commodity exposure views, accepted-fact helpers, and export writers."""

from __future__ import annotations

import csv
import fcntl
import json
import os
import threading
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from html import escape
from pathlib import Path
from pydantic import TypeAdapter
from research.company_profile.execution import default_processing_identity
from research.company_profile.models import PRODUCTION_AUTHORIZATION, ReportIdentity, SemanticRecord
from research.company_profile.record_models import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    CompanyProfileRuntimeRecord,
    json_compatible,
)
from typing import Any

from .read_index import _SAFE_NAME


COMMODITY_EXPOSURE_READ_OWNER = "company_profile_read_service.v1"

COMMODITY_EXPOSURE_SCHEMA_VERSION = "company_profile_commodity_exposure.v1"

PROFILE_SCHEMA_VERSION = "company_profile_common_core_profile.v1"

EXPORT_SCHEMA_VERSION = "company_profile_common_core_export.v1"

COMMODITY_CONSUMER_AUTHORIZATION = {
    "dcf": False,
    "trading": False,
    "price_sensitivity": False,
}

_RECORD_ADAPTER = TypeAdapter(SemanticRecord)

def _record_processing_identity(record: CompanyProfileRuntimeRecord) -> dict[str, Any]:
    identity = record.execution.input_identity
    if identity is None:
        return {}
    raw = identity.processing_identity
    return dict(raw) if raw else {}

def _record_sort_key(
    record: CompanyProfileRuntimeRecord,
    versions: Mapping[tuple[str, str], str],
) -> tuple[Any, ...]:
    from .logical_view import record_effective_knowledge_date, record_has_addendum_sources

    current = default_processing_identity()
    return (
        str(record.report.report_period),
        versions.get((record.report.instrument_id, record.report.report_period))
        == record.report.document_version,
        record_effective_knowledge_date(record) or "",
        1 if record_has_addendum_sources(record) else 0,
        str(record.report.published_at),
        str(record.report.document_version),
        1 if _record_processing_identity(record) == current else 0,
        str(record.work_id),
    )

def _dimension_view(item: Any) -> dict[str, Any]:
    return {
        "dimension_id": item.dimension_id,
        "answered": bool(item.answered),
        "excerpt": item.excerpt,
        "supporting_record_ids": list(item.supporting_record_ids),
        "evidence_ids": list(item.evidence_ids),
        "anchor": item.anchor,
        "missing_reason": item.missing_reason,
    }

def commodity_consumer_authorized(consumer: str) -> bool:
    """DCF, trading, and price-sensitivity stay unauthorized on this read path."""

    if consumer not in COMMODITY_CONSUMER_AUTHORIZATION:
        raise ValueError(f"unsupported commodity consumer: {consumer}")
    return COMMODITY_CONSUMER_AUTHORIZATION[consumer]

def _commodity_exposure_view(
    *,
    report: ReportIdentity,
    checkpoint: Mapping[str, Any],
    knowledge_time: str,
) -> dict[str, Any]:
    return {
        "assessment": {
            "schema_version": COMMODITY_EXPOSURE_SCHEMA_VERSION,
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "report": json_compatible(report),
            "assessment_status": "not_assessed",
            "checked_evidence_ids": [],
            "exposures": [],
        },
        "reported_period": report.report_period,
        "knowledge_time": knowledge_time,
        "consumer_authorization": dict(COMMODITY_CONSUMER_AUTHORIZATION),
    }

def _iter_accepted_raw(checkpoint: Mapping[str, Any]) -> list[Any]:
    items: list[Any] = list(checkpoint.get("accepted_records") or ())
    semantics = checkpoint.get("report_interpretation")
    if isinstance(semantics, Mapping):
        # v2 includes only verified records in this projection. Legacy candidate
        # scopes cannot leak into a new-policy reading.
        return list(semantics.get("records") or ())
    for scope in checkpoint.get("completed_scopes") or ():
        if not isinstance(scope, Mapping):
            continue
        result = scope.get("task_result") or {}
        if not isinstance(result, Mapping):
            continue
        accepted_ids = {
            str(item.get("target_id") or "")
            for item in result.get("dispositions") or ()
            if isinstance(item, Mapping)
            and item.get("status") == "accepted_for_review"
        }
        for raw in result.get("records") or ():
            if not isinstance(raw, Mapping):
                continue
            record_id = str(raw.get("record_id") or "")
            if record_id not in accepted_ids:
                continue
            items.append(raw)
    return items

def _accepted_facts(checkpoint: Mapping[str, Any]) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in _iter_accepted_raw(checkpoint):
        _append_fact(facts, seen, raw)
    return facts

def _append_fact(
    facts: list[dict[str, Any]],
    seen: set[str],
    raw: Any,
) -> None:
    try:
        record = (
            raw
            if isinstance(raw, SemanticRecord)
            else _RECORD_ADAPTER.validate_python(raw)
        )
        payload = json_compatible(record)
    except (TypeError, ValueError):
        if not isinstance(raw, Mapping):
            return
        payload = dict(raw)
    record_id = str(payload.get("record_id") or "")
    if not record_id or record_id in seen:
        return
    evidence = []
    for item in payload.get("evidence") or ():
        if not isinstance(item, Mapping):
            continue
        anchor = item.get("anchor") or {}
        evidence.append(
            {
                "page": item.get("page"),
                "bounded_quote": (
                    anchor.get("bounded_quote")
                    if isinstance(anchor, Mapping)
                    else None
                ),
            }
        )
    seen.add(record_id)
    native = payload.get("source_native")
    native_map = native if isinstance(native, Mapping) else {}
    facts.append(
        {
            "record_id": record_id,
            "field_id": payload.get("field_id"),
            "object_type": payload.get("object_type"),
            "source_text": payload.get("source_text"),
            "source_actor": payload.get("source_actor"),
            "source_native_name": native_map.get("name"),
            "source_native_header": native_map.get("header"),
            "source_native_value": native_map.get("value"),
            "source_native_unit": native_map.get("unit"),
            "knowledge_time": payload.get("knowledge_time"),
            "reported_period": payload.get("reported_period"),
            **(
                {"uncertainty": payload["uncertainty"]}
                if payload.get("uncertainty")
                else {}
            ),
            "evidence": evidence,
        }
    )

def _gaps(
    record: CompanyProfileRuntimeRecord,
    checkpoint: Mapping[str, Any],
) -> list[dict[str, Any]]:
    evidence = checkpoint.get("evidence") or {}
    raw_gaps = evidence.get("gaps") if isinstance(evidence, Mapping) else None
    if raw_gaps:
        gaps = []
        for item in raw_gaps:
            if not isinstance(item, Mapping):
                continue
            gaps.append(
                {
                    "code": item.get("code"),
                    "chapter_task": item.get("chapter_task"),
                    "page": item.get("page"),
                    "message": item.get("message"),
                }
            )
        if gaps:
            return gaps
    return [{"code": code} for code in record.evidence_gap_codes]

def _profile_filename(profile: Mapping[str, Any]) -> str:
    instrument = _SAFE_NAME.sub("_", str(profile.get("instrument_id") or "unknown"))
    period = _SAFE_NAME.sub("_", str((profile.get("freshness") or {}).get("report_period") or "unknown"))
    return f"{instrument}_{period}.json"

def _write_profile_csv(path: Path, profiles: Sequence[Mapping[str, Any]]) -> None:
    workpaper_fields = (
        "origin", "business_description", "fact_count", "metric_count",
        "review_status", "open_finding_count", "extraction_model", "review_model",
        "delivery_reviewed_count", "delivery_pending_count", "delivery_limited_count",
        "delivery_source_only_count", "delivery_withheld_count", "delivery_duplicate_count",
        "delivery_pending_review_count",
    )
    fieldnames = [
        "instrument_id",
        "report_period",
        "published_at",
        "core_complete",
        "principal_business",
        "products_services",
        "revenue_model",
        "accepted_fact_count",
        "gap_count",
        "workpaper_status",
        *(f"workpaper_{name}" for name in workpaper_fields),
    ]
    has_metric_gaps = any((p.get("workpaper_summary") or {}).get("metric_gaps") for p in profiles)
    if has_metric_gaps:
        fieldnames.append("workpaper_metric_gaps")
    has_subject_gaps = any((p.get("workpaper_summary") or {}).get("subject_scope_gaps") for p in profiles)
    if has_subject_gaps:
        fieldnames.append("workpaper_subject_scope_gaps")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for profile in profiles:
            answered = {
                item["dimension_id"]: item["answered"]
                for item in profile.get("dimensions") or ()
            }
            freshness = profile.get("freshness") or {}
            workpaper = profile.get("workpaper_summary") or {}
            workpaper_values = {f"workpaper_{name}": workpaper.get(name) for name in workpaper_fields}
            if has_metric_gaps:
                workpaper_values["workpaper_metric_gaps"] = json.dumps(workpaper.get("metric_gaps", []), ensure_ascii=False)
            if has_subject_gaps:
                workpaper_values["workpaper_subject_scope_gaps"] = json.dumps(workpaper.get("subject_scope_gaps", []), ensure_ascii=False)
            description = workpaper_values["workpaper_business_description"]
            if isinstance(description, str) and description.lstrip().startswith(("=", "+", "-", "@")):
                # External/model text must remain text when opened in a spreadsheet.
                workpaper_values["workpaper_business_description"] = "'" + description
            writer.writerow(
                {
                    "instrument_id": profile.get("instrument_id"),
                    "report_period": freshness.get("report_period"),
                    "published_at": freshness.get("published_at"),
                    "core_complete": profile.get("core_complete"),
                    "principal_business": answered.get("principal_business"),
                    "products_services": answered.get("products_services"),
                    "revenue_model": answered.get("revenue_model"),
                    "accepted_fact_count": len(profile.get("accepted_facts") or ()),
                    "gap_count": len(profile.get("gaps") or ()),
                    "workpaper_status": profile.get("workpaper_status"),
                    **workpaper_values,
                }
            )

def _resolve_export_directory(path: Path) -> Path:
    return path.expanduser().resolve()

def _reject_protected_export(target: Path, roots: Sequence[Path]) -> None:
    for root in roots:
        resolved_root = root.expanduser().resolve()
        if target == resolved_root or _is_relative_to(target, resolved_root):
            raise ValueError(
                f"export directory overlaps protected research inputs: {resolved_root}"
            )

def _is_relative_to(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True

_EXPORT_THREAD_GUARD = threading.Lock()

_EXPORT_THREAD_LOCKS: dict[str, threading.Lock] = {}

def _export_thread_lock(target: Path) -> threading.Lock:
    key = str(target)
    with _EXPORT_THREAD_GUARD:
        lock = _EXPORT_THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _EXPORT_THREAD_LOCKS[key] = lock
        return lock

@contextmanager
def _exclusive_export(target: Path) -> Iterator[None]:
    """Hold the target directory exclusively before any export byte is written."""

    thread_lock = _export_thread_lock(target)
    if not thread_lock.acquire(blocking=False):
        raise ValueError(f"export directory is already in use: {target}")
    descriptor: int | None = None
    try:
        target.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(target, os.O_RDONLY)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise ValueError(
                f"export directory is already in use: {target}"
            ) from exc
        _reject_existing_export(target)
        yield
    finally:
        if descriptor is not None:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)
        thread_lock.release()

def _reject_existing_export(target: Path) -> None:
    if target.is_symlink() or (target.exists() and not target.is_dir()):
        raise ValueError(f"export directory already contains output: {target}")
    if target.is_dir() and any(target.iterdir()):
        raise ValueError(f"export directory already contains output: {target}")

def _write_profile_export(
    target: Path,
    profiles: Sequence[Mapping[str, Any]],
    *,
    annual_profiles: Sequence[Mapping[str, Any]] = (),
) -> list[str]:
    written: list[str] = []
    if not profiles:
        return written
    research_profiles: list[dict[str, Any]] = []
    for profile in profiles:
        paper, delivery = profile.get("workpaper"), profile.get("workpaper_delivery")
        if paper and delivery:
            from .workpaper import workpaper_element_payloads

            review = paper.get("quality_review") or {}
            use_review = paper.get("use_review") or {}
            cited = {eid for entry in delivery["facts"] for eid in entry["evidence_ids"]}
            research_profiles.append({
                "instrument_id": profile["instrument_id"], "report": profile["report"],
                "origin": paper["origin"], "reading_scope": paper["reading_scope"],
                "limitations": paper.get("limitations", []),
                "source_element_statuses": {name: {"status": element["status"],
                    "limitations": element.get("limitations", [])}
                    for name, element in workpaper_element_payloads(paper).items()},
                "generation": paper.get("generation"),
                "review": {"status": review.get("status"), "error": review.get("error"),
                    "calls": review.get("calls", []),
                    "independent_reference": {key: use_review[key] for key in
                        ("reviewer", "reference", "reference_sha256") if key in use_review}},
                "delivery": delivery,
                "evidence": [e for e in paper["evidence"] if e["evidence_id"] in cited],
            })
        path = target / _profile_filename(profile)
        path.write_text(
            json.dumps(profile, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        written.append(str(path))
        if profile.get("workpaper_markdown"):
            markdown_path = path.with_suffix(".md")
            markdown_path.write_text(str(profile["workpaper_markdown"]), encoding="utf-8")
            written.append(str(markdown_path))
    if research_profiles:
        research_path = target / "research_profiles.json"
        research_path.write_text(json.dumps({
            "schema_version": "company_profile_workpaper_research_export.v1",
            "research_only": True, "formal_acceptance": "not_assessed",
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "profiles": research_profiles,
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        written.append(str(research_path))
    if annual_profiles:
        from .annual_render import render_annual_profiles

        annual_path = target / "annual_profiles.json"
        annual_path.write_text(json.dumps({
            "schema_version": "company_profile_annual_research_export.v1",
            "research_only": True, "formal_acceptance": "not_assessed",
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "profiles": list(annual_profiles),
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        written.append(str(annual_path))
        annual_markdown = target / "annual_profiles.md"
        annual_markdown.write_text(render_annual_profiles(annual_profiles), encoding="utf-8")
        written.append(str(annual_markdown))
    csv_path = target / "profiles.csv"
    _write_profile_csv(csv_path, profiles)
    written.append(str(csv_path))
    if any(profile.get("workpaper_summary") for profile in profiles):
        overview_path = target / "profiles.md"
        _write_profile_overview(overview_path, profiles)
        written.append(str(overview_path))
    return written

def _write_profile_overview(path: Path, profiles: Sequence[Mapping[str, Any]]) -> None:
    """Index existing sourced text; draft counts never replace trusted-core counts."""
    def cell(value: Any) -> str:
        return escape(str(value if value is not None else "未知"), quote=False).replace("|", "\\|").replace("\n", "<br>")

    lines = [
        "# 公司画像底稿总览", "",
        "本页及单股画像文件为选定单轮底稿；多轮补读/复核后的当前完整研究投影请读 [annual_profiles.md](annual_profiles.md)（与 annual_profiles.json 同内容）。", "",
        "以下是底稿内容，不等于可信发布或完整性通过。事实/数字为当前可读底稿计数，非已接受核心事实数；未复核不表示零问题。生产未授权。", "",
        "| 公司／报告期 | 原业务描述 | 底稿事实／数字 | 来源及复核状态 | 实际抽取／初核模型 | 完整内容 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for profile in profiles:
        paper = profile.get("workpaper_summary")
        filename = _profile_filename(profile)
        period = (profile.get("freshness") or {}).get("report_period")
        if paper is None:
            values = (f"{profile.get('instrument_id')} / {period}", "旧路径；无底稿投影", "—", "无底稿", "未知", f"[JSON]({filename})")
        else:
            markdown = Path(filename).with_suffix(".md").name
            state = f"{paper['origin']} / {profile['workpaper_status']} / {paper['review_status'] or '未复核'}；未决={cell(paper['open_finding_count'])}"
            if paper.get("delivery_counts") is not None:
                state += "；研究分级=" + cell(paper["delivery_counts"])
                state += "；待核合计（含限用）=" + cell(paper.get("delivery_pending_review_count"))
            values = (f"{profile.get('instrument_id')} / {period}", paper["business_description"] or "本次无主营描述，查看缺项",
                      f"{paper['fact_count']} / {paper['metric_count']}", state,
                      f"{paper['extraction_model'] or '未知'} / {paper['review_model'] or '未知'}",
                      f"[画像]({markdown}) · [JSON]({filename})")
        lines.append("| " + " | ".join(cell(value) for value in values) + " |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

def _export_manifest(
    *,
    profiles: Sequence[Mapping[str, Any]],
    views: Sequence[Mapping[str, Any]],
    profile_state: str,
    files: Sequence[str],
) -> dict[str, Any]:
    return {
        "schema_version": EXPORT_SCHEMA_VERSION,
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "scale_quality_claim_allowed": False,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "profile_state": profile_state,
        "delivered": len(profiles),
        "restricted_delivered": len(views),
        "profiles": [
            {
                "instrument_id": profile.get("instrument_id"),
                "report_period": (profile.get("freshness") or {}).get("report_period"),
                "file": _profile_filename(profile),
            }
            for profile in profiles
        ],
        "restricted_views": [],
        "files": list(files),
        "legacy_export_used": False,
    }
