"""Multi-fiscal-year logical profile resolution, PIT dates, and history timelines.

Pure read-side helpers (0 LLM, zero DB writes) shared by
``CompanyProfileReadService`` and ``read_index``. Enforces strict
Asia/Shanghai ``effective_knowledge_date`` semantics and never falls back to
filesystem ``mtime`` or local processing timestamps.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

EVOLUTION_STORAGE_NAMESPACE = "company_profile_evolution.v1"
VALID_CHANGE_TIERS = frozenset(
    {
        "initial",
        "tier_1_routine",
        "tier_2_structural",
        "tier_3_regime_reset",
        "tier_4_revision",
        "lifecycle_only",
    }
)

_SHANGHAI_TZ = timezone(timedelta(hours=8))
_DATE_ONLY_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_FISCAL_YEAR_PREFIX_RE = re.compile(r"^\s*(\d{4})\b")
_REVIEWED_STATUSES = frozenset({"completed", "completed_with_open_findings"})


def validate_as_of_date(as_of: date | str | None) -> str | None:
    """Validate an optional strict PIT ``as_of`` cutoff as ``YYYY-MM-DD``.

    Raises ``ValueError`` for malformed strings so HTTP routes return 422.
    """
    if as_of is None:
        return None
    if isinstance(as_of, datetime):
        return as_of.astimezone(_SHANGHAI_TZ).date().isoformat() if as_of.tzinfo else as_of.date().isoformat()
    if isinstance(as_of, date):
        return as_of.isoformat()
    cleaned = str(as_of).strip()
    if not cleaned:
        return None
    match = _DATE_ONLY_RE.fullmatch(cleaned)
    if match is None:
        raise ValueError(f"invalid as_of date format (expected YYYY-MM-DD): {as_of!r}")
    parsed = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    return parsed.isoformat()


def parse_shanghai_date(raw: Any) -> str | None:
    """Normalize an ISO timestamp or date string to an Asia/Shanghai ``YYYY-MM-DD``.

    Timezone-aware timestamps are converted to UTC+8 before extracting the
    calendar date so e.g. ``2026-12-27T16:00:00+00:00`` becomes ``2026-12-28``.
    Returns ``None`` when missing or unparseable (never falls back to ``mtime``).
    """
    if raw is None:
        return None
    if isinstance(raw, datetime):
        dt = raw.astimezone(_SHANGHAI_TZ) if raw.tzinfo is not None else raw
        return dt.date().isoformat()
    if isinstance(raw, date):
        return raw.isoformat()
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    date_match = _DATE_ONLY_RE.fullmatch(text)
    if date_match is not None:
        try:
            return date(
                int(date_match.group(1)),
                int(date_match.group(2)),
                int(date_match.group(3)),
            ).isoformat()
        except ValueError:
            return None
    normalized = f"{text[:-1]}+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        head = text[:10]
        if _DATE_ONLY_RE.fullmatch(head):
            try:
                return date.fromisoformat(head).isoformat()
            except ValueError:
                return None
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(_SHANGHAI_TZ).date().isoformat()
    return dt.date().isoformat()


def fiscal_year_from_period(report_period: str | None) -> int | None:
    if not isinstance(report_period, str):
        return None
    match = _FISCAL_YEAR_PREFIX_RE.match(report_period)
    return int(match.group(1)) if match else None


def compute_effective_knowledge_date(
    published_at: str | None,
    addendum_sources: Sequence[Mapping[str, Any]] | None = None,
) -> str | None:
    """Return the latest Asia/Shanghai disclosure date across report and addenda.

    If ``published_at`` is missing/unparseable and no addendum provides a valid
    date, returns ``None`` so strict PIT queries exclude undated records.
    """
    candidates: list[str] = []
    primary_date = parse_shanghai_date(published_at)
    if primary_date is not None:
        candidates.append(primary_date)
    if addendum_sources:
        for item in addendum_sources:
            if not isinstance(item, Mapping):
                continue
            add_date = parse_shanghai_date(item.get("published_at"))
            if add_date is not None:
                candidates.append(add_date)
    return max(candidates) if candidates else None


def extract_record_phase2_metadata(data: Mapping[str, Any]) -> dict[str, Any]:
    """Extract additive v2 read-index columns safely from a raw V3/legacy JSON dict."""
    report = data.get("report") if isinstance(data.get("report"), Mapping) else {}
    raw_published = report.get("published_at")
    published_at = (
        raw_published.strip()
        if isinstance(raw_published, str) and raw_published.strip()
        else None
    )

    execution = data.get("execution") if isinstance(data.get("execution"), Mapping) else {}
    input_id = (
        execution.get("input_identity")
        if isinstance(execution.get("input_identity"), Mapping)
        else {}
    )
    proc_id = (
        input_id.get("processing_identity")
        if isinstance(input_id.get("processing_identity"), Mapping)
        else {}
    )

    addendum_sources = data.get("addendum_sources")
    if not isinstance(addendum_sources, Sequence) or isinstance(addendum_sources, (str, bytes)):
        addendum_sources = report.get("addendum_sources")
    if not isinstance(addendum_sources, Sequence) or isinstance(addendum_sources, (str, bytes)):
        addendum_sources = proc_id.get("addendum_sources")
    if not isinstance(addendum_sources, Sequence) or isinstance(addendum_sources, (str, bytes)):
        addendum_sources = ()
    effective_date = compute_effective_knowledge_date(published_at, addendum_sources)

    update_meta = data.get("update_metadata") if isinstance(data.get("update_metadata"), Mapping) else {}
    if not update_meta and isinstance(proc_id.get("update_metadata"), Mapping):
        update_meta = proc_id["update_metadata"]
    lineage = data.get("lineage") if isinstance(data.get("lineage"), Mapping) else {}
    if not lineage and isinstance(proc_id.get("lineage"), Mapping):
        lineage = proc_id["lineage"]

    regime = data.get("regime") if isinstance(data.get("regime"), Mapping) else {}
    if not regime and isinstance(proc_id.get("regime"), Mapping):
        regime = proc_id["regime"]
    audit_opinion = (
        data.get("audit_opinion") if isinstance(data.get("audit_opinion"), Mapping) else {}
    )
    workpaper = data.get("workpaper") if isinstance(data.get("workpaper"), Mapping) else {}
    if not audit_opinion and isinstance(workpaper.get("audit_opinion"), Mapping):
        audit_opinion = workpaper["audit_opinion"]
    if not audit_opinion and isinstance(proc_id.get("audit_opinion"), Mapping):
        audit_opinion = proc_id["audit_opinion"]

    def _clean_str(val: Any) -> str | None:
        return val.strip() if isinstance(val, str) and val.strip() else None

    update_mode = (
        _clean_str(update_meta.get("update_mode"))
        or _clean_str(update_meta.get("mode"))
        or _clean_str(proc_id.get("update_mode"))
    )
    change_tier = (
        _clean_str(update_meta.get("change_tier"))
        or _clean_str(proc_id.get("change_tier"))
    )
    regime_id = (
        _clean_str(regime.get("regime_id"))
        or _clean_str(data.get("regime_id"))
        or _clean_str(proc_id.get("regime_id"))
    )
    raw_transition = regime.get("is_transition_year")
    if raw_transition is None:
        raw_transition = data.get("is_transition_year")
    if raw_transition is None:
        raw_transition = proc_id.get("is_transition_year")
    is_transition_year = 1 if bool(raw_transition) else 0
    audit_opinion_type = (
        _clean_str(audit_opinion.get("opinion_type"))
        or _clean_str(data.get("audit_opinion_type"))
        or _clean_str(proc_id.get("audit_opinion_type"))
    )

    same_period_pred = (
        _clean_str(data.get("same_period_predecessor_work_id"))
        or _clean_str(lineage.get("same_period_predecessor_work_id"))
        or _clean_str(update_meta.get("same_period_predecessor_work_id"))
    )
    if same_period_pred is None and isinstance(lineage.get("same_period_predecessor"), Mapping):
        same_period_pred = _clean_str(lineage["same_period_predecessor"].get("work_id"))

    prior_fy_pred = (
        _clean_str(data.get("prior_fiscal_year_work_id"))
        or _clean_str(lineage.get("prior_fiscal_year_work_id"))
        or _clean_str(update_meta.get("prior_fiscal_year_work_id"))
    )
    if prior_fy_pred is None and isinstance(lineage.get("prior_fiscal_year_ref"), Mapping):
        prior_fy_pred = _clean_str(lineage["prior_fiscal_year_ref"].get("work_id"))

    return {
        "published_at": published_at,
        "effective_knowledge_date": effective_date,
        "update_mode": update_mode,
        "change_tier": change_tier,
        "regime_id": regime_id,
        "is_transition_year": is_transition_year,
        "audit_opinion_type": audit_opinion_type,
        "same_period_predecessor_work_id": same_period_pred,
        "prior_fiscal_year_work_id": prior_fy_pred,
    }


def extract_evolution_metadata(data: Mapping[str, Any]) -> dict[str, Any] | None:
    """Extract metadata for an optional ``company_profile_evolution.v1`` JSON file."""
    if data.get("schema_version") != EVOLUTION_STORAGE_NAMESPACE:
        return None
    inst = str(data.get("instrument_id") or "").strip().upper()
    if not inst:
        return None
    summary = data.get("summary") if isinstance(data.get("summary"), Mapping) else {}
    return {
        "evolution_id": str(data.get("evolution_id") or "").strip() or None,
        "instrument_id": inst,
        "evolution_kind": str(data.get("evolution_kind") or "").strip() or None,
        "from_fiscal_year": _safe_int(data.get("from_fiscal_year")),
        "to_fiscal_year": _safe_int(data.get("to_fiscal_year")),
        "from_work_id": _safe_str(data.get("from_work_id")),
        "to_work_id": _safe_str(data.get("to_work_id")),
        "from_document_version": _safe_str(data.get("from_document_version")),
        "to_document_version": _safe_str(data.get("to_document_version")),
        "reconciliation_policy_version": _safe_str(data.get("reconciliation_policy_version")),
        "summary_json": json.dumps(dict(summary), ensure_ascii=False, sort_keys=True),
    }


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _safe_str(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def record_effective_knowledge_date(record: Any) -> str | None:
    """Compute strict PIT ``effective_knowledge_date`` for a validated runtime record."""
    published_at = getattr(getattr(record, "report", None), "published_at", None)
    addenda: Any = getattr(record, "addendum_sources", None)
    if not addenda:
        wp_addenda = getattr(getattr(record, "workpaper", None), "addendum_sources", None)
        if wp_addenda:
            addenda = [
                item.model_dump(mode="json") if hasattr(item, "model_dump") else item
                for item in wp_addenda
            ]
    if not addenda and hasattr(record, "execution"):
        identity = getattr(record.execution, "input_identity", None)
        proc = getattr(identity, "processing_identity", None) or {}
        if isinstance(proc, Mapping):
            raw_addenda = proc.get("addendum_sources")
            if isinstance(raw_addenda, Sequence) and not isinstance(raw_addenda, (str, bytes)):
                addenda = raw_addenda
    return compute_effective_knowledge_date(published_at, addenda)


def record_has_addendum_sources(record: Any) -> bool:
    if getattr(record, "addendum_sources", None):
        return True
    if getattr(getattr(record, "workpaper", None), "addendum_sources", None):
        return True
    if hasattr(record, "execution"):
        identity = getattr(record.execution, "input_identity", None)
        proc = getattr(identity, "processing_identity", None) or {}
        if isinstance(proc, Mapping) and proc.get("addendum_sources"):
            return True
    return False


def _review_rank(record: Any) -> int:
    paper = getattr(record, "workpaper", None)
    review = getattr(paper, "quality_review", None) if paper is not None else None
    status = getattr(review, "status", None) if review is not None else None
    if status in _REVIEWED_STATUSES:
        return 2
    if status is not None:
        return 1
    return 0


def _is_root_candidate(record: Any, record_identity_fn: Callable[[Any], Mapping[str, Any]]) -> bool:
    identity = record_identity_fn(record)
    return not any(
        identity.get(key) for key in ("workpaper_enrichment", "workpaper_review_recovery")
    )


def promote_independent_release(
    root: Any,
    all_records: Sequence[Any],
    *,
    research_profile_fn: Callable[..., Mapping[str, Any]],
    record_identity_fn: Callable[[Any], Mapping[str, Any]],
    as_of: str | None = None,
) -> Any:
    """Follow exact content-bound ``independent_research_release`` links from ``root``.

    When ``as_of`` is supplied, successors with missing or future
    ``effective_knowledge_date`` are strictly excluded.
    """
    from .record_models import CompanyProfileRuntimeRecordV3
    from .workpaper_review import ReviewRecoveryLink, workpaper_hash

    cutoff = validate_as_of_date(as_of)
    releases = []
    for record in all_records:
        release = record_identity_fn(record).get("independent_research_release")
        if (
            isinstance(record, CompanyProfileRuntimeRecordV3)
            and isinstance(release, Mapping)
            and "previous_root_work_id" in release
        ):
            if cutoff is not None:
                eff = record_effective_knowledge_date(record)
                if eff is None or eff > cutoff:
                    continue
            releases.append((record, release))
    if not releases:
        return root

    by_id = {record.work_id: record for record in all_records}
    visited = {root.work_id}
    current = root
    while isinstance(current, CompanyProfileRuntimeRecordV3):
        candidates = []
        for successor, release in releases:
            if (
                successor.report != current.report
                or successor.workpaper.use_review is None
                or release.get("previous_root_work_id") != current.work_id
                or release.get("previous_root_workpaper_sha256") != workpaper_hash(current.workpaper)
            ):
                continue
            previous = research_profile_fn(current, records=all_records)["readings"][-1]
            if (
                release.get("previous_reading_work_id") != previous["work_id"]
                or (
                    "previous_reading_workpaper_sha256" in release
                    and release["previous_reading_workpaper_sha256"] != previous["workpaper_sha256"]
                )
            ):
                continue
            try:
                link = ReviewRecoveryLink.model_validate(
                    record_identity_fn(successor).get("workpaper_review_recovery")
                )
            except ValueError:
                continue
            parent = by_id.get(link.base_work_id)
            if (
                not isinstance(parent, CompanyProfileRuntimeRecordV3)
                or parent.report != current.report
                or link.report != current.report
                or link.base_workpaper_sha256 != workpaper_hash(parent.workpaper)
                or successor.workpaper.quality_review is None
            ):
                continue
            lineage = research_profile_fn(parent, records=all_records)
            if successor.work_id in {r["work_id"] for r in lineage["readings"]}:
                candidates.append(successor)
        if len(candidates) != 1 or candidates[0].work_id in visited:
            break
        current = candidates[0]
        visited.add(current.work_id)
    return current


def resolve_primary_anchor(
    records: Sequence[Any],
    *,
    instrument_id: str,
    versions: Mapping[tuple[str, str], str],
    record_identity_fn: Callable[[Any], Mapping[str, Any]],
    research_profile_fn: Callable[..., Mapping[str, Any]] | None = None,
    fiscal_year: int | None = None,
    as_of: str | None = None,
    work_id: str | None = None,
) -> Any | None:
    """Select the single deterministic primary profile snapshot for one query scope.

    Never relies on filesystem ``mtime``. When ``as_of`` is specified, undated
    records and records with ``effective_knowledge_date > as_of`` are strictly
    excluded.
    """
    cutoff = validate_as_of_date(as_of)
    inst = str(instrument_id).strip()
    inst_records = [
        rec for rec in records if getattr(getattr(rec, "report", None), "instrument_id", None) == inst
    ]
    if not inst_records:
        return None

    if work_id is not None and str(work_id).strip():
        target_wid = str(work_id).strip()
        for rec in inst_records:
            if getattr(rec, "work_id", None) == target_wid:
                if cutoff is not None:
                    eff = record_effective_knowledge_date(rec)
                    if eff is None or eff > cutoff:
                        return None
                return rec
        return None

    candidates = [rec for rec in inst_records if _is_root_candidate(rec, record_identity_fn)]
    if fiscal_year is not None:
        target_fy = int(fiscal_year)
        candidates = [
            rec
            for rec in candidates
            if fiscal_year_from_period(getattr(rec.report, "report_period", None)) == target_fy
        ]
    if cutoff is not None:
        pit_candidates = []
        for rec in candidates:
            eff = record_effective_knowledge_date(rec)
            if eff is not None and eff <= cutoff:
                pit_candidates.append(rec)
        candidates = pit_candidates

    if not candidates:
        return None

    def _sort_key(rec: Any) -> tuple[Any, ...]:
        report = rec.report
        fy = fiscal_year_from_period(report.report_period) or 0
        eff = record_effective_knowledge_date(rec) or ""
        pub = str(report.published_at or "")
        is_eff = (
            1
            if versions.get((report.instrument_id, report.report_period)) == report.document_version
            else 0
        )
        identity = record_identity_fn(rec)
        release = identity.get("independent_research_release")
        has_rel = 1 if isinstance(release, Mapping) and "previous_root_work_id" in release else 0
        has_addendum = 1 if record_has_addendum_sources(rec) else 0
        if cutoff is not None:
            # Strict PIT mode orders strictly by knowledge date and published timestamp
            # so a newer effective version unknown on ``as_of`` never influences tie-breaking.
            return (
                fy,
                eff,
                pub,
                has_addendum,
                _review_rank(rec),
                has_rel,
                str(report.document_version or ""),
                str(rec.work_id or ""),
            )
        return (
            fy,
            is_eff,
            eff,
            has_addendum,
            pub,
            has_rel,
            _review_rank(rec),
            str(report.document_version or ""),
            str(rec.work_id or ""),
        )

    chosen = max(candidates, key=_sort_key)
    if research_profile_fn is not None:
        chosen = promote_independent_release(
            chosen,
            inst_records,
            research_profile_fn=research_profile_fn,
            record_identity_fn=record_identity_fn,
            as_of=cutoff,
        )
    return chosen


def build_available_fiscal_years(
    records: Sequence[Any],
    *,
    instrument_id: str | None = None,
    as_of: str | None = None,
) -> list[int]:
    """Return sorted distinct fiscal years visible under optional ``as_of`` cutoff."""
    cutoff = validate_as_of_date(as_of)
    years: set[int] = set()
    for rec in records:
        report = getattr(rec, "report", None)
        if report is None:
            continue
        if instrument_id is not None and report.instrument_id != instrument_id:
            continue
        if cutoff is not None:
            eff = record_effective_knowledge_date(rec)
            if eff is None or eff > cutoff:
                continue
        fy = fiscal_year_from_period(report.report_period)
        if fy is not None:
            years.add(fy)
    return sorted(years)


def lookup_evolution_summary(
    output_root: Path,
    instrument_id: str,
    *,
    to_work_id: str | None = None,
    to_fiscal_year: int | None = None,
    evolution_headers: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Locate the latest matching ``company_profile_evolution.v1`` summary if present."""
    headers = list(evolution_headers or ())
    if not headers:
        evo_dir = output_root / EVOLUTION_STORAGE_NAMESPACE
        if not evo_dir.is_dir():
            return None
        for path in sorted(evo_dir.glob("*.json")):
            if not path.is_file():
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(data, Mapping):
                continue
            meta = extract_evolution_metadata(data)
            if meta is None or meta["instrument_id"] != instrument_id.upper():
                continue
            headers.append({**meta, "filename": path.name})

    matched = [
        h
        for h in headers
        if (to_work_id is None or h.get("to_work_id") == to_work_id)
        and (to_fiscal_year is None or h.get("to_fiscal_year") == to_fiscal_year)
    ]
    if not matched:
        return None
    chosen = sorted(
        matched,
        key=lambda h: (
            int(h.get("to_fiscal_year") or 0),
            int(h.get("from_fiscal_year") or 0),
            str(h.get("filename") or ""),
        ),
    )[-1]
    raw_summary = chosen.get("summary_json")
    try:
        summary = json.loads(raw_summary) if isinstance(raw_summary, str) else {}
    except ValueError:
        summary = {}
    return {
        "schema_version": EVOLUTION_STORAGE_NAMESPACE,
        "evolution_id": chosen.get("evolution_id"),
        "evolution_kind": chosen.get("evolution_kind"),
        "from_fiscal_year": chosen.get("from_fiscal_year"),
        "to_fiscal_year": chosen.get("to_fiscal_year"),
        "from_work_id": chosen.get("from_work_id"),
        "to_work_id": chosen.get("to_work_id"),
        "reconciliation_policy_version": chosen.get("reconciliation_policy_version"),
        "summary": summary,
    }


def extract_record_optional_blocks(record: Any) -> dict[str, Any]:
    """Return optional Phase 2 metadata blocks (``regime``, ``update_metadata``) if present."""
    extras: dict[str, Any] = {}
    regime = getattr(record, "regime", None)
    if regime is not None:
        extras["regime"] = regime.model_dump(mode="json") if hasattr(regime, "model_dump") else dict(regime)
    update_meta = getattr(record, "update_metadata", None)
    if update_meta is not None:
        extras["update_metadata"] = (
            update_meta.model_dump(mode="json")
            if hasattr(update_meta, "model_dump")
            else dict(update_meta)
        )
    if not extras and hasattr(record, "execution"):
        identity = getattr(record.execution, "input_identity", None)
        proc = getattr(identity, "processing_identity", None)
        if isinstance(proc, Mapping):
            if isinstance(proc.get("regime"), Mapping):
                extras["regime"] = dict(proc["regime"])
            if isinstance(proc.get("update_metadata"), Mapping):
                extras["update_metadata"] = dict(proc["update_metadata"])
    return extras


def is_work_id_superseded(
    target_record: Any,
    all_records: Sequence[Any],
    *,
    versions: Mapping[tuple[str, str], str],
    record_identity_fn: Callable[[Any], Mapping[str, Any]],
    as_of: str | None = None,
) -> tuple[bool, str | None]:
    """Check whether a targeted ``work_id`` has been superseded by a newer revision."""
    target_report = target_record.report
    target_fy = fiscal_year_from_period(target_report.report_period)
    if target_fy is None:
        return False, None
    current = resolve_primary_anchor(
        all_records,
        instrument_id=target_report.instrument_id,
        versions=versions,
        record_identity_fn=record_identity_fn,
        fiscal_year=target_fy,
        as_of=as_of,
    )
    if current is None or current.work_id == target_record.work_id:
        return False, None
    if current.report.document_version != target_report.document_version:
        return True, current.work_id
    cur_eff = record_effective_knowledge_date(current) or ""
    tgt_eff = record_effective_knowledge_date(target_record) or ""
    if cur_eff > tgt_eff:
        return True, current.work_id
    return False, None


def build_history_timeline(
    instrument_id: str,
    *,
    header_rows: Sequence[Mapping[str, Any]],
    evolution_rows: Sequence[Mapping[str, Any]] = (),
    as_of: str | None = None,
    freshness_overlay: Mapping[str, Any] | None = None,
    correction_notices: Sequence[Mapping[str, Any]] = (),
    effective_versions: Mapping[tuple[str, str], str] | None = None,
    decision_ids_by_version: Mapping[tuple[int, str], str] | None = None,
) -> dict[str, Any]:
    """Assemble the read-only ``/annual-profile/history`` timeline payload."""
    cutoff = validate_as_of_date(as_of)
    eff_versions = effective_versions or {}
    decision_map = decision_ids_by_version or {}

    visible_rows: list[Mapping[str, Any]] = []
    for row in header_rows:
        if row.get("parse_status", "valid_header") != "valid_header":
            continue
        if row.get("is_enrichment") or row.get("is_review_recovery"):
            continue
        eff_date = parse_shanghai_date(
            row.get("effective_knowledge_date") or row.get("published_at")
        )
        if cutoff is not None:
            if eff_date is None or eff_date > cutoff:
                continue
        visible_rows.append(row)

    by_fy: dict[int, list[Mapping[str, Any]]] = {}
    for row in visible_rows:
        fy = _safe_int(row.get("fiscal_year")) or fiscal_year_from_period(row.get("report_period"))
        if fy is None:
            continue
        by_fy.setdefault(fy, []).append(row)

    notices_by_fy: dict[int, list[dict[str, Any]]] = {}
    for notice in correction_notices:
        n_date = parse_shanghai_date(notice.get("published_at"))
        if cutoff is not None and (n_date is None or n_date > cutoff):
            continue
        n_fy = _safe_int(notice.get("fiscal_year"))
        if n_fy is not None:
            notices_by_fy.setdefault(n_fy, []).append(dict(notice))

    fiscal_years_payload: list[dict[str, Any]] = []
    regimes_by_id: dict[str, dict[str, Any]] = {}
    for fy in sorted(by_fy):
        rows = sorted(
            by_fy[fy],
            key=lambda r: (
                parse_shanghai_date(r.get("effective_knowledge_date") or r.get("published_at")) or "",
                str(r.get("published_at") or ""),
                1 if eff_versions.get((instrument_id, r.get("report_period"))) == r.get("document_version") else 0,
                1 if r.get("review_status") in _REVIEWED_STATUSES else 0,
                str(r.get("document_version") or ""),
                str(r.get("work_id") or ""),
            ),
        )
        current_row = rows[-1]
        revisions: list[dict[str, Any]] = []
        for row in rows:
            doc_ver = str(row.get("document_version") or "")
            eff_date = parse_shanghai_date(
                row.get("effective_knowledge_date") or row.get("published_at")
            )
            is_current = row.get("work_id") == current_row.get("work_id")
            revisions.append(
                {
                    "work_id": row.get("work_id"),
                    "document_version": doc_ver or None,
                    "document_type": row.get("document_type"),
                    "report_period": row.get("report_period"),
                    "published_at": row.get("published_at"),
                    "effective_knowledge_date": eff_date,
                    "review_status": row.get("review_status"),
                    "update_mode": row.get("update_mode"),
                    "change_tier": row.get("change_tier"),
                    "regime_id": row.get("regime_id"),
                    "is_transition_year": bool(row.get("is_transition_year")),
                    "audit_opinion_type": row.get("audit_opinion_type"),
                    "same_period_predecessor_work_id": row.get("same_period_predecessor_work_id"),
                    "prior_fiscal_year_work_id": row.get("prior_fiscal_year_work_id"),
                    "is_current_effective": is_current,
                    "superseded_by_revision": not is_current,
                    "asset_decision_id": decision_map.get((fy, doc_ver)),
                }
            )
            reg_id = _safe_str(row.get("regime_id"))
            if reg_id is not None:
                entry = regimes_by_id.setdefault(
                    reg_id,
                    {
                        "regime_id": reg_id,
                        "fiscal_years": [],
                        "has_transition_year": False,
                    },
                )
                if fy not in entry["fiscal_years"]:
                    entry["fiscal_years"].append(fy)
                if row.get("is_transition_year"):
                    entry["has_transition_year"] = True

        fiscal_years_payload.append(
            {
                "fiscal_year": fy,
                "current_work_id": current_row.get("work_id"),
                "revision_count": len(revisions),
                "revisions": revisions,
                "associated_correction_notices": notices_by_fy.get(fy, []),
            }
        )

    visible_work_ids = {str(r.get("work_id") or "") for r in visible_rows}
    evo_payload: list[dict[str, Any]] = []
    for evo in evolution_rows:
        to_wid = str(evo.get("to_work_id") or "")
        if cutoff is not None and to_wid and to_wid not in visible_work_ids:
            continue
        raw_sum = evo.get("summary_json")
        try:
            summary = json.loads(raw_sum) if isinstance(raw_sum, str) else {}
        except ValueError:
            summary = {}
        evo_payload.append(
            {
                "evolution_id": evo.get("evolution_id"),
                "evolution_kind": evo.get("evolution_kind"),
                "from_fiscal_year": evo.get("from_fiscal_year"),
                "to_fiscal_year": evo.get("to_fiscal_year"),
                "from_work_id": evo.get("from_work_id"),
                "to_work_id": evo.get("to_work_id"),
                "reconciliation_policy_version": evo.get("reconciliation_policy_version"),
                "summary": summary,
            }
        )

    return {
        "schema_version": "company_profile_history.v1",
        "instrument_id": instrument_id,
        "as_of": cutoff,
        "available_fiscal_years": sorted(by_fy),
        "fiscal_years": fiscal_years_payload,
        "regimes": list(regimes_by_id.values()),
        "evolution_records": evo_payload,
        "freshness_and_lifecycle": dict(freshness_overlay) if freshness_overlay else None,
        "research_only": True,
    }


def validate_catalog_filters(
    *,
    as_of: str | None = None,
    change_tier: str | None = None,
    freshness_status: str | None = None,
    listing_risk_status: str | None = None,
    audit_opinion_type: str | None = None,
) -> str | None:
    """Validate optional catalog filter enums (raising ``ValueError`` -> HTTP 422)."""
    from .lifecycle_overlay import (
        VALID_AUDIT_OPINION_TYPES,
        VALID_FRESHNESS_STATUSES,
        VALID_LISTING_RISK_STATUSES,
    )

    cutoff = validate_as_of_date(as_of)
    checks = (
        ("change_tier", change_tier, VALID_CHANGE_TIERS),
        ("freshness_status", freshness_status, VALID_FRESHNESS_STATUSES),
        ("listing_risk_status", listing_risk_status, VALID_LISTING_RISK_STATUSES),
        ("audit_opinion_type", audit_opinion_type, VALID_AUDIT_OPINION_TYPES),
    )
    for name, raw_val, allowed in checks:
        if raw_val is not None and str(raw_val).strip():
            cleaned = str(raw_val).strip()
            if cleaned not in allowed:
                raise ValueError(
                    f"invalid {name}: {raw_val!r} (expected one of: {', '.join(sorted(allowed))})"
                )
    return cutoff


def apply_catalog_overlay_filters(
    items: Sequence[dict[str, Any]],
    overlays: Mapping[str, Mapping[str, Any]],
    *,
    freshness_status: str | None = None,
    listing_risk_status: str | None = None,
    include_delisted: bool = True,
    limit: int | None = None,
    offset: int = 0,
) -> tuple[int, list[dict[str, Any]]]:
    """Filter catalog headers by orthogonal lifecycle overlay dimensions and paginate."""
    want_fresh = freshness_status.strip() if freshness_status and freshness_status.strip() else None
    want_risk = listing_risk_status.strip() if listing_risk_status and listing_risk_status.strip() else None
    filtered: list[dict[str, Any]] = []
    for item in items:
        code = str(item.get("instrument_id") or "").upper()
        ov = overlays.get(code) or {}
        if not include_delisted and ov.get("profile_lifecycle_state") in {
            "frozen_delisted",
            "frozen_no_longer_listed",
        }:
            continue
        if want_fresh is not None and ov.get("freshness_status") != want_fresh:
            continue
        if want_risk is not None and ov.get("listing_risk_status") != want_risk:
            continue
        filtered.append({**item, "freshness_and_lifecycle": dict(ov)})
    total = len(filtered)
    sliced = filtered[offset:] if offset > 0 else filtered
    if limit is not None:
        sliced = sliced[:limit]
    return total, sliced


def scan_history_headers_direct(
    namespace_root: Path,
    evolution_root: Path,
    instrument_id: str,
    *,
    record_columns: Sequence[str],
    parse_record_file_fn: Callable[..., tuple[Any, ...] | None],
    as_of: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Direct-scan fallback for ``/history`` covering both records and evolution JSONs."""
    cutoff = validate_as_of_date(as_of)
    header_rows: list[dict[str, Any]] = []
    evo_rows: list[dict[str, Any]] = []
    if namespace_root.is_dir():
        for path in sorted(namespace_root.glob("*.json")):
            if not path.is_file():
                continue
            with contextlib.suppress(OSError):
                st = path.stat()
                row = parse_record_file_fn(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
                if row is not None and row[5] == "valid_header" and row[8] == instrument_id:
                    item = dict(zip(record_columns, row))
                    if cutoff is not None:
                        eff = parse_shanghai_date(item.get("effective_knowledge_date") or item.get("published_at"))
                        if eff is None or eff > cutoff:
                            continue
                    header_rows.append(item)
    target_upper = instrument_id.strip().upper()
    if evolution_root.is_dir():
        for path in sorted(evolution_root.glob("*.json")):
            if not path.is_file():
                continue
            with contextlib.suppress(OSError, ValueError):
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, Mapping):
                    meta = extract_evolution_metadata(data)
                    if meta is not None and meta["instrument_id"] == target_upper:
                        evo_rows.append({**meta, "filename": path.name})
    return header_rows, evo_rows


def record_audit_opinion_type(record: Any) -> str | None:
    """Extract normalized ``audit_opinion_type`` consistently across V3 record locations."""
    for holder in (record, getattr(record, "workpaper", None)):
        if holder is None:
            continue
        raw_op = getattr(holder, "audit_opinion", None)
        if isinstance(raw_op, Mapping):
            val = _safe_str(raw_op.get("opinion_type"))
            if val is not None:
                return val
    identity = getattr(getattr(record, "execution", None), "input_identity", None)
    proc = getattr(identity, "processing_identity", None)
    if isinstance(proc, Mapping):
        raw_proc_op = proc.get("audit_opinion")
        if isinstance(raw_proc_op, Mapping):
            val = _safe_str(raw_proc_op.get("opinion_type"))
            if val is not None:
                return val
        val = _safe_str(proc.get("audit_opinion_type"))
        if val is not None:
            return val
    return None


def build_profile_history_response(
    instrument_id: str,
    *,
    output_root: Path,
    namespace_root: Path,
    read_index: Any,
    evict_removed_fn: Callable[[Sequence[str]], None],
    record_columns: Sequence[str],
    parse_record_file_fn: Callable[..., tuple[Any, ...] | None],
    as_of: str | None = None,
    db_dir: str | Path | None = None,
    quotes_db: str | Path | None = None,
    research_db: str | Path | None = None,
) -> dict[str, Any]:
    """Orchestrate indexed-or-direct ``/history`` response with lifecycle overlay."""
    from .lifecycle_overlay import (
        compute_lifecycle_overlays,
        load_decision_ids_for_instrument,
        resolve_domain_db_paths,
    )

    cutoff = validate_as_of_date(as_of)
    synced, removed = read_index.sync_with_details()
    if removed:
        evict_removed_fn(removed)
    if synced:
        header_rows = read_index.record_headers_for_instrument(instrument_id, as_of=cutoff)
        evo_rows = read_index.evolution_headers_for_instrument(instrument_id)
    else:
        header_rows, evo_rows = scan_history_headers_direct(
            namespace_root,
            read_index.evolution_root,
            instrument_id,
            record_columns=record_columns,
            parse_record_file_fn=parse_record_file_fn,
            as_of=cutoff,
        )
    _, r_path, _ = resolve_domain_db_paths(
        output_root, db_dir=db_dir, quotes_db=quotes_db, research_db=research_db
    )
    hist_headers = [
        r for r in header_rows if not r.get("is_enrichment") and not r.get("is_review_recovery")
    ]
    hist_sorted = sorted(
        hist_headers,
        key=lambda r: (
            int(r.get("fiscal_year") or 0),
            str(r.get("effective_knowledge_date") or ""),
            str(r.get("filename") or ""),
        ),
        reverse=True,
    )
    prof_versions, opinions = extract_overlay_inputs_from_headers(hist_sorted)
    overlay = compute_lifecycle_overlays(
        (instrument_id,),
        output_root=output_root,
        as_of=cutoff,
        profile_versions=prof_versions,
        audit_opinions=opinions,
        db_dir=db_dir,
        quotes_db=quotes_db,
        research_db=research_db,
    ).get(instrument_id.upper())
    eff_versions = {} if cutoff is not None else read_index.effective_versions({instrument_id})
    decision_ids = load_decision_ids_for_instrument(r_path, instrument_id, as_of=cutoff)
    notices = (overlay or {}).get("associated_correction_notices") or ()
    return build_history_timeline(
        instrument_id,
        header_rows=header_rows,
        evolution_rows=evo_rows,
        as_of=cutoff,
        freshness_overlay=overlay,
        correction_notices=notices,
        effective_versions=eff_versions,
        decision_ids_by_version=decision_ids,
    )


def extract_overlay_inputs_from_headers(
    items: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, tuple[int | None, str | None]], dict[str, str | None]]:
    """Build ``(profile_versions, audit_opinions)`` maps from header rows."""
    prof_versions: dict[str, tuple[int | None, str | None]] = {}
    opinions: dict[str, str | None] = {}
    for item in items:
        code = str(item.get("instrument_id") or "").upper()
        if not code:
            continue
        fy = _safe_int(item.get("fiscal_year")) or fiscal_year_from_period(item.get("report_period"))
        doc_ver = _safe_str(item.get("document_version"))
        if code not in prof_versions and (fy is not None or doc_ver is not None):
            prof_versions[code] = (fy, doc_ver)
        op = _safe_str(item.get("audit_opinion_type"))
        if op is not None and code not in opinions:
            opinions[code] = op
    return prof_versions, opinions


def attach_profile_view_metadata(
    payload: dict[str, Any],
    root: Any,
    *,
    output_root: Path,
    records: Sequence[Any],
    read_index: Any,
    as_of: str | None = None,
    include_evolution: bool = False,
    superseded: tuple[bool, str | None] | None = None,
    overlay: Mapping[str, Any] | None = None,
    available_fys: Sequence[int] | None = None,
    db_dir: str | Path | None = None,
    quotes_db: str | Path | None = None,
    research_db: str | Path | None = None,
) -> dict[str, Any]:
    """Attach fiscal years, lifecycle overlay, regime/update metadata, and optional evolution."""
    from .lifecycle_overlay import compute_lifecycle_overlays

    inst = root.report.instrument_id
    synced_once: bool | None = None

    def _is_synced() -> bool:
        nonlocal synced_once
        if synced_once is None:
            synced_once, _ = read_index.sync_with_details()
        return synced_once

    if available_fys is None:
        if _is_synced():
            available_fys = read_index.available_fiscal_years_for_instruments((inst,), as_of=as_of).get(inst, [])
        else:
            available_fys = build_available_fiscal_years(records, instrument_id=inst, as_of=as_of)
    payload["available_fiscal_years"] = list(available_fys)
    payload.update(extract_record_optional_blocks(root))
    if superseded is not None:
        payload["superseded_by_revision"] = superseded[0]
        if superseded[1] is not None:
            payload["superseded_by_work_id"] = superseded[1]
    if as_of is not None:
        payload["as_of"] = as_of
    if overlay is None:
        fy = fiscal_year_from_period(root.report.report_period)
        op = record_audit_opinion_type(root)
        overlay = compute_lifecycle_overlays(
            (inst,), output_root=output_root, as_of=as_of,
            profile_versions={inst: (fy, root.report.document_version)},
            audit_opinions={inst: op},
            db_dir=db_dir, quotes_db=quotes_db, research_db=research_db,
        ).get(inst)
    if overlay is not None:
        payload["freshness_and_lifecycle"] = dict(overlay)
    if include_evolution:
        evo_headers = read_index.evolution_headers_for_instrument(inst) if _is_synced() else ()
        payload["evolution"] = lookup_evolution_summary(
            output_root, inst, to_work_id=root.work_id, evolution_headers=evo_headers
        )
    return payload


def direct_profile_headers_from_rows(
    rows: Sequence[tuple[Any, ...]],
    *,
    effective_versions: Mapping[tuple[str, str], str] | None = None,
    instrument_id: str | None = None,
    exchange: str | None = None,
    review_status: str | None = None,
    fiscal_year: int | None = None,
    latest_only: bool = False,
    as_of: str | None = None,
    change_tier: str | None = None,
    audit_opinion_type: str | None = None,
    include_metadata: bool = False,
    limit: int | None = None,
    offset: int = 0,
    normalize_exchange_fn: Callable[[str | None], str | None] | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    """Filter, rank, and paginate parsed ``record_files`` tuples identically to SQLite index."""
    cutoff = validate_as_of_date(as_of)
    include_extra = include_metadata or any(
        x is not None for x in (cutoff, change_tier, audit_opinion_type)
    )
    target_instrument = instrument_id.strip() if instrument_id and instrument_id.strip() else None
    target_exchange = (
        normalize_exchange_fn(exchange)
        if normalize_exchange_fn is not None
        else (exchange.strip().upper() if exchange and exchange.strip() else None)
    )
    target_status = review_status.strip() if review_status and review_status.strip() else None
    target_fy = int(fiscal_year) if fiscal_year is not None else None
    target_tier = change_tier.strip() if change_tier and change_tier.strip() else None
    target_op = audit_opinion_type.strip() if audit_opinion_type and audit_opinion_type.strip() else None

    matched: list[tuple[Any, ...]] = []
    for row in rows:
        if row[5] != "valid_header":
            continue
        if target_instrument is not None and row[8] != target_instrument:
            continue
        if target_exchange is not None and row[9] != target_exchange:
            continue
        if target_fy is not None and row[11] != target_fy:
            continue
        if cutoff is not None and (not row[22] or str(row[22]) > cutoff):
            continue
        if target_tier is not None and row[24] != target_tier:
            continue
        if target_op is not None:
            if target_op == "unknown" and row[27] not in (None, "unknown"):
                continue
            if target_op != "unknown" and row[27] != target_op:
                continue
        matched.append(row)

    if latest_only:
        versions = {} if cutoff is not None else (effective_versions or {})

        def _rank_key(row: tuple[Any, ...]) -> tuple[Any, ...]:
            status = row[14]
            review_rank = (
                2 if status in _REVIEWED_STATUSES else 1 if status is not None else 0
            )
            if cutoff is not None:
                return (
                    int(row[11] or 0), str(row[22] or ""), str(row[21] or ""),
                    row[17], review_rank, row[16], -row[15], row[0],
                )
            return (
                row[10] or "",
                row[13] is not None and versions.get((row[8], row[10])) == row[13],
                str(row[22] or ""),
                row[17], review_rank, row[16], -row[15], row[2], row[0],
            )

        best_by_inst: dict[str, tuple[Any, ...]] = {}
        for row in matched:
            inst = str(row[8])
            current = best_by_inst.get(inst)
            if current is None or _rank_key(row) > _rank_key(current):
                best_by_inst[inst] = row
        matched = sorted(best_by_inst.values(), key=lambda r: str(r[0]))

    if target_status is not None:
        if target_status == "not_reviewed":
            matched = [r for r in matched if r[14] is None]
        else:
            matched = [r for r in matched if r[14] == target_status]
    total = len(matched)
    if offset > 0:
        matched = matched[offset:]
    if limit is not None:
        matched = matched[:limit]
    items: list[dict[str, Any]] = []
    for row in matched:
        entry: dict[str, Any] = {
            "instrument_id": row[8],
            "report_period": row[10],
            "document_type": row[12],
            "work_id": row[7],
            "review_status": row[14],
            "source_sha256": row[4],
        }
        if include_extra:
            entry.update(
                fiscal_year=row[11], document_version=row[13],
                published_at=row[21], effective_knowledge_date=row[22],
                update_mode=row[23], change_tier=row[24], regime_id=row[25],
                is_transition_year=bool(row[26]), audit_opinion_type=row[27],
            )
        items.append(entry)
    return total, items
