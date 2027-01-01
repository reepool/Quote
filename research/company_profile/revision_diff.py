"""Deterministic 0-LLM same-year revision planner, notice deduplication, and span re-anchorer.

Handles:
- Consolidating prior same-report reading chains (enrichment / review recovery /
  independent release) before diffing or re-anchoring;
- Companion correction-notice deduplication vs standalone S4b notice screening;
- OCR-scan blocking (``ocr_scan_revision -> F1``) and unread restatement guards;
- Normalized section-level diff and byte-level physical span re-anchoring.
"""

from __future__ import annotations

import contextlib
import hashlib
import re
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from .logical_view import parse_shanghai_date, promote_independent_release
from .workpaper_schema import (
    CompanyProfileWorkpaper,
    WorkpaperSection,
)
from .workpaper_sections import index_sections
from .workpaper_validation import WorkpaperEvidence, WorkpaperSpan, workpaper_elements

RESTATEMENT_HEADING_MARKERS = ("会计差错更正", "前期差错更正", "重大更正", "重述")
NON_PROFILE_BOILERPLATE_MARKERS = (
    "简历", "排版", "错别字", "标点", "签署页", "目录页码", "页眉", "页脚", "联系方式", "办公地址", "注册地址", "邮政编码",
)
PROFILE_IMPACT_MARKERS = (
    "营业收入", "主营业务", "毛利率", "产品", "服务", "客户", "供应商", "子公司",
    "合并范围", "产能", "产量", "销量", "商业模式", "收入确认", "终止经营", "资产重组", "前五大", "净利润",
)
_CORRECTION_NOTICE_TITLE_RE = re.compile(
    r"(?:更正公告|补充公告|修订公告|修订说明|更正说明|关于.*更正.*公告)"
)
_STANDALONE_PAGE_NO_RE = re.compile(r"^\s*(?:第\s*\d+\s*页(?:\s*/\s*共\s*\d+\s*页)?|\d+\s*/\s*\d+|\d+)\s*$")
_HEADER_FOOTER_NOISE_RE = re.compile(r"^\s*[-—–_]{3,}\s*$")
_WS_RE = re.compile(r"\s+")
_MAX_R1_AFFECTED_RATIO = 0.30
_CONTEXT_WINDOW = 40


@dataclass(frozen=True)
class ConsolidatedPriorSnapshot:
    paper: CompanyProfileWorkpaper
    primary_work_id: str
    absorbed_predecessor_work_ids: tuple[str, ...]
    prior_record: Any
    fact_origins: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RevisionPlan:
    instrument_id: str
    fiscal_year: int
    recommended_mode: str  # "R0" | "R1" | "F1"
    revision_diff_scope: str  # "outside_reading_scope" | "targeted_sections" | "broad_restatement"
    r0_blocked_reason: str | None = None
    changed_section_ids: tuple[str, ...] = ()
    affected_fact_ids: tuple[str, ...] = ()
    unaffected_fact_ids: tuple[str, ...] = ()
    affected_ratio: float = 0.0
    unread_restatement_headings: tuple[str, ...] = ()
    reanchored_evidence: tuple[WorkpaperEvidence, ...] | None = None
    partial_reanchored_evidence: tuple[WorkpaperEvidence, ...] = ()
    reanchored_sections: tuple[WorkpaperSection, ...] | None = None
    reanchor_failures: tuple[dict[str, Any], ...] = ()
    section_id_map: dict[str, str] = field(default_factory=dict)
    companion_notices_absorbed: tuple[dict[str, Any], ...] = ()
    skipped_intermediate_versions: tuple[str, ...] = ()
    asset_decision_id: str | None = None
    pre_reanchor_provenance: dict[str, Any] = field(default_factory=dict)


def _normalize_text(text: str) -> str:
    return _WS_RE.sub("", text or "")


def _normalize_section_text(text: str) -> str:
    """Normalize section text while stripping standalone page numbers & divider lines."""
    lines = [
        line
        for line in (text or "").splitlines()
        if not _STANDALONE_PAGE_NO_RE.match(line) and not _HEADER_FOOTER_NOISE_RE.match(line)
    ]
    return _WS_RE.sub("", "\n".join(lines))


def _normalize_title_key(path: Sequence[str]) -> str:
    return "/".join(_normalize_text(part) for part in path if str(part).strip())


def _page_text_map(pages: Sequence[Mapping[str, Any]]) -> dict[int, str]:
    out: dict[int, str] = {}
    for page in pages:
        pno = int(page.get("page", page.get("page_number")))
        out[pno] = str(page.get("text") or "")
    return out


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
            (name,),
        ).fetchone()
        is not None
    )


def is_ocr_revision(pages: Sequence[Mapping[str, Any]], *, ocr_recovered: bool = False) -> bool:
    """Return True when any page or extraction flag relies on OCR text."""
    if ocr_recovered:
        return True
    for page in pages:
        status = str(page.get("native_text_status") or "").lower()
        if status == "ocr":
            return True
        if page.get("ocr_used") is True:
            return True
    return False


def _context_signature(page_text: str, start: int, end: int) -> tuple[str, str]:
    before = _normalize_text(page_text[max(0, start - _CONTEXT_WINDOW) : start])
    after = _normalize_text(page_text[end : min(len(page_text), end + _CONTEXT_WINDOW)])
    return before, after


def _find_exact_or_ws_matches(page_text: str, quote: str) -> list[tuple[int, int, str]]:
    """Return ``(start, end, slice_text)`` matching ``quote`` exactly or modulo whitespace only."""
    matches: list[tuple[int, int, str]] = []
    pos = 0
    while True:
        idx = page_text.find(quote, pos)
        if idx < 0:
            break
        matches.append((idx, idx + len(quote), page_text[idx : idx + len(quote)]))
        pos = idx + 1
    if matches:
        return matches
    compact = _normalize_text(quote)
    if not compact:
        return []
    pattern = r"\s*".join(re.escape(ch) for ch in compact)
    try:
        for m in re.finditer(pattern, page_text):
            matched_slice = page_text[m.start() : m.end()]
            if _normalize_text(matched_slice) == compact:
                matches.append((m.start(), m.end(), matched_slice))
    except re.error:
        return []
    return matches


def reanchor_evidence_spans(
    evidence_list: Sequence[WorkpaperEvidence],
    new_pages: Sequence[Mapping[str, Any]],
    *,
    new_document_version: str,
    prior_pages: Sequence[Mapping[str, Any]] | None = None,
    return_partial: bool = False,
) -> tuple[tuple[WorkpaperEvidence, ...] | None, list[dict[str, Any]]]:
    """Re-anchor every ``WorkpaperEvidence`` span onto ``new_pages`` with byte-level checks."""
    new_by_page = _page_text_map(new_pages)
    prior_by_page = _page_text_map(prior_pages) if prior_pages else {}
    ordered_pages = sorted(new_by_page)
    reanchored: list[WorkpaperEvidence] = []
    failures: list[dict[str, Any]] = []

    for ev in evidence_list:
        if ev.evidence_source_kind == "correction_addendum":
            reanchored.append(ev)
            continue
        new_spans: list[WorkpaperSpan] = []
        ev_failed = False
        for span_idx, span in enumerate(ev.source_spans):
            # Gather all candidate matches across replacement PDF.
            candidates: list[tuple[int, int, int, str]] = []
            for pno in ordered_pages:
                for st, en, sl in _find_exact_or_ws_matches(new_by_page[pno], span.quote):
                    candidates.append((pno, st, en, sl))
            if not candidates:
                failures.append(
                    {"evidence_id": ev.evidence_id, "span_index": span_idx, "reason": "span_not_found"}
                )
                ev_failed = True
                break

            prior_ctx: tuple[str, str] | None = None
            if prior_by_page and span.page in prior_by_page:
                old_text = prior_by_page[span.page]
                if old_text[span.start : span.end] == span.quote:
                    prior_ctx = _context_signature(old_text, span.start, span.end)

            chosen: tuple[int, int, int, str] | None = None
            if len(candidates) == 1:
                cand = candidates[0]
                if prior_ctx is not None:
                    new_ctx = _context_signature(new_by_page[cand[0]], cand[1], cand[2])
                    if new_ctx != prior_ctx:
                        failures.append(
                            {
                                "evidence_id": ev.evidence_id,
                                "span_index": span_idx,
                                "reason": "surrounding_context_changed",
                            }
                        )
                        ev_failed = True
                        break
                chosen = cand
            else:
                if prior_ctx is not None:
                    ctx_hits = [
                        c for c in candidates
                        if _context_signature(new_by_page[c[0]], c[1], c[2]) == prior_ctx
                    ]
                    if len(ctx_hits) == 1:
                        chosen = ctx_hits[0]
                if chosen is None:
                    failures.append(
                        {
                            "evidence_id": ev.evidence_id,
                            "span_index": span_idx,
                            "reason": "ambiguous_multi_match",
                            "candidate_count": len(candidates),
                        }
                    )
                    ev_failed = True
                    break

            pno, st, en, sl = chosen
            if new_by_page[pno][st:en] != sl:
                failures.append(
                    {"evidence_id": ev.evidence_id, "span_index": span_idx, "reason": "slice_verification_failed"}
                )
                ev_failed = True
                break
            new_spans.append(WorkpaperSpan(page=pno, start=st, end=en, quote=sl))

        if ev_failed:
            continue
        new_pages_tuple = tuple(sorted({s.page for s in new_spans}))
        reanchored.append(
            ev.model_copy(
                update={
                    "document_version": new_document_version,
                    "physical_pages": new_pages_tuple,
                    "source_spans": tuple(new_spans),
                }
            )
        )

    if failures and not return_partial:
        return None, failures
    return tuple(reanchored), failures


def consolidate_prior_snapshot_for_revision(
    records: Sequence[Any],
    root_record: Any,
    *,
    record_identity_fn: Callable[[Any], Mapping[str, Any]],
    research_profile_fn: Callable[..., Mapping[str, Any]] | None = None,
) -> ConsolidatedPriorSnapshot:
    """Merge the effective prior same-report reading chain into one self-contained workpaper."""
    from .record_models import CompanyProfileRuntimeRecordV3
    from .workpaper_enrichment import WorkpaperEnrichmentPlan, matches_enrichment_read_parent
    from .workpaper_review import ReviewRecoveryLink

    if research_profile_fn is not None:
        root_record = promote_independent_release(
            root_record,
            records,
            research_profile_fn=research_profile_fn,
            record_identity_fn=record_identity_fn,
        )

    chain: dict[str, Any] = {root_record.work_id: root_record}
    candidates = []
    for rec in records:
        if not isinstance(rec, CompanyProfileRuntimeRecordV3) or rec.report != root_record.report:
            continue
        if rec.work_id == root_record.work_id:
            continue
        identity = record_identity_fn(rec)
        recovery = identity.get("workpaper_review_recovery")
        raw = recovery or identity.get("workpaper_enrichment")
        if not raw:
            continue
        if recovery and rec.workpaper.quality_review is None:
            continue
        try:
            model = ReviewRecoveryLink if recovery else WorkpaperEnrichmentPlan
            candidates.append((model.model_validate(raw), rec))
        except ValueError:
            continue

    while candidates:
        remaining = []
        for plan, rec in sorted(candidates, key=lambda item: (item[0].request_id, item[1].work_id)):
            base = chain.get(plan.base_work_id)
            if base is None:
                remaining.append((plan, rec))
            elif plan.report == root_record.report and (
                plan.base_workpaper_sha256 == hashlib.sha256(base.workpaper.model_dump_json().encode()).hexdigest()
                or (
                    isinstance(plan, WorkpaperEnrichmentPlan)
                    and matches_enrichment_read_parent(base.workpaper, plan.base_workpaper_sha256)
                )
            ):
                chain.setdefault(rec.work_id, rec)
        if len(remaining) == len(candidates):
            break
        candidates = remaining

    superseded_ids = {
        record_identity_fn(rec)["workpaper_review_recovery"]["base_work_id"]
        for rec in chain.values()
        if record_identity_fn(rec).get("workpaper_review_recovery")
    }
    absorbed = tuple(dict.fromkeys(wid for wid in chain if wid))

    # Build consolidated paper starting from latest non-superseded root or base record.
    base_candidates = [
        rec for rec in chain.values()
        if not record_identity_fn(rec).get("workpaper_enrichment") and rec.work_id not in superseded_ids
    ]
    primary_rec = base_candidates[-1] if base_candidates else root_record
    base_paper: CompanyProfileWorkpaper = primary_rec.workpaper

    enrichment_recs = [
        rec for rec in chain.values()
        if record_identity_fn(rec).get("workpaper_enrichment") and rec.work_id not in superseded_ids
    ]
    if not enrichment_recs:
        origins = {
            f.fact_id: primary_rec.work_id
            for elem in workpaper_elements(base_paper).values()
            for f in elem.facts
        }
        return ConsolidatedPriorSnapshot(
            paper=base_paper,
            primary_work_id=primary_rec.work_id,
            absorbed_predecessor_work_ids=absorbed,
            prior_record=primary_rec,
            fact_origins=origins,
        )

    # Merge targeted enrichment facts/evidence/sections with deterministic collision remapping.
    payload = base_paper.model_dump(mode="json")
    ev_by_id = {e["evidence_id"]: e for e in payload["evidence"]}
    existing_fids = {
        f["fact_id"]
        for elem_key in ("elements", "supply_chain")
        for group in (payload.get(elem_key) or {}).values()
        for f in (group.get("facts") or [])
    }
    if isinstance(payload.get("company_features"), dict):
        existing_fids.update(f["fact_id"] for f in payload["company_features"].get("facts") or [])
    origins: dict[str, str] = {fid: primary_rec.work_id for fid in existing_fids}

    existing_sec_ids = {s["section_id"] for s in payload["reading_scope"]["sections"]}
    merged_checked_ids = list((payload.get("quality_review") or {}).get("checked_fact_ids") or ())
    merged_checked_hashes = dict((payload.get("quality_review") or {}).get("checked_fact_hashes") or {})
    merged_use_decisions = list((payload.get("use_review") or {}).get("decisions") or ())
    existing_use_fids = {d["fact_id"] for d in merged_use_decisions}

    def _merge_bucket_facts(
        src_bucket: Mapping[str, Any],
        dst_bucket: dict[str, Any],
        *,
        ev_remap: Mapping[str, str],
        fid_remap: dict[str, str],
        enrich_work_id: str,
    ) -> None:
        for fact in src_bucket.get("facts") or ():
            old_fid = fact["fact_id"]
            fid = old_fid
            if fid in existing_fids:
                new_fid = f"{fid}__{enrich_work_id[:12]}"
                cnt = 1
                while new_fid in existing_fids:
                    cnt += 1
                    new_fid = f"{fid}__{enrich_work_id[:12]}_{cnt}"
                fid = new_fid
            fid_remap[old_fid] = fid
            remapped_ev = [ev_remap.get(x, x) for x in fact["evidence_ids"]]
            dst_bucket["facts"].append({**fact, "fact_id": fid, "evidence_ids": remapped_ev})
            dst_bucket["status"] = "observed"
            existing_fids.add(fid)
            origins[fid] = enrich_work_id

    for enrich_rec in enrichment_recs:
        plan = record_identity_fn(enrich_rec)["workpaper_enrichment"]
        targeted = {t["element"] for t in plan["targets"]}
        e_data = enrich_rec.workpaper.model_dump(mode="json")
        ev_remap: dict[str, str] = {}
        fid_remap: dict[str, str] = {}
        for ev in e_data["evidence"]:
            eid = ev["evidence_id"]
            if eid in ev_by_id and ev_by_id[eid] != ev:
                new_eid = f"{eid}__{enrich_rec.work_id[:12]}"
                suffix = 1
                while new_eid in ev_by_id:
                    suffix += 1
                    new_eid = f"{eid}__{enrich_rec.work_id[:12]}_{suffix}"
                ev_remap[eid] = new_eid
                ev = {**ev, "evidence_id": new_eid}
            ev_by_id.setdefault(ev["evidence_id"], ev)
        for sec in e_data["reading_scope"]["sections"]:
            if sec["section_id"] not in existing_sec_ids:
                payload["reading_scope"]["sections"].append(sec)
                existing_sec_ids.add(sec["section_id"])
        for elem_name, elem_data in e_data["elements"].items():
            if elem_name not in targeted:
                continue
            _merge_bucket_facts(
                elem_data,
                payload["elements"][elem_name],
                ev_remap=ev_remap,
                fid_remap=fid_remap,
                enrich_work_id=enrich_rec.work_id,
            )
        if isinstance(e_data.get("supply_chain"), Mapping):
            payload.setdefault("supply_chain", {})
            for sc_name, sc_data in e_data["supply_chain"].items():
                if sc_name not in targeted and f"supply_chain.{sc_name}" not in targeted:
                    continue
                if sc_name not in payload["supply_chain"]:
                    payload["supply_chain"][sc_name] = {"status": "unclear", "facts": [], "limitations": []}
                _merge_bucket_facts(
                    sc_data,
                    payload["supply_chain"][sc_name],
                    ev_remap=ev_remap,
                    fid_remap=fid_remap,
                    enrich_work_id=enrich_rec.work_id,
                )
        if isinstance(e_data.get("company_features"), Mapping) and (
            "company_features" in targeted or any(t.startswith("company_features") for t in targeted)
        ):
            payload.setdefault("company_features", {"status": "unclear", "facts": [], "limitations": []})
            _merge_bucket_facts(
                e_data["company_features"],
                payload["company_features"],
                ev_remap=ev_remap,
                fid_remap=fid_remap,
                enrich_work_id=enrich_rec.work_id,
            )
        # Preserve enrichment checked_fact_ids / checked_fact_hashes & UseReview decisions.
        e_qr = e_data.get("quality_review") or {}
        e_hashes = e_qr.get("checked_fact_hashes") or {}
        for old_fid, new_fid in fid_remap.items():
            if old_fid in (e_qr.get("checked_fact_ids") or ()) and new_fid not in merged_checked_ids:
                merged_checked_ids.append(new_fid)
            if old_fid in e_hashes:
                merged_checked_hashes[new_fid] = e_hashes[old_fid]
        e_ur = e_data.get("use_review") or {}
        for dec in e_ur.get("decisions") or ():
            old_fid = dec["fact_id"]
            if old_fid not in fid_remap:
                continue
            new_fid = fid_remap[old_fid]
            if new_fid in existing_use_fids:
                continue
            new_dec = {
                **dec,
                "fact_id": new_fid,
                "evidence_ids": [ev_remap.get(x, x) for x in dec.get("evidence_ids") or ()],
            }
            merged_use_decisions.append(new_dec)
            existing_use_fids.add(new_fid)

    payload["evidence"] = list(ev_by_id.values())
    all_sids = [s["section_id"] for s in payload["reading_scope"]["sections"]]
    all_pages = sorted(
        {
            sp["page"]
            for e in payload["evidence"]
            if e.get("evidence_source_kind") != "correction_addendum"
            for sp in e["source_spans"]
        }
    )
    if payload.get("generation"):
        payload["generation"]["extraction"]["section_ids"] = all_sids
        payload["generation"]["extraction"]["physical_pages"] = all_pages
        if payload["generation"].get("extraction_phases"):
            for phase in payload["generation"]["extraction_phases"]:
                phase["section_ids"] = all_sids
                phase["physical_pages"] = all_pages
    if payload.get("quality_review"):
        payload["quality_review"]["checked_fact_ids"] = merged_checked_ids
        payload["quality_review"]["checked_fact_hashes"] = merged_checked_hashes
        # Align macro/single-call review attribution to merged scope and shards to merged pages.
        for call in payload["quality_review"].get("calls") or ():
            rid = str(call.get("request_id") or "")
            if call.get("purpose") == "review_profile_workpaper":
                if rid.endswith(":workpaper:review:macro") or ":workpaper:review:shard-" not in rid:
                    call["section_ids"] = all_sids
                    call["physical_pages"] = all_pages
                else:
                    call["physical_pages"] = sorted(set(call.get("physical_pages") or ()) | set(all_pages))
    if merged_use_decisions:
        ur_base = payload.get("use_review") or next(
            (r.workpaper.use_review.model_dump(mode="json") for r in enrichment_recs if r.workpaper.use_review),
            None,
        )
        if ur_base is not None:
            payload["use_review"] = {**ur_base, "decisions": merged_use_decisions}
    # Recompute fact_sha256 for any remapped fact_id/evidence_id in merged UseReview decisions.
    temp_paper = CompanyProfileWorkpaper.model_validate(
        {k: v for k, v in payload.items() if k != "use_review"}
    )
    if payload.get("use_review"):
        from .workpaper_schema import workpaper_fact_hash as _fact_hash

        all_merged_facts = {
            f.fact_id: f for elem in workpaper_elements(temp_paper).values() for f in elem.facts
        }
        rebound_decs = []
        for dec in payload["use_review"].get("decisions") or ():
            fobj = all_merged_facts.get(dec["fact_id"])
            if fobj is None:
                continue
            rebound_decs.append({**dec, "fact_sha256": _fact_hash(fobj), "evidence_ids": list(fobj.evidence_ids)})
        if rebound_decs:
            payload["use_review"]["decisions"] = rebound_decs
            payload["use_review"].pop("gap_decisions", None)
        else:
            payload.pop("use_review", None)
    if payload.get("quality_review") and payload["quality_review"].get("checked_fact_hashes"):
        from .workpaper_schema import workpaper_fact_hash as _fact_hash

        all_merged_facts = {
            f.fact_id: f for elem in workpaper_elements(temp_paper).values() for f in elem.facts
        }
        rebound_hashes = {
            fid: _fact_hash(all_merged_facts[fid])
            for fid in payload["quality_review"]["checked_fact_hashes"]
            if fid in all_merged_facts
        }
        payload["quality_review"]["checked_fact_hashes"] = rebound_hashes
    consolidated = CompanyProfileWorkpaper.model_validate(payload)
    return ConsolidatedPriorSnapshot(
        paper=consolidated,
        primary_work_id=primary_rec.work_id,
        absorbed_predecessor_work_ids=absorbed,
        prior_record=primary_rec,
        fact_origins=origins,
    )


def discover_correction_notices(
    research_db: Path | None,
    instrument_id: str,
    fiscal_year: int,
    *,
    full_replacement_published_at: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return ``(absorbed_companion_notices, standalone_notices)`` for ``(instrument, fy)``."""
    if research_db is None or not research_db.is_file():
        return [], []
    rep_date_str = parse_shanghai_date(full_replacement_published_at)
    rep_date = date.fromisoformat(rep_date_str) if rep_date_str else None
    absorbed: list[dict[str, Any]] = []
    standalone: list[dict[str, Any]] = []
    try:
        with contextlib.closing(_open_ro(research_db)) as conn:
            if not _table_exists(conn, "official_announcements"):
                return [], []
            has_att = _table_exists(conn, "official_announcement_attachments")
            has_ver = _table_exists(conn, "official_attachment_versions")
            has_blob = _table_exists(conn, "official_document_blobs")
            title_filter = (
                "(a.title LIKE '%更正公告%' OR a.title LIKE '%补充公告%'"
                " OR a.title LIKE '%修订公告%' OR a.title LIKE '%修订说明%'"
                " OR a.title LIKE '%更正说明%' OR a.title LIKE '%更正%公告%')"
            )
            if has_att and has_ver and has_blob:
                sql = (
                    "SELECT a.announcement_id, a.source_announcement_id, a.title, a.published_at,"
                    "       t.attachment_id, t.metadata_json AS att_meta,"
                    "       COALESCE(av.content_hash, json_extract(t.metadata_json, '$.content_hash')) AS att_hash,"
                    "       b.canonical_path"
                    " FROM official_announcements a"
                    " LEFT JOIN official_announcement_attachments t ON t.announcement_id = a.announcement_id"
                    " LEFT JOIN official_attachment_versions av ON av.attachment_id = t.attachment_id"
                    " LEFT JOIN official_document_blobs b ON b.content_hash = COALESCE(av.content_hash, json_extract(t.metadata_json, '$.content_hash'))"
                    " WHERE a.instrument_id = ?"
                    f"   AND {title_filter}"
                    " ORDER BY a.published_at ASC"
                )
            elif has_att and has_blob:
                sql = (
                    "SELECT a.announcement_id, a.source_announcement_id, a.title, a.published_at,"
                    "       t.attachment_id, t.metadata_json AS att_meta,"
                    "       json_extract(t.metadata_json, '$.content_hash') AS att_hash,"
                    "       b.canonical_path"
                    " FROM official_announcements a"
                    " LEFT JOIN official_announcement_attachments t ON t.announcement_id = a.announcement_id"
                    " LEFT JOIN official_document_blobs b ON b.content_hash = json_extract(t.metadata_json, '$.content_hash')"
                    " WHERE a.instrument_id = ?"
                    f"   AND {title_filter}"
                    " ORDER BY a.published_at ASC"
                )
            else:
                sql = (
                    "SELECT a.announcement_id, a.source_announcement_id, a.title, a.published_at,"
                    "       NULL AS attachment_id, NULL AS att_hash, NULL AS canonical_path"
                    " FROM official_announcements a"
                    " WHERE a.instrument_id = ?"
                    f"   AND {title_filter}"
                    " ORDER BY a.published_at ASC"
                )
            seen_ann: set[str] = set()
            for row in conn.execute(sql, (instrument_id.upper(),)):
                ann_id = str(row["announcement_id"] or "")
                title = str(row["title"] or "")
                if ann_id in seen_ann or not _CORRECTION_NOTICE_TITLE_RE.search(title):
                    continue
                if str(fiscal_year) not in title:
                    continue
                seen_ann.add(ann_id)
                n_date_str = parse_shanghai_date(row["published_at"])
                n_date = date.fromisoformat(n_date_str) if n_date_str else None
                entry = {
                    "announcement_id": ann_id,
                    "source_announcement_id": str(row["source_announcement_id"] or ""),
                    "attachment_id": row["attachment_id"],
                    "content_hash": str(row["att_hash"] or "").strip() or None,
                    "canonical_path": str(row["canonical_path"] or "").strip() or None,
                    "title": title,
                    "published_at": str(row["published_at"] or ""),
                    "published_date": n_date_str,
                }
                if rep_date is not None and n_date is not None and rep_date >= (n_date - timedelta(days=1)):
                    entry["status"] = "companion_notice_absorbed_by_full_revision"
                    absorbed.append(entry)
                else:
                    entry["status"] = "standalone_correction_notice"
                    standalone.append(entry)
    except sqlite3.Error:
        return [], []
    return absorbed, standalone


def screen_correction_notice_impact(
    notice_text: str | None,
    *,
    local_pdf_exists: bool,
) -> dict[str, Any]:
    """Deterministically screen whether a standalone S4b correction notice touches profile facts."""
    if not local_pdf_exists or not (notice_text or "").strip():
        return {"disposition": "pending_pdf_acquisition", "matched_markers": [], "reason": "local_pdf_unavailable"}
    compact = _normalize_text(notice_text or "")
    impact_hits = [m for m in PROFILE_IMPACT_MARKERS if m in compact]
    boilerplate_hits = [m for m in NON_PROFILE_BOILERPLATE_MARKERS if m in compact]
    if impact_hits:
        return {
            "disposition": "impact_confirmed",
            "matched_markers": impact_hits,
            "boilerplate_markers": boilerplate_hits,
            "reason": "correction_notice_contains_profile_impact_markers",
        }
    return {
        "disposition": "no_profile_impact",
        "matched_markers": [],
        "boilerplate_markers": boilerplate_hits,
        "reason": "non_profile_boilerplate_only",
    }


def _slice_section_text(section: Any, pages_by_no: Mapping[int, str]) -> str:
    parts: list[str] = []
    for pno in range(int(section.start_page), int(section.end_page) + 1):
        text = pages_by_no.get(pno, "")
        if not text:
            continue
        start = int(section.start_offset) if pno == int(section.start_page) else 0
        end = int(section.end_offset) if pno == int(section.end_page) else len(text)
        parts.append(text[start:end])
    return "".join(parts)


def extract_native_and_layout_pages_for_revision(
    pdf_path: Path,
    *,
    sel_pages: Sequence[int] = (),
    target_sections: Sequence[Any] = (),
    preserve_note_markers: bool = False,
    prior_page_count: int | None = None,
) -> list[dict[str, Any]]:
    """Extract plain pages and apply layout extraction to mapped target sections."""
    from pypdf import PdfReader

    from .workpaper_sections import extract_selected_layout
    from research.document_processing.pdf import extract_selected_native_pages

    raw = pdf_path.read_bytes()
    n = len(PdfReader(str(pdf_path)).pages)
    res = extract_selected_native_pages(raw, target_pages=list(range(1, n + 1)), extraction_mode="plain")
    native = [{"page": p.page_number, "text": p.text} for p in res.pages]
    by_no = {p["page"]: dict(p) for p in native}

    layout_targets: set[int] = set()
    if target_sections:
        new_secs = {_normalize_title_key(s.section_path): s for s in index_sections(native)}
        for old_sec in target_sections:
            nsec = new_secs.get(_normalize_title_key(old_sec.section_path))
            if nsec is not None:
                layout_targets.update(range(int(nsec.start_page), int(nsec.end_page) + 1))
        if prior_page_count is not None and sel_pages:
            delta = n - int(prior_page_count)
            for sp in sel_pages:
                for off in range(min(0, delta) - 1, max(0, delta) + 2):
                    cand = int(sp) + off
                    if 1 <= cand <= n:
                        layout_targets.add(cand)
    else:
        layout_targets.update(int(p) for p in sel_pages)

    valid_sel = sorted(p for p in layout_targets if p in by_no)
    if valid_sel:
        with contextlib.suppress(ValueError):
            for lp in extract_selected_layout(
                raw, valid_sel, native_pages=native, preserve_note_markers=preserve_note_markers
            ):
                by_no[lp["page"]] = dict(lp)
    return [by_no[k] for k in sorted(by_no)]


def load_index_reviewed_by_fy(
    read_index: Any,
    *,
    wanted: set[str] | None = None,
) -> tuple[dict[tuple[str, int], set[str]], dict[tuple[str, int], list[str]]]:
    """Return ``(versions_by_inst_fy, filenames_by_inst_fy)`` from SQLite only (zero JSON reads)."""
    versions: dict[tuple[str, int], set[str]] = {}
    filenames: dict[tuple[str, int], list[str]] = {}
    if not read_index.db_path.exists():
        return versions, filenames
    conn = read_index._connect(read_index.db_path, wal=False, readonly=True)
    try:
        base_sql = (
            "SELECT instrument_id, fiscal_year, document_version, filename FROM record_files"
            " WHERE parse_status = 'valid_header'"
            "   AND review_status IN ('completed', 'completed_with_open_findings')"
            "   AND instrument_id IS NOT NULL AND fiscal_year IS NOT NULL AND document_version IS NOT NULL"
        )
        if wanted:
            placeholders = ",".join("?" for _ in wanted)
            rows = conn.execute(f"{base_sql} AND instrument_id IN ({placeholders})", tuple(sorted(wanted))).fetchall()
        else:
            rows = conn.execute(base_sql).fetchall()
    finally:
        conn.close()
    for row in rows:
        inst = str(row["instrument_id"] or "").strip().upper()
        ver = str(row["document_version"] or "").strip()
        if not inst or not ver:
            continue
        key = (inst, int(row["fiscal_year"]))
        versions.setdefault(key, set()).add(ver)
        fname = str(row["filename"] or "").strip()
        if fname:
            filenames.setdefault(key, []).append(fname)
    return versions, filenames


def load_applied_addendum_keys(
    output_root: Path,
    key: tuple[str, int],
    filenames: Sequence[str],
    cache: dict[tuple[str, int], set[str]],
) -> set[str]:
    """Lazily inspect JSON files ONLY when a standalone notice is discovered for ``key``."""
    import json

    if key in cache:
        return cache[key]
    from .record_models import COMMON_CORE_STORAGE_NAMESPACE

    ns_dir = output_root / COMMON_CORE_STORAGE_NAMESPACE
    found: set[str] = set()
    for fname in filenames:
        fpath = ns_dir / fname
        if not fpath.is_file():
            continue
        try:
            raw = json.loads(fpath.read_text(encoding="utf-8"))
            wp_add = (raw.get("workpaper") or {}).get("addendum_sources") or ()
            proc_add = (
                ((raw.get("execution") or {}).get("input_identity") or {})
                .get("processing_identity") or {}
            ).get("addendum_sources") or ()
            for src in (*wp_add, *proc_add):
                if isinstance(src, Mapping):
                    if src.get("announcement_id"):
                        found.add(str(src["announcement_id"]))
                    if src.get("content_hash"):
                        found.add(str(src["content_hash"]))
        except (OSError, ValueError):
            pass
    cache[key] = found
    return found


def plan_same_year_revision(
    consolidated: ConsolidatedPriorSnapshot,
    *,
    prior_pages: Sequence[Mapping[str, Any]],
    new_pages: Sequence[Mapping[str, Any]],
    new_document_version: str,
    fiscal_year: int,
    ocr_recovered: bool = False,
    companion_notices_absorbed: Sequence[Mapping[str, Any]] = (),
    skipped_intermediate_versions: Sequence[str] = (),
    asset_decision_id: str | None = None,
) -> RevisionPlan:
    """Plan ``R0 / R1 / F1`` deterministically from prior vs replacement PDFs (0 LLM)."""
    paper = consolidated.paper
    inst = paper.report.instrument_id
    all_facts = [
        (elem_name, fact)
        for elem_name, elem in workpaper_elements(paper).items()
        for fact in elem.facts
    ]
    all_fids = tuple(f.fact_id for _, f in all_facts)
    pre_provenance = {
        "prior_work_id": consolidated.primary_work_id,
        "prior_document_version": paper.report.document_version,
        "prior_reading_scope": paper.reading_scope.model_dump(mode="json"),
        "prior_generation_calls": (
            [paper.generation.extraction.model_dump(mode="json")]
            if paper.generation is not None
            else []
        ),
        "prior_review_calls": (
            [c.model_dump(mode="json") for c in paper.quality_review.calls]
            if paper.quality_review is not None
            else []
        ),
    }

    if is_ocr_revision(new_pages, ocr_recovered=ocr_recovered):
        return RevisionPlan(
            instrument_id=inst,
            fiscal_year=fiscal_year,
            recommended_mode="F1",
            revision_diff_scope="broad_restatement",
            r0_blocked_reason="ocr_scan_revision",
            affected_fact_ids=all_fids,
            affected_ratio=1.0 if all_fids else 0.0,
            companion_notices_absorbed=tuple(dict(n) for n in companion_notices_absorbed),
            skipped_intermediate_versions=tuple(skipped_intermediate_versions),
            asset_decision_id=asset_decision_id,
            pre_reanchor_provenance=pre_provenance,
        )

    prior_by_page = _page_text_map(prior_pages)
    new_by_page = _page_text_map(new_pages)
    prior_secs = index_sections(prior_pages)
    new_secs = index_sections(new_pages)
    new_by_title = {_normalize_title_key(s.section_path): s for s in new_secs}
    prior_by_title = {_normalize_title_key(s.section_path): s for s in prior_secs}

    # Check unread new headings for high-risk restatement markers.
    read_title_keys = {_normalize_title_key(s.section_path) for s in paper.reading_scope.sections}
    unread_restatement: list[str] = []
    for sec in new_secs:
        tkey = _normalize_title_key(sec.section_path)
        if tkey in read_title_keys:
            continue
        if tkey not in prior_by_title:
            title_text = " / ".join(sec.section_path)
            if any(marker in title_text for marker in RESTATEMENT_HEADING_MARKERS):
                unread_restatement.append(title_text)

    # If any absorbed companion notice carries local text with confirmed profile impact, block R0.
    companion_profile_impact = any(
        bool(str(n.get("text") or "").strip())
        and screen_correction_notice_impact(str(n.get("text")), local_pdf_exists=True)["disposition"]
        == "impact_confirmed"
        for n in companion_notices_absorbed
    )

    changed_sids: list[str] = []
    sec_id_map: dict[str, str] = {}
    reanchored_secs: list[WorkpaperSection] = []
    for old_sec in paper.reading_scope.sections:
        tkey = _normalize_title_key(old_sec.section_path)
        p_idx = prior_by_title.get(tkey)
        n_idx = new_by_title.get(tkey)
        if p_idx is None or n_idx is None:
            old_txt = _normalize_section_text(
                "".join(prior_by_page.get(p, "") for p in range(old_sec.start_page, old_sec.end_page + 1))
            )
            if n_idx is not None:
                new_txt = _normalize_section_text(_slice_section_text(n_idx, new_by_page))
                sec_id_map[old_sec.section_id] = n_idx.section_id
                reanchored_secs.append(
                    old_sec.model_copy(update={"start_page": n_idx.start_page, "end_page": n_idx.end_page})
                )
            else:
                new_txt = ""
                reanchored_secs.append(old_sec)
            if old_txt != new_txt:
                changed_sids.append(old_sec.section_id)
            continue
        sec_id_map[old_sec.section_id] = n_idx.section_id
        reanchored_secs.append(
            old_sec.model_copy(update={"start_page": n_idx.start_page, "end_page": n_idx.end_page})
        )
        old_norm = _normalize_section_text(_slice_section_text(p_idx, prior_by_page))
        new_norm = _normalize_section_text(_slice_section_text(n_idx, new_by_page))
        if old_norm != new_norm:
            changed_sids.append(old_sec.section_id)

    partial_ev, reanchor_failures = reanchor_evidence_spans(
        paper.evidence,
        new_pages,
        new_document_version=new_document_version,
        prior_pages=prior_pages,
        return_partial=True,
    )
    reanchored_ev = None if reanchor_failures else partial_ev
    reanchored_by_id = {e.evidence_id: e for e in (partial_ev or ())}

    failed_eids = {f["evidence_id"] for f in reanchor_failures}
    changed_paths = {
        _normalize_title_key(s.section_path)
        for s in paper.reading_scope.sections
        if s.section_id in set(changed_sids)
    }
    ev_by_id = {e.evidence_id: e for e in paper.evidence}
    affected: list[str] = []
    unaffected: list[str] = []
    for elem_name, fact in all_facts:
        hit_fail = any(eid in failed_eids for eid in fact.evidence_ids)
        hit_changed_page = False
        for eid in fact.evidence_ids:
            old_ev = ev_by_id.get(eid)
            if old_ev is None or _normalize_title_key(old_ev.section_path) not in changed_paths:
                continue
            new_ev = reanchored_by_id.get(eid)
            if new_ev is None or len(old_ev.source_spans) != len(new_ev.source_spans):
                hit_changed_page = True
                break
            for old_sp, new_sp in zip(old_ev.source_spans, new_ev.source_spans):
                old_pn = _normalize_section_text(prior_by_page.get(old_sp.page, ""))
                new_pn = _normalize_section_text(new_by_page.get(new_sp.page, ""))
                if old_pn != new_pn:
                    hit_changed_page = True
                    break
            if hit_changed_page:
                break
        if hit_fail or hit_changed_page:
            affected.append(fact.fact_id)
        else:
            unaffected.append(fact.fact_id)

    affected_ratio = (len(affected) / len(all_facts)) if all_facts else 0.0
    if (
        not changed_sids
        and not reanchor_failures
        and not unread_restatement
        and not companion_profile_impact
        and reanchored_ev is not None
    ):
        return RevisionPlan(
            instrument_id=inst,
            fiscal_year=fiscal_year,
            recommended_mode="R0",
            revision_diff_scope="outside_reading_scope",
            changed_section_ids=(),
            affected_fact_ids=(),
            unaffected_fact_ids=all_fids,
            affected_ratio=0.0,
            reanchored_evidence=reanchored_ev,
            partial_reanchored_evidence=tuple(partial_ev or ()),
            reanchored_sections=tuple(reanchored_secs),
            section_id_map=sec_id_map,
            companion_notices_absorbed=tuple(dict(n) for n in companion_notices_absorbed),
            skipped_intermediate_versions=tuple(skipped_intermediate_versions),
            asset_decision_id=asset_decision_id,
            pre_reanchor_provenance=pre_provenance,
        )

    blocked_reason = (
        "companion_notice_indicates_profile_impact"
        if companion_profile_impact and not changed_sids and not reanchor_failures and not unread_restatement
        else "unread_restatement_heading"
        if unread_restatement and not changed_sids and not reanchor_failures
        else "span_reanchor_failed"
        if reanchor_failures and not changed_sids
        else "read_section_text_changed"
    )
    if affected_ratio > _MAX_R1_AFFECTED_RATIO:
        return RevisionPlan(
            instrument_id=inst,
            fiscal_year=fiscal_year,
            recommended_mode="F1",
            revision_diff_scope="broad_restatement",
            r0_blocked_reason=blocked_reason,
            changed_section_ids=tuple(changed_sids),
            affected_fact_ids=tuple(affected),
            unaffected_fact_ids=tuple(unaffected),
            affected_ratio=round(affected_ratio, 4),
            unread_restatement_headings=tuple(unread_restatement),
            reanchored_evidence=reanchored_ev,
            partial_reanchored_evidence=tuple(partial_ev or ()),
            reanchored_sections=tuple(reanchored_secs),
            reanchor_failures=tuple(reanchor_failures),
            section_id_map=sec_id_map,
            companion_notices_absorbed=tuple(dict(n) for n in companion_notices_absorbed),
            skipped_intermediate_versions=tuple(skipped_intermediate_versions),
            asset_decision_id=asset_decision_id,
            pre_reanchor_provenance=pre_provenance,
        )

    return RevisionPlan(
        instrument_id=inst,
        fiscal_year=fiscal_year,
        recommended_mode="R1",
        revision_diff_scope="targeted_sections",
        r0_blocked_reason=blocked_reason,
        changed_section_ids=tuple(changed_sids),
        affected_fact_ids=tuple(affected),
        unaffected_fact_ids=tuple(unaffected),
        affected_ratio=round(affected_ratio, 4),
        unread_restatement_headings=tuple(unread_restatement),
        reanchored_evidence=reanchored_ev,
        partial_reanchored_evidence=tuple(partial_ev or ()),
        reanchored_sections=tuple(reanchored_secs),
        reanchor_failures=tuple(reanchor_failures),
        section_id_map=sec_id_map,
        companion_notices_absorbed=tuple(dict(n) for n in companion_notices_absorbed),
        skipped_intermediate_versions=tuple(skipped_intermediate_versions),
        asset_decision_id=asset_decision_id,
        pre_reanchor_provenance=pre_provenance,
    )


def anchor_new_evidence_dict(
    raw_ev: Mapping[str, Any],
    pages_by_num: Mapping[int, str],
    *,
    default_doc_version: str | None = None,
) -> dict[str, Any]:
    """Locally fill exact ``start``/``end`` offsets when LLM returns verbatim ``quote`` only."""
    ev_dict = dict(raw_ev)
    if not ev_dict.get("document_version") and default_doc_version:
        ev_dict["document_version"] = default_doc_version
    if not ev_dict.get("section_path"):
        ev_dict["section_path"] = ["修订摘录"]
    raw_spans = ev_dict.get("source_spans") or ()
    anchored_spans: list[dict[str, Any]] = []
    for sp in raw_spans:
        sd = dict(sp)
        pno, quote = sd.get("page"), sd.get("quote")
        if isinstance(pno, int) and pno in pages_by_num and isinstance(quote, str) and quote:
            ptxt = pages_by_num[pno]
            st, en = sd.get("start"), sd.get("end")
            if not (isinstance(st, int) and isinstance(en, int) and 0 <= st < en and ptxt[st:en] == quote):
                idx = ptxt.find(quote)
                if idx >= 0:
                    sd["start"], sd["end"] = idx, idx + len(quote)
        anchored_spans.append(sd)
    if raw_spans:
        ev_dict["source_spans"] = anchored_spans
    if not ev_dict.get("physical_pages") and anchored_spans:
        ev_dict["physical_pages"] = sorted({int(s["page"]) for s in anchored_spans if isinstance(s.get("page"), int)})
    return ev_dict


def bounded_source_pages(
    pages: Sequence[Mapping[str, Any]],
    target_pages: set[int],
    *,
    priority_pages: set[int] | None = None,
    max_pages: int = 25,
    max_chars: int = 80_000,
) -> list[dict[str, Any]]:
    """Select bounded ``[{page, text}]`` slice around ``target_pages`` (prioritizing failed/affected pages)."""
    prio = priority_pages or set()
    all_wanted = target_pages | prio
    if all_wanted:
        prio_picked = [p for p in pages if int(p.get("page", p.get("page_number", 0))) in prio]
        rest_picked = [p for p in pages if int(p.get("page", p.get("page_number", 0))) in (target_pages - prio)]
        picked = sorted((prio_picked + rest_picked)[:max_pages], key=lambda p: int(p.get("page", p.get("page_number", 0))))
    else:
        picked = list(pages[:10])
    out: list[dict[str, Any]] = []
    used = 0
    for p in picked:
        txt = str(p.get("text") or "")
        rem = max_chars - used
        if rem <= 0:
            break
        chunk = txt[:rem]
        out.append({"page": int(p.get("page", p.get("page_number", 0))), "text": chunk})
        used += len(chunk)
    return out
