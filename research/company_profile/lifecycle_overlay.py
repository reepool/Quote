"""Read-only five-dimensional orthogonal freshness, risk, and lifecycle overlay.

Jointly inspects local ``quotes.db`` and ``research.db`` (strictly ``mode=ro``
with ``PRAGMA query_only=ON``) plus the caller's profile snapshot metadata.
Enforces:
- Statutory IPO disclosure obligation guard (``listed_date <= "{target_fy}-12-31"``)
- A+H ``effective_annual_reports(local_valid)`` precedence over ``incomplete``
- Strict PIT ``as_of`` masking (future delistings/reports/notices excluded)
- Orthogonal composition of freshness, late_filing, listing_risk, lifecycle, audit
"""

from __future__ import annotations

import contextlib
import logging
import re
import sqlite3
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from utils.date_utils import get_shanghai_time

from .logical_view import parse_shanghai_date, validate_as_of_date

logger = logging.getLogger("research.company_profile.lifecycle_overlay")

_CHUNK_SIZE = 500
_FY_TITLE_RE = re.compile(r"(20\d{2})\s*年?\s*年度报告")
_CORRECTION_NOTICE_RE = re.compile(r"(?:更正|补充)公告")
_NON_STANDARD_AUDIT_OPINIONS = frozenset(
    {
        "unqualified_with_emphasis",
        "unqualified_with_going_concern",
        "qualified",
        "adverse",
        "disclaimer",
    }
)
VALID_FRESHNESS_STATUSES = frozenset(
    {
        "current",
        "awaiting_statutory_filing",
        "newly_listed_not_applicable",
        "stale_overdue_missing_annual_report",
        "stale_delayed_or_unfiled",
        "stale_withdrawn_without_replacement",
        "stale_ambiguous_asset",
        "pending_revision_update",
        "no_annual_report_record",
    }
)
VALID_LISTING_RISK_STATUSES = frozenset(
    {
        "normal",
        "st_warning",
        "star_st_delisting_risk",
        "delisting_period",
        "delisted",
        "unknown",
    }
)
VALID_AUDIT_OPINION_TYPES = frozenset(
    {
        "unqualified",
        "unqualified_with_emphasis",
        "unqualified_with_going_concern",
        "qualified",
        "adverse",
        "disclaimer",
        "unknown",
    }
)


def resolve_domain_db_paths(
    output_root: str | Path | None = None,
    *,
    db_dir: str | Path | None = None,
    quotes_db: str | Path | None = None,
    research_db: str | Path | None = None,
    financials_db: str | Path | None = None,
    use_default_config_dbs: bool = False,
) -> tuple[Path | None, Path | None, Path | None]:
    """Resolve ``(quotes_db, research_db, financials_db)`` without hardcoded DB paths.

    Matches ``_CompanyProfileReadIndex`` isolation semantics: isolated roots
    outside ``.../data/research/...`` do NOT silently fall back to production
    databases unless ``db_dir``/explicit paths or ``use_default_config_dbs=True``
    are supplied.
    """
    base_dir: Path | None = None
    if db_dir is not None and str(db_dir).strip():
        base_dir = Path(db_dir).expanduser()
    elif output_root is not None:
        resolved_parent = Path(output_root).resolve().parent
        if resolved_parent.parts[-2:] == ("data", "research"):
            base_dir = resolved_parent.parent

    def _pick(explicit: str | Path | None, filename: str, domain: str) -> Path | None:
        if explicit is not None and str(explicit).strip():
            return Path(explicit).expanduser()
        if base_dir is not None:
            return base_dir / filename
        if not use_default_config_dbs:
            return None
        try:
            from utils.config_manager import UnifiedConfigManager

            cfg_path = UnifiedConfigManager().get_database_path(domain)
            return Path(cfg_path) if cfg_path else None
        except (OSError, ValueError, RuntimeError):
            return None

    return (
        _pick(quotes_db, "quotes.db", "quotes"),
        _pick(research_db, "research.db", "research"),
        _pick(financials_db, "financials.db", "financials"),
    )


def _open_ro_sqlite(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
        (table_name,),
    ).fetchone()
    return row is not None


def _table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    if table_name not in {
        "instruments",
        "effective_annual_reports",
        "official_asset_coverage",
        "official_asset_universe_snapshots",
        "official_annual_report_decisions",
        "official_announcements",
    }:
        return set()
    if table_name == "instruments":
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(instruments)")}
    if table_name == "effective_annual_reports":
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(effective_annual_reports)")}
    if table_name == "official_asset_coverage":
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(official_asset_coverage)")}
    if table_name == "official_asset_universe_snapshots":
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(official_asset_universe_snapshots)")}
    if table_name == "official_annual_report_decisions":
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(official_annual_report_decisions)")}
    return {str(r[1]) for r in conn.execute("PRAGMA table_info(official_announcements)")}


def _reference_date_and_expected_fy(as_of: str | None) -> tuple[str, int, str]:
    cutoff = validate_as_of_date(as_of)
    ref_iso = cutoff if cutoff is not None else get_shanghai_time().date().isoformat()
    ref_date = date.fromisoformat(ref_iso)
    expected_fy = ref_date.year - 1
    return ref_iso, expected_fy, f"{expected_fy + 1}-04-30"


def _load_instruments_batch(
    quotes_db: Path | None,
    instrument_ids: Sequence[str],
) -> dict[str, dict[str, Any]]:
    if quotes_db is None or not quotes_db.is_file() or not instrument_ids:
        return {}
    result: dict[str, dict[str, Any]] = {}
    try:
        with contextlib.closing(_open_ro_sqlite(quotes_db)) as conn:
            if not _table_exists(conn, "instruments"):
                return {}
            cols = _table_columns(conn, "instruments")
            has_name = "name" in cols
            has_active = "is_active" in cols
            has_st = "is_st" in cols
            has_status = "status" in cols
            has_listed = "listed_date" in cols
            has_delisted = "delisted_date" in cols
            for start in range(0, len(instrument_ids), _CHUNK_SIZE):
                chunk = list(instrument_ids[start : start + _CHUNK_SIZE])
                ph = ", ".join("?" for _ in chunk)
                sql = (
                    "SELECT instrument_id"
                    + (", name" if has_name else ", '' AS name")
                    + (", is_active" if has_active else ", 1 AS is_active")
                    + (", is_st" if has_st else ", 0 AS is_st")
                    + (", status" if has_status else ", 'active' AS status")
                    + (", listed_date" if has_listed else ", NULL AS listed_date")
                    + (", delisted_date" if has_delisted else ", NULL AS delisted_date")
                    + f" FROM instruments WHERE instrument_id IN ({ph})"
                )
                for row in conn.execute(sql, chunk):
                    code = str(row["instrument_id"]).strip().upper()
                    result[code] = {
                        "name": str(row["name"] or "").strip(),
                        "is_active": int(row["is_active"] if row["is_active"] is not None else 1),
                        "is_st": bool(row["is_st"]),
                        "status": str(row["status"] or "").strip().lower(),
                        "listed_date": parse_shanghai_date(row["listed_date"]),
                        "delisted_date": parse_shanghai_date(row["delisted_date"]),
                    }
    except sqlite3.Error as exc:
        logger.warning("lifecycle_overlay failed reading quotes.db %s: %s", quotes_db, exc)
    return result


def _load_research_batch(
    research_db: Path | None,
    instrument_ids: Sequence[str],
    *,
    as_of: str | None,
    expected_fy: int,
) -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, dict[str, Any]],
    dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, Any]]],
]:
    """Load effective reports, latest coverage, decisions, and correction notices."""
    effective_by_inst: dict[str, list[dict[str, Any]]] = {}
    coverage_by_inst: dict[str, dict[str, Any]] = {}
    decisions_by_inst: dict[str, list[dict[str, Any]]] = {}
    notices_by_inst: dict[str, list[dict[str, Any]]] = {}
    if research_db is None or not research_db.is_file() or not instrument_ids:
        return effective_by_inst, coverage_by_inst, decisions_by_inst, notices_by_inst

    try:
        with contextlib.closing(_open_ro_sqlite(research_db)) as conn:
            if _table_exists(conn, "effective_annual_reports"):
                for start in range(0, len(instrument_ids), _CHUNK_SIZE):
                    chunk = list(instrument_ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    sql = (
                        "SELECT instrument_id, fiscal_year, report_period, content_hash,"
                        " published_at, variant, decision_state, availability,"
                        " is_full_report, visibility_state"
                        " FROM effective_annual_reports"
                        " WHERE visibility_state = 'production'"
                        "   AND document_family = 'annual_report'"
                        "   AND is_full_report = 1"
                        f"   AND instrument_id IN ({ph})"
                        " ORDER BY fiscal_year DESC, published_at DESC"
                    )
                    for row in conn.execute(sql, chunk):
                        pub_date = parse_shanghai_date(row["published_at"])
                        if as_of is not None and (pub_date is None or pub_date > as_of):
                            continue
                        code = str(row["instrument_id"]).strip().upper()
                        effective_by_inst.setdefault(code, []).append(
                            {
                                "fiscal_year": int(row["fiscal_year"]),
                                "report_period": str(row["report_period"] or ""),
                                "content_hash": str(row["content_hash"] or ""),
                                "published_at": str(row["published_at"] or ""),
                                "published_date": pub_date,
                                "variant": str(row["variant"] or "original"),
                                "decision_state": str(row["decision_state"] or ""),
                                "availability": str(row["availability"] or ""),
                            }
                        )

            if _table_exists(conn, "official_asset_coverage"):
                latest_snap: str | None = None
                if _table_exists(conn, "official_asset_universe_snapshots"):
                    if as_of is not None:
                        snap_rows = conn.execute(
                            "SELECT snapshot_id, snapshot_at FROM official_asset_universe_snapshots"
                            " ORDER BY snapshot_at DESC LIMIT 200"
                        ).fetchall()
                        for srow in snap_rows:
                            sdate = parse_shanghai_date(srow["snapshot_at"])
                            if sdate is not None and sdate <= as_of:
                                latest_snap = str(srow["snapshot_id"])
                                break
                    else:
                        srow = conn.execute(
                            "SELECT snapshot_id FROM official_asset_universe_snapshots"
                            " ORDER BY snapshot_at DESC LIMIT 1"
                        ).fetchone()
                        if srow is not None:
                            latest_snap = str(srow["snapshot_id"])
                for start in range(0, len(instrument_ids), _CHUNK_SIZE):
                    chunk = list(instrument_ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    if latest_snap is not None:
                        sql = (
                            "SELECT instrument_id, fiscal_year, expected_fiscal_year, status, as_of"
                            " FROM official_asset_coverage"
                            " WHERE universe_snapshot_id = ?"
                            f"   AND instrument_id IN ({ph})"
                            " ORDER BY CASE WHEN fiscal_year = ? THEN 0"
                            "               WHEN expected_fiscal_year = ? THEN 1"
                            "               ELSE 2 END ASC, as_of DESC"
                        )
                        params: list[Any] = [latest_snap, *chunk, expected_fy, expected_fy]
                    else:
                        sql = (
                            "SELECT instrument_id, fiscal_year, expected_fiscal_year, status, as_of"
                            " FROM official_asset_coverage"
                            f" WHERE instrument_id IN ({ph})"
                            " ORDER BY as_of DESC, last_reconciled_at DESC"
                        )
                        params = list(chunk)
                    for row in conn.execute(sql, params):
                        cov_date = parse_shanghai_date(row["as_of"])
                        if as_of is not None and cov_date is not None and cov_date > as_of:
                            continue
                        code = str(row["instrument_id"]).strip().upper()
                        # Keep the highest-priority row per instrument.
                        if code not in coverage_by_inst:
                            coverage_by_inst[code] = {
                                "fiscal_year": row["fiscal_year"],
                                "expected_fiscal_year": row["expected_fiscal_year"],
                                "status": str(row["status"] or ""),
                                "as_of": str(row["as_of"] or ""),
                            }

            if _table_exists(conn, "official_annual_report_decisions"):
                dec_cols = {
                    str(r[1]) for r in conn.execute("PRAGMA table_info(official_annual_report_decisions)")
                }
                dec_order = (
                    "decision_sequence DESC, rowid DESC"
                    if "decision_sequence" in dec_cols
                    else "rowid DESC"
                )
                for start in range(0, len(instrument_ids), _CHUNK_SIZE):
                    chunk = list(instrument_ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    sql = (
                        "SELECT decision_id, instrument_id, fiscal_year, decision_kind,"
                        " decision_state, replacement_content_hash, activated_at"
                        " FROM official_annual_report_decisions"
                        f" WHERE instrument_id IN ({ph})"
                        f" ORDER BY {dec_order}"
                    )
                    for row in conn.execute(sql, chunk):
                        act_date = parse_shanghai_date(row["activated_at"])
                        if as_of is not None and act_date is not None and act_date > as_of:
                            continue
                        code = str(row["instrument_id"]).strip().upper()
                        decisions_by_inst.setdefault(code, []).append(
                            {
                                "decision_id": str(row["decision_id"] or ""),
                                "fiscal_year": int(row["fiscal_year"]),
                                "decision_kind": str(row["decision_kind"] or ""),
                                "decision_state": str(row["decision_state"] or ""),
                                "replacement_content_hash": str(row["replacement_content_hash"] or ""),
                                "activated_at": str(row["activated_at"] or ""),
                            }
                        )

            if _table_exists(conn, "official_announcements"):
                for start in range(0, len(instrument_ids), _CHUNK_SIZE):
                    chunk = list(instrument_ids[start : start + _CHUNK_SIZE])
                    ph = ", ".join("?" for _ in chunk)
                    sql = (
                        "SELECT announcement_id, source_announcement_id, instrument_id,"
                        " title, published_at, status"
                        " FROM official_announcements"
                        f" WHERE instrument_id IN ({ph})"
                        "   AND (title LIKE '%更正公告%' OR title LIKE '%补充公告%')"
                        " ORDER BY published_at DESC"
                    )
                    for row in conn.execute(sql, chunk):
                        pub_date = parse_shanghai_date(row["published_at"])
                        if as_of is not None and (pub_date is None or pub_date > as_of):
                            continue
                        title = str(row["title"] or "")
                        if not _CORRECTION_NOTICE_RE.search(title):
                            continue
                        fy_match = _FY_TITLE_RE.search(title)
                        code = str(row["instrument_id"]).strip().upper()
                        notices_by_inst.setdefault(code, []).append(
                            {
                                "announcement_id": str(row["announcement_id"] or ""),
                                "source_announcement_id": str(row["source_announcement_id"] or ""),
                                "fiscal_year": int(fy_match.group(1)) if fy_match else None,
                                "title": title,
                                "published_at": str(row["published_at"] or ""),
                                "published_date": pub_date,
                                "status": str(row["status"] or ""),
                            }
                        )
    except sqlite3.Error as exc:
        logger.warning("lifecycle_overlay failed reading research.db %s: %s", research_db, exc)
    return effective_by_inst, coverage_by_inst, decisions_by_inst, notices_by_inst


def load_decision_ids_for_instrument(
    research_db: Path | None,
    instrument_id: str,
    *,
    as_of: str | None = None,
) -> dict[tuple[int, str], str]:
    """Map ``(fiscal_year, content_hash) -> decision_id`` for ``/history`` timelines."""
    if research_db is None or not research_db.is_file():
        return {}
    mapping: dict[tuple[int, str], str] = {}
    try:
        with contextlib.closing(_open_ro_sqlite(research_db)) as conn:
            if not _table_exists(conn, "official_annual_report_decisions"):
                return {}
            rows = conn.execute(
                "SELECT fiscal_year, replacement_content_hash, predecessor_content_hash,"
                " decision_id, activated_at"
                " FROM official_annual_report_decisions"
                " WHERE instrument_id = ?"
                " ORDER BY decision_sequence ASC",
                (instrument_id.upper(),),
            ).fetchall()
            for row in rows:
                act_date = parse_shanghai_date(row["activated_at"])
                if as_of is not None and act_date is not None and act_date > as_of:
                    continue
                fy = int(row["fiscal_year"])
                did = str(row["decision_id"] or "")
                rep_hash = str(row["replacement_content_hash"] or "").strip()
                if rep_hash and did:
                    mapping[(fy, rep_hash)] = did
    except sqlite3.Error as exc:
        logger.warning("lifecycle_overlay failed reading decisions for %s: %s", instrument_id, exc)
    return mapping


def _compute_single_overlay(
    code: str,
    *,
    ref_iso: str,
    expected_fy: int,
    deadline_iso: str,
    as_of: str | None,
    has_research_db: bool,
    master: Mapping[str, Any] | None,
    effective_reports: Sequence[Mapping[str, Any]],
    coverage: Mapping[str, Any] | None,
    decisions: Sequence[Mapping[str, Any]],
    notices: Sequence[Mapping[str, Any]],
    profile_fy: int | None,
    profile_version: str | None,
    audit_opinion_type: str | None,
) -> dict[str, Any]:
    ref_date = date.fromisoformat(ref_iso)
    deadline_date = date.fromisoformat(deadline_iso)
    today_iso = get_shanghai_time().date().isoformat()

    # Dimension 3 & 4: listing_risk_status and profile_lifecycle_state (PIT-masked).
    listed_date: str | None = None
    delisted_date: str | None = None
    is_delisted_now = False
    is_delisting_period = False
    name = ""
    is_st = False
    listing_risk_basis = "current_master_snapshot"
    historical_master_unavailable = False

    if master is not None:
        name = str(master.get("name") or "")
        listed_date = master.get("listed_date")
        raw_delisted = master.get("delisted_date")
        raw_is_active = int(master.get("is_active", 1))
        raw_status = str(master.get("status") or "").lower()
        historical_master_unavailable = as_of is not None and as_of < today_iso
        is_st = bool(master.get("is_st")) or ("ST" in name.upper())

        if historical_master_unavailable:
            listing_risk_basis = "historical_evidence_unavailable"

        if raw_delisted and as_of is not None and raw_delisted > as_of:
            # Future delisting must NEVER leak into a historical PIT view.
            delisted_date = None
            is_delisted_now = False
            is_delisting_period = False
        else:
            delisted_date = raw_delisted
            if raw_delisted and (as_of is None or raw_delisted <= as_of):
                is_delisted_now = True
            elif not historical_master_unavailable and raw_status == "delisted":
                is_delisted_now = True
            elif not historical_master_unavailable and raw_is_active == 0 and as_of is None:
                is_delisted_now = True
            if not is_delisted_now and "退" in name:
                # If a stock currently says "退" but has a future delisted_date, PIT masked above.
                is_delisting_period = True
        if historical_master_unavailable and not is_delisted_now:
            # Current ST/退牌/name/status fields are not historical evidence.
            is_st = False
            is_delisting_period = False
    else:
        listing_risk_basis = "master_unavailable"

    if is_delisted_now:
        profile_lifecycle_state = "frozen_delisted"
        listing_risk_status = "delisted"
        if delisted_date:
            listing_risk_basis = "delisted_date"
    elif is_delisting_period:
        profile_lifecycle_state = "delisting_period"
        listing_risk_status = "delisting_period"
    elif historical_master_unavailable:
        profile_lifecycle_state = "active"
        listing_risk_status = "unknown"
    else:
        profile_lifecycle_state = "active"
        if master is None:
            listing_risk_status = "unknown"
        elif "*ST" in name.upper():
            listing_risk_status = "star_st_delisting_risk"
        elif is_st:
            listing_risk_status = "st_warning"
        else:
            listing_risk_status = "normal"

    # Effective report resolution (strict precedence over coverage.incomplete!).
    local_valid_reports = [
        r for r in effective_reports if r.get("availability") == "local_valid"
    ]
    exp_effective_valid = [r for r in local_valid_reports if r.get("fiscal_year") == expected_fy]
    latest_effective_valid = local_valid_reports[0] if local_valid_reports else None
    latest_available_fy = (
        int(latest_effective_valid["fiscal_year"]) if latest_effective_valid is not None else profile_fy
    )

    # Check withdrawn/ambiguous asset states for check_fy using latest decision only.
    has_exp_dec_or_rep = any(d.get("fiscal_year") == expected_fy for d in decisions) or any(
        r.get("fiscal_year") == expected_fy for r in effective_reports
    )
    check_fy = (
        expected_fy
        if (exp_effective_valid or has_exp_dec_or_rep or not latest_effective_valid)
        else int(latest_effective_valid["fiscal_year"])
    )
    fy_decs = [d for d in decisions if d.get("fiscal_year") == check_fy]
    latest_dec = fy_decs[0] if fy_decs else None
    latest_state = str(latest_dec.get("decision_state") or "") if latest_dec else ""
    latest_kind = str(latest_dec.get("decision_kind") or "") if latest_dec else ""
    fy_reps = [r for r in effective_reports if r.get("fiscal_year") == check_fy]
    has_current_valid_rep = any(
        r.get("decision_state") == "current" and r.get("availability") == "local_valid" for r in fy_reps
    )
    ambiguous_hit = (latest_state == "ambiguous") or any(
        r.get("decision_state") == "ambiguous" for r in fy_reps
    )
    withdrawn_hit = (
        latest_state in {"withdrawn", "withdrawn_without_replacement"}
        or (latest_kind == "withdrawn_without_replacement" and latest_state != "current" and not has_current_valid_rep)
        or any(r.get("decision_state") in {"withdrawn", "withdrawn_without_replacement"} for r in fy_reps)
    )

    # Pending revision check against caller's profile snapshot version.
    pending_revision_update = False
    if profile_version and profile_fy is not None:
        matching_fy_valid = [r for r in local_valid_reports if r.get("fiscal_year") == profile_fy]
        if matching_fy_valid and matching_fy_valid[0].get("content_hash"):
            if matching_fy_valid[0]["content_hash"] != profile_version:
                pending_revision_update = True

    # Dimension 2: late_filing relative to statutory April 30 deadline.
    late_filing = False
    filed_after_deadline_days = 0
    late_target = exp_effective_valid[0] if exp_effective_valid else latest_effective_valid
    if late_target is not None:
        target_fy = int(late_target["fiscal_year"])
        target_deadline = date(target_fy + 1, 4, 30)
        pub_str = late_target.get("published_date")
        if pub_str:
            pub_dt = date.fromisoformat(pub_str)
            if pub_dt > target_deadline:
                late_filing = True
                filed_after_deadline_days = (pub_dt - target_deadline).days

    # Dimension 1: freshness_status with statutory IPO & A+H guards.
    cov_status = str(coverage.get("status") or "") if coverage else None
    ipo_after_fy_end = bool(listed_date and listed_date > f"{expected_fy}-12-31")
    is_stale = False
    overdue_days = 0
    update_blocked_reason: str | None = None
    source_status = "local_valid" if latest_effective_valid is not None else (cov_status or "unknown")

    if withdrawn_hit:
        freshness_status = "stale_withdrawn_without_replacement"
        is_stale = True
        update_blocked_reason = "withdrawn_without_replacement"
        source_status = "withdrawn_without_replacement"
    elif ambiguous_hit:
        freshness_status = "stale_ambiguous_asset"
        is_stale = True
        update_blocked_reason = "effective_asset_ambiguous"
        source_status = "ambiguous"
    elif exp_effective_valid:
        # A+H guard: local_valid full annual report ALWAYS wins over coverage.incomplete.
        source_status = "local_valid"
        if pending_revision_update:
            freshness_status = "pending_revision_update"
            is_stale = True
        else:
            freshness_status = "current"
    elif not has_research_db and profile_fy is not None and profile_fy >= expected_fy:
        # Isolated roots without research.db must not falsely flag present profiles overdue.
        freshness_status = "current"
        is_stale = False
        overdue_days = 0
        source_status = "profile_only_no_research_db"
    elif ipo_after_fy_end:
        # Statutory IPO guard: listed after FY-12-31 => zero filing obligation for expected_fy.
        freshness_status = "newly_listed_not_applicable"
        is_stale = False
        overdue_days = 0
    elif is_delisted_now:
        if profile_fy is not None or latest_effective_valid is not None:
            freshness_status = "current"
        else:
            freshness_status = "no_annual_report_record"
        is_stale = False
    elif ref_date <= deadline_date:
        freshness_status = "awaiting_statutory_filing"
        is_stale = False
    else:
        overdue_days = (ref_date - deadline_date).days
        freshness_status = "stale_overdue_missing_annual_report"
        is_stale = True

    if pending_revision_update and freshness_status == "current":
        freshness_status = "pending_revision_update"
        is_stale = True

    # Dimension 5: audit_opinion_type (orthogonal, never overwrites other dimensions).
    norm_opinion = str(audit_opinion_type or "").strip() or "unknown"
    source_reliability_warning = norm_opinion in _NON_STANDARD_AUDIT_OPINIONS

    disclosure_anomalies: list[dict[str, Any]] = []
    if withdrawn_hit:
        disclosure_anomalies.append({"kind": "withdrawn_without_replacement", "fiscal_year": check_fy})
    if ambiguous_hit:
        disclosure_anomalies.append({"kind": "effective_asset_ambiguous", "fiscal_year": check_fy})

    return {
        "freshness_status": freshness_status,
        "expected_fiscal_year": expected_fy,
        "latest_available_fiscal_year": latest_available_fy,
        "is_stale": is_stale,
        "overdue_days": overdue_days,
        "late_filing": late_filing,
        "filed_after_deadline_days": filed_after_deadline_days,
        "listing_risk_status": listing_risk_status,
        "listing_risk_basis": listing_risk_basis,
        "profile_lifecycle_state": profile_lifecycle_state,
        "listed_date": listed_date,
        "delisted_date": delisted_date,
        "audit_opinion_type": norm_opinion,
        "source_reliability_warning": source_reliability_warning,
        "pending_revision_update": pending_revision_update,
        "update_blocked_reason": update_blocked_reason,
        "source_status": source_status,
        "effective_report_availability": (
            exp_effective_valid[0]["availability"]
            if exp_effective_valid
            else (latest_effective_valid["availability"] if latest_effective_valid else None)
        ),
        "effective_report_decision_state": (
            exp_effective_valid[0]["decision_state"]
            if exp_effective_valid
            else (latest_effective_valid["decision_state"] if latest_effective_valid else None)
        ),
        "coverage_status": cov_status,
        "associated_correction_notices": list(notices),
        "disclosure_anomaly_notices": disclosure_anomalies,
        "as_of": as_of,
    }


def compute_lifecycle_overlays(
    instrument_ids: Sequence[str],
    *,
    output_root: str | Path | None = None,
    as_of: date | str | None = None,
    profile_versions: Mapping[str, tuple[int | None, str | None]] | None = None,
    audit_opinions: Mapping[str, str | None] | None = None,
    db_dir: str | Path | None = None,
    quotes_db: str | Path | None = None,
    research_db: str | Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Compute five-dimensional orthogonal overlays in batch for ``instrument_ids``."""
    unique_ids = list(
        dict.fromkeys(str(item).strip().upper() for item in instrument_ids if str(item).strip())
    )
    if not unique_ids:
        return {}
    cutoff = validate_as_of_date(as_of)
    ref_iso, expected_fy, deadline_iso = _reference_date_and_expected_fy(cutoff)
    q_path, r_path, _ = resolve_domain_db_paths(
        output_root,
        db_dir=db_dir,
        quotes_db=quotes_db,
        research_db=research_db,
    )
    masters = _load_instruments_batch(q_path, unique_ids)
    eff_map, cov_map, dec_map, notice_map = _load_research_batch(
        r_path, unique_ids, as_of=cutoff, expected_fy=expected_fy
    )
    prof_vers = profile_versions or {}
    opinions = audit_opinions or {}

    has_research_db = bool(r_path is not None and r_path.is_file())
    overlays: dict[str, dict[str, Any]] = {}
    for code in unique_ids:
        prof_fy, prof_ver = prof_vers.get(code, (None, None))
        overlays[code] = _compute_single_overlay(
            code,
            ref_iso=ref_iso,
            expected_fy=expected_fy,
            deadline_iso=deadline_iso,
            as_of=cutoff,
            has_research_db=has_research_db,
            master=masters.get(code),
            effective_reports=eff_map.get(code, ()),
            coverage=cov_map.get(code),
            decisions=dec_map.get(code, ()),
            notices=notice_map.get(code, ()),
            profile_fy=prof_fy,
            profile_version=prof_ver,
            audit_opinion_type=opinions.get(code),
        )
    return overlays


def classify_missing_reason(
    *,
    as_of: str | None,
    has_any_profile: bool,
    overlay: Mapping[str, Any] | None,
) -> str:
    """Return a structured reason code for an absent profile in batch queries."""
    if as_of is not None and has_any_profile:
        return "no_profile_published_as_of_date"
    if overlay is not None and overlay.get("freshness_status") == "stale_overdue_missing_annual_report":
        return "overdue_missing_annual_report"
    if as_of is not None:
        return "no_profile_published_as_of_date"
    return "annual_report_profile_not_found"
