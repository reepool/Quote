"""Document classification, frontier repository, checkpoint paths, and shared annual-report asset registration."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from research.announcement_assets import EnsureRequest
from research.announcements import (
    AnnouncementAttachment,
    AnnouncementRecord,
    build_announcement_key,
)
from typing import Any, List, Optional
from utils.date_utils import get_shanghai_time


WORK_SCHEMA_VERSION = "business_profile_work_item.v1"

ASYNC_REPORT_SCHEMA_VERSION = "business_profile_async_production_report.v1"

WORK_STAGES = ("acquire", "parse", "semantic", "verify", "publish")

CLAIMABLE_STATUSES = ("pending", "retry_due")

TERMINAL_STATUSES = (
    "completed",
    "machine_rework",
    "superseded",
    "terminal_failure",
)

FORCE_REPLAYABLE_STATUSES = (*TERMINAL_STATUSES, "retry_due")

AUTOMATIC_DOCUMENT_TYPES = ("annual_report", "annual_report_correction")

BUSINESS_PROFILE_FRONTIER_SCHEMA_VERSION = "business_profile_announcement_frontier.v1"

def _logical_scope_payload(scope: Mapping[str, Any]) -> dict[str, Any]:
    """Return the normalized checkpoint scope dict for resume compatibility."""
    return {
        "instruments": sorted(set(scope.get("instruments") or [])),
        "field_families": sorted(set(scope.get("field_families") or [])),
        "knowledge_cutoff": str(scope.get("knowledge_cutoff") or ""),
        "identities": dict(sorted(dict(scope.get("identities") or {}).items())),
        "promotion_manifest_hashes": dict(
            sorted(dict(scope.get("promotion_manifest_hashes") or {}).items())
        ),
        "rollout_phase": str(scope.get("rollout_phase") or ""),
    }

CHECKPOINT_FILE_PREFIX = "bp-work-"

CHECKPOINT_FILE_SUFFIX = ".json"

def owned_checkpoint_path(
    path: str | Path,
    *,
    checkpoint_root: str | Path,
) -> Path | None:
    """Return a normalized owned checkpoint path, or ``None`` if unsafe."""

    root = Path(checkpoint_root).resolve(strict=False)
    candidate = Path(path).resolve(strict=False)
    if candidate.parent != root:
        return None
    if not candidate.name.startswith(CHECKPOINT_FILE_PREFIX):
        return None
    if candidate.suffix != CHECKPOINT_FILE_SUFFIX:
        return None
    return candidate

def delete_owned_checkpoint_file(
    path: str | Path,
    *,
    checkpoint_root: str | Path,
) -> bool:
    """Delete one validated checkpoint and report whether a file was removed."""

    candidate = owned_checkpoint_path(path, checkpoint_root=checkpoint_root)
    if candidate is None:
        raise ValueError("checkpoint path is outside the owned async checkpoint root")
    if not candidate.exists():
        return False
    if not candidate.is_file():
        raise ValueError("owned checkpoint path is not a regular file")
    candidate.unlink()
    return True

_SPACE_RE = re.compile(r"\s+")

_TAG_RE = re.compile(r"<[^>]+>")

_PERIODIC_REPORT_TITLE_RE = re.compile(
    r"(?P<year>20\d{2})(?:"
    r"年年度报告|年度报告|年年报|年报|年半年度报告|年度半年度报告|年中期报告|年半年报"
    r")"
)

_FULL_REPORT_SUFFIX_RE = re.compile(
    r"^(?:全文|[（(](?:全文|更正后|修订(?:版|稿)?|更新后|更新版|补充后|补充版|补充修订版)[）)])?$"
)

@dataclass(frozen=True)
class BusinessProfileDocumentClassification:
    """Deterministic classification for one disclosure title."""

    document_type: str
    selected: bool
    is_full_report: bool = False
    is_correction: bool = False
    selection_reasons: List[str] = field(default_factory=list)
    exclusion_reason: Optional[str] = None
    profile_event_hints: List[str] = field(default_factory=list)

def normalize_announcement_title(title: str) -> str:
    """Normalize harmless title markup without changing Chinese semantics."""
    text = _TAG_RE.sub("", str(title or ""))
    return _SPACE_RE.sub("", text).strip()

def infer_profile_change_event_hints(title: str) -> List[str]:
    """Return review-only profile-change hints from an announcement title."""
    normalized = normalize_announcement_title(title)
    hints: List[str] = []
    patterns = (
        ("reverse_merger", ("借壳", "重组上市", "重大资产置换")),
        (
            "major_asset_restructuring",
            ("重大资产重组", "发行股份购买资产", "重大资产购买"),
        ),
        (
            "business_disposal",
            ("出售重大资产", "重大资产出售", "出售主营", "剥离主营"),
        ),
        (
            "business_acquisition",
            ("重大收购", "收购控股权", "收购资产", "收购股权"),
        ),
        ("control_change", ("控制权变更", "实际控制人变更", "控股股东变更")),
        (
            "principal_business_change",
            ("主营业务变更", "变更主营业务", "新增主营业务", "拓展第二主业"),
        ),
        ("company_name_change", ("变更公司名称", "公司名称变更", "证券简称变更")),
    )
    for event_type, keywords in patterns:
        if any(keyword in normalized for keyword in keywords):
            hints.append(event_type)
    return hints

def business_profile_document_family(document_type: str) -> str:
    """Return the stable family shared by an original report and corrections."""
    normalized = str(document_type or "").strip()
    return normalized.removesuffix("_correction")

def infer_business_profile_report_period(
    title: str,
    announcement_time: Optional[str],
) -> str:
    """Infer a filing period, falling back to the publication date for events."""
    normalized = normalize_announcement_title(title)
    match = _PERIODIC_REPORT_TITLE_RE.search(normalized)
    if match and (
        "半年度报告" in normalized
        or "中期报告" in normalized
        or "半年报" in normalized
    ):
        return f"{match.group('year')}-06-30"
    if match and ("年度报告" in normalized or "年报" in normalized):
        return f"{match.group('year')}-12-31"
    published = str(announcement_time or "").strip()
    if len(published) >= 10 and published[4] == "-" and published[7] == "-":
        return published[:10]
    raise ValueError("report period cannot be inferred from title or announcement_time")

def classify_business_profile_document(
    title: str,
    *,
    adjunct_type: Optional[str] = None,
) -> BusinessProfileDocumentClassification:
    """Classify source documents without making profile changes."""
    normalized = normalize_announcement_title(title)
    hints = infer_profile_change_event_hints(normalized)
    type_text = str(adjunct_type or "").strip().lower()
    if type_text and "pdf" not in type_text:
        return BusinessProfileDocumentClassification(
            document_type="unsupported_attachment",
            selected=False,
            exclusion_reason="attachment_not_pdf",
            profile_event_hints=hints,
        )

    correction = any(
        keyword in normalized
        for keyword in (
            "更正",
            "修订",
            "更新后",
            "更新版",
            "补充",
        )
    )
    correction_notice = (
        correction
        and "公告" in normalized
        and not any(
            keyword in normalized
            for keyword in (
                "更正后",
                "修订版",
                "修订稿",
                "更新后",
                "更新版",
                "补充后",
                "补充版",
                "补充修订版",
            )
        )
    )
    summary = "摘要" in normalized
    translation = any(
        keyword in normalized for keyword in ("英文版", "英文翻译", "外文版")
    )

    periodic = _classify_periodic_report(
        normalized,
        correction=correction,
        correction_notice=correction_notice,
        summary=summary,
        translation=translation,
        profile_event_hints=hints,
    )
    if periodic is not None:
        return periodic

    category_patterns = (
        (
            "operating_data",
            ("主要经营数据", "经营情况公告", "产销数据", "月度经营数据"),
        ),
        (
            "resource_report",
            ("资源储量", "资源量", "储量报告", "矿业权评估", "矿产资源"),
        ),
        (
            "capacity_change",
            (
                "新增产能",
                "产能扩建",
                "扩产项目",
                "项目投产",
                "建成投产",
                "产线投产",
                "生产线投产",
            ),
        ),
        (
            "major_contract",
            ("重大合同", "长期协议", "长协", "重大采购合同", "重大销售合同"),
        ),
        (
            "hedging_disclosure",
            ("套期保值", "商品衍生品", "期货和衍生品", "衍生品交易"),
        ),
        (
            "profile_change_event",
            (
                "重大资产重组",
                "发行股份购买资产",
                "重大资产置换",
                "控制权变更",
                "主营业务变更",
                "重大资产出售",
            ),
        ),
    )
    for document_type, keywords in category_patterns:
        matched = [keyword for keyword in keywords if keyword in normalized]
        if matched:
            return BusinessProfileDocumentClassification(
                document_type=document_type,
                selected=True,
                is_correction=correction,
                selection_reasons=[f"title_keyword:{keyword}" for keyword in matched],
                profile_event_hints=hints,
            )

    if hints:
        return BusinessProfileDocumentClassification(
            document_type="profile_change_event",
            selected=True,
            is_correction=correction,
            selection_reasons=[
                f"profile_event_hint:{event_type}" for event_type in hints
            ],
            profile_event_hints=hints,
        )

    return BusinessProfileDocumentClassification(
        document_type="audit_report" if "审计报告" in normalized else "other",
        selected=False,
        exclusion_reason="unsupported_document_class",
        profile_event_hints=hints,
    )

def _classify_periodic_report(
    normalized: str,
    *,
    correction: bool,
    correction_notice: bool,
    summary: bool,
    translation: bool,
    profile_event_hints: List[str],
) -> Optional[BusinessProfileDocumentClassification]:
    report_match = _PERIODIC_REPORT_TITLE_RE.search(normalized)
    if report_match is None:
        return None
    report_type: Optional[str] = None
    if (
        "半年度报告" in normalized
        or "中期报告" in normalized
        or "半年报" in normalized
    ):
        report_type = "semiannual_report"
    elif "年度报告" in normalized or "年报" in normalized:
        report_type = "annual_report"
    if report_type is None:
        return None
    if correction_notice:
        return BusinessProfileDocumentClassification(
            document_type=f"{report_type}_correction_notice",
            selected=True,
            is_full_report=False,
            is_correction=True,
            selection_reasons=["official_periodic_report_correction_notice"],
            profile_event_hints=profile_event_hints,
        )
    if summary:
        return BusinessProfileDocumentClassification(
            document_type=f"{report_type}_summary",
            selected=False,
            is_correction=correction,
            exclusion_reason="summary_not_full_report",
            profile_event_hints=profile_event_hints,
        )
    if translation:
        return BusinessProfileDocumentClassification(
            document_type=f"{report_type}_translation",
            selected=False,
            is_correction=correction,
            exclusion_reason="translation_not_primary_report",
            profile_event_hints=profile_event_hints,
        )
    suffix = normalized[report_match.end() :]
    if _FULL_REPORT_SUFFIX_RE.fullmatch(suffix) is None:
        return BusinessProfileDocumentClassification(
            document_type=f"{report_type}_related",
            selected=False,
            is_correction=correction,
            exclusion_reason="periodic_report_related_not_full_report",
            profile_event_hints=profile_event_hints,
        )
    return BusinessProfileDocumentClassification(
        document_type=f"{report_type}_correction" if correction else report_type,
        selected=True,
        is_full_report=True,
        is_correction=correction,
        selection_reasons=["official_periodic_full_report"],
        profile_event_hints=profile_event_hints,
    )

BUSINESS_PROFILE_SOURCE_ASSET_SCHEMA_VERSION = "business_profile_source_asset.v1"

BUSINESS_PROFILE_USABLE_SOURCE_ASSET_STATUSES = frozenset({"verified"})

def project_bound_business_profile_source_asset(
    access: Any,
    asset: Mapping[str, Any],
    *,
    knowledge_cutoff: str | None = None,
) -> dict[str, Any]:
    """Project the immutable observation frozen into a business-profile work item."""

    required = {
        key: str(asset.get(key) or "").strip()
        for key in (
            "asset_id",
            "instrument_id",
            "report_period",
            "source",
            "source_announcement_id",
            "attachment_id",
            "observation_version",
            "content_hash",
        )
    }
    missing = sorted(key for key, value in required.items() if not value)
    if missing:
        raise ValueError(
            "business-profile bound shared asset is incomplete: " + ",".join(missing)
        )
    content = access.exact_observation_handle(
        EnsureRequest(
            instrument_id=required["instrument_id"],
            source=required["source"],
            source_announcement_id=required["source_announcement_id"],
            attachment_id=required["attachment_id"],
            observation_version=required["observation_version"],
            expected_content_hash=required["content_hash"],
            knowledge_cutoff=knowledge_cutoff,
            allow_network=False,
            consumer="business_profile",
            principal="business-profile",
        ),
        authorized=True,
    )
    handle = content.get("file_handle")
    try:
        return {
            "schema_version": BUSINESS_PROFILE_SOURCE_ASSET_SCHEMA_VERSION,
            "source_file_id": f"shared-asset:{required['asset_id']}",
            "source_asset_id": required["asset_id"],
            "instrument_id": required["instrument_id"],
            "report_period": required["report_period"],
            "report_type": (
                "annual_report_correction"
                if bool(asset.get("is_correction"))
                else "annual_report"
            ),
            "filing_id": required["source_announcement_id"],
            "source": required["source"].lower(),
            "archive_path": str(content["path"]),
            "content_hash": required["content_hash"].lower(),
            "content_length": int(content["content_length"]),
            "published_at": asset.get("published_at"),
            "status": "verified",
            "integrity_status": "valid",
            "metadata": {
                "shared_asset_id": required["asset_id"],
                "shared_attachment_id": required["attachment_id"],
                "shared_observation_version": required["observation_version"],
                "selector_kind": "bound_exact_observation",
            },
        }
    finally:
        if handle is not None:
            handle.close()

class BusinessProfileAnnouncementFrontierRepository:
    """Persist source-qualified announcement identities without PDF content."""

    def __init__(self, storage: Any):
        self.storage = storage

    def upsert_record(
        self,
        *,
        instrument: Mapping[str, Any],
        record: Any,
    ) -> str:
        instrument_id = _required_text(instrument, "instrument_id")
        symbol = _required_text(instrument, "symbol")
        exchange = _required_text(instrument, "exchange").upper()
        announcement_id = str(
            record.source_announcement_id or record.announcement_key
        ).strip()
        source = str(record.source or "").strip().lower()
        title = str(record.title or "").strip()
        if not announcement_id or not source or not title:
            raise ValueError("frontier announcement identity is incomplete")
        attachment = record.attachments[0] if record.attachments else None
        classification = classify_business_profile_document(
            title,
            adjunct_type=attachment.file_extension if attachment else None,
        )
        if not classification.selected:
            raise ValueError("frontier record is not a business-profile disclosure")
        report_period = infer_business_profile_report_period(title, record.published_at)
        frontier_id = (
            "bp-frontier-"
            + _stable_hash(
                {
                    "source": source,
                    "announcement_id": announcement_id,
                    "instrument_id": instrument_id,
                }
            )[:24]
        )
        index_payload_hash = _stable_hash(
            {
                "announcement_key": record.announcement_key,
                "title": title,
                "published_at": record.published_at,
                "symbols": list(record.symbols),
                "attachments": [dict(item.__dict__) for item in record.attachments],
                "raw_payload": dict(record.raw_payload),
            }
        )
        now = get_shanghai_time().isoformat()
        document_family = business_profile_document_family(classification.document_type)
        metadata = {
            "schema_version": BUSINESS_PROFILE_FRONTIER_SCHEMA_VERSION,
            "document_family": document_family,
            "is_correction": classification.is_correction,
            "profile_event_hints": list(classification.profile_event_hints),
            "selection_reasons": list(record.selection_reasons),
        }
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            existing = conn.execute(
                "SELECT index_payload_hash, status FROM "
                "business_profile_announcement_frontier WHERE frontier_id = ?",
                (frontier_id,),
            ).fetchone()
            status = (
                "pending"
                if existing is None
                else (
                    str(existing["status"])
                    if str(existing["index_payload_hash"]) == index_payload_hash
                    else "changed"
                )
            )
            conn.execute(
                """
                INSERT INTO business_profile_announcement_frontier (
                    frontier_id, instrument_id, symbol, exchange, source,
                    announcement_id, title, published_at, report_period,
                    document_type, index_payload_hash, source_url, status,
                    supersedes_frontier_id, metadata_json, first_seen_at,
                    last_seen_at, processed_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                ON CONFLICT(frontier_id) DO UPDATE SET
                    title = excluded.title,
                    published_at = excluded.published_at,
                    report_period = excluded.report_period,
                    document_type = excluded.document_type,
                    index_payload_hash = excluded.index_payload_hash,
                    source_url = excluded.source_url,
                    status = excluded.status,
                    supersedes_frontier_id = COALESCE(
                        excluded.supersedes_frontier_id,
                        business_profile_announcement_frontier.supersedes_frontier_id
                    ),
                    metadata_json = excluded.metadata_json,
                    last_seen_at = excluded.last_seen_at,
                    updated_at = excluded.updated_at
                """,
                (
                    frontier_id,
                    instrument_id,
                    symbol,
                    exchange,
                    source,
                    announcement_id,
                    title,
                    record.published_at,
                    report_period,
                    classification.document_type,
                    index_payload_hash,
                    (
                        attachment.resolved_url or attachment.source_url
                        if attachment
                        else None
                    ),
                    status,
                    None,
                    _canonical_json(metadata),
                    now,
                    now,
                    now,
                    now,
                ),
            )
            winner_id = self._converge_frontier_versions(
                conn,
                instrument_id=instrument_id,
                report_period=report_period,
                document_family=document_family,
                now=now,
            )
            if winner_id != frontier_id:
                status = "superseded"
            conn.commit()
        return status

    def pending_instruments(self, *, knowledge_cutoff: str) -> tuple[str, ...]:
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                """
                SELECT DISTINCT instrument_id
                FROM business_profile_announcement_frontier
                WHERE status IN ('pending', 'changed', 'retry_due')
                  AND (published_at IS NULL OR substr(published_at, 1, 10) <= ?)
                ORDER BY COALESCE(published_at, '') DESC, instrument_id
                """,
                (knowledge_cutoff,),
            ).fetchall()
        return tuple(str(row["instrument_id"]) for row in rows)

    def mark_shared_assets_processed(
        self,
        instrument_ids: Iterable[str],
        *,
        shared_asset_access: Any,
    ) -> int:
        """Mark frontier items proven present in the authoritative asset catalog."""

        normalized = sorted(
            {str(item).strip() for item in instrument_ids if str(item).strip()}
        )
        if not normalized:
            return 0
        available: set[tuple[str, str, str]] = set()
        for instrument_id in normalized:
            projection = shared_asset_access.list_effective_assets(
                instrument_id=instrument_id,
                availability="local_valid",
                limit=1000,
            )
            available.update(
                (
                    str(item.get("instrument_id") or ""),
                    str(item.get("source") or "").lower(),
                    str(item.get("source_announcement_id") or ""),
                )
                for item in projection.get("items", ())
            )
        if not available:
            return 0
        placeholders = ",".join("?" for _ in normalized)
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT frontier_id, instrument_id, source, announcement_id "
                "FROM business_profile_announcement_frontier "
                f"WHERE instrument_id IN ({placeholders}) "
                "AND status IN ('pending', 'changed', 'retry_due')",
                tuple(normalized),
            ).fetchall()
            frontier_ids = [
                str(row["frontier_id"])
                for row in rows
                if (
                    str(row["instrument_id"]),
                    str(row["source"]).lower(),
                    str(row["announcement_id"]),
                )
                in available
            ]
            if not frontier_ids:
                return 0
            frontier_placeholders = ",".join("?" for _ in frontier_ids)
            cursor = conn.execute(
                "UPDATE business_profile_announcement_frontier "
                "SET status = 'processed', processed_at = ?, updated_at = ? "
                f"WHERE frontier_id IN ({frontier_placeholders})",
                (now, now, *frontier_ids),
            )
            conn.commit()
            return int(cursor.rowcount or 0)

    def get_state(self, state_key: str) -> dict[str, Any]:
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                "SELECT state_value_json FROM business_profile_operation_state "
                "WHERE state_key = ?",
                (state_key,),
            ).fetchone()
        if row is None:
            return {}
        try:
            payload = json.loads(row["state_value_json"] or "{}")
        except (TypeError, json.JSONDecodeError):
            return {}
        return dict(payload) if isinstance(payload, Mapping) else {}

    def set_state(self, state_key: str, value: Mapping[str, Any]) -> None:
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                """
                INSERT INTO business_profile_operation_state (
                    state_key, state_value_json, updated_at
                ) VALUES (?, ?, ?)
                ON CONFLICT(state_key) DO UPDATE SET
                    state_value_json = excluded.state_value_json,
                    updated_at = excluded.updated_at
                """,
                (state_key, _canonical_json(value), now),
            )
            conn.commit()

    @staticmethod
    def _converge_frontier_versions(
        conn: sqlite3.Connection,
        *,
        instrument_id: str,
        report_period: str,
        document_family: str,
        now: str,
    ) -> str:
        """Select one active full-report version independent of arrival order."""

        rows = conn.execute(
            """
            SELECT frontier_id, published_at, status, metadata_json
            FROM business_profile_announcement_frontier
            WHERE instrument_id = ? AND report_period = ?
            """,
            (instrument_id, report_period),
        ).fetchall()
        eligible: list[tuple[Any, Mapping[str, Any]]] = []
        for row in rows:
            try:
                metadata = json.loads(row["metadata_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                continue
            if metadata.get("document_family") != document_family:
                continue
            eligible.append((row, metadata))
        if not eligible:
            raise RuntimeError("frontier convergence found no inserted document")
        ordered = sorted(
            eligible,
            key=lambda item: (
                int(bool(item[1].get("is_correction"))),
                str(item[0]["published_at"] or ""),
                str(item[0]["frontier_id"]),
            ),
        )
        winner = ordered[-1][0]
        winner_id = str(winner["frontier_id"])
        predecessor_id = (
            str(
                max(
                    (item[0] for item in ordered[:-1]),
                    key=lambda item: (
                        str(item["published_at"] or ""),
                        str(item["frontier_id"]),
                    ),
                )["frontier_id"]
            )
            if len(ordered) > 1
            else None
        )
        loser_ids = [str(item[0]["frontier_id"]) for item in ordered[:-1]]
        if loser_ids:
            placeholders = ",".join("?" for _ in loser_ids)
            conn.execute(
                "UPDATE business_profile_announcement_frontier "
                "SET status = 'superseded', updated_at = ? "
                f"WHERE frontier_id IN ({placeholders}) AND status <> 'superseded'",
                (now, *loser_ids),
            )
        conn.execute(
            "UPDATE business_profile_announcement_frontier "
            "SET status = CASE WHEN status = 'superseded' THEN 'pending' ELSE status END, "
            "supersedes_frontier_id = ?, updated_at = ? WHERE frontier_id = ?",
            (predecessor_id, now, winner_id),
        )
        return winner_id

def register_business_profile_shared_annual_report_asset(
    *,
    storage: Any,
    asset: Mapping[str, Any],
    frontier: BusinessProfileAnnouncementFrontierRepository | None = None,
) -> str:
    """Register one exact shared annual-report projection in the BP frontier."""

    required = {
        "asset_id": str(asset.get("asset_id") or "").strip(),
        "source": str(asset.get("source") or "").strip().lower(),
        "source_announcement_id": str(
            asset.get("source_announcement_id") or ""
        ).strip(),
        "attachment_id": str(asset.get("attachment_id") or "").strip(),
        "observation_version": str(asset.get("observation_version") or "").strip(),
        "content_hash": str(asset.get("content_hash") or "").strip().lower(),
    }
    missing = sorted(key for key, value in required.items() if not value)
    instrument_id = str(asset.get("instrument_id") or "").strip()
    fiscal_year = int(asset.get("fiscal_year") or 0)
    if missing or "." not in instrument_id or fiscal_year < 1990:
        details = ",".join(missing) if missing else "instrument_or_fiscal_year"
        raise ValueError(
            "incomplete shared filing identity:"
            f"{required['asset_id'] or 'unknown'}:{details}"
        )
    if len(required["content_hash"]) != 64 or any(
        character not in "0123456789abcdef" for character in required["content_hash"]
    ):
        raise ValueError(f"invalid shared content hash:{required['asset_id']}")
    symbol, suffix = instrument_id.rsplit(".", 1)
    exchange = {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}.get(
        suffix.upper(), suffix.upper()
    )
    record = AnnouncementRecord(
        source=required["source"],
        source_announcement_id=required["source_announcement_id"],
        announcement_key=build_announcement_key(
            required["source"], required["source_announcement_id"]
        ),
        title=(
            f"{fiscal_year}年年度报告"
            + ("（修订版）" if asset.get("is_correction") else "")
        ),
        published_at=asset.get("published_at"),
        exchange=exchange,
        market=exchange,
        symbols=(symbol,),
        attachments=(
            AnnouncementAttachment(
                source_url=f"shared-asset://{required['asset_id']}",
                attachment_id=required["attachment_id"],
                media_type="application/pdf",
                file_extension="pdf",
                raw_metadata={
                    "shared_asset_id": required["asset_id"],
                    "observation_version": required["observation_version"],
                    "content_hash": required["content_hash"],
                },
            ),
        ),
        raw_payload={"shared_asset_projection": dict(asset)},
        selection_reasons=("shared_annual_report_asset",),
    )
    repository = frontier or BusinessProfileAnnouncementFrontierRepository(storage)
    return repository.upsert_record(
        instrument={
            "instrument_id": instrument_id,
            "symbol": symbol,
            "exchange": exchange,
        },
        record=record,
    )

def _required_text(value: Mapping[str, Any], key: str) -> str:
    text = str(value.get(key) or "").strip()
    if not text:
        raise ValueError(f"business-profile operation missing {key}")
    return text

def _normalize_bound_shared_asset(
    asset: Mapping[str, Any],
) -> dict[str, Any]:
    binding = {
        "asset_id": str(asset.get("asset_id") or "").strip(),
        "instrument_id": str(asset.get("instrument_id") or "").strip(),
        "fiscal_year": int(asset.get("fiscal_year") or 0),
        "source": str(asset.get("source") or "").strip().lower(),
        "source_announcement_id": str(
            asset.get("source_announcement_id") or ""
        ).strip(),
        "attachment_id": str(asset.get("attachment_id") or "").strip(),
        "observation_version": str(asset.get("observation_version") or "").strip(),
        "content_hash": str(asset.get("content_hash") or "").strip().lower(),
        "report_period": str(asset.get("report_period") or "").strip(),
        "published_at": asset.get("published_at"),
        "selector_kind": str(asset.get("selector_kind") or "").strip()
        or "default_effective",
    }
    missing = sorted(
        key
        for key in (
            "asset_id",
            "instrument_id",
            "source",
            "source_announcement_id",
            "attachment_id",
            "observation_version",
            "content_hash",
            "report_period",
        )
        if not binding[key]
    )
    if missing:
        raise ValueError(
            "bound shared annual-report asset is incomplete: " + ",".join(missing)
        )
    if len(binding["content_hash"]) != 64 or any(
        character not in "0123456789abcdef" for character in binding["content_hash"]
    ):
        raise ValueError("bound shared annual-report content_hash is invalid")
    _date_text(binding["report_period"], "report_period")
    if (
        binding["fiscal_year"] < 1990
        or int(binding["report_period"][:4]) != binding["fiscal_year"]
    ):
        raise ValueError("bound shared annual-report fiscal year is invalid")
    return binding

def _frontier_sort_key(row: Mapping[str, Any]) -> tuple[str, int, str, str]:
    document_type = str(row.get("document_type") or "")
    return (
        str(row.get("report_period") or ""),
        int(document_type.endswith("_correction")),
        str(row.get("published_at") or ""),
        str(row.get("frontier_id") or ""),
    )

def _date_text(value: Any, field_name: str) -> str:
    text = str(value or "")[:10]
    try:
        return datetime.fromisoformat(text).date().isoformat()
    except ValueError as exc:
        raise ValueError(f"invalid {field_name}: {value}") from exc

def _normalized_optional_date(value: Any) -> str | None:
    if value in (None, ""):
        return None
    try:
        return _date_text(value, "knowledge_cutoff")
    except ValueError:
        return None

def _checkpoint_matches_work_scope(
    path: Path,
    *,
    instrument_id: str,
    knowledge_cutoff: str,
    processing_identity: Mapping[str, Any],
) -> bool:
    if not path.is_file() or not processing_identity:
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return False
    scope = payload.get("scope") if isinstance(payload, Mapping) else None
    if not isinstance(scope, Mapping):
        return False
    required_scope_fields = {
        "instruments",
        "field_families",
        "knowledge_cutoff",
        "identities",
        "promotion_manifest_hashes",
    }
    if not required_scope_fields.issubset(scope):
        return False
    field_families = tuple(processing_identity.get("field_families") or ())
    identities = dict(processing_identity.get("runtime_identities") or {})
    if not field_families or not identities:
        return False
    expected = {
        "instruments": (instrument_id,),
        "field_families": field_families,
        "knowledge_cutoff": knowledge_cutoff,
        "identities": identities,
        "promotion_manifest_hashes": dict(
            processing_identity.get("promotion_manifest_hashes") or {}
        ),
    }
    return _logical_scope_payload(scope) == _logical_scope_payload(expected)

def _checkpoint_knowledge_cutoff(path: Path) -> str | None:
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(payload, Mapping):
        return None
    scope = payload.get("scope")
    if not isinstance(scope, Mapping):
        return None
    return _normalized_optional_date(scope.get("knowledge_cutoff"))

def _rotated_checkpoint_path(
    checkpoint: Path,
    *,
    checkpoint_root: Path,
    work_id: str,
    token: str,
) -> Path:
    base = checkpoint if checkpoint.name else checkpoint_root / f"{work_id}.json"
    suffix = base.suffix or ".json"
    return base.with_name(f"{base.stem}.{token}{suffix}")

def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def _stable_hash(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()
