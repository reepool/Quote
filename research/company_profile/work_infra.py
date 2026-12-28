"""Narrow shared storage, queue, frontier, and asset primitives for company profiles.

Extracted from ``research/business_profile_async_production.py``,
``research/business_profile_production_operations.py``,
``research/business_profile_documents.py``,
``research/business_profile_checkpoint_lifecycle.py``, and
``research/business_profile_source_assets.py`` (ARCH-17).

Contains zero legacy semantic-pipeline imports, zero import-time side effects,
and zero hardcoded ``/tmp`` paths.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, List, Optional

from research.announcement_assets import EnsureRequest
from research.announcements import (
    AnnouncementAttachment,
    AnnouncementRecord,
    build_announcement_key,
)
from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)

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

_WRITE_COORDINATOR_CREATION_LOCK = threading.Lock()
_ASYNC_IO_EXECUTOR_LOCK = threading.Lock()
_ASYNC_IO_EXECUTOR: ThreadPoolExecutor | None = None


def _get_async_io_executor() -> ThreadPoolExecutor:
    """Lazily initialize the shared I/O thread pool without import-time side effects."""
    global _ASYNC_IO_EXECUTOR
    executor = _ASYNC_IO_EXECUTOR
    if executor is not None:
        return executor
    with _ASYNC_IO_EXECUTOR_LOCK:
        executor = _ASYNC_IO_EXECUTOR
        if executor is None:
            executor = ThreadPoolExecutor(
                max_workers=32,
                thread_name_prefix="company-profile-io",
            )
            _ASYNC_IO_EXECUTOR = executor
    return executor


async def _run_thread_call(
    func: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Run blocking work without relying on cross-thread event-loop callbacks."""
    future = _get_async_io_executor().submit(functools.partial(func, *args, **kwargs))
    try:
        while not future.done():
            await asyncio.sleep(0.01)
        return future.result()
    except asyncio.CancelledError:
        future.cancel()
        raise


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


def list_owned_checkpoint_files(checkpoint_root: str | Path) -> tuple[Path, ...]:
    """List only direct async work checkpoints; control files are excluded."""

    root = Path(checkpoint_root)
    if not root.is_dir():
        return ()
    return tuple(
        sorted(
            (
                candidate.resolve(strict=False)
                for candidate in root.glob(f"{CHECKPOINT_FILE_PREFIX}*{CHECKPOINT_FILE_SUFFIX}")
                if candidate.is_file()
            ),
            key=str,
        )
    )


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


@dataclass(frozen=True)
class StageBudget:
    max_items: int = 10
    max_concurrency: int = 2
    max_elapsed_seconds: float = 300.0
    high_water_mark: int = 1000

    def __post_init__(self) -> None:
        if (
            min(
                self.max_items,
                self.max_concurrency,
                self.max_elapsed_seconds,
                self.high_water_mark,
            )
            <= 0
        ):
            raise ValueError("business-profile stage budgets must be positive")


@dataclass(frozen=True)
class BusinessProfileStorageReadiness:
    identity: str
    initialized_at: str
    initialization_count: int


def ensure_business_profile_storage_ready(
    storage: Any,
) -> BusinessProfileStorageReadiness:
    """Run full schema/migration initialization once per storage-manager lifetime."""

    token = getattr(storage, "_business_profile_storage_readiness", None)
    if isinstance(token, BusinessProfileStorageReadiness):
        return token
    lock = getattr(storage, "_business_profile_storage_readiness_lock", None)
    if lock is None or not hasattr(lock, "__enter__"):
        lock = threading.Lock()
        setattr(storage, "_business_profile_storage_readiness_lock", lock)
    with lock:
        token = getattr(storage, "_business_profile_storage_readiness", None)
        if isinstance(token, BusinessProfileStorageReadiness):
            return token
        storage.initialize()
        _migrate_unfinished_legacy_publish_items(storage)
        initialized_at = get_shanghai_time().isoformat()
        identity = _stable_hash(
            {
                "db_path": str(getattr(storage, "db_path", "")),
                "initialized_at": initialized_at,
            }
        )
        token = BusinessProfileStorageReadiness(
            identity=identity,
            initialized_at=initialized_at,
            initialization_count=1,
        )
        setattr(storage, "_business_profile_storage_readiness", token)
        return token


def _migrate_unfinished_legacy_publish_items(storage: Any) -> dict[str, int]:
    """Move pre-five-stage unfinished publish work to its checkpoint-safe stage."""

    now = get_shanghai_time().isoformat()
    moved_to_verify = retained_publish = 0
    conn_ctx = storage.get_connection()
    if not hasattr(conn_ctx, "__enter__"):
        return {"moved_to_verify": 0, "retained_publish": 0}
    with conn_ctx as conn:
        storage._apply_pragmas(conn)
        table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'business_profile_work_items'"
        ).fetchone()
        if table is None:
            return {"moved_to_verify": 0, "retained_publish": 0}
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            "SELECT work_id, checkpoint_path FROM business_profile_work_items "
            "WHERE stage = 'publish' "
            "AND status NOT IN ('completed', 'superseded', 'machine_rework', "
            "'terminal_failure') "
            "AND (status != 'running' OR lease_expires_at IS NULL "
            "OR lease_expires_at <= ?)",
            (now,),
        ).fetchall()
        for row in rows:
            completed_stages: set[str] = set()
            try:
                payload = json.loads(
                    Path(str(row["checkpoint_path"])).read_text(encoding="utf-8")
                )
                if isinstance(payload, Mapping):
                    completed_stages = {
                        str(stage) for stage in payload.get("completed_stages") or ()
                    }
            except (OSError, TypeError, ValueError, json.JSONDecodeError):
                pass
            if "verify" in completed_stages:
                retained_publish += 1
                continue
            cursor = conn.execute(
                "UPDATE business_profile_work_items SET stage = 'verify', "
                "updated_at = ? WHERE work_id = ? AND stage = 'publish'",
                (now, row["work_id"]),
            )
            moved_to_verify += int(cursor.rowcount or 0)
        conn.commit()
    if moved_to_verify or retained_publish:
        logger.info(
            "business-profile legacy publish migration moved_to_verify=%s "
            "retained_publish=%s",
            moved_to_verify,
            retained_publish,
        )
    return {
        "moved_to_verify": moved_to_verify,
        "retained_publish": retained_publish,
    }


class BusinessProfileWriteCoordinator:
    """Serialize short SQLite transactions without serializing worker computation."""

    def __init__(self, *, inter_write_seconds: float = 0.01) -> None:
        if inter_write_seconds < 0:
            raise ValueError(
                "business-profile inter_write_seconds must not be negative"
            )
        self.inter_write_seconds = float(inter_write_seconds)
        self._writer_lock = threading.RLock()
        self._metrics_lock = threading.Lock()
        self._local = threading.local()
        self._pending_writers = 0
        self._active_writers = 0
        self._max_pending_writers = 0
        self._max_active_writers = 0
        self._write_transactions = 0
        self._wait_seconds = 0.0
        self._write_seconds = 0.0
        self._observation_started_monotonic = time.monotonic()
        self._last_release_monotonic = 0.0
        self._inter_write_idle_seconds = 0.0
        self._transaction_durations: deque[float] = deque(maxlen=10000)

    @contextmanager
    def write_scope(self):
        """Hold the single-writer gate for one transaction, with reentrant safety."""

        depth = int(getattr(self._local, "depth", 0))
        if depth:
            self._local.depth = depth + 1
            try:
                yield
            finally:
                self._local.depth -= 1
            return

        wait_started = time.monotonic()
        with self._metrics_lock:
            self._pending_writers += 1
            self._max_pending_writers = max(
                self._max_pending_writers,
                self._pending_writers,
            )
        self._writer_lock.acquire()
        acquired_at = time.monotonic()
        with self._metrics_lock:
            self._pending_writers -= 1
            self._active_writers += 1
            self._max_active_writers = max(
                self._max_active_writers,
                self._active_writers,
            )
            last_release = self._last_release_monotonic
            if last_release:
                self._inter_write_idle_seconds += max(0.0, acquired_at - last_release)
        remaining_yield = self.inter_write_seconds - max(
            0.0, acquired_at - last_release
        )
        if last_release and remaining_yield > 0:
            time.sleep(remaining_yield)
        write_started = time.monotonic()
        self._local.depth = 1
        try:
            yield
        finally:
            finished_at = time.monotonic()
            self._local.depth = 0
            with self._metrics_lock:
                self._active_writers -= 1
                self._write_transactions += 1
                self._wait_seconds += max(0.0, acquired_at - wait_started)
                self._write_seconds += max(0.0, finished_at - write_started)
                self._transaction_durations.append(
                    max(0.0, finished_at - write_started)
                )
                self._last_release_monotonic = finished_at
            self._writer_lock.release()

    async def run(self, func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Run one short synchronous write unit outside the event-loop thread."""

        def invoke() -> Any:
            with self.write_scope():
                return func(*args, **kwargs)

        return await _run_thread_call(invoke)

    def snapshot(self) -> dict[str, Any]:
        with self._metrics_lock:
            durations = tuple(self._transaction_durations)
            elapsed = max(0.0, time.monotonic() - self._observation_started_monotonic)
            return {
                "pending_writers": self._pending_writers,
                "active_writers": self._active_writers,
                "max_pending_writers": self._max_pending_writers,
                "max_active_writers": self._max_active_writers,
                "write_transactions": self._write_transactions,
                "wait_seconds": round(self._wait_seconds, 6),
                "write_seconds": round(self._write_seconds, 6),
                "observation_seconds": round(elapsed, 6),
                "transaction_p50_seconds": round(_percentile(durations, 50), 6),
                "transaction_p95_seconds": round(_percentile(durations, 95), 6),
                "transaction_max_seconds": round(max(durations, default=0.0), 6),
                "writer_lock_duty": round(
                    self._write_seconds / elapsed if elapsed else 0.0, 6
                ),
                "inter_write_idle_seconds": round(self._inter_write_idle_seconds, 6),
                "inter_write_seconds": self.inter_write_seconds,
            }


def get_business_profile_write_coordinator(
    storage: Any,
    *,
    inter_write_seconds: float = 0.01,
) -> BusinessProfileWriteCoordinator:
    """Return the process-local single writer shared by one storage manager."""

    coordinator = getattr(storage, "_business_profile_write_coordinator", None)
    if coordinator is not None:
        return coordinator
    with _WRITE_COORDINATOR_CREATION_LOCK:
        coordinator = getattr(storage, "_business_profile_write_coordinator", None)
        if coordinator is None:
            coordinator = BusinessProfileWriteCoordinator(
                inter_write_seconds=inter_write_seconds
            )
            setattr(storage, "_business_profile_write_coordinator", coordinator)
    return coordinator


class BusinessProfileWorkRepository:
    """Own idempotent work identities, leases, retries, and queue diagnostics."""

    def __init__(
        self,
        storage: Any,
        *,
        checkpoint_root: str | Path,
        shared_asset_access: Any | None = None,
    ):
        self.storage = storage
        self.checkpoint_root = Path(checkpoint_root)
        self.shared_asset_access = shared_asset_access

    def enqueue_latest_annual(
        self,
        *,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        instrument_ids: Sequence[str] = (),
        start_date: str | None = None,
        end_date: str | None = None,
        max_attempts: int = 3,
        force: bool = False,
    ) -> dict[str, Any]:
        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        normalized_start = _date_text(start_date, "start_date") if start_date else None
        normalized_end = _date_text(end_date, "end_date") if end_date else None
        if normalized_start and normalized_end and normalized_start > normalized_end:
            raise ValueError(
                "business-profile backfill start_date must not exceed end_date"
            )
        rows = self._frontier_rows(
            knowledge_cutoff=cutoff,
            start_date=normalized_start,
            end_date=normalized_end,
            instrument_ids=instrument_ids,
            document_types=AUTOMATIC_DOCUMENT_TYPES,
        )
        latest: dict[str, Mapping[str, Any]] = {}
        for row in rows:
            instrument_id = str(row["instrument_id"])
            if instrument_id not in latest or _frontier_sort_key(
                row
            ) > _frontier_sort_key(latest[instrument_id]):
                latest[instrument_id] = row
        return self._enqueue_rows(
            tuple(latest.values()),
            policy="latest_annual_only",
            knowledge_cutoff=cutoff,
            processing_identity=processing_identity,
            max_attempts=max_attempts,
            force=force,
            supersede_older=True,
        )

    def preview_latest_annual(
        self,
        *,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Count latest-annual frontier rows without inserting work items."""

        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        rows = self._frontier_rows(
            knowledge_cutoff=cutoff,
            start_date=None,
            end_date=None,
            instrument_ids=instrument_ids,
            document_types=AUTOMATIC_DOCUMENT_TYPES,
        )
        latest: dict[str, Mapping[str, Any]] = {}
        for row in rows:
            instrument_id = str(row["instrument_id"])
            if instrument_id not in latest or _frontier_sort_key(
                row
            ) > _frontier_sort_key(latest[instrument_id]):
                latest[instrument_id] = row
        return {
            "eligible": len(latest),
            "instrument_ids": sorted(latest),
            "frontier_ids": [
                str(latest[instrument_id]["frontier_id"])
                for instrument_id in sorted(latest)
            ],
            "knowledge_cutoff": cutoff,
            "inserted": 0,
        }

    def enqueue_bound_annual_report_asset(
        self,
        *,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        asset: Mapping[str, Any],
        max_attempts: int = 3,
        force: bool = False,
    ) -> dict[str, Any]:
        """Enqueue only the immutable shared observation selected by a caller."""

        binding = _normalize_bound_shared_asset(asset)
        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                "SELECT * FROM business_profile_announcement_frontier "
                "WHERE instrument_id = ? AND source = ? AND announcement_id = ?",
                (
                    binding["instrument_id"],
                    binding["source"],
                    binding["source_announcement_id"],
                ),
            ).fetchone()
        if row is None:
            raise RuntimeError(
                "business-profile bound shared filing is absent from frontier: "
                f"{binding['asset_id']}"
            )
        frontier = dict(row)
        if str(frontier.get("report_period") or "") != binding["report_period"]:
            raise RuntimeError(
                "business-profile bound shared filing report period mismatch"
            )
        return self._enqueue_rows(
            (frontier,),
            policy="latest_annual_only",
            knowledge_cutoff=cutoff,
            processing_identity=processing_identity,
            max_attempts=max_attempts,
            force=force,
            supersede_older=False,
            bound_shared_asset=binding,
        )

    def enqueue_scoped(
        self,
        *,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        instrument_ids: Sequence[str] = (),
        start_date: str | None = None,
        end_date: str | None = None,
        document_types: Sequence[str] = (),
        max_attempts: int = 3,
        force: bool = False,
    ) -> dict[str, Any]:
        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        normalized_instruments = tuple(
            sorted({str(item).strip() for item in instrument_ids if str(item).strip()})
        )
        normalized_types = tuple(
            sorted({str(item).strip() for item in document_types if str(item).strip()})
        )
        if not normalized_instruments and not start_date:
            raise ValueError(
                "business-profile backfill requires instruments or a bounded start date"
            )
        normalized_start = _date_text(start_date, "start_date") if start_date else None
        normalized_end = _date_text(end_date, "end_date") if end_date else None
        if normalized_start and normalized_end and normalized_start > normalized_end:
            raise ValueError(
                "business-profile backfill start_date must not exceed end_date"
            )
        rows = self._frontier_rows(
            knowledge_cutoff=cutoff,
            start_date=normalized_start,
            end_date=normalized_end,
            instrument_ids=normalized_instruments,
            document_types=normalized_types,
        )
        return self._enqueue_rows(
            rows,
            policy="expanded",
            knowledge_cutoff=cutoff,
            processing_identity=processing_identity,
            max_attempts=max_attempts,
            force=force,
            supersede_older=False,
        )

    def claim(
        self,
        stage: str,
        *,
        limit: int,
        lease_owner: str,
        lease_seconds: int,
        processing_identity_hash: str | None = None,
        include_work_ids: Sequence[str] | None = None,
        exclude_work_ids: Sequence[str] = (),
    ) -> tuple[dict[str, Any], ...]:
        normalized_stage = _stage(stage)
        now = get_shanghai_time()
        now_text = now.isoformat()
        lease_expires_at = (now + timedelta(seconds=max(1, lease_seconds))).isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            identity_clause = (
                "AND processing_identity_hash = ?" if processing_identity_hash else ""
            )
            included = (
                tuple(sorted({str(value) for value in include_work_ids if str(value)}))
                if include_work_ids is not None
                else None
            )
            inclusion_clause = (
                "AND work_id IN (" + ",".join("?" for _ in included) + ")"
                if included
                else "AND 0"
                if included is not None
                else ""
            )
            excluded = tuple(
                sorted({str(value) for value in exclude_work_ids if str(value)})
            )
            exclusion_clause = (
                "AND work_id NOT IN (" + ",".join("?" for _ in excluded) + ")"
                if excluded
                else ""
            )
            params: list[Any] = [normalized_stage, now_text, now_text]
            if processing_identity_hash:
                params.append(str(processing_identity_hash))
            if included:
                params.extend(included)
            params.extend(excluded)
            params.append(max(1, int(limit)))
            rows = conn.execute(
                f"""
                SELECT * FROM business_profile_work_items
                WHERE stage = ?
                  AND (
                    (status IN ('pending', 'retry_due')
                     AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                    OR (status = 'running' AND lease_expires_at <= ?)
                  )
                  {identity_clause}
                  {inclusion_clause}
                  {exclusion_clause}
                ORDER BY report_period DESC, updated_at, created_at, work_id
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            work_ids = [str(row["work_id"]) for row in rows]
            if work_ids:
                placeholders = ",".join("?" for _ in work_ids)
                conn.execute(
                    "UPDATE business_profile_work_items "
                    "SET status = 'running', attempt_count = attempt_count + 1, "
                    "lease_owner = ?, lease_expires_at = ?, updated_at = ? "
                    f"WHERE work_id IN ({placeholders})",
                    (lease_owner, lease_expires_at, now_text, *work_ids),
                )
            conn.commit()
        claimed = []
        for row in rows:
            item = dict(row)
            item.update(
                {
                    "status": "running",
                    "attempt_count": int(item.get("attempt_count") or 0) + 1,
                    "lease_owner": lease_owner,
                    "lease_expires_at": lease_expires_at,
                    "updated_at": now_text,
                }
            )
            claimed.append(_decode_work_row(item))
        return tuple(claimed)

    def has_claimable(
        self,
        stage: str,
        *,
        processing_identity_hash: str | None = None,
        include_work_ids: Sequence[str] | None = None,
        exclude_work_ids: Sequence[str] = (),
    ) -> bool:
        """Probe queue availability without taking the SQLite writer."""

        normalized_stage = _stage(stage)
        now_text = get_shanghai_time().isoformat()
        identity_clause = (
            "AND processing_identity_hash = ?" if processing_identity_hash else ""
        )
        included = (
            tuple(sorted({str(value) for value in include_work_ids if str(value)}))
            if include_work_ids is not None
            else None
        )
        inclusion_clause = (
            "AND work_id IN (" + ",".join("?" for _ in included) + ")"
            if included
            else "AND 0"
            if included is not None
            else ""
        )
        excluded = tuple(
            sorted({str(value) for value in exclude_work_ids if str(value)})
        )
        exclusion_clause = (
            "AND work_id NOT IN (" + ",".join("?" for _ in excluded) + ")"
            if excluded
            else ""
        )
        params: list[Any] = [normalized_stage, now_text, now_text]
        if processing_identity_hash:
            params.append(str(processing_identity_hash))
        if included:
            params.extend(included)
        params.extend(excluded)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                f"""
                SELECT 1 FROM business_profile_work_items
                WHERE stage = ?
                  AND (
                    (status IN ('pending', 'retry_due')
                     AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                    OR (status = 'running' AND lease_expires_at <= ?)
                  )
                  {identity_clause}
                  {inclusion_clause}
                  {exclusion_clause}
                LIMIT 1
                """,
                tuple(params),
            ).fetchone()
        return row is not None

    def renew_lease(
        self,
        work_id: str,
        *,
        lease_owner: str,
        lease_seconds: int,
    ) -> bool:
        """Extend an owned running lease without changing its attempt count."""

        now = get_shanghai_time()
        expires_at = (now + timedelta(seconds=max(1, int(lease_seconds)))).isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                "UPDATE business_profile_work_items "
                "SET lease_expires_at = ?, updated_at = ? "
                "WHERE work_id = ? AND status = 'running' AND lease_owner = ?",
                (expires_at, now.isoformat(), str(work_id), str(lease_owner)),
            )
            conn.commit()
        return int(cursor.rowcount or 0) == 1

    def acknowledge(
        self,
        work_id: str,
        *,
        lease_owner: str,
        result: Mapping[str, Any],
    ) -> None:
        item = self.get(work_id)
        stage = _stage(item["stage"])
        now = get_shanghai_time().isoformat()
        stage_index = WORK_STAGES.index(stage)
        completed = bool(result.get("finalize_work")) or (
            stage_index == len(WORK_STAGES) - 1
        )
        next_stage = stage if completed else WORK_STAGES[stage_index + 1]
        metadata = {
            **dict(item.get("metadata") or {}),
            "stage_results": {
                **dict((item.get("metadata") or {}).get("stage_results") or {}),
                stage: dict(result),
            },
        }
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET stage = ?, status = ?, next_attempt_at = NULL,
                    attempt_count = 0,
                    lease_owner = NULL, lease_expires_at = NULL, last_error = NULL,
                    metadata_json = ?, completed_at = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_stage,
                    "completed" if completed else "pending",
                    _canonical_json(metadata),
                    now if completed else None,
                    now,
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            raise RuntimeError(
                f"business-profile work acknowledgement conflict: {work_id}"
            )

    def fail(
        self,
        work_id: str,
        *,
        lease_owner: str,
        error: str,
        retryable: bool = True,
        initial_backoff_seconds: int = 300,
    ) -> str:
        item = self.get(work_id)
        attempts = int(item["attempt_count"])
        terminal = not retryable or attempts >= int(item["max_attempts"])
        now = get_shanghai_time()
        next_attempt = (
            None
            if terminal
            else (
                now
                + timedelta(
                    seconds=max(1, initial_backoff_seconds)
                    * (2 ** max(attempts - 1, 0))
                )
            ).isoformat()
        )
        status = "terminal_failure" if terminal else "retry_due"
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET status = ?, next_attempt_at = ?, lease_owner = NULL,
                    lease_expires_at = NULL, last_error = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    status,
                    next_attempt,
                    str(error)[:4000],
                    now.isoformat(),
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            return "lease_lost"
        return status

    def defer_configuration(
        self,
        work_id: str,
        *,
        lease_owner: str,
        reason: str,
        retry_after_seconds: int = 300,
    ) -> str:
        """Release a configuration-blocked lease without consuming an attempt."""

        now = get_shanghai_time()
        delay = int(retry_after_seconds)
        next_attempt_at = (
            now.isoformat()
            if delay <= 0
            else (now + timedelta(seconds=max(1, delay))).isoformat()
        )
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET status = 'retry_due',
                    attempt_count = CASE
                        WHEN attempt_count > 0 THEN attempt_count - 1 ELSE 0
                    END,
                    next_attempt_at = ?, lease_owner = NULL,
                    lease_expires_at = NULL, last_error = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_attempt_at,
                    str(reason)[:4000],
                    now.isoformat(),
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        return (
            "configuration_blocked" if int(cursor.rowcount or 0) == 1 else "lease_lost"
        )

    def finalize_machine_rework(
        self,
        work_id: str,
        *,
        lease_owner: str,
        reason: str,
        result: Mapping[str, Any],
    ) -> str:
        """Finalize a classified data-quality rejection without retry churn."""

        item = self.get(work_id)
        now = get_shanghai_time().isoformat()
        stage = _stage(item["stage"])
        metadata = {
            **dict(item.get("metadata") or {}),
            "stage_results": {
                **dict((item.get("metadata") or {}).get("stage_results") or {}),
                stage: dict(result),
            },
        }
        quality = dict(result.get("quality") or {})
        machine_rework_reasons = {
            str(key)
            for key, value in dict(quality.get("machine_rework_reasons") or {}).items()
            if int(value or 0) > 0
        }
        automated_rework_counts = {
            str(key): int(value or 0)
            for key, value in dict(
                (item.get("metadata") or {}).get("automated_rework_counts") or {}
            ).items()
        }
        context_retry_count = automated_rework_counts.get("context_incomplete", 0)
        context_retry_ready = (
            stage == "semantic"
            and machine_rework_reasons == {"context_incomplete"}
            and context_retry_count < 1
        )
        if context_retry_ready:
            automated_rework_counts["context_incomplete"] = context_retry_count + 1
            metadata["automated_rework_counts"] = automated_rework_counts
        replay_ready = (
            int(dict(result.get("metrics") or {}).get("unit_rule_auto_approved") or 0)
            > 0
        )
        status = (
            "retry_due" if replay_ready or context_retry_ready else "machine_rework"
        )
        next_stage = "parse" if context_retry_ready else stage
        reason_text = (
            "automatic_context_expansion_retry"
            if context_retry_ready
            else str(reason)[:4000]
        )
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET stage = ?, status = ?, next_attempt_at = NULL,
                    attempt_count = CASE
                        WHEN ? AND attempt_count > 0 THEN attempt_count - 1
                        ELSE attempt_count
                    END,
                    lease_owner = NULL, lease_expires_at = NULL,
                    last_error = ?, metadata_json = ?, completed_at = ?,
                    updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_stage,
                    status,
                    int(replay_ready or context_retry_ready),
                    reason_text,
                    _canonical_json(metadata),
                    None if status == "retry_due" else now,
                    now,
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            return "lease_lost"
        if replay_ready:
            return "artifact_replay_deferred"
        if context_retry_ready:
            return "context_reselect_deferred"
        return "machine_rework"

    def requeue_pdf_parse_failed_works(
        self,
        work_ids: Sequence[str],
    ) -> tuple[str, ...]:
        """Return exact machine_rework items to claimable acquire without a new identity."""

        wanted = tuple(dict.fromkeys(str(item) for item in work_ids if str(item)))
        if not wanted:
            return ()
        now = get_shanghai_time().isoformat()
        recovered: list[str] = []
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for work_id in wanted:
                row = conn.execute(
                    "SELECT * FROM business_profile_work_items WHERE work_id = ?",
                    (work_id,),
                ).fetchone()
                if row is None or str(row["status"]) != "machine_rework":
                    continue
                item = _decode_work_row(row)
                metadata = dict(item.get("metadata") or {})
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": "pdf_parse_failed_controlled_retry",
                        "recovered_at": now,
                        "from_stage": item.get("stage"),
                        "from_status": item.get("status"),
                        "from_attempt_count": item.get("attempt_count"),
                        "invalidated_stage_results": metadata.get("stage_results") or {},
                    }
                )
                metadata["recovery_history"] = history[-10:]
                metadata.pop("stage_results", None)
                metadata["pdf_parse_retry_authorized"] = True
                cursor = conn.execute(
                    """
                    UPDATE business_profile_work_items
                    SET stage = 'acquire', status = 'pending', attempt_count = 0,
                        next_attempt_at = NULL, lease_owner = NULL,
                        lease_expires_at = NULL, last_error = NULL,
                        metadata_json = ?, completed_at = NULL, updated_at = ?
                    WHERE work_id = ? AND status = 'machine_rework'
                    """,
                    (_canonical_json(metadata), now, work_id),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered.append(work_id)
            conn.commit()
        return tuple(recovered)

    def get(self, work_id: str) -> dict[str, Any]:
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                "SELECT * FROM business_profile_work_items WHERE work_id = ?",
                (str(work_id),),
            ).fetchone()
        if row is None:
            raise KeyError(f"business-profile work item not found: {work_id}")
        return _decode_work_row(row)

    def get_bound_frontier(
        self,
        work: str | Mapping[str, Any],
    ) -> dict[str, Any]:
        """Load the active frontier row whose identity was frozen into the work item."""

        item = self.get(work) if isinstance(work, str) else dict(work)
        frontier_id = str(item.get("frontier_id") or "").strip()
        if not frontier_id:
            raise ValueError("business-profile work item has no frontier_id")
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                "SELECT * FROM business_profile_announcement_frontier "
                "WHERE frontier_id = ?",
                (frontier_id,),
            ).fetchone()
        if row is None:
            raise RuntimeError(
                f"business-profile bound frontier is missing: {frontier_id}"
            )
        frontier = dict(row)
        bound_shared_asset = dict(
            (item.get("metadata") or {}).get("bound_shared_asset") or {}
        )
        if self.shared_asset_access is None:
            return None
        if str(frontier.get("status") or "") == "superseded" and not bound_shared_asset:
            raise RuntimeError(
                f"business-profile bound frontier is superseded: {frontier_id}"
            )
        identity_fields = (
            "frontier_id",
            "instrument_id",
            "source",
            "announcement_id",
            "report_period",
            "document_type",
        )
        mismatches = [
            field
            for field in identity_fields
            if str(item.get(field) or "") != str(frontier.get(field) or "")
        ]
        if mismatches:
            raise RuntimeError(
                "business-profile work/frontier identity mismatch: "
                + ",".join(mismatches)
            )
        if not str(frontier.get("source_url") or "").strip():
            raise RuntimeError(
                f"business-profile bound frontier has no source URL: {frontier_id}"
            )
        try:
            metadata = json.loads(frontier.pop("metadata_json") or "{}")
        except (TypeError, json.JSONDecodeError):
            metadata = {}
        frontier["metadata"] = metadata if isinstance(metadata, Mapping) else {}
        return frontier

    def get_bound_source_asset(
        self,
        work: str | Mapping[str, Any],
    ) -> dict[str, Any] | None:
        """Return an integrity-verified shared asset matching the work identity."""

        item = self.get(work) if isinstance(work, str) else dict(work)
        bound_shared_asset = dict(
            (item.get("metadata") or {}).get("bound_shared_asset") or {}
        )
        if bound_shared_asset:
            binding = _normalize_bound_shared_asset(bound_shared_asset)
            identity_mismatches = [
                field
                for field, work_field in (
                    ("instrument_id", "instrument_id"),
                    ("source", "source"),
                    ("source_announcement_id", "announcement_id"),
                    ("report_period", "report_period"),
                )
                if str(binding[field]) != str(item.get(work_field) or "")
            ]
            if identity_mismatches:
                raise RuntimeError(
                    "business-profile work/shared-asset binding mismatch: "
                    + ",".join(identity_mismatches)
                )
            from research.announcement_assets import EnsureRequest

            try:
                content = self.shared_asset_access.exact_observation_handle(
                    EnsureRequest(
                        instrument_id=binding["instrument_id"],
                        source=binding["source"],
                        source_announcement_id=binding["source_announcement_id"],
                        attachment_id=binding["attachment_id"],
                        expected_content_hash=binding["content_hash"],
                        observation_version=binding["observation_version"],
                        allow_network=False,
                        knowledge_cutoff=(item.get("metadata") or {}).get(
                            "knowledge_cutoff"
                        ),
                    ),
                    authorized=True,
                )
            except (FileNotFoundError, KeyError, RuntimeError, ValueError):
                return None
            handle = content.get("file_handle")
            if handle is not None:
                handle.close()
            return {
                "schema_version": "business_profile_source_asset.v1",
                "source_file_id": f"shared-asset:{binding['asset_id']}",
                "source_asset_id": binding["asset_id"],
                "instrument_id": binding["instrument_id"],
                "report_period": binding["report_period"],
                "report_type": str(item.get("document_type") or ""),
                "filing_id": binding["source_announcement_id"],
                "source": binding["source"],
                "archive_path": str(content["path"]),
                "content_hash": binding["content_hash"],
                "content_length": content["content_length"],
                "published_at": binding.get("published_at"),
                "status": "verified",
                "integrity_status": "valid",
                "metadata": {
                    "shared_asset_id": binding["asset_id"],
                    "shared_attachment_id": binding["attachment_id"],
                    "shared_observation_version": binding["observation_version"],
                    "selector_kind": binding.get("selector_kind")
                    or "default_effective",
                },
            }
        report_period = str(item.get("report_period") or "")
        fiscal_year = int(report_period[:4]) if len(report_period) >= 4 else None
        if fiscal_year is None:
            return None
        asset = self.shared_asset_access.get_effective_asset(
            str(item.get("instrument_id") or ""),
            fiscal_year=fiscal_year,
            knowledge_cutoff=(item.get("metadata") or {}).get("knowledge_cutoff"),
        )
        if (
            asset is None
            or str(asset.get("source") or "")
            != str(item.get("source") or "").strip().lower()
            or str(asset.get("source_announcement_id") or "")
            != str(item.get("announcement_id") or "")
        ):
            return None
        return project_bound_business_profile_source_asset(
            self.shared_asset_access,
            asset,
            knowledge_cutoff=(item.get("metadata") or {}).get("knowledge_cutoff"),
        )

    def get_bound_asset_resolution(
        self,
        work: str | Mapping[str, Any],
    ) -> dict[str, Any]:
        """Return an explicit local-only resolution for one bound filing."""

        item = self.get(work) if isinstance(work, str) else dict(work)
        usable = self.get_bound_source_asset(item)
        if usable is not None:
            return {
                "asset_availability": "local_valid",
                "local_content_unavailable": False,
                "source_asset": usable,
                "reason_code": None,
            }
        bound_shared_asset = dict(
            (item.get("metadata") or {}).get("bound_shared_asset") or {}
        )
        if bound_shared_asset:
            return {
                "asset_availability": "missing",
                "local_content_unavailable": True,
                "asset": bound_shared_asset,
                "source_asset": None,
                "reason_code": "exact_filing_pin_unavailable",
            }
        if self.shared_asset_access is None:
            return {
                "asset_availability": "missing",
                "local_content_unavailable": True,
                "source_asset": None,
                "reason_code": "shared_announcement_asset_access_unavailable",
            }
        from research.announcement_assets import EnsureRequest

        ensured = self.shared_asset_access.ensure(
            EnsureRequest(
                instrument_id=str(item.get("instrument_id") or ""),
                source=str(item.get("source") or "").strip().lower(),
                source_announcement_id=str(item.get("announcement_id") or ""),
                allow_network=False,
                consumer="business_profile",
                principal="business-profile",
                knowledge_cutoff=item.get("knowledge_cutoff"),
            )
        )
        return {
            "asset_availability": ensured.get("availability") or "missing",
            "local_content_unavailable": True,
            "asset": ensured.get("asset"),
            "source_asset": None,
            "reason_code": ensured.get("reason_code") or "local_content_unavailable",
        }

    def recover_completed_without_bound_source_asset(
        self,
        *,
        work_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Requeue positively identified empty completions without touching valid work."""

        clauses = [
            "work.status = 'completed'",
            "work.policy = 'latest_annual_only'",
            "frontier.status <> 'superseded'",
        ]
        params: list[Any] = []
        normalized_ids = tuple(
            sorted({str(item).strip() for item in work_ids if str(item).strip()})
        )
        if normalized_ids:
            placeholders = ",".join("?" for _ in normalized_ids)
            clauses.append(f"work.work_id IN ({placeholders})")
            params.extend(normalized_ids)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT work.* FROM business_profile_work_items AS work "
                "JOIN business_profile_announcement_frontier AS frontier "
                "ON frontier.frontier_id = work.frontier_id WHERE "
                + " AND ".join(clauses)
                + " ORDER BY work.work_id",
                tuple(params),
            ).fetchall()
        candidates = [_decode_work_row(row) for row in rows]
        defective = [
            item for item in candidates if self.get_bound_source_asset(item) is None
        ]
        now = get_shanghai_time().isoformat()
        recovery_token = hashlib.sha256(now.encode("utf-8")).hexdigest()[:12]
        recovered_ids: list[str] = []
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for item in defective:
                metadata = dict(item.get("metadata") or {})
                previous_stage_results = metadata.pop("stage_results", {})
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": "completed_without_usable_bound_source_asset",
                        "recovered_at": now,
                        "from_stage": item.get("stage"),
                        "from_status": item.get("status"),
                        "from_completed_at": item.get("completed_at"),
                        "from_attempt_count": item.get("attempt_count"),
                        "from_checkpoint_path": item.get("checkpoint_path"),
                        "invalidated_stage_results": previous_stage_results,
                    }
                )
                metadata["recovery_history"] = history[-10:]
                checkpoint = Path(str(item["checkpoint_path"]))
                recovered_checkpoint = checkpoint.with_name(
                    f"{checkpoint.stem}.recovery-{recovery_token}{checkpoint.suffix}"
                )
                cursor = conn.execute(
                    """
                    UPDATE business_profile_work_items
                    SET stage = 'acquire', status = 'pending', attempt_count = 0,
                        next_attempt_at = NULL, lease_owner = NULL,
                        lease_expires_at = NULL, checkpoint_path = ?,
                        last_error = NULL, metadata_json = ?, completed_at = NULL,
                        updated_at = ?
                    WHERE work_id = ? AND status = 'completed'
                      AND policy = 'latest_annual_only'
                    """,
                    (
                        str(recovered_checkpoint),
                        _canonical_json(metadata),
                        now,
                        item["work_id"],
                    ),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered_ids.append(str(item["work_id"]))
            conn.commit()
        return {
            "eligible_completed": len(candidates),
            "valid_manifest_preserved": len(candidates) - len(defective),
            "requeued": len(recovered_ids),
            "work_ids": recovered_ids,
        }

    def recover_completed_without_evidence(self) -> dict[str, Any]:
        """Requeue completed work whose stage history proves it produced no evidence."""

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT * FROM business_profile_work_items "
                "WHERE status = 'completed' AND policy = 'latest_annual_only' "
                "ORDER BY work_id"
            ).fetchall()
        candidates: list[tuple[dict[str, Any], str]] = []
        for row in rows:
            item = _decode_work_row(row)
            metadata = dict(item.get("metadata") or {})
            stage_results = dict(metadata.get("stage_results") or {})
            affected_stage = _evidence_free_stage(stage_results)
            if affected_stage is None:
                continue
            if self.get_bound_source_asset(item) is not None:
                candidates.append((item, affected_stage))
        now = get_shanghai_time().isoformat()
        recovery_token = hashlib.sha256(f"evidence:{now}".encode("utf-8")).hexdigest()[
            :12
        ]
        recovered_ids: list[str] = []
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for item, affected_stage in candidates:
                metadata = dict(item.get("metadata") or {})
                previous_stage_results = dict(metadata.get("stage_results") or {})
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": "completed_without_evidence_backed_output",
                        "recovered_at": now,
                        "from_stage": item.get("stage"),
                        "from_status": item.get("status"),
                        "from_completed_at": item.get("completed_at"),
                        "from_attempt_count": item.get("attempt_count"),
                        "from_checkpoint_path": item.get("checkpoint_path"),
                        "affected_stage": affected_stage,
                        "invalidated_stage_results": previous_stage_results,
                    }
                )
                metadata["recovery_history"] = history[-10:]
                checkpoint = Path(str(item["checkpoint_path"]))
                recovered_checkpoint = checkpoint.with_name(
                    f"{checkpoint.stem}.evidence-recovery-{recovery_token}{checkpoint.suffix}"
                )
                if not _write_recovery_checkpoint(
                    checkpoint,
                    recovered_checkpoint,
                    affected_stage=affected_stage,
                ):
                    affected_stage = "acquire"
                affected_index = WORK_STAGES.index(affected_stage)
                preserved_results = {
                    stage: previous_stage_results[stage]
                    for stage in WORK_STAGES[:affected_index]
                    if stage in previous_stage_results
                }
                if preserved_results:
                    metadata["stage_results"] = preserved_results
                else:
                    metadata.pop("stage_results", None)
                cursor = conn.execute(
                    """
                    UPDATE business_profile_work_items
                    SET stage = ?, status = 'pending', attempt_count = 0,
                        next_attempt_at = NULL, lease_owner = NULL,
                        lease_expires_at = NULL, checkpoint_path = ?,
                        last_error = NULL, metadata_json = ?, completed_at = NULL,
                        updated_at = ?
                    WHERE work_id = ? AND status = 'completed'
                      AND policy = 'latest_annual_only'
                    """,
                    (
                        affected_stage,
                        str(recovered_checkpoint),
                        _canonical_json(metadata),
                        now,
                        item["work_id"],
                    ),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered_ids.append(str(item["work_id"]))
            conn.commit()
        return {
            "eligible_completed": len(rows),
            "valid_manifest_candidates": len(candidates),
            "requeued": len(recovered_ids),
            "work_ids": recovered_ids,
        }

    def recover_structured_semantic_retries(self) -> dict[str, Any]:
        """Resume only structured semantic retries proven to lack usable evidence."""

        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT * FROM business_profile_work_items "
                "WHERE stage = 'semantic' "
                "AND status IN ('retry_due', 'terminal_failure') "
                "ORDER BY work_id"
            ).fetchall()
        candidates: list[tuple[dict[str, Any], tuple[str, ...]]] = []
        for row in rows:
            item = _decode_work_row(row)
            if not _is_structured_semantic_quality_failure(item.get("last_error")):
                continue
            reasons = _structured_semantic_checkpoint_reasons(
                Path(str(item.get("checkpoint_path") or ""))
            )
            if not reasons or self.get_bound_source_asset(item) is None:
                continue
            candidates.append((item, reasons))
        now = get_shanghai_time().isoformat()
        recovered_ids: list[str] = []
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for item, reasons in candidates:
                metadata = dict(item.get("metadata") or {})
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": "structured_semantic_fallback_activated",
                        "recovered_at": now,
                        "from_stage": item.get("stage"),
                        "from_status": item.get("status"),
                        "from_attempt_count": item.get("attempt_count"),
                        "checkpoint_path": item.get("checkpoint_path"),
                        "zero_output_reasons": list(reasons),
                    }
                )
                metadata["recovery_history"] = history[-10:]
                cursor = conn.execute(
                    """
                    UPDATE business_profile_work_items
                    SET status = 'pending', next_attempt_at = NULL,
                        lease_owner = NULL, lease_expires_at = NULL,
                        last_error = NULL, metadata_json = ?, updated_at = ?
                    WHERE work_id = ? AND stage = 'semantic'
                      AND status IN ('retry_due', 'terminal_failure')
                    """,
                    (
                        _canonical_json(metadata),
                        now,
                        item["work_id"],
                    ),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered_ids.append(str(item["work_id"]))
            conn.commit()
        return {
            "eligible_semantic_retries": len(rows),
            "valid_manifest_candidates": len(candidates),
            "requeued": len(recovered_ids),
            "work_ids": recovered_ids,
        }

    def recover_identical_duplicate_bundle_failures(self) -> dict[str, Any]:
        """Retry legacy duplicate-key failures once under conflict-aware collapse."""

        marker = "duplicate business profile primary key in bundle"
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT * FROM business_profile_work_items "
                "WHERE stage = 'semantic' AND status = 'terminal_failure' "
                "AND last_error LIKE ? ORDER BY work_id",
                (f"%{marker}%",),
            ).fetchall()
        candidates = [
            item
            for item in (_decode_work_row(row) for row in rows)
            if self.get_bound_source_asset(item) is not None
        ]
        now = get_shanghai_time().isoformat()
        recovered_ids: list[str] = []
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for item in candidates:
                metadata = dict(item.get("metadata") or {})
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": "identical_duplicate_bundle_collapse_enabled",
                        "recovered_at": now,
                        "from_stage": item.get("stage"),
                        "from_status": item.get("status"),
                        "from_attempt_count": item.get("attempt_count"),
                        "checkpoint_path": item.get("checkpoint_path"),
                    }
                )
                metadata["recovery_history"] = history[-10:]
                cursor = conn.execute(
                    "UPDATE business_profile_work_items SET status = 'pending', "
                    "attempt_count = 0, next_attempt_at = NULL, lease_owner = NULL, "
                    "lease_expires_at = NULL, last_error = NULL, metadata_json = ?, "
                    "completed_at = NULL, updated_at = ? "
                    "WHERE work_id = ? AND stage = 'semantic' "
                    "AND status = 'terminal_failure' AND last_error LIKE ?",
                    (
                        _canonical_json(metadata),
                        now,
                        item["work_id"],
                        f"%{marker}%",
                    ),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered_ids.append(str(item["work_id"]))
            conn.commit()
        return {
            "eligible_duplicate_failures": len(rows),
            "valid_manifest_candidates": len(candidates),
            "requeued": len(recovered_ids),
            "work_ids": recovered_ids,
        }

    def recover_stale_scope_items(
        self,
        *,
        processing_identity: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Repair stale semantic checkpoints without consuming content attempts."""

        marker = "stale semantic production checkpoint scope"
        identity_hash = (
            _stable_hash(processing_identity)
            if processing_identity is not None
            else None
        )
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT work_id, instrument_id, stage, status, attempt_count, "
                "processing_identity_hash, metadata_json, checkpoint_path "
                "FROM business_profile_work_items "
                "WHERE status IN ('retry_due', 'terminal_failure') "
                "AND last_error LIKE ? "
                + ("AND processing_identity_hash = ? " if identity_hash else "")
                + "ORDER BY work_id",
                ((f"%{marker}%", identity_hash) if identity_hash else (f"%{marker}%",)),
            ).fetchall()
        now = get_shanghai_time().isoformat()
        recovery_token = hashlib.sha256(
            f"stale-scope:{now}".encode("utf-8")
        ).hexdigest()[:12]
        recovered_ids: list[str] = []
        preserved = rotated = 0
        checkpoints_to_delete: set[Path] = set()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for row in rows:
                try:
                    metadata = json.loads(row["metadata_json"] or "{}")
                except (TypeError, json.JSONDecodeError):
                    metadata = {}
                metadata = dict(metadata) if isinstance(metadata, Mapping) else {}
                checkpoint = Path(str(row["checkpoint_path"] or ""))
                checkpoint_cutoff = _checkpoint_knowledge_cutoff(checkpoint)
                previous_stage_results = dict(metadata.get("stage_results") or {})
                bound_identity = (
                    dict(processing_identity)
                    if processing_identity is not None
                    else dict(metadata.get("processing_identity") or {})
                )
                repeated_preserved_recovery = _was_preserved_scope_recovery(
                    metadata,
                    checkpoint_path=checkpoint,
                )
                checkpoint_compatible = bool(
                    checkpoint_cutoff
                    and not repeated_preserved_recovery
                    and _checkpoint_matches_work_scope(
                        checkpoint,
                        instrument_id=str(row["instrument_id"]),
                        knowledge_cutoff=checkpoint_cutoff,
                        processing_identity=bound_identity,
                    )
                )
                if checkpoint_compatible:
                    metadata["knowledge_cutoff"] = checkpoint_cutoff
                    recovered_stage = str(row["stage"])
                    recovered_checkpoint = checkpoint
                    recovery_reason = "stale_scope_cutoff_restored"
                else:
                    metadata.pop("stage_results", None)
                    recovered_stage = "acquire"
                    recovered_checkpoint = _rotated_checkpoint_path(
                        checkpoint,
                        checkpoint_root=self.checkpoint_root,
                        work_id=str(row["work_id"]),
                        token=f"scope-recovery-{recovery_token}",
                    )
                    recovery_reason = "stale_scope_checkpoint_rotated"
                history = list(metadata.get("recovery_history") or [])
                history.append(
                    {
                        "reason": recovery_reason,
                        "recovered_at": now,
                        "from_stage": row["stage"],
                        "from_status": row["status"],
                        "from_attempt_count": row["attempt_count"],
                        "from_checkpoint_path": row["checkpoint_path"],
                        "knowledge_cutoff": checkpoint_cutoff,
                        "invalidated_stage_results": (
                            previous_stage_results if checkpoint_cutoff is None else {}
                        ),
                    }
                )
                metadata["recovery_history"] = history[-10:]
                cursor = conn.execute(
                    "UPDATE business_profile_work_items SET stage = ?, status = 'pending', "
                    "attempt_count = 0, next_attempt_at = NULL, "
                    "lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, "
                    "completed_at = NULL, checkpoint_path = ?, metadata_json = ?, "
                    "updated_at = ? "
                    "WHERE work_id = ? AND status IN ('retry_due', 'terminal_failure')",
                    (
                        recovered_stage,
                        str(recovered_checkpoint),
                        _canonical_json(metadata),
                        now,
                        row["work_id"],
                    ),
                )
                if int(cursor.rowcount or 0) == 1:
                    recovered_ids.append(str(row["work_id"]))
                    if checkpoint_compatible:
                        preserved += 1
                    else:
                        rotated += 1
                        checkpoints_to_delete.add(checkpoint)
            conn.commit()
        checkpoint_cleanup = self._delete_unreferenced_checkpoints(
            checkpoints_to_delete
        )
        return {
            "eligible_stale_scope_items": len(rows),
            "requeued": len(recovered_ids),
            "checkpoint_preserved": preserved,
            "checkpoint_rotated": rotated,
            "checkpoint_deleted": checkpoint_cleanup["deleted"],
            "checkpoint_delete_failures": checkpoint_cleanup["failures"],
            "processing_identity_filtered": processing_identity is not None,
            "work_ids": recovered_ids,
        }

    def ensure_work_knowledge_cutoff(
        self,
        work: str | Mapping[str, Any],
        *,
        fallback: str,
    ) -> str:
        """Return and durably bind the cutoff used by one work item."""

        if isinstance(work, str):
            item = self.get(work)
        else:
            work_id = str(work.get("work_id") or "")
            item = self.get(work_id) if work_id else dict(work)
        metadata = dict(item.get("metadata") or {})
        bound = _normalized_optional_date(metadata.get("knowledge_cutoff"))
        if bound is None:
            bound = _checkpoint_knowledge_cutoff(
                Path(str(item.get("checkpoint_path") or ""))
            )
        if bound is None:
            bound = _date_text(fallback, "knowledge_cutoff")
        if metadata.get("knowledge_cutoff") == bound:
            return bound
        metadata["knowledge_cutoff"] = bound
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute(
                "UPDATE business_profile_work_items SET metadata_json = ?, "
                "updated_at = ? WHERE work_id = ?",
                (_canonical_json(metadata), now, str(item["work_id"])),
            )
            conn.commit()
        return bound

    def resolve_missing_document_exceptions(
        self,
        work: str | Mapping[str, Any],
    ) -> int:
        """Resolve only runtime exceptions caused by the now-repaired missing document."""

        item = self.get(work) if isinstance(work, str) else dict(work)
        if self.get_bound_source_asset(item) is None:
            return 0
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT exception_id, reason_codes_json, metadata_json "
                "FROM business_profile_exceptions "
                "WHERE instrument_id = ? AND status = 'open' "
                "AND tier = 'machine_rework' "
                "AND target_type = 'document_field_family'",
                (str(item["instrument_id"]),),
            ).fetchall()
        exception_ids: list[str] = []
        for row in rows:
            try:
                reasons = set(json.loads(row["reason_codes_json"] or "[]"))
                metadata = json.loads(row["metadata_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                continue
            source_document_id = str(metadata.get("source_document_id") or "")
            if (
                "planned_document_missing_or_invalid_locally" in reasons
                and bool(metadata.get("runtime_exception"))
                and source_document_id.startswith("unresolved-plan:")
            ):
                exception_ids.append(str(row["exception_id"]))
        if not exception_ids:
            return 0
        placeholders = ",".join("?" for _ in exception_ids)
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                "UPDATE business_profile_exceptions "
                "SET status = 'resolved', resolved_at = ?, updated_at = ? "
                f"WHERE exception_id IN ({placeholders}) AND status = 'open'",
                (now, now, *exception_ids),
            )
            conn.commit()
        return max(0, int(cursor.rowcount or 0))

    def health(
        self,
        *,
        processing_identity_hash: str | None = None,
        instrument_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        now = get_shanghai_time().isoformat()
        clauses: list[str] = []
        params: list[Any] = []
        if processing_identity_hash:
            clauses.append("processing_identity_hash = ?")
            params.append(str(processing_identity_hash))
        normalized_instruments = tuple(
            sorted({str(item).strip() for item in instrument_ids if str(item).strip()})
        )
        if normalized_instruments:
            placeholders = ",".join("?" for _ in normalized_instruments)
            clauses.append(f"instrument_id IN ({placeholders})")
            params.extend(normalized_instruments)
        where_clause = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT stage, status, COUNT(*) AS row_count,
                       MIN(created_at) AS oldest_created_at
                FROM business_profile_work_items
                {where_clause}
                GROUP BY stage, status ORDER BY stage, status
                """,
                tuple(params),
            ).fetchall()
        now_value = get_shanghai_time()
        groups = []
        for row in rows:
            item = dict(row)
            oldest = str(item.get("oldest_created_at") or "")
            try:
                item["oldest_age_seconds"] = max(
                    0.0,
                    (now_value - datetime.fromisoformat(oldest)).total_seconds(),
                )
            except (TypeError, ValueError):
                item["oldest_age_seconds"] = None
            groups.append(item)
        return {
            "as_of": now,
            "total": sum(int(item["row_count"]) for item in groups),
            "running": sum(
                int(item["row_count"]) for item in groups if item["status"] == "running"
            ),
            "claimable": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] in CLAIMABLE_STATUSES
            ),
            "terminal": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "terminal_failure"
            ),
            "completed": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "completed"
            ),
            "machine_rework": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "machine_rework"
            ),
            "finalized": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] in TERMINAL_STATUSES
            ),
            "groups": groups,
        }

    def claimable_count(
        self,
        stage: str,
        *,
        processing_identity_hash: str | None = None,
        include_work_ids: Sequence[str] | None = None,
    ) -> int:
        identity_clause = (
            " AND processing_identity_hash = ?" if processing_identity_hash else ""
        )
        included = (
            tuple(sorted({str(value) for value in include_work_ids if str(value)}))
            if include_work_ids is not None
            else None
        )
        inclusion_clause = (
            " AND work_id IN (" + ",".join("?" for _ in included) + ")"
            if included
            else " AND 0"
            if included is not None
            else ""
        )
        params: list[Any] = [_stage(stage)]
        if processing_identity_hash:
            params.append(str(processing_identity_hash))
        if included:
            params.extend(included)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM business_profile_work_items "
                    "WHERE stage = ? AND status IN ('pending', 'retry_due')"
                    + identity_clause
                    + inclusion_clause,
                    tuple(params),
                ).fetchone()[0]
            )

    def _frontier_rows(
        self,
        *,
        knowledge_cutoff: str,
        start_date: str | None = None,
        end_date: str | None = None,
        instrument_ids: Sequence[str] = (),
        document_types: Sequence[str] = (),
    ) -> tuple[Mapping[str, Any], ...]:
        clauses = [
            "status <> 'superseded'",
            "published_at IS NOT NULL",
            "report_period IS NOT NULL",
            "substr(published_at, 1, 10) <= ?",
        ]
        params: list[Any] = [knowledge_cutoff]
        if start_date:
            clauses.append("substr(published_at, 1, 10) >= ?")
            params.append(_date_text(start_date, "start_date"))
        if end_date:
            clauses.append("substr(published_at, 1, 10) <= ?")
            params.append(_date_text(end_date, "end_date"))
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            clauses.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        if document_types:
            placeholders = ",".join("?" for _ in document_types)
            clauses.append(f"document_type IN ({placeholders})")
            params.extend(document_types)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT * FROM business_profile_announcement_frontier WHERE "
                + " AND ".join(clauses),
                tuple(params),
            ).fetchall()
        return tuple(dict(row) for row in rows)

    def _enqueue_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        policy: str,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        max_attempts: int,
        force: bool = False,
        supersede_older: bool,
        bound_shared_asset: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        identity_hash = _stable_hash(processing_identity)
        replacement_requested = (
            str(processing_identity.get("result_policy") or "reuse").strip().lower()
            == "replace"
        )
        normalized_binding = (
            _normalize_bound_shared_asset(bound_shared_asset)
            if bound_shared_asset
            else None
        )
        now = get_shanghai_time().isoformat()
        inserted = reused = superseded = identity_superseded = reset = 0
        checkpoint_rotated = 0
        checkpoints_to_delete: set[Path] = set()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for row in rows:
                work_id = (
                    "bp-work-"
                    + _stable_hash(
                        {
                            "frontier_id": row["frontier_id"],
                            "policy": policy,
                            "processing_identity_hash": identity_hash,
                            "bound_shared_asset": normalized_binding,
                        }
                    )[:24]
                )
                checkpoint = self.checkpoint_root / f"{work_id}.json"
                existing = conn.execute(
                    "SELECT stage, status, lease_expires_at, metadata_json, "
                    "checkpoint_path "
                    "FROM business_profile_work_items WHERE work_id = ?",
                    (work_id,),
                ).fetchone()
                if existing is not None:
                    existing_status = str(existing["status"])
                    checkpoint_rotated_for_existing = False
                    try:
                        existing_metadata = json.loads(
                            existing["metadata_json"] or "{}"
                        )
                    except (TypeError, json.JSONDecodeError):
                        existing_metadata = {}
                    existing_metadata = (
                        dict(existing_metadata)
                        if isinstance(existing_metadata, Mapping)
                        else {}
                    )
                    if (
                        _normalized_optional_date(
                            existing_metadata.get("knowledge_cutoff")
                        )
                        is None
                    ):
                        existing_metadata["knowledge_cutoff"] = (
                            _checkpoint_knowledge_cutoff(
                                Path(str(existing["checkpoint_path"] or ""))
                            )
                            or knowledge_cutoff
                        )
                        conn.execute(
                            "UPDATE business_profile_work_items SET metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (_canonical_json(existing_metadata), now, work_id),
                        )
                    # A claimable item can outlive a cutoff or runtime identity
                    # change.  Do this check at enqueue time because the recovery
                    # sweep runs before discovery/enqueue and cannot see a stale
                    # checkpoint attached to a newly selected scope.
                    previous_checkpoint = Path(
                        str(existing["checkpoint_path"] or checkpoint)
                    )
                    checkpoint_is_claimable = (
                        existing_status in CLAIMABLE_STATUSES
                        or (
                            existing_status == "running"
                            and str(existing["lease_expires_at"] or "") <= now
                        )
                    )
                    if (
                        checkpoint_is_claimable
                        and previous_checkpoint.is_file()
                        and not _checkpoint_matches_work_scope(
                            previous_checkpoint,
                            instrument_id=str(row["instrument_id"]),
                            knowledge_cutoff=knowledge_cutoff,
                            processing_identity=processing_identity,
                        )
                    ):
                        replay_token = hashlib.sha256(
                            f"enqueue-stale:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            previous_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"stale-scope-{replay_token}",
                        )
                        invalidated_stage_results = existing_metadata.pop(
                            "stage_results", {}
                        )
                        history = list(existing_metadata.get("recovery_history") or [])
                        history.append(
                            {
                                "reason": "stale_scope_checkpoint_rotated_at_enqueue",
                                "recovered_at": now,
                                "from_stage": str(existing["stage"]),
                                "from_status": existing_status,
                                "from_checkpoint_path": str(previous_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                                "invalidated_stage_result_names": sorted(
                                    str(stage)
                                    for stage in dict(
                                        invalidated_stage_results
                                        if isinstance(
                                            invalidated_stage_results, Mapping
                                        )
                                        else {}
                                    )
                                ),
                            }
                        )
                        existing_metadata["recovery_history"] = history[-10:]
                        existing_metadata["knowledge_cutoff"] = knowledge_cutoff
                        existing_metadata["processing_identity"] = dict(
                            processing_identity
                        )
                        conn.execute(
                            "UPDATE business_profile_work_items SET stage = 'acquire', "
                            "status = 'pending', attempt_count = 0, next_attempt_at = NULL, "
                            "lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, "
                            "completed_at = NULL, checkpoint_path = ?, metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (
                                str(checkpoint),
                                _canonical_json(existing_metadata),
                                now,
                                work_id,
                            ),
                        )
                        reset += 1
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(previous_checkpoint)
                        checkpoint_rotated_for_existing = True
                        existing_status = "pending"
                    # Explicit replacement is a bounded, idempotent replay of the
                    # same work item.  It must rotate the checkpoint even when
                    # force=false, while retries of the rotated item continue to
                    # use the same replacement generation.
                    replay_requested = (
                        force or replacement_requested
                    ) and existing_status in FORCE_REPLAYABLE_STATUSES
                    if replay_requested and not checkpoint_rotated_for_existing:
                        invalidated_stage_results = existing_metadata.pop(
                            "stage_results", {}
                        )
                        previous_checkpoint = Path(
                            str(existing["checkpoint_path"] or checkpoint)
                        )
                        replay_token = hashlib.sha256(
                            f"replay:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            previous_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"force-replay-{replay_token}",
                        )
                        history = list(existing_metadata.get("recovery_history") or [])
                        history.append(
                            {
                                "reason": (
                                    "replace_replay_checkpoint_rotated"
                                    if replacement_requested
                                    else "force_replay_checkpoint_rotated"
                                ),
                                "recovered_at": now,
                                "from_stage": str(existing["stage"]),
                                "from_status": existing_status,
                                "from_checkpoint_path": str(previous_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                                "invalidated_stage_result_names": sorted(
                                    str(stage)
                                    for stage in dict(
                                        invalidated_stage_results
                                        if isinstance(
                                            invalidated_stage_results, Mapping
                                        )
                                        else {}
                                    )
                                ),
                            }
                        )
                        existing_metadata["recovery_history"] = history[-10:]
                        existing_metadata["knowledge_cutoff"] = knowledge_cutoff
                        existing_metadata["processing_identity"] = dict(
                            processing_identity
                        )
                        existing_metadata["reprocess_complete_coverage"] = True
                        if replacement_requested:
                            existing_metadata["replacement_generation"] = (
                                max(
                                    0,
                                    int(
                                        existing_metadata.get(
                                            "replacement_generation", 0
                                        )
                                        or 0
                                    ),
                                )
                                + 1
                            )
                        if normalized_binding is not None:
                            existing_metadata["bound_shared_asset"] = normalized_binding
                        conn.execute(
                            "UPDATE business_profile_work_items SET stage = 'acquire', "
                            "status = 'pending', attempt_count = 0, next_attempt_at = NULL, "
                            "max_attempts = ?, "
                            "lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, "
                            "completed_at = NULL, checkpoint_path = ?, metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (
                                max(1, int(max_attempts)),
                                str(checkpoint),
                                _canonical_json(existing_metadata),
                                now,
                                work_id,
                            ),
                        )
                        reset += 1
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(previous_checkpoint)
                    elif not checkpoint_rotated_for_existing:
                        reused += 1
                else:
                    # The work row may have been deleted by lifecycle cleanup
                    # while its deterministic checkpoint file remained on disk.
                    # Never attach that orphaned execution state to a new row:
                    # semantic results are reused independently through receipts.
                    orphan_checkpoint = checkpoint if checkpoint.is_file() else None
                    if orphan_checkpoint is not None:
                        replay_token = hashlib.sha256(
                            f"enqueue-orphan:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            orphan_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"orphan-{replay_token}",
                        )
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(orphan_checkpoint)
                    prior_completed_identity = conn.execute(
                        "SELECT 1 FROM business_profile_work_items "
                        "WHERE frontier_id = ? AND policy = ? "
                        "AND processing_identity_hash <> ? "
                        "AND status = 'completed' LIMIT 1",
                        (row["frontier_id"], policy, identity_hash),
                    ).fetchone()
                    metadata = {
                        "schema_version": WORK_SCHEMA_VERSION,
                        "title": row.get("title"),
                        "published_at": row.get("published_at"),
                        "knowledge_cutoff": knowledge_cutoff,
                        "processing_identity": dict(processing_identity),
                        "replacement_generation": 1 if replacement_requested else 0,
                        "reprocess_complete_coverage": bool(
                            force or prior_completed_identity is not None
                        ),
                    }
                    if normalized_binding is not None:
                        metadata["bound_shared_asset"] = normalized_binding
                    if orphan_checkpoint is not None:
                        metadata["recovery_history"] = [
                            {
                                "reason": "orphan_checkpoint_rotated_at_enqueue",
                                "recovered_at": now,
                                "from_checkpoint_path": str(orphan_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                            }
                        ]
                    conn.execute(
                        """
                        INSERT INTO business_profile_work_items (
                            work_id, frontier_id, instrument_id, source,
                            announcement_id, report_period, document_type, policy,
                            processing_identity_hash, stage, status, attempt_count,
                            max_attempts, next_attempt_at, lease_owner, lease_expires_at,
                            checkpoint_path, last_error, metadata_json, completed_at,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'acquire', 'pending', 0,
                                  ?, NULL, NULL, NULL, ?, NULL, ?, NULL, ?, ?)
                        """,
                        (
                            work_id,
                            row["frontier_id"],
                            row["instrument_id"],
                            row["source"],
                            row["announcement_id"],
                            row["report_period"],
                            row["document_type"],
                            policy,
                            identity_hash,
                            max(1, int(max_attempts)),
                            str(checkpoint),
                            _canonical_json(metadata),
                            now,
                            now,
                        ),
                    )
                    inserted += 1
                cursor = conn.execute(
                    "UPDATE business_profile_work_items "
                    "SET status = 'superseded', next_attempt_at = NULL, "
                    "lease_owner = NULL, lease_expires_at = NULL, updated_at = ? "
                    "WHERE frontier_id = ? AND policy = ? AND work_id <> ? "
                    "AND processing_identity_hash <> ? "
                    "AND (status IN ('pending', 'retry_due', 'machine_rework', 'terminal_failure') "
                    "OR (status = 'running' AND lease_expires_at <= ?))",
                    (
                        now,
                        row["frontier_id"],
                        policy,
                        work_id,
                        identity_hash,
                        now,
                    ),
                )
                retired = int(cursor.rowcount or 0)
                identity_superseded += retired
                superseded += retired
                if supersede_older:
                    candidates = conn.execute(
                        """
                        SELECT work.work_id, frontier.report_period,
                               frontier.published_at, frontier.document_type,
                               frontier.frontier_id
                        FROM business_profile_work_items AS work
                        JOIN business_profile_announcement_frontier AS frontier
                          ON frontier.frontier_id = work.frontier_id
                        WHERE work.instrument_id = ? AND work.policy = ?
                          AND work.work_id <> ?
                          AND work.status IN (
                              'pending', 'retry_due', 'machine_rework',
                              'terminal_failure'
                          )
                        """,
                        (row["instrument_id"], policy, work_id),
                    ).fetchall()
                    obsolete_ids = [
                        str(item["work_id"])
                        for item in candidates
                        if _frontier_sort_key(dict(item)) < _frontier_sort_key(row)
                    ]
                    if obsolete_ids:
                        placeholders = ",".join("?" for _ in obsolete_ids)
                        cursor = conn.execute(
                            "UPDATE business_profile_work_items "
                            "SET status = 'superseded', updated_at = ? "
                            f"WHERE work_id IN ({placeholders})",
                            (now, *obsolete_ids),
                        )
                        superseded += int(cursor.rowcount or 0)
            conn.commit()
        checkpoint_cleanup = self._delete_unreferenced_checkpoints(
            checkpoints_to_delete
        )
        result: dict[str, Any] = {
            "eligible": len(rows),
            "inserted": inserted,
            "reused": reused,
            "reset": reset,
            "checkpoint_rotated": checkpoint_rotated,
            "checkpoint_deleted": checkpoint_cleanup["deleted"],
            "checkpoint_delete_failures": checkpoint_cleanup["failures"],
            "superseded": superseded,
            "identity_superseded": identity_superseded,
            "work_ids": [
                "bp-work-"
                + _stable_hash(
                    {
                        "frontier_id": row["frontier_id"],
                        "policy": policy,
                        "processing_identity_hash": identity_hash,
                        "bound_shared_asset": normalized_binding,
                    }
                )[:24]
                for row in rows
            ],
        }
        return result

    def _delete_unreferenced_checkpoints(
        self, paths: Iterable[Path]
    ) -> dict[str, Any]:
        candidates = {
            candidate
            for path in paths
            for candidate in (
                owned_checkpoint_path(path, checkpoint_root=self.checkpoint_root),
            )
            if candidate is not None
        }
        if not candidates:
            return {"deleted": 0, "failures": []}
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            retained = {
                candidate
                for row in conn.execute(
                    "SELECT checkpoint_path FROM business_profile_work_items"
                ).fetchall()
                for candidate in (
                    owned_checkpoint_path(
                        str(row["checkpoint_path"] or ""),
                        checkpoint_root=self.checkpoint_root,
                    ),
                )
                if candidate is not None
            }
        deleted = 0
        failures: list[dict[str, str]] = []
        for path in sorted(candidates - retained, key=str):
            try:
                deleted += int(
                    delete_owned_checkpoint_file(
                        path, checkpoint_root=self.checkpoint_root
                    )
                )
            except (OSError, ValueError) as exc:
                failures.append(
                    {"path": str(path), "reason": f"{type(exc).__name__}:{exc}"}
                )
        if failures:
            logger.warning(
                "business-profile checkpoint cleanup incomplete failures=%s",
                failures,
            )
        return {"deleted": deleted, "failures": failures}


class CompanyProfileWorkQueueRunner:
    """Minimal async stage-drain runner for company-profile runtime tasks."""

    def __init__(
        self,
        *,
        repository: BusinessProfileWorkRepository,
        stage_runner: Callable[[str, Mapping[str, Any]], Awaitable[Mapping[str, Any]]],
        lease_seconds: int = 900,
        retry_backoff_seconds: int = 300,
        progress_log_interval_seconds: float = 30.0,
        write_coordinator: BusinessProfileWriteCoordinator | None = None,
    ) -> None:
        self.repository = repository
        self.stage_runner = stage_runner
        self.lease_seconds = max(1, int(lease_seconds))
        self.retry_backoff_seconds = max(1, int(retry_backoff_seconds))
        self.progress_log_interval_seconds = max(
            0.1, float(progress_log_interval_seconds)
        )
        self.write_coordinator = (
            write_coordinator
            or get_business_profile_write_coordinator(repository.storage)
        )

    async def _run_storage_operation(
        self,
        func: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Coordinate only mutating SQL inside a repository operation."""

        storage = getattr(self.repository, "storage", None)
        coordinated_writes = getattr(type(storage), "coordinated_writes", None)
        if not callable(coordinated_writes):
            def invoke_coordinated() -> Any:
                with self.write_coordinator.write_scope():
                    return func(*args, **kwargs)

            return await _run_thread_call(invoke_coordinated)

        def invoke() -> Any:
            with storage.coordinated_writes(self.write_coordinator):
                return func(*args, **kwargs)

        return await _run_thread_call(invoke)

    async def _drain_stage(
        self,
        stage: str,
        budget: StageBudget,
        *,
        processing_identity_hash: str | None = None,
        include_work_ids: Sequence[str] | None = None,
        upstream_done: asyncio.Event | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        started = time.monotonic()
        claimed = completed = finalized = retried = failed = lease_conflicts = 0
        configuration_blocked = 0
        machine_rework_deferred = 0
        artifact_replay_deferred = 0
        context_reselect_deferred = 0
        claimed_work_ids: set[str] = set()
        quality_totals: dict[str, Any] = {}
        execution_modes: set[str] = set()
        errors: list[dict[str, str]] = []
        stopped = False
        effective_concurrency = budget.max_concurrency
        provider_congestion_events = 0
        provider_congestion_failures = 0
        admitted_requests = 0
        empty_polls = 0
        underfilled_claim_slots = 0
        peak_in_flight = 0
        active_work_seconds = 0.0
        active_interval_started: float | None = None
        active_tasks: set[asyncio.Task[bool]] = set()
        last_progress_log = started
        empty_poll_delay_seconds = 0.05
        lease_owner = f"async-{stage}-{get_shanghai_time().strftime('%Y%m%d%H%M%S%f')}"
        logger.info(
            "business-profile stage start stage=%s max_items=%s concurrency=%s "
            "max_elapsed_seconds=%s high_water_mark=%s",
            stage,
            budget.max_items,
            budget.max_concurrency,
            budget.max_elapsed_seconds,
            budget.high_water_mark,
        )

        def active_elapsed(now: float | None = None) -> float:
            current = time.monotonic() if now is None else now
            return active_work_seconds + (
                current - active_interval_started
                if active_interval_started is not None
                else 0.0
            )

        async def run_one(item: Mapping[str, Any]) -> bool:
            nonlocal completed, finalized, retried, failed, lease_conflicts
            nonlocal configuration_blocked, machine_rework_deferred
            nonlocal artifact_replay_deferred, context_reselect_deferred
            nonlocal provider_congestion_failures, active_work_seconds
            nonlocal active_interval_started
            congestion_failure = False
            item_started = time.monotonic()
            if active_interval_started is None:
                active_interval_started = item_started
            lease_stop = asyncio.Event()
            lease_errors: list[Exception] = []

            async def renew_lease() -> None:
                interval = max(0.1, self.lease_seconds / 3)
                while True:
                    try:
                        await asyncio.wait_for(lease_stop.wait(), timeout=interval)
                        return
                    except asyncio.TimeoutError:
                        pass
                    try:
                        renewed = await self._run_storage_operation(
                            self.repository.renew_lease,
                            str(item["work_id"]),
                            lease_owner=lease_owner,
                            lease_seconds=self.lease_seconds,
                        )
                    except Exception as exc:  # storage failure is a typed worker failure
                        lease_errors.append(exc)
                        return
                    if not renewed:
                        lease_errors.append(
                            RuntimeError("business-profile lease renewal lost ownership")
                        )
                        return

            heartbeat = asyncio.create_task(renew_lease())
            try:
                result = dict(await self.stage_runner(stage, item))
                if lease_errors:
                    raise lease_errors[0]
                execution_mode = str(result.get("execution_mode") or "").strip()
                if execution_mode:
                    execution_modes.add(execution_mode)
                quality = dict(result.get("quality") or {})
                for key in (
                    "blocking_machine_rework",
                    "selected_documents",
                    "selected_pages",
                    "outline_pages_scoped",
                    "evidence_records",
                    "record_count",
                    "verified_records",
                    "empty_output_documents",
                    "expected_non_disclosure_documents",
                    "structured_fallback_required",
                    "structured_fallback_calls",
                    "structured_fallback_accepted_records",
                    "structured_fallback_rejected",
                    "page_artifact_cache_hits",
                    "page_artifact_cache_misses",
                    "pdf_parser_warning_count",
                ):
                    quality_totals[key] = quality_totals.get(key, 0) + int(
                        quality.get(key) or 0
                    )
                for key in (
                    "candidate_records",
                    "promoted_records",
                    "value_chain_roles_published",
                    "commodity_exposure_facts_published",
                    "commodity_exposures_published",
                    "publication_gaps",
                ):
                    if key in quality:
                        quality_totals[key] = quality_totals.get(key, 0) + int(
                            quality.get(key) or 0
                        )
                for key in (
                    "pdf_hash_read_seconds",
                    "pdf_cache_read_seconds",
                    "pdf_extract_seconds",
                    "page_artifact_write_seconds",
                    "outline_seconds",
                    "selection_seconds",
                    "selected_artifact_write_seconds",
                    "toc_recovery_seconds",
                    "section_recovery_seconds",
                ):
                    if key in quality:
                        quality_totals[key] = float(
                            quality_totals.get(key) or 0
                        ) + float(quality.get(key) or 0)
                for counter_name in (
                    "outline_sources",
                    "outline_confidences",
                    "recovery_states",
                    "empty_output_reasons",
                    "blocked_configuration_reasons",
                    "machine_rework_reasons",
                    "origin_counts",
                ):
                    if counter_name in {"recovery_states", "origin_counts"} and not quality.get(
                        counter_name
                    ):
                        # Recovery provenance is optional. Do not manufacture an
                        # empty map in reports that never entered recovery; this
                        # keeps the quality payload stable and meaningful.
                        continue
                    target = quality_totals.setdefault(counter_name, {})
                    for label, count in dict(quality.get(counter_name) or {}).items():
                        target[str(label)] = target.get(str(label), 0) + int(count or 0)
                if quality.get("blocked_configuration") is True:
                    reasons = ",".join(
                        sorted(dict(quality.get("blocked_configuration_reasons") or {}))
                    )
                    retry_after = quality.get("retry_after_seconds")
                    deferred_status = await self._run_storage_operation(
                        self.repository.defer_configuration,
                        str(item["work_id"]),
                        lease_owner=lease_owner,
                        reason="blocked_configuration:"
                        + (reasons or "semantic_gateway_unavailable"),
                        retry_after_seconds=(
                            int(retry_after)
                            if retry_after is not None
                            else self.retry_backoff_seconds
                        ),
                    )
                    if deferred_status == "configuration_blocked":
                        configuration_blocked += 1
                    else:
                        lease_conflicts += 1
                    return False
                if quality and not bool(quality.get("stage_ready", True)):
                    machine_rework_reasons = dict(
                        quality.get("machine_rework_reasons") or {}
                    )
                    deterministic_reasons = {
                        reason
                        for reason in machine_rework_reasons
                        if reason != "gateway_failure"
                    }
                    if int(quality.get("blocking_machine_rework") or 0) > 0 and (
                        stage not in {"semantic", "verify"} or deterministic_reasons
                    ):
                        reasons = ",".join(sorted(machine_rework_reasons))
                        deferred_status = await self._run_storage_operation(
                            self.repository.finalize_machine_rework,
                            str(item["work_id"]),
                            lease_owner=lease_owner,
                            reason="machine_rework:"
                            + (reasons or "classified_quality_rejection"),
                            result=result,
                        )
                        if deferred_status == "machine_rework":
                            machine_rework_deferred += 1
                        elif deferred_status == "artifact_replay_deferred":
                            artifact_replay_deferred += 1
                        elif deferred_status == "context_reselect_deferred":
                            context_reselect_deferred += 1
                        else:
                            lease_conflicts += 1
                        return False
                    if (
                        stage in {"semantic", "verify"}
                        and "gateway_failure" in machine_rework_reasons
                        and not deterministic_reasons
                    ):
                        raise RuntimeError(
                            "business-profile semantic provider congestion: gateway_failure"
                        )
                    raise RuntimeError(
                        "business-profile stage quality gate failed: "
                        f"stage={stage} "
                        f"blocking_machine_rework={int(quality.get('blocking_machine_rework') or 0)} "
                        f"selected_documents={int(quality.get('selected_documents') or 0)}"
                    )
                status = str(result.get("status") or "").lower()
                if status not in {"success", "completed", "unchanged"}:
                    raise RuntimeError(
                        str(result.get("reason") or status or "stage_failed")
                    )
                await self._run_storage_operation(
                    self.repository.acknowledge,
                    str(item["work_id"]),
                    lease_owner=lease_owner,
                    result=result,
                )
                completed += 1
                if result.get("finalize_work") is True:
                    finalized += 1
            except Exception as exc:
                congestion_failure = (
                    stage in {"semantic", "verify"}
                    and _is_provider_congestion_error(exc)
                )
                if congestion_failure:
                    provider_congestion_failures += 1
                try:
                    terminal_status = await self._run_storage_operation(
                        self.repository.fail,
                        str(item["work_id"]),
                        lease_owner=lease_owner,
                        error=f"{type(exc).__name__}: {exc}",
                        retryable=_retryable(exc),
                        initial_backoff_seconds=self.retry_backoff_seconds,
                    )
                except Exception as storage_exc:
                    terminal_status = "storage_failure"
                    errors.append(
                        {
                            "work_id": str(item["work_id"]),
                            "reason_code": "failure_recording_storage_error",
                            "error": f"{type(storage_exc).__name__}: {storage_exc}"[:1000],
                        }
                    )
                if terminal_status == "retry_due":
                    retried += 1
                elif terminal_status == "lease_lost":
                    lease_conflicts += 1
                else:
                    failed += 1
                errors.append(
                    {
                        "work_id": str(item["work_id"]),
                        "error": f"{type(exc).__name__}: {exc}"[:1000],
                    }
                )
                logger.warning(
                    "business-profile work failed work_id=%s instrument_id=%s "
                    "stage=%s disposition=%s category=%s error=%s",
                    item.get("work_id"),
                    item.get("instrument_id"),
                    stage,
                    terminal_status,
                    type(exc).__name__,
                    str(exc).replace("\n", " ")[:1000],
                )
                logger.debug(
                    "business-profile work failure traceback work_id=%s "
                    "instrument_id=%s stage=%s",
                    item.get("work_id"),
                    item.get("instrument_id"),
                    stage,
                    exc_info=True,
                )
            finally:
                lease_stop.set()
                await heartbeat
                logger.info(
                    "business-profile stage item stage=%s work_id=%s instrument_id=%s "
                    "duration_seconds=%.3f claimed=%s completed=%s retried=%s "
                    "terminal_failures=%s",
                    stage,
                    item.get("work_id"),
                    item.get("instrument_id"),
                    time.monotonic() - item_started,
                    claimed,
                    completed,
                    retried,
                    failed,
                )
            return congestion_failure

        try:
            while claimed < budget.max_items or active_tasks:
                now = time.monotonic()
                stop_requested = should_stop is not None and should_stop()
                budget_exhausted = active_elapsed(now) >= budget.max_elapsed_seconds
                if stop_requested:
                    stopped = True
                may_claim = (
                    not stopped and not budget_exhausted and claimed < budget.max_items
                )
                available_slots = max(0, effective_concurrency - len(active_tasks))
                items: Sequence[Mapping[str, Any]] = ()
                if may_claim and available_slots:
                    batch_limit = min(available_slots, budget.max_items - claimed)
                    claim_kwargs = {
                        "processing_identity_hash": processing_identity_hash,
                        "exclude_work_ids": tuple(claimed_work_ids),
                    }
                    if include_work_ids is not None:
                        claim_kwargs["include_work_ids"] = include_work_ids
                    try:
                        probe = getattr(self.repository, "has_claimable", None)
                        claimable = True
                        if callable(probe):
                            claimable = await _run_thread_call(
                                probe, stage, **claim_kwargs
                            )
                        if claimable:
                            items = await self._run_storage_operation(
                                self.repository.claim,
                                stage,
                                limit=batch_limit,
                                lease_owner=lease_owner,
                                lease_seconds=self.lease_seconds,
                                **claim_kwargs,
                            )
                    except Exception as exc:
                        stopped = True
                        failed += 1
                        errors.append(
                            {
                                "reason_code": "claim_storage_error",
                                "error": f"{type(exc).__name__}: {exc}"[:1000],
                            }
                        )
                        logger.exception(
                            "business-profile claim failed stage=%s", stage
                        )
                    if items:
                        claimed += len(items)
                        admitted_requests += len(items)
                        underfilled_claim_slots += max(0, batch_limit - len(items))
                        claimed_work_ids.update(str(item["work_id"]) for item in items)
                        for item in items:
                            active_tasks.add(asyncio.create_task(run_one(item)))
                        peak_in_flight = max(peak_in_flight, len(active_tasks))
                        empty_poll_delay_seconds = 0.05
                    else:
                        empty_polls += 1
                        underfilled_claim_slots += batch_limit

                if not active_tasks:
                    active_interval_started = None
                    if stopped or budget_exhausted or claimed >= budget.max_items:
                        break
                    if not items and (upstream_done is None or upstream_done.is_set()):
                        break
                    await asyncio.sleep(empty_poll_delay_seconds)
                    empty_poll_delay_seconds = min(0.5, empty_poll_delay_seconds * 2)
                    continue

                wait_timeout = (
                    min(self.progress_log_interval_seconds, empty_poll_delay_seconds)
                    if may_claim and available_slots and not items
                    else self.progress_log_interval_seconds
                )
                done, pending = await asyncio.wait(
                    active_tasks,
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                active_tasks = set(pending)
                if done:
                    congestion_failures = sum([bool(await task) for task in done])
                    if not active_tasks and active_interval_started is not None:
                        active_work_seconds += (
                            time.monotonic() - active_interval_started
                        )
                        active_interval_started = None
                    if stage in {"semantic", "verify"}:
                        if congestion_failures:
                            provider_congestion_events += 1
                            effective_concurrency = max(1, effective_concurrency // 2)
                        elif effective_concurrency < budget.max_concurrency:
                            effective_concurrency += 1
                    logger.info(
                        "business-profile stage progress stage=%s finished=%s in_flight=%s "
                        "claimed=%s completed=%s retried=%s terminal_failures=%s "
                        "effective_concurrency=%s elapsed_seconds=%.3f active_seconds=%.3f",
                        stage,
                        len(done),
                        len(active_tasks),
                        claimed,
                        completed,
                        retried,
                        failed,
                        effective_concurrency,
                        time.monotonic() - started,
                        active_elapsed(),
                    )
                if (
                    time.monotonic() - last_progress_log
                    >= self.progress_log_interval_seconds
                ):
                    last_progress_log = time.monotonic()
                    logger.info(
                        "business-profile stage heartbeat stage=%s elapsed_seconds=%.3f "
                        "active_seconds=%.3f in_flight=%s peak_in_flight=%s claimed=%s "
                        "completed=%s retried=%s terminal_failures=%s "
                        "configuration_blocked=%s queue_underfilled_slots=%s "
                        "claim_exclusions=%s writer=%s",
                        stage,
                        time.monotonic() - started,
                        active_elapsed(),
                        len(active_tasks),
                        peak_in_flight,
                        claimed,
                        completed,
                        retried,
                        failed,
                        configuration_blocked,
                        underfilled_claim_slots,
                        len(claimed_work_ids),
                        self.write_coordinator.snapshot(),
                    )
        except asyncio.CancelledError:
            for task in active_tasks:
                task.cancel()
            await asyncio.gather(*active_tasks, return_exceptions=True)
            raise
        result = {
            "status": "stopped" if stopped else "success",
            "stop_requested": stopped,
            "claimed": claimed,
            "completed": completed,
            "finalized": finalized,
            "retried": retried,
            "terminal_failures": failed,
            "lease_conflicts": lease_conflicts,
            "configuration_blocked": configuration_blocked,
            "machine_rework_deferred": machine_rework_deferred,
            "artifact_replay_deferred": artifact_replay_deferred,
            "context_reselect_deferred": context_reselect_deferred,
            "claim_exclusions": len(claimed_work_ids),
            "empty_polls": empty_polls,
            "queue_underfilled_slots": underfilled_claim_slots,
            "peak_in_flight": peak_in_flight,
            "active_work_seconds": round(active_elapsed(), 3),
            "errors": errors[:20],
            "quality": quality_totals,
            "execution_mode": (
                next(iter(execution_modes))
                if len(execution_modes) == 1
                else "mixed"
                if execution_modes
                else None
            ),
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "writer": self.write_coordinator.snapshot(),
            "gateway_admission": {
                "requested_concurrency": budget.max_concurrency,
                "effective_concurrency": effective_concurrency,
                "admitted_requests": admitted_requests,
                "throttled_requests": 0,
                "queue_underfilled_slots": underfilled_claim_slots,
                "provider_congestion_events": provider_congestion_events,
                "provider_congestion_failures": provider_congestion_failures,
                "in_flight": 0,
                "peak_in_flight": peak_in_flight,
            },
        }
        log = (
            logger.warning
            if failed
            or retried
            or configuration_blocked
            or machine_rework_deferred
            or artifact_replay_deferred
            else logger.info
        )
        log(
            "business-profile stage end stage=%s status=%s claimed=%s completed=%s "
            "retried=%s terminal_failures=%s configuration_blocked=%s "
            "machine_rework_deferred=%s "
            "artifact_replay_deferred=%s "
            "context_reselect_deferred=%s lease_conflicts=%s "
            "claim_exclusions=%s elapsed_seconds=%s active_work_seconds=%s "
            "peak_in_flight=%s queue_underfilled_slots=%s writer=%s",
            stage,
            result["status"],
            claimed,
            completed,
            retried,
            failed,
            configuration_blocked,
            machine_rework_deferred,
            artifact_replay_deferred,
            context_reselect_deferred,
            lease_conflicts,
            result["claim_exclusions"],
            result["elapsed_seconds"],
            result["active_work_seconds"],
            result["peak_in_flight"],
            result["queue_underfilled_slots"],
            result["writer"],
        )
        return result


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


def _decode_work_row(row: Mapping[str, Any]) -> dict[str, Any]:
    item = dict(row)
    try:
        metadata = json.loads(item.pop("metadata_json") or "{}")
    except (TypeError, json.JSONDecodeError):
        metadata = {}
    item["metadata"] = metadata if isinstance(metadata, Mapping) else {}
    return item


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


def _stage(value: Any) -> str:
    normalized = str(value or "").strip().lower()
    if normalized not in WORK_STAGES:
        raise ValueError(f"unsupported business-profile work stage: {value}")
    return normalized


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


def _was_preserved_scope_recovery(
    metadata: Mapping[str, Any],
    *,
    checkpoint_path: Path,
) -> bool:
    history = metadata.get("recovery_history")
    if not isinstance(history, Sequence) or isinstance(history, (str, bytes)):
        return False
    for raw in reversed(history):
        if not isinstance(raw, Mapping):
            continue
        if str(raw.get("reason") or "") != "stale_scope_cutoff_restored":
            return False
        recovered_path = str(
            raw.get("from_checkpoint_path") or raw.get("checkpoint_path") or ""
        )
        return recovered_path == str(checkpoint_path)
    return False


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


def _stage_budget_log_value(
    budgets: Mapping[str, StageBudget],
) -> dict[str, dict[str, Any]]:
    return {
        stage: {
            "max_items": budget.max_items,
            "max_concurrency": budget.max_concurrency,
            "max_elapsed_seconds": budget.max_elapsed_seconds,
            "high_water_mark": budget.high_water_mark,
        }
        for stage, budget in budgets.items()
    }


def _safe_discovery_scope(value: Mapping[str, Any]) -> dict[str, Any]:
    safe_keys = (
        "exchanges",
        "start_date",
        "end_date",
        "lookback_days",
        "overlap_days",
        "page_size",
        "max_pages_per_market",
        "max_windows_per_market",
        "category",
    )
    return {key: value.get(key) for key in safe_keys if key in value}


def _retryable(exc: Exception) -> bool:
    return isinstance(exc, (OSError, RuntimeError, TimeoutError, asyncio.TimeoutError))


def _is_provider_congestion_error(exc: Exception) -> bool:
    code = str(getattr(exc, "code", "") or "").strip().lower()
    if code in {
        "rate_limit_error",
        "transient_transport_error",
        "deadline_exceeded",
    }:
        return True
    if code == "provider_error" and bool(getattr(exc, "retryable", False)):
        return True
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return True
    text = str(exc).strip().lower()
    return any(
        marker in text
        for marker in (
            "gateway_failure",
            "provider congestion",
            "rate limit",
            "http 429",
            "timed out",
            "timeout",
        )
    )


def _evidence_free_stage(stage_results: Mapping[str, Any]) -> str | None:
    """Return the earliest stage proven to have blocked evidence production."""

    for stage in ("parse", "semantic", "verify", "publish"):
        raw_result = stage_results.get(stage)
        if not isinstance(raw_result, Mapping) or not raw_result:
            continue
        result = dict(raw_result)
        quality = dict(result.get("quality") or {})
        if quality and not bool(quality.get("stage_ready", True)):
            return stage
        metrics = dict(result.get("metrics") or {})
        if int(metrics.get("errors") or 0) > 0:
            return stage
        if stage == "parse" and "pages" in metrics:
            if int(metrics.get("pages") or 0) == 0:
                return stage
    return None


def _write_recovery_checkpoint(
    source: Path,
    target: Path,
    *,
    affected_stage: str,
) -> bool:
    """Create a retry checkpoint that retains only valid upstream artifacts."""

    pipeline_stage = {
        "parse": "select",
        "semantic": "extract",
        "verify": "verify",
        "publish": "promote",
    }.get(affected_stage)
    if pipeline_stage is None or not source.is_file():
        return False
    try:
        payload = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return False
    if not isinstance(payload, Mapping):
        return False
    pipeline_stages = ("plan", "select", "extract", "verify", "promote")
    affected_index = pipeline_stages.index(pipeline_stage)
    completed = set(payload.get("completed_stages") or [])
    required = set(pipeline_stages[:affected_index])
    if not required.issubset(completed):
        return False
    recovered = dict(payload)
    recovered["completed_stages"] = list(pipeline_stages[:affected_index])
    recovered["artifacts"] = {
        stage: artifact
        for stage, artifact in dict(payload.get("artifacts") or {}).items()
        if stage in required
    }
    recovered["metrics"] = {}
    recovered["status"] = "partial" if required else "pending"
    recovered["stopped_reason"] = None
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + ".part")
    try:
        temporary.write_text(_canonical_json(recovered), encoding="utf-8")
        os.replace(temporary, target)
    except OSError:
        temporary.unlink(missing_ok=True)
        return False
    return True


def _structured_semantic_checkpoint_reasons(path: Path) -> tuple[str, ...]:
    if not path.is_file():
        return ()
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return ()
    if not isinstance(payload, Mapping):
        return ()
    metrics = dict(payload.get("metrics") or {})
    if (
        int(metrics.get("selected_pages") or metrics.get("pages") or 0) <= 0
        or int(metrics.get("evidence_records") or 0) != 0
        or int(metrics.get("record_count") or 0) != 0
    ):
        return ()
    reasons = set(dict(metrics.get("empty_output_reasons") or {}))
    for raw in dict(metrics.get("by_field_family") or {}).values():
        family = dict(raw or {})
        reasons.update(dict(family.get("reason_code_counts") or {}))
    affected = reasons.intersection(
        {"ambiguous_table_layout", "deterministic_parser_failure"}
    )
    return tuple(sorted(affected))


def _is_structured_semantic_quality_failure(error: Any) -> bool:
    normalized = str(error or "").strip().lower()
    return "quality_gate:extract" in normalized or (
        "stage quality gate failed" in normalized and "stage=semantic" in normalized
    )


def _business_profile_throughput(
    enqueue: Mapping[str, Any],
    workers: Mapping[str, Any],
) -> dict[str, Any]:
    stage_completed = {
        stage: int(dict(result or {}).get("completed") or 0)
        for stage, result in workers.items()
    }
    finalized_before_publish = int(
        dict(workers.get("verify") or {}).get("finalized") or 0
    )
    return {
        "enqueued": int(enqueue.get("inserted") or 0),
        "requeued": int(enqueue.get("reset") or 0),
        "superseded": int(enqueue.get("superseded") or 0),
        "worker_completed": (
            int(stage_completed.get("publish") or 0) + finalized_before_publish
        ),
        "stage_completed": stage_completed,
    }


def _business_profile_execution_mode(
    workers: Mapping[str, Mapping[str, Any]],
) -> str:
    for stage in ("publish", "verify"):
        mode = str(dict(workers.get(stage) or {}).get("execution_mode") or "").strip()
        if mode:
            return mode
    return "unknown"


def _business_profile_publication_summary(
    workers: Mapping[str, Mapping[str, Any]],
) -> dict[str, int]:
    semantic = dict(dict(workers.get("semantic") or {}).get("quality") or {})
    verify = dict(dict(workers.get("verify") or {}).get("quality") or {})
    publish = dict(dict(workers.get("publish") or {}).get("quality") or {})
    return {
        "candidate_records": int(
            publish.get("candidate_records") or semantic.get("record_count") or 0
        ),
        "verified_records": int(
            publish.get("verified_records") or verify.get("verified_records") or 0
        ),
        "promoted_records": int(publish.get("promoted_records") or 0),
        "value_chain_roles_published": int(
            publish.get("value_chain_roles_published") or 0
        ),
        "commodity_exposure_facts_published": int(
            publish.get("commodity_exposure_facts_published") or 0
        ),
        "commodity_exposures_published": int(
            publish.get("commodity_exposures_published") or 0
        ),
        "publication_gaps": int(publish.get("publication_gaps") or 0),
    }


def _percentile(values: Sequence[float], percentile: int) -> float:
    if not values:
        return 0.0
    ordered = sorted(float(value) for value in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * max(0, min(int(percentile), 100)) / 100
    lower = int(rank)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = rank - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _stable_hash(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()
