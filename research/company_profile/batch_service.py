"""Authoritative full-market annual company-profile batch service.

Single application owner for full-market / subset batch runs triggered manually
via Telegram ``/run company_profile_annual_batch_sync`` or CLI/tests.

Responsibilities:
- Read-only candidate discovery against ``data/research.db`` + ``data/quotes.db``.
- Idempotent skipping of companies already persisted in ``output_root`` with a
  valid ``CompanyProfileRuntimeRecordV3`` matching the same ``document_version``.
- Bounded local PDF pre-parsing (``pdfium_native``) with zero-text scanned PDF
  detection (``6.HM1``) and bounded GPU-first OCR fallback
  (``pdfium_paddleocr_gpu`` when available, else ``pdfium_paddleocr_cpu``).
- Bounded company-level concurrency (default 16, clamped 1..20) with launch
  stagger, delegating every company directly to the single authoritative owner
  ``research.company_profile.task_entry.execute_configured_task`` (never
  duplicating extraction/review/writer loops).
- Atomic ``batch_progress.json`` checkpointing, structured ``logging``,
  ``worker_context.yield_checkpoint`` integration (for Telegram ``/status`` and
  ``/stop``), periodic Telegram progress cards, and consecutive-failure circuit
  breaking.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

from research.company_profile import task_entry
from research.company_profile.operations import (
    DEFAULT_OUTPUT_ROOT,
    OfficialAnnualReportPageSource,
)
from research.company_profile.reads import (
    READ_INDEX_FILENAME,
    CompanyProfileReadService,
    _CompanyProfileReadIndex,
)
from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE
from research.company_profile.work_infra import (
    BusinessProfileWorkRepository,
    register_business_profile_shared_annual_report_asset,
)
from research.document_processing.annual_report_pdf_artifacts import (
    BusinessProfilePdfArtifact,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    merge_business_profile_pdf_artifacts,
)
from research.company_profile.task_entry import (
    CompanyProfileTaskPlan,
    logical_route_snapshot,
)
from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
from research.company_profile.workpaper_llm import FOCUSED_REVIEW_SECTION_GUIDE_VERSION
from research.company_profile.workpaper_metric_format import (
    EXACT_DECIMAL_METRIC_FORMAT_POLICY,
)
from research.company_profile.workpaper_review import (
    DEFAULT_FOCUSED_REVIEW_SHARD_SIZE,
    REVIEW_LOCAL_ADDITIONS_POLICY,
)
from research.company_profile.workpaper_semantic_policy import (
    SEMANTIC_BOUNDARY_POLICY,
)
from research.storage import ResearchStorageManager
from utils import worker_context
from utils.config_manager import (
    ResearchConfig,
    ResearchStorageConfig,
    UnifiedConfigManager,
)
from utils.date_utils import get_shanghai_time
from utils.llm.models import project_root

logger = logging.getLogger(__name__)

BATCH_PROGRESS_SCHEMA_VERSION = "company_profile_annual_batch_progress.v1"
WORKER_SPEC_SCHEMA_VERSION = "company_profile_batch_worker_spec.v1"
DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS = 5.0
DEFAULT_BATCH_CHECKPOINT_ROOT = Path("data/checkpoints/company_profile_annual_batch")
DEFAULT_FISCAL_YEAR = 2025
DEFAULT_CONCURRENCY = 16
MIN_CONCURRENCY = 1
MAX_CONCURRENCY = 20
DEFAULT_PDF_WORKERS = 4
MIN_PDF_WORKERS = 1
MAX_PDF_WORKERS = 8
DEFAULT_LAUNCH_STAGGER_SECONDS = 20.0
DEFAULT_PROGRESS_INTERVAL_SECONDS = 1800.0
DEFAULT_PROGRESS_EVERY_COMPANIES = 50
DEFAULT_LOG_EVERY_COMPANIES = 10
DEFAULT_LOG_INTERVAL_SECONDS = 900.0
DEFAULT_MAX_CONSECUTIVE_FAILURES = 10
DEFAULT_APPROVAL_REFERENCE = "telegram_batch:company_profile_annual_batch_sync"
ST_INCLUSION_POLICIES = frozenset(
    {"all_active_st", "existing_profiled_st", "exclude_st"}
)
DEFAULT_ST_INCLUSION_POLICY = "all_active_st"

COMPLETE_REVIEW_STATUSES = frozenset({"completed", "completed_with_open_findings"})
BAD_FOLLOW_UP_STATES = frozenset(
    {"failed", "incomplete", "paused", "unknown", "blocked", "stopped"}
)
_CANONICAL_A_SHARE_RE = re.compile(r"^\d{6}\.(?:SH|SZ|BJ)$")
_EXCHANGE_ALIASES = {
    "SH": "SH",
    "SSE": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
    "BJ": "BJ",
    "BSE": "BJ",
}

REQUIRED_BATCH_POLICIES: dict[str, Any] = {
    "section_guide_version": FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
    "workpaper_review_policy": WORKPAPER_FOCUSED_REVIEW_POLICY,
    "workpaper_semantic_boundary_policy": SEMANTIC_BOUNDARY_POLICY,
    "workpaper_metric_format_policy": EXACT_DECIMAL_METRIC_FORMAT_POLICY,
    "review_owner_binding_policy": REVIEW_LOCAL_ADDITIONS_POLICY,
    "focused_review_shard_size": DEFAULT_FOCUSED_REVIEW_SHARD_SIZE,
    "subject_scope_limits": True,
    "source_gap_follow_up": True,
    "high_output_compact_mode": True,
}

COMPANY_BUDGET: dict[str, Any] = {
    "seconds": 18000.0,
    "tokens": 15_000_000,
    "physical_requests": 35,
    "recoveries": 8,
    "logical_seconds": 2700.0,
    "priced_cost_cny": "10",
    "billing_mode": "development_unpriced",
    "max_per_logical_request": 2,
}

ProgressCallback = Callable[[str], Awaitable[Any] | None]


@dataclass(frozen=True)
class BatchCandidate:
    """One eligible A-share company with a verified local annual report PDF."""

    instrument_id: str
    name: str
    exchange: str
    fiscal_year: int
    asset_id: str
    report_period: str
    announcement_id: str
    attachment_id: str
    version_id: str
    content_hash: str
    source: str
    source_announcement_id: str
    published_at: str
    variant: str
    canonical_path: str
    content_length: int
    integrity_status: str
    signature_status: str
    first_available_at: str
    is_st: bool = False

    @property
    def document_type(self) -> str:
        return (
            "annual_report_correction"
            if self.variant != "original"
            else "annual_report"
        )

    def to_asset_dict(self) -> dict[str, Any]:
        return {
            "asset_id": self.asset_id,
            "instrument_id": self.instrument_id,
            "fiscal_year": self.fiscal_year,
            "report_period": self.report_period,
            "announcement_id": self.announcement_id,
            "attachment_id": self.attachment_id,
            "version_id": self.version_id,
            "content_hash": self.content_hash,
            "source": self.source,
            "source_announcement_id": self.source_announcement_id,
            "published_at": self.published_at,
            "variant": self.variant,
            "is_full_report": 1,
            "decision_state": "current",
            "availability": "local_valid",
            "visibility_state": "production",
            "canonical_path": self.canonical_path,
            "path": self.canonical_path,
            "archive_path": self.canonical_path,
            "content_length": self.content_length,
            "integrity_status": self.integrity_status,
            "signature_status": self.signature_status,
            "first_available_at": self.first_available_at,
            "source_file_id": self.asset_id,
            "observation_version": self.version_id,
            "version_available_at": self.first_available_at,
            "is_correction": self.variant != "original",
            "report_type": self.document_type,
        }


@dataclass(frozen=True)
class CompanyBatchOutcome:
    """Terminal result of processing one company in the batch."""

    instrument_id: str
    name: str
    outcome: str  # "succeeded" | "failed" | "ocr_required_skipped"
    elapsed_seconds: float
    physical_requests: int = 0
    conservative_tokens: int = 0
    recoveries: int = 0
    review_status: str | None = None
    error: str | None = None


CompanyExecutor = Callable[
    [BatchCandidate, Path, Path],
    Awaitable[CompanyBatchOutcome | Mapping[str, Any]],
]
PdfPreparser = Callable[[BatchCandidate, bool], Mapping[str, Any]]


def _coerce_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"Invalid boolean parameter value: {value!r}")


def _coerce_int(
    value: Any,
    default: int,
    *,
    min_value: int | None = None,
    max_value: int | None = None,
) -> int:
    if value is None or (isinstance(value, str) and not value.strip()):
        result = default
    elif isinstance(value, bool):
        raise ValueError(f"Invalid integer parameter value: {value!r}")
    else:
        result = int(value)
    if min_value is not None:
        result = max(min_value, result)
    if max_value is not None:
        result = min(max_value, result)
    return result


def _coerce_float(
    value: Any,
    default: float,
    *,
    min_value: float | None = 0.0,
) -> float:
    if value is None or (isinstance(value, str) and not value.strip()):
        result = default
    elif isinstance(value, bool):
        raise ValueError(f"Invalid float parameter value: {value!r}")
    else:
        result = float(value)
    if min_value is not None:
        result = max(min_value, result)
    return result


def _coerce_str_list(value: Any, *, upper: bool = False) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        raw_items = [part.strip() for part in value.replace(";", ",").split(",")]
    elif isinstance(value, Sequence):
        raw_items = [str(part).strip() for part in value]
    else:
        raw_items = [str(value).strip()]
    items = [item.upper() if upper else item for item in raw_items if item]
    return tuple(dict.fromkeys(items))


def _normalize_exchanges(value: Any) -> frozenset[str] | None:
    items = _coerce_str_list(value, upper=True)
    if not items:
        return None
    normalized: set[str] = set()
    for item in items:
        mapped = _EXCHANGE_ALIASES.get(item)
        if mapped is None:
            raise ValueError(f"Unsupported A-share exchange filter: {item!r}")
        normalized.add(mapped)
    return frozenset(normalized)


def _normalize_st_inclusion_policy(value: Any) -> str:
    if value is None:
        return DEFAULT_ST_INCLUSION_POLICY
    if isinstance(value, bool):
        raise ValueError(f"Unsupported st_inclusion_policy: {value!r}")
    text = str(value).strip().lower()
    if not text:
        return DEFAULT_ST_INCLUSION_POLICY
    if text not in ST_INCLUSION_POLICIES:
        allowed = ", ".join(sorted(ST_INCLUSION_POLICIES))
        raise ValueError(
            f"Unsupported st_inclusion_policy: {value!r} (expected one of: {allowed})"
        )
    return text


def resolve_default_output_root(output_root: str | Path | None = None) -> Path:
    """Resolve the authoritative company-profile research root aligned with API."""
    if output_root is not None and str(output_root).strip():
        return Path(str(output_root)).expanduser()
    configured = os.environ.get("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT")
    if configured and configured.strip():
        return Path(configured).expanduser()
    return Path(DEFAULT_OUTPUT_ROOT)


def _resolve_path(path: str | Path, *, base_dir: Path | None = None) -> Path:
    candidate = Path(path).expanduser()
    if candidate.is_absolute():
        return candidate
    root = base_dir if base_dir is not None else project_root()
    return (root / candidate).resolve()


def _open_readonly_sqlite(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)


def discover_batch_candidates(
    *,
    fiscal_year: int = DEFAULT_FISCAL_YEAR,
    db_dir: str | Path = "data",
    exchanges: str | Sequence[str] | None = None,
    instrument_ids: str | Sequence[str] | None = None,
    st_inclusion_policy: str | None = DEFAULT_ST_INCLUSION_POLICY,
    existing_profiled_instruments: Collection[str] | None = None,
    output_root: str | Path | None = None,
    base_dir: Path | None = None,
) -> list[BatchCandidate]:
    """Discover active A-share candidates with local-valid annual report PDFs.

    ``st_inclusion_policy`` controls how active ST / ``*ST`` stocks are handled:
    - ``"all_active_st"`` (default): include all active ST / ``*ST`` stocks with
      local-valid annual reports alongside non-ST active stocks.
    - ``"existing_profiled_st"``: include ST / ``*ST`` stocks only when already
      profiled in ``existing_profiled_instruments`` / ``output_root``.
    - ``"exclude_st"``: exclude all ST / ``*ST`` stocks (Phase 1 compatibility).

    Officially delisted, inactive, non-stock, or delisting-period (name contains
    ``"退"``) instruments are always excluded.
    """
    policy = _normalize_st_inclusion_policy(st_inclusion_policy)
    resolved_db_dir = _resolve_path(db_dir, base_dir=base_dir)
    research_db = resolved_db_dir / "research.db"
    quotes_db = resolved_db_dir / "quotes.db"
    if not research_db.is_file():
        raise FileNotFoundError(f"research.db not found: {research_db}")
    if not quotes_db.is_file():
        raise FileNotFoundError(f"quotes.db not found: {quotes_db}")

    allowed_exchanges = _normalize_exchanges(exchanges)
    requested_ids = _coerce_str_list(instrument_ids, upper=True)
    requested_set = set(requested_ids)

    profiled_st_allowlist: set[str] = set()
    if policy == "existing_profiled_st":
        if existing_profiled_instruments is not None:
            profiled_st_allowlist = {
                str(code).strip().upper()
                for code in existing_profiled_instruments
                if str(code).strip()
            }
        else:
            resolved_out = _resolve_path(
                resolve_default_output_root(output_root), base_dir=base_dir
            )
            profiled_st_allowlist = set(
                find_existing_document_versions(resolved_out).keys()
            )

    active_stocks: dict[str, dict[str, Any]] = {}
    with _open_readonly_sqlite(quotes_db) as qconn:
        cols = {
            str(row[1]) for row in qconn.execute("PRAGMA table_info(instruments)")
        }
        has_type = "type" in cols
        has_status = "status" in cols
        has_is_st = "is_st" in cols
        has_delisted = "delisted_date" in cols
        select_cols = [
            "instrument_id",
            "name",
            "is_active",
            "type" if has_type else "'stock' AS type",
            "status" if has_status else "'active' AS status",
            "is_st" if has_is_st else "0 AS is_st",
            "delisted_date" if has_delisted else "NULL AS delisted_date",
        ]
        query = f"SELECT {', '.join(select_cols)} FROM instruments WHERE is_active = 1"
        for row in qconn.execute(query):
            code = str(row["instrument_id"] or "").strip().upper()
            if not _CANONICAL_A_SHARE_RE.fullmatch(code):
                continue
            if requested_set and code not in requested_set:
                continue
            exchange_suffix = code.split(".", 1)[1]
            if allowed_exchanges is not None and exchange_suffix not in allowed_exchanges:
                continue
            sec_type = str(row["type"] or "stock").strip().lower()
            if sec_type and sec_type != "stock":
                continue
            status = str(row["status"] or "").strip().lower()
            if status == "delisted":
                continue
            delisted_date = str(row["delisted_date"] or "").strip()
            if delisted_date:
                continue
            name = str(row["name"] or "").strip()
            if "退" in name:
                continue
            is_st = bool(row["is_st"]) or ("ST" in name.upper())
            if is_st:
                if policy == "exclude_st":
                    continue
                if (
                    policy == "existing_profiled_st"
                    and code not in profiled_st_allowlist
                ):
                    continue
            active_stocks[code] = {
                "name": name,
                "exchange": exchange_suffix,
                "is_st": is_st,
            }

    if not active_stocks:
        return []

    by_code: dict[str, BatchCandidate] = {}
    with _open_readonly_sqlite(research_db) as rconn:
        rows = rconn.execute(
            """
            SELECT e.asset_id, e.instrument_id, e.fiscal_year, e.report_period,
                   e.announcement_id, e.attachment_id, e.version_id, e.content_hash,
                   e.source, e.source_announcement_id, e.published_at, e.variant,
                   b.canonical_path, b.content_length, b.integrity_status,
                   b.signature_status, b.first_available_at
            FROM effective_annual_reports e
            JOIN official_document_blobs b ON b.content_hash = e.content_hash
            WHERE e.fiscal_year = ?
              AND e.document_family = 'annual_report'
              AND e.visibility_state = 'production'
              AND e.is_full_report = 1
              AND e.availability = 'local_valid'
              AND b.integrity_status = 'valid'
              AND b.signature_status = 'valid_pdf'
            ORDER BY e.instrument_id ASC, e.published_at DESC
            """,
            (int(fiscal_year),),
        )
        for row in rows:
            code = str(row["instrument_id"] or "").strip().upper()
            if code not in active_stocks or code in by_code:
                continue
            raw_pdf = str(row["canonical_path"] or "").strip()
            if not raw_pdf:
                continue
            pdf_path = _resolve_path(raw_pdf, base_dir=base_dir)
            if not pdf_path.is_file():
                continue
            stock = active_stocks[code]
            by_code[code] = BatchCandidate(
                instrument_id=code,
                name=stock["name"],
                exchange=stock["exchange"],
                fiscal_year=int(row["fiscal_year"]),
                asset_id=str(row["asset_id"]),
                report_period=str(row["report_period"]),
                announcement_id=str(row["announcement_id"] or ""),
                attachment_id=str(row["attachment_id"] or ""),
                version_id=str(row["version_id"] or ""),
                content_hash=str(row["content_hash"]),
                source=str(row["source"] or "cninfo"),
                source_announcement_id=str(row["source_announcement_id"] or ""),
                published_at=str(row["published_at"] or ""),
                variant=str(row["variant"] or "original"),
                canonical_path=str(pdf_path),
                content_length=int(row["content_length"] or pdf_path.stat().st_size),
                integrity_status=str(row["integrity_status"]),
                signature_status=str(row["signature_status"]),
                first_available_at=str(
                    row["first_available_at"] or row["published_at"] or ""
                ),
                is_st=bool(stock["is_st"]),
            )

    if requested_ids:
        return [by_code[code] for code in requested_ids if code in by_code]
    return [by_code[code] for code in sorted(by_code)]


def find_existing_document_versions(output_root: Path) -> dict[str, set[str]]:
    """Return {instrument_id: {document_version, ...}} for valid persisted v3 records.

    Reuses the derived per-root SQLite read index when present so resuming a
    multi-thousand-company batch completes in milliseconds, falling back cleanly
    to lightweight structural JSON scanning otherwise.
    """
    namespace_root = output_root / COMMON_CORE_STORAGE_NAMESPACE
    if not namespace_root.is_dir():
        return {}
    if (output_root / READ_INDEX_FILENAME).is_file():
        try:
            return CompanyProfileReadService(output_root).find_reviewed_document_versions()
        except (OSError, sqlite3.Error) as exc:
            logger.warning(
                "company_profile_annual_batch_sync read-index lookup failed (%s); falling back to JSON scan",
                exc,
            )
    existing: dict[str, set[str]] = {}
    for path in namespace_root.glob("*.json"):
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        if data.get("schema_version") != "company_profile_common_core_runtime.v3":
            continue
        if data.get("storage_namespace") != COMMON_CORE_STORAGE_NAMESPACE:
            continue
        work_id = data.get("work_id")
        if not isinstance(work_id, str) or not work_id.strip():
            continue
        report = data.get("report")
        workpaper = data.get("workpaper")
        execution = data.get("execution")
        if (
            not isinstance(report, dict)
            or not isinstance(workpaper, dict)
            or not isinstance(execution, dict)
        ):
            continue
        elements = workpaper.get("elements")
        if not isinstance(elements, (dict, list)) or not elements:
            continue
        quality_review = workpaper.get("quality_review")
        if (
            not isinstance(quality_review, dict)
            or quality_review.get("status") not in COMPLETE_REVIEW_STATUSES
        ):
            continue
        inst_id = str(report.get("instrument_id") or "").strip().upper()
        doc_ver = str(report.get("document_version") or "").strip()
        if inst_id and doc_ver:
            existing.setdefault(inst_id, set()).add(doc_ver)
    return existing


def build_company_task_plan(
    *,
    batch_run_id: str,
    candidate: BatchCandidate,
    output_root: Path,
    company_checkpoint_root: Path,
    extract_snapshot: Mapping[str, Any],
    review_snapshot: Mapping[str, Any],
    knowledge_cutoff: date | str,
    approval_reference: str = DEFAULT_APPROVAL_REFERENCE,
) -> CompanyProfileTaskPlan:
    """Build an explicitly authorized v2 single-company task plan for task_entry."""
    safe_prefix = re.sub(r"[^A-Za-z0-9_.-]+", "-", batch_run_id).strip("._-") or "batch"
    raw_run_id = f"{safe_prefix}-{candidate.instrument_id}"
    if len(raw_run_id) > 80:
        digest = hashlib.sha256(raw_run_id.encode("utf-8")).hexdigest()[:8]
        raw_run_id = f"{safe_prefix[:55]}-{candidate.instrument_id}-{digest}"[:80]
    cutoff_str = (
        knowledge_cutoff.isoformat()
        if isinstance(knowledge_cutoff, date)
        else str(knowledge_cutoff)[:10]
    )
    payload: dict[str, Any] = {
        "schema_version": "company_profile_task_plan.v2",
        "run_id": raw_run_id,
        "authorization_status": "authorized",
        "approval_reference": approval_reference,
        "action": "run",
        "instrument_ids": [candidate.instrument_id],
        "document_versions": {candidate.instrument_id: candidate.content_hash},
        "knowledge_cutoff": cutoff_str,
        "output_root": str(output_root.resolve()),
        "checkpoint_root": str(company_checkpoint_root.resolve()),
        "extract": dict(extract_snapshot),
        "review": dict(review_snapshot),
        "budget": dict(COMPANY_BUDGET),
        **REQUIRED_BATCH_POLICIES,
    }
    return CompanyProfileTaskPlan.model_validate_json(json.dumps(payload))


class _SingleCandidateAssetAccess:
    """Strictly read-only local single-stock asset handle pinned to content_hash."""

    def __init__(self, candidate: BatchCandidate) -> None:
        self.candidate = candidate
        self.asset = candidate.to_asset_dict()

    def get_effective_asset(
        self, instrument_id: str, **kwargs: Any
    ) -> dict[str, Any] | None:
        if instrument_id != self.candidate.instrument_id:
            return None
        requested_year = kwargs.get("fiscal_year")
        if requested_year not in (None, self.candidate.fiscal_year):
            return None
        return dict(self.asset)

    def exact_observation_handle(
        self, request: Any, *, authorized: bool = False, **kwargs: Any
    ) -> dict[str, Any]:
        del kwargs
        if (
            not authorized
            or request.allow_network
            or request.instrument_id != self.candidate.instrument_id
        ):
            raise ValueError("Exact source handle is local and single-stock only")
        if request.expected_content_hash != self.candidate.content_hash:
            raise ValueError("Exact official content_hash pin differs")
        path = Path(self.candidate.canonical_path)
        if _sha256_file(path) != self.candidate.content_hash:
            raise ValueError("Official PDF bytes changed on disk")
        return {
            "path": path,
            "content_length": path.stat().st_size,
            "content_hash": self.candidate.content_hash,
            "file_handle": path.open("rb"),
        }


class _PinnedPdfArtifactStore(BusinessProfilePdfArtifactStore):
    """Serve one pre-parsed PDF artifact from a batch-local cache file."""

    def __init__(
        self,
        *,
        expected_hash: str,
        artifact_path: Path,
        artifact: BusinessProfilePdfArtifact,
    ) -> None:
        self._expected_hash = expected_hash
        self._artifact_path = artifact_path
        self._artifact = artifact

    def artifact_path(
        self,
        source_pdf_path: str | Path,
        *,
        source_content_hash: str,
        extractor_version: str,
        parameter_hash: str | None = None,
        artifact_kind: str = "page_text",
    ) -> Path:
        del source_pdf_path, extractor_version, parameter_hash, artifact_kind
        if source_content_hash != self._expected_hash:
            raise ValueError("PDF artifact request outside bound content_hash")
        return self._artifact_path

    def read_artifact(self, path: str | Path, **kwargs: Any) -> BusinessProfilePdfArtifact:
        del path, kwargs
        return self._artifact


def _resolve_ocr_engine_profile() -> str:
    """Prefer configured/approved GPU OCR profile, falling back to CPU OCR."""
    configured = str(os.environ.get("QUOTE_PDF_ENGINE_PROFILE") or "").strip()
    if configured in {"pdfium_paddleocr_gpu", "pdfium_paddleocr_cpu"}:
        return configured
    gpu_worker = str(os.environ.get("QUOTE_PDF_GPU_OCR_WORKER") or "").strip()
    gpu_approved = (
        str(os.environ.get("QUOTE_PDF_GPU_CANARY_APPROVED") or "").strip().lower()
    )
    if gpu_worker and gpu_approved in {"1", "true", "yes", "on"}:
        return "pdfium_paddleocr_gpu"
    return "pdfium_paddleocr_cpu"


def _preparse_candidate_pdf(
    candidate: BatchCandidate,
    *,
    ocr_fallback_enabled: bool = True,
) -> dict[str, Any]:
    """Parse one candidate PDF locally, detecting pure zero-text scans (6.HM1)."""
    pdf_path = Path(candidate.canonical_path)
    if not pdf_path.is_file():
        return {"status": "parse_failed", "reason": f"pdf_missing:{pdf_path}"}
    actual_hash = _sha256_file(pdf_path)
    if actual_hash != candidate.content_hash:
        return {
            "status": "parse_failed",
            "reason": f"pdf_sha256_mismatch:{actual_hash[:12]}!={candidate.content_hash[:12]}",
        }
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")
    artifact = extractor.extract_file(pdf_path, source_file_id=candidate.asset_id)
    if artifact.status == "parse_failed":
        return {
            "status": "parse_failed",
            "reason": str(artifact.diagnostics.get("failure_class") or "parse_failed"),
            "page_count": artifact.page_count,
        }
    if artifact.diagnostics.get("document_zero_native_text"):
        if not ocr_fallback_enabled:
            return {
                "status": "ocr_required_skipped",
                "reason": "document_zero_native_text:ocr_fallback_disabled",
                "page_count": artifact.page_count,
                "ocr_required_pages": len(artifact.ocr_required_pages),
            }
        try:
            ocr_profile = _resolve_ocr_engine_profile()
            target_pages = list(artifact.ocr_required_pages)
            # ``section_extract`` enforces ``max_ocr_pages=20`` per call; on GPU
            # we process up to ``DEFAULT_ZERO_TEXT_DISCOVERY_PAGES`` (40 pages)
            # in 20-page chunks so Section 3 (MD&A) is covered without full-book
            # OCR, while CPU stays bounded to a single 20-page pass.
            chunk_size = 20
            max_chunks = 2 if ocr_profile == "pdfium_paddleocr_gpu" else 1
            chunks = [
                target_pages[idx : idx + chunk_size]
                for idx in range(0, len(target_pages), chunk_size)
            ][:max_chunks]
            logger.info(
                "[CompanyProfileBatch] running local OCR fallback for %s profile=%s pages=%d chunks=%d",
                candidate.instrument_id,
                ocr_profile,
                sum(len(chunk) for chunk in chunks),
                len(chunks),
            )
            ocr_extractor = BusinessProfilePdfArtifactExtractor(
                engine_profile=ocr_profile
            )
            pdf_bytes = pdf_path.read_bytes()
            merged = artifact
            any_recovered = False
            for chunk in chunks:
                recovered = ocr_extractor.extract_bytes(
                    pdf_bytes,
                    source_file_id=candidate.asset_id,
                    source_pdf_path=str(pdf_path),
                    target_page_numbers=chunk,
                    ocr_mode="section_extract",
                    recovery_policy="force_ocr",
                )
                ocr_execution_failure = recovered.diagnostics.get("ocr_execution_failure")
                chunk_has_text = any(
                    bool(str(page.text or "").strip())
                    and page.native_text_status in {"extracted", "ocr"}
                    for page in recovered.pages
                )
                runtime_unavailable = ocr_execution_failure in {
                    "ocr_model_unhealthy", "ocr_runtime_unavailable", "ocr_worker_startup_failed",
                }
                if (
                    runtime_unavailable
                    and recovered.status != "parse_failed"
                    and not any_recovered
                    and not chunk_has_text
                ):
                    return {
                        "status": "ocr_required_skipped",
                        "reason": str(ocr_execution_failure),
                        "page_count": artifact.page_count,
                        "ocr_required_pages": len(artifact.ocr_required_pages),
                    }
                if recovered.status == "parse_failed" or ocr_execution_failure:
                    return {
                        "status": "parse_failed",
                        "reason": str(recovered.diagnostics.get("failure_class") or ocr_execution_failure or "parse_failed"),
                        "page_count": artifact.page_count,
                    }
                if chunk_has_text:
                    merged = merge_business_profile_pdf_artifacts(merged, recovered)
                    any_recovered = True
                elif not any_recovered:
                    break
            if any_recovered:
                return {
                    "status": "ready",
                    "artifact": merged,
                    "page_count": merged.page_count,
                    "ocr_recovered": True,
                    "ocr_profile": ocr_profile,
                }
        except Exception as exc:  # noqa: BLE001 - unavailable local OCR degrades to skip
            logger.warning(
                "[CompanyProfileBatch] local OCR fallback unavailable for %s: %s",
                candidate.instrument_id,
                exc,
            )
        return {
            "status": "ocr_required_skipped",
            "reason": "document_zero_native_text:ocr_unavailable_or_empty",
            "page_count": artifact.page_count,
            "ocr_required_pages": len(artifact.ocr_required_pages),
        }
    return {
        "status": "ready",
        "artifact": artifact,
        "page_count": artifact.page_count,
        "ocr_recovered": False,
    }


def _extract_budget_metrics(ledger_path: Path) -> tuple[int, int, int]:
    if not ledger_path.is_file():
        return 0, 0, 0
    try:
        ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return 0, 0, 0
    physical_requests = int(ledger.get("physical_requests", 0) or 0)
    conservative_tokens = int(ledger.get("charged_tokens", 0) or 0)
    recoveries_val = ledger.get("recoveries", 0)
    recoveries = (
        len(recoveries_val)
        if isinstance(recoveries_val, list)
        else int(recoveries_val or 0)
    )
    return physical_requests, conservative_tokens, recoveries


def _publish_staged_v3_outputs(
    staged_output_root: Path,
    output_root: Path,
    *,
    expected_instrument_id: str,
    expected_document_version: str,
) -> int:
    """Validate and atomically publish top-level v3 JSON files from staged output.

    Scans only top-level ``*.json`` files inside
    ``staged_output_root / COMMON_CORE_STORAGE_NAMESPACE`` (never copies any
    ``checkpoints/`` or other subdirectory). Refuses to publish any file unless
    all top-level JSON files belong to ``expected_instrument_id`` +
    ``expected_document_version`` and at least one carries a completed
    ``workpaper.quality_review.status`` in ``COMPLETE_REVIEW_STATUSES``.
    Existing destinations must match the same report identity before any write.
    """
    staged_ns = staged_output_root / COMMON_CORE_STORAGE_NAMESPACE
    if not staged_ns.is_dir():
        raise ValueError(f"staged namespace directory missing: {staged_ns}")

    expected_inst = str(expected_instrument_id or "").strip().upper()
    expected_ver = str(expected_document_version or "").strip()
    if not expected_inst or not expected_ver:
        raise ValueError("expected_instrument_id and expected_document_version are required")

    candidates = sorted(
        p for p in staged_ns.iterdir() if p.is_file() and p.suffix == ".json"
    )
    if not candidates:
        raise ValueError(f"no staged v3 JSON files found in {staged_ns}")

    validated_files: list[tuple[str, bytes]] = []
    has_complete_review = False
    for src_path in candidates:
        raw_bytes = src_path.read_bytes()
        try:
            data = json.loads(raw_bytes)
        except ValueError as exc:
            raise ValueError(f"invalid staged JSON in {src_path.name}: {exc}") from exc
        if not isinstance(data, dict):
            raise TypeError(f"staged JSON root must be object: {src_path.name}")
        if data.get("schema_version") != "company_profile_common_core_runtime.v3":
            raise ValueError(f"unexpected staged schema_version in {src_path.name}")
        if data.get("storage_namespace") != COMMON_CORE_STORAGE_NAMESPACE:
            raise ValueError(f"unexpected staged storage_namespace in {src_path.name}")
        work_id = data.get("work_id")
        if not isinstance(work_id, str) or not work_id.strip():
            raise ValueError(f"missing staged work_id in {src_path.name}")
        report = data.get("report")
        workpaper = data.get("workpaper")
        execution = data.get("execution")
        if (
            not isinstance(report, dict)
            or not isinstance(workpaper, dict)
            or not isinstance(execution, dict)
        ):
            raise TypeError(f"incomplete staged v3 structure in {src_path.name}")
        elements = workpaper.get("elements")
        if not isinstance(elements, (dict, list)) or not elements:
            raise ValueError(f"empty staged workpaper elements in {src_path.name}")
        inst_id = str(report.get("instrument_id") or "").strip().upper()
        doc_ver = str(report.get("document_version") or "").strip()
        if inst_id != expected_inst or doc_ver != expected_ver:
            raise ValueError(
                f"staged record identity mismatch in {src_path.name}: "
                f"got ({inst_id}, {doc_ver[:12]}), expected ({expected_inst}, {expected_ver[:12]})"
            )
        quality_review = workpaper.get("quality_review")
        if (
            isinstance(quality_review, dict)
            and quality_review.get("status") in COMPLETE_REVIEW_STATUSES
        ):
            has_complete_review = True
        validated_files.append((src_path.name, raw_bytes))

    if not has_complete_review:
        raise ValueError(
            f"no staged v3 record has complete quality_review for {expected_inst}"
        )

    dest_ns = output_root / COMMON_CORE_STORAGE_NAMESPACE
    dest_ns.mkdir(parents=True, exist_ok=True)
    # Serialize the identity checks and writes across concurrent batch publishers.
    directory_fd = os.open(dest_ns, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        for filename, _ in validated_files:
            dest_path = dest_ns / filename
            try:
                existing = json.loads(dest_path.read_bytes())
            except FileNotFoundError:
                continue
            except ValueError as exc:
                raise ValueError(f"invalid destination JSON in {filename}: {exc}") from exc
            report = existing.get("report") if isinstance(existing, dict) else None
            if (
                not isinstance(report, dict)
                or str(report.get("instrument_id") or "").strip().upper() != expected_inst
                or str(report.get("document_version") or "").strip() != expected_ver
            ):
                raise ValueError(f"destination record identity mismatch in {filename}")

        read_index = (
            _CompanyProfileReadIndex(output_root)
            if (output_root / READ_INDEX_FILENAME).is_file()
            else None
        )
        for filename, raw_bytes in validated_files:
            dest_path = dest_ns / filename
            _write_bytes_atomic(dest_path, raw_bytes)
            if read_index is not None:
                with contextlib.suppress(OSError, sqlite3.Error):
                    read_index.upsert_file(dest_path)
    finally:
        os.close(directory_fd)
    return len(validated_files)


def _build_worker_subprocess_env() -> dict[str, str]:
    """Build subprocess environment inheriting os.environ with QuoteBak temp defaults."""
    env = os.environ.copy()
    default_tmp = str((project_root() / "data" / "QuoteBak").resolve())
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if not str(env.get(key) or "").strip():
            env[key] = default_tmp
    env["PYTHONUNBUFFERED"] = "1"
    env["QUOTE_PDF_NATIVE_SINGLE_WORKER"] = "1"
    return env


def _read_log_tail(log_path: Path, *, max_chars: int = 200) -> str:
    """Return the last non-empty line from a worker log file without unbounded reads."""
    if not log_path.is_file():
        return ""
    try:
        with log_path.open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - 8192), os.SEEK_SET)
            chunk = stream.read()
    except OSError:
        return ""
    lines = [
        line.strip()
        for line in chunk.decode("utf-8", errors="replace").splitlines()
        if line.strip()
    ]
    if not lines:
        return ""
    return lines[-1][-max_chars:]


async def _terminate_subprocess(
    proc: asyncio.subprocess.Process,
    *,
    timeout_seconds: float = DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS,
) -> None:
    """Gracefully terminate a child worker subprocess (SIGTERM -> wait -> SIGKILL)."""
    if proc.returncode is not None:
        return
    with contextlib.suppress(ProcessLookupError):
        proc.terminate()
    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout_seconds)
        return
    except (asyncio.TimeoutError, TimeoutError):
        pass
    except asyncio.CancelledError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(BaseException):
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        raise
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), timeout=5.0)


async def _execute_worker_spec(
    spec_path: Path,
    *,
    llm_config: Any = None,
) -> CompanyBatchOutcome:
    """Execute one isolated company worker spec inside the child process."""
    started = time.monotonic()
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    candidate = BatchCandidate(**spec["candidate"])
    comp_dir = Path(spec["comp_dir"])
    comp_checkpoints = Path(spec["comp_checkpoints"])
    plan_file = Path(spec["plan_file"])
    plan_run_id = str(spec["plan_run_id"])
    plan_action = str(spec.get("action") or "run")
    result_path = Path(spec["result_path"])
    artifact_path_raw = spec.get("artifact_path")

    comp_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = comp_checkpoints / "executions" / plan_run_id / "budget.json"
    storage: ResearchStorageManager | None = None
    outcome: CompanyBatchOutcome | None = None
    try:
        resolved_llm_config = (
            llm_config
            if llm_config is not None
            else UnifiedConfigManager("config").get_llm_config()
        )
        db_path = comp_dir / "research.db"
        storage_cfg = ResearchStorageConfig(
            db_path=str(db_path),
            financials_db_path=str(db_path),
            valuation_db_path=str(db_path),
            interests_db_path=str(db_path),
            quotes_db_path=str(comp_dir / "quotes.db"),
            attach_quotes_db=False,
        )
        storage = ResearchStorageManager(ResearchConfig(storage=storage_cfg))
        storage.initialize()
        register_business_profile_shared_annual_report_asset(
            storage=storage, asset=candidate.to_asset_dict()
        )

        access = _SingleCandidateAssetAccess(candidate)
        artifact_store: _PinnedPdfArtifactStore | None = None
        if artifact_path_raw:
            artifact_file = Path(str(artifact_path_raw))
            artifact = BusinessProfilePdfArtifactStore().read_artifact(
                artifact_file,
                source_file_id=candidate.asset_id,
                source_pdf_path=candidate.canonical_path,
                expected_content_hash=candidate.content_hash,
            )
            artifact_store = _PinnedPdfArtifactStore(
                expected_hash=candidate.content_hash,
                artifact_path=artifact_file,
                artifact=artifact,
            )

        repo = BusinessProfileWorkRepository(
            storage,
            checkpoint_root=comp_checkpoints,
            shared_asset_access=access,
        )
        page_source = OfficialAnnualReportPageSource(
            repo, artifact_store=artifact_store
        )
        result = await task_entry.execute_configured_task(
            action=plan_action,
            storage=storage,
            execution_plan_file=plan_file,
            shared_asset_access=access,
            page_source=page_source,
            llm_config=resolved_llm_config,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception(
            "[CompanyProfileBatchWorker] execution failed for %s",
            candidate.instrument_id,
        )
        req, tok, rec = _extract_budget_metrics(ledger_path)
        outcome = CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=req,
            conservative_tokens=tok,
            recoveries=rec,
            error=f"{type(exc).__name__}: {str(exc)[:300]}",
        )
    finally:
        if storage is not None:
            with contextlib.suppress(Exception):
                storage.close()

    if outcome is None:
        req, tok, rec = _extract_budget_metrics(ledger_path)
        batch_block = result.get("review_batch") or {}
        items = batch_block.get("items") or []
        item = items[0] if len(items) == 1 else {}
        follow = item.get("source_gap_follow_up") or {}
        review_status = item.get("review_status")
        succeeded = (
            result.get("state") == "completed"
            and review_status in COMPLETE_REVIEW_STATUSES
            and follow.get("state") not in BAD_FOLLOW_UP_STATES
        )
        if succeeded:
            outcome = CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="succeeded",
                elapsed_seconds=round(time.monotonic() - started, 3),
                physical_requests=req,
                conservative_tokens=tok,
                recoveries=rec,
                review_status=str(review_status),
            )
        else:
            detail = (
                result.get("stop_reason")
                or batch_block.get("stop_reason")
                or f"state={result.get('state')},review={review_status},follow_up={follow.get('state')}"
            )
            outcome = CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="failed",
                elapsed_seconds=round(time.monotonic() - started, 3),
                physical_requests=req,
                conservative_tokens=tok,
                recoveries=rec,
                review_status=None if review_status is None else str(review_status),
                error=str(detail)[:300],
            )

    _write_json_atomic(result_path, asdict(outcome))
    return outcome


def _run_single_company_worker(
    spec_path: Path,
    *,
    llm_config: Any = None,
) -> int:
    """Run one company worker synchronously from a spec JSON file."""
    outcome = asyncio.run(_execute_worker_spec(spec_path, llm_config=llm_config))
    return 0 if outcome.outcome == "succeeded" else 1


async def _execute_single_company_default(
    *,
    batch_run_id: str,
    candidate: BatchCandidate,
    output_root: Path,
    checkpoint_root: Path,
    extract_snapshot: Mapping[str, Any],
    review_snapshot: Mapping[str, Any],
    llm_config: Any,
    knowledge_cutoff: date,
    pdf_semaphore: asyncio.Semaphore,
    ocr_fallback_enabled: bool,
    pdf_preparser: PdfPreparser | None = None,
    approval_reference: str = DEFAULT_APPROVAL_REFERENCE,
) -> CompanyBatchOutcome:
    """Execute one company in an isolated child subprocess and atomically publish v3 output."""
    del llm_config
    started = time.monotonic()
    preparser = pdf_preparser or (
        lambda cand, ocr_on: _preparse_candidate_pdf(cand, ocr_fallback_enabled=ocr_on)
    )
    async with pdf_semaphore:
        parsed = await asyncio.to_thread(preparser, candidate, ocr_fallback_enabled)
    parse_status = str(parsed.get("status") or "parse_failed")
    if parse_status == "ocr_required_skipped":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="ocr_required_skipped",
            elapsed_seconds=round(time.monotonic() - started, 3),
            error=str(parsed.get("reason") or "document_zero_native_text"),
        )
    if parse_status != "ready":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            error=str(parsed.get("reason") or "pdf_preparse_failed"),
        )

    comp_dir = (checkpoint_root / "runs" / batch_run_id / candidate.instrument_id).resolve()
    comp_checkpoints = comp_dir / "checkpoints"
    staged_output_root = comp_dir / "staged_output"
    comp_dir.mkdir(parents=True, exist_ok=True)
    if staged_output_root.exists():
        shutil.rmtree(staged_output_root, ignore_errors=True)
    staged_output_root.mkdir(parents=True, exist_ok=True)

    artifact_path: Path | None = None
    artifact = parsed.get("artifact")
    if isinstance(artifact, BusinessProfilePdfArtifact):
        try:
            write_result = await asyncio.to_thread(
                BusinessProfilePdfArtifactStore().write,
                artifact,
                source_pdf_path=comp_dir / "pdf_cache" / "source.pdf",
            )
            artifact_path = Path(write_result.artifact_path)
        except Exception as exc:  # noqa: BLE001 - isolate cache persistence failure
            return CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="failed",
                elapsed_seconds=round(time.monotonic() - started, 3),
                error=f"pdf_cache_write_failed:{type(exc).__name__}:{str(exc)[:240]}",
            )

    plan = build_company_task_plan(
        batch_run_id=batch_run_id,
        candidate=candidate,
        output_root=staged_output_root,
        company_checkpoint_root=comp_checkpoints,
        extract_snapshot=extract_snapshot,
        review_snapshot=review_snapshot,
        knowledge_cutoff=knowledge_cutoff,
        approval_reference=approval_reference,
    )
    plan_file = comp_dir / "authorized-plan.json"
    _write_json_atomic(plan_file, plan.model_dump(mode="json"))

    result_path = comp_dir / "worker_result.json"
    if result_path.exists():
        with contextlib.suppress(OSError):
            result_path.unlink()

    spec_path = comp_dir / "worker_spec.json"
    _write_json_atomic(
        spec_path,
        {
            "schema_version": WORKER_SPEC_SCHEMA_VERSION,
            "batch_run_id": batch_run_id,
            "action": plan.action,
            "candidate": asdict(candidate),
            "comp_dir": str(comp_dir),
            "staged_output_root": str(staged_output_root),
            "comp_checkpoints": str(comp_checkpoints),
            "plan_file": str(plan_file),
            "plan_run_id": plan.run_id,
            "artifact_path": str(artifact_path) if artifact_path is not None else None,
            "result_path": str(result_path),
        },
    )

    log_path = comp_dir / "worker.log"
    ledger_path = comp_checkpoints / "executions" / plan.run_id / "budget.json"
    with log_path.open("wb") as log_file:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "research.company_profile.batch_service",
            "--worker",
            str(spec_path),
            cwd=str(project_root()),
            env=_build_worker_subprocess_env(),
            stdout=log_file,
            stderr=asyncio.subprocess.STDOUT,
        )

    try:
        returncode = await proc.wait()
    except asyncio.CancelledError:
        await _terminate_subprocess(proc)
        raise

    worker_outcome: CompanyBatchOutcome | None = None
    if result_path.is_file():
        try:
            raw_result = json.loads(result_path.read_text(encoding="utf-8"))
            if isinstance(raw_result, Mapping):
                worker_outcome = _coerce_outcome(
                    candidate, raw_result, time.monotonic() - started
                )
        except (OSError, ValueError):
            worker_outcome = None

    if worker_outcome is None:
        req, tok, rec = _extract_budget_metrics(ledger_path)
        tail = _read_log_tail(log_path)
        detail = f"worker_exit_code={returncode}" + (f": {tail}" if tail else "")
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=req,
            conservative_tokens=tok,
            recoveries=rec,
            error=detail[:300],
        )

    if worker_outcome.outcome != "succeeded":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome=worker_outcome.outcome,
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=worker_outcome.physical_requests,
            conservative_tokens=worker_outcome.conservative_tokens,
            recoveries=worker_outcome.recoveries,
            review_status=worker_outcome.review_status,
            error=worker_outcome.error,
        )

    try:
        await asyncio.to_thread(
            _publish_staged_v3_outputs,
            staged_output_root,
            output_root,
            expected_instrument_id=candidate.instrument_id,
            expected_document_version=candidate.content_hash,
        )
    except Exception as exc:  # noqa: BLE001 - preserve staged debug artifacts on publish failure
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=worker_outcome.physical_requests,
            conservative_tokens=worker_outcome.conservative_tokens,
            recoveries=worker_outcome.recoveries,
            review_status=worker_outcome.review_status,
            error=f"publish_failed:{type(exc).__name__}:{str(exc)[:240]}",
        )

    shutil.rmtree(comp_dir, ignore_errors=True)
    return CompanyBatchOutcome(
        instrument_id=candidate.instrument_id,
        name=candidate.name,
        outcome="succeeded",
        elapsed_seconds=round(time.monotonic() - started, 3),
        physical_requests=worker_outcome.physical_requests,
        conservative_tokens=worker_outcome.conservative_tokens,
        recoveries=worker_outcome.recoveries,
        review_status=worker_outcome.review_status,
    )


def _coerce_outcome(
    candidate: BatchCandidate,
    raw: CompanyBatchOutcome | Mapping[str, Any],
    elapsed_seconds: float,
) -> CompanyBatchOutcome:
    if isinstance(raw, CompanyBatchOutcome):
        return raw
    status = str(raw.get("outcome") or raw.get("status") or "failed").strip().lower()
    if status in {"succeeded", "success", "completed"}:
        outcome = "succeeded"
    elif status == "ocr_required_skipped":
        outcome = "ocr_required_skipped"
    else:
        outcome = "failed"
    return CompanyBatchOutcome(
        instrument_id=candidate.instrument_id,
        name=candidate.name,
        outcome=outcome,
        elapsed_seconds=round(float(raw.get("elapsed_seconds", elapsed_seconds)), 3),
        physical_requests=int(raw.get("physical_requests", 0) or 0),
        conservative_tokens=int(raw.get("conservative_tokens", 0) or 0),
        recoveries=int(raw.get("recoveries", 0) or 0),
        review_status=(
            None if raw.get("review_status") is None else str(raw.get("review_status"))
        ),
        error=None if raw.get("error") is None else str(raw.get("error"))[:300],
    )


def _format_duration(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "-"
    total_sec = round(seconds)
    hours, rem = divmod(total_sec, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h{minutes:02d}m"
    if minutes > 0:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def format_batch_progress_message(snapshot: Mapping[str, Any]) -> str:
    """Format a compact Telegram Markdown progress card for the batch run."""
    phase = str(snapshot.get("phase") or "running")
    icon = {
        "running": "⏳",
        "completed": "✅",
        "dry_run": "🧪",
        "stopped": "🛑",
        "circuit_broken": "🚨",
        "failed": "❌",
    }.get(phase, "📊")
    fiscal_year = snapshot.get("fiscal_year", DEFAULT_FISCAL_YEAR)
    run_id = snapshot.get("run_id", "-")
    total = int(snapshot.get("target_count", 0) or 0)
    completed = int(snapshot.get("completed", 0) or 0)
    skipped = int(snapshot.get("skipped_existing", 0) or 0)
    succeeded = int(snapshot.get("succeeded", 0) or 0)
    failed = int(snapshot.get("failed", 0) or 0)
    ocr_skipped = int(snapshot.get("ocr_skipped", 0) or 0)
    in_flight = int(snapshot.get("in_flight", 0) or 0)
    pct = (completed / total * 100.0) if total > 0 else 100.0
    rate_cph = float(snapshot.get("rate_cph", 0.0) or 0.0)
    elapsed_sec = float(snapshot.get("elapsed_seconds", 0.0) or 0.0)
    eta_hours = snapshot.get("eta_hours")
    eta_text = (
        f"{float(eta_hours):.1f}h"
        if eta_hours is not None
        else "-"
    )
    req = int(snapshot.get("physical_requests", 0) or 0)
    tokens = int(snapshot.get("conservative_tokens", 0) or 0)
    recoveries = int(snapshot.get("recoveries", 0) or 0)

    lines = [
        f"{icon} *公司画像批量处理* (`{fiscal_year}` | `{phase}`)",
        f"批次: `{run_id}`",
        f"进度: `{completed}/{total}` (`{pct:.1f}%`) | 跳过已有: `{skipped}`",
        (
            f"明细: 成功 `{succeeded}` | 失败 `{failed}` | "
            f"零文本跳过 `{ocr_skipped}` | 进行中 `{in_flight}`"
        ),
        (
            f"速度: `{rate_cph:.1f}` 家/小时 | 已耗时 `{_format_duration(elapsed_sec)}` | "
            f"预计剩余 `{eta_text}`"
        ),
        f"资源: 请求 `{req}` | 保守Token `{tokens:,}` | 恢复 `{recoveries}`",
    ]
    st_policy = snapshot.get("st_inclusion_policy")
    has_st_breakdown = any(
        key in snapshot
        for key in (
            "non_st_candidates",
            "st_candidates",
            "non_st_target_count",
            "st_target_count",
        )
    )
    if has_st_breakdown:
        non_st_cands = int(snapshot.get("non_st_candidates", 0) or 0)
        st_cands = int(snapshot.get("st_candidates", 0) or 0)
        non_st_target = int(snapshot.get("non_st_target_count", 0) or 0)
        st_target = int(snapshot.get("st_target_count", 0) or 0)
        policy_suffix = f" (`{st_policy}`)" if st_policy else ""
        lines.append(
            f"结构{policy_suffix}: 非ST 候选 `{non_st_cands}`/待办 `{non_st_target}` | "
            f"`ST/*ST` 候选 `{st_cands}`/待办 `{st_target}`"
        )
    elif st_policy:
        lines.append(f"ST策略: `{st_policy}`")
    st_done_succ = int(snapshot.get("st_succeeded", 0) or 0)
    st_done_fail = int(snapshot.get("st_failed", 0) or 0)
    st_done_ocr = int(snapshot.get("st_ocr_skipped", 0) or 0)
    if st_done_succ or st_done_fail or st_done_ocr:
        lines.append(
            f"`ST/*ST` 进度: 成功 `{st_done_succ}` | 失败 `{st_done_fail}` | "
            f"零文本跳过 `{st_done_ocr}`"
        )
    if phase == "dry_run":
        est_hours = snapshot.get("estimated_hours")
        est_text = f"{float(est_hours):.1f}h" if est_hours is not None else "-"
        lines.append(
            f"预检: 有效候选 `{snapshot.get('total_candidates', 0)}` | "
            f"待处理 `{total}` | 预计耗时 `{est_text}` (0 LLM调用)"
        )
    stop_reason = snapshot.get("stop_reason")
    if stop_reason:
        lines.append(f"原因: `{stop_reason}`")
    recent_failures = list(snapshot.get("recent_failures") or [])[-3:]
    if recent_failures:
        lines.append("最近失败:")
        for item in recent_failures:
            code = item.get("instrument_id", "?")
            reason = str(item.get("reason") or "failed")[:80]
            lines.append(f"• `{code}`: {reason}")
    return "\n".join(lines)


async def _emit_progress(
    callback: ProgressCallback | None,
    snapshot: Mapping[str, Any],
    *,
    timeout_seconds: float | None = 30.0,
) -> None:
    if callback is None:
        return
    message = format_batch_progress_message(snapshot)
    try:
        maybe = callback(message)
        if asyncio.iscoroutine(maybe) or isinstance(maybe, Awaitable):
            if timeout_seconds is not None:
                await asyncio.wait_for(maybe, timeout=timeout_seconds)
            else:
                await maybe
    except Exception as exc:  # noqa: BLE001 - Telegram hiccup must never crash batch
        logger.warning("[CompanyProfileBatch] progress callback failed: %s", exc)


async def run_company_profile_annual_batch(
    *,
    fiscal_year: int | str = DEFAULT_FISCAL_YEAR,
    concurrency: int | str = DEFAULT_CONCURRENCY,
    pdf_workers: int | str = DEFAULT_PDF_WORKERS,
    launch_stagger_seconds: float | str = DEFAULT_LAUNCH_STAGGER_SECONDS,
    limit: int | str = 0,
    exchanges: str | Sequence[str] | None = None,
    instrument_ids: str | Sequence[str] | None = None,
    st_inclusion_policy: str | None = DEFAULT_ST_INCLUSION_POLICY,
    skip_existing: bool | str = True,
    dry_run: bool | str = False,
    progress_interval_seconds: float | str = DEFAULT_PROGRESS_INTERVAL_SECONDS,
    progress_every_companies: int | str = DEFAULT_PROGRESS_EVERY_COMPANIES,
    log_every_companies: int | str = DEFAULT_LOG_EVERY_COMPANIES,
    log_interval_seconds: float | str = DEFAULT_LOG_INTERVAL_SECONDS,
    max_consecutive_failures: int | str = DEFAULT_MAX_CONSECUTIVE_FAILURES,
    ocr_fallback_enabled: bool | str = True,
    output_root: str | Path | None = None,
    checkpoint_root: str | Path | None = None,
    db_dir: str | Path = "data",
    llm_config: Any = None,
    company_executor: CompanyExecutor | None = None,
    pdf_preparser: PdfPreparser | None = None,
    progress_callback: ProgressCallback | None = None,
    notify_on_complete: bool = True,
    approval_reference: str = DEFAULT_APPROVAL_REFERENCE,
    run_id: str | None = None,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Run the authoritative company-profile annual batch pipeline."""
    fy = _coerce_int(fiscal_year, DEFAULT_FISCAL_YEAR, min_value=2000, max_value=2100)
    conc = _coerce_int(
        concurrency,
        DEFAULT_CONCURRENCY,
        min_value=MIN_CONCURRENCY,
        max_value=MAX_CONCURRENCY,
    )
    pdf_w = _coerce_int(
        pdf_workers,
        DEFAULT_PDF_WORKERS,
        min_value=MIN_PDF_WORKERS,
        max_value=MAX_PDF_WORKERS,
    )
    stagger = _coerce_float(
        launch_stagger_seconds, DEFAULT_LAUNCH_STAGGER_SECONDS, min_value=0.0
    )
    lim = _coerce_int(limit, 0, min_value=0)
    st_policy = _normalize_st_inclusion_policy(st_inclusion_policy)
    skip_exist = _coerce_bool(skip_existing, True)
    is_dry_run = _coerce_bool(dry_run, False)
    prog_interval = _coerce_float(
        progress_interval_seconds, DEFAULT_PROGRESS_INTERVAL_SECONDS, min_value=1.0
    )
    prog_every = _coerce_int(
        progress_every_companies, DEFAULT_PROGRESS_EVERY_COMPANIES, min_value=1
    )
    log_every = _coerce_int(
        log_every_companies, DEFAULT_LOG_EVERY_COMPANIES, min_value=1
    )
    log_interval = _coerce_float(
        log_interval_seconds, DEFAULT_LOG_INTERVAL_SECONDS, min_value=1.0
    )
    max_consec_fail = _coerce_int(
        max_consecutive_failures, DEFAULT_MAX_CONSECUTIVE_FAILURES, min_value=0
    )
    ocr_enabled = _coerce_bool(ocr_fallback_enabled, True)

    resolved_output_root = _resolve_path(
        resolve_default_output_root(output_root), base_dir=base_dir
    )
    resolved_checkpoint_root = _resolve_path(
        checkpoint_root if checkpoint_root is not None else DEFAULT_BATCH_CHECKPOINT_ROOT,
        base_dir=base_dir,
    )
    resolved_checkpoint_root.mkdir(parents=True, exist_ok=True)
    progress_file = resolved_checkpoint_root / "batch_progress.json"

    now_sh = get_shanghai_time()
    batch_run_id = run_id or f"cp-batch-{fy}-{now_sh.strftime('%Y%m%d%H%M%S')}"
    started_at_iso = now_sh.isoformat()
    started_mono = time.monotonic()

    await worker_context.yield_checkpoint(phase="discovering", completed=0, total=0)

    existing_versions = (
        await asyncio.to_thread(find_existing_document_versions, resolved_output_root)
        if (skip_exist or st_policy == "existing_profiled_st")
        else {}
    )
    candidates = await asyncio.to_thread(
        discover_batch_candidates,
        fiscal_year=fy,
        db_dir=db_dir,
        exchanges=exchanges,
        instrument_ids=instrument_ids,
        st_inclusion_policy=st_policy,
        existing_profiled_instruments=(
            existing_versions.keys()
            if st_policy == "existing_profiled_st"
            else None
        ),
        base_dir=base_dir,
    )
    st_candidates = sum(1 for cand in candidates if cand.is_st)
    non_st_candidates = len(candidates) - st_candidates
    pending: list[BatchCandidate] = []
    skipped_existing = 0
    st_skipped_existing = 0
    for cand in candidates:
        if skip_exist and cand.content_hash in existing_versions.get(
            cand.instrument_id, set()
        ):
            skipped_existing += 1
            if cand.is_st:
                st_skipped_existing += 1
            continue
        pending.append(cand)
    non_st_skipped_existing = skipped_existing - st_skipped_existing
    if lim > 0:
        pending = pending[:lim]

    target_count = len(pending)
    st_target_count = sum(1 for cand in pending if cand.is_st)
    non_st_target_count = target_count - st_target_count
    succeeded = 0
    failed = 0
    ocr_skipped = 0
    st_succeeded = 0
    st_failed = 0
    st_ocr_skipped = 0
    in_flight = 0
    consecutive_failures = 0
    physical_requests = 0
    conservative_tokens = 0
    recoveries = 0
    recent_failures: list[dict[str, Any]] = []
    stop_reason: str | None = None
    phase = "running"

    sanitized_params = {
        "fiscal_year": fy,
        "concurrency": conc,
        "pdf_workers": pdf_w,
        "launch_stagger_seconds": stagger,
        "limit": lim,
        "exchanges": sorted(_normalize_exchanges(exchanges) or ()),
        "instrument_ids_count": len(_coerce_str_list(instrument_ids, upper=True)),
        "st_inclusion_policy": st_policy,
        "skip_existing": skip_exist,
        "dry_run": is_dry_run,
        "progress_interval_seconds": prog_interval,
        "progress_every_companies": prog_every,
        "log_every_companies": log_every,
        "max_consecutive_failures": max_consec_fail,
        "ocr_fallback_enabled": ocr_enabled,
        "output_root": str(resolved_output_root),
        "checkpoint_root": str(resolved_checkpoint_root),
    }

    def _build_snapshot(
        current_phase: str,
        *,
        estimated_hours: float | None = None,
    ) -> dict[str, Any]:
        completed = succeeded + failed + ocr_skipped
        elapsed = max(0.0, time.monotonic() - started_mono)
        rate_cph = (completed / (elapsed / 3600.0)) if (completed > 0 and elapsed > 0) else 0.0
        remaining = max(0, target_count - completed)
        eta_hours = (remaining / rate_cph) if (rate_cph > 0 and remaining > 0) else (
            0.0 if remaining == 0 else None
        )
        snap: dict[str, Any] = {
            "schema_version": BATCH_PROGRESS_SCHEMA_VERSION,
            "run_id": batch_run_id,
            "fiscal_year": fy,
            "phase": current_phase,
            "started_at": started_at_iso,
            "updated_at": get_shanghai_time().isoformat(),
            "elapsed_seconds": round(elapsed, 2),
            "st_inclusion_policy": st_policy,
            "total_candidates": len(candidates),
            "non_st_candidates": non_st_candidates,
            "st_candidates": st_candidates,
            "skipped_existing": skipped_existing,
            "non_st_skipped_existing": non_st_skipped_existing,
            "st_skipped_existing": st_skipped_existing,
            "target_count": target_count,
            "non_st_target_count": non_st_target_count,
            "st_target_count": st_target_count,
            "completed": completed,
            "succeeded": succeeded,
            "failed": failed,
            "ocr_skipped": ocr_skipped,
            "st_succeeded": st_succeeded,
            "st_failed": st_failed,
            "st_ocr_skipped": st_ocr_skipped,
            "in_flight": in_flight,
            "consecutive_failures": consecutive_failures,
            "rate_cph": round(rate_cph, 2),
            "eta_hours": None if eta_hours is None else round(eta_hours, 2),
            "physical_requests": physical_requests,
            "conservative_tokens": conservative_tokens,
            "recoveries": recoveries,
            "recent_failures": list(recent_failures[-5:]),
            "stop_reason": stop_reason,
            "progress_file": str(progress_file),
            "parameters": sanitized_params,
        }
        if estimated_hours is not None:
            snap["estimated_hours"] = round(estimated_hours, 2)
        return snap

    if is_dry_run:
        # Calibrated from S3 (concurrency 10 -> ~14-16 cph; concurrency 16 -> ~20-24 cph).
        est_cph = max(1.0, conc * 1.4)
        est_hours = (target_count / est_cph) if target_count > 0 else 0.0
        snap = _build_snapshot("dry_run", estimated_hours=est_hours)
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase="dry_run",
            completed=0,
            total=target_count,
            skipped=skipped_existing,
        )
        summary_text = format_batch_progress_message(snap)
        logger.info(
            "[CompanyProfileBatch] dry_run run_id=%s fiscal_year=%d st_policy=%s "
            "total_candidates=%d (non_st=%d st=%d) skipped_existing=%d (non_st=%d st=%d) "
            "pending=%d (non_st=%d st=%d) est_hours=%.1f output_root=%s",
            batch_run_id,
            fy,
            st_policy,
            len(candidates),
            non_st_candidates,
            st_candidates,
            skipped_existing,
            non_st_skipped_existing,
            st_skipped_existing,
            target_count,
            non_st_target_count,
            st_target_count,
            est_hours,
            resolved_output_root,
        )
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "dry_run", "summary": summary_text}

    if target_count == 0:
        snap = _build_snapshot("completed")
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase="completed",
            completed=0,
            total=0,
            succeeded=0,
            failed=0,
            skipped=skipped_existing,
        )
        summary_text = format_batch_progress_message(snap)
        logger.info(
            "[CompanyProfileBatch] completed_empty run_id=%s st_policy=%s "
            "total_candidates=%d (non_st=%d st=%d) skipped_existing=%d (non_st=%d st=%d)",
            batch_run_id,
            st_policy,
            len(candidates),
            non_st_candidates,
            st_candidates,
            skipped_existing,
            non_st_skipped_existing,
            st_skipped_existing,
        )
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "success", "summary": summary_text}

    # Prepare default authoritative execution wiring once per batch.
    extract_snap: dict[str, Any] = {}
    review_snap: dict[str, Any] = {}
    resolved_llm_config = llm_config
    if company_executor is None:
        resolved_output_root.mkdir(parents=True, exist_ok=True)
        if resolved_llm_config is None:
            resolved_llm_config = UnifiedConfigManager("config").get_llm_config()
        extract_snap = logical_route_snapshot(
            resolved_llm_config, "semantic_extraction", member_timeout_envelope=True
        )
        review_snap = logical_route_snapshot(
            resolved_llm_config, "workpaper_review", member_timeout_envelope=True
        )

    knowledge_cutoff_date = now_sh.date()
    pdf_semaphore = asyncio.Semaphore(pdf_w)

    async def _run_one(cand: BatchCandidate) -> CompanyBatchOutcome:
        t0 = time.monotonic()
        if company_executor is not None:
            if pdf_preparser is not None:
                async with pdf_semaphore:
                    parsed = await asyncio.to_thread(pdf_preparser, cand, ocr_enabled)
                p_status = str(parsed.get("status") or "ready")
                if p_status == "ocr_required_skipped":
                    return CompanyBatchOutcome(
                        instrument_id=cand.instrument_id,
                        name=cand.name,
                        outcome="ocr_required_skipped",
                        elapsed_seconds=round(time.monotonic() - t0, 3),
                        error=str(parsed.get("reason") or "document_zero_native_text"),
                    )
                if p_status != "ready":
                    return CompanyBatchOutcome(
                        instrument_id=cand.instrument_id,
                        name=cand.name,
                        outcome="failed",
                        elapsed_seconds=round(time.monotonic() - t0, 3),
                        error=str(parsed.get("reason") or "pdf_preparse_failed"),
                    )
            try:
                raw = await company_executor(
                    cand, resolved_output_root, resolved_checkpoint_root
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                return CompanyBatchOutcome(
                    instrument_id=cand.instrument_id,
                    name=cand.name,
                    outcome="failed",
                    elapsed_seconds=round(time.monotonic() - t0, 3),
                    error=f"{type(exc).__name__}: {str(exc)[:300]}",
                )
            return _coerce_outcome(cand, raw, time.monotonic() - t0)
        return await _execute_single_company_default(
            batch_run_id=batch_run_id,
            candidate=cand,
            output_root=resolved_output_root,
            checkpoint_root=resolved_checkpoint_root,
            extract_snapshot=extract_snap,
            review_snapshot=review_snap,
            llm_config=resolved_llm_config,
            knowledge_cutoff=knowledge_cutoff_date,
            pdf_semaphore=pdf_semaphore,
            ocr_fallback_enabled=ocr_enabled,
            pdf_preparser=pdf_preparser,
            approval_reference=approval_reference,
        )

    logger.info(
        "[CompanyProfileBatch] start run_id=%s fiscal_year=%d st_policy=%s "
        "total_candidates=%d (non_st=%d st=%d) skipped_existing=%d (non_st=%d st=%d) "
        "target_count=%d (non_st=%d st=%d) concurrency=%d pdf_workers=%d stagger=%.1fs "
        "output_root=%s",
        batch_run_id,
        fy,
        st_policy,
        len(candidates),
        non_st_candidates,
        st_candidates,
        skipped_existing,
        non_st_skipped_existing,
        st_skipped_existing,
        target_count,
        non_st_target_count,
        st_target_count,
        conc,
        pdf_w,
        stagger,
        resolved_output_root,
    )
    init_snap = _build_snapshot("running")
    _write_json_atomic(progress_file, init_snap)
    await _emit_progress(progress_callback, init_snap)

    queue = list(pending)
    active: dict[asyncio.Task[CompanyBatchOutcome], BatchCandidate] = {}
    last_launch_mono: float | None = None
    last_push_mono = started_mono
    last_push_completed = 0
    last_log_mono = started_mono
    last_log_completed = 0
    circuit_broken = False

    async def _handle_completed_task(
        task: asyncio.Task[CompanyBatchOutcome],
        cand: BatchCandidate,
    ) -> None:
        nonlocal succeeded, failed, ocr_skipped, in_flight
        nonlocal st_succeeded, st_failed, st_ocr_skipped
        nonlocal consecutive_failures, physical_requests, conservative_tokens, recoveries
        nonlocal last_push_mono, last_push_completed, last_log_mono, last_log_completed
        nonlocal circuit_broken, stop_reason, phase

        in_flight = max(0, in_flight - 1)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            outcome = CompanyBatchOutcome(
                instrument_id=cand.instrument_id,
                name=cand.name,
                outcome="failed",
                elapsed_seconds=0.0,
                error=f"{type(exc).__name__}: {str(exc)[:300]}",
            )
        else:
            outcome = task.result()

        physical_requests += outcome.physical_requests
        conservative_tokens += outcome.conservative_tokens
        recoveries += outcome.recoveries

        if outcome.outcome == "succeeded":
            succeeded += 1
            if cand.is_st:
                st_succeeded += 1
            consecutive_failures = 0
        elif outcome.outcome == "ocr_required_skipped":
            ocr_skipped += 1
            if cand.is_st:
                st_ocr_skipped += 1
        else:
            failed += 1
            if cand.is_st:
                st_failed += 1
            consecutive_failures += 1
            recent_failures.append(
                {
                    "instrument_id": outcome.instrument_id,
                    "name": outcome.name,
                    "reason": outcome.error or "failed",
                    "at": get_shanghai_time().isoformat(),
                }
            )
            if len(recent_failures) > 20:
                del recent_failures[:-20]

        completed = succeeded + failed + ocr_skipped
        logger.info(
            "[CompanyProfileBatch] company_done run_id=%s instrument_id=%s outcome=%s "
            "elapsed=%.1fs completed=%d/%d succeeded=%d failed=%d ocr_skipped=%d "
            "req=%d tokens=%d recoveries=%d%s",
            batch_run_id,
            outcome.instrument_id,
            outcome.outcome,
            outcome.elapsed_seconds,
            completed,
            target_count,
            succeeded,
            failed,
            ocr_skipped,
            outcome.physical_requests,
            outcome.conservative_tokens,
            outcome.recoveries,
            f" error={outcome.error}" if outcome.error else "",
        )

        if max_consec_fail > 0 and consecutive_failures >= max_consec_fail:
            circuit_broken = True
            phase = "circuit_broken"
            stop_reason = f"circuit_breaker:consecutive_failures={consecutive_failures}"

        snap = _build_snapshot(phase)
        _write_json_atomic(progress_file, snap)

        now_mono = time.monotonic()
        if (
            completed - last_log_completed >= log_every
            or (now_mono - last_log_mono >= log_interval and completed > last_log_completed)
            or circuit_broken
        ):
            last_log_completed = completed
            last_log_mono = now_mono
            logger.info(
                "[CompanyProfileBatch] summary run_id=%s phase=%s completed=%d/%d (%.1f%%) "
                "succeeded=%d failed=%d ocr_skipped=%d in_flight=%d rate=%.1f/hr "
                "elapsed=%.1fs eta=%s req=%d tokens=%d recoveries=%d",
                batch_run_id,
                snap["phase"],
                completed,
                target_count,
                (completed / target_count * 100.0) if target_count else 100.0,
                succeeded,
                failed,
                ocr_skipped,
                in_flight,
                snap["rate_cph"],
                snap["elapsed_seconds"],
                snap["eta_hours"],
                physical_requests,
                conservative_tokens,
                recoveries,
            )

        await worker_context.yield_checkpoint(
            phase=snap["phase"],
            completed=completed,
            total=target_count,
            succeeded=succeeded,
            failed=failed,
            skipped=skipped_existing,
            ocr_skipped=ocr_skipped,
            in_flight=in_flight,
            rate_cph=snap["rate_cph"],
            eta_hours=snap["eta_hours"],
        )

        if not circuit_broken and (
            completed - last_push_completed >= prog_every
            or (now_mono - last_push_mono >= prog_interval and completed > last_push_completed)
        ):
            last_push_completed = completed
            last_push_mono = now_mono
            await _emit_progress(progress_callback, snap)

    try:
        while (queue and not circuit_broken) or active:
            # Launch new tasks up to concurrency cap while respecting stagger.
            while queue and not circuit_broken and len(active) < conc:
                if stagger > 0 and last_launch_mono is not None:
                    wait_sec = stagger - (time.monotonic() - last_launch_mono)
                    if wait_sec > 0:
                        if active:
                            done, _ = await asyncio.wait(
                                list(active.keys()),
                                timeout=wait_sec,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            for finished in done:
                                cand = active.pop(finished)
                                await _handle_completed_task(finished, cand)
                            if circuit_broken:
                                break
                            continue
                        await asyncio.sleep(wait_sec)
                if circuit_broken or not queue:
                    break
                next_cand = queue.pop(0)
                task = asyncio.create_task(_run_one(next_cand))
                active[task] = next_cand
                in_flight += 1
                last_launch_mono = time.monotonic()
                await worker_context.yield_checkpoint(
                    phase=phase,
                    completed=succeeded + failed + ocr_skipped,
                    total=target_count,
                    succeeded=succeeded,
                    failed=failed,
                    skipped=skipped_existing,
                    ocr_skipped=ocr_skipped,
                    in_flight=in_flight,
                )

            if circuit_broken:
                for pending_task in list(active.keys()):
                    pending_task.cancel()
                if active:
                    await asyncio.gather(*active.keys(), return_exceptions=True)
                    active.clear()
                    in_flight = 0
                break

            if active:
                done, _ = await asyncio.wait(
                    list(active.keys()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for finished in done:
                    cand = active.pop(finished)
                    await _handle_completed_task(finished, cand)
                    if circuit_broken:
                        break
    except asyncio.CancelledError:
        for pending_task in list(active.keys()):
            pending_task.cancel()
        if active:
            with contextlib.suppress(Exception):
                await asyncio.gather(*active.keys(), return_exceptions=True)
            active.clear()
        in_flight = 0
        phase = "stopped"
        stop_reason = "operator_stop_or_cancelled"
        stopped_snap = _build_snapshot("stopped")
        _write_json_atomic(progress_file, stopped_snap)
        logger.warning(
            "[CompanyProfileBatch] stopped run_id=%s completed=%d/%d succeeded=%d "
            "failed=%d ocr_skipped=%d elapsed=%.1fs",
            batch_run_id,
            stopped_snap["completed"],
            target_count,
            succeeded,
            failed,
            ocr_skipped,
            stopped_snap["elapsed_seconds"],
        )
        with contextlib.suppress(BaseException):
            await _emit_progress(progress_callback, stopped_snap, timeout_seconds=10.0)
        raise

    if circuit_broken:
        final_snap = _build_snapshot("circuit_broken")
        final_status = "circuit_broken"
    else:
        phase = "completed"
        final_snap = _build_snapshot("completed")
        final_status = "success" if failed == 0 else "partial"

    _write_json_atomic(progress_file, final_snap)
    await worker_context.yield_checkpoint(
        phase=final_snap["phase"],
        completed=final_snap["completed"],
        total=target_count,
        succeeded=succeeded,
        failed=failed,
        skipped=skipped_existing,
        ocr_skipped=ocr_skipped,
        in_flight=0,
        rate_cph=final_snap["rate_cph"],
        eta_hours=0.0,
    )
    summary_text = format_batch_progress_message(final_snap)
    logger.info(
        "[CompanyProfileBatch] finished run_id=%s status=%s st_policy=%s completed=%d/%d "
        "succeeded=%d (st=%d) failed=%d (st=%d) ocr_skipped=%d (st=%d) "
        "elapsed=%.1fs req=%d tokens=%d recoveries=%d",
        batch_run_id,
        final_status,
        st_policy,
        final_snap["completed"],
        target_count,
        succeeded,
        st_succeeded,
        failed,
        st_failed,
        ocr_skipped,
        st_ocr_skipped,
        final_snap["elapsed_seconds"],
        physical_requests,
        conservative_tokens,
        recoveries,
    )
    if circuit_broken or notify_on_complete:
        await _emit_progress(progress_callback, final_snap)
    return {**final_snap, "status": final_status, "summary": summary_text}


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Company-profile annual batch isolated worker entrypoint"
    )
    parser.add_argument(
        "--worker",
        type=Path,
        required=True,
        help="Path to per-company worker_spec.json",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return _run_single_company_worker(args.worker)


if __name__ == "__main__":
    raise SystemExit(_main())
