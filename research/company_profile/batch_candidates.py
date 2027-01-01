"""Batch constants, candidate discovery, task planning, PDF preparsing, and staged V3 publishing."""

from __future__ import annotations

import logging
import contextlib
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import sys
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from research.company_profile.operations import DEFAULT_OUTPUT_ROOT
from research.company_profile.reads import (
    CompanyProfileReadService,
    READ_INDEX_FILENAME,
    _CompanyProfileReadIndex,
)
from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE
from research.company_profile.task_entry import CompanyProfileTaskPlan
from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
from research.company_profile.workpaper_llm import FOCUSED_REVIEW_SECTION_GUIDE_VERSION
from research.company_profile.workpaper_metric_format import EXACT_DECIMAL_METRIC_FORMAT_POLICY
from research.company_profile.workpaper_review import (
    DEFAULT_FOCUSED_REVIEW_SHARD_SIZE,
    REVIEW_LOCAL_ADDITIONS_POLICY,
)
from research.company_profile.workpaper_semantic_policy import SEMANTIC_BOUNDARY_POLICY
from research.document_processing.annual_report_pdf_artifacts import (
    BusinessProfilePdfArtifact,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    merge_business_profile_pdf_artifacts,
)
from typing import Any
from utils.llm.models import project_root

logger = logging.getLogger("research.company_profile.batch_service")

def _get_ocr_engine_profile() -> str:
    facade = sys.modules.get('research.company_profile.batch_service')
    if facade is not None:
        return facade._resolve_ocr_engine_profile()
    return _resolve_ocr_engine_profile()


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

UPDATE_STRATEGIES = frozenset(
    {"auto", "triage_only", "revisions_only", "reconcile_only", "incremental_only", "full_only"}
)

DEFAULT_UPDATE_STRATEGY = "auto"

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
    is_delisted: bool = False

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
    fiscal_year: int | None = None
    update_mode: str | None = None
    change_tier: str | None = None
    evolution_id: str | None = None
    reconciliation_status: str | None = None
    reconciliation_error: str | None = None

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

def _normalize_update_strategy(value: Any) -> str:
    if value is None:
        return DEFAULT_UPDATE_STRATEGY
    if isinstance(value, bool):
        raise ValueError(f"Unsupported update_strategy: {value!r}")
    text = str(value).strip().lower()
    if not text:
        return DEFAULT_UPDATE_STRATEGY
    if text not in UPDATE_STRATEGIES:
        allowed = ", ".join(sorted(UPDATE_STRATEGIES))
        raise ValueError(
            f"Unsupported update_strategy: {value!r} (expected one of: {allowed})"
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
    include_delisted_backfill: bool = False,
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

    Officially delisted, inactive, or delisting-period (name contains ``"退"``)
    instruments are excluded by default; pass ``include_delisted_backfill=True``
    to include delisted stocks that have a local-valid full annual report PDF.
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
        query = (
            f"SELECT {', '.join(select_cols)} FROM instruments"
            if include_delisted_backfill
            else f"SELECT {', '.join(select_cols)} FROM instruments WHERE is_active = 1"
        )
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
            delisted_date = str(row["delisted_date"] or "").strip()
            is_active = int(row["is_active"] if row["is_active"] is not None else 1)
            name = str(row["name"] or "").strip()
            is_delisted_row = (
                is_active == 0 or status == "delisted" or bool(delisted_date) or ("退" in name)
            )
            if is_delisted_row and not include_delisted_backfill:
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
                "is_delisted": is_delisted_row,
            }

    if not active_stocks:
        return []

    by_code: dict[str, BatchCandidate] = {}
    with _open_readonly_sqlite(research_db) as rconn:
        rep_cols = {str(r[1]) for r in rconn.execute("PRAGMA table_info(effective_annual_reports)")}
        dec_filter = "AND e.decision_state = 'current'" if "decision_state" in rep_cols else ""
        rows = rconn.execute(
            f"""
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
              {dec_filter}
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
                is_delisted=bool(stock.get("is_delisted", False)),
            )

    if requested_ids:
        return [by_code[code] for code in requested_ids if code in by_code]
    return [by_code[code] for code in sorted(by_code)]


def discover_triage_universe(
    *,
    db_dir: str | Path = "data",
    exchanges: str | Sequence[str] | None = None,
    instrument_ids: str | Sequence[str] | None = None,
    st_inclusion_policy: str | None = DEFAULT_ST_INCLUSION_POLICY,
    include_delisted_backfill: bool = False,
    existing_profiled_instruments: Collection[str] | None = None,
    output_root: str | Path | None = None,
    base_dir: Path | None = None,
) -> list[str]:
    """Return canonical A-share IDs for ``triage_only`` without dropping L0 assets.

    Preserves missing-PDF, ``ambiguous``, ``withdrawn_without_replacement``, and
    explicitly requested delisted stocks so ``ChangeTriageEngine`` accurately
    counts ``L0`` alongside ``R0/R1/I1/F1/F2``.
    """
    policy = _normalize_st_inclusion_policy(st_inclusion_policy)
    resolved_db_dir = _resolve_path(db_dir, base_dir=base_dir)
    quotes_db = resolved_db_dir / "quotes.db"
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
            profiled_st_allowlist = set(find_existing_document_versions(resolved_out).keys())

    matched: set[str] = set()
    with _open_readonly_sqlite(quotes_db) as qconn:
        cols = {str(row[1]) for row in qconn.execute("PRAGMA table_info(instruments)")}
        select_cols = [
            "instrument_id",
            "name",
            "is_active",
            "type" if "type" in cols else "'stock' AS type",
            "status" if "status" in cols else "'active' AS status",
            "is_st" if "is_st" in cols else "0 AS is_st",
            "delisted_date" if "delisted_date" in cols else "NULL AS delisted_date",
        ]
        # Keep delisted rows when backfill is enabled OR caller supplied explicit IDs (to classify L0).
        include_inactive = include_delisted_backfill or bool(requested_set)
        query = (
            f"SELECT {', '.join(select_cols)} FROM instruments"
            if include_inactive
            else f"SELECT {', '.join(select_cols)} FROM instruments WHERE is_active = 1"
        )
        for row in qconn.execute(query):
            code = str(row["instrument_id"] or "").strip().upper()
            if not _CANONICAL_A_SHARE_RE.fullmatch(code):
                continue
            if requested_set and code not in requested_set:
                continue
            ex_suffix = code.split(".", 1)[1]
            if allowed_exchanges is not None and ex_suffix not in allowed_exchanges:
                continue
            sec_type = str(row["type"] or "stock").strip().lower()
            if sec_type and sec_type != "stock":
                continue
            name = str(row["name"] or "").strip()
            is_active = int(row["is_active"] if row["is_active"] is not None else 1)
            status = str(row["status"] or "").strip().lower()
            delisted_date = str(row["delisted_date"] or "").strip()
            is_delisted_row = (
                is_active == 0 or status == "delisted" or bool(delisted_date) or ("退" in name)
            )
            if is_delisted_row and not include_delisted_backfill and not requested_set:
                continue
            is_st = bool(row["is_st"]) or ("ST" in name.upper())
            if is_st:
                if policy == "exclude_st":
                    continue
                if policy == "existing_profiled_st" and code not in profiled_st_allowlist:
                    continue
            matched.add(code)
    if requested_ids:
        return [code for code in requested_ids if code in matched]
    return sorted(matched)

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
    cross_year_strategy: Mapping[str, Any] | None = None,
    update_metadata: Mapping[str, Any] | None = None,
    company_budget: Mapping[str, Any] | None = None,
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
        "budget": dict(company_budget if company_budget is not None else COMPANY_BUDGET),
        **REQUIRED_BATCH_POLICIES,
    }
    if cross_year_strategy is not None:
        payload["cross_year_strategy"] = dict(cross_year_strategy)
    if update_metadata is not None:
        payload["update_metadata"] = dict(update_metadata)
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
            ocr_profile = _get_ocr_engine_profile()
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
