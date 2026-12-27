"""Read published common-core profiles, templates, and structured exports.

This is the unique read owner for query/export. It does not enqueue work or
call Stage 5 writers. One completed company can be delivered immediately.
Commodity associations reuse the published assessment schema and keep DCF,
trading, and price-sensitivity consumers unauthorized.
"""

from __future__ import annotations

import contextlib
import csv
import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import sqlite3
import stat
import tempfile
import threading
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from research.company_profile.commodity_exposure import (
    COMMODITY_EXPOSURE_READ_OWNER,
    AssessmentStatus,
    assess_commodity_exposures,
)
from research.company_profile.execution import default_processing_identity
from research.company_profile.models import (
    PRODUCTION_AUTHORIZATION,
    ReportIdentity,
    SemanticRecord,
)
from research.company_profile.runtime import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    CompanyProfileRuntimeRecord,
    CompanyProfileRuntimeRecordV2,
    CompanyProfileRuntimeRecordV3,
    json_compatible,
)
from research.company_profile.stage4_restricted_read import (
    FrozenChapterArtifacts,
    project_stage4_restricted_views,
)

PROFILE_SCHEMA_VERSION = "company_profile_common_core_profile.v1"
EXPORT_SCHEMA_VERSION = "company_profile_common_core_export.v1"
READ_INDEX_FILENAME = "company_profile_read_index.sqlite3"
READ_INDEX_SCHEMA_VERSION = "1"
COMMODITY_CONSUMER_AUTHORIZATION = {
    "dcf": False,
    "trading": False,
    "price_sensitivity": False,
}
_RECORD_ADAPTER = TypeAdapter(SemanticRecord)
_RUNTIME_ADAPTER = TypeAdapter(
    CompanyProfileRuntimeRecordV3 | CompanyProfileRuntimeRecordV2 | CompanyProfileRuntimeRecord
)
_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")
_FISCAL_YEAR_RE = re.compile(r"^\s*(\d{4})\b")
_REVIEWED_STATUSES = frozenset({"completed", "completed_with_open_findings"})
_EXCHANGE_ALIASES = {
    "SH": "SH",
    "SSE": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
    "BJ": "BJ",
    "BSE": "BJ",
}
_PARALLEL_PARSE_THRESHOLD = 100
_PARALLEL_PARSE_WORKERS = 8
_RECORD_FILE_COLUMNS = (
    "filename",
    "size_bytes",
    "mtime_ns",
    "st_ino",
    "source_sha256",
    "parse_status",
    "schema_version",
    "work_id",
    "instrument_id",
    "exchange",
    "report_period",
    "fiscal_year",
    "document_type",
    "document_version",
    "review_status",
    "is_enrichment",
    "is_review_recovery",
    "has_independent_release",
    "fact_count",
    "metric_count",
    "non_null_metric_count",
)
_RECORD_FILE_COLUMN_SET = frozenset(_RECORD_FILE_COLUMNS)
_INDEX_LOCK_GUARD = threading.Lock()
_INDEX_THREAD_LOCKS: dict[str, threading.Lock] = {}
logger = logging.getLogger(__name__)


def _index_thread_lock(db_path: Path) -> threading.Lock:
    key = str(db_path.resolve())
    with _INDEX_LOCK_GUARD:
        lock = _INDEX_THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _INDEX_THREAD_LOCKS[key] = lock
        return lock


def _normalize_exchange(exchange: str | None) -> str | None:
    if exchange is None:
        return None
    cleaned = str(exchange).strip().upper()
    if not cleaned:
        return None
    return _EXCHANGE_ALIASES.get(cleaned, cleaned)


def _exchange_from_instrument_id(instrument_id: str | None) -> str | None:
    if not instrument_id or "." not in instrument_id:
        return None
    return _normalize_exchange(instrument_id.rsplit(".", 1)[1])


def _fiscal_year_from_report_period(report_period: str | None) -> int | None:
    if not isinstance(report_period, str):
        return None
    match = _FISCAL_YEAR_RE.match(report_period)
    return int(match.group(1)) if match else None


def _is_readonly_sqlite_error(exc: BaseException) -> bool:
    if isinstance(exc, PermissionError):
        return True
    if isinstance(exc, sqlite3.OperationalError):
        msg = str(exc).lower()
        return any(
            marker in msg
            for marker in (
                "readonly",
                "read-only",
                "unable to open database file",
                "permission denied",
            )
        )
    return isinstance(exc, OSError) and exc.errno in {
        errno.EACCES,
        errno.EROFS,
        errno.EPERM,
    }


def _is_locked_sqlite_error(exc: BaseException) -> bool:
    if isinstance(exc, sqlite3.OperationalError):
        msg = str(exc).lower()
        return "locked" in msg or "busy" in msg
    return False


def _parse_record_file(
    filename: str,
    path: Path,
    size_bytes: int,
    mtime_ns: int,
    st_ino: int,
) -> tuple[Any, ...] | None:
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError:
        return (
            filename,
            size_bytes,
            mtime_ns,
            st_ino,
            "",
            "unreadable",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            0,
            0,
            0,
            0,
            0,
        )
    source_sha256 = hashlib.sha256(raw).hexdigest()
    try:
        data = json.loads(raw)
    except ValueError:
        return (
            filename,
            size_bytes,
            mtime_ns,
            st_ino,
            source_sha256,
            "malformed",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            0,
            0,
            0,
            0,
            0,
        )
    if not isinstance(data, dict):
        return (
            filename,
            size_bytes,
            mtime_ns,
            st_ino,
            source_sha256,
            "malformed",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            0,
            0,
            0,
            0,
            0,
        )

    raw_schema = data.get("schema_version")
    schema_version = raw_schema if isinstance(raw_schema, str) else None
    raw_work_id = data.get("work_id")
    work_id = raw_work_id.strip() if isinstance(raw_work_id, str) and raw_work_id.strip() else None
    report = data.get("report") if isinstance(data.get("report"), dict) else {}
    raw_inst = report.get("instrument_id")
    instrument_id = raw_inst.strip() if isinstance(raw_inst, str) and raw_inst.strip() else None
    exchange = _exchange_from_instrument_id(instrument_id)
    raw_period = report.get("report_period")
    report_period = raw_period if isinstance(raw_period, str) else None
    fiscal_year = _fiscal_year_from_report_period(report_period)
    raw_doc_type = report.get("document_type")
    document_type = raw_doc_type if isinstance(raw_doc_type, str) else None
    raw_doc_ver = report.get("document_version")
    document_version = raw_doc_ver if isinstance(raw_doc_ver, str) else None

    execution = data.get("execution") if isinstance(data.get("execution"), dict) else {}
    input_identity = (
        execution.get("input_identity")
        if isinstance(execution.get("input_identity"), dict)
        else {}
    )
    proc_id = (
        input_identity.get("processing_identity")
        if isinstance(input_identity.get("processing_identity"), dict)
        else {}
    )
    is_enrichment = 1 if proc_id.get("workpaper_enrichment") else 0
    is_review_recovery = 1 if proc_id.get("workpaper_review_recovery") else 0
    release = proc_id.get("independent_research_release")
    has_independent_release = (
        1 if isinstance(release, dict) and "previous_root_work_id" in release else 0
    )

    review_status: str | None = None
    fact_count = 0
    metric_count = 0
    non_null_metric_count = 0
    raw_paper = data.get("workpaper")
    raw_execution = data.get("execution")
    raw_report = data.get("report")
    elements = raw_paper.get("elements") if isinstance(raw_paper, dict) else None
    has_valid_v3_structure = (
        schema_version == "company_profile_common_core_runtime.v3"
        and data.get("storage_namespace") == COMMON_CORE_STORAGE_NAMESPACE
        and work_id is not None
        and isinstance(raw_report, dict)
        and instrument_id is not None
        and isinstance(raw_paper, dict)
        and isinstance(raw_execution, dict)
        and isinstance(elements, (dict, list))
        and bool(elements)
    )
    if has_valid_v3_structure:
        parse_status = "valid_header"
        assert isinstance(raw_paper, dict)
        review = (
            raw_paper.get("quality_review")
            if isinstance(raw_paper.get("quality_review"), dict)
            else {}
        )
        raw_review_status = review.get("status")
        review_status = raw_review_status if isinstance(raw_review_status, str) else None
        if isinstance(elements, dict):
            for element in elements.values():
                if not isinstance(element, dict):
                    continue
                for fact in element.get("facts") or ():
                    if not isinstance(fact, dict):
                        continue
                    fact_count += 1
                    for metric in fact.get("metrics") or ():
                        if not isinstance(metric, dict):
                            continue
                        metric_count += 1
                        if metric.get("value") is not None:
                            non_null_metric_count += 1
    else:
        parse_status = "non_v3"

    return (
        filename,
        size_bytes,
        mtime_ns,
        st_ino,
        source_sha256,
        parse_status,
        schema_version,
        work_id,
        instrument_id,
        exchange,
        report_period,
        fiscal_year,
        document_type,
        document_version,
        review_status,
        is_enrichment,
        is_review_recovery,
        has_independent_release,
        fact_count,
        metric_count,
        non_null_metric_count,
    )


def _create_index_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS record_files (
            filename TEXT PRIMARY KEY,
            size_bytes INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            st_ino INTEGER NOT NULL,
            source_sha256 TEXT NOT NULL,
            parse_status TEXT NOT NULL,
            schema_version TEXT,
            work_id TEXT,
            instrument_id TEXT,
            exchange TEXT,
            report_period TEXT,
            fiscal_year INTEGER,
            document_type TEXT,
            document_version TEXT,
            review_status TEXT,
            is_enrichment INTEGER NOT NULL DEFAULT 0,
            is_review_recovery INTEGER NOT NULL DEFAULT 0,
            has_independent_release INTEGER NOT NULL DEFAULT 0,
            fact_count INTEGER NOT NULL DEFAULT 0,
            metric_count INTEGER NOT NULL DEFAULT 0,
            non_null_metric_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_record_files_instrument
            ON record_files(instrument_id);
        CREATE INDEX IF NOT EXISTS idx_record_files_work_id
            ON record_files(work_id);
        CREATE INDEX IF NOT EXISTS idx_record_files_review_filter
            ON record_files(parse_status, review_status, exchange, fiscal_year, instrument_id);
        """
    )


_UPSERT_SQL = (
    f"INSERT OR REPLACE INTO record_files ({', '.join(_RECORD_FILE_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in _RECORD_FILE_COLUMNS)})"
)


class _CompanyProfileReadIndex:
    """Derived, rebuildable per-root SQLite read index for V3/legacy JSON headers."""

    def __init__(self, output_root: str | Path) -> None:
        self.output_root = Path(output_root)
        self.namespace_root = self.output_root / COMMON_CORE_STORAGE_NAMESPACE
        self.db_path = self.output_root / READ_INDEX_FILENAME
        self._lock = _index_thread_lock(self.db_path)

    def _connect(self, path: Path | None = None, *, wal: bool = True) -> sqlite3.Connection:
        target = self.db_path if path is None else path
        conn = sqlite3.connect(str(target), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        if wal:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _scan_namespace(self) -> dict[str, tuple[int, int, int]]:
        disk_files: dict[str, tuple[int, int, int]] = {}
        if not self.namespace_root.is_dir():
            return disk_files
        is_reg = stat.S_ISREG
        try:
            with os.scandir(self.namespace_root) as entries:
                for entry in entries:
                    name = entry.name
                    if not name.endswith(".json"):
                        continue
                    try:
                        st = entry.stat(follow_symlinks=True)
                    except OSError:
                        continue
                    if not is_reg(st.st_mode):
                        continue
                    disk_files[name] = (st.st_size, st.st_mtime_ns, st.st_ino)
        except OSError:
            return disk_files
        return disk_files

    def _parse_batch(
        self,
        items: Sequence[tuple[str, tuple[int, int, int]]],
    ) -> list[tuple[Any, ...]]:
        if not items:
            return []
        ns = self.namespace_root
        if len(items) > _PARALLEL_PARSE_THRESHOLD:
            with ThreadPoolExecutor(max_workers=_PARALLEL_PARSE_WORKERS) as pool:
                parsed = list(
                    pool.map(
                        lambda item: _parse_record_file(
                            item[0], ns / item[0], item[1][0], item[1][1], item[1][2]
                        ),
                        items,
                    )
                )
        else:
            parsed = [
                _parse_record_file(fn, ns / fn, meta[0], meta[1], meta[2])
                for fn, meta in items
            ]
        return [row for row in parsed if row is not None]

    def _schema_matches(self, conn: sqlite3.Connection) -> bool:
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None or str(row["value"]) != READ_INDEX_SCHEMA_VERSION:
                return False
            cols = {
                str(col["name"])
                for col in conn.execute("PRAGMA table_info(record_files)").fetchall()
            }
            return _RECORD_FILE_COLUMN_SET.issubset(cols)
        except sqlite3.DatabaseError:
            return False

    def _remove_wal_sidecars(self) -> None:
        for suffix in ("-wal", "-shm"):
            sidecar = Path(f"{self.db_path}{suffix}")
            with contextlib.suppress(OSError):
                sidecar.unlink()

    def _rebuild_atomic(
        self, disk_files: Mapping[str, tuple[int, int, int]]
    ) -> bool:
        rows = self._parse_batch(list(disk_files.items()))
        now = datetime.now(timezone.utc).isoformat()
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{READ_INDEX_FILENAME}.",
            suffix=".tmp",
            dir=self.output_root,
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            conn = self._connect(tmp_path, wal=False)
            try:
                conn.execute("PRAGMA synchronous=NORMAL")
                _create_index_schema(conn)
                conn.execute("BEGIN")
                conn.executemany(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                    (
                        ("schema_version", READ_INDEX_SCHEMA_VERSION),
                        ("namespace", COMMON_CORE_STORAGE_NAMESPACE),
                        ("last_synced_at", now),
                    ),
                )
                if rows:
                    conn.executemany(_UPSERT_SQL, rows)
                conn.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
            self._remove_wal_sidecars()
            os.replace(tmp_path, self.db_path)
            with contextlib.suppress(sqlite3.Error):
                wal_conn = self._connect(self.db_path, wal=True)
                wal_conn.close()
            return True
        finally:
            if tmp_path.exists():
                with contextlib.suppress(OSError):
                    tmp_path.unlink()

    def sync_with_details(self, *, create_if_empty: bool = False) -> tuple[bool, tuple[str, ...]]:
        """Incrementally synchronize SQLite index from namespace_root.

        Returns ``(ok, removed_filenames)``. When ``ok`` is ``False`` (e.g.
        read-only storage or lock contention), callers must fall back cleanly
        to direct file scanning.
        """
        with self._lock:
            namespace_exists = self.namespace_root.is_dir()
            if not namespace_exists and not self.db_path.exists():
                if not create_if_empty:
                    return True, ()
                if not self.output_root.is_dir():
                    return True, ()
            disk_files = self._scan_namespace()
            if not self.db_path.exists():
                if not namespace_exists and not create_if_empty:
                    return True, ()
                try:
                    return self._rebuild_atomic(disk_files), ()
                except (PermissionError, OSError, sqlite3.Error) as exc:
                    if _is_readonly_sqlite_error(exc) or _is_locked_sqlite_error(exc):
                        logger.warning(
                            "company_profile read index unavailable at %s (%s); falling back to direct reads",
                            self.db_path,
                            exc,
                        )
                        return False, ()
                    raise

            conn: sqlite3.Connection | None = None
            try:
                conn = self._connect(self.db_path, wal=True)
                if not self._schema_matches(conn):
                    conn.close()
                    conn = None
                    return self._rebuild_atomic(disk_files), ()
                cur = conn.cursor()
                cur.row_factory = None
                db_files = {
                    fn: (sz, mt, ino)
                    for fn, sz, mt, ino in cur.execute(
                        "SELECT filename, size_bytes, mtime_ns, st_ino FROM record_files"
                    )
                }
                if db_files == disk_files:
                    return True, ()
                removed = tuple(fn for fn in db_files if fn not in disk_files)
                changed = [
                    (fn, meta)
                    for fn, meta in disk_files.items()
                    if db_files.get(fn) != meta
                ]
                if not removed and not changed:
                    return True, ()
                parsed_rows = self._parse_batch(changed)
                now = datetime.now(timezone.utc).isoformat()
                conn.execute("BEGIN IMMEDIATE")
                try:
                    if removed:
                        conn.executemany(
                            "DELETE FROM record_files WHERE filename = ?",
                            [(fn,) for fn in removed],
                        )
                    if parsed_rows:
                        conn.executemany(_UPSERT_SQL, parsed_rows)
                    conn.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES ('last_synced_at', ?)",
                        (now,),
                    )
                    conn.execute("COMMIT")
                except BaseException:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
                return True, removed
            except (PermissionError, OSError, sqlite3.Error) as exc:
                if conn is not None:
                    with contextlib.suppress(sqlite3.Error):
                        conn.close()
                    conn = None
                if _is_readonly_sqlite_error(exc) or _is_locked_sqlite_error(exc):
                    logger.warning(
                        "company_profile read index unavailable at %s (%s); falling back to direct reads",
                        self.db_path,
                        exc,
                    )
                    return False, ()
                if isinstance(exc, sqlite3.DatabaseError):
                    logger.warning(
                        "company_profile read index corrupted at %s (%s); rebuilding atomically",
                        self.db_path,
                        exc,
                    )
                    try:
                        return self._rebuild_atomic(disk_files), ()
                    except (PermissionError, OSError, sqlite3.Error) as rebuild_exc:
                        logger.warning(
                            "company_profile read index rebuild failed at %s (%s); falling back to direct reads",
                            self.db_path,
                            rebuild_exc,
                        )
                        return False, ()
                raise
            finally:
                if conn is not None:
                    with contextlib.suppress(sqlite3.Error):
                        conn.close()

    def sync(self) -> bool:
        ok, _ = self.sync_with_details()
        return ok

    def upsert_file(self, path: Path) -> bool:
        """Best-effort single-file write-through update after atomic publish."""
        target = Path(path)
        if not target.name.endswith(".json"):
            return False
        try:
            if target.parent.resolve() != self.namespace_root.resolve():
                return False
        except OSError:
            return False
        with self._lock:
            try:
                if not target.is_file():
                    if not self.db_path.exists():
                        return False
                    conn = self._connect(self.db_path, wal=True)
                    try:
                        if not self._schema_matches(conn):
                            return False
                        conn.execute("BEGIN IMMEDIATE")
                        conn.execute(
                            "DELETE FROM record_files WHERE filename = ?",
                            (target.name,),
                        )
                        conn.execute("COMMIT")
                        return True
                    finally:
                        conn.close()
                st = target.stat()
                row = _parse_record_file(
                    target.name, target, st.st_size, st.st_mtime_ns, st.st_ino
                )
                if row is None:
                    return False
                if not self.db_path.exists():
                    return self._rebuild_atomic(self._scan_namespace())
                conn = self._connect(self.db_path, wal=True)
                try:
                    if not self._schema_matches(conn):
                        conn.close()
                        return self._rebuild_atomic(self._scan_namespace())
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(_UPSERT_SQL, row)
                    conn.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES ('last_synced_at', ?)",
                        (datetime.now(timezone.utc).isoformat(),),
                    )
                    conn.execute("COMMIT")
                    return True
                finally:
                    with contextlib.suppress(sqlite3.Error):
                        conn.close()
            except (PermissionError, OSError, sqlite3.Error) as exc:
                logger.debug(
                    "company_profile read index upsert skipped for %s: %s",
                    target,
                    exc,
                )
                return False

    def filenames_for_instruments(self, instrument_ids: Sequence[str]) -> list[str]:
        unique_ids = list(dict.fromkeys(str(item).strip() for item in instrument_ids if str(item).strip()))
        if not unique_ids or not self.db_path.exists():
            return []
        conn = self._connect(self.db_path, wal=True)
        try:
            filenames: list[str] = []
            for start in range(0, len(unique_ids), 500):
                chunk = unique_ids[start : start + 500]
                placeholders = ", ".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT filename FROM record_files WHERE instrument_id IN ({placeholders}) ORDER BY filename",
                    chunk,
                ).fetchall()
                filenames.extend(str(row["filename"]) for row in rows)
            return sorted(set(filenames))
        finally:
            conn.close()

    def instrument_for_work_id(self, work_id: str) -> str | None:
        cleaned = str(work_id).strip()
        if not cleaned or not self.db_path.exists():
            return None
        conn = self._connect(self.db_path, wal=True)
        try:
            row = conn.execute(
                "SELECT instrument_id FROM record_files WHERE work_id = ? AND instrument_id IS NOT NULL LIMIT 1",
                (cleaned,),
            ).fetchone()
            return str(row["instrument_id"]) if row is not None else None
        finally:
            conn.close()

    def malformed_or_unreadable_filenames(self) -> list[str]:
        if not self.db_path.exists():
            return []
        conn = self._connect(self.db_path, wal=True)
        try:
            rows = conn.execute(
                "SELECT filename FROM record_files WHERE parse_status IN ('malformed', 'unreadable') ORDER BY filename"
            ).fetchall()
            return [str(row["filename"]) for row in rows]
        finally:
            conn.close()

    def list_profile_headers(
        self,
        *,
        instrument_id: str | None = None,
        exchange: str | None = None,
        review_status: str | None = None,
        fiscal_year: int | None = None,
        latest_only: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[int, list[dict[str, Any]]]:
        if not self.db_path.exists():
            return 0, []
        scope_clauses = ["parse_status = 'valid_header'"]
        scope_params: list[Any] = []
        if instrument_id is not None and instrument_id.strip():
            scope_clauses.append("instrument_id = ?")
            scope_params.append(instrument_id.strip())
        normalized_exchange = _normalize_exchange(exchange)
        if normalized_exchange is not None:
            scope_clauses.append("exchange = ?")
            scope_params.append(normalized_exchange)
        if fiscal_year is not None:
            scope_clauses.append("fiscal_year = ?")
            scope_params.append(int(fiscal_year))

        review_clause = ""
        review_params: list[Any] = []
        if review_status is not None and review_status.strip():
            cleaned_status = review_status.strip()
            if cleaned_status == "not_reviewed":
                review_clause = "review_status IS NULL"
            else:
                review_clause = "review_status = ?"
                review_params.append(cleaned_status)

        conn = self._connect(self.db_path, wal=True)
        try:
            if latest_only:
                scope_sql = " AND ".join(scope_clauses)
                outer_where = "rn = 1" + (f" AND {review_clause}" if review_clause else "")
                cte = (
                    "WITH ranked AS ("
                    " SELECT filename, instrument_id, report_period, document_type,"
                    "        work_id, review_status, source_sha256,"
                    "        ROW_NUMBER() OVER ("
                    "            PARTITION BY instrument_id"
                    "            ORDER BY"
                    "                COALESCE(report_period, '') DESC,"
                    "                has_independent_release DESC,"
                    "                CASE"
                    "                    WHEN review_status IN ('completed', 'completed_with_open_findings') THEN 2"
                    "                    WHEN review_status IS NOT NULL THEN 1"
                    "                    ELSE 0"
                    "                END DESC,"
                    "                is_review_recovery DESC,"
                    "                is_enrichment ASC,"
                    "                mtime_ns DESC,"
                    "                filename DESC"
                    "        ) AS rn"
                    " FROM record_files"
                    f" WHERE {scope_sql}"
                    ")"
                )
                params = [*scope_params, *review_params]
                select_sql = (
                    f"{cte} SELECT instrument_id, report_period, document_type,"
                    f" work_id, review_status, source_sha256,"
                    f" COUNT(*) OVER () AS _total_count"
                    f" FROM ranked WHERE {outer_where} ORDER BY filename ASC"
                )
                query_params = list(params)
                if limit is not None or offset > 0:
                    select_sql += " LIMIT ? OFFSET ?"
                    query_params.append(-1 if limit is None else int(limit))
                    query_params.append(int(offset))
                rows = conn.execute(select_sql, query_params).fetchall()
                if rows:
                    total = int(rows[0]["_total_count"])
                elif offset > 0:
                    if not review_clause:
                        total = int(
                            conn.execute(
                                f"SELECT COUNT(DISTINCT instrument_id) AS c FROM record_files WHERE {scope_sql}",
                                scope_params,
                            ).fetchone()["c"]
                        )
                    else:
                        total = int(
                            conn.execute(
                                f"{cte} SELECT COUNT(*) AS c FROM ranked WHERE {outer_where}",
                                params,
                            ).fetchone()["c"]
                        )
                else:
                    total = 0
            else:
                all_clauses = list(scope_clauses)
                all_params = list(scope_params)
                if review_clause:
                    all_clauses.append(review_clause)
                    all_params.extend(review_params)
                where_sql = " AND ".join(all_clauses)
                total = int(
                    conn.execute(
                        f"SELECT COUNT(*) AS c FROM record_files WHERE {where_sql}",
                        all_params,
                    ).fetchone()["c"]
                )
                select_sql = (
                    "SELECT instrument_id, report_period, document_type,"
                    " work_id, review_status, source_sha256"
                    f" FROM record_files WHERE {where_sql} ORDER BY filename ASC"
                )
                query_params = list(all_params)
                if limit is not None or offset > 0:
                    select_sql += " LIMIT ? OFFSET ?"
                    query_params.append(-1 if limit is None else int(limit))
                    query_params.append(int(offset))
                rows = conn.execute(select_sql, query_params).fetchall()
            items = [
                {
                    "instrument_id": row["instrument_id"],
                    "report_period": row["report_period"],
                    "document_type": row["document_type"],
                    "work_id": row["work_id"],
                    "review_status": row["review_status"],
                    "source_sha256": row["source_sha256"],
                }
                for row in rows
            ]
            return total, items
        finally:
            conn.close()

    def find_reviewed_document_versions(self) -> dict[str, set[str]]:
        if not self.db_path.exists():
            return {}
        conn = self._connect(self.db_path, wal=True)
        try:
            rows = conn.execute(
                """
                SELECT instrument_id, document_version
                FROM record_files
                WHERE parse_status = 'valid_header'
                  AND review_status IN ('completed', 'completed_with_open_findings')
                  AND work_id IS NOT NULL AND work_id != ''
                  AND instrument_id IS NOT NULL AND instrument_id != ''
                  AND document_version IS NOT NULL AND document_version != ''
                """
            ).fetchall()
            existing: dict[str, set[str]] = {}
            for row in rows:
                inst = str(row["instrument_id"]).strip().upper()
                ver = str(row["document_version"]).strip()
                if inst and ver:
                    existing.setdefault(inst, set()).add(ver)
            return existing
        finally:
            conn.close()

    def stats(self, *, synced: bool) -> dict[str, Any]:
        summary: dict[str, Any] = {
            "index_path": str(self.db_path),
            "schema_version": READ_INDEX_SCHEMA_VERSION,
            "synced": synced,
            "total_files": 0,
            "valid_header_files": 0,
            "non_v3_files": 0,
            "malformed_files": 0,
            "unique_instruments": 0,
            "reviewed_instruments": 0,
        }
        if not synced or not self.db_path.exists():
            return summary
        conn = self._connect(self.db_path, wal=True)
        try:
            row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_files,
                    SUM(CASE WHEN parse_status = 'valid_header' THEN 1 ELSE 0 END) AS valid_header_files,
                    SUM(CASE WHEN parse_status = 'non_v3' THEN 1 ELSE 0 END) AS non_v3_files,
                    SUM(CASE WHEN parse_status IN ('malformed', 'unreadable') THEN 1 ELSE 0 END) AS malformed_files,
                    COUNT(DISTINCT CASE WHEN parse_status = 'valid_header' THEN instrument_id END) AS unique_instruments,
                    COUNT(DISTINCT CASE WHEN parse_status = 'valid_header'
                          AND review_status IN ('completed', 'completed_with_open_findings')
                          THEN instrument_id END) AS reviewed_instruments
                FROM record_files
                """
            ).fetchone()
            if row is not None:
                for key in (
                    "total_files",
                    "valid_header_files",
                    "non_v3_files",
                    "malformed_files",
                    "unique_instruments",
                    "reviewed_instruments",
                ):
                    summary[key] = int(row[key] or 0)
            return summary
        finally:
            conn.close()


class CompanyProfileReadService:
    """Load published common-core records into a researcher-facing template."""

    read_owner = COMMODITY_EXPOSURE_READ_OWNER

    def __init__(
        self,
        output_root: str | Path,
        *,
        stage4_chapters: Sequence[FrozenChapterArtifacts] = (),
        stage4_root: str | Path | None = None,
        protected_export_roots: Sequence[str | Path] = (),
    ) -> None:
        self.output_root = Path(output_root)
        self.namespace_root = self.output_root / COMMON_CORE_STORAGE_NAMESPACE
        self.stage4_chapters = tuple(stage4_chapters)
        self.stage4_root = None if stage4_root is None else Path(stage4_root)
        self.protected_export_roots = tuple(
            Path(path) for path in protected_export_roots
        )
        self._snapshot_lock = threading.Lock()
        self._validation_root: Path | None = None
        self._validation_adapter = None
        self._validation_schema = None
        self._validated_records: dict[Path, tuple[bytes, CompanyProfileRuntimeRecord | None]] = {}
        self._read_index_root: Path | None = None
        self._read_index_cache: _CompanyProfileReadIndex | None = None

    def _read_index(self) -> _CompanyProfileReadIndex:
        resolved_ns = self.namespace_root.resolve()
        if self._read_index_cache is None or self._read_index_root != resolved_ns:
            self._read_index_cache = _CompanyProfileReadIndex(self.namespace_root.parent)
            self._read_index_root = resolved_ns
        return self._read_index_cache

    def ensure_index(self) -> dict[str, Any]:
        """Create or incrementally synchronize the derived per-root SQLite read index."""
        index = self._read_index()
        synced, removed = index.sync_with_details(create_if_empty=True)
        if removed:
            self._evict_removed_cached_records(removed)
        return index.stats(synced=synced)

    def find_reviewed_document_versions(self) -> dict[str, set[str]]:
        """Return {instrument_id: {document_version, ...}} for reviewed V3 records."""
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        if synced:
            try:
                return index.find_reviewed_document_versions()
            except sqlite3.Error as exc:
                logger.warning(
                    "company_profile read index query failed (%s); falling back to direct scan",
                    exc,
                )
        existing: dict[str, set[str]] = {}
        if not self.namespace_root.is_dir():
            return existing
        for path in self.namespace_root.glob("*.json"):
            if not path.is_file():
                continue
            try:
                st = path.stat()
            except OSError:
                continue
            row = _parse_record_file(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
            if row is None:
                continue
            parse_status = row[5]
            work_id = row[7]
            instrument_id = row[8]
            document_version = row[13]
            review_status = row[14]
            if (
                parse_status == "valid_header"
                and review_status in _REVIEWED_STATUSES
                and work_id
                and instrument_id
                and document_version
            ):
                existing.setdefault(str(instrument_id).strip().upper(), set()).add(
                    str(document_version).strip()
                )
        return existing

    def query(
        self,
        instrument_ids: Sequence[str] = (),
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        if requested:
            records, _, _ = self._validated_records_for_instruments(requested)
        elif work_id:
            records, _, _, _ = self._validated_records_for_work_id(work_id)
        else:
            records, _ = self._validated_snapshot()
        return self._query(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )

    def _query(self, instrument_ids=(), *, processing_identity=None, work_id=None, records):
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        profiles, missing = self._select_profiles(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        if profiles:
            state = "found"
        elif requested:
            state = "not_found"
        else:
            state = "idle"
        return {
            "action": "query",
            "state": state,
            "requested_instrument_ids": list(requested),
            "missing_instrument_ids": missing,
            "delivered": len(profiles),
            "profiles": profiles,
            "stage4_restricted_views": self._stage4_views(requested),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
            "writer": COMMON_CORE_WRITER_NAME,
            "legacy_export_used": False,
        }

    def export(
        self,
        instrument_ids: Sequence[str] = (),
        export_directory: str | Path | None = None,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        if export_directory is None or not str(export_directory).strip():
            raise ValueError("export directory is required")
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        scoped_instruments: tuple[str, ...] | None = None
        if requested:
            records, versions, used_index = self._validated_records_for_instruments(
                requested, include_malformed_versions=True
            )
            if used_index:
                scoped_instruments = requested
        elif work_id:
            records, versions, used_index, resolved_inst = (
                self._validated_records_for_work_id(
                    work_id, include_malformed_versions=True
                )
            )
            if used_index:
                scoped_instruments = (resolved_inst,) if resolved_inst else ()
        else:
            records, versions = self._validated_snapshot()
        queried = self._query(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        profiles = list(queried.get("profiles") or [])
        views = list(queried.get("stage4_restricted_views") or [])
        target = _resolve_export_directory(Path(export_directory))
        _reject_protected_export(target, self.protected_export_roots)
        annual_profiles: list[dict[str, Any]] = []
        if any(profile.get("workpaper") for profile in profiles):
            selected = self._latest_by_instrument(
                processing_identity=processing_identity, work_id=work_id, records=records,
            )
            for profile in profiles:
                if not profile.get("workpaper"):
                    continue
                record = selected.get(profile["instrument_id"])
                base_record = record
                annual = self._research_profile_from_record(base_record, records=records) if isinstance(
                    base_record, CompanyProfileRuntimeRecordV3) else None
                if record is not None and record.work_id != profile["work_id"]:
                    # A component-limited lineage may end in a stricter whole-
                    # fact restriction. Keep its actual hash-linked successor.
                    candidate = self._latest_by_instrument(work_id=profile["work_id"], include_enrichments=True,
                        records=records).get(profile["instrument_id"])
                    if (isinstance(candidate, CompanyProfileRuntimeRecordV3)
                        and isinstance(base_record, CompanyProfileRuntimeRecordV3)
                        and candidate.report == base_record.report
                        and annual["latest_reading_work_id"] == candidate.work_id):
                        record = candidate
                if (not isinstance(record, CompanyProfileRuntimeRecordV3)
                    or record.work_id != profile["work_id"]
                    or record.workpaper.model_dump(mode="json") != profile["workpaper"]):
                    raise ValueError("selected company-profile snapshot changed during export")
                annual_profiles.append(annual)
        profile_state = str(queried.get("state") or "idle")
        written: list[str] = []
        if profiles or views:
            # Re-read bytes, not typed/source validation. A concurrently edited,
            # added or removed record invalidates this export's input snapshot.
            if scoped_instruments is not None:
                current_versions = self._scoped_record_versions(scoped_instruments)
                if current_versions is None:
                    current_versions = self._record_versions()
            else:
                current_versions = self._record_versions()
            if current_versions != versions:
                raise ValueError("selected company-profile snapshot changed during export")
            with _exclusive_export(target):
                written.extend(_write_profile_export(target, profiles, annual_profiles=annual_profiles))
                written.extend(_write_stage4_export(target, views))
                manifest_path = target / "export_manifest.json"
                manifest = _export_manifest(
                    profiles=profiles,
                    views=views,
                    profile_state=profile_state,
                    files=[*written, str(manifest_path)],
                )
                manifest_path.write_text(
                    json.dumps(manifest, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                written.append(str(manifest_path))
        if profiles or views:
            state = "completed"
        elif profile_state == "not_found":
            state = "not_found"
        else:
            state = "idle"
        return {
            **queried,
            "action": "export",
            "state": state,
            "profile_state": profile_state,
            "restricted_delivered": len(views),
            "export_directory": str(target),
            "files": written,
        }

    def _stage4_views(self, instrument_ids: Sequence[str]) -> list[dict[str, Any]]:
        if not self.stage4_chapters or self.stage4_root is None:
            return []
        return project_stage4_restricted_views(
            instrument_ids,
            repo_root=self.stage4_root,
            chapters=self.stage4_chapters,
        )

    def research_profile(self, instrument_id: str) -> dict[str, Any]:
        """API-safe content with exact same-report supplemental ancestry.

        Facts keep (reading_work_id, fact_id) identity. Later readings do not
        silently replace, reconcile or approve earlier facts or gap statements.
        """
        records, _, _ = self._validated_records_for_instruments((instrument_id,))
        return self._research_profile(instrument_id, records=records)

    def _research_profile(self, instrument_id, *, records):
        root = self._latest_by_instrument(records=records).get(instrument_id)
        if not isinstance(root, CompanyProfileRuntimeRecordV3):
            raise FileNotFoundError("annual-report company profile not found")
        return self._research_profile_from_record(root, records=records)

    def research_profiles(self, instrument_ids: Sequence[str]) -> dict[str, Any]:
        """Read an explicit stock list with the single-stock graded projection.

        A missing local workpaper does not diagnose a failed run or absence of
        disclosure. This method neither schedules work nor changes the records.
        """
        if (isinstance(instrument_ids, (str, bytes)) or not 1 <= len(instrument_ids) <= 100
            or any(not isinstance(item, str) or not item.strip() for item in instrument_ids)):
            raise ValueError("annual-profile batch requires 1 to 100 nonempty stock IDs")
        requested = list(dict.fromkeys(item.strip() for item in instrument_ids))
        records, _, _ = self._validated_records_for_instruments(requested)
        selected = self._latest_by_instrument(records=records)
        profiles, missing = [], []
        for instrument_id in requested:
            record = selected.get(instrument_id)
            if isinstance(record, CompanyProfileRuntimeRecordV3):
                profiles.append(self._research_profile_from_record(record, records=records))
            else:
                missing.append(instrument_id)
        return {
            "schema_version": "company_profile_research_batch.v1",
            "state": "partial" if profiles and missing else "found" if profiles else "not_found",
            "requested_instrument_ids": requested, "delivered": len(profiles),
            "profiles": profiles, "missing_instrument_ids": missing,
            "missing": [{"instrument_id": instrument_id, "reason": "annual_report_profile_not_found"}
                        for instrument_id in missing],
            "coverage_assessment": "selected_scope_only", "full_report_completeness": "not_assessed",
            "research_only": True, "production_authorization": PRODUCTION_AUTHORIZATION,
        }

    def _research_profile_from_record(self, root: CompanyProfileRuntimeRecordV3, *, records=None) -> dict[str, Any]:
        """Project one selected base and its exact supplemental-reading chain."""
        from .workpaper import workpaper_elements
        from .workpaper_delivery import project_workpaper_delivery
        from .workpaper_enrichment import WorkpaperEnrichmentPlan, matches_enrichment_read_parent
        from .workpaper_review import ReviewRecoveryLink, plan_review_follow_up, workpaper_hash

        snapshot = (
            self._validated_records_for_instruments((root.report.instrument_id,))[0]
            if records is None
            else records
        )
        records = {root.work_id: root}
        candidates = []
        for record in snapshot:
            try:
                identity = _record_processing_identity(record)
                recovery = identity.get("workpaper_review_recovery")
                raw = recovery or identity.get("workpaper_enrichment")
                if raw and isinstance(record, CompanyProfileRuntimeRecordV3) and record.report == root.report:
                    if recovery and record.workpaper.quality_review is None:
                        continue  # An unreviewed restored original is not a successor.
                    model = ReviewRecoveryLink if recovery else WorkpaperEnrichmentPlan
                    candidates.append((model.model_validate(raw), record))
            except (OSError, ValueError):
                continue
        while candidates:
            remaining = []
            for plan, record in sorted(candidates, key=lambda item: (item[0].request_id, item[1].work_id)):
                base = records.get(plan.base_work_id)
                if base is None:
                    remaining.append((plan, record))
                elif plan.report == root.report and (
                    plan.base_workpaper_sha256 == workpaper_hash(base.workpaper)
                    or isinstance(plan, WorkpaperEnrichmentPlan)
                    and matches_enrichment_read_parent(base.workpaper, plan.base_workpaper_sha256)
                ):
                    records.setdefault(record.work_id, record)
            if len(remaining) == len(candidates):
                break
            candidates = remaining
        superseded = {
            _record_processing_identity(record)["workpaper_review_recovery"]["base_work_id"]: record.work_id
            for record in records.values() if _record_processing_identity(record).get("workpaper_review_recovery")
        }
        readings, facts, gaps, suggestions = [], [], [], []
        for record in records.values():
            paper = record.workpaper
            delivery = project_workpaper_delivery(paper)
            plan = _record_processing_identity(record).get("workpaper_enrichment")
            targeted = {t["element"] for t in plan["targets"]} if plan else set(workpaper_elements(paper))
            entries = [entry for entry in delivery["facts"] if entry["element"] in targeted]
            successor = superseded.get(record.work_id)
            if successor:
                entries = [{**entry, "fact": None, "prior_state": entry["state"], "state": "superseded",
                            "superseded_by_review_work_id": successor} for entry in entries]
            facts.extend({"reading_work_id": record.work_id, **entry} for entry in entries)
            historical = ({"active": not bool(successor), **({"superseded_by_review_work_id": successor} if successor else {})}
                          if superseded else {})
            gaps.extend({"reading_work_id": record.work_id, **historical, **gap} for gap in delivery["information_gaps"]
                        if gap["element"] in targeted or gap.get("source_request_id"))
            suggestions.extend({"reading_work_id": record.work_id, **historical, **item}
                               for item in delivery["suggested_acquisitions"]
                               if item["element"] in targeted or item.get("source_request_id"))
            cited = {eid for entry in entries for eid in entry["evidence_ids"]}
            recovery = _record_processing_identity(record).get("workpaper_review_recovery")
            follow_up = plan_review_follow_up(paper, record.workpaper_receipts)
            if successor:
                follow_up = {**follow_up, "state": "not_needed", "next_purpose": None, "resume_mode": None,
                             "max_new_logical_requests": 0, "candidate_ids": [], "reason": "superseded_by_review_successor"}
            readings.append({"work_id": record.work_id, "workpaper_sha256": workpaper_hash(paper),
                "enrichment": plan, "origin": paper.origin,
                **({"review_execution": "deferred"} if _record_processing_identity(record).get("workpaper_review_execution") == "deferred" else {}),
                **({"review_recovery": {key: value for key, value in recovery.items() if key != "prior_use_review"}} if recovery else {}),
                **({"superseded_by_review_work_id": successor} if successor else {}),
                "reading_scope": paper.reading_scope.model_dump(mode="json"),
                "limitations": list(paper.limitations),
                "generation": paper.generation.model_dump(mode="json") if paper.generation else None,
                "review_status": paper.quality_review.status if paper.quality_review else "not_reviewed",
                "review_follow_up": follow_up,
                "review_calls": [c.model_dump(mode="json") for c in paper.quality_review.calls] if paper.quality_review else [],
                **({"source_acquisition": delivery["source_acquisition"]} if delivery.get("source_acquisition") else {}),
                **({"review_execution_failure": paper.quality_review.execution_failure.model_dump(mode="json")}
                   if paper.quality_review and paper.quality_review.execution_failure else {}),
                "evidence": [e.model_dump(mode="json") for e in paper.evidence if e.evidence_id in cited]})
        for gap in gaps:
            if gap.get("active") is False:
                gap.update(supplemental_reading_work_ids=[], follow_up_state="superseded_by_review")
                continue
            gap["supplemental_reading_work_ids"] = list(dict.fromkeys(
                fact["reading_work_id"] for fact in facts
                if fact["reading_work_id"] not in {root.work_id, gap["reading_work_id"]} and fact["element"] == gap["element"]
                and fact["fact"] is not None))
            gap["follow_up_state"] = ("supplemented_not_fully_reassessed"
                                      if gap["supplemental_reading_work_ids"] else "no_supplement_yet")
        from .workpaper_enrichment import apply_enrichment_gap_decisions, apply_source_request_outcomes

        gap_errors = apply_source_request_outcomes(records, facts, gaps, suggestions, superseded)
        gap_errors.extend(apply_enrichment_gap_decisions(records, facts, gaps, suggestions, superseded))
        return {"schema_version": "company_profile_research_api.v1", "instrument_id": root.report.instrument_id,
            "report": root.report.model_dump(mode="json"), "base_work_id": root.work_id,
            "latest_reading_work_id": readings[-1]["work_id"], "readings": readings, "facts": facts,
            "information_gaps": gaps, "suggested_acquisitions": suggestions,
            **({"gap_follow_up_errors": gap_errors} if gap_errors else {}),
            "coverage_assessment": "selected_scope_only", "full_report_completeness": "not_assessed",
            "cross_reading_reconciliation": "not_assessed", "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION}

    def research_profile_index(
        self,
        *,
        instrument_id: str | None = None,
        exchange: str | None = None,
        review_status: str | None = None,
        fiscal_year: int | None = None,
        latest_only: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List saved profiles from indexed header metadata without projecting workpapers.

        Does not retain validated models on the reader. On steady state, reads
        zero JSON files from disk.
        """
        if offset < 0:
            raise ValueError("offset must be >= 0")
        if limit is not None and limit < 1:
            raise ValueError("limit must be >= 1")
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        total: int
        items: list[dict[str, Any]]
        used_index = False
        if synced:
            try:
                total, items = index.list_profile_headers(
                    instrument_id=instrument_id,
                    exchange=exchange,
                    review_status=review_status,
                    fiscal_year=fiscal_year,
                    latest_only=latest_only,
                    limit=limit,
                    offset=offset,
                )
                used_index = True
            except sqlite3.Error as exc:
                logger.warning(
                    "company_profile read index query failed (%s); falling back to direct scan",
                    exc,
                )
        if not used_index:
            total, items = self._direct_profile_headers(
                instrument_id=instrument_id,
                exchange=exchange,
                review_status=review_status,
                fiscal_year=fiscal_year,
                latest_only=latest_only,
                limit=limit,
                offset=offset,
            )
        payload: dict[str, Any] = {
            "schema_version": "company_profile_research_index.v1",
            "state": "found" if total > 0 else "idle",
            "total": total,
            "profiles": items,
            "coverage_assessment": "selected_scope_only",
            "full_report_completeness": "not_assessed",
            "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION,
        }
        if limit is not None or offset > 0:
            payload["returned"] = len(items)
            payload["limit"] = limit
            payload["offset"] = offset
        return payload

    def _direct_profile_headers(
        self,
        *,
        instrument_id: str | None = None,
        exchange: str | None = None,
        review_status: str | None = None,
        fiscal_year: int | None = None,
        latest_only: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Fallback direct file header scan when SQLite index cannot be written."""
        rows: list[tuple[Any, ...]] = []
        namespace = self.namespace_root
        target_instrument = instrument_id.strip() if instrument_id and instrument_id.strip() else None
        target_exchange = _normalize_exchange(exchange)
        target_status = review_status.strip() if review_status and review_status.strip() else None
        target_fy = int(fiscal_year) if fiscal_year is not None else None
        if namespace.is_dir():
            for path in sorted(namespace.glob("*.json")):
                if not path.is_file():
                    continue
                try:
                    st = path.stat()
                except OSError:
                    continue
                row = _parse_record_file(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
                if row is None or row[5] != "valid_header":
                    continue
                if target_instrument is not None and row[8] != target_instrument:
                    continue
                if target_exchange is not None and row[9] != target_exchange:
                    continue
                if target_fy is not None and row[11] != target_fy:
                    continue
                rows.append(row)
        if latest_only:
            def _rank_key(row: tuple[Any, ...]) -> tuple[Any, ...]:
                status = row[14]
                review_rank = (
                    2
                    if status in _REVIEWED_STATUSES
                    else 1
                    if status is not None
                    else 0
                )
                return (
                    row[10] or "",
                    row[17],
                    review_rank,
                    row[16],
                    -row[15],
                    row[2],
                    row[0],
                )

            best_by_inst: dict[str, tuple[Any, ...]] = {}
            for row in rows:
                inst = str(row[8])
                current = best_by_inst.get(inst)
                if current is None or _rank_key(row) > _rank_key(current):
                    best_by_inst[inst] = row
            rows = sorted(best_by_inst.values(), key=lambda r: str(r[0]))
        if target_status is not None:
            if target_status == "not_reviewed":
                rows = [r for r in rows if r[14] is None]
            else:
                rows = [r for r in rows if r[14] == target_status]
        total = len(rows)
        if offset > 0:
            rows = rows[offset:]
        if limit is not None:
            rows = rows[:limit]
        items = [
            {
                "instrument_id": row[8],
                "report_period": row[10],
                "document_type": row[12],
                "work_id": row[7],
                "review_status": row[14],
                "source_sha256": row[4],
            }
            for row in rows
        ]
        return total, items

    def release_retained_validation(self) -> None:
        """Drop process-lifetime validated models after a read has finished."""
        with self._snapshot_lock:
            self._validated_records.clear()
            self._validation_root = None
            self._validation_adapter = None
            self._validation_schema = None

    def research_profile_catalog(self) -> dict[str, Any]:
        """List readable workpapers without inferring accuracy or completeness.

        Counts and gap elements come from the same graded projection as detail
        reads, including valid supplements; excluded payloads are never counted.
        """
        items = []
        records, _ = self._validated_snapshot()
        for instrument_id, record in sorted(self._latest_by_instrument(records=records).items()):
            if not isinstance(record, CompanyProfileRuntimeRecordV3):
                continue
            profile = self._research_profile_from_record(record, records=records)
            visible = [entry["fact"] for entry in profile["facts"] if entry["fact"] is not None]
            items.append({
                "instrument_id": instrument_id,
                "report": profile["report"],
                "base_work_id": profile["base_work_id"],
                "latest_reading_work_id": profile["latest_reading_work_id"],
                "visible_fact_count": len(visible),
                "visible_metric_count": sum(len(fact["metrics"]) for fact in visible),
                "fact_states": dict(sorted(Counter(entry["state"] for entry in profile["facts"]).items())),
                "readings": [{**{key: reading[key] for key in ("work_id", "origin", "review_status")},
                              **({"review_execution": reading["review_execution"]} if "review_execution" in reading else {})}
                             for reading in profile["readings"]],
                "information_gap_count": sum(gap.get("active", True) for gap in profile["information_gaps"]),
                "information_gap_elements": sorted({gap["element"] for gap in profile["information_gaps"] if gap.get("active", True)}),
                "suggested_acquisition_count": sum(item.get("active", True) for item in profile["suggested_acquisitions"]),
                "suggested_acquisition_elements": sorted({item["element"] for item in profile["suggested_acquisitions"] if item.get("active", True)}),
            })
        return {
            "schema_version": "company_profile_research_catalog.v1",
            "state": "found" if items else "idle",
            "total": len(items),
            "profiles": items,
            "coverage_assessment": "selected_scope_only",
            "full_report_completeness": "not_assessed",
            "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION,
        }

    def plan_review_recovery(self, instrument_id: str, *, request_id: str,
                             reading_work_id: str | None = None, source_recheck_policy: str | None = None,
                             saved_review_input: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Bind a review-only follow-up plan; never enqueue or expose raw replies."""
        from .workpaper_review import (plan_review_follow_up, workpaper_hash,
            CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY, SAVED_REVIEW_RESUME_POLICY,
            SAVED_WIRE_FOLLOWUP_POLICY, current_review_binding)

        if saved_review_input is not None and source_recheck_policy not in {SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY}:
            raise ValueError("saved review input requires its explicit consumption version")

        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", request_id):
            raise ValueError("invalid review recovery request_id")
        records, _, _ = self._validated_records_for_instruments((instrument_id,))
        current = self._research_profile(instrument_id, records=records)
        chosen = reading_work_id or current["latest_reading_work_id"]
        reading = next((item for item in current["readings"] if item["work_id"] == chosen), None)
        if reading is None:
            raise ValueError("review reading is outside the current same-report lineage")
        record = self._latest_by_instrument(work_id=chosen, include_enrichments=True, records=records).get(instrument_id)
        if (not isinstance(record, CompanyProfileRuntimeRecordV3)
            or record.report.model_dump(mode="json") != current["report"]
            or workpaper_hash(record.workpaper) != reading["workpaper_sha256"]):
            raise ValueError("review reading changed while planning")
        follow_up = (reading["review_follow_up"] if reading.get("superseded_by_review_work_id")
                     else plan_review_follow_up(record.workpaper, record.workpaper_receipts))
        if source_recheck_policy is not None:
            seed, resume, receipts = self._prepare_review_recovery(record, source_recheck_policy=source_recheck_policy,
                records=records, saved_review_input=saved_review_input)
            if source_recheck_policy == SAVED_WIRE_FOLLOWUP_POLICY:
                follow_up = {"state": "planned", "execution_started": False,
                    "resume_mode": SAVED_WIRE_FOLLOWUP_POLICY, "next_purpose": resume["next_purpose"],
                    "max_new_logical_requests": resume["max_new_logical_requests"],
                    "retained_stages": [{"purpose": r["purpose"], "request_id": r["request_id"],
                        "response_sha256": r["response_hash"]} for r in resume["receipts"]],
                    "original_draft_sha256": resume["original_draft_hash"],
                    "binding_status": "validated_saved_wires", "reason": SAVED_WIRE_FOLLOWUP_POLICY}
            elif source_recheck_policy == SAVED_REVIEW_RESUME_POLICY:
                follow_up = plan_review_follow_up(record.workpaper, record.workpaper_receipts,
                    source_recheck_policy=source_recheck_policy)
            elif source_recheck_policy == RECOVERED_REPAIR_POLICY:
                follow_up = plan_review_follow_up(record.workpaper, record.workpaper_receipts,
                    source_recheck_policy=source_recheck_policy)
                follow_up["batch_candidate_ids"] = sorted(f["fact_id"] for f in resume["repair_response"]["repaired_facts"])
            elif resume is not None:
                raise ValueError("explicit source recheck cannot reuse prior review opinions")
            else:
                follow_up = plan_review_follow_up(seed, receipts)
        return {"schema_version": "company_profile_review_recovery_plan.v1", "request_id": request_id,
            "state": follow_up["state"], "execution_started": False,
            "instrument_id": instrument_id, "report": current["report"], "reading_work_id": chosen,
            "workpaper_sha256": workpaper_hash(record.workpaper), "review_follow_up": follow_up,
            "research_only": True, "production_authorization": PRODUCTION_AUTHORIZATION,
            **({"source_recheck_policy": source_recheck_policy} if source_recheck_policy is not None else {}),
            **({"saved_review_input": dict(saved_review_input)} if saved_review_input is not None else {}),
            **({"current_review_binding": current_review_binding(seed)}
               if source_recheck_policy in {CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY} else {})}

    def _prepare_review_recovery(self, record, *, source_recheck_policy=None, records=None, saved_review_input=None):
        from .workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY, ReviewRecoveryLink, prepare_review_recovery

        saved = _record_processing_identity(record)
        parent = None
        if source_recheck_policy in {None, RECOVERED_REPAIR_POLICY} and saved.get("source_recheck_policy") == CURRENT_DRAFT_REVIEW_POLICY:
            link = ReviewRecoveryLink.model_validate(saved.get("workpaper_review_recovery"))
            parent = self._latest_by_instrument(work_id=link.current_seed_work_id or link.base_work_id, include_enrichments=True,
                records=records).get(
                record.report.instrument_id)
        return prepare_review_recovery(record, source_recheck_policy=source_recheck_policy,
            current_draft_base=parent, saved_review_input=saved_review_input)

    def plan_enrichment(self, instrument_id: str, *, request_id: str, targets,
                        base_work_id: str | None = None) -> dict[str, Any]:
        """Bind questions to a readable version, without queuing or calling."""
        from .workpaper_enrichment import enrichment_plan_from_record

        records, _, _ = self._validated_records_for_instruments((instrument_id,))
        current = self._research_profile(instrument_id, records=records)
        from .workpaper_enrichment import EnrichmentTarget

        normalized_targets = [EnrichmentTarget.model_validate(t).model_dump(mode="json") for t in targets]
        prior = next((r["enrichment"] for r in current["readings"]
                      if r["enrichment"] and r["enrichment"]["request_id"] == request_id), None)
        if prior is not None:
            if prior["targets"] != normalized_targets or (base_work_id and prior["base_work_id"] != base_work_id):
                raise ValueError("enrichment request_id already names different questions or base")
            return {"state": "planned", "execution_started": False, "action": "enrich",
                "enrichment_plan": prior, "requires": ["explicit_model_and_finite_budget", "publication_write_permission"],
                "production_authorization": PRODUCTION_AUTHORIZATION}
        chosen = base_work_id or current["latest_reading_work_id"]
        if chosen not in {r["work_id"] for r in current["readings"]}:
            raise ValueError("base reading is outside the current same-report lineage")
        record = self._latest_by_instrument(work_id=chosen, include_enrichments=True, records=records)[instrument_id]
        plan = enrichment_plan_from_record(record, request_id=request_id, targets=normalized_targets)
        return {"state": "planned", "execution_started": False,
            "action": "enrich", "enrichment_plan": plan.model_dump(mode="json"),
            "requires": ["explicit_model_and_finite_budget", "publication_write_permission"],
            "production_authorization": PRODUCTION_AUTHORIZATION}

    def _select_profiles(
        self,
        instrument_ids: Sequence[str],
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
        records=None,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        records = self._validated_snapshot()[0] if records is None else records
        latest = self._latest_by_instrument(
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        if instrument_ids:
            selected = [
                latest[instrument_id]
                for instrument_id in instrument_ids
                if instrument_id in latest
            ]
            missing = [
                instrument_id
                for instrument_id in instrument_ids
                if instrument_id not in latest
            ]
        else:
            selected = [latest[key] for key in sorted(latest)]
            missing = []
        if processing_identity is None and work_id is None:
            # Legacy single-reading queries keep their old selection. Only an
            # explicit component restriction opts into its exact linked successor.
            component_records = {}
            all_records = {}
            for candidate in records:
                all_records[candidate.work_id] = candidate
                if (isinstance(candidate, CompanyProfileRuntimeRecordV3) and (
                    candidate.workpaper.use_review and any(d.metric_restrictions or d.subject_scope_restriction
                                                           for d in candidate.workpaper.use_review.decisions)
                    or candidate.workpaper.quality_review and (
                        candidate.workpaper.quality_review.metric_limit_policy is not None
                        or candidate.workpaper.quality_review.subject_scope_limit_policy is not None)
                )):
                    component_records[candidate.work_id] = candidate
            if component_records:
                for index, base in enumerate(selected):
                    if isinstance(base, CompanyProfileRuntimeRecordV3) and any(c.report == base.report for c in component_records.values()):
                        lineage = self._research_profile_from_record(base, records=records)
                        if any(r["work_id"] in component_records for r in lineage["readings"]):
                            from .workpaper_review import workpaper_hash

                            successor = all_records.get(lineage["latest_reading_work_id"])
                            if (not isinstance(successor, CompanyProfileRuntimeRecordV3) or successor.report != base.report
                                or workpaper_hash(successor.workpaper) != lineage["readings"][-1]["workpaper_sha256"]):
                                raise ValueError("component-restricted lineage changed while querying")
                            selected[index] = successor
        return [self.render_profile(item) for item in selected], missing

    def _latest_by_instrument(
        self,
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
        include_enrichments: bool = False,
        records=None,
    ) -> dict[str, CompanyProfileRuntimeRecord]:
        latest: dict[str, CompanyProfileRuntimeRecord] = {}
        wanted_identity = (
            None if processing_identity is None else dict(processing_identity)
        )
        if records is None:
            if work_id:
                records = self._validated_records_for_work_id(work_id)[0]
            else:
                records = self._validated_snapshot()[0]
        for record in records:
            if (not include_enrichments and not work_id and wanted_identity is None and any(
                _record_processing_identity(record).get(key) for key in ("workpaper_enrichment", "workpaper_review_recovery"))):
                continue
            if work_id and record.work_id != work_id:
                continue
            if (
                wanted_identity is not None
                and _record_processing_identity(record) != wanted_identity
            ):
                continue
            instrument_id = record.report.instrument_id
            current = latest.get(instrument_id)
            if current is None or _record_sort_key(record) > _record_sort_key(current):
                latest[instrument_id] = record
        if not include_enrichments and work_id is None and wanted_identity is None:
            # Only new, exact publication links opt out of legacy root ordering.
            # Old release markers and explicit historical queries stay unchanged.
            releases = []
            for record in records:
                release = _record_processing_identity(record).get("independent_research_release")
                if (isinstance(record, CompanyProfileRuntimeRecordV3)
                    and isinstance(release, Mapping) and "previous_root_work_id" in release):
                    releases.append((record, release))
            if releases:
                from .workpaper_review import ReviewRecoveryLink, workpaper_hash

                by_id = {record.work_id: record for record in records}
                for instrument_id, root in latest.items():
                    visited = {root.work_id}
                    while isinstance(root, CompanyProfileRuntimeRecordV3):
                        candidates = []
                        for successor, release in releases:
                            if (successor.report != root.report
                                or successor.workpaper.use_review is None
                                or release.get("previous_root_work_id") != root.work_id
                                or release.get("previous_root_workpaper_sha256") != workpaper_hash(root.workpaper)):
                                continue
                            previous = self._research_profile_from_record(root, records=records)["readings"][-1]
                            if (release.get("previous_reading_work_id") != previous["work_id"]
                                or ("previous_reading_workpaper_sha256" in release
                                    and release["previous_reading_workpaper_sha256"] != previous["workpaper_sha256"])):
                                continue
                            try:
                                link = ReviewRecoveryLink.model_validate(
                                    _record_processing_identity(successor).get("workpaper_review_recovery"))
                            except ValueError:
                                continue
                            parent = by_id.get(link.base_work_id)
                            if (not isinstance(parent, CompanyProfileRuntimeRecordV3)
                                or parent.report != root.report or link.report != root.report
                                or link.base_workpaper_sha256 != workpaper_hash(parent.workpaper)
                                or successor.workpaper.quality_review is None):
                                continue
                            # Use the same content-bound review lineage as detail/export.
                            lineage = self._research_profile_from_record(parent, records=records)
                            if successor.work_id in {r["work_id"] for r in lineage["readings"]}:
                                candidates.append(successor)
                        if len(candidates) != 1 or candidates[0].work_id in visited:
                            break  # Conflicting releases never pick by work_id/mtime.
                        root = candidates[0]
                        visited.add(root.work_id)
                    latest[instrument_id] = root
        return latest

    def _evict_removed_cached_records(self, removed_filenames: Sequence[str]) -> None:
        if not removed_filenames:
            return
        removed_set = set(removed_filenames)
        with self._snapshot_lock:
            for cached_path in list(self._validated_records):
                if cached_path.name in removed_set:
                    self._validated_records.pop(cached_path, None)

    def _validate_paths(
        self,
        paths: Sequence[Path],
        *,
        removed_filenames: Sequence[str] = (),
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None]]:
        """Read and strictly Pydantic-validate ONLY the specified paths, reusing identical digests."""
        with self._snapshot_lock:
            root, adapter = self.namespace_root.resolve(), _RUNTIME_ADAPTER
            schema = getattr(adapter, "validator", None)
            if (
                root != self._validation_root
                or adapter is not self._validation_adapter
                or schema is not self._validation_schema
            ):
                self._validated_records.clear()
                self._validation_root, self._validation_adapter = root, adapter
                self._validation_schema = schema
            if removed_filenames:
                removed_set = set(removed_filenames)
                for cached_path in list(self._validated_records):
                    if cached_path.name in removed_set:
                        self._validated_records.pop(cached_path, None)
            records: list[CompanyProfileRuntimeRecord] = []
            versions: dict[Path, bytes | None] = {}
            for path in paths:
                if not path.is_file():
                    self._validated_records.pop(path, None)
                    continue
                try:
                    raw = path.read_bytes()
                except OSError:
                    versions[path] = None
                    continue
                digest = hashlib.sha256(raw).digest()
                versions[path] = digest
                cached = self._validated_records.get(path)
                if cached is not None and cached[0] == digest:
                    record = cached[1]
                else:
                    try:
                        record = adapter.validate_json(raw)
                    except ValueError:
                        record = None  # Preserve local malformed/source-invalid isolation.
                    self._validated_records[path] = (digest, record)
                if record is not None:
                    records.append(record.model_copy(deep=True))
            return tuple(records), versions

    def _validated_records_for_instruments(
        self,
        instrument_ids: Sequence[str],
        *,
        include_malformed_versions: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool]:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if not synced:
            records, versions = self._validated_snapshot()
            return records, versions, False
        return self._validated_records_for_instruments_synced(
            index,
            instrument_ids,
            removed_filenames=removed,
            include_malformed_versions=include_malformed_versions,
        )

    def _validated_records_for_instruments_synced(
        self,
        index: _CompanyProfileReadIndex,
        instrument_ids: Sequence[str],
        *,
        removed_filenames: Sequence[str] = (),
        include_malformed_versions: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool]:
        try:
            filenames = index.filenames_for_instruments(instrument_ids)
            malformed = (
                index.malformed_or_unreadable_filenames()
                if include_malformed_versions
                else []
            )
        except sqlite3.Error as exc:
            logger.warning(
                "company_profile read index lookup failed (%s); falling back to direct snapshot",
                exc,
            )
            records, versions = self._validated_snapshot()
            return records, versions, False
        paths = [self.namespace_root / fn for fn in filenames]
        records, versions = self._validate_paths(
            paths, removed_filenames=removed_filenames
        )
        if include_malformed_versions:
            for fn in malformed:
                mpath = self.namespace_root / fn
                if mpath in versions or not mpath.exists():
                    continue
                try:
                    versions[mpath] = hashlib.sha256(mpath.read_bytes()).digest()
                except OSError:
                    versions[mpath] = None
        return records, versions, True

    def _validated_records_for_work_id(
        self,
        work_id: str,
        *,
        include_malformed_versions: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool, str | None]:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if not synced:
            records, versions = self._validated_snapshot()
            return records, versions, False, None
        try:
            instrument_id = index.instrument_for_work_id(work_id)
        except sqlite3.Error as exc:
            logger.warning(
                "company_profile read index work_id lookup failed (%s); falling back to direct snapshot",
                exc,
            )
            records, versions = self._validated_snapshot()
            return records, versions, False, None
        if instrument_id is None:
            if removed:
                self._evict_removed_cached_records(removed)
            return (), {}, True, None
        records, versions, used_index = self._validated_records_for_instruments_synced(
            index,
            (instrument_id,),
            removed_filenames=removed,
            include_malformed_versions=include_malformed_versions,
        )
        return records, versions, used_index, instrument_id

    def _scoped_record_versions(
        self, instrument_ids: Sequence[str]
    ) -> dict[Path, bytes | None] | None:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        if not synced:
            return None
        try:
            filenames = sorted(
                set(index.filenames_for_instruments(instrument_ids))
                | set(index.malformed_or_unreadable_filenames())
            )
        except sqlite3.Error:
            return None
        versions: dict[Path, bytes | None] = {}
        for fn in filenames:
            path = self.namespace_root / fn
            if not path.is_file():
                continue
            try:
                versions[path] = hashlib.sha256(path.read_bytes()).digest()
            except OSError:
                versions[path] = None
        return versions

    def _validated_snapshot(self):
        """Read current bytes; reuse strict validation only for identical content.

        Entries belong to this exact namespace and compiled validation policy.
        Keep only the latest observed version of each readable file, including
        source-invalid results. Never expose the retained mutable model graph.
        """
        with self._snapshot_lock:
            root, adapter = self.namespace_root.resolve(), _RUNTIME_ADAPTER
            schema = getattr(adapter, "validator", None)
            if (root != self._validation_root or adapter is not self._validation_adapter
                or schema is not self._validation_schema):
                self._validated_records.clear()
                self._validation_root, self._validation_adapter = root, adapter
                self._validation_schema = schema
            records, versions, current = [], {}, {}
            for path in self.namespace_root.glob("*.json"):
                if not path.is_file():
                    continue
                try:
                    raw = path.read_bytes()
                except OSError:
                    versions[path] = None
                    continue
                digest = hashlib.sha256(raw).digest()
                versions[path] = digest
                cached = self._validated_records.get(path)
                if cached is not None and cached[0] == digest:
                    record = cached[1]
                else:
                    try:
                        record = adapter.validate_json(raw)
                    except ValueError:
                        record = None  # Preserve local malformed/source-invalid isolation.
                current[path] = (digest, record)
                if record is not None:
                    records.append(record.model_copy(deep=True))
            self._validated_records = current
            return tuple(records), versions

    def _record_versions(self):
        versions = {}
        for path in self.namespace_root.glob("*.json"):
            if not path.is_file():
                continue
            try:
                versions[path] = hashlib.sha256(path.read_bytes()).digest()
            except OSError:
                versions[path] = None
        return versions

    def render_profile(self, record: CompanyProfileRuntimeRecord) -> dict[str, Any]:
        checkpoint = self._load_checkpoint(record.work_id)
        accepted = _accepted_facts(checkpoint)
        gaps = _gaps(record, checkpoint)
        assessment = record.assessment
        dimensions = [
            _dimension_view(assessment.principal_business),
            _dimension_view(assessment.products_services),
            _dimension_view(assessment.revenue_model),
        ]
        knowledge_time = next(
            (
                str(item.get("knowledge_time") or "")
                for item in accepted
                if item.get("knowledge_time")
            ),
            record.report.published_at,
        )
        profile = {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "storage_namespace": record.storage_namespace,
            "writer": record.writer,
            "work_id": record.work_id,
            "instrument_id": record.report.instrument_id,
            "report": json_compatible(record.report),
            "freshness": {
                "report_period": record.report.report_period,
                "published_at": record.report.published_at,
                "document_version": record.report.document_version,
                "knowledge_time": knowledge_time,
            },
            "core_complete": assessment.core_complete,
            "dimensions": dimensions,
            "accepted_facts": accepted,
            "gaps": gaps,
            "evidence_gap_codes": list(record.evidence_gap_codes),
            "commodity_exposure": _commodity_exposure_view(
                report=record.report,
                checkpoint=checkpoint,
                knowledge_time=knowledge_time,
            ),
        }
        if isinstance(record, CompanyProfileRuntimeRecordV3):
            from .workpaper import extraction_calls, workpaper_elements, render_workpaper, WORKPAPER_FOCUSED_REVIEW_POLICY
            from .workpaper_delivery import project_workpaper_delivery
            from .workpaper_review import initial_review_models

            profile["schema_version"] = "company_profile_common_core_profile.v3"
            profile["workpaper"] = record.workpaper.model_dump(mode="json")
            delivery = project_workpaper_delivery(record.workpaper)
            profile["workpaper_raw_for_audit"] = True
            profile["workpaper_delivery"] = delivery
            profile["workpaper_markdown"] = render_workpaper(record.workpaper, delivery=delivery)
            review = record.workpaper.quality_review
            profile["workpaper_status"] = (
                "model_reviewed_pending_verification"
                if review is not None and review.status == "completed"
                else "review_limited_pending_verification"
                if review is not None else "pending_verification"
            )
            profile["workpaper_receipts"] = list(record.workpaper_receipts)
            elements = workpaper_elements(record.workpaper)
            facts = [fact for element in elements.values() for fact in element.facts]
            generation = record.workpaper.generation
            extraction_models = (
                list(dict.fromkeys(c.model for c in extraction_calls(generation) if c.model))
                if generation else []
            )
            extraction_model_summary = (
                " + ".join(extraction_models)
                if len(extraction_models) > 1
                else (generation.extraction.model if generation else None)
            )
            review_models = initial_review_models(review)
            review_model_summary = (
                " + ".join(review_models)
                if len(review_models) > 1
                else (review_models[0] if review_models else None)
            )
            profile["workpaper_summary"] = {
                "origin": record.workpaper.origin,
                "business_description": "\n".join(e["fact"]["text"] for e in delivery["facts"]
                                                  if e["element"] == "business_structure" and e["fact"] is not None),
                "fact_count": len(facts),
                "metric_count": sum(len(f.metrics) for f in facts),
                "element_fact_counts": {name: len(element.facts) for name, element in elements.items()},
                "review_status": review.status if review else None,
                "open_finding_count": sum(f.resolution != "corrected_pending_trust" for f in review.findings) if review else None,
                "extraction_model": extraction_model_summary,
                **({"extraction_models": extraction_models} if generation and generation.extraction_phases else {}),
                "review_model": review_model_summary,
                **({"review_models": review_models}
                   if len(review_models) > 1 or (review is not None and review.policy_version == WORKPAPER_FOCUSED_REVIEW_POLICY)
                   else {}),
                "delivery_counts": delivery["counts"],
                "delivery_pending_review_count": delivery["pending_review_count"],
                **{f"delivery_{key}_count": value for key, value in delivery["counts"].items()},
            }
            has_subject_gaps = any(entry.get("subject_scope_gap") for entry in delivery["facts"])
            if has_subject_gaps or any(entry.get("metric_gaps") for entry in delivery["facts"]):
                visible = [entry["fact"] for entry in delivery["facts"] if entry["fact"] is not None]
                profile["workpaper_summary"].update(
                    fact_count=len(visible), metric_count=sum(len(fact["metrics"]) for fact in visible),
                    metric_gaps=[{"fact_id": entry["fact_id"], "element": entry["element"], **gap}
                                 for entry in delivery["facts"] for gap in entry.get("metric_gaps", [])],
                )
            if has_subject_gaps:
                profile["workpaper_summary"].update(
                    element_fact_counts={name: sum(entry["element"] == name and entry["fact"] is not None
                                                  for entry in delivery["facts"]) for name in elements},
                    subject_scope_gaps=[{"fact_id": entry["fact_id"], "element": entry["element"],
                                         **entry["subject_scope_gap"]}
                                        for entry in delivery["facts"] if entry.get("subject_scope_gap")],
                )
        elif isinstance(record, CompanyProfileRuntimeRecordV2):
            from .report_interpretation import research_views

            profile["schema_version"] = "company_profile_common_core_profile.v2"
            profile["three_views"] = research_views(record.report_interpretation)
        return profile

    def _load_checkpoint(self, work_id: str) -> dict[str, Any]:
        path = self.namespace_root / "checkpoints" / f"{work_id}.json"
        if not path.is_file():
            return {}
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}
        return payload if isinstance(payload, dict) else {}


def _record_processing_identity(record: CompanyProfileRuntimeRecord) -> dict[str, Any]:
    identity = record.execution.input_identity
    if identity is None:
        return {}
    raw = identity.processing_identity
    return dict(raw) if raw else {}


def _record_sort_key(
    record: CompanyProfileRuntimeRecord,
) -> tuple[str, str, str, int, str]:
    current = default_processing_identity()
    return (
        str(record.report.report_period),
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
    records = _accepted_semantic_records(checkpoint)
    evidence = tuple(
        item
        for record in records
        for item in record.evidence
        if item.report == report
    )
    status = (
        AssessmentStatus.ASSESSED
        if records
        else AssessmentStatus.NOT_ASSESSED
    )
    try:
        assessment = assess_commodity_exposures(
            report=report,
            assessment_status=status,
            accepted_records=records,
            checked_evidence=evidence,
        )
    except (TypeError, ValueError):
        assessment = assess_commodity_exposures(
            report=report,
            assessment_status=AssessmentStatus.EXTRACTION_FAILED,
            checked_evidence=evidence,
        )
    return {
        "assessment": json_compatible(assessment),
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


def _accepted_semantic_records(
    checkpoint: Mapping[str, Any],
) -> tuple[SemanticRecord, ...]:
    records: list[SemanticRecord] = []
    seen: set[str] = set()
    for raw in _iter_accepted_raw(checkpoint):
        try:
            if isinstance(raw, Mapping):
                record = _RECORD_ADAPTER.validate_json(json.dumps(raw))
            else:
                record = _RECORD_ADAPTER.validate_python(raw)
        except (TypeError, ValueError):
            continue
        if not record.record_id or record.record_id in seen:
            continue
        seen.add(record.record_id)
        records.append(record)
    return tuple(records)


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


def _write_stage4_export(
    target: Path,
    views: Sequence[Mapping[str, Any]],
) -> list[str]:
    written: list[str] = []
    if not views:
        return written
    for view in views:
        path = target / _stage4_filename(view)
        path.write_text(
            json.dumps(view, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        written.append(str(path))
    csv_path = target / "stage4_records.csv"
    _write_stage4_csv(csv_path, views)
    written.append(str(csv_path))
    return written


def _stage4_filename(view: Mapping[str, Any]) -> str:
    instrument = _SAFE_NAME.sub("_", str(view.get("instrument_id") or "unknown"))
    period = _SAFE_NAME.sub(
        "_",
        str((view.get("report") or {}).get("report_period") or "unknown"),
    )
    return f"{instrument}_{period}.stage4.json"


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
        "restricted_views": [
            {
                "instrument_id": view.get("instrument_id"),
                "report": view.get("report"),
                "core_profile_complete": view.get("core_profile_complete"),
                "gaps": view.get("gaps"),
                "production_authorization": view.get("production_authorization"),
                "scale_quality_claim_allowed": view.get("scale_quality_claim_allowed"),
                "chapters": [
                    {
                        "chapter_task": chapter.get("chapter_task"),
                        "plan_version": chapter.get("plan_version"),
                        "delivered": chapter.get("delivered"),
                        "reason": chapter.get("reason"),
                    }
                    for chapter in view.get("chapters") or ()
                ],
                "file": _stage4_filename(view),
            }
            for view in views
        ],
        "files": list(files),
        "legacy_export_used": False,
    }


_STAGE4_CSV_FIELDS = (
    "instrument_id",
    "report_id",
    "document_version",
    "content_hash",
    "report_period",
    "chapter_task",
    "plan_version",
    "delivered",
    "reason",
    "row_kind",
    "record_id",
    "page",
    "unit",
    "value",
    "bounded_quote",
    "outcome",
    "coverage_status",
    "payload_json",
)


def _write_stage4_csv(path: Path, views: Sequence[Mapping[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_STAGE4_CSV_FIELDS)
        writer.writeheader()
        for view in views:
            report = view.get("report") or {}
            for chapter in view.get("chapters") or ():
                facts = list(chapter.get("facts") or ())
                coverage = list(chapter.get("coverage") or ())
                if not facts and not coverage:
                    writer.writerow(
                        _stage4_csv_row(
                            view,
                            report,
                            chapter,
                            row_kind="chapter",
                            payload={},
                        )
                    )
                for fact in facts:
                    writer.writerow(
                        _stage4_csv_row(
                            view,
                            report,
                            chapter,
                            row_kind="fact",
                            payload=fact,
                        )
                    )
                for item in coverage:
                    writer.writerow(
                        _stage4_csv_row(
                            view,
                            report,
                            chapter,
                            row_kind="coverage",
                            payload=item,
                        )
                    )


def _stage4_csv_row(
    view: Mapping[str, Any],
    report: Mapping[str, Any],
    chapter: Mapping[str, Any],
    *,
    row_kind: str,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "instrument_id": view.get("instrument_id"),
        "report_id": report.get("report_id"),
        "document_version": report.get("document_version"),
        "content_hash": report.get("content_hash"),
        "report_period": report.get("report_period"),
        "chapter_task": chapter.get("chapter_task"),
        "plan_version": chapter.get("plan_version"),
        "delivered": chapter.get("delivered"),
        "reason": chapter.get("reason") or "",
        "row_kind": row_kind,
        "record_id": payload.get("record_id") or "",
        "page": payload.get("page") if payload else "",
        "unit": payload.get("unit") if payload else "",
        "value": payload.get("value") if payload else "",
        "bounded_quote": _bounded_quote(payload),
        "outcome": payload.get("outcome") if payload else "",
        "coverage_status": payload.get("coverage_status") if payload else "",
        "payload_json": (json.dumps(payload, ensure_ascii=False) if payload else ""),
    }


def _bounded_quote(payload: Mapping[str, Any]) -> str:
    if not payload:
        return ""
    direct = payload.get("bounded_quote")
    if direct:
        return str(direct)
    evidence = payload.get("evidence")
    if isinstance(evidence, list) and evidence and isinstance(evidence[0], Mapping):
        quote = evidence[0].get("bounded_quote")
        if quote:
            return str(quote)
        anchor = evidence[0].get("anchor")
        if isinstance(anchor, Mapping) and anchor.get("bounded_quote"):
            return str(anchor["bounded_quote"])
    return ""
