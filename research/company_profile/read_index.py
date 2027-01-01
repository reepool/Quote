"""SQLite read-index storage and V3 record parsing for company-profile reads."""

from __future__ import annotations

import logging
import contextlib
import errno
import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
import threading
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE
from typing import Any

from .logical_view import (
    EVOLUTION_STORAGE_NAMESPACE,
    extract_evolution_metadata,
    extract_record_phase2_metadata,
    validate_as_of_date,
)

logger = logging.getLogger("research.company_profile.reads")


READ_INDEX_FILENAME = "company_profile_read_index.sqlite3"

READ_INDEX_SCHEMA_VERSION = "2"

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
    "published_at",
    "effective_knowledge_date",
    "update_mode",
    "change_tier",
    "regime_id",
    "is_transition_year",
    "audit_opinion_type",
    "same_period_predecessor_work_id",
    "prior_fiscal_year_work_id",
)

_RECORD_FILE_COLUMN_SET = frozenset(_RECORD_FILE_COLUMNS)

_EVOLUTION_FILE_COLUMNS = (
    "filename",
    "size_bytes",
    "mtime_ns",
    "st_ino",
    "source_sha256",
    "parse_status",
    "evolution_id",
    "instrument_id",
    "evolution_kind",
    "from_fiscal_year",
    "to_fiscal_year",
    "from_work_id",
    "to_work_id",
    "from_document_version",
    "to_document_version",
    "reconciliation_policy_version",
    "summary_json",
)

_EVOLUTION_FILE_COLUMN_SET = frozenset(_EVOLUTION_FILE_COLUMNS)

_INDEX_LOCK_GUARD = threading.Lock()

_INDEX_THREAD_LOCKS: dict[str, threading.Lock] = {}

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
            None,
            None,
            None,
            None,
            None,
            0,
            None,
            None,
            None,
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
            None,
            None,
            None,
            None,
            None,
            0,
            None,
            None,
            None,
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
            None,
            None,
            None,
            None,
            None,
            0,
            None,
            None,
            None,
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

    phase2 = extract_record_phase2_metadata(data)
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
        phase2["published_at"],
        phase2["effective_knowledge_date"],
        phase2["update_mode"],
        phase2["change_tier"],
        phase2["regime_id"],
        phase2["is_transition_year"],
        phase2["audit_opinion_type"],
        phase2["same_period_predecessor_work_id"],
        phase2["prior_fiscal_year_work_id"],
    )

def _parse_evolution_file(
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
            filename, size_bytes, mtime_ns, st_ino, "", "unreadable",
            None, None, None, None, None, None, None, None, None, None, "{}",
        )
    sha = hashlib.sha256(raw).hexdigest()
    try:
        data = json.loads(raw)
    except ValueError:
        return (
            filename, size_bytes, mtime_ns, st_ino, sha, "malformed",
            None, None, None, None, None, None, None, None, None, None, "{}",
        )
    meta = extract_evolution_metadata(data) if isinstance(data, dict) else None
    if meta is None:
        return (
            filename, size_bytes, mtime_ns, st_ino, sha, "non_evolution",
            None, None, None, None, None, None, None, None, None, None, "{}",
        )
    return (
        filename, size_bytes, mtime_ns, st_ino, sha, "valid_evolution",
        meta["evolution_id"],
        meta["instrument_id"],
        meta["evolution_kind"],
        meta["from_fiscal_year"],
        meta["to_fiscal_year"],
        meta["from_work_id"],
        meta["to_work_id"],
        meta["from_document_version"],
        meta["to_document_version"],
        meta["reconciliation_policy_version"],
        meta["summary_json"],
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
            non_null_metric_count INTEGER NOT NULL DEFAULT 0,
            published_at TEXT,
            effective_knowledge_date TEXT,
            update_mode TEXT,
            change_tier TEXT,
            regime_id TEXT,
            is_transition_year INTEGER NOT NULL DEFAULT 0,
            audit_opinion_type TEXT,
            same_period_predecessor_work_id TEXT,
            prior_fiscal_year_work_id TEXT
        );

        CREATE TABLE IF NOT EXISTS evolution_files (
            filename TEXT PRIMARY KEY,
            size_bytes INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            st_ino INTEGER NOT NULL,
            source_sha256 TEXT NOT NULL,
            parse_status TEXT NOT NULL,
            evolution_id TEXT,
            instrument_id TEXT,
            evolution_kind TEXT,
            from_fiscal_year INTEGER,
            to_fiscal_year INTEGER,
            from_work_id TEXT,
            to_work_id TEXT,
            from_document_version TEXT,
            to_document_version TEXT,
            reconciliation_policy_version TEXT,
            summary_json TEXT NOT NULL DEFAULT '{}'
        );

        CREATE INDEX IF NOT EXISTS idx_record_files_instrument
            ON record_files(instrument_id);
        CREATE INDEX IF NOT EXISTS idx_record_files_work_id
            ON record_files(work_id);
        CREATE INDEX IF NOT EXISTS idx_record_files_review_filter
            ON record_files(parse_status, review_status, exchange, fiscal_year, instrument_id);
        CREATE INDEX IF NOT EXISTS idx_record_files_pit
            ON record_files(instrument_id, effective_knowledge_date, fiscal_year);
        CREATE INDEX IF NOT EXISTS idx_evolution_pair
            ON evolution_files(instrument_id, evolution_kind, from_fiscal_year, to_fiscal_year);
        """
    )

_UPSERT_SQL = (
    f"INSERT OR REPLACE INTO record_files ({', '.join(_RECORD_FILE_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in _RECORD_FILE_COLUMNS)})"
)

_UPSERT_EVO_SQL = (
    f"INSERT OR REPLACE INTO evolution_files ({', '.join(_EVOLUTION_FILE_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in _EVOLUTION_FILE_COLUMNS)})"
)

class _CompanyProfileReadIndex:
    """Derived, rebuildable per-root SQLite read index for V3/legacy JSON headers."""

    def __init__(self, output_root: str | Path, *, research_db: str | Path | None = None) -> None:
        self.output_root = Path(output_root)
        self.namespace_root = self.output_root / COMMON_CORE_STORAGE_NAMESPACE
        self.evolution_root = self.output_root / EVOLUTION_STORAGE_NAMESPACE
        self.db_path = self.output_root / READ_INDEX_FILENAME
        self._lock = _index_thread_lock(self.db_path)
        self.research_db = Path(research_db) if research_db is not None else None
        parent = self.output_root.resolve().parent
        if self.research_db is None and parent.parts[-2:] == ("data", "research"):
            self.research_db = parent.parent / "research.db"

    def effective_versions(
        self, instrument_ids: set[str] | None = None,
    ) -> dict[tuple[str, str], str]:
        """Read the current PDF hashes once per selection, independently of JSON sync."""
        if instrument_ids is not None and not instrument_ids:
            return {}
        if self.research_db is None or not self.research_db.is_file():
            return {}
        sql = """
            SELECT instrument_id, report_period, content_hash
            FROM effective_annual_reports
            WHERE visibility_state = 'production' AND availability = 'local_valid'
              AND document_family = 'annual_report' AND is_full_report = 1
              AND content_hash <> ''
        """
        params: tuple[str, ...] = ()
        try:
            uri = f"{self.research_db.resolve().as_uri()}?mode=ro"
            with contextlib.closing(sqlite3.connect(uri, uri=True)) as conn:
                rep_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(effective_annual_reports)")}
                if "decision_state" in rep_cols:
                    sql += " AND decision_state = 'current'"
                if instrument_ids and len(instrument_ids) <= 900:
                    params = tuple(instrument_ids)
                    sql += " AND instrument_id IN (" + ", ".join("?" for _ in params) + ")"
                return {
                    (stock, period): version
                    for stock, period, version in conn.execute(sql, params)
                }
        except sqlite3.Error as exc:
            logger.warning("Cannot resolve effective annual reports in %s: %s", self.research_db, exc)
            return {}

    def _connect(
        self,
        path: Path | None = None,
        *,
        wal: bool = True,
        readonly: bool = False,
    ) -> sqlite3.Connection:
        target = self.db_path if path is None else path
        if readonly:
            conn = sqlite3.connect(
                f"{target.resolve().as_uri()}?mode=ro", timeout=5.0, isolation_level=None, uri=True
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA query_only=ON")
            return conn
        conn = sqlite3.connect(str(target), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        if wal:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _scan_dir(self, directory: Path) -> dict[str, tuple[int, int, int]]:
        disk_files: dict[str, tuple[int, int, int]] = {}
        if not directory.is_dir():
            return disk_files
        is_reg = stat.S_ISREG
        try:
            with os.scandir(directory) as entries:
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

    def _scan_namespace(self) -> dict[str, tuple[int, int, int]]:
        return self._scan_dir(self.namespace_root)

    def _scan_evolution_namespace(self) -> dict[str, tuple[int, int, int]]:
        return self._scan_dir(self.evolution_root)

    def _parse_evolution_batch(
        self,
        items: Sequence[tuple[str, tuple[int, int, int]]],
    ) -> list[tuple[Any, ...]]:
        if not items:
            return []
        evo_dir = self.evolution_root
        parsed = [
            _parse_evolution_file(fn, evo_dir / fn, meta[0], meta[1], meta[2])
            for fn, meta in items
        ]
        return [row for row in parsed if row is not None]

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
            if not _RECORD_FILE_COLUMN_SET.issubset(cols):
                return False
            evo_cols = {
                str(col["name"])
                for col in conn.execute("PRAGMA table_info(evolution_files)").fetchall()
            }
            return _EVOLUTION_FILE_COLUMN_SET.issubset(evo_cols)
        except sqlite3.DatabaseError:
            return False

    def _remove_wal_sidecars(self) -> None:
        for suffix in ("-wal", "-shm"):
            sidecar = Path(f"{self.db_path}{suffix}")
            with contextlib.suppress(OSError):
                sidecar.unlink()

    def _rebuild_atomic(
        self,
        disk_files: Mapping[str, tuple[int, int, int]],
        evo_files: Mapping[str, tuple[int, int, int]] | None = None,
    ) -> bool:
        rows = self._parse_batch(list(disk_files.items()))
        resolved_evo = self._scan_evolution_namespace() if evo_files is None else evo_files
        evo_rows = self._parse_evolution_batch(list(resolved_evo.items()))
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
                if evo_rows:
                    conn.executemany(_UPSERT_EVO_SQL, evo_rows)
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
            evo_files = self._scan_evolution_namespace()
            if not self.db_path.exists():
                if not namespace_exists and not create_if_empty:
                    return True, ()
                try:
                    return self._rebuild_atomic(disk_files, evo_files), ()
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
                conn = self._connect(self.db_path, wal=False)
                if not self._schema_matches(conn):
                    conn.close()
                    conn = None
                    return self._rebuild_atomic(disk_files, evo_files), ()
                cur = conn.cursor()
                cur.row_factory = None
                db_files = {
                    fn: (sz, mt, ino)
                    for fn, sz, mt, ino in cur.execute(
                        "SELECT filename, size_bytes, mtime_ns, st_ino FROM record_files"
                    )
                }
                db_evo_files = {
                    fn: (sz, mt, ino)
                    for fn, sz, mt, ino in cur.execute(
                        "SELECT filename, size_bytes, mtime_ns, st_ino FROM evolution_files"
                    )
                }
                if db_files == disk_files and db_evo_files == evo_files:
                    return True, ()
                removed = tuple(fn for fn in db_files if fn not in disk_files)
                changed = [
                    (fn, meta)
                    for fn, meta in disk_files.items()
                    if db_files.get(fn) != meta
                ]
                evo_removed = tuple(fn for fn in db_evo_files if fn not in evo_files)
                evo_changed = [
                    (fn, meta)
                    for fn, meta in evo_files.items()
                    if db_evo_files.get(fn) != meta
                ]
                if not removed and not changed and not evo_removed and not evo_changed:
                    return True, ()
                parsed_rows = self._parse_batch(changed)
                parsed_evo_rows = self._parse_evolution_batch(evo_changed)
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
                    if evo_removed:
                        conn.executemany(
                            "DELETE FROM evolution_files WHERE filename = ?",
                            [(fn,) for fn in evo_removed],
                        )
                    if parsed_evo_rows:
                        conn.executemany(_UPSERT_EVO_SQL, parsed_evo_rows)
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
                        return self._rebuild_atomic(disk_files, evo_files), ()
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

    def upsert_evolution_file(self, path: Path) -> bool:
        """Best-effort single-file write-through update for ``evolution_files``."""
        target = Path(path)
        if not target.name.endswith(".json"):
            return False
        try:
            if target.parent.resolve() != self.evolution_root.resolve():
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
                        conn.execute("DELETE FROM evolution_files WHERE filename = ?", (target.name,))
                        conn.execute("COMMIT")
                        return True
                    finally:
                        conn.close()
                st = target.stat()
                row = _parse_evolution_file(target.name, target, st.st_size, st.st_mtime_ns, st.st_ino)
                if row is None:
                    return False
                if not self.db_path.exists():
                    return self._rebuild_atomic(self._scan_namespace(), self._scan_evolution_namespace())
                conn = self._connect(self.db_path, wal=True)
                try:
                    if not self._schema_matches(conn):
                        conn.close()
                        return self._rebuild_atomic(self._scan_namespace(), self._scan_evolution_namespace())
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(_UPSERT_EVO_SQL, row)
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
                logger.debug("company_profile evolution index upsert skipped for %s: %s", target, exc)
                return False

    def filenames_for_instruments(
        self,
        instrument_ids: Sequence[str],
        *,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        prune_latest_fiscal_year: bool = False,
    ) -> list[str]:
        unique_ids = list(dict.fromkeys(str(item).strip() for item in instrument_ids if str(item).strip()))
        if not unique_ids or not self.db_path.exists():
            return []
        cutoff = validate_as_of_date(as_of)
        conn = self._connect(self.db_path, wal=False, readonly=True)
        try:
            filenames: list[str] = []
            for start in range(0, len(unique_ids), 500):
                chunk = unique_ids[start : start + 500]
                placeholders = ", ".join("?" for _ in chunk)
                if fiscal_year is not None and cutoff is not None:
                    rows = conn.execute(
                        "SELECT filename FROM record_files"
                        f" WHERE instrument_id IN ({placeholders})"
                        "   AND fiscal_year = ?"
                        "   AND effective_knowledge_date IS NOT NULL"
                        "   AND effective_knowledge_date <= ?"
                        " ORDER BY filename",
                        [*chunk, int(fiscal_year), cutoff],
                    ).fetchall()
                elif fiscal_year is not None:
                    rows = conn.execute(
                        "SELECT filename FROM record_files"
                        f" WHERE instrument_id IN ({placeholders})"
                        "   AND fiscal_year = ?"
                        " ORDER BY filename",
                        [*chunk, int(fiscal_year)],
                    ).fetchall()
                elif cutoff is not None:
                    rows = conn.execute(
                        "WITH target_fy AS ("
                        "  SELECT instrument_id, MAX(fiscal_year) AS max_fy"
                        "  FROM record_files"
                        f"  WHERE instrument_id IN ({placeholders})"
                        "    AND parse_status = 'valid_header'"
                        "    AND is_enrichment = 0 AND is_review_recovery = 0"
                        "    AND fiscal_year IS NOT NULL"
                        "    AND effective_knowledge_date IS NOT NULL"
                        "    AND effective_knowledge_date <= ?"
                        "  GROUP BY instrument_id"
                        ")"
                        "SELECT r.filename FROM record_files r"
                        " JOIN target_fy t ON t.instrument_id = r.instrument_id AND t.max_fy = r.fiscal_year"
                        " WHERE r.effective_knowledge_date IS NOT NULL"
                        "   AND r.effective_knowledge_date <= ?"
                        " ORDER BY r.filename",
                        [*chunk, cutoff, cutoff],
                    ).fetchall()
                elif prune_latest_fiscal_year:
                    rows = conn.execute(
                        "WITH target_fy AS ("
                        "  SELECT instrument_id, MAX(fiscal_year) AS max_fy"
                        "  FROM record_files"
                        f"  WHERE instrument_id IN ({placeholders})"
                        "    AND parse_status = 'valid_header'"
                        "    AND is_enrichment = 0 AND is_review_recovery = 0"
                        "    AND fiscal_year IS NOT NULL"
                        "  GROUP BY instrument_id"
                        ")"
                        "SELECT r.filename FROM record_files r"
                        " JOIN target_fy t ON t.instrument_id = r.instrument_id AND t.max_fy = r.fiscal_year"
                        " ORDER BY r.filename",
                        chunk,
                    ).fetchall()
                else:
                    rows = conn.execute(
                        f"SELECT filename FROM record_files WHERE instrument_id IN ({placeholders}) ORDER BY filename",
                        chunk,
                    ).fetchall()
                filenames.extend(str(row["filename"]) for row in rows)
            return sorted(set(filenames))
        finally:
            conn.close()

    def available_fiscal_years_for_instruments(
        self,
        instrument_ids: Sequence[str],
        *,
        as_of: str | None = None,
    ) -> dict[str, list[int]]:
        unique_ids = list(dict.fromkeys(str(item).strip() for item in instrument_ids if str(item).strip()))
        if not unique_ids or not self.db_path.exists():
            return {}
        cutoff = validate_as_of_date(as_of)
        conn = self._connect(self.db_path, wal=False, readonly=True)
        try:
            years: dict[str, set[int]] = {}
            for start in range(0, len(unique_ids), 500):
                chunk = unique_ids[start : start + 500]
                placeholders = ", ".join("?" for _ in chunk)
                if cutoff is not None:
                    rows = conn.execute(
                        "SELECT DISTINCT instrument_id, fiscal_year FROM record_files"
                        f" WHERE instrument_id IN ({placeholders})"
                        "   AND parse_status = 'valid_header'"
                        "   AND fiscal_year IS NOT NULL"
                        "   AND effective_knowledge_date IS NOT NULL"
                        "   AND effective_knowledge_date <= ?"
                        " ORDER BY instrument_id, fiscal_year",
                        [*chunk, cutoff],
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT DISTINCT instrument_id, fiscal_year FROM record_files"
                        f" WHERE instrument_id IN ({placeholders})"
                        "   AND parse_status = 'valid_header'"
                        "   AND fiscal_year IS NOT NULL"
                        " ORDER BY instrument_id, fiscal_year",
                        chunk,
                    ).fetchall()
                for row in rows:
                    years.setdefault(str(row["instrument_id"]), set()).add(int(row["fiscal_year"]))
            return {inst: sorted(vals) for inst, vals in years.items()}
        finally:
            conn.close()

    def record_headers_for_instrument(
        self, instrument_id: str, *, as_of: str | None = None
    ) -> list[dict[str, Any]]:
        cleaned = str(instrument_id).strip()
        if not cleaned or not self.db_path.exists():
            return []
        cutoff = validate_as_of_date(as_of)
        conn = self._connect(self.db_path, wal=False, readonly=True)
        try:
            if cutoff is not None:
                rows = conn.execute(
                    "SELECT * FROM record_files"
                    " WHERE instrument_id = ?"
                    "   AND parse_status = 'valid_header'"
                    "   AND effective_knowledge_date IS NOT NULL"
                    "   AND effective_knowledge_date <= ?"
                    " ORDER BY fiscal_year ASC, effective_knowledge_date ASC, filename ASC",
                    (cleaned, cutoff),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM record_files"
                    " WHERE instrument_id = ? AND parse_status = 'valid_header'"
                    " ORDER BY fiscal_year ASC, effective_knowledge_date ASC, filename ASC",
                    (cleaned,),
                ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def evolution_headers_for_instrument(self, instrument_id: str) -> list[dict[str, Any]]:
        cleaned = str(instrument_id).strip().upper()
        if not cleaned or not self.db_path.exists():
            return []
        conn = self._connect(self.db_path, wal=False, readonly=True)
        try:
            rows = conn.execute(
                "SELECT * FROM evolution_files"
                " WHERE instrument_id = ? AND parse_status = 'valid_evolution'"
                " ORDER BY to_fiscal_year ASC, from_fiscal_year ASC, filename ASC",
                (cleaned,),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def instrument_for_work_id(self, work_id: str) -> str | None:
        cleaned = str(work_id).strip()
        if not cleaned or not self.db_path.exists():
            return None
        conn = self._connect(self.db_path, wal=False, readonly=True)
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
        conn = self._connect(self.db_path, wal=False, readonly=True)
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
        as_of: str | None = None,
        change_tier: str | None = None,
        audit_opinion_type: str | None = None,
        include_metadata: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[int, list[dict[str, Any]]]:
        if not self.db_path.exists():
            return 0, []
        cutoff = validate_as_of_date(as_of)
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
        if cutoff is not None:
            scope_clauses.append("effective_knowledge_date IS NOT NULL AND effective_knowledge_date <= ?")
            scope_params.append(cutoff)
        if change_tier is not None and change_tier.strip():
            scope_clauses.append("change_tier = ?")
            scope_params.append(change_tier.strip())
        if audit_opinion_type is not None and audit_opinion_type.strip():
            cleaned_op = audit_opinion_type.strip()
            if cleaned_op == "unknown":
                scope_clauses.append("(audit_opinion_type IS NULL OR audit_opinion_type = 'unknown')")
            else:
                scope_clauses.append("audit_opinion_type = ?")
                scope_params.append(cleaned_op)

        review_clause = ""
        review_params: list[Any] = []
        if review_status is not None and review_status.strip():
            cleaned_status = review_status.strip()
            if cleaned_status == "not_reviewed":
                review_clause = "review_status IS NULL"
            else:
                review_clause = "review_status = ?"
                review_params.append(cleaned_status)

        conn = self._connect(self.db_path, wal=False, readonly=True)
        try:
            include_extra = include_metadata or any(
                x is not None for x in (cutoff, change_tier, audit_opinion_type)
            )
            extra_cols = (
                ", fiscal_year, document_version, published_at, effective_knowledge_date,"
                " update_mode, change_tier, regime_id, is_transition_year, audit_opinion_type"
                if include_extra
                else ""
            )
            if latest_only:
                versions = {} if cutoff is not None else self.effective_versions(
                    {instrument_id.strip()} if instrument_id and instrument_id.strip() else None
                )
                conn.create_function(
                    "is_effective_report", 3,
                    lambda stock, period, version: int(
                        version is not None and versions.get((stock, period)) == version
                    ),
                )
                scope_sql = " AND ".join(scope_clauses)
                outer_where = "rn = 1" + (f" AND {review_clause}" if review_clause else "")
                order_expr = (
                    "COALESCE(fiscal_year, 0) DESC,"
                    " COALESCE(effective_knowledge_date, '') DESC,"
                    " COALESCE(published_at, '') DESC,"
                    " has_independent_release DESC,"
                    " CASE"
                    "     WHEN review_status IN ('completed', 'completed_with_open_findings') THEN 2"
                    "     WHEN review_status IS NOT NULL THEN 1"
                    "     ELSE 0"
                    " END DESC,"
                    " is_review_recovery DESC,"
                    " is_enrichment ASC,"
                    " filename DESC"
                    if cutoff is not None
                    else
                    "COALESCE(report_period, '') DESC,"
                    " is_effective_report(instrument_id, report_period, document_version) DESC,"
                    " COALESCE(effective_knowledge_date, '') DESC,"
                    " has_independent_release DESC,"
                    " CASE"
                    "     WHEN review_status IN ('completed', 'completed_with_open_findings') THEN 2"
                    "     WHEN review_status IS NOT NULL THEN 1"
                    "     ELSE 0"
                    " END DESC,"
                    " is_review_recovery DESC,"
                    " is_enrichment ASC,"
                    " mtime_ns DESC,"
                    " filename DESC"
                )
                cte = (
                    "WITH ranked AS ("
                    " SELECT filename, instrument_id, report_period, document_type,"
                    f"        work_id, review_status, source_sha256{extra_cols},"
                    "        ROW_NUMBER() OVER ("
                    f"            PARTITION BY instrument_id ORDER BY {order_expr}"
                    "        ) AS rn"
                    " FROM record_files"
                    f" WHERE {scope_sql}"
                    ")"
                )
                params = [*scope_params, *review_params]
                select_sql = (
                    f"{cte} SELECT instrument_id, report_period, document_type,"
                    f" work_id, review_status, source_sha256{extra_cols},"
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
                    f" work_id, review_status, source_sha256{extra_cols}"
                    f" FROM record_files WHERE {where_sql} ORDER BY filename ASC"
                )
                query_params = list(all_params)
                if limit is not None or offset > 0:
                    select_sql += " LIMIT ? OFFSET ?"
                    query_params.append(-1 if limit is None else int(limit))
                    query_params.append(int(offset))
                rows = conn.execute(select_sql, query_params).fetchall()
            items = []
            for row in rows:
                entry = {
                    "instrument_id": row["instrument_id"],
                    "report_period": row["report_period"],
                    "document_type": row["document_type"],
                    "work_id": row["work_id"],
                    "review_status": row["review_status"],
                    "source_sha256": row["source_sha256"],
                }
                if include_extra:
                    entry.update(
                        fiscal_year=row["fiscal_year"],
                        document_version=row["document_version"],
                        published_at=row["published_at"],
                        effective_knowledge_date=row["effective_knowledge_date"],
                        update_mode=row["update_mode"],
                        change_tier=row["change_tier"],
                        regime_id=row["regime_id"],
                        is_transition_year=bool(row["is_transition_year"]),
                        audit_opinion_type=row["audit_opinion_type"],
                    )
                items.append(entry)
            return total, items
        finally:
            conn.close()

    def find_reviewed_document_versions(self) -> dict[str, set[str]]:
        if not self.db_path.exists():
            return {}
        conn = self._connect(self.db_path, wal=False, readonly=True)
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
        conn = self._connect(self.db_path, wal=False, readonly=True)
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
            evo_row = conn.execute(
                "SELECT COUNT(*) AS c FROM evolution_files WHERE parse_status = 'valid_evolution'"
            ).fetchone()
            summary["evolution_files"] = int(evo_row["c"] or 0) if evo_row is not None else 0
            return summary
        finally:
            conn.close()
