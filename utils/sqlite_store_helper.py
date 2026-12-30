"""Narrow shared SQLite connection, pragma, schema_meta, and write-gate helper.

Pure standard library only. This module intentionally avoids importing any
project domain package (``research``, ``scheduler``, ``api``, ``main``, or
``utils.task_manager``) and deliberately does NOT provide a generic CRUD/ORM
layer.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Generator, Optional, Protocol, runtime_checkable

logger = logging.getLogger(__name__)

SCHEMA_META_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    version TEXT PRIMARY KEY,
    migrated_at TEXT NOT NULL
)
"""

_ALLOWED_SYNCHRONOUS_MODES = frozenset({"OFF", "NORMAL", "FULL", "EXTRA"})
_ACTIVE_WRITE_GATES = threading.local()


@runtime_checkable
class WriteGate(Protocol):
    """Protocol for an injectable write-coordination context manager."""

    def __enter__(self) -> Any: ...

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any: ...


@contextmanager
def coordinated_write_scope(
    coordinator: Optional[WriteGate] = None,
) -> Generator[None, None, None]:
    """Acquire ``coordinator`` once per thread unless already held.

    Avoids self-deadlock when nested repository calls participate in the same
    outer write-coordination scope while staying a zero-overhead no-op when no
    coordinator is supplied.
    """
    if coordinator is None:
        yield
        return

    stack: list[WriteGate] = getattr(_ACTIVE_WRITE_GATES, "stack", None)
    if stack is None:
        stack = []
        _ACTIVE_WRITE_GATES.stack = stack

    if any(active is coordinator for active in stack):
        yield
        return

    with coordinator:
        stack.append(coordinator)
        try:
            yield
        finally:
            stack.pop()


def get_active_write_gate() -> Optional[WriteGate]:
    """Return the innermost active thread-local write gate, if any."""
    stack: Optional[list[WriteGate]] = getattr(_ACTIVE_WRITE_GATES, "stack", None)
    if not stack:
        return None
    return stack[-1]


def build_readonly_uri(db_path: str | Path) -> str:
    """Return a strict SQLite read-only URI (``file:...?mode=ro``)."""
    return f"{Path(db_path).resolve().as_uri()}?mode=ro"


def apply_sqlite_pragmas(
    conn: sqlite3.Connection,
    *,
    wal: bool = True,
    synchronous: Optional[str] = "NORMAL",
    foreign_keys: bool = True,
    busy_timeout_ms: int = 30000,
    query_only: bool = False,
) -> None:
    """Apply consistent SQLite PRAGMA settings to an open connection.

    When ``query_only=True``, write-side pragmas (``journal_mode=WAL`` and
    ``synchronous``) are skipped so read-only connections never attempt writes.
    """
    if busy_timeout_ms is not None and int(busy_timeout_ms) >= 0:
        conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")

    if query_only:
        conn.execute("PRAGMA query_only = ON")
    else:
        if wal:
            conn.execute("PRAGMA journal_mode=WAL")
        if synchronous is not None:
            sync_mode = str(synchronous).strip().upper()
            if sync_mode not in _ALLOWED_SYNCHRONOUS_MODES:
                raise ValueError(f"Unsupported SQLite synchronous mode: {synchronous!r}")
            conn.execute(f"PRAGMA synchronous={sync_mode}")

    if foreign_keys:
        conn.execute("PRAGMA foreign_keys=ON")


def open_readonly_connection(
    db_path: str | Path,
    *,
    timeout_seconds: float = 30.0,
    busy_timeout_ms: int = 30000,
    row_factory: Any = sqlite3.Row,
    foreign_keys: bool = False,
) -> sqlite3.Connection:
    """Open a strict read-only SQLite connection (URI ``mode=ro`` + ``query_only=ON``)."""
    conn = sqlite3.connect(
        build_readonly_uri(db_path),
        uri=True,
        timeout=max(0.0, float(timeout_seconds)),
    )
    try:
        if row_factory is not None:
            conn.row_factory = row_factory
        apply_sqlite_pragmas(
            conn,
            wal=False,
            synchronous=None,
            foreign_keys=foreign_keys,
            busy_timeout_ms=busy_timeout_ms,
            query_only=True,
        )
    except Exception:
        conn.close()
        raise
    return conn


def open_sqlite_connection(
    db_path: str | Path,
    *,
    timeout_seconds: float = 30.0,
    busy_timeout_ms: int = 30000,
    row_factory: Any = sqlite3.Row,
    foreign_keys: bool = True,
    wal: bool = True,
    synchronous: Optional[str] = "NORMAL",
    read_only: bool = False,
    query_only: bool = False,
    apply_pragmas: bool = True,
) -> sqlite3.Connection:
    """Open a configured SQLite connection with deterministic pragma setup."""
    if read_only:
        return open_readonly_connection(
            db_path,
            timeout_seconds=timeout_seconds,
            busy_timeout_ms=busy_timeout_ms,
            row_factory=row_factory,
            foreign_keys=foreign_keys,
        )

    conn = sqlite3.connect(
        str(db_path),
        timeout=max(0.0, float(timeout_seconds)),
    )
    try:
        if row_factory is not None:
            conn.row_factory = row_factory
        if apply_pragmas:
            apply_sqlite_pragmas(
                conn,
                wal=wal,
                synchronous=synchronous,
                foreign_keys=foreign_keys,
                busy_timeout_ms=busy_timeout_ms,
                query_only=query_only,
            )
    except Exception:
        conn.close()
        raise
    return conn


def is_schema_version_current(
    conn: sqlite3.Connection,
    target_version: str,
) -> bool:
    """Return True if ``schema_meta`` exists and contains ``target_version``."""
    has_table = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'"
    ).fetchone()
    if has_table is None:
        return False
    row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE version = ?",
        (target_version,),
    ).fetchone()
    return row is not None


def record_schema_version(
    conn: sqlite3.Connection,
    target_version: str,
    migrated_at: Optional[str] = None,
) -> None:
    """Ensure ``schema_meta`` exists and record ``target_version`` with timestamp."""
    stamp = migrated_at or datetime.now(timezone.utc).isoformat()
    conn.execute(SCHEMA_META_TABLE_SQL)
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta (version, migrated_at) VALUES (?, ?)",
        (target_version, stamp),
    )


def verify_readonly_schema_version(
    db_path: str | Path,
    target_version: Optional[str] = None,
    *,
    timeout_seconds: float = 30.0,
    busy_timeout_ms: int = 30000,
) -> bool:
    """Check an existing SQLite file in strict read-only mode without creating or writing."""
    path = Path(db_path)
    if not path.exists():
        logger.info("[schema_meta] Read-only check skipped: database missing at %s", path)
        return False
    try:
        with closing(
            open_readonly_connection(
                path,
                timeout_seconds=timeout_seconds,
                busy_timeout_ms=busy_timeout_ms,
                row_factory=None,
            )
        ) as conn:
            has_meta = (
                conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'"
                ).fetchone()
                is not None
            )
            if not has_meta:
                logger.info(
                    "[schema_meta] Read-only open without schema_meta at %s (no writes performed)",
                    path,
                )
                return False
            if target_version is not None and not is_schema_version_current(
                conn, target_version
            ):
                logger.info(
                    "[schema_meta] Read-only open version mismatch at %s: expected=%s (no writes performed)",
                    path,
                    target_version,
                )
                return False
            return True
    except sqlite3.Error as exc:
        logger.warning(
            "[schema_meta] Read-only check failed at %s: %s",
            path,
            exc,
        )
        return False


@dataclass
class SqliteStoreHelper:
    """Deterministic SQLite connection lifecycle, pragma, schema_meta, and write-gate helper."""

    db_path: str | Path
    timeout_seconds: float = 30.0
    busy_timeout_ms: int = 30000
    auto_commit: bool = False
    foreign_keys: bool = True
    wal: bool = True
    synchronous: Optional[str] = "NORMAL"
    read_only: bool = False
    row_factory: Any = sqlite3.Row
    apply_pragmas_on_open: bool = True
    write_gate: Optional[WriteGate] = None

    def apply_pragmas(self, conn: sqlite3.Connection) -> None:
        """Apply this helper's PRAGMA policy to an already-open connection."""
        apply_sqlite_pragmas(
            conn,
            wal=self.wal,
            synchronous=self.synchronous,
            foreign_keys=self.foreign_keys,
            busy_timeout_ms=self.busy_timeout_ms,
            query_only=self.read_only,
        )

    def open(self) -> sqlite3.Connection:
        """Open a raw connection using this helper's configuration."""
        return open_sqlite_connection(
            self.db_path,
            timeout_seconds=self.timeout_seconds,
            busy_timeout_ms=self.busy_timeout_ms,
            row_factory=self.row_factory,
            foreign_keys=self.foreign_keys,
            wal=self.wal,
            synchronous=self.synchronous,
            read_only=self.read_only,
            apply_pragmas=self.apply_pragmas_on_open,
        )

    @contextmanager
    def connection(
        self,
        *,
        read_only: Optional[bool] = None,
        auto_commit: Optional[bool] = None,
    ) -> Generator[sqlite3.Connection, None, None]:
        """Yield a SQLite connection and guarantee deterministic close in ``finally``.

        When ``auto_commit`` is enabled on a writable connection, commits on
        normal exit and rolls back on exception before closing.
        """
        effective_read_only = self.read_only if read_only is None else bool(read_only)
        effective_auto_commit = (
            False
            if effective_read_only
            else (self.auto_commit if auto_commit is None else bool(auto_commit))
        )
        conn = open_sqlite_connection(
            self.db_path,
            timeout_seconds=self.timeout_seconds,
            busy_timeout_ms=self.busy_timeout_ms,
            row_factory=self.row_factory,
            foreign_keys=self.foreign_keys,
            wal=self.wal,
            synchronous=self.synchronous,
            read_only=effective_read_only,
            apply_pragmas=self.apply_pragmas_on_open,
        )
        try:
            yield conn
            if effective_auto_commit:
                conn.commit()
        except Exception:
            if effective_auto_commit:
                conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def write_scope(
        self,
        coordinator: Optional[WriteGate] = None,
    ) -> Generator[None, None, None]:
        """Enter the configured (or overridden) thread-reentrant write gate."""
        gate = self.write_gate if coordinator is None else coordinator
        with coordinated_write_scope(gate):
            yield

    @contextmanager
    def write_connection(
        self,
        *,
        coordinator: Optional[WriteGate] = None,
        auto_commit: bool = True,
    ) -> Generator[sqlite3.Connection, None, None]:
        """Open a writable connection inside the configured write gate."""
        with self.write_scope(coordinator):
            with self.connection(read_only=False, auto_commit=auto_commit) as conn:
                yield conn

    def is_schema_current(self, target_version: str) -> bool:
        """Return True if the store matches ``target_version`` (strict read-only)."""
        path = Path(self.db_path)
        if not path.exists():
            return False
        try:
            with self.connection(read_only=True, auto_commit=False) as conn:
                return is_schema_version_current(conn, target_version)
        except sqlite3.Error:
            return False

    def record_schema_version(
        self,
        target_version: str,
        migrated_at: Optional[str] = None,
    ) -> None:
        """Record ``target_version`` in ``schema_meta`` inside a write scope."""
        with self.write_connection(auto_commit=True) as conn:
            record_schema_version(conn, target_version, migrated_at=migrated_at)


__all__ = [
    "SCHEMA_META_TABLE_SQL",
    "SqliteStoreHelper",
    "WriteGate",
    "apply_sqlite_pragmas",
    "build_readonly_uri",
    "coordinated_write_scope",
    "get_active_write_gate",
    "is_schema_version_current",
    "open_readonly_connection",
    "open_sqlite_connection",
    "record_schema_version",
    "verify_readonly_schema_version",
]
