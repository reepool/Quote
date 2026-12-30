"""Unit and integration tests for utils.sqlite_store_helper (Stage 1A / ARCH-09)."""

from __future__ import annotations

import ast
import sqlite3
import threading
from pathlib import Path

import pytest

from research.announcement_assets.repository import AnnouncementAssetRepository
from research.futures_market_data import FuturesStorageManager
from research.fx_market_data import FxStorageManager
from research.special_commodity_market_data import SpecialCommodityStorageManager
from research.storage_schema_meta import (
    is_database_schema_current_readonly,
    verify_readonly_database,
)
from utils.config_manager import ResearchConfig
from utils.sqlite_store_helper import (
    SqliteStoreHelper,
    apply_sqlite_pragmas,
    build_readonly_uri,
    coordinated_write_scope,
    get_active_write_gate,
    is_schema_version_current,
    open_readonly_connection,
    record_schema_version,
    verify_readonly_schema_version,
)


def test_sqlite_store_helper_uses_stdlib_only_no_domain_imports() -> None:
    helper_path = Path(__file__).resolve().parents[3] / "utils" / "sqlite_store_helper.py"
    tree = ast.parse(helper_path.read_text(encoding="utf-8"))
    forbidden_prefixes = ("research", "scheduler", "api", "main", "utils.task_manager")
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
    for name in imported:
        assert not any(
            name == prefix or name.startswith(prefix + ".")
            for prefix in forbidden_prefixes
        ), f"forbidden import in sqlite_store_helper.py: {name}"


def test_wal_busy_timeout_and_deterministic_close_on_exit_and_error(tmp_path: Path) -> None:
    db_path = tmp_path / "helper_rw.db"
    helper = SqliteStoreHelper(
        db_path,
        busy_timeout_ms=12345,
        auto_commit=True,
        wal=True,
        synchronous="NORMAL",
        foreign_keys=True,
    )

    with helper.connection() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 12345
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
        conn.execute("INSERT INTO items (id, val) VALUES (1, 'committed')")
        captured_conn = conn

    with pytest.raises(sqlite3.ProgrammingError):
        captured_conn.execute("SELECT 1")

    # Exception rolls back and still closes deterministically.
    with pytest.raises(RuntimeError, match="boom"):
        with helper.connection() as conn:
            conn.execute("INSERT INTO items (id, val) VALUES (2, 'rolled_back')")
            captured_err_conn = conn
            raise RuntimeError("boom")

    with pytest.raises(sqlite3.ProgrammingError):
        captured_err_conn.execute("SELECT 1")

    with helper.connection(read_only=True) as ro_conn:
        rows = ro_conn.execute("SELECT id, val FROM items").fetchall()
        assert [(r["id"], r["val"]) for r in rows] == [(1, "committed")]


def test_readonly_uri_blocks_writes_and_validates_schema_meta(tmp_path: Path) -> None:
    db_path = tmp_path / "helper_ro.db"
    assert verify_readonly_schema_version(db_path, "v1") is False

    helper = SqliteStoreHelper(db_path, auto_commit=True)
    with helper.connection() as conn:
        assert is_schema_version_current(conn, "v1") is False
        record_schema_version(conn, "v1")
        assert is_schema_version_current(conn, "v1") is True
        conn.execute("CREATE TABLE sample (x INTEGER)")

    uri = build_readonly_uri(db_path)
    assert uri.startswith("file:") and uri.endswith("?mode=ro")

    ro_conn = open_readonly_connection(db_path, busy_timeout_ms=5000)
    try:
        assert ro_conn.execute("PRAGMA query_only").fetchone()[0] == 1
        assert ro_conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        with pytest.raises(sqlite3.OperationalError):
            ro_conn.execute("INSERT INTO sample (x) VALUES (1)")
    finally:
        ro_conn.close()

    assert verify_readonly_schema_version(db_path, "v1") is True
    assert verify_readonly_schema_version(db_path, "v2") is False
    assert is_database_schema_current_readonly(db_path, "v1") is True
    assert verify_readonly_database(db_path, "v1") is True
    assert verify_readonly_database(db_path, "v2") is False


def test_apply_sqlite_pragmas_rejects_invalid_synchronous() -> None:
    conn = sqlite3.connect(":memory:")
    try:
        with pytest.raises(ValueError, match="Unsupported SQLite synchronous mode"):
            apply_sqlite_pragmas(conn, synchronous="INVALID")
    finally:
        conn.close()


def test_coordinated_write_scope_is_reentrant_on_same_thread(tmp_path: Path) -> None:
    lock = threading.RLock()
    assert get_active_write_gate() is None
    with coordinated_write_scope(lock):
        assert get_active_write_gate() is lock
        with coordinated_write_scope(lock):
            assert get_active_write_gate() is lock
    assert get_active_write_gate() is None

    db_path = tmp_path / "gated.db"
    helper = SqliteStoreHelper(db_path, write_gate=lock)
    helper.record_schema_version("gated.v1")
    assert helper.is_schema_current("gated.v1") is True


def test_storage_managers_end_to_end_via_sqlite_store_helper(tmp_path: Path) -> None:
    cfg = ResearchConfig()

    fx = FxStorageManager(cfg, db_path=str(tmp_path / "fx.db"))
    fx.initialize()
    with fx.get_connection() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 30000

    futures = FuturesStorageManager(cfg, db_path=str(tmp_path / "futures.db"))
    futures.initialize()
    with futures.get_connection() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    special = SpecialCommodityStorageManager(cfg, db_path=str(tmp_path / "special.db"))
    special.initialize()
    with special.get_connection() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    repo = AnnouncementAssetRepository(tmp_path / "assets.db", timeout_seconds=12.0)
    repo.initialize_schema()
    with repo.read_connection_scope():
        with repo.connection() as conn_a:
            with repo.connection() as conn_b:
                assert conn_a is conn_b
                assert conn_a.execute("PRAGMA query_only").fetchone()[0] == 1
                assert conn_a.execute("PRAGMA busy_timeout").fetchone()[0] == 30000
                assert conn_a.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    with repo.transaction() as tx_conn:
        assert tx_conn.execute("SELECT 1").fetchone()[0] == 1
