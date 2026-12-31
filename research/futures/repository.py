"""Futures SQLite storage manager composing cohesive domain mixins."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Generator, Optional

from research.futures.repository_calendar import FuturesStorageCalendarMixin
from research.futures.repository_master import FuturesStorageMasterMixin
from research.futures.repository_prices import FuturesStoragePricesMixin
from research.futures.repository_schema import FuturesStorageSchemaMixin
from utils.config_manager import ResearchConfig
from utils.sqlite_store_helper import SqliteStoreHelper


class FuturesStorageManager(
    FuturesStorageSchemaMixin,
    FuturesStorageMasterMixin,
    FuturesStorageCalendarMixin,
    FuturesStoragePricesMixin,
):
    """SQLite-backed storage for futures-domain research data."""

    def __init__(self, research_config: ResearchConfig, db_path: Optional[str] = None):
        from utils.config_manager import config_manager

        module_cfg = research_config.modules.get("commodity_market_data", {})
        storage_cfg = module_cfg.get("storage", {}) if isinstance(module_cfg, dict) else {}
        self.db_path = (
            db_path
            or storage_cfg.get("database")
            or storage_cfg.get("db_path")
            or config_manager.get_database_path("futures")
        )
        self.change_watermark_config = (
            module_cfg.get("change_watermark", {}) if isinstance(module_cfg, dict) else {}
        )

    def initialize(self, *, read_only: bool = False) -> None:
        from research.storage_schema_meta import FUTURES_SCHEMA_VERSION, initialize_managed_store
        def _apply(conn: sqlite3.Connection) -> None:
            self._apply_pragmas(conn); conn.executescript(self._schema_sql()); self._migrate_schema(conn)
        initialize_managed_store(self.db_path, FUTURES_SCHEMA_VERSION, self.get_connection, _apply, read_only=read_only)

    @contextmanager
    def get_connection(self) -> Generator[sqlite3.Connection, None, None]:
        with SqliteStoreHelper(self.db_path, auto_commit=True, wal=False, synchronous=None).connection() as conn:
            yield conn
