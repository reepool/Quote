"""SQLite schema, connection management, and ingestion run tracking mixin."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Generator, Optional

from research.change_watermarks import ensure_change_log_schema, ensure_row_version_column
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time
from utils.sqlite_store_helper import SqliteStoreHelper, apply_sqlite_pragmas

from .common import _json_dumps, resolve_facade_override


class SpecialCommoditySchemaMixin:
    """Schema lifecycle and WAL-safe connection helpers for special commodity storage."""

    def __init__(self, research_config: ResearchConfig, db_path: Optional[str] = None):
        from utils.config_manager import config_manager

        module_cfg = research_config.modules.get("commodity_market_data", {})
        special_cfg = module_cfg.get("special_commodity_market_data", {}) if isinstance(module_cfg, dict) else {}
        storage_cfg = special_cfg.get("storage", {}) if isinstance(special_cfg, dict) else {}
        self.db_path = (
            db_path
            or storage_cfg.get("database")
            or config_manager.get_database_path("futures")
        )
        self.change_watermark_config = (
            special_cfg.get("change_watermark", {}) if isinstance(special_cfg, dict) else {}
        )

    def initialize(self, *, read_only: bool = False) -> None:
        from research.storage_schema_meta import SPECIAL_COMMODITY_SCHEMA_VERSION, initialize_managed_store
        def _apply(conn: sqlite3.Connection) -> None:
            self._apply_pragmas(conn); conn.executescript(self._schema_sql())
            for t in ("commodity_price_observations", "commodity_policy_events", "commodity_source_documents", "commodity_policy_candidates"):
                ensure_row_version_column(conn, t)
            self._ensure_publication_calendar_columns(conn); ensure_change_log_schema(conn)
        initialize_managed_store(self.db_path, SPECIAL_COMMODITY_SCHEMA_VERSION, self.get_connection, _apply, read_only=read_only)

    @staticmethod
    def _ensure_publication_calendar_columns(conn: sqlite3.Connection) -> None:
        existing = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(commodity_publication_calendar)"
            ).fetchall()
        }
        definitions = {
            "observation_period_start": "TEXT",
            "observation_period_end": "TEXT",
            "expected_release_at": "TEXT",
            "grace_deadline_at": "TEXT",
            "actual_published_at": "TEXT",
            "first_seen_at": "TEXT",
            "available_at": "TEXT",
            "availability_quality": "TEXT",
            "release_status": "TEXT",
            "evidence_url": "TEXT",
        }
        for column, definition in definitions.items():
            if column not in existing:
                conn.execute(
                    f"ALTER TABLE commodity_publication_calendar "
                    f"ADD COLUMN {column} {definition}"
                )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_commodity_publication_available
            ON commodity_publication_calendar(series_id, available_at)
            """
        )

    @contextmanager
    def get_connection(self) -> Generator[sqlite3.Connection, None, None]:
        with SqliteStoreHelper(self.db_path, auto_commit=True, wal=False, synchronous=None).connection() as conn:
            yield conn

    @staticmethod
    def _apply_pragmas(conn: sqlite3.Connection) -> None:
        apply_sqlite_pragmas(conn, wal=True, synchronous="NORMAL", foreign_keys=True, busy_timeout_ms=30000)

    @staticmethod
    def _schema_sql() -> str:
        return """
        CREATE TABLE IF NOT EXISTS ingestion_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            domain TEXT NOT NULL,
            job_name TEXT NOT NULL,
            source TEXT,
            mode TEXT,
            status TEXT NOT NULL,
            started_at TEXT NOT NULL,
            completed_at TEXT,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS commodity_price_instruments (
            commodity_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            commodity_type TEXT NOT NULL,
            default_currency TEXT NOT NULL,
            default_unit TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS commodity_price_series (
            series_id TEXT PRIMARY KEY,
            commodity_id TEXT NOT NULL,
            venue TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source_symbol TEXT NOT NULL,
            frequency TEXT NOT NULL,
            quote_type TEXT NOT NULL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (commodity_id) REFERENCES commodity_price_instruments(commodity_id)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_price_series_scope
        ON commodity_price_series(venue, frequency, active);

        CREATE TABLE IF NOT EXISTS commodity_price_observations (
            series_id TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            value REAL NOT NULL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            raw_value REAL,
            raw_currency TEXT NOT NULL,
            raw_unit TEXT NOT NULL,
            source_url TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            source_symbol TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            raw_payload_hash TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            ingestion_run_id INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, observation_date, source_profile),
            FOREIGN KEY (series_id) REFERENCES commodity_price_series(series_id),
            FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_price_obs_series_date
        ON commodity_price_observations(series_id, observation_date);

        CREATE TABLE IF NOT EXISTS commodity_policy_events (
            event_id TEXT PRIMARY KEY,
            commodity_id TEXT NOT NULL,
            policy_type TEXT NOT NULL,
            effective_start TEXT NOT NULL,
            effective_end TEXT,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            value_low REAL,
            value_high REAL,
            value_mid REAL,
            source_profile TEXT NOT NULL,
            source_url TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (commodity_id) REFERENCES commodity_price_instruments(commodity_id)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_commodity_policy_event_unique
        ON commodity_policy_events(commodity_id, policy_type, effective_start, source_profile);

        CREATE TABLE IF NOT EXISTS commodity_source_manifests (
            manifest_id TEXT PRIMARY KEY,
            venue TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            role TEXT NOT NULL,
            enabled INTEGER NOT NULL,
            api_key_env TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS commodity_master_governance (
            series_id TEXT PRIMARY KEY,
            commodity_id TEXT NOT NULL,
            venue TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            governance_status TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            source_name TEXT NOT NULL,
            source_frequency TEXT NOT NULL,
            source_currency TEXT NOT NULL,
            source_unit TEXT NOT NULL,
            lifecycle_start TEXT,
            lifecycle_end TEXT,
            evidence_url TEXT NOT NULL,
            evidence_hash TEXT NOT NULL,
            governed_at TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (series_id) REFERENCES commodity_price_series(series_id)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_master_governance_scope
        ON commodity_master_governance(venue, governance_status, quality_flag);

        CREATE TABLE IF NOT EXISTS commodity_publication_calendar (
            series_id TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            frequency TEXT NOT NULL,
            expected_observation INTEGER NOT NULL,
            observed INTEGER NOT NULL,
            status TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            observation_period_start TEXT,
            observation_period_end TEXT,
            expected_release_at TEXT,
            grace_deadline_at TEXT,
            actual_published_at TEXT,
            first_seen_at TEXT,
            available_at TEXT,
            availability_quality TEXT,
            release_status TEXT,
            evidence_url TEXT,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, observation_date, source_profile),
            FOREIGN KEY (series_id) REFERENCES commodity_price_series(series_id)
        );

        CREATE TABLE IF NOT EXISTS commodity_source_documents (
            document_id TEXT PRIMARY KEY,
            source_profile TEXT NOT NULL,
            source_url TEXT NOT NULL,
            document_number TEXT NOT NULL DEFAULT '',
            title TEXT NOT NULL,
            published_date TEXT,
            retrieved_at TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            content_type TEXT NOT NULL DEFAULT 'text/html',
            content_text TEXT NOT NULL DEFAULT '',
            parser_version TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(source_profile, source_url, content_hash)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_source_documents_lookup
        ON commodity_source_documents(source_profile, published_date, document_number);

        CREATE TABLE IF NOT EXISTS commodity_policy_candidates (
            candidate_id TEXT PRIMARY KEY,
            document_id TEXT NOT NULL,
            commodity_id TEXT,
            policy_type TEXT NOT NULL,
            review_status TEXT NOT NULL,
            confidence REAL NOT NULL,
            effective_start TEXT,
            effective_end TEXT,
            currency TEXT NOT NULL DEFAULT '',
            unit TEXT NOT NULL DEFAULT '',
            value_low REAL,
            value_high REAL,
            value_mid REAL,
            field_lineage_json TEXT NOT NULL DEFAULT '{}',
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (document_id) REFERENCES commodity_source_documents(document_id)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_policy_candidates_review
        ON commodity_policy_candidates(review_status, policy_type, commodity_id);

        CREATE TABLE IF NOT EXISTS commodity_series_candidates (
            candidate_id TEXT PRIMARY KEY,
            provider_id TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source_symbol TEXT NOT NULL,
            proposed_commodity_id TEXT NOT NULL,
            proposed_series_id TEXT NOT NULL,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            specification TEXT NOT NULL DEFAULT '',
            region TEXT NOT NULL DEFAULT '',
            frequency TEXT NOT NULL,
            currency TEXT NOT NULL DEFAULT '',
            unit TEXT NOT NULL DEFAULT '',
            history_start TEXT,
            rollout_state TEXT NOT NULL,
            scheduler_eligible INTEGER NOT NULL DEFAULT 0,
            evidence_json TEXT NOT NULL DEFAULT '{}',
            diagnostics_json TEXT NOT NULL DEFAULT '{}',
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(provider_id, source_profile, source_symbol)
        );

        CREATE INDEX IF NOT EXISTS idx_commodity_series_candidates_rollout
        ON commodity_series_candidates(rollout_state, scheduler_eligible, category);
        """

    def start_ingestion_run(self, *, job_name: str, source: str, mode: str, metadata: Dict[str, Any]) -> int:
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            cursor = conn.execute(
                """
                INSERT INTO ingestion_runs (
                    domain, job_name, source, mode, status, started_at,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "special_commodity_market_data",
                    job_name,
                    source,
                    mode,
                    "running",
                    now,
                    _json_dumps(metadata),
                    now,
                    now,
                ),
            )
            return int(cursor.lastrowid)

    def finish_ingestion_run(self, run_id: int, *, status: str, metadata: Dict[str, Any]) -> None:
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                UPDATE ingestion_runs
                SET status = ?, completed_at = ?, metadata_json = ?, updated_at = ?
                WHERE id = ?
                """,
                (status, now, _json_dumps(metadata), now, run_id),
            )
