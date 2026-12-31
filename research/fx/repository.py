"""SQLite-backed FX market-data repository."""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, Generator, List, Mapping, Optional, Sequence

from research.change_watermarks import (
    append_change_record,
    ensure_change_log_schema,
    ensure_row_version_column,
)
from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time
from utils.sqlite_store_helper import SqliteStoreHelper, apply_sqlite_pragmas

from .models import (
    FxCurrency,
    FxInstrument,
    FxObservation,
    FxSeries,
    _as_date,
    _coerce_bool,
    _hash_payload,
    _json_dumps,
    _json_safe_scalar,
    _normalize_values,
    _observation_semantic_hash,
    _row_to_dict,
)

logger = logging.getLogger(__name__)


class FxStorageManager:
    """SQLite-backed storage for FX-domain research data."""

    def __init__(self, research_config: ResearchConfig, db_path: Optional[str] = None):
        from utils.config_manager import config_manager

        module_cfg = research_config.modules.get("fx_market_data", {})
        storage_cfg = module_cfg.get("storage", {}) if isinstance(module_cfg, dict) else {}
        self.db_path = (
            db_path
            or storage_cfg.get("database")
            or storage_cfg.get("db_path")
            or config_manager.get_database_path("fx")
        )
        self.change_watermark_config = (
            module_cfg.get("change_watermark", {}) if isinstance(module_cfg, dict) else {}
        )

    def initialize(self, *, read_only: bool = False) -> None:
        from research.storage_schema_meta import FX_SCHEMA_VERSION, initialize_managed_store
        def _apply(conn: sqlite3.Connection) -> None:
            self._apply_pragmas(conn); conn.executescript(self._schema_sql()); self._migrate_schema(conn)
        initialize_managed_store(self.db_path, FX_SCHEMA_VERSION, self.get_connection, _apply, read_only=read_only)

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

        CREATE TABLE IF NOT EXISTS fx_currencies (
            currency_code TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            country_or_region TEXT NOT NULL,
            currency_type TEXT NOT NULL,
            central_bank TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS fx_instruments (
            instrument_id TEXT PRIMARY KEY,
            instrument_type TEXT NOT NULL,
            base_currency TEXT NOT NULL,
            quote_currency TEXT NOT NULL,
            quote_multiplier REAL NOT NULL,
            market_scope TEXT NOT NULL,
            category TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_fx_instruments_type_scope
        ON fx_instruments(instrument_type, market_scope, active);

        CREATE TABLE IF NOT EXISTS fx_series (
            series_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            rate_type TEXT NOT NULL,
            frequency TEXT NOT NULL,
            timezone TEXT NOT NULL,
            publication_lag TEXT NOT NULL,
            start_date TEXT NOT NULL DEFAULT '',
            end_date TEXT NOT NULL DEFAULT '',
            quality_policy TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (instrument_id) REFERENCES fx_instruments(instrument_id)
        );

        CREATE INDEX IF NOT EXISTS idx_fx_series_source_rate
        ON fx_series(source_profile, rate_type, frequency, active);

        CREATE INDEX IF NOT EXISTS idx_fx_series_instrument
        ON fx_series(instrument_id, active);

        CREATE TABLE IF NOT EXISTS fx_observations (
            series_id TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            value REAL NOT NULL,
            base_currency TEXT NOT NULL,
            quote_currency TEXT NOT NULL,
            quote_multiplier REAL NOT NULL,
            source_profile TEXT NOT NULL,
            source_url TEXT NOT NULL DEFAULT '',
            publication_time TEXT NOT NULL DEFAULT '',
            quality_flag TEXT NOT NULL,
            revision_id TEXT NOT NULL DEFAULT 'latest',
            raw_payload_hash TEXT NOT NULL DEFAULT '',
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            ingestion_run_id INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, observation_date, source_profile),
            FOREIGN KEY (series_id) REFERENCES fx_series(series_id),
            FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_fx_observations_series_date
        ON fx_observations(series_id, observation_date);

        CREATE INDEX IF NOT EXISTS idx_fx_observations_pair_date
        ON fx_observations(base_currency, quote_currency, observation_date);

        CREATE INDEX IF NOT EXISTS idx_fx_observations_source_date
        ON fx_observations(source_profile, observation_date);

        CREATE TABLE IF NOT EXISTS fx_derivations (
            derived_series_id TEXT PRIMARY KEY,
            source_series_ids_json TEXT NOT NULL,
            formula TEXT NOT NULL,
            date_policy TEXT NOT NULL,
            max_source_lag_days INTEGER NOT NULL,
            quality_policy TEXT NOT NULL,
            enabled INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (derived_series_id) REFERENCES fx_series(series_id)
        );

        CREATE TABLE IF NOT EXISTS fx_derivation_observations (
            derived_series_id TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            source_observations_json TEXT NOT NULL,
            formula TEXT NOT NULL,
            input_hash TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (derived_series_id, observation_date)
        );

        CREATE INDEX IF NOT EXISTS idx_fx_derivation_observations_date
        ON fx_derivation_observations(observation_date);

        CREATE TABLE IF NOT EXISTS fx_calendars (
            calendar_id TEXT PRIMARY KEY,
            source_profile TEXT NOT NULL,
            calendar_date TEXT NOT NULL,
            is_publication_day INTEGER NOT NULL,
            timezone TEXT NOT NULL,
            publication_status TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_fx_calendars_source_date
        ON fx_calendars(source_profile, calendar_date);

        CREATE TABLE IF NOT EXISTS fx_source_manifests (
            source_profile TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            source_type TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            role TEXT NOT NULL,
            priority INTEGER NOT NULL,
            enabled INTEGER NOT NULL,
            quality_flag TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            rate_limit_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_fx_source_manifests_enabled
        ON fx_source_manifests(enabled, source_type);

        CREATE TABLE IF NOT EXISTS fx_quality_issues (
            issue_id TEXT PRIMARY KEY,
            series_id TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            issue_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            status TEXT NOT NULL,
            details_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_fx_quality_issues_scope
        ON fx_quality_issues(series_id, observation_date, status);

        CREATE TABLE IF NOT EXISTS fx_readiness_snapshots (
            snapshot_id TEXT PRIMARY KEY,
            as_of_date TEXT NOT NULL,
            status TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        """

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        ensure_row_version_column(conn, "fx_observations")
        ensure_change_log_schema(conn)
        conn.execute("PRAGMA user_version = 2")

    def start_ingestion_run(
        self,
        *,
        job_name: str,
        source: Optional[str] = None,
        mode: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            cursor = conn.execute(
                """
                INSERT INTO ingestion_runs (
                    domain, job_name, source, mode, status, started_at,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("fx_market_data", job_name, source, mode, "running", now, _json_dumps(metadata or {}), now, now),
            )
            return int(cursor.lastrowid)

    def finish_ingestion_run(self, run_id: int, *, status: str, metadata: Optional[Dict[str, Any]] = None) -> None:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                UPDATE ingestion_runs
                SET status = ?, completed_at = ?, metadata_json = ?, updated_at = ?
                WHERE id = ?
                """,
                (status, now, _json_dumps(metadata or {}), now, run_id),
            )

    def upsert_currency(self, item: FxCurrency) -> None:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_currencies (
                    currency_code, name, country_or_region, currency_type,
                    central_bank, active, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(currency_code) DO UPDATE SET
                    name=excluded.name,
                    country_or_region=excluded.country_or_region,
                    currency_type=excluded.currency_type,
                    central_bank=excluded.central_bank,
                    active=excluded.active,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    item.currency_code,
                    item.name,
                    item.country_or_region,
                    item.currency_type,
                    item.central_bank,
                    int(item.active),
                    _json_dumps(item.metadata),
                    now,
                    now,
                ),
            )

    def upsert_instrument(self, item: FxInstrument) -> None:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_instruments (
                    instrument_id, instrument_type, base_currency, quote_currency,
                    quote_multiplier, market_scope, category, active,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_id) DO UPDATE SET
                    instrument_type=excluded.instrument_type,
                    base_currency=excluded.base_currency,
                    quote_currency=excluded.quote_currency,
                    quote_multiplier=excluded.quote_multiplier,
                    market_scope=excluded.market_scope,
                    category=excluded.category,
                    active=excluded.active,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    item.instrument_id,
                    item.instrument_type,
                    item.base_currency,
                    item.quote_currency,
                    item.quote_multiplier,
                    item.market_scope,
                    item.category,
                    int(item.active),
                    _json_dumps(item.metadata),
                    now,
                    now,
                ),
            )

    def upsert_series(self, item: FxSeries) -> None:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_series (
                    series_id, instrument_id, source_profile, rate_type,
                    frequency, timezone, publication_lag, start_date, end_date,
                    quality_policy, active, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(series_id) DO UPDATE SET
                    instrument_id=excluded.instrument_id,
                    source_profile=excluded.source_profile,
                    rate_type=excluded.rate_type,
                    frequency=excluded.frequency,
                    timezone=excluded.timezone,
                    publication_lag=excluded.publication_lag,
                    start_date=excluded.start_date,
                    end_date=excluded.end_date,
                    quality_policy=excluded.quality_policy,
                    active=excluded.active,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    item.series_id,
                    item.instrument_id,
                    item.source_profile,
                    item.rate_type,
                    item.frequency,
                    item.timezone,
                    item.publication_lag,
                    item.start_date,
                    item.end_date,
                    item.quality_policy,
                    int(item.active),
                    _json_dumps(item.metadata),
                    now,
                    now,
                ),
            )

    def upsert_source_manifest(self, source_profile: str, payload: Mapping[str, Any], *, priority: int = 0) -> None:
        now = get_shanghai_time().isoformat()
        rate_limit = {
            key: payload.get(key)
            for key in ("timeout_seconds", "retry_attempts", "retry_backoff_seconds", "request_interval_seconds")
            if key in payload
        }
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_source_manifests (
                    source_profile, source, source_type, source_mode,
                    source_interface, role, priority, enabled, quality_flag,
                    parser_version, rate_limit_json, metadata_json, notes,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_profile) DO UPDATE SET
                    source=excluded.source,
                    source_type=excluded.source_type,
                    source_mode=excluded.source_mode,
                    source_interface=excluded.source_interface,
                    role=excluded.role,
                    priority=excluded.priority,
                    enabled=excluded.enabled,
                    quality_flag=excluded.quality_flag,
                    parser_version=excluded.parser_version,
                    rate_limit_json=excluded.rate_limit_json,
                    metadata_json=excluded.metadata_json,
                    notes=excluded.notes,
                    updated_at=excluded.updated_at
                """,
                (
                    source_profile,
                    str(payload.get("source") or source_profile),
                    str(payload.get("source_type") or payload.get("source") or ""),
                    str(payload.get("source_mode") or payload.get("mode") or ""),
                    str(payload.get("source_interface") or ""),
                    str(payload.get("role") or ""),
                    int(priority),
                    int(_coerce_bool(payload.get("enabled"), True)),
                    str(payload.get("quality_flag") or ""),
                    str(payload.get("parser_version") or ""),
                    _json_dumps(rate_limit),
                    _json_dumps({k: v for k, v in payload.items() if k not in rate_limit}),
                    str(payload.get("note") or payload.get("disabled_reason") or ""),
                    now,
                    now,
                ),
            )

    def upsert_derivation(self, payload: Mapping[str, Any]) -> None:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_derivations (
                    derived_series_id, source_series_ids_json, formula,
                    date_policy, max_source_lag_days, quality_policy, enabled,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(derived_series_id) DO UPDATE SET
                    source_series_ids_json=excluded.source_series_ids_json,
                    formula=excluded.formula,
                    date_policy=excluded.date_policy,
                    max_source_lag_days=excluded.max_source_lag_days,
                    quality_policy=excluded.quality_policy,
                    enabled=excluded.enabled,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    str(payload.get("derived_series_id") or "").upper(),
                    _json_dumps(_normalize_values(payload.get("source_series_ids"), upper=True)),
                    str(payload.get("formula") or ""),
                    str(payload.get("date_policy") or "same_date"),
                    int(payload.get("max_source_lag_days") or 0),
                    str(payload.get("quality_policy") or "derived"),
                    int(_coerce_bool(payload.get("enabled"), True)),
                    _json_dumps(dict(payload.get("metadata") or {})),
                    now,
                    now,
                ),
            )

    def upsert_observation(
        self,
        item: FxObservation,
        *,
        return_stats: bool = False,
    ) -> str | Dict[str, Any]:
        now = get_shanghai_time().isoformat()
        raw_hash = item.raw_payload_hash or _hash_payload(
            {
                "series_id": item.series_id.upper(),
                "observation_date": item.observation_date,
                "value": float(item.value),
                "base_currency": item.base_currency.upper(),
                "quote_currency": item.quote_currency.upper(),
                "quote_multiplier": float(item.quote_multiplier),
                "source_profile": item.source_profile,
                "publication_time": item.publication_time,
                "quality_flag": item.quality_flag,
                "revision_id": item.revision_id,
                "lineage_hash": item.metadata.get("input_hash"),
            }
        )
        new_semantic_hash = _observation_semantic_hash(
            {**item.as_dict(), "raw_payload_hash": raw_hash}
        )
        with self.get_connection() as conn:
            existing = conn.execute(
                """
                SELECT series_id, observation_date, value, base_currency,
                       quote_currency, quote_multiplier, source_profile,
                       publication_time, quality_flag, revision_id,
                       raw_payload_hash, row_version, metadata_json
                FROM fx_observations
                WHERE series_id = ? AND observation_date = ? AND source_profile = ?
                """,
                (item.series_id, item.observation_date, item.source_profile),
            ).fetchone()
            old_semantic_hash = (
                _observation_semantic_hash(dict(existing)) if existing is not None else None
            )
            if existing is not None and old_semantic_hash == new_semantic_hash:
                result = {"outcome": "unchanged", "changelog_written": 0}
                return result if return_stats else "unchanged"
            row_version = int(existing["row_version"] or 1) + 1 if existing else 1
            conn.execute(
                """
                INSERT INTO fx_observations (
                    series_id, observation_date, value, base_currency,
                    quote_currency, quote_multiplier, source_profile, source_url,
                    publication_time, quality_flag, revision_id, raw_payload_hash,
                    row_version, metadata_json, ingestion_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(series_id, observation_date, source_profile) DO UPDATE SET
                    value=excluded.value,
                    base_currency=excluded.base_currency,
                    quote_currency=excluded.quote_currency,
                    quote_multiplier=excluded.quote_multiplier,
                    source_url=excluded.source_url,
                    publication_time=excluded.publication_time,
                    quality_flag=excluded.quality_flag,
                    revision_id=excluded.revision_id,
                    raw_payload_hash=excluded.raw_payload_hash,
                    row_version=excluded.row_version,
                    metadata_json=excluded.metadata_json,
                    ingestion_run_id=excluded.ingestion_run_id,
                    updated_at=excluded.updated_at
                """,
                (
                    item.series_id.upper(),
                    item.observation_date,
                    float(item.value),
                    item.base_currency.upper(),
                    item.quote_currency.upper(),
                    float(item.quote_multiplier),
                    item.source_profile,
                    item.source_url,
                    item.publication_time,
                    item.quality_flag,
                    item.revision_id,
                    raw_hash,
                    row_version,
                    _json_dumps(item.metadata),
                    item.ingestion_run_id,
                    now,
                    now,
                ),
            )
            changelog_written = append_change_record(
                conn,
                config=self.change_watermark_config,
                domain="fx",
                dataset="fx_observations",
                change_type="update" if existing else "insert",
                business_key={
                    "series_id": item.series_id.upper(),
                    "observation_date": item.observation_date,
                    "source_profile": item.source_profile,
                    "revision_id": item.revision_id,
                },
                series_id=item.series_id.upper(),
                observation_date=item.observation_date,
                old_hash=old_semantic_hash,
                new_hash=new_semantic_hash,
                row_version=row_version,
                source=item.source_profile,
                source_mode="derived" if item.quality_flag == "derived" else "direct",
                source_profile=item.source_profile,
                ingestion_run_id=item.ingestion_run_id,
                changed_at=now,
            )
        outcome = "updated" if existing else "inserted"
        result = {"outcome": outcome, "changelog_written": int(changelog_written)}
        return result if return_stats else outcome

    def upsert_calendar_day(
        self,
        *,
        source_profile: str,
        calendar_date: str,
        is_publication_day: bool,
        timezone: str,
        publication_status: str,
        quality_flag: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        now = get_shanghai_time().isoformat()
        calendar_id = f"{source_profile}:{calendar_date}"
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_calendars (
                    calendar_id, source_profile, calendar_date,
                    is_publication_day, timezone, publication_status,
                    quality_flag, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_profile, calendar_date) DO UPDATE SET
                    is_publication_day=excluded.is_publication_day,
                    timezone=excluded.timezone,
                    publication_status=excluded.publication_status,
                    quality_flag=excluded.quality_flag,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    calendar_id,
                    source_profile,
                    calendar_date,
                    int(is_publication_day),
                    timezone,
                    publication_status,
                    quality_flag,
                    _json_dumps(metadata or {}),
                    now,
                    now,
                ),
            )

    def record_quality_issue(
        self,
        *,
        series_id: str,
        observation_date: str,
        issue_type: str,
        severity: str,
        details: Mapping[str, Any],
        status: str = "open",
    ) -> str:
        now = get_shanghai_time().isoformat()
        issue_id = hashlib.sha256(
            f"{series_id}|{observation_date}|{issue_type}|{_json_dumps(details)}".encode("utf-8")
        ).hexdigest()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_quality_issues (
                    issue_id, series_id, observation_date, issue_type,
                    severity, status, details_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(issue_id) DO UPDATE SET
                    severity=excluded.severity,
                    status=excluded.status,
                    details_json=excluded.details_json,
                    updated_at=excluded.updated_at
                """,
                (issue_id, series_id, observation_date, issue_type, severity, status, _json_dumps(dict(details)), now, now),
            )
        return issue_id

    def save_readiness_snapshot(self, payload: Mapping[str, Any]) -> str:
        now = get_shanghai_time().isoformat()
        as_of_date = str(payload.get("as_of_date") or get_shanghai_time().date().isoformat())
        snapshot_id = hashlib.sha256(f"{as_of_date}|{_hash_payload(payload)}".encode("utf-8")).hexdigest()
        with self.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_readiness_snapshots (
                    snapshot_id, as_of_date, status, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (snapshot_id, as_of_date, str(payload.get("status") or "unknown"), _json_dumps(dict(payload)), now),
            )
        return snapshot_id

    def list_currencies(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM fx_currencies"
        params: List[Any] = []
        if active_only:
            sql += " WHERE active = 1"
        sql += " ORDER BY currency_code"
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql, params).fetchall()]

    def list_instruments(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM fx_instruments"
        if active_only:
            sql += " WHERE active = 1"
        sql += " ORDER BY instrument_id"
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql).fetchall()]

    def list_series(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        sql = """
            SELECT s.*, i.instrument_type, i.base_currency, i.quote_currency,
                   i.quote_multiplier, i.market_scope, i.category
            FROM fx_series s
            LEFT JOIN fx_instruments i ON s.instrument_id = i.instrument_id
        """
        if active_only:
            sql += " WHERE s.active = 1 AND COALESCE(i.active, 1) = 1"
        sql += " ORDER BY s.series_id"
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql).fetchall()]

    def list_source_manifests(self, *, enabled_only: bool = False) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM fx_source_manifests"
        if enabled_only:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY priority, source_profile"
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql).fetchall()]

    def list_derivations(self, *, enabled_only: bool = True) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM fx_derivations"
        if enabled_only:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY derived_series_id"
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql).fetchall()]

    def get_series(self, series_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                """
                SELECT s.*, i.instrument_type, i.base_currency, i.quote_currency,
                       i.quote_multiplier, i.market_scope, i.category
                FROM fx_series s
                LEFT JOIN fx_instruments i ON s.instrument_id = i.instrument_id
                WHERE s.series_id = ?
                """,
                (series_id.upper(),),
            ).fetchone()
            return self._decode_json_fields(_row_to_dict(row)) if row else None

    def get_observations(
        self,
        *,
        series_id: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        source_profile: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if series_id:
            clauses.append("o.series_id = ?")
            params.append(series_id.upper())
        if start_date:
            clauses.append("o.observation_date >= ?")
            params.append(start_date)
        if end_date:
            clauses.append("o.observation_date <= ?")
            params.append(end_date)
        if source_profile:
            clauses.append("o.source_profile = ?")
            params.append(source_profile)
        sql = """
            SELECT o.*, s.instrument_id, s.rate_type, s.frequency, i.instrument_type,
                   i.market_scope, i.category
            FROM fx_observations o
            LEFT JOIN fx_series s ON o.series_id = s.series_id
            LEFT JOIN fx_instruments i ON s.instrument_id = i.instrument_id
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY o.observation_date, o.series_id"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            return [self._decode_json_fields(_row_to_dict(row)) for row in conn.execute(sql, params).fetchall()]

    def get_latest_observation_on_or_before(
        self,
        *,
        series_id: str,
        observation_date: str,
        max_lag_days: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        params: List[Any] = [series_id.upper(), observation_date]
        clauses = ["series_id = ?", "observation_date <= ?"]
        min_date = None
        if max_lag_days is not None:
            min_date = (_as_date(observation_date) - timedelta(days=max_lag_days)).isoformat()
            clauses.append("observation_date >= ?")
            params.append(min_date)
        sql = f"""
            SELECT * FROM fx_observations
            WHERE {' AND '.join(clauses)}
            ORDER BY observation_date DESC
            LIMIT 1
        """
        with self.get_connection() as conn:
            row = conn.execute(sql, params).fetchone()
            return self._decode_json_fields(_row_to_dict(row)) if row else None

    def find_direct_series(self, from_currency: str, to_currency: str) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT s.*, i.base_currency, i.quote_currency, i.quote_multiplier,
                       i.instrument_type, i.market_scope, i.category
                FROM fx_series s
                JOIN fx_instruments i ON s.instrument_id = i.instrument_id
                WHERE s.active = 1
                  AND i.active = 1
                  AND i.instrument_type = 'currency_pair'
                  AND i.base_currency = ?
                  AND i.quote_currency = ?
                ORDER BY
                  CASE s.rate_type
                    WHEN 'mid' THEN 1
                    WHEN 'spot' THEN 2
                    WHEN 'derived_cross' THEN 3
                    ELSE 9
                  END,
                  s.series_id
                """,
                (from_currency.upper(), to_currency.upper()),
            ).fetchall()
            return [self._decode_json_fields(_row_to_dict(row)) for row in rows]

    @staticmethod
    def _decode_json_fields(row: Dict[str, Any]) -> Dict[str, Any]:
        for key in list(row.keys()):
            if key.endswith("_json"):
                target_key = key[:-5]
                try:
                    row[target_key] = json.loads(row.get(key) or "{}")
                except (TypeError, json.JSONDecodeError):
                    row[target_key] = {}
        return row
