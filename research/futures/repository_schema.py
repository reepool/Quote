"""Futures SQLite schema, migrations, and ingestion-run tracking mixin."""

from __future__ import annotations

import json
import sqlite3

from typing import (
    Any,
    Dict,
    Optional,
)

from research.change_watermarks import (
    ensure_change_log_schema,
    ensure_row_version_column,
)
from research.futures.policies import _json_dumps
from utils.date_utils import get_shanghai_time
from utils.sqlite_store_helper import apply_sqlite_pragmas


class FuturesStorageSchemaMixin:
    """Schema DDL, migrations, PRAGMA application, and ingestion-run lifecycle."""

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

        CREATE TABLE IF NOT EXISTS futures_instruments (
            instrument_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            name TEXT NOT NULL,
            exchange TEXT NOT NULL,
            category TEXT NOT NULL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            priority TEXT NOT NULL,
            active INTEGER NOT NULL,
            source_profiles_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS futures_instrument_categories (
            category TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            parent_category TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS futures_contracts (
            contract_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            exchange TEXT NOT NULL,
            exchange_contract_code TEXT NOT NULL,
            contract_month TEXT NOT NULL,
            listed_date TEXT,
            last_trade_date TEXT,
            delivery_month TEXT NOT NULL,
            contract_multiplier REAL,
            tick_size REAL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            active INTEGER NOT NULL,
            source TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_futures_contracts_exchange_code
        ON futures_contracts(exchange, exchange_contract_code);

        CREATE TABLE IF NOT EXISTS futures_trading_calendar (
            exchange TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            is_trading_day INTEGER NOT NULL,
            timezone TEXT NOT NULL,
            session_type TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            parser_version TEXT NOT NULL DEFAULT 'futures_trading_day_governance.v1',
            evidence_url TEXT NOT NULL DEFAULT '',
            notice_id TEXT NOT NULL DEFAULT '',
            manual_override_id TEXT NOT NULL DEFAULT '',
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (exchange, trade_date)
        );

        CREATE TABLE IF NOT EXISTS futures_instrument_sessions (
            instrument_id TEXT PRIMARY KEY,
            exchange TEXT NOT NULL,
            timezone TEXT NOT NULL,
            has_night_session INTEGER NOT NULL,
            session_rules_json TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id)
        );

        CREATE TABLE IF NOT EXISTS futures_calendar_notices (
            notice_id TEXT PRIMARY KEY,
            exchange TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            notice_type TEXT NOT NULL,
            title TEXT NOT NULL,
            url TEXT NOT NULL,
            published_at TEXT,
            fetched_at TEXT,
            raw_content_hash TEXT NOT NULL,
            raw_payload_json TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            parse_status TEXT NOT NULL,
            confidence REAL NOT NULL,
            derived_changes_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_futures_calendar_notices_exchange
        ON futures_calendar_notices(exchange, published_at, parse_status);

        CREATE TABLE IF NOT EXISTS futures_calendar_manual_reviews (
            review_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            decision TEXT NOT NULL,
            reviewer TEXT NOT NULL,
            reason TEXT NOT NULL,
            evidence_ref TEXT NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id TEXT NOT NULL,
            exchange TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            start_date TEXT,
            end_date TEXT,
            trade_dates_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_futures_calendar_reviews_status
        ON futures_calendar_manual_reviews(status, exchange, start_date, end_date);

        CREATE TABLE IF NOT EXISTS futures_instrument_calendar_overrides (
            override_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            exchange TEXT NOT NULL,
            start_date TEXT NOT NULL,
            end_date TEXT NOT NULL,
            is_trading_day INTEGER,
            session_type TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            evidence_ref TEXT NOT NULL,
            manual_review_id TEXT NOT NULL,
            reason TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id)
        );

        CREATE INDEX IF NOT EXISTS idx_futures_calendar_overrides_scope
        ON futures_instrument_calendar_overrides(instrument_id, start_date, end_date, active);

        CREATE TABLE IF NOT EXISTS futures_target_date_expansions (
            expansion_id TEXT PRIMARY KEY,
            purpose TEXT NOT NULL,
            exchange TEXT NOT NULL,
            start_date TEXT NOT NULL,
            end_date TEXT NOT NULL,
            target_dates_json TEXT NOT NULL,
            skipped_dates_json TEXT NOT NULL,
            quality_summary_json TEXT NOT NULL,
            blockers_json TEXT NOT NULL,
            warnings_json TEXT NOT NULL,
            manual_override_refs_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_futures_target_expansions_scope
        ON futures_target_date_expansions(purpose, exchange, start_date, end_date);

        CREATE TABLE IF NOT EXISTS futures_series (
            series_id TEXT PRIMARY KEY,
            instrument_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            series_type TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            construction_method TEXT NOT NULL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            priority TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id)
        );

        CREATE TABLE IF NOT EXISTS futures_source_manifests (
            manifest_id TEXT PRIMARY KEY,
            source_profile TEXT NOT NULL,
            source TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            role TEXT NOT NULL,
            priority INTEGER NOT NULL,
            enabled INTEGER NOT NULL,
            coverage_target_years INTEGER NOT NULL,
            history_policy TEXT NOT NULL,
            rate_limit_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_futures_source_profile
        ON futures_source_manifests(source_profile, enabled);

        CREATE TABLE IF NOT EXISTS futures_master_discoveries (
            discovery_id TEXT PRIMARY KEY,
            exchange TEXT NOT NULL,
            variety_symbol TEXT NOT NULL,
            candidate_instrument_id TEXT NOT NULL,
            candidate_series_id TEXT NOT NULL,
            candidate_name TEXT NOT NULL,
            candidate_category TEXT NOT NULL,
            candidate_currency TEXT NOT NULL,
            candidate_unit TEXT NOT NULL,
            contract_multiplier REAL,
            tick_size REAL,
            first_seen_trade_date TEXT,
            last_seen_trade_date TEXT,
            observed_contracts_json TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            confidence_score REAL NOT NULL,
            quality_flag TEXT NOT NULL,
            review_status TEXT NOT NULL,
            reviewer TEXT NOT NULL,
            review_notes TEXT NOT NULL,
            active INTEGER NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_futures_master_discoveries_exchange_symbol
        ON futures_master_discoveries(exchange, variety_symbol);

        CREATE INDEX IF NOT EXISTS idx_futures_master_discoveries_review
        ON futures_master_discoveries(review_status, quality_flag, exchange);

        CREATE TABLE IF NOT EXISTS futures_contract_price_bars (
            contract_id TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            source TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            settlement REAL,
            volume REAL,
            open_interest REAL,
            amount REAL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            raw_payload_hash TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            ingestion_run_id INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (contract_id, trade_date, source, source_mode),
            FOREIGN KEY (contract_id) REFERENCES futures_contracts(contract_id),
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id),
            FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_futures_contract_bars_instrument_date
        ON futures_contract_price_bars(instrument_id, trade_date);

        CREATE TABLE IF NOT EXISTS futures_price_bars (
            series_id TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            source TEXT NOT NULL,
            source_mode TEXT NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            settlement REAL,
            volume REAL,
            open_interest REAL,
            amount REAL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            source_profile TEXT NOT NULL,
            source_interface TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            raw_payload_hash TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            ingestion_run_id INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, trade_date, source, source_mode),
            FOREIGN KEY (series_id) REFERENCES futures_series(series_id),
            FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_futures_price_bars_series_date
        ON futures_price_bars(series_id, trade_date);

        CREATE TABLE IF NOT EXISTS futures_continuous_mapping (
            series_id TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            contract_id TEXT NOT NULL,
            exchange_contract_code TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            construction_method TEXT NOT NULL,
            construction_version TEXT NOT NULL,
            selection_open_interest REAL,
            selection_volume REAL,
            source_profile TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, trade_date, construction_version),
            FOREIGN KEY (series_id) REFERENCES futures_series(series_id),
            FOREIGN KEY (contract_id) REFERENCES futures_contracts(contract_id),
            FOREIGN KEY (instrument_id) REFERENCES futures_instruments(instrument_id)
        );

        CREATE INDEX IF NOT EXISTS idx_futures_continuous_mapping_contract
        ON futures_continuous_mapping(contract_id, trade_date);

        CREATE TABLE IF NOT EXISTS futures_cycle_diagnostics (
            series_id TEXT NOT NULL,
            as_of_date TEXT NOT NULL,
            lookback_years INTEGER NOT NULL,
            latest_price REAL,
            mean_price REAL,
            median_price REAL,
            percentile REAL,
            mean_deviation_pct REAL,
            rolling_volatility REAL,
            window_high REAL,
            window_low REAL,
            drawdown_from_high REAL,
            distance_from_low REAL,
            cycle_state TEXT NOT NULL,
            history_coverage_ratio REAL NOT NULL,
            observation_count INTEGER NOT NULL,
            min_required_observations INTEGER NOT NULL,
            calc_method TEXT NOT NULL,
            calc_version TEXT NOT NULL,
            input_hash TEXT NOT NULL,
            warnings_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (series_id, as_of_date, lookback_years)
        );

        CREATE TABLE IF NOT EXISTS futures_spread_definitions (
            spread_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            formula_version TEXT NOT NULL,
            legs_json TEXT NOT NULL,
            unit TEXT NOT NULL,
            currency TEXT NOT NULL,
            valid_from TEXT,
            valid_to TEXT,
            active INTEGER NOT NULL,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS futures_spread_values (
            spread_id TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            value REAL,
            currency TEXT NOT NULL,
            unit TEXT NOT NULL,
            calc_version TEXT NOT NULL,
            input_hash TEXT NOT NULL,
            quality_flag TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (spread_id, trade_date, calc_version)
        );

        CREATE TABLE IF NOT EXISTS futures_exposure_mappings (
            mapping_id TEXT PRIMARY KEY,
            scope_type TEXT NOT NULL,
            scope_id TEXT NOT NULL,
            product_name TEXT NOT NULL,
            revenue_series_id TEXT,
            cost_series_ids_json TEXT NOT NULL,
            spread_ids_json TEXT NOT NULL,
            direction TEXT NOT NULL,
            transmission_strength TEXT NOT NULL,
            lag_days INTEGER NOT NULL,
            confidence TEXT NOT NULL,
            source TEXT NOT NULL,
            valid_from TEXT,
            valid_to TEXT,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_futures_exposure_scope
        ON futures_exposure_mappings(scope_type, scope_id);

        CREATE TABLE IF NOT EXISTS futures_readiness_snapshots (
            snapshot_id TEXT PRIMARY KEY,
            as_of_date TEXT NOT NULL,
            status TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        """

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        """Apply additive migrations for older local futures.db files."""
        existing = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(futures_trading_calendar)").fetchall()
        }
        calendar_columns = {
            "parser_version": "TEXT NOT NULL DEFAULT 'futures_trading_day_governance.v1'",
            "evidence_url": "TEXT NOT NULL DEFAULT ''",
            "notice_id": "TEXT NOT NULL DEFAULT ''",
            "manual_override_id": "TEXT NOT NULL DEFAULT ''",
        }
        for column, definition in calendar_columns.items():
            if column not in existing:
                conn.execute(f"ALTER TABLE futures_trading_calendar ADD COLUMN {column} {definition}")
        ensure_row_version_column(conn, "futures_contract_price_bars")
        ensure_row_version_column(conn, "futures_price_bars")
        ensure_change_log_schema(conn)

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
                (
                    "futures_market_data",
                    job_name,
                    source,
                    mode,
                    "running",
                    now,
                    _json_dumps(metadata or {}),
                    now,
                    now,
                ),
            )
            return int(cursor.lastrowid)

    def finish_ingestion_run(
        self,
        run_id: int,
        *,
        status: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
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

    def heartbeat_ingestion_run(
        self,
        run_id: int,
        *,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Refresh a long-running ingestion run without changing its status."""
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            if metadata is None:
                conn.execute(
                    """
                    UPDATE ingestion_runs
                    SET updated_at = ?
                    WHERE id = ?
                    """,
                    (now, run_id),
                )
                return
            row = conn.execute(
                "SELECT metadata_json FROM ingestion_runs WHERE id = ?",
                (run_id,),
            ).fetchone()
            current: Dict[str, Any] = {}
            if row is not None:
                try:
                    current = json.loads(row["metadata_json"] or "{}")
                except json.JSONDecodeError:
                    current = {}
            current.update(metadata)
            conn.execute(
                """
                UPDATE ingestion_runs
                SET metadata_json = ?, updated_at = ?
                WHERE id = ?
                """,
                (_json_dumps(current), now, run_id),
            )
