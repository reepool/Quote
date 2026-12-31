"""DDL, schema migrations, connection lifecycle, and row mappers for announcement assets."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

from utils.sqlite_store_helper import SqliteStoreHelper

from .models import (
    AnnualReportVariant,
    AssetAvailability,
    AssetOperation,
    AssetOperationSubscription,
    AssetRequestStatus,
    BatchOutcome,
    EFFECTIVE_DECISION_SCHEMA_VERSION,
    EffectiveAnnualReport,
    EffectiveAnnualReportDecision,
    EffectiveDecisionKind,
    EffectiveDecisionState,
    IntegrityStatus,
    OPERATION_SCHEMA_VERSION,
    OPERATION_STAGE_SCHEMA_VERSION,
    OPERATION_SUBSCRIPTION_SCHEMA_VERSION,
    OfficialAnnouncement,
    OfficialAnnouncementAttachment,
    OfficialAttachmentVersion,
    OfficialDocumentBlob,
    OperationStage,
    OperationStatus,
    ResultOrigin,
    SourceFilingEvidence,
    canonical_json,
    stable_id,
    timestamp_not_after_as_of,
    utc_now_iso,
)
from .schema import OBSOLETE_COLUMNS, OBSOLETE_TABLES, SCHEMA_SQL, SCHEMA_VERSION


_ALLOWED_OPERATION_TRANSITIONS = {
    OperationStatus.QUEUED: {
        OperationStatus.RUNNING,
        OperationStatus.CANCELLED,
        OperationStatus.BLOCKED,
    },
    OperationStatus.RUNNING: {
        OperationStatus.COMPLETED,
        OperationStatus.MISSING,
        OperationStatus.FAILED,
        OperationStatus.BLOCKED,
        OperationStatus.CANCELLED,
    },
    OperationStatus.BLOCKED: {OperationStatus.QUEUED},
    OperationStatus.FAILED: {OperationStatus.QUEUED},
    OperationStatus.MISSING: {OperationStatus.QUEUED},
    OperationStatus.CANCELLED: set(),
    OperationStatus.COMPLETED: set(),
}
_UNSET = object()
ASSET_REQUEST_RETENTION_POLICY_VERSION = "asset_request_retention.v1"
ASSET_REQUEST_ACTIVE_TTL_SECONDS = 7 * 24 * 3600
ASSET_REQUEST_TOMBSTONE_TTL_SECONDS = 30 * 24 * 3600
READ_LEASE_PIN_TYPE = "active_reader"
CHANGE_EVENT_POLICY_VERSION = "asset_change_event.v1"
_CONFIRMED_MISSING_REQUIRED_SCOPE_FIELDS = (
    "source",
    "exchange",
    "normalized_category",
    "query_bounds",
    "successful_empty_completion_watermark",
    "page_or_subscope_completion",
)


def _confirmed_missing_evidence_error(
    evidence: Mapping[str, Any], evidence_expires_at: str | None = None
) -> str | None:
    """Return a stable validation error for terminal missing evidence.

    This is intentionally strict.  A missing report is a negative fact and
    must be reproducible after restart; accepting a partial JSON payload here
    would turn a provider outage into permanent coverage credit.
    """
    required = (
        "required_route_scope_set",
        "listing_evidence",
        "bootstrap_as_of",
        "evidence_visibility_cutoff",
        "confirmed_at",
        "route_capability_fingerprint",
        "query_policy_fingerprint",
        "classifier_fingerprint",
        "eligibility_fingerprint",
        "underlying_evidence_references",
    )
    missing = [key for key in required if not evidence.get(key)]
    if missing:
        return "confirmed_missing evidence missing: " + ",".join(missing)
    scopes = evidence.get("required_route_scope_set")
    if not isinstance(scopes, list) or not scopes:
        return "confirmed_missing required_route_scope_set must be non-empty"
    for index, scope in enumerate(scopes):
        if not isinstance(scope, Mapping):
            return f"confirmed_missing route scope {index} is not an object"
        missing_scope = [
            key
            for key in _CONFIRMED_MISSING_REQUIRED_SCOPE_FIELDS
            if not scope.get(key)
        ]
        if missing_scope:
            return f"confirmed_missing route scope {index} missing: " + ",".join(
                missing_scope
            )
        completion = scope.get("page_or_subscope_completion")
        if not isinstance(completion, Mapping) or not completion.get("complete"):
            return f"confirmed_missing route scope {index} is not complete"
    listing = evidence.get("listing_evidence")
    if not isinstance(listing, Mapping) or not listing.get("instrument_id"):
        return "confirmed_missing listing evidence lacks instrument identity"
    references = evidence.get("underlying_evidence_references")
    if not isinstance(references, Mapping):
        return "confirmed_missing underlying_evidence_references must be an object"
    for name in ("source_responses", "coverage_checkpoints", "route_equivalence"):
        if not references.get(name):
            return f"confirmed_missing evidence references missing: {name}"
    expiry = evidence.get("evidence_expires_at") or evidence_expires_at
    if not expiry:
        return "confirmed_missing evidence expiry is required"
    return None


class IdempotencyConflictError(ValueError):
    """A principal reused an idempotency key for a different request."""

class DiscoveryStateFenceError(RuntimeError):
    """A discovery worker attempted to commit an obsolete leased state."""

class DiscoveryRetryNotDueError(RuntimeError):
    """A discovery retry was claimed before its durable due time."""

class DiscoveryRetryBlockedError(RuntimeError):
    """A terminal discovery retry requires governed reopen evidence."""

class BootstrapRunIdentityError(ValueError):
    """A bootstrap operation was resumed with a different evidence population."""


class AnnouncementAssetSchemaStore:
    """DDL, schema migrations, connection lifecycle, and row mappers for announcement assets."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def initialize_schema(self) -> None:
        """Explicitly create or migrate only announcement-asset-owned tables."""
        self._repo.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._repo.connection() as conn:
            conn.executescript(SCHEMA_SQL)
            for table in OBSOLETE_TABLES:
                conn.execute(f"DROP TABLE IF EXISTS {table}")
            for table, columns in OBSOLETE_COLUMNS.items():
                existing = {
                    str(row[1])
                    for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
                for column in columns:
                    if column in existing:
                        conn.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
            conn.execute(
                """DELETE FROM official_asset_retention_pins
                   WHERE pin_type NOT IN ('effective_asset', 'active_reader')
                      OR (
                          released_at IS NOT NULL
                          AND NOT (
                              pin_type='active_reader'
                              AND COALESCE(
                                  json_extract(metadata_json, '$.audit_access'), 0
                              )=1
                          )
                      )
                      OR (
                          pin_type='active_reader' AND released_at IS NULL
                          AND expires_at<=?
                      )""",
                (utc_now_iso(),),
            )
            self._migrate_attachment_version_temporal_columns(conn)
            self._migrate_attachment_version_visibility(conn)
            self._migrate_effective_visibility_column(conn)
            self._migrate_attachment_retry_columns(conn)
            self._migrate_canonical_contract_columns(conn)
            self._migrate_operation_status_contract(conn)
            self._migrate_operation_lease_fencing(conn)
            self._migrate_effective_decision_history(conn)
            self._migrate_discovery_state_fencing(conn)
            self._migrate_universe_census_contract(conn)
            conn.execute(
                """
                INSERT INTO official_asset_schema_versions(
                    component, schema_version, applied_at
                ) VALUES('announcement_assets', ?, ?)
                ON CONFLICT(component) DO UPDATE SET
                    schema_version=excluded.schema_version,
                    applied_at=excluded.applied_at
                """,
                (SCHEMA_VERSION, utc_now_iso()),
            )
            conn.commit()

    def schema_initialized(self) -> bool:
        """Return whether the shared catalog tables exist without mutating SQLite."""
        if not self._repo.db_path.exists():
            return False
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' "
                "AND name='official_asset_schema_versions' LIMIT 1"
            ).fetchone()
        return row is not None

    @staticmethod
    def _migrate_universe_census_contract(conn: sqlite3.Connection) -> None:
        """Add the independent census-pair reference to legacy universe rows."""

        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(official_asset_universe_snapshots)"
            ).fetchall()
        }
        if "paired_census_snapshot_id" not in columns:
            conn.execute(
                "ALTER TABLE official_asset_universe_snapshots "
                "ADD COLUMN paired_census_snapshot_id TEXT"
            )

    @staticmethod
    def _migrate_attachment_version_temporal_columns(
        conn: sqlite3.Connection,
    ) -> None:
        """Add immutable observation availability fields to pre-v2 databases."""
        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(official_attachment_versions)"
            ).fetchall()
        }
        additions = (
            ("version_available_at", "TEXT NOT NULL DEFAULT ''"),
            (
                "available_time_source",
                "TEXT NOT NULL DEFAULT 'first_observed'",
            ),
            (
                "available_time_precision",
                "TEXT NOT NULL DEFAULT 'instant'",
            ),
        )
        for name, definition in additions:
            if name not in columns:
                conn.execute(
                    f"ALTER TABLE official_attachment_versions ADD COLUMN {name} {definition}"
                )
        conn.execute(
            """
            UPDATE official_attachment_versions
            SET version_available_at=observed_at
            WHERE version_available_at IS NULL OR version_available_at=''
            """
        )

    @staticmethod
    def _migrate_attachment_version_visibility(conn: sqlite3.Connection) -> None:
        """Keep legacy observations visible while fencing new shadow adoption."""

        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(official_attachment_versions)"
            ).fetchall()
        }
        if "visibility_state" not in columns:
            conn.execute(
                "ALTER TABLE official_attachment_versions "
                "ADD COLUMN visibility_state TEXT NOT NULL DEFAULT 'production'"
            )
        conn.execute(
            """CREATE INDEX IF NOT EXISTS idx_official_attachment_versions_visibility
               ON official_attachment_versions(
                   attachment_id, visibility_state, version_available_at
               )"""
        )

    @staticmethod
    def _migrate_effective_visibility_column(conn: sqlite3.Connection) -> None:
        """Keep existing effective rows production-visible during v2 migration."""
        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(effective_annual_reports)"
            ).fetchall()
        }
        if "visibility_state" not in columns:
            conn.execute(
                "ALTER TABLE effective_annual_reports "
                "ADD COLUMN visibility_state TEXT NOT NULL DEFAULT 'production'"
            )

    @staticmethod
    def _migrate_attachment_retry_columns(conn: sqlite3.Connection) -> None:
        """Add durable retry taxonomy evidence to pre-v5 catalogs."""

        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA table_info(official_asset_attachment_retries)"
            ).fetchall()
        }
        additions = (
            ("observation_key", "TEXT NOT NULL DEFAULT ''"),
            ("max_attempts", "INTEGER NOT NULL DEFAULT 4"),
            ("failure_class", "TEXT"),
            ("operator_action_required", "INTEGER NOT NULL DEFAULT 0"),
            ("consumes_retry_budget", "INTEGER NOT NULL DEFAULT 1"),
            ("reopen_reason", "TEXT"),
            ("reopened_at", "TEXT"),
            ("repair_actor", "TEXT"),
        )
        for name, definition in additions:
            if name not in columns:
                conn.execute(
                    "ALTER TABLE official_asset_attachment_retries "
                    f"ADD COLUMN {name} {definition}"
                )

    @staticmethod
    def _add_missing_columns(
        conn: sqlite3.Connection,
        table: str,
        additions: Sequence[tuple[str, str]],
    ) -> None:
        columns = {
            str(row[1])
            for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        for name, definition in additions:
            if name not in columns:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")

    @classmethod
    def _migrate_canonical_contract_columns(cls, conn: sqlite3.Connection) -> None:
        """Upgrade pre-v6 catalogs without rebuilding consumer-owned tables."""

        cls._add_missing_columns(
            conn,
            "official_announcements",
            (
                ("source_category", "TEXT"),
                ("published_at_precision", "TEXT"),
                ("provider_diagnostics_json", "TEXT NOT NULL DEFAULT '{}'"),
            ),
        )
        conn.execute(
            "UPDATE official_asset_operations SET schema_version=?",
            (OPERATION_SCHEMA_VERSION,),
        )
        conn.execute(
            "UPDATE official_asset_operation_subscriptions SET schema_version=?",
            (OPERATION_SUBSCRIPTION_SCHEMA_VERSION,),
        )
        cls._add_missing_columns(
            conn,
            "official_attachment_versions",
            (
                ("max_attempts", "INTEGER NOT NULL DEFAULT 4"),
                ("first_observed_at", "TEXT NOT NULL DEFAULT ''"),
                ("last_observed_at", "TEXT NOT NULL DEFAULT ''"),
                ("response_evidence_json", "TEXT NOT NULL DEFAULT '{}'"),
                ("content_length_observed", "INTEGER"),
                ("content_hash_observed", "TEXT"),
                ("lease_owner", "TEXT"),
                ("lease_generation", "INTEGER"),
                ("temporary_path", "TEXT"),
                ("temporary_bytes", "INTEGER"),
                ("quarantine_path", "TEXT"),
            ),
        )
        conn.execute(
            """UPDATE official_attachment_versions
               SET first_observed_at=observed_at
               WHERE first_observed_at IS NULL OR first_observed_at=''"""
        )
        conn.execute(
            """UPDATE official_attachment_versions
               SET last_observed_at=observed_at
               WHERE last_observed_at IS NULL OR last_observed_at=''"""
        )
        cls._add_missing_columns(
            conn,
            "effective_annual_reports",
            (
                ("document_family", "TEXT NOT NULL DEFAULT 'annual_report'"),
                ("is_full_report", "INTEGER NOT NULL DEFAULT 1"),
                ("decision_evidence_json", "TEXT NOT NULL DEFAULT '{}'"),
                ("equivalent_source_filings_json", "TEXT NOT NULL DEFAULT '[]'"),
                (
                    "canonical_projection_policy_version",
                    "TEXT NOT NULL DEFAULT 'canonical_source_filing.v1'",
                ),
                ("evidence_set_hash", "TEXT"),
            ),
        )
        cls._add_missing_columns(
            conn,
            "official_asset_acquisition_leases",
            (("lease_generation", "INTEGER NOT NULL DEFAULT 1"),),
        )
        cls._add_missing_columns(
            conn,
            "official_asset_operations",
            (
                ("bounds_json", "TEXT NOT NULL DEFAULT '{}'"),
                ("config_version", "TEXT"),
                ("max_attempts", "INTEGER NOT NULL DEFAULT 1"),
                ("resume_generation", "INTEGER NOT NULL DEFAULT 0"),
                ("checkpoint_json", "TEXT NOT NULL DEFAULT '{}'"),
                (
                    "stage_schema_version",
                    "TEXT NOT NULL DEFAULT 'official_asset_operation_stage.v1'",
                ),
            ),
        )
        cls._add_missing_columns(
            conn,
            "official_asset_operation_subscriptions",
            (
                ("authorized_projection_json", "TEXT NOT NULL DEFAULT '{}'"),
                ("expires_at", "TEXT"),
                ("expired_at", "TEXT"),
                ("tombstone_until", "TEXT"),
                (
                    "retention_policy_version",
                    "TEXT NOT NULL DEFAULT 'asset_request_retention.v1'",
                ),
            ),
        )
        cls._add_missing_columns(
            conn,
            "official_asset_change_events",
            (
                (
                    "schema_version",
                    "TEXT NOT NULL DEFAULT 'official_asset_change_event.v1'",
                ),
                ("trigger_origin", "TEXT NOT NULL DEFAULT 'unknown'"),
                (
                    "dispatch_policy_version",
                    "TEXT NOT NULL DEFAULT 'asset_change_event.v1'",
                ),
            ),
        )

    @staticmethod
    def _migrate_effective_decision_history(conn: sqlite3.Connection) -> None:
        """Snapshot pre-history current projections without inventing lineage."""

        missing_blob = conn.execute(
            """SELECT asset_id FROM effective_annual_reports e
               WHERE e.content_hash IS NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM official_annual_report_decisions d
                     WHERE d.instrument_id=e.instrument_id
                       AND d.fiscal_year=e.fiscal_year
                       AND d.replacement_asset_id=e.asset_id
                 )
               LIMIT 1"""
        ).fetchone()
        if missing_blob is not None:
            raise ValueError(
                "cannot migrate an effective projection without a replacement blob: "
                f"{missing_blob['asset_id']}"
            )
        rows = conn.execute(
            """SELECT * FROM effective_annual_reports e
               WHERE e.content_hash IS NOT NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM official_annual_report_decisions d
                     WHERE d.instrument_id=e.instrument_id
                       AND d.fiscal_year=e.fiscal_year
                       AND d.replacement_asset_id=e.asset_id
                 )
               ORDER BY e.instrument_id, e.fiscal_year"""
        ).fetchall()
        for row in rows:
            activated_at = row["activated_at"] or row["updated_at"]
            legacy_predecessor_asset_id = row["predecessor_asset_id"]
            legal_filing = conn.execute(
                """SELECT source, source_announcement_id
                   FROM official_announcements WHERE announcement_id=?""",
                (row["announcement_id"],),
            ).fetchone()
            if legal_filing is None:
                raise ValueError(
                    "cannot migrate effective decision with an unknown legal filing"
                )
            event_key = stable_id(
                "event",
                "decision_history_migration",
                row["instrument_id"],
                row["fiscal_year"],
                row["asset_id"],
            )
            decision_id = stable_id("decision", event_key)
            conn.execute(
                """INSERT OR IGNORE INTO official_asset_change_events(
                       event_key, event_type, instrument_id, fiscal_year,
                       asset_id, predecessor_asset_id, content_hash,
                       trigger_origin, dispatch_policy_version,
                       payload_json, created_at
                   ) VALUES(?, 'repaired', ?, ?, ?, ?, ?,
                            'schema_migration', ?, ?, ?)""",
                (
                    event_key,
                    row["instrument_id"],
                    int(row["fiscal_year"]),
                    row["asset_id"],
                    None,
                    row["content_hash"],
                    CHANGE_EVENT_POLICY_VERSION,
                    canonical_json(
                        {
                            "decision_id": decision_id,
                            "decision_kind": "migration_snapshot",
                            "migration_limitation": "pre_v8_lineage_unavailable",
                            "legacy_predecessor_asset_id_hint": (
                                legacy_predecessor_asset_id
                            ),
                        }
                    ),
                    activated_at,
                ),
            )
            conn.execute(
                """INSERT OR IGNORE INTO official_annual_report_decisions(
                       decision_id, schema_version, instrument_id, fiscal_year,
                       decision_kind, predecessor_asset_id,
                       replacement_asset_id, replacement_source,
                       replacement_source_announcement_id,
                       replacement_announcement_id,
                       replacement_attachment_id, replacement_version_id,
                       replacement_content_hash, decision_state,
                       classifier_version, decision_policy_version,
                       decision_reasons_json, decision_evidence_json,
                       activated_at, outbox_event_key, created_at
                   ) VALUES(?, ?, ?, ?, 'migration_snapshot', ?, ?, ?, ?, ?, ?,
                            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    decision_id,
                    EFFECTIVE_DECISION_SCHEMA_VERSION,
                    row["instrument_id"],
                    int(row["fiscal_year"]),
                    None,
                    row["asset_id"],
                    legal_filing["source"],
                    legal_filing["source_announcement_id"],
                    row["announcement_id"],
                    row["attachment_id"],
                    row["version_id"],
                    row["content_hash"],
                    row["decision_state"],
                    row["classifier_version"],
                    row["canonical_projection_policy_version"],
                    json.dumps(
                        ["decision_history_v1_current_projection_snapshot"],
                        ensure_ascii=False,
                    ),
                    canonical_json(
                        {
                            "migration_limitation": "pre_v8_lineage_unavailable",
                            "legacy_predecessor_asset_id_hint": (
                                legacy_predecessor_asset_id
                            ),
                            "source_schema_version": row["schema_version"],
                        }
                    ),
                    activated_at,
                    event_key,
                    activated_at,
                ),
            )

    @staticmethod
    def _migrate_discovery_state_fencing(conn: sqlite3.Connection) -> None:
        """Add durable fencing and retry evidence to discovery cursors."""
        AnnouncementAssetSchemaStore._add_missing_columns(
            conn,
            "official_asset_discovery_state",
            (
                (
                    "schema_version",
                    "TEXT NOT NULL DEFAULT 'official_asset_discovery_state.v2'",
                ),
                ("lease_owner", "TEXT"),
                ("lease_expires_at", "TEXT"),
                ("lease_generation", "INTEGER NOT NULL DEFAULT 0"),
                ("state_version", "INTEGER NOT NULL DEFAULT 0"),
                ("operation_id", "TEXT"),
                ("observation_key", "TEXT NOT NULL DEFAULT ''"),
                ("attempt", "INTEGER NOT NULL DEFAULT 0"),
                ("max_attempts", "INTEGER NOT NULL DEFAULT 4"),
                ("next_retry_at", "TEXT"),
                ("last_error_code", "TEXT"),
                ("failure_class", "TEXT"),
                ("operator_action_required", "INTEGER NOT NULL DEFAULT 0"),
                ("consumes_retry_budget", "INTEGER NOT NULL DEFAULT 1"),
                ("reopen_reason", "TEXT"),
                ("reopened_at", "TEXT"),
                ("repair_actor", "TEXT"),
            ),
        )

    @staticmethod
    def _migrate_operation_status_contract(conn: sqlite3.Connection) -> None:
        """Project legacy caller-expiry rows out of durable operation status."""
        conn.execute(
            """
            UPDATE official_asset_operations
            SET status='blocked',
                reason_code=COALESCE(reason_code, 'legacy_expired_operation'),
                diagnostics_json=CASE
                    WHEN diagnostics_json IS NULL OR diagnostics_json='' OR diagnostics_json='{}'
                    THEN '{"legacy_status":"expired","migration":"operation_status.v2"}'
                    ELSE diagnostics_json
                END,
                updated_at=COALESCE(updated_at, ?)
            WHERE status='expired'
            """,
            (utc_now_iso(),),
        )
        conn.executescript(
            """
            DROP TRIGGER IF EXISTS trg_official_asset_operation_stage_insert;
            DROP TRIGGER IF EXISTS trg_official_asset_operation_stage_update;
            DROP TRIGGER IF EXISTS trg_official_asset_retention_pin_flags_insert;
            DROP TRIGGER IF EXISTS trg_official_asset_retention_pin_flags_update;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_operation_status_insert
            BEFORE INSERT ON official_asset_operations
            WHEN NEW.status NOT IN (
                'queued', 'running', 'completed', 'missing',
                'failed', 'blocked', 'cancelled'
            )
            BEGIN
                SELECT RAISE(ABORT, 'invalid internal operation status');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_operation_status_update
            BEFORE UPDATE OF status ON official_asset_operations
            WHEN NEW.status NOT IN (
                'queued', 'running', 'completed', 'missing',
                'failed', 'blocked', 'cancelled'
            )
            BEGIN
                SELECT RAISE(ABORT, 'invalid internal operation status');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_operation_stage_insert
            BEFORE INSERT ON official_asset_operations
            WHEN NEW.stage IS NOT NULL AND NEW.stage NOT IN (
                'not_applicable', 'discovering', 'reconciling',
                'downloading', 'validating', 'activating'
            )
            BEGIN
                SELECT RAISE(ABORT, 'invalid operation stage');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_operation_stage_update
            BEFORE UPDATE OF stage ON official_asset_operations
            WHEN NEW.stage IS NOT NULL AND NEW.stage NOT IN (
                'not_applicable', 'discovering', 'reconciling',
                'downloading', 'validating', 'activating'
            )
            BEGIN
                SELECT RAISE(ABORT, 'invalid operation stage');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_subscription_status_insert
            BEFORE INSERT ON official_asset_operation_subscriptions
            WHEN NEW.status NOT IN ('active', 'cancelled', 'expired')
            BEGIN
                SELECT RAISE(ABORT, 'invalid asset request status');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_official_asset_subscription_status_update
            BEFORE UPDATE OF status ON official_asset_operation_subscriptions
            WHEN NEW.status NOT IN ('active', 'cancelled', 'expired')
            BEGIN
                SELECT RAISE(ABORT, 'invalid asset request status');
            END;

            """
        )

    @classmethod
    def _migrate_operation_lease_fencing(cls, conn: sqlite3.Connection) -> None:
        """Add a monotonic lease token without invalidating legacy rows."""
        cls._add_missing_columns(
            conn,
            "official_asset_operations",
            (("lease_generation", "INTEGER NOT NULL DEFAULT 0"),),
        )
        conn.execute(
            "UPDATE official_asset_operations SET schema_version=?",
            (OPERATION_SCHEMA_VERSION,),
        )

    @contextmanager
    def connection(self) -> Generator[sqlite3.Connection, None, None]:
        shared = getattr(self._repo._read_connection_state, "connection", None)
        if shared is not None:
            yield shared
            return
        helper = SqliteStoreHelper(
            self._repo.db_path, timeout_seconds=self._repo.timeout_seconds, wal=False, synchronous=None
        )
        with helper.connection() as conn:
            yield conn

    @contextmanager
    def read_connection_scope(self) -> Generator[None, None, None]:
        """Reuse one read-only connection during a synchronous registry load.

        This retains the existing per-instrument queries and cutoff selection;
        no rows or results survive the scope and no transaction pins a snapshot.
        """
        if getattr(self._repo._read_connection_state, "connection", None) is not None:
            yield
            return
        with self._repo.connection() as conn:
            conn.execute("PRAGMA query_only = ON")
            self._repo._read_connection_state.connection = conn
            try:
                yield
            finally:
                del self._repo._read_connection_state.connection

    @contextmanager
    def transaction(
        self, *, immediate: bool = True
    ) -> Generator[sqlite3.Connection, None, None]:
        with self._repo.connection() as conn:
            conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()

    @staticmethod
    def _announcement_from_row(row: sqlite3.Row) -> OfficialAnnouncement:
        return OfficialAnnouncement(
            announcement_id=row["announcement_id"],
            source=row["source"],
            source_announcement_id=row["source_announcement_id"],
            title=row["title"],
            instrument_id=row["instrument_id"],
            exchange=row["exchange"],
            published_at=row["published_at"],
            published_at_raw=row["published_at_raw"],
            raw_payload_hash=row["raw_payload_hash"],
            first_observed_at=row["first_observed_at"],
            last_observed_at=row["last_observed_at"],
            status=row["status"],
            metadata=_json_load(row["metadata_json"], {}),
            source_category=row["source_category"],
            published_at_precision=row["published_at_precision"],
            provider_diagnostics=_json_load(row["provider_diagnostics_json"], {}),
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _attachment_from_row(row: sqlite3.Row) -> OfficialAnnouncementAttachment:
        return OfficialAnnouncementAttachment(
            attachment_id=row["attachment_id"],
            announcement_id=row["announcement_id"],
            attachment_identity=row["attachment_identity"],
            source_attachment_id=row["source_attachment_id"],
            source_url=row["source_url"],
            normalized_source_url=row["normalized_source_url"],
            name=row["name"],
            media_type=row["media_type"],
            content_length_hint=row["content_length_hint"],
            first_observed_at=row["first_observed_at"],
            last_observed_at=row["last_observed_at"],
            metadata=_json_load(row["metadata_json"], {}),
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _blob_from_row(row: sqlite3.Row) -> OfficialDocumentBlob:
        return OfficialDocumentBlob(
            content_hash=row["content_hash"],
            content_length=int(row["content_length"]),
            canonical_path=row["canonical_path"],
            signature_status=row["signature_status"],
            integrity_status=IntegrityStatus(row["integrity_status"]),
            first_available_at=row["first_available_at"],
            last_verified_at=row["last_verified_at"],
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _version_from_row(row: sqlite3.Row) -> OfficialAttachmentVersion:
        return OfficialAttachmentVersion(
            version_id=row["version_id"],
            attachment_id=row["attachment_id"],
            observation_key=row["observation_key"],
            content_hash=row["content_hash"],
            final_url=row["final_url"],
            retrieval_status=row["retrieval_status"],
            integrity_status=IntegrityStatus(row["integrity_status"]),
            attempt=int(row["attempt"]),
            next_retry_at=row["next_retry_at"],
            error_code=row["error_code"],
            observed_at=row["observed_at"],
            version_available_at=(row["version_available_at"] or row["observed_at"]),
            available_time_source=(row["available_time_source"] or "first_observed"),
            available_time_precision=(row["available_time_precision"] or "instant"),
            first_observed_at=row["first_observed_at"] or row["observed_at"],
            last_observed_at=row["last_observed_at"] or row["observed_at"],
            response_evidence=_json_load(row["response_evidence_json"], {}),
            content_length_observed=row["content_length_observed"],
            content_hash_observed=row["content_hash_observed"],
            lease_owner=row["lease_owner"],
            lease_generation=row["lease_generation"],
            max_attempts=int(row["max_attempts"]),
            temporary_path=row["temporary_path"],
            temporary_bytes=row["temporary_bytes"],
            quarantine_path=row["quarantine_path"],
            visibility_state=row["visibility_state"],
            metadata=_json_load(row["metadata_json"], {}),
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _effective_from_row(row: sqlite3.Row) -> EffectiveAnnualReport:
        return EffectiveAnnualReport(
            asset_id=row["asset_id"],
            instrument_id=row["instrument_id"],
            fiscal_year=int(row["fiscal_year"]),
            report_period=row["report_period"],
            announcement_id=row["announcement_id"],
            attachment_id=row["attachment_id"],
            version_id=row["version_id"],
            content_hash=row["content_hash"],
            source=row["source"],
            source_announcement_id=row["source_announcement_id"],
            published_at=row["published_at"],
            variant=AnnualReportVariant(row["variant"]),
            classifier_version=row["classifier_version"],
            decision_state=EffectiveDecisionState(row["decision_state"]),
            availability=AssetAvailability(row["availability"]),
            predecessor_asset_id=row["predecessor_asset_id"],
            pending_candidate_id=row["pending_candidate_id"],
            activated_at=row["activated_at"],
            last_checked_at=row["last_checked_at"],
            decision_reasons=tuple(_json_load(row["decision_reasons_json"], [])),
            equivalent_source_filings=tuple(
                SourceFilingEvidence(
                    source=str(item["source"]),
                    source_announcement_id=str(item["source_announcement_id"]),
                    attachment_id=str(item["attachment_id"]),
                    version_id=str(item["version_id"]),
                    content_hash=(
                        None
                        if item.get("content_hash") is None
                        else str(item["content_hash"])
                    ),
                )
                for item in _json_load(row["equivalent_source_filings_json"], [])
            ),
            canonical_projection_policy_version=row[
                "canonical_projection_policy_version"
            ],
            evidence_set_hash=row["evidence_set_hash"],
            decision_evidence=_json_load(row["decision_evidence_json"], {}),
            document_family=row["document_family"],
            visibility_state=row["visibility_state"],
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _effective_decision_from_row(
        row: sqlite3.Row,
    ) -> EffectiveAnnualReportDecision:
        return EffectiveAnnualReportDecision(
            decision_sequence=int(row["decision_sequence"]),
            decision_id=row["decision_id"],
            instrument_id=row["instrument_id"],
            fiscal_year=int(row["fiscal_year"]),
            decision_kind=EffectiveDecisionKind(row["decision_kind"]),
            predecessor_asset_id=row["predecessor_asset_id"],
            predecessor_source=row["predecessor_source"],
            predecessor_source_announcement_id=row[
                "predecessor_source_announcement_id"
            ],
            predecessor_announcement_id=row["predecessor_announcement_id"],
            predecessor_attachment_id=row["predecessor_attachment_id"],
            predecessor_version_id=row["predecessor_version_id"],
            predecessor_content_hash=row["predecessor_content_hash"],
            replacement_asset_id=row["replacement_asset_id"],
            replacement_source=row["replacement_source"],
            replacement_source_announcement_id=row[
                "replacement_source_announcement_id"
            ],
            replacement_announcement_id=row["replacement_announcement_id"],
            replacement_attachment_id=row["replacement_attachment_id"],
            replacement_version_id=row["replacement_version_id"],
            replacement_content_hash=row["replacement_content_hash"],
            decision_state=EffectiveDecisionState(row["decision_state"]),
            classifier_version=row["classifier_version"],
            decision_policy_version=row["decision_policy_version"],
            decision_reasons=tuple(_json_load(row["decision_reasons_json"], [])),
            decision_evidence=_json_load(row["decision_evidence_json"], {}),
            activated_at=row["activated_at"],
            outbox_event_key=row["outbox_event_key"],
            created_at=row["created_at"],
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _operation_from_row(row: sqlite3.Row) -> AssetOperation:
        return AssetOperation(
            operation_id=row["operation_id"],
            operation_type=row["operation_type"],
            idempotency_key=row["idempotency_key"],
            scope=_json_load(row["scope_json"], {}),
            policy_version=row["policy_version"],
            owner=row["owner"],
            status=OperationStatus(row["status"]),
            stage=OperationStage(row["stage"]) if row["stage"] else None,
            outcome=BatchOutcome(row["outcome"]) if row["outcome"] else None,
            attempt=int(row["attempt"]),
            next_retry_at=row["next_retry_at"],
            lease_owner=row["lease_owner"],
            lease_generation=int(row["lease_generation"]),
            lease_expires_at=row["lease_expires_at"],
            heartbeat_at=row["heartbeat_at"],
            progress=_json_load(row["progress_json"], {}),
            result_asset_id=row["result_asset_id"],
            result_origin=(
                ResultOrigin(row["result_origin"]) if row["result_origin"] else None
            ),
            reason_code=row["reason_code"],
            diagnostics=_json_load(row["diagnostics_json"], {}),
            created_at=row["created_at"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
            updated_at=row["updated_at"],
            bounds=_json_load(row["bounds_json"], {}),
            checkpoint=_json_load(row["checkpoint_json"], {}),
            max_attempts=int(row["max_attempts"]),
            resume_generation=int(row["resume_generation"]),
            config_version=row["config_version"],
            stage_schema_version=row["stage_schema_version"]
            or OPERATION_STAGE_SCHEMA_VERSION,
            schema_version=row["schema_version"],
        )

    @staticmethod
    def _subscription_from_row(row: sqlite3.Row) -> AssetOperationSubscription:
        return AssetOperationSubscription(
            asset_request_id=row["asset_request_id"],
            operation_id=row["operation_id"],
            principal=row["principal"],
            consumer=row["consumer"],
            idempotency_key=row["idempotency_key"],
            request_fingerprint=row["request_fingerprint"],
            status=AssetRequestStatus(row["status"]),
            consumer_continuation_id=row["consumer_continuation_id"],
            metadata=_json_load(row["metadata_json"], {}),
            authorized_projection=_json_load(row["authorized_projection_json"], {}),
            expires_at=row["expires_at"],
            expired_at=row["expired_at"],
            tombstone_until=row["tombstone_until"],
            retention_policy_version=row["retention_policy_version"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            cancelled_at=row["cancelled_at"],
            schema_version=row["schema_version"],
        )


def _require_row(row: sqlite3.Row | None) -> sqlite3.Row:
    if row is None:
        raise KeyError("expected repository row was not found")
    return row

def _require_effective(report: EffectiveAnnualReport | None) -> EffectiveAnnualReport:
    if report is None:
        raise ValueError("effective decision requires a predecessor or replacement")
    return report

def _json_load(value: Any, default: Any) -> Any:
    if value in (None, ""):
        return default
    try:
        return json.loads(str(value))
    except (TypeError, ValueError):
        return default

def _decode_row(row: sqlite3.Row, *, json_fields: Sequence[str] = ()) -> dict[str, Any]:
    output = dict(row)
    for field_name in json_fields:
        output[field_name.removesuffix("_json")] = _json_load(
            output.pop(field_name, None), {}
        )
    return output

def _optional_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None

def _parse_iso_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)

def _iso_after(left: str, right: str) -> bool:
    return _parse_iso_datetime(left) > _parse_iso_datetime(right)

def _snapshot_at_not_after(snapshot_at: object, as_of: str) -> bool:
    text = str(snapshot_at or "").strip()
    bound = str(as_of or "").strip()
    if not text or not bound:
        return False
    return timestamp_not_after_as_of(text, bound)
