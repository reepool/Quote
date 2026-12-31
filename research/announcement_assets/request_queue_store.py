"""Operations, asset requests (subscriptions), and state transition lifecycle."""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from .models import (
    ACTIVE_OPERATION_STATUSES,
    AssetOperation,
    AssetOperationSubscription,
    AssetRequestStatus,
    BatchOutcome,
    OPERATION_SCHEMA_VERSION,
    OPERATION_SUBSCRIPTION_SCHEMA_VERSION,
    OperationStage,
    OperationStatus,
    ResultOrigin,
    canonical_json,
    stable_id,
    utc_now_iso,
)
from .schema_store import (
    ASSET_REQUEST_ACTIVE_TTL_SECONDS,
    ASSET_REQUEST_RETENTION_POLICY_VERSION,
    ASSET_REQUEST_TOMBSTONE_TTL_SECONDS,
    AnnouncementAssetSchemaStore,
    IdempotencyConflictError,
    _ALLOWED_OPERATION_TRANSITIONS,
    _iso_after,
    _json_load,
    _parse_iso_datetime,
    _require_row,
)


class RequestQueueStore:
    """Operations, asset requests (subscriptions), and state transition lifecycle."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def create_or_reuse_operation(
        self,
        *,
        operation_type: str,
        idempotency_key: str,
        scope: Mapping[str, Any],
        policy_version: str,
        owner: str | None = None,
        stage: OperationStage | None = None,
    ) -> tuple[AssetOperation, bool]:
        operation_type = str(operation_type or "").strip()
        key = str(idempotency_key or "").strip()
        policy = str(policy_version or "").strip()
        if not operation_type or not key or not policy:
            raise ValueError("operation type, idempotency key, and policy are required")
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_operations
                   WHERE idempotency_key=? AND status IN ('queued', 'running')
                   ORDER BY created_at DESC LIMIT 1""",
                (key,),
            ).fetchone()
            created = row is None
            if row is not None:
                self._assert_operation_reuse_compatible(
                    row,
                    operation_type=operation_type,
                    scope=scope,
                    policy_version=policy,
                    idempotency_key=key,
                )
            if created:
                operation_id = stable_id("op", key, now)
                conn.execute(
                    """
                    INSERT INTO official_asset_operations(
                        operation_id, schema_version, operation_type,
                        idempotency_key, scope_json, policy_version, owner,
                        status, stage, outcome, attempt, progress_json,
                        diagnostics_json, created_at, updated_at
                    ) VALUES(?, ?, ?, ?, ?, ?, ?, 'queued', ?, NULL, 0, '{}', '{}', ?, ?)
                    """,
                    (
                        operation_id,
                        OPERATION_SCHEMA_VERSION,
                        operation_type,
                        key,
                        canonical_json(scope),
                        policy,
                        owner,
                        None if stage is None else stage.value,
                        now,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM official_asset_operations WHERE operation_id=?",
                    (operation_id,),
                ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(row)), created

    def create_or_reuse_asset_request(
        self,
        *,
        operation_type: str,
        operation_idempotency_key: str,
        scope: Mapping[str, Any],
        policy_version: str,
        principal: str,
        request_idempotency_key: str,
        request_fingerprint: str,
        consumer: str | None = None,
        stage: OperationStage | None = None,
        metadata: Mapping[str, Any] | None = None,
        authorized_projection: Mapping[str, Any] | None = None,
        consumer_continuation_id: str | None = None,
        expires_at: str | None = None,
        retention_policy_version: str = ASSET_REQUEST_RETENTION_POLICY_VERSION,
    ) -> tuple[AssetOperationSubscription, AssetOperation, bool, bool]:
        """Create one caller subscription over one global acquisition operation."""
        operation_type = str(operation_type or "").strip()
        operation_key = str(operation_idempotency_key or "").strip()
        policy = str(policy_version or "").strip()
        normalized_principal = str(principal or "").strip()
        request_key = str(request_idempotency_key or "").strip()
        fingerprint = str(request_fingerprint or "").strip()
        retention_version = str(retention_policy_version or "").strip()
        continuation_id = str(consumer_continuation_id or "").strip() or None
        if not all(
            (
                operation_type,
                operation_key,
                policy,
                normalized_principal,
                request_key,
                fingerprint,
                retention_version,
            )
        ):
            raise ValueError("asset request identity fields are required")
        now = utc_now_iso()
        active_expiry = (
            expires_at
            or (
                _parse_iso_datetime(now)
                + timedelta(seconds=ASSET_REQUEST_ACTIVE_TTL_SECONDS)
            ).isoformat()
        )
        if not _iso_after(active_expiry, now):
            raise ValueError("asset request expiry must be in the future")
        with self._repo.transaction() as conn:
            subscription_row = conn.execute(
                """SELECT * FROM official_asset_operation_subscriptions
                   WHERE principal=? AND idempotency_key=?""",
                (normalized_principal, request_key),
            ).fetchone()
            if subscription_row is not None:
                if subscription_row["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflictError(
                        "idempotency key is already bound to another request"
                    )
                operation_row = conn.execute(
                    "SELECT * FROM official_asset_operations WHERE operation_id=?",
                    (subscription_row["operation_id"],),
                ).fetchone()
                self._assert_operation_reuse_compatible(
                    _require_row(operation_row),
                    operation_type=operation_type,
                    scope=scope,
                    policy_version=policy,
                    idempotency_key=operation_key,
                )
                return (
                    AnnouncementAssetSchemaStore._subscription_from_row(subscription_row),
                    AnnouncementAssetSchemaStore._operation_from_row(_require_row(operation_row)),
                    False,
                    False,
                )

            operation_row = conn.execute(
                """SELECT operation.* FROM official_asset_operations AS operation
                   WHERE operation.idempotency_key=?
                     AND (
                         operation.status IN ('queued', 'running')
                         OR EXISTS (
                             SELECT 1
                             FROM official_asset_operation_subscriptions AS subscription
                             WHERE subscription.operation_id=operation.operation_id
                               AND subscription.status IN ('active', 'cancelled')
                               AND (
                                   subscription.expires_at IS NULL
                                   OR subscription.expires_at > ?
                               )
                         )
                     )
                   ORDER BY
                       CASE WHEN operation.status IN ('queued', 'running')
                            THEN 0 ELSE 1 END,
                       operation.created_at DESC
                   LIMIT 1""",
                (operation_key, now),
            ).fetchone()
            operation_created = operation_row is None
            if operation_row is not None:
                self._assert_operation_reuse_compatible(
                    operation_row,
                    operation_type=operation_type,
                    scope=scope,
                    policy_version=policy,
                    idempotency_key=operation_key,
                )
            if operation_created:
                operation_id = stable_id("op", operation_key, now)
                conn.execute(
                    """
                    INSERT INTO official_asset_operations(
                        operation_id, schema_version, operation_type,
                        idempotency_key, scope_json, policy_version, owner,
                        status, stage, outcome, attempt, progress_json,
                        diagnostics_json, created_at, updated_at
                    ) VALUES(?, ?, ?, ?, ?, ?, NULL, 'queued', ?, NULL, 0, '{}', '{}', ?, ?)
                    """,
                    (
                        operation_id,
                        OPERATION_SCHEMA_VERSION,
                        operation_type,
                        operation_key,
                        canonical_json(scope),
                        policy,
                        None if stage is None else stage.value,
                        now,
                        now,
                    ),
                )
                operation_row = conn.execute(
                    "SELECT * FROM official_asset_operations WHERE operation_id=?",
                    (operation_id,),
                ).fetchone()

            asset_request_id = stable_id(
                "assetreq", normalized_principal, request_key, now
            )
            conn.execute(
                """
                INSERT INTO official_asset_operation_subscriptions(
                    asset_request_id, schema_version, operation_id, principal,
                    consumer, idempotency_key, request_fingerprint, status,
                    consumer_continuation_id, metadata_json,
                    authorized_projection_json, expires_at,
                    retention_policy_version, created_at, updated_at, cancelled_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    asset_request_id,
                    OPERATION_SUBSCRIPTION_SCHEMA_VERSION,
                    _require_row(operation_row)["operation_id"],
                    normalized_principal,
                    str(consumer).strip() if consumer else None,
                    request_key,
                    fingerprint,
                    continuation_id,
                    canonical_json(metadata or {}),
                    canonical_json(authorized_projection or {}),
                    active_expiry,
                    retention_version,
                    now,
                    now,
                ),
            )
            subscription_row = conn.execute(
                """SELECT * FROM official_asset_operation_subscriptions
                   WHERE asset_request_id=?""",
                (asset_request_id,),
            ).fetchone()
        return (
            AnnouncementAssetSchemaStore._subscription_from_row(_require_row(subscription_row)),
            AnnouncementAssetSchemaStore._operation_from_row(_require_row(operation_row)),
            True,
            operation_created,
        )

    @staticmethod
    def _assert_operation_reuse_compatible(
        row: sqlite3.Row,
        *,
        operation_type: str,
        scope: Mapping[str, Any],
        policy_version: str,
        idempotency_key: str,
    ) -> None:
        """Bind an active operation key to its complete work identity.

        The service normally derives the idempotency key from the acquisition
        work fingerprint.  Keeping the check in the repository is still
        necessary because scheduled jobs, tests, and future callers can invoke
        the repository directly.  A reused key must never silently combine a
        different route, integrity policy, bound, or selector scope.
        """
        stored_scope = _json_load(row["scope_json"], {})
        mismatches: list[str] = []
        if str(row["operation_type"] or "") != str(operation_type):
            mismatches.append("operation_type")
        if str(row["policy_version"] or "") != str(policy_version):
            mismatches.append("policy_version")
        if str(row["idempotency_key"] or "") != str(idempotency_key):
            mismatches.append("idempotency_key")
        stored_fingerprint = stored_scope.get(
            "acquisition_work_fingerprint"
        ) or stored_scope.get("request_fingerprint")
        incoming_fingerprint = scope.get("acquisition_work_fingerprint") or scope.get(
            "request_fingerprint"
        )
        if stored_fingerprint is not None or incoming_fingerprint is not None:
            if str(stored_fingerprint or "") != str(incoming_fingerprint or ""):
                mismatches.append("scope_or_work_fingerprint")
        elif canonical_json(stored_scope) != canonical_json(scope):
            mismatches.append("scope_or_work_fingerprint")
        if mismatches:
            raise IdempotencyConflictError(
                "active operation identity conflict: " + ",".join(mismatches)
            )

    def get_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str | None = None,
    ) -> AssetOperationSubscription | None:
        clauses = ["asset_request_id=?"]
        params: list[Any] = [asset_request_id]
        if principal is not None:
            clauses.append("principal=?")
            params.append(str(principal).strip())
        now = utc_now_iso()
        tombstone_until = (
            _parse_iso_datetime(now)
            + timedelta(seconds=ASSET_REQUEST_TOMBSTONE_TTL_SECONDS)
        ).isoformat()
        with self._repo.transaction() as conn:
            conn.execute(
                """UPDATE official_asset_operation_subscriptions
                   SET status='expired', expired_at=?, tombstone_until=?, updated_at=?
                   WHERE asset_request_id=? AND status='active'
                     AND expires_at IS NOT NULL AND expires_at<=?""",
                (now, tombstone_until, now, asset_request_id, now),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_operation_subscriptions WHERE "
                + " AND ".join(clauses),
                tuple(params),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._subscription_from_row(row)

    def cancel_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str,
    ) -> AssetOperationSubscription:
        """Cancel only the caller subscription, never the shared operation."""
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_operation_subscriptions
                   WHERE asset_request_id=? AND principal=?""",
                (asset_request_id, str(principal).strip()),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._subscription_from_row(_require_row(row))
            if current.status is AssetRequestStatus.ACTIVE:
                conn.execute(
                    """UPDATE official_asset_operation_subscriptions
                       SET status='cancelled', cancelled_at=?, updated_at=?
                       WHERE asset_request_id=?""",
                    (now, now, asset_request_id),
                )
                row = conn.execute(
                    """SELECT * FROM official_asset_operation_subscriptions
                       WHERE asset_request_id=?""",
                    (asset_request_id,),
                ).fetchone()
        return AnnouncementAssetSchemaStore._subscription_from_row(_require_row(row))

    def expire_asset_request(
        self,
        asset_request_id: str,
        *,
        principal: str,
        tombstone_until: str,
    ) -> AssetOperationSubscription:
        """Expire only the caller projection; the internal operation is unchanged."""
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_operation_subscriptions
                   WHERE asset_request_id=? AND principal=?""",
                (asset_request_id, str(principal).strip()),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._subscription_from_row(_require_row(row))
            if current.status is not AssetRequestStatus.EXPIRED:
                conn.execute(
                    """UPDATE official_asset_operation_subscriptions
                       SET status='expired', expired_at=?, tombstone_until=?,
                           updated_at=?
                       WHERE asset_request_id=?""",
                    (now, tombstone_until, now, asset_request_id),
                )
                row = conn.execute(
                    """SELECT * FROM official_asset_operation_subscriptions
                       WHERE asset_request_id=?""",
                    (asset_request_id,),
                ).fetchone()
        return AnnouncementAssetSchemaStore._subscription_from_row(_require_row(row))

    def list_asset_requests(
        self,
        *,
        operation_id: str | None = None,
        principal: str | None = None,
        active_only: bool = False,
    ) -> list[AssetOperationSubscription]:
        clauses: list[str] = []
        params: list[Any] = []
        if operation_id:
            clauses.append("operation_id=?")
            params.append(operation_id)
        if principal:
            clauses.append("principal=?")
            params.append(str(principal).strip())
        if active_only:
            clauses.append("status='active'")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        now = utc_now_iso()
        tombstone_until = (
            _parse_iso_datetime(now)
            + timedelta(seconds=ASSET_REQUEST_TOMBSTONE_TTL_SECONDS)
        ).isoformat()
        with self._repo.transaction() as conn:
            conn.execute(
                """UPDATE official_asset_operation_subscriptions
                   SET status='expired', expired_at=?, tombstone_until=?, updated_at=?
                   WHERE status='active' AND expires_at IS NOT NULL AND expires_at<=?""",
                (now, tombstone_until, now, now),
            )
            rows = conn.execute(
                "SELECT * FROM official_asset_operation_subscriptions"
                + where
                + " ORDER BY created_at, asset_request_id",
                tuple(params),
            ).fetchall()
        return [AnnouncementAssetSchemaStore._subscription_from_row(row) for row in rows]

    def get_operation(self, operation_id: str) -> AssetOperation | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._operation_from_row(row)

    def list_operations(
        self,
        *,
        operation_type: str | None = None,
        status: OperationStatus | None = None,
        limit: int = 100,
    ) -> list[AssetOperation]:
        clauses: list[str] = []
        params: list[Any] = []
        if operation_type:
            clauses.append("operation_type=?")
            params.append(str(operation_type).strip())
        if status is not None:
            clauses.append("status=?")
            params.append(status.value)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        params.append(max(1, min(int(limit), 1000)))
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_operations"
                + where
                + " ORDER BY created_at DESC, operation_id DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [AnnouncementAssetSchemaStore._operation_from_row(row) for row in rows]

    def request_operation_stop(
        self,
        operation_id: str,
        *,
        principal: str,
    ) -> AssetOperation:
        """Request cooperative stop without discarding committed checkpoints."""
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._operation_from_row(_require_row(row))
            if current.status is OperationStatus.QUEUED:
                conn.execute(
                    """UPDATE official_asset_operations SET
                           status='cancelled', outcome='partial', reason_code='operator_stop',
                           progress_json=?, finished_at=?, updated_at=?
                       WHERE operation_id=?""",
                    (
                        canonical_json(
                            {
                                **current.progress,
                                "stop_requested": True,
                                "stop_requested_by": str(principal).strip(),
                                "stop_requested_at": now,
                            }
                        ),
                        now,
                        now,
                        operation_id,
                    ),
                )
            elif current.status is OperationStatus.RUNNING:
                conn.execute(
                    """UPDATE official_asset_operations SET progress_json=?, updated_at=?
                       WHERE operation_id=?""",
                    (
                        canonical_json(
                            {
                                **current.progress,
                                "stop_requested": True,
                                "stop_requested_by": str(principal).strip(),
                                "stop_requested_at": now,
                            }
                        ),
                        now,
                        operation_id,
                    ),
                )
            elif current.status is not OperationStatus.CANCELLED:
                raise ValueError("terminal operation cannot be stopped")
            updated = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(updated))

    def operation_stop_requested(self, operation_id: str) -> bool:
        operation = self.get_operation(operation_id)
        return bool(operation and operation.progress.get("stop_requested"))

    def resume_operation(
        self,
        operation_id: str,
        *,
        principal: str,
    ) -> AssetOperation:
        """Resume one logical run in place and increment its generation."""
        now = utc_now_iso()
        terminal_resumable = {
            OperationStatus.CANCELLED,
            OperationStatus.FAILED,
            OperationStatus.BLOCKED,
            OperationStatus.MISSING,
        }
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._operation_from_row(_require_row(row))
            stale_non_terminal = current.status in {
                OperationStatus.QUEUED,
                OperationStatus.RUNNING,
            } and (
                current.lease_expires_at is None
                or not _iso_after(current.lease_expires_at, now)
            )
            if current.status not in terminal_resumable and not stale_non_terminal:
                raise ValueError("operation is not resumable")
            conflicting = conn.execute(
                """SELECT operation_id FROM official_asset_operations
                   WHERE idempotency_key=? AND status IN ('queued', 'running')
                     AND operation_id<>? LIMIT 1""",
                (current.idempotency_key, operation_id),
            ).fetchone()
            if conflicting is not None:
                raise RuntimeError("equivalent operation is already active")
            generation = int(current.progress.get("resume_generation", 0)) + 1
            progress = dict(current.progress)
            progress.update(
                {
                    "resume_generation": generation,
                    "resumed_by": str(principal).strip(),
                    "resumed_at": now,
                    "stop_requested": False,
                }
            )
            conn.execute(
                """UPDATE official_asset_operations SET
                       status='queued', outcome=NULL, reason_code=NULL,
                       next_retry_at=NULL, lease_owner=NULL, lease_expires_at=NULL,
                       heartbeat_at=NULL, finished_at=NULL, progress_json=?, updated_at=?
                   WHERE operation_id=?""",
                (canonical_json(progress), now, operation_id),
            )
            updated = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(updated))

    def heartbeat_operation(
        self,
        operation_id: str,
        *,
        lease_owner: str,
        lease_generation: int,
        lease_expires_at: str,
        progress: Mapping[str, Any] | None = None,
    ) -> AssetOperation:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._operation_from_row(_require_row(row))
            if current.status is not OperationStatus.RUNNING:
                raise ValueError("only running operations may heartbeat")
            if current.lease_owner != str(lease_owner).strip():
                raise RuntimeError("operation lease owner mismatch")
            if current.lease_generation != int(lease_generation):
                raise RuntimeError("operation lease generation mismatch")
            conn.execute(
                """UPDATE official_asset_operations SET
                       lease_expires_at=?, heartbeat_at=?, progress_json=?, updated_at=?
                   WHERE operation_id=?""",
                (
                    lease_expires_at,
                    now,
                    canonical_json(progress or current.progress),
                    now,
                    operation_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(updated))

    def claim_operation(
        self,
        operation_id: str,
        *,
        lease_owner: str,
        lease_expires_at: str,
        stage: OperationStage | None = None,
    ) -> AssetOperation:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._operation_from_row(_require_row(row))
            if current.status not in {OperationStatus.QUEUED, OperationStatus.RUNNING}:
                raise ValueError("terminal operation cannot be claimed")
            if (
                current.status is OperationStatus.RUNNING
                and current.lease_expires_at
                and _iso_after(current.lease_expires_at, now)
            ):
                raise RuntimeError("operation lease is already held")
            conn.execute(
                """UPDATE official_asset_operations SET
                       status='running', stage=COALESCE(?, stage),
                       lease_owner=?, lease_expires_at=?, heartbeat_at=?,
                       lease_generation=lease_generation+1,
                       attempt=attempt+1, started_at=COALESCE(started_at, ?), updated_at=?
                   WHERE operation_id=?""",
                (
                    None if stage is None else stage.value,
                    lease_owner,
                    lease_expires_at,
                    now,
                    now,
                    now,
                    operation_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(updated))

    def transition_operation(
        self,
        operation_id: str,
        status: OperationStatus,
        *,
        stage: OperationStage | None = None,
        outcome: BatchOutcome | None = None,
        progress: Mapping[str, Any] | None = None,
        result_asset_id: str | None = None,
        result_origin: ResultOrigin | None = None,
        reason_code: str | None = None,
        diagnostics: Mapping[str, Any] | None = None,
        next_retry_at: str | None = None,
        expected_lease_owner: str | None = None,
        expected_lease_generation: int | None = None,
    ) -> AssetOperation:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._operation_from_row(_require_row(row))
            fenced = (
                expected_lease_owner is not None
                or expected_lease_generation is not None
            )
            if fenced and (
                expected_lease_owner is None or expected_lease_generation is None
            ):
                raise ValueError(
                    "expected lease owner and generation must be provided together"
                )
            if fenced and current.lease_owner != str(expected_lease_owner).strip():
                raise RuntimeError("operation lease owner mismatch")
            if fenced and current.lease_generation != int(expected_lease_generation):
                raise RuntimeError("operation lease generation mismatch")
            if (
                current.status is OperationStatus.RUNNING
                and status.value not in ACTIVE_OPERATION_STATUSES
                and not fenced
            ):
                raise ValueError(
                    "running operation terminal transition requires lease fencing"
                )
            effective_reason_code = (
                current.reason_code
                if status is current.status and reason_code is None
                else reason_code
            )
            if (
                status != current.status
                and status not in _ALLOWED_OPERATION_TRANSITIONS[current.status]
            ):
                raise ValueError(
                    f"invalid operation transition: {current.status.value}->{status.value}"
                )
            finished_at = now if status.value not in ACTIVE_OPERATION_STATUSES else None
            conn.execute(
                """UPDATE official_asset_operations SET
                       status=?, stage=COALESCE(?, stage), outcome=?,
                       progress_json=?, result_asset_id=?, result_origin=?,
                       reason_code=?, diagnostics_json=?, next_retry_at=?,
                       lease_owner=CASE WHEN ? IS NULL THEN lease_owner ELSE NULL END,
                       lease_expires_at=CASE WHEN ? IS NULL THEN lease_expires_at ELSE NULL END,
                       finished_at=COALESCE(?, finished_at), updated_at=?
                   WHERE operation_id=?""",
                (
                    status.value,
                    None if stage is None else stage.value,
                    None if outcome is None else outcome.value,
                    canonical_json(progress or current.progress),
                    result_asset_id or current.result_asset_id,
                    None if result_origin is None else result_origin.value,
                    effective_reason_code,
                    canonical_json(diagnostics or {}),
                    next_retry_at,
                    finished_at,
                    finished_at,
                    finished_at,
                    now,
                    operation_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM official_asset_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._operation_from_row(_require_row(updated))
