"""Discovery state fencing, attachment retries, and period reconciliation."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from .models import (
    DISCOVERY_STATE_SCHEMA_VERSION,
    canonical_json,
    normalize_instrument_id,
    normalize_source,
    utc_now_iso,
)
from .schema_store import (
    DiscoveryRetryBlockedError,
    DiscoveryRetryNotDueError,
    DiscoveryStateFenceError,
    _decode_row,
    _iso_after,
    _require_row,
)


class DiscoveryRetryStore:
    """Discovery state fencing, attachment retries, and period reconciliation."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def claim_discovery_state(
        self,
        *,
        source: str,
        exchange: str,
        category: str,
        scope_key: str,
        config_fingerprint: str,
        lease_owner: str,
        lease_expires_at: str,
        now: str | None = None,
        operation_id: str | None = None,
        observation_key: str | None = None,
        max_attempts: int = 4,
        reopen_reason: str | None = None,
        repair_actor: str | None = None,
    ) -> dict[str, Any]:
        """Claim or reclaim one source scope and return its fencing token."""
        owner = str(lease_owner or "").strip()
        if not owner:
            raise ValueError("discovery lease owner is required")
        allowed_reopen = {None, "new_observation", "due_repair", "audited_repair"}
        if reopen_reason not in allowed_reopen:
            raise ValueError("invalid discovery retry reopen reason")
        if reopen_reason == "audited_repair" and not str(repair_actor or "").strip():
            raise ValueError("audited discovery repair requires an actor")
        if int(max_attempts) < 1:
            raise ValueError("max_attempts must be positive")
        timestamp = now or utc_now_iso()
        if not _iso_after(lease_expires_at, timestamp):
            raise ValueError("discovery lease expiry must be after claim time")
        key = (
            normalize_source(source),
            exchange.upper(),
            category,
            scope_key,
            config_fingerprint,
        )
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_discovery_state
                   WHERE source=? AND exchange=? AND category=? AND scope_key=?
                     AND config_fingerprint=?""",
                key,
            ).fetchone()
            if (
                row is not None
                and row["lease_owner"]
                and row["lease_expires_at"]
                and _iso_after(row["lease_expires_at"], timestamp)
                and row["lease_owner"] != owner
            ):
                raise DiscoveryStateFenceError(
                    f"discovery scope is leased by {row['lease_owner']}"
                )
            incoming_observation = str(observation_key or "").strip()
            existing_observation = (
                "" if row is None else str(row["observation_key"] or "")
            )
            new_observation = bool(
                incoming_observation and incoming_observation != existing_observation
            )
            if new_observation:
                reopen_reason = "new_observation"
            if (
                row is not None
                and row["status"]
                in {
                    "blocked",
                    "exhausted",
                    "operator_hold",
                }
                and not (
                    new_observation or reopen_reason in {"due_repair", "audited_repair"}
                )
            ):
                raise DiscoveryRetryBlockedError(
                    "terminal discovery retry requires new observation or governed repair"
                )
            if (
                row is not None
                and row["status"] == "retryable"
                and not new_observation
                and reopen_reason not in {"due_repair", "audited_repair"}
                and row["next_retry_at"]
                and _iso_after(row["next_retry_at"], timestamp)
            ):
                raise DiscoveryRetryNotDueError(
                    f"discovery retry is not due until {row['next_retry_at']}"
                )
            reset_attempt = bool(
                row is None
                or new_observation
                or reopen_reason in {"due_repair", "audited_repair"}
            )
            attempt = 1 if reset_attempt else int(row["attempt"] or 0) + 1
            effective_observation = incoming_observation or existing_observation
            if row is None:
                conn.execute(
                    """INSERT INTO official_asset_discovery_state(
                           source, exchange, category, scope_key, config_fingerprint,
                           schema_version, status, is_complete, checkpoint_json,
                           lease_owner, lease_expires_at, lease_generation,
                           state_version, operation_id, observation_key,
                           attempt, max_attempts, consumes_retry_budget,
                           reopen_reason, reopened_at, repair_actor,
                           created_at, updated_at
                       ) VALUES(?, ?, ?, ?, ?, ?, 'leased', 0, '{}', ?, ?, 1, 1,
                                ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)""",
                    (
                        *key,
                        DISCOVERY_STATE_SCHEMA_VERSION,
                        owner,
                        lease_expires_at,
                        operation_id,
                        effective_observation,
                        attempt,
                        int(max_attempts),
                        reopen_reason,
                        timestamp if reopen_reason else None,
                        repair_actor,
                        timestamp,
                        timestamp,
                    ),
                )
            else:
                conn.execute(
                    """UPDATE official_asset_discovery_state
                       SET status='leased', lease_owner=?, lease_expires_at=?,
                           lease_generation=lease_generation+1,
                           state_version=state_version+1,
                           operation_id=COALESCE(?, operation_id),
                           observation_key=?, attempt=?, max_attempts=?,
                           next_retry_at=NULL,
                           last_error_code=CASE WHEN ? THEN NULL ELSE last_error_code END,
                           failure_class=CASE WHEN ? THEN NULL ELSE failure_class END,
                           operator_action_required=0, consumes_retry_budget=1,
                           reopen_reason=?, reopened_at=?, repair_actor=?, updated_at=?
                       WHERE source=? AND exchange=? AND category=? AND scope_key=?
                         AND config_fingerprint=?""",
                    (
                        owner,
                        lease_expires_at,
                        operation_id,
                        effective_observation,
                        attempt,
                        int(max_attempts),
                        int(reset_attempt),
                        int(reset_attempt),
                        reopen_reason,
                        timestamp if reopen_reason else row["reopened_at"],
                        repair_actor,
                        timestamp,
                        *key,
                    ),
                )
            claimed = conn.execute(
                """SELECT * FROM official_asset_discovery_state
                   WHERE source=? AND exchange=? AND category=? AND scope_key=?
                     AND config_fingerprint=?""",
                key,
            ).fetchone()
        return _decode_row(_require_row(claimed), json_fields=("checkpoint_json",))

    def upsert_discovery_state(
        self,
        *,
        source: str,
        exchange: str,
        category: str,
        scope_key: str,
        config_fingerprint: str,
        status: str,
        is_complete: bool,
        covered_until: str | None,
        run_cutoff: str | None,
        item_cursor_kind: str | None = None,
        item_cursor_value: str | None = None,
        next_page: int | None = None,
        gap_reason: str | None = None,
        checkpoint: Mapping[str, Any] | None = None,
        expected_lease_owner: str | None = None,
        expected_lease_generation: int | None = None,
        expected_state_version: int | None = None,
        release_lease: bool = True,
        next_retry_at: str | None = None,
        error_code: str | None = None,
        failure_class: str | None = None,
        operator_action_required: bool = False,
        consumes_retry_budget: bool = True,
        project_parent_block: bool = True,
    ) -> dict[str, Any]:
        """Commit a discovery checkpoint, optionally under a fencing token.

        A worker that acquired a lease must provide all three expected values.
        The conditional update then acts as a compare-and-swap, so an expired
        worker cannot regress a newer cursor, gap, or completion state.
        """
        fenced = any(
            value is not None
            for value in (
                expected_lease_owner,
                expected_lease_generation,
                expected_state_version,
            )
        )
        if fenced and (
            not str(expected_lease_owner or "").strip()
            or expected_lease_generation is None
            or expected_state_version is None
        ):
            raise ValueError(
                "fenced discovery commit requires lease owner, generation, and state version"
            )
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            existing = conn.execute(
                """SELECT * FROM official_asset_discovery_state
                   WHERE source=? AND exchange=? AND category=? AND scope_key=?
                     AND config_fingerprint=?""",
                (
                    normalize_source(source),
                    exchange.upper(),
                    category,
                    scope_key,
                    config_fingerprint,
                ),
            ).fetchone()
            if (
                not fenced
                and existing is not None
                and int(existing["lease_generation"] or 0) > 0
            ):
                raise DiscoveryStateFenceError(
                    "discovery state update requires its current fencing token"
                )
            if fenced:
                if existing is None:
                    raise DiscoveryStateFenceError("discovery state disappeared")
                mismatches = []
                if existing["lease_owner"] != str(expected_lease_owner):
                    mismatches.append("lease_owner")
                if int(existing["lease_generation"] or 0) != int(
                    expected_lease_generation
                ):
                    mismatches.append("lease_generation")
                if int(existing["state_version"] or 0) != int(expected_state_version):
                    mismatches.append("state_version")
                if mismatches:
                    raise DiscoveryStateFenceError(
                        "discovery state fence mismatch: " + ",".join(mismatches)
                    )
            prior_covered = None if existing is None else existing["covered_until"]
            committed_covered = covered_until if is_complete else prior_covered
            if (
                prior_covered
                and committed_covered
                and committed_covered < prior_covered
            ):
                raise ValueError("covered_until cannot move backwards")
            key = (
                normalize_source(source),
                exchange.upper(),
                category,
                scope_key,
                config_fingerprint,
            )
            values = (
                item_cursor_kind,
                item_cursor_value,
                committed_covered,
                run_cutoff,
                next_page,
                status,
                int(is_complete),
                gap_reason,
                canonical_json(checkpoint or {}),
                next_retry_at,
                error_code,
                failure_class,
                int(operator_action_required),
                int(consumes_retry_budget),
                now,
            )
            if fenced:
                lease_owner = None if release_lease else str(expected_lease_owner)
                cursor = conn.execute(
                    """UPDATE official_asset_discovery_state
                       SET item_cursor_kind=?, item_cursor_value=?, covered_until=?,
                           run_cutoff=?, next_page=?, status=?, is_complete=?,
                           gap_reason=?, checkpoint_json=?, next_retry_at=?,
                           last_error_code=?, failure_class=?,
                           operator_action_required=?, consumes_retry_budget=?,
                           attempt=CASE WHEN ?=0 THEN MAX(attempt-1, 0) ELSE attempt END,
                           updated_at=?,
                           state_version=state_version+1,
                           lease_owner=?, lease_expires_at=?
                       WHERE source=? AND exchange=? AND category=? AND scope_key=?
                         AND config_fingerprint=? AND lease_owner=?
                         AND lease_generation=? AND state_version=?""",
                    (
                        *values[:-1],
                        int(consumes_retry_budget),
                        values[-1],
                        lease_owner,
                        None if release_lease else existing["lease_expires_at"],
                        *key,
                        str(expected_lease_owner),
                        int(expected_lease_generation),
                        int(expected_state_version),
                    ),
                )
                if cursor.rowcount != 1:
                    raise DiscoveryStateFenceError(
                        "discovery state fence lost during commit"
                    )
            else:
                conn.execute(
                    """
                    INSERT INTO official_asset_discovery_state(
                        source, exchange, category, scope_key, config_fingerprint,
                        schema_version,
                        item_cursor_kind, item_cursor_value, covered_until,
                        run_cutoff, next_page, status, is_complete, gap_reason,
                        checkpoint_json, next_retry_at, last_error_code,
                        failure_class, operator_action_required,
                        consumes_retry_budget, lease_owner, lease_expires_at,
                        lease_generation, state_version, created_at, updated_at
                    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 0, 1, ?, ?)
                    ON CONFLICT(source, exchange, category, scope_key, config_fingerprint)
                    DO UPDATE SET
                        item_cursor_kind=excluded.item_cursor_kind,
                        item_cursor_value=excluded.item_cursor_value,
                        covered_until=excluded.covered_until,
                        run_cutoff=excluded.run_cutoff,
                        next_page=excluded.next_page,
                        status=excluded.status,
                        is_complete=excluded.is_complete,
                        gap_reason=excluded.gap_reason,
                        checkpoint_json=excluded.checkpoint_json,
                        next_retry_at=excluded.next_retry_at,
                        last_error_code=excluded.last_error_code,
                        failure_class=excluded.failure_class,
                        operator_action_required=excluded.operator_action_required,
                        consumes_retry_budget=excluded.consumes_retry_budget,
                        attempt=CASE
                            WHEN excluded.consumes_retry_budget=0
                            THEN MAX(official_asset_discovery_state.attempt-1, 0)
                            ELSE official_asset_discovery_state.attempt
                        END,
                        state_version=official_asset_discovery_state.state_version+1,
                        updated_at=excluded.updated_at
                    """,
                    (*key, DISCOVERY_STATE_SCHEMA_VERSION, *values, now),
                )
            row = conn.execute(
                """SELECT * FROM official_asset_discovery_state
                   WHERE source=? AND exchange=? AND category=? AND scope_key=?
                     AND config_fingerprint=?""",
                (
                    normalize_source(source),
                    exchange.upper(),
                    category,
                    scope_key,
                    config_fingerprint,
                ),
            ).fetchone()
            current = _require_row(row)
            if (
                project_parent_block
                and current["operation_id"]
                and status in {"blocked", "exhausted"}
            ):
                parent_reason = (
                    "retry_exhausted" if status == "exhausted" else error_code
                ) or "operator_action_required"
                diagnostics = {
                    "retry_item_type": "discovery",
                    "source": normalize_source(source),
                    "exchange": exchange.upper(),
                    "scope_key": scope_key,
                    "retry_item_status": status,
                    "failure_class": failure_class,
                    "operator_action_required": bool(operator_action_required),
                }
                conn.execute(
                    """UPDATE official_asset_operations
                       SET status='blocked', reason_code=?, diagnostics_json=?,
                           next_retry_at=NULL, updated_at=?
                       WHERE operation_id=? AND status IN ('queued', 'running')""",
                    (
                        parent_reason,
                        canonical_json(diagnostics),
                        now,
                        current["operation_id"],
                    ),
                )
        return _decode_row(_require_row(row), json_fields=("checkpoint_json",))

    def get_discovery_state(
        self,
        *,
        source: str,
        exchange: str,
        category: str,
        scope_key: str,
        config_fingerprint: str,
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_discovery_state
                   WHERE source=? AND exchange=? AND category=? AND scope_key=?
                     AND config_fingerprint=?""",
                (
                    normalize_source(source),
                    exchange.upper(),
                    category,
                    scope_key,
                    config_fingerprint,
                ),
            ).fetchone()
        return (
            None if row is None else _decode_row(row, json_fields=("checkpoint_json",))
        )

    def list_discovery_states(
        self,
        *,
        category: str | None = None,
        scope_prefix: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if category:
            clauses.append("category=?")
            params.append(category)
        if scope_prefix:
            clauses.append("scope_key LIKE ?")
            params.append(f"{scope_prefix}%")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_discovery_state"
                + where
                + " ORDER BY updated_at, source, exchange, scope_key",
                tuple(params),
            ).fetchall()
        return [_decode_row(row, json_fields=("checkpoint_json",)) for row in rows]

    def enqueue_attachment_retry(
        self,
        *,
        attachment_id: str,
        source: str,
        operation_id: str | None = None,
        next_retry_at: str | None = None,
        error_code: str | None = None,
        observation_key: str | None = None,
        max_attempts: int = 4,
        failure_class: str | None = None,
        operator_action_required: bool = False,
        consumes_retry_budget: bool = True,
        reopen_reason: str | None = None,
        repair_actor: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        incoming_metadata = dict(metadata or {})
        incoming_observation = str(
            observation_key
            or incoming_metadata.get("observation_key")
            or incoming_metadata.get("candidate_id")
            or ""
        ).strip()
        allowed_reopen = {
            None,
            "new_observation",
            "due_retry",
            "due_repair",
            "audited_repair",
        }
        if reopen_reason not in allowed_reopen:
            raise ValueError("invalid attachment retry reopen reason")
        if reopen_reason == "audited_repair" and not str(repair_actor or "").strip():
            raise ValueError("audited attachment repair requires an actor")
        if int(max_attempts) < 1:
            raise ValueError("max_attempts must be positive")
        with self._repo.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
            if existing is not None:
                existing_observation = str(existing["observation_key"] or "")
                same_observation = existing_observation == incoming_observation
                new_observation = bool(incoming_observation and not same_observation)
                if new_observation:
                    reopen_reason = "new_observation"
                elif (
                    existing["status"]
                    in {"completed", "blocked", "exhausted", "operator_hold"}
                    and reopen_reason
                    not in {"new_observation", "due_repair", "audited_repair"}
                ) or (
                    existing["status"] in {"queued", "retryable", "running"}
                    and reopen_reason not in {"due_retry", "audited_repair"}
                ):
                    return _decode_row(existing, json_fields=("metadata_json",))
                if (
                    reopen_reason == "due_retry"
                    and existing["next_retry_at"]
                    and _iso_after(existing["next_retry_at"], now)
                ):
                    return _decode_row(existing, json_fields=("metadata_json",))
            attempt = (
                int(existing["attempt"] or 0)
                if existing is not None and reopen_reason == "due_retry"
                else 0
            )
            conn.execute(
                """INSERT INTO official_asset_attachment_retries(
                       attachment_id, source, operation_id, observation_key,
                       status, attempt, max_attempts, next_retry_at,
                       last_error_code, failure_class,
                       operator_action_required, consumes_retry_budget,
                       reopen_reason, reopened_at, repair_actor,
                       first_queued_at, metadata_json, updated_at
                   ) VALUES(?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(attachment_id) DO UPDATE SET
                       source=excluded.source,
                       operation_id=COALESCE(excluded.operation_id, operation_id),
                       observation_key=excluded.observation_key,
                       status='queued',
                       attempt=excluded.attempt,
                       max_attempts=excluded.max_attempts,
                       next_retry_at=excluded.next_retry_at,
                       last_error_code=excluded.last_error_code,
                       failure_class=excluded.failure_class,
                       operator_action_required=excluded.operator_action_required,
                       consumes_retry_budget=excluded.consumes_retry_budget,
                       reopen_reason=excluded.reopen_reason,
                       reopened_at=excluded.reopened_at,
                       repair_actor=excluded.repair_actor,
                       completed_at=NULL,
                       metadata_json=excluded.metadata_json,
                       updated_at=excluded.updated_at""",
                (
                    attachment_id,
                    normalize_source(source),
                    operation_id,
                    incoming_observation,
                    attempt,
                    int(max_attempts),
                    next_retry_at,
                    error_code,
                    failure_class,
                    int(operator_action_required),
                    int(consumes_retry_budget),
                    reopen_reason,
                    now if reopen_reason else None,
                    repair_actor,
                    now,
                    canonical_json(incoming_metadata),
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return _decode_row(_require_row(row), json_fields=("metadata_json",))

    def claim_attachment_retry(
        self, attachment_id: str, *, now: str | None = None
    ) -> dict[str, Any]:
        timestamp = now or utc_now_iso()
        exhausted = False
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
            current = _require_row(row)
            if current["status"] not in {"queued", "retryable"}:
                raise RuntimeError("attachment retry is not claimable")
            if current["next_retry_at"] and _iso_after(
                current["next_retry_at"], timestamp
            ):
                raise RuntimeError("attachment retry is not due")
            if int(current["attempt"]) >= int(current["max_attempts"]):
                conn.execute(
                    """UPDATE official_asset_attachment_retries
                       SET status='exhausted', next_retry_at=NULL,
                           operator_action_required=1, updated_at=?
                       WHERE attachment_id=?""",
                    (timestamp, attachment_id),
                )
                exhausted = True
            else:
                conn.execute(
                    """UPDATE official_asset_attachment_retries SET
                           status='running', attempt=attempt+1,
                           last_attempted_at=?, updated_at=?
                       WHERE attachment_id=?""",
                    (timestamp, timestamp, attachment_id),
                )
            updated = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        if exhausted:
            raise RuntimeError("attachment retry attempts are exhausted")
        return _decode_row(_require_row(updated), json_fields=("metadata_json",))

    def finish_attachment_retry(
        self,
        attachment_id: str,
        *,
        success: bool,
        retryable: bool = True,
        next_retry_at: str | None = None,
        error_code: str | None = None,
        failure_class: str | None = None,
        operator_action_required: bool = False,
        consumes_retry_budget: bool = True,
        max_attempts: int | None = None,
        project_parent_block: bool = True,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            current = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
            current = _require_row(current)
            limit = int(max_attempts or current["max_attempts"] or 1)
            attempt = int(current["attempt"])
            if not consumes_retry_budget and attempt > 0:
                attempt -= 1
            if success:
                status = "completed"
                next_retry_at = None
            elif failure_class == "transient" and attempt >= limit:
                status = "exhausted"
                next_retry_at = None
                operator_action_required = True
            elif operator_action_required or not retryable:
                status = "blocked"
                next_retry_at = None
            elif attempt >= limit:
                status = "exhausted"
                next_retry_at = None
                operator_action_required = True
            else:
                status = "queued"
            conn.execute(
                """UPDATE official_asset_attachment_retries SET
                       status=?, attempt=?, max_attempts=?, next_retry_at=?,
                       last_error_code=?, failure_class=?,
                       operator_action_required=?, consumes_retry_budget=?,
                       completed_at=CASE WHEN ? THEN ? ELSE completed_at END,
                       updated_at=? WHERE attachment_id=?""",
                (
                    status,
                    attempt,
                    limit,
                    next_retry_at,
                    error_code,
                    failure_class,
                    int(operator_action_required),
                    int(consumes_retry_budget),
                    int(success),
                    now,
                    now,
                    attachment_id,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
            if (
                project_parent_block
                and status in {"blocked", "exhausted"}
                and current["operation_id"]
            ):
                parent_reason = (
                    "retry_exhausted" if status == "exhausted" else error_code
                ) or "operator_action_required"
                diagnostics = {
                    "retry_item_type": "attachment",
                    "attachment_id": attachment_id,
                    "retry_item_status": status,
                    "failure_class": failure_class,
                    "operator_action_required": bool(operator_action_required),
                }
                conn.execute(
                    """UPDATE official_asset_operations
                       SET status='blocked', reason_code=?, diagnostics_json=?,
                           next_retry_at=NULL, updated_at=?
                       WHERE operation_id=? AND status IN ('queued', 'running')""",
                    (
                        parent_reason,
                        canonical_json(diagnostics),
                        now,
                        current["operation_id"],
                    ),
                )
        return _decode_row(_require_row(row), json_fields=("metadata_json",))

    def get_attachment_retry(self, attachment_id: str) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return None if row is None else _decode_row(row, json_fields=("metadata_json",))

    def list_attachment_retries(
        self, *, due_at: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        clauses = ["status IN ('queued', 'retryable', 'running')"]
        params: list[Any] = []
        if due_at is not None:
            clauses.append("(next_retry_at IS NULL OR next_retry_at<=?)")
            params.append(due_at)
        params.append(max(1, min(int(limit), 10000)))
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_attachment_retries WHERE "
                + " AND ".join(clauses)
                + " ORDER BY COALESCE(next_retry_at, first_queued_at), attachment_id LIMIT ?",
                tuple(params),
            ).fetchall()
        return [_decode_row(row, json_fields=("metadata_json",)) for row in rows]

    def complete_attachment_retries(self, attachment_ids: Iterable[str]) -> int:
        """Complete locally satisfied queue items in one transaction."""
        ids = tuple(dict.fromkeys(str(item) for item in attachment_ids if item))
        if not ids:
            return 0
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            before = conn.total_changes
            conn.executemany(
                """UPDATE official_asset_attachment_retries
                   SET status='completed', next_retry_at=NULL, completed_at=?,
                       updated_at=?
                   WHERE attachment_id=?
                     AND status IN ('queued', 'retryable')""",
                ((now, now, attachment_id) for attachment_id in ids),
            )
            return conn.total_changes - before

    def count_attachment_retries(self) -> int:
        """Return the current attachment queue depth."""
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT COUNT(*) AS count
                   FROM official_asset_attachment_retries
                   WHERE status IN ('queued', 'retryable', 'running')"""
            ).fetchone()
        return int(_require_row(row)["count"])

    def upsert_period_reconciliation(
        self,
        *,
        instrument_id: str,
        fiscal_year: int,
        status: str,
        next_retry_at: str | None = None,
        last_reconciled_at: str | None = None,
        checkpoint: Mapping[str, Any] | None = None,
        error_code: str | None = None,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """INSERT INTO official_asset_period_reconciliation(
                       instrument_id, fiscal_year, status, attempt, next_retry_at,
                       last_reconciled_at, checkpoint_json, last_error_code,
                       created_at, updated_at
                   ) VALUES(?, ?, ?, 0, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(instrument_id, fiscal_year) DO UPDATE SET
                       status=excluded.status,
                       next_retry_at=excluded.next_retry_at,
                       last_reconciled_at=excluded.last_reconciled_at,
                       checkpoint_json=excluded.checkpoint_json,
                       last_error_code=excluded.last_error_code,
                       updated_at=excluded.updated_at""",
                (
                    normalize_instrument_id(instrument_id),
                    int(fiscal_year),
                    str(status),
                    next_retry_at,
                    last_reconciled_at,
                    canonical_json(checkpoint or {}),
                    error_code,
                    now,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_period_reconciliation WHERE instrument_id=? AND fiscal_year=?",
                (normalize_instrument_id(instrument_id), int(fiscal_year)),
            ).fetchone()
        return _decode_row(_require_row(row), json_fields=("checkpoint_json",))

    def get_period_reconciliation(
        self, instrument_id: str, fiscal_year: int
    ) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_period_reconciliation WHERE instrument_id=? AND fiscal_year=?",
                (normalize_instrument_id(instrument_id), int(fiscal_year)),
            ).fetchone()
        return (
            None if row is None else _decode_row(row, json_fields=("checkpoint_json",))
        )

    def mark_period_reconciliation_attempt(
        self, instrument_id: str, fiscal_year: int
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """UPDATE official_asset_period_reconciliation
                   SET attempt=attempt+1, status='running', updated_at=?
                   WHERE instrument_id=? AND fiscal_year=?""",
                (now, normalize_instrument_id(instrument_id), int(fiscal_year)),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_period_reconciliation WHERE instrument_id=? AND fiscal_year=?",
                (normalize_instrument_id(instrument_id), int(fiscal_year)),
            ).fetchone()
        return _decode_row(_require_row(row), json_fields=("checkpoint_json",))

    def list_period_reconciliation(
        self, *, due_at: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        clauses = ["status IN ('queued', 'retryable', 'running')"]
        params: list[Any] = []
        if due_at is not None:
            clauses.append("(next_retry_at IS NULL OR next_retry_at<=?)")
            params.append(due_at)
        params.append(max(1, min(int(limit), 1000)))
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_period_reconciliation WHERE "
                + " AND ".join(clauses)
                + " ORDER BY COALESCE(last_reconciled_at, '1970-01-01'), fiscal_year, instrument_id LIMIT ?",
                tuple(params),
            ).fetchall()
        return [_decode_row(row, json_fields=("checkpoint_json",)) for row in rows]
