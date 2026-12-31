"""SQLite-backed work repository for company-profile stage state and identity hashing."""

from __future__ import annotations

import logging
import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import field
from datetime import datetime, timedelta
from pathlib import Path
from research.announcement_assets import EnsureRequest
from typing import Any
from utils.date_utils import get_shanghai_time

from .asset_registry import (
    AUTOMATIC_DOCUMENT_TYPES,
    CLAIMABLE_STATUSES,
    FORCE_REPLAYABLE_STATUSES,
    TERMINAL_STATUSES,
    WORK_SCHEMA_VERSION,
    WORK_STAGES,
    _canonical_json,
    _checkpoint_knowledge_cutoff,
    _checkpoint_matches_work_scope,
    _date_text,
    _frontier_sort_key,
    _normalize_bound_shared_asset,
    _normalized_optional_date,
    _rotated_checkpoint_path,
    _stable_hash,
    delete_owned_checkpoint_file,
    owned_checkpoint_path,
    project_bound_business_profile_source_asset,
)

logger = logging.getLogger("research.company_profile.work_infra")


class BusinessProfileWorkRepository:
    """Own idempotent work identities, leases, retries, and queue diagnostics."""

    def __init__(
        self,
        storage: Any,
        *,
        checkpoint_root: str | Path,
        shared_asset_access: Any | None = None,
    ):
        self.storage = storage
        self.checkpoint_root = Path(checkpoint_root)
        self.shared_asset_access = shared_asset_access

    def enqueue_latest_annual(
        self,
        *,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        document_versions: Mapping[str, str] | None = None,
        instrument_ids: Sequence[str] = (),
        start_date: str | None = None,
        end_date: str | None = None,
        max_attempts: int = 3,
        force: bool = False,
    ) -> dict[str, Any]:
        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        normalized_start = _date_text(start_date, "start_date") if start_date else None
        normalized_end = _date_text(end_date, "end_date") if end_date else None
        if normalized_start and normalized_end and normalized_start > normalized_end:
            raise ValueError(
                "business-profile backfill start_date must not exceed end_date"
            )
        rows = self._frontier_rows(
            knowledge_cutoff=cutoff,
            start_date=normalized_start,
            end_date=normalized_end,
            instrument_ids=instrument_ids,
            document_types=AUTOMATIC_DOCUMENT_TYPES,
        )
        latest: dict[str, Mapping[str, Any]] = {}
        for row in rows:
            instrument_id = str(row["instrument_id"])
            if instrument_id not in latest or _frontier_sort_key(
                row
            ) > _frontier_sort_key(latest[instrument_id]):
                latest[instrument_id] = row
        return self._enqueue_rows(
            tuple(latest.values()),
            policy="latest_annual_only",
            knowledge_cutoff=cutoff,
            processing_identity=processing_identity,
            max_attempts=max_attempts,
            force=force,
            supersede_older=True,
            document_versions=document_versions,
        )

    def preview_latest_annual(
        self,
        *,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Count latest-annual frontier rows without inserting work items."""

        cutoff = _date_text(knowledge_cutoff, "knowledge_cutoff")
        rows = self._frontier_rows(
            knowledge_cutoff=cutoff,
            start_date=None,
            end_date=None,
            instrument_ids=instrument_ids,
            document_types=AUTOMATIC_DOCUMENT_TYPES,
        )
        latest: dict[str, Mapping[str, Any]] = {}
        for row in rows:
            instrument_id = str(row["instrument_id"])
            if instrument_id not in latest or _frontier_sort_key(
                row
            ) > _frontier_sort_key(latest[instrument_id]):
                latest[instrument_id] = row
        return {
            "eligible": len(latest),
            "instrument_ids": sorted(latest),
            "frontier_ids": [
                str(latest[instrument_id]["frontier_id"])
                for instrument_id in sorted(latest)
            ],
            "knowledge_cutoff": cutoff,
            "inserted": 0,
        }

    def claim(
        self,
        stage: str,
        *,
        limit: int,
        lease_owner: str,
        lease_seconds: int,
        processing_identity_hash: str | tuple[str, ...] | None = None,
        include_work_ids: Sequence[str] | None = None,
        exclude_work_ids: Sequence[str] = (),
    ) -> tuple[dict[str, Any], ...]:
        normalized_stage = _stage(stage)
        now = get_shanghai_time()
        now_text = now.isoformat()
        lease_expires_at = (now + timedelta(seconds=max(1, lease_seconds))).isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            identity_clause, identity_params = _identity_filter(processing_identity_hash)
            included = (
                tuple(sorted({str(value) for value in include_work_ids if str(value)}))
                if include_work_ids is not None
                else None
            )
            inclusion_clause = (
                "AND work_id IN (" + ",".join("?" for _ in included) + ")"
                if included
                else "AND 0"
                if included is not None
                else ""
            )
            excluded = tuple(
                sorted({str(value) for value in exclude_work_ids if str(value)})
            )
            exclusion_clause = (
                "AND work_id NOT IN (" + ",".join("?" for _ in excluded) + ")"
                if excluded
                else ""
            )
            params: list[Any] = [normalized_stage, now_text, now_text]
            params.extend(identity_params)
            if included:
                params.extend(included)
            params.extend(excluded)
            params.append(max(1, int(limit)))
            rows = conn.execute(
                f"""
                SELECT * FROM business_profile_work_items
                WHERE stage = ?
                  AND (
                    (status IN ('pending', 'retry_due')
                     AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                    OR (status = 'running' AND lease_expires_at <= ?)
                  )
                  AND {identity_clause}
                  {inclusion_clause}
                  {exclusion_clause}
                ORDER BY report_period DESC, updated_at, created_at, work_id
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            work_ids = [str(row["work_id"]) for row in rows]
            if work_ids:
                placeholders = ",".join("?" for _ in work_ids)
                conn.execute(
                    "UPDATE business_profile_work_items "
                    "SET status = 'running', attempt_count = attempt_count + 1, "
                    "lease_owner = ?, lease_expires_at = ?, updated_at = ? "
                    f"WHERE work_id IN ({placeholders})",
                    (lease_owner, lease_expires_at, now_text, *work_ids),
                )
            conn.commit()
        claimed = []
        for row in rows:
            item = dict(row)
            item.update(
                {
                    "status": "running",
                    "attempt_count": int(item.get("attempt_count") or 0) + 1,
                    "lease_owner": lease_owner,
                    "lease_expires_at": lease_expires_at,
                    "updated_at": now_text,
                }
            )
            claimed.append(_decode_work_row(item))
        return tuple(claimed)

    def has_claimable(
        self,
        stage: str,
        *,
        processing_identity_hash: str | tuple[str, ...] | None = None,
        include_work_ids: Sequence[str] | None = None,
        exclude_work_ids: Sequence[str] = (),
    ) -> bool:
        """Probe queue availability without taking the SQLite writer."""

        normalized_stage = _stage(stage)
        now_text = get_shanghai_time().isoformat()
        identity_clause, identity_params = _identity_filter(processing_identity_hash)
        included = (
            tuple(sorted({str(value) for value in include_work_ids if str(value)}))
            if include_work_ids is not None
            else None
        )
        inclusion_clause = (
            "AND work_id IN (" + ",".join("?" for _ in included) + ")"
            if included
            else "AND 0"
            if included is not None
            else ""
        )
        excluded = tuple(
            sorted({str(value) for value in exclude_work_ids if str(value)})
        )
        exclusion_clause = (
            "AND work_id NOT IN (" + ",".join("?" for _ in excluded) + ")"
            if excluded
            else ""
        )
        params: list[Any] = [normalized_stage, now_text, now_text]
        params.extend(identity_params)
        if included:
            params.extend(included)
        params.extend(excluded)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                f"""
                SELECT 1 FROM business_profile_work_items
                WHERE stage = ?
                  AND (
                    (status IN ('pending', 'retry_due')
                     AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                    OR (status = 'running' AND lease_expires_at <= ?)
                  )
                  AND {identity_clause}
                  {inclusion_clause}
                  {exclusion_clause}
                LIMIT 1
                """,
                tuple(params),
            ).fetchone()
        return row is not None

    def renew_lease(
        self,
        work_id: str,
        *,
        lease_owner: str,
        lease_seconds: int,
    ) -> bool:
        """Extend an owned running lease without changing its attempt count."""

        now = get_shanghai_time()
        expires_at = (now + timedelta(seconds=max(1, int(lease_seconds)))).isoformat()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                "UPDATE business_profile_work_items "
                "SET lease_expires_at = ?, updated_at = ? "
                "WHERE work_id = ? AND status = 'running' AND lease_owner = ?",
                (expires_at, now.isoformat(), str(work_id), str(lease_owner)),
            )
            conn.commit()
        return int(cursor.rowcount or 0) == 1

    def acknowledge(
        self,
        work_id: str,
        *,
        lease_owner: str,
        result: Mapping[str, Any],
    ) -> None:
        item = self.get(work_id)
        stage = _stage(item["stage"])
        now = get_shanghai_time().isoformat()
        stage_index = WORK_STAGES.index(stage)
        completed = bool(result.get("finalize_work")) or (
            stage_index == len(WORK_STAGES) - 1
        )
        next_stage = stage if completed else WORK_STAGES[stage_index + 1]
        metadata = {
            **dict(item.get("metadata") or {}),
            "stage_results": {
                **dict((item.get("metadata") or {}).get("stage_results") or {}),
                stage: dict(result),
            },
        }
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET stage = ?, status = ?, next_attempt_at = NULL,
                    attempt_count = 0,
                    lease_owner = NULL, lease_expires_at = NULL, last_error = NULL,
                    metadata_json = ?, completed_at = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_stage,
                    "completed" if completed else "pending",
                    _canonical_json(metadata),
                    now if completed else None,
                    now,
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            raise RuntimeError(
                f"business-profile work acknowledgement conflict: {work_id}"
            )

    def fail(
        self,
        work_id: str,
        *,
        lease_owner: str,
        error: str,
        retryable: bool = True,
        initial_backoff_seconds: int = 300,
    ) -> str:
        item = self.get(work_id)
        attempts = int(item["attempt_count"])
        terminal = not retryable or attempts >= int(item["max_attempts"])
        now = get_shanghai_time()
        next_attempt = (
            None
            if terminal
            else (
                now
                + timedelta(
                    seconds=max(1, initial_backoff_seconds)
                    * (2 ** max(attempts - 1, 0))
                )
            ).isoformat()
        )
        status = "terminal_failure" if terminal else "retry_due"
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET status = ?, next_attempt_at = ?, lease_owner = NULL,
                    lease_expires_at = NULL, last_error = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    status,
                    next_attempt,
                    str(error)[:4000],
                    now.isoformat(),
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            return "lease_lost"
        return status

    def defer_configuration(
        self,
        work_id: str,
        *,
        lease_owner: str,
        reason: str,
        retry_after_seconds: int = 300,
    ) -> str:
        """Release a configuration-blocked lease without consuming an attempt."""

        now = get_shanghai_time()
        delay = int(retry_after_seconds)
        next_attempt_at = (
            now.isoformat()
            if delay <= 0
            else (now + timedelta(seconds=max(1, delay))).isoformat()
        )
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET status = 'retry_due',
                    attempt_count = CASE
                        WHEN attempt_count > 0 THEN attempt_count - 1 ELSE 0
                    END,
                    next_attempt_at = ?, lease_owner = NULL,
                    lease_expires_at = NULL, last_error = ?, updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_attempt_at,
                    str(reason)[:4000],
                    now.isoformat(),
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        return (
            "configuration_blocked" if int(cursor.rowcount or 0) == 1 else "lease_lost"
        )

    def finalize_machine_rework(
        self,
        work_id: str,
        *,
        lease_owner: str,
        reason: str,
        result: Mapping[str, Any],
    ) -> str:
        """Finalize a classified data-quality rejection without retry churn."""

        item = self.get(work_id)
        now = get_shanghai_time().isoformat()
        stage = _stage(item["stage"])
        metadata = {
            **dict(item.get("metadata") or {}),
            "stage_results": {
                **dict((item.get("metadata") or {}).get("stage_results") or {}),
                stage: dict(result),
            },
        }
        quality = dict(result.get("quality") or {})
        machine_rework_reasons = {
            str(key)
            for key, value in dict(quality.get("machine_rework_reasons") or {}).items()
            if int(value or 0) > 0
        }
        automated_rework_counts = {
            str(key): int(value or 0)
            for key, value in dict(
                (item.get("metadata") or {}).get("automated_rework_counts") or {}
            ).items()
        }
        context_retry_count = automated_rework_counts.get("context_incomplete", 0)
        context_retry_ready = (
            stage == "semantic"
            and machine_rework_reasons == {"context_incomplete"}
            and context_retry_count < 1
        )
        if context_retry_ready:
            automated_rework_counts["context_incomplete"] = context_retry_count + 1
            metadata["automated_rework_counts"] = automated_rework_counts
        replay_ready = (
            int(dict(result.get("metrics") or {}).get("unit_rule_auto_approved") or 0)
            > 0
        )
        status = (
            "retry_due" if replay_ready or context_retry_ready else "machine_rework"
        )
        next_stage = "parse" if context_retry_ready else stage
        reason_text = (
            "automatic_context_expansion_retry"
            if context_retry_ready
            else str(reason)[:4000]
        )
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            cursor = conn.execute(
                """
                UPDATE business_profile_work_items
                SET stage = ?, status = ?, next_attempt_at = NULL,
                    attempt_count = CASE
                        WHEN ? AND attempt_count > 0 THEN attempt_count - 1
                        ELSE attempt_count
                    END,
                    lease_owner = NULL, lease_expires_at = NULL,
                    last_error = ?, metadata_json = ?, completed_at = ?,
                    updated_at = ?
                WHERE work_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (
                    next_stage,
                    status,
                    int(replay_ready or context_retry_ready),
                    reason_text,
                    _canonical_json(metadata),
                    None if status == "retry_due" else now,
                    now,
                    work_id,
                    str(lease_owner),
                ),
            )
            conn.commit()
        if int(cursor.rowcount or 0) != 1:
            return "lease_lost"
        if replay_ready:
            return "artifact_replay_deferred"
        if context_retry_ready:
            return "context_reselect_deferred"
        return "machine_rework"

    def get(self, work_id: str) -> dict[str, Any]:
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            row = conn.execute(
                "SELECT * FROM business_profile_work_items WHERE work_id = ?",
                (str(work_id),),
            ).fetchone()
        if row is None:
            raise KeyError(f"business-profile work item not found: {work_id}")
        return _decode_work_row(row)

    def get_bound_source_asset(
        self,
        work: str | Mapping[str, Any],
    ) -> dict[str, Any] | None:
        """Return an integrity-verified shared asset matching the work identity."""

        item = self.get(work) if isinstance(work, str) else dict(work)
        bound_shared_asset = dict(
            (item.get("metadata") or {}).get("bound_shared_asset") or {}
        )
        if bound_shared_asset:
            binding = _normalize_bound_shared_asset(bound_shared_asset)
            identity_mismatches = [
                field
                for field, work_field in (
                    ("instrument_id", "instrument_id"),
                    ("source", "source"),
                    ("source_announcement_id", "announcement_id"),
                    ("report_period", "report_period"),
                )
                if str(binding[field]) != str(item.get(work_field) or "")
            ]
            if identity_mismatches:
                raise RuntimeError(
                    "business-profile work/shared-asset binding mismatch: "
                    + ",".join(identity_mismatches)
                )
            from research.announcement_assets import EnsureRequest

            try:
                content = self.shared_asset_access.exact_observation_handle(
                    EnsureRequest(
                        instrument_id=binding["instrument_id"],
                        source=binding["source"],
                        source_announcement_id=binding["source_announcement_id"],
                        attachment_id=binding["attachment_id"],
                        expected_content_hash=binding["content_hash"],
                        observation_version=binding["observation_version"],
                        allow_network=False,
                        knowledge_cutoff=(item.get("metadata") or {}).get(
                            "knowledge_cutoff"
                        ),
                    ),
                    authorized=True,
                )
            except (FileNotFoundError, KeyError, RuntimeError, ValueError):
                return None
            handle = content.get("file_handle")
            if handle is not None:
                handle.close()
            return {
                "schema_version": "business_profile_source_asset.v1",
                "source_file_id": f"shared-asset:{binding['asset_id']}",
                "source_asset_id": binding["asset_id"],
                "instrument_id": binding["instrument_id"],
                "report_period": binding["report_period"],
                "report_type": str(item.get("document_type") or ""),
                "filing_id": binding["source_announcement_id"],
                "source": binding["source"],
                "archive_path": str(content["path"]),
                "content_hash": binding["content_hash"],
                "content_length": content["content_length"],
                "published_at": binding.get("published_at"),
                "status": "verified",
                "integrity_status": "valid",
                "metadata": {
                    "shared_asset_id": binding["asset_id"],
                    "shared_attachment_id": binding["attachment_id"],
                    "shared_observation_version": binding["observation_version"],
                    "selector_kind": binding.get("selector_kind")
                    or "default_effective",
                },
            }
        report_period = str(item.get("report_period") or "")
        fiscal_year = int(report_period[:4]) if len(report_period) >= 4 else None
        if fiscal_year is None:
            return None
        asset = self.shared_asset_access.get_effective_asset(
            str(item.get("instrument_id") or ""),
            fiscal_year=fiscal_year,
            knowledge_cutoff=(item.get("metadata") or {}).get("knowledge_cutoff"),
        )
        if (
            asset is None
            or (
                (item.get("metadata") or {}).get("document_version") is not None
                and asset.get("content_hash") != item["metadata"]["document_version"]
            )
            or str(asset.get("source") or "")
            != str(item.get("source") or "").strip().lower()
            or str(asset.get("source_announcement_id") or "")
            != str(item.get("announcement_id") or "")
        ):
            return None
        return project_bound_business_profile_source_asset(
            self.shared_asset_access,
            asset,
            knowledge_cutoff=(item.get("metadata") or {}).get("knowledge_cutoff"),
        )

    def health(
        self,
        *,
        processing_identity_hash: str | tuple[str, ...] | None = None,
        instrument_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        now = get_shanghai_time().isoformat()
        clauses: list[str] = []
        params: list[Any] = []
        identity_clause, identity_params = _identity_filter(processing_identity_hash)
        if identity_clause:
            clauses.append(identity_clause)
            params.extend(identity_params)
        normalized_instruments = tuple(
            sorted({str(item).strip() for item in instrument_ids if str(item).strip()})
        )
        if normalized_instruments:
            placeholders = ",".join("?" for _ in normalized_instruments)
            clauses.append(f"instrument_id IN ({placeholders})")
            params.extend(normalized_instruments)
        where_clause = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                f"""
                SELECT stage, status, COUNT(*) AS row_count,
                       MIN(created_at) AS oldest_created_at
                FROM business_profile_work_items
                {where_clause}
                GROUP BY stage, status ORDER BY stage, status
                """,
                tuple(params),
            ).fetchall()
        now_value = get_shanghai_time()
        groups = []
        for row in rows:
            item = dict(row)
            oldest = str(item.get("oldest_created_at") or "")
            try:
                item["oldest_age_seconds"] = max(
                    0.0,
                    (now_value - datetime.fromisoformat(oldest)).total_seconds(),
                )
            except (TypeError, ValueError):
                item["oldest_age_seconds"] = None
            groups.append(item)
        return {
            "as_of": now,
            "total": sum(int(item["row_count"]) for item in groups),
            "running": sum(
                int(item["row_count"]) for item in groups if item["status"] == "running"
            ),
            "claimable": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] in CLAIMABLE_STATUSES
            ),
            "terminal": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "terminal_failure"
            ),
            "completed": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "completed"
            ),
            "machine_rework": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] == "machine_rework"
            ),
            "finalized": sum(
                int(item["row_count"])
                for item in groups
                if item["status"] in TERMINAL_STATUSES
            ),
            "groups": groups,
        }

    def _frontier_rows(
        self,
        *,
        knowledge_cutoff: str,
        start_date: str | None = None,
        end_date: str | None = None,
        instrument_ids: Sequence[str] = (),
        document_types: Sequence[str] = (),
    ) -> tuple[Mapping[str, Any], ...]:
        clauses = [
            "status <> 'superseded'",
            "published_at IS NOT NULL",
            "report_period IS NOT NULL",
            "substr(published_at, 1, 10) <= ?",
        ]
        params: list[Any] = [knowledge_cutoff]
        if start_date:
            clauses.append("substr(published_at, 1, 10) >= ?")
            params.append(_date_text(start_date, "start_date"))
        if end_date:
            clauses.append("substr(published_at, 1, 10) <= ?")
            params.append(_date_text(end_date, "end_date"))
        if instrument_ids:
            placeholders = ",".join("?" for _ in instrument_ids)
            clauses.append(f"instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        if document_types:
            placeholders = ",".join("?" for _ in document_types)
            clauses.append(f"document_type IN ({placeholders})")
            params.extend(document_types)
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            rows = conn.execute(
                "SELECT * FROM business_profile_announcement_frontier WHERE "
                + " AND ".join(clauses),
                tuple(params),
            ).fetchall()
        return tuple(dict(row) for row in rows)

    def _enqueue_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        policy: str,
        knowledge_cutoff: str,
        processing_identity: Mapping[str, Any],
        max_attempts: int,
        force: bool = False,
        supersede_older: bool,
        bound_shared_asset: Mapping[str, Any] | None = None,
        document_versions: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        base_identity_hash = _stable_hash(processing_identity)
        work_ids: list[str] = []
        replacement_requested = (
            str(processing_identity.get("result_policy") or "reuse").strip().lower()
            == "replace"
        )
        normalized_binding = (
            _normalize_bound_shared_asset(bound_shared_asset)
            if bound_shared_asset
            else None
        )
        now = get_shanghai_time().isoformat()
        inserted = reused = superseded = identity_superseded = reset = 0
        checkpoint_rotated = 0
        checkpoints_to_delete: set[Path] = set()
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            conn.execute("BEGIN IMMEDIATE")
            for row in rows:
                identity_hash = base_identity_hash
                document_version = None
                if document_versions is not None:
                    instrument_id = str(row["instrument_id"])
                    document_version = document_versions.get(instrument_id)
                    if not document_version or not document_version.strip():
                        raise ValueError(f"Missing planned document version for {instrument_id}")
                    identity_hash = versioned_work_identity_hash(
                        base_identity_hash, instrument_id, document_version
                    )
                work_id = (
                    "bp-work-"
                    + _stable_hash(
                        {
                            "frontier_id": row["frontier_id"],
                            "policy": policy,
                            "processing_identity_hash": identity_hash,
                            "bound_shared_asset": normalized_binding,
                        }
                    )[:24]
                )
                work_ids.append(work_id)
                checkpoint = self.checkpoint_root / f"{work_id}.json"
                existing = conn.execute(
                    "SELECT stage, status, lease_expires_at, metadata_json, "
                    "checkpoint_path "
                    "FROM business_profile_work_items WHERE work_id = ?",
                    (work_id,),
                ).fetchone()
                if existing is not None:
                    existing_status = str(existing["status"])
                    checkpoint_rotated_for_existing = False
                    try:
                        existing_metadata = json.loads(
                            existing["metadata_json"] or "{}"
                        )
                    except (TypeError, json.JSONDecodeError):
                        existing_metadata = {}
                    existing_metadata = (
                        dict(existing_metadata)
                        if isinstance(existing_metadata, Mapping)
                        else {}
                    )
                    if (
                        _normalized_optional_date(
                            existing_metadata.get("knowledge_cutoff")
                        )
                        is None
                    ):
                        existing_metadata["knowledge_cutoff"] = (
                            _checkpoint_knowledge_cutoff(
                                Path(str(existing["checkpoint_path"] or ""))
                            )
                            or knowledge_cutoff
                        )
                        conn.execute(
                            "UPDATE business_profile_work_items SET metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (_canonical_json(existing_metadata), now, work_id),
                        )
                    # A claimable item can outlive a cutoff or runtime identity
                    # change.  Do this check at enqueue time because the recovery
                    # sweep runs before discovery/enqueue and cannot see a stale
                    # checkpoint attached to a newly selected scope.
                    previous_checkpoint = Path(
                        str(existing["checkpoint_path"] or checkpoint)
                    )
                    checkpoint_is_claimable = (
                        existing_status in CLAIMABLE_STATUSES
                        or (
                            existing_status == "running"
                            and str(existing["lease_expires_at"] or "") <= now
                        )
                    )
                    if (
                        checkpoint_is_claimable
                        and previous_checkpoint.is_file()
                        and not _checkpoint_matches_work_scope(
                            previous_checkpoint,
                            instrument_id=str(row["instrument_id"]),
                            knowledge_cutoff=knowledge_cutoff,
                            processing_identity=processing_identity,
                        )
                    ):
                        replay_token = hashlib.sha256(
                            f"enqueue-stale:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            previous_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"stale-scope-{replay_token}",
                        )
                        invalidated_stage_results = existing_metadata.pop(
                            "stage_results", {}
                        )
                        history = list(existing_metadata.get("recovery_history") or [])
                        history.append(
                            {
                                "reason": "stale_scope_checkpoint_rotated_at_enqueue",
                                "recovered_at": now,
                                "from_stage": str(existing["stage"]),
                                "from_status": existing_status,
                                "from_checkpoint_path": str(previous_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                                "invalidated_stage_result_names": sorted(
                                    str(stage)
                                    for stage in dict(
                                        invalidated_stage_results
                                        if isinstance(
                                            invalidated_stage_results, Mapping
                                        )
                                        else {}
                                    )
                                ),
                            }
                        )
                        existing_metadata["recovery_history"] = history[-10:]
                        existing_metadata["knowledge_cutoff"] = knowledge_cutoff
                        existing_metadata["processing_identity"] = dict(
                            processing_identity
                        )
                        conn.execute(
                            "UPDATE business_profile_work_items SET stage = 'acquire', "
                            "status = 'pending', attempt_count = 0, next_attempt_at = NULL, "
                            "lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, "
                            "completed_at = NULL, checkpoint_path = ?, metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (
                                str(checkpoint),
                                _canonical_json(existing_metadata),
                                now,
                                work_id,
                            ),
                        )
                        reset += 1
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(previous_checkpoint)
                        checkpoint_rotated_for_existing = True
                        existing_status = "pending"
                    # Explicit replacement is a bounded, idempotent replay of the
                    # same work item.  It must rotate the checkpoint even when
                    # force=false, while retries of the rotated item continue to
                    # use the same replacement generation.
                    replay_requested = (
                        force or replacement_requested
                    ) and existing_status in FORCE_REPLAYABLE_STATUSES
                    if replay_requested and not checkpoint_rotated_for_existing:
                        invalidated_stage_results = existing_metadata.pop(
                            "stage_results", {}
                        )
                        previous_checkpoint = Path(
                            str(existing["checkpoint_path"] or checkpoint)
                        )
                        replay_token = hashlib.sha256(
                            f"replay:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            previous_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"force-replay-{replay_token}",
                        )
                        history = list(existing_metadata.get("recovery_history") or [])
                        history.append(
                            {
                                "reason": (
                                    "replace_replay_checkpoint_rotated"
                                    if replacement_requested
                                    else "force_replay_checkpoint_rotated"
                                ),
                                "recovered_at": now,
                                "from_stage": str(existing["stage"]),
                                "from_status": existing_status,
                                "from_checkpoint_path": str(previous_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                                "invalidated_stage_result_names": sorted(
                                    str(stage)
                                    for stage in dict(
                                        invalidated_stage_results
                                        if isinstance(
                                            invalidated_stage_results, Mapping
                                        )
                                        else {}
                                    )
                                ),
                            }
                        )
                        existing_metadata["recovery_history"] = history[-10:]
                        existing_metadata["knowledge_cutoff"] = knowledge_cutoff
                        existing_metadata["processing_identity"] = dict(
                            processing_identity
                        )
                        existing_metadata["reprocess_complete_coverage"] = True
                        if replacement_requested:
                            existing_metadata["replacement_generation"] = (
                                max(
                                    0,
                                    int(
                                        existing_metadata.get(
                                            "replacement_generation", 0
                                        )
                                        or 0
                                    ),
                                )
                                + 1
                            )
                        if normalized_binding is not None:
                            existing_metadata["bound_shared_asset"] = normalized_binding
                        conn.execute(
                            "UPDATE business_profile_work_items SET stage = 'acquire', "
                            "status = 'pending', attempt_count = 0, next_attempt_at = NULL, "
                            "max_attempts = ?, "
                            "lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, "
                            "completed_at = NULL, checkpoint_path = ?, metadata_json = ?, "
                            "updated_at = ? WHERE work_id = ?",
                            (
                                max(1, int(max_attempts)),
                                str(checkpoint),
                                _canonical_json(existing_metadata),
                                now,
                                work_id,
                            ),
                        )
                        reset += 1
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(previous_checkpoint)
                    elif not checkpoint_rotated_for_existing:
                        reused += 1
                else:
                    # The work row may have been deleted by lifecycle cleanup
                    # while its deterministic checkpoint file remained on disk.
                    # Never attach that orphaned execution state to a new row:
                    # semantic results are reused independently through receipts.
                    orphan_checkpoint = checkpoint if checkpoint.is_file() else None
                    if orphan_checkpoint is not None:
                        replay_token = hashlib.sha256(
                            f"enqueue-orphan:{work_id}:{now}".encode("utf-8")
                        ).hexdigest()[:12]
                        checkpoint = _rotated_checkpoint_path(
                            orphan_checkpoint,
                            checkpoint_root=self.checkpoint_root,
                            work_id=work_id,
                            token=f"orphan-{replay_token}",
                        )
                        checkpoint_rotated += 1
                        checkpoints_to_delete.add(orphan_checkpoint)
                    prior_completed_identity = conn.execute(
                        "SELECT 1 FROM business_profile_work_items "
                        "WHERE frontier_id = ? AND policy = ? "
                        "AND processing_identity_hash <> ? "
                        "AND status = 'completed' LIMIT 1",
                        (row["frontier_id"], policy, identity_hash),
                    ).fetchone()
                    metadata = {
                        "schema_version": WORK_SCHEMA_VERSION,
                        "title": row.get("title"),
                        "published_at": row.get("published_at"),
                        "knowledge_cutoff": knowledge_cutoff,
                        "processing_identity": dict(processing_identity),
                        "replacement_generation": 1 if replacement_requested else 0,
                        "reprocess_complete_coverage": bool(
                            force or prior_completed_identity is not None
                        ),
                    }
                    if document_version is not None:
                        metadata["document_version"] = document_version
                    if normalized_binding is not None:
                        metadata["bound_shared_asset"] = normalized_binding
                    if orphan_checkpoint is not None:
                        metadata["recovery_history"] = [
                            {
                                "reason": "orphan_checkpoint_rotated_at_enqueue",
                                "recovered_at": now,
                                "from_checkpoint_path": str(orphan_checkpoint),
                                "to_checkpoint_path": str(checkpoint),
                            }
                        ]
                    conn.execute(
                        """
                        INSERT INTO business_profile_work_items (
                            work_id, frontier_id, instrument_id, source,
                            announcement_id, report_period, document_type, policy,
                            processing_identity_hash, stage, status, attempt_count,
                            max_attempts, next_attempt_at, lease_owner, lease_expires_at,
                            checkpoint_path, last_error, metadata_json, completed_at,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'acquire', 'pending', 0,
                                  ?, NULL, NULL, NULL, ?, NULL, ?, NULL, ?, ?)
                        """,
                        (
                            work_id,
                            row["frontier_id"],
                            row["instrument_id"],
                            row["source"],
                            row["announcement_id"],
                            row["report_period"],
                            row["document_type"],
                            policy,
                            identity_hash,
                            max(1, int(max_attempts)),
                            str(checkpoint),
                            _canonical_json(metadata),
                            now,
                            now,
                        ),
                    )
                    inserted += 1
                cursor = conn.execute(
                    "UPDATE business_profile_work_items "
                    "SET status = 'superseded', next_attempt_at = NULL, "
                    "lease_owner = NULL, lease_expires_at = NULL, updated_at = ? "
                    "WHERE frontier_id = ? AND policy = ? AND work_id <> ? "
                    "AND processing_identity_hash <> ? "
                    "AND json_extract(metadata_json, '$.document_version') IS ? "
                    "AND (status IN ('pending', 'retry_due', 'machine_rework', 'terminal_failure') "
                    "OR (status = 'running' AND lease_expires_at <= ?))",
                    (
                        now,
                        row["frontier_id"],
                        policy,
                        work_id,
                        identity_hash,
                        document_version,
                        now,
                    ),
                )
                retired = int(cursor.rowcount or 0)
                identity_superseded += retired
                superseded += retired
                if supersede_older:
                    candidates = conn.execute(
                        """
                        SELECT work.work_id, frontier.report_period,
                               frontier.published_at, frontier.document_type,
                               frontier.frontier_id
                        FROM business_profile_work_items AS work
                        JOIN business_profile_announcement_frontier AS frontier
                          ON frontier.frontier_id = work.frontier_id
                        WHERE work.instrument_id = ? AND work.policy = ?
                          AND work.work_id <> ?
                          AND work.status IN (
                              'pending', 'retry_due', 'machine_rework',
                              'terminal_failure'
                          )
                        """,
                        (row["instrument_id"], policy, work_id),
                    ).fetchall()
                    obsolete_ids = [
                        str(item["work_id"])
                        for item in candidates
                        if _frontier_sort_key(dict(item)) < _frontier_sort_key(row)
                    ]
                    if obsolete_ids:
                        placeholders = ",".join("?" for _ in obsolete_ids)
                        cursor = conn.execute(
                            "UPDATE business_profile_work_items "
                            "SET status = 'superseded', updated_at = ? "
                            f"WHERE work_id IN ({placeholders})",
                            (now, *obsolete_ids),
                        )
                        superseded += int(cursor.rowcount or 0)
            conn.commit()
        checkpoint_cleanup = self._delete_unreferenced_checkpoints(
            checkpoints_to_delete
        )
        result: dict[str, Any] = {
            "eligible": len(rows),
            "inserted": inserted,
            "reused": reused,
            "reset": reset,
            "checkpoint_rotated": checkpoint_rotated,
            "checkpoint_deleted": checkpoint_cleanup["deleted"],
            "checkpoint_delete_failures": checkpoint_cleanup["failures"],
            "superseded": superseded,
            "identity_superseded": identity_superseded,
            "work_ids": work_ids,
        }
        return result

    def _delete_unreferenced_checkpoints(
        self, paths: Iterable[Path]
    ) -> dict[str, Any]:
        candidates = {
            candidate
            for path in paths
            for candidate in (
                owned_checkpoint_path(path, checkpoint_root=self.checkpoint_root),
            )
            if candidate is not None
        }
        if not candidates:
            return {"deleted": 0, "failures": []}
        with self.storage.get_connection() as conn:
            self.storage._apply_pragmas(conn)
            retained = {
                candidate
                for row in conn.execute(
                    "SELECT checkpoint_path FROM business_profile_work_items"
                ).fetchall()
                for candidate in (
                    owned_checkpoint_path(
                        str(row["checkpoint_path"] or ""),
                        checkpoint_root=self.checkpoint_root,
                    ),
                )
                if candidate is not None
            }
        deleted = 0
        failures: list[dict[str, str]] = []
        for path in sorted(candidates - retained, key=str):
            try:
                deleted += int(
                    delete_owned_checkpoint_file(
                        path, checkpoint_root=self.checkpoint_root
                    )
                )
            except (OSError, ValueError) as exc:
                failures.append(
                    {"path": str(path), "reason": f"{type(exc).__name__}:{exc}"}
                )
        if failures:
            logger.warning(
                "business-profile checkpoint cleanup incomplete failures=%s",
                failures,
            )
        return {"deleted": deleted, "failures": failures}

def versioned_work_identity_hash(
    processing_identity_hash: str,
    instrument_id: str,
    document_version: str,
    *,
    addendum_hashes: Sequence[str] = (),
) -> str:
    """Scope queue uniqueness to one planned report without changing the model policy."""
    normalized_addenda = sorted({str(h).strip() for h in addendum_hashes if str(h).strip()})
    payload: dict[str, Any] = {
        "processing_identity_hash": processing_identity_hash,
        "instrument_id": instrument_id,
        "document_version": document_version,
    }
    if normalized_addenda:
        payload["addendum_hashes_digest"] = _stable_hash(normalized_addenda)
    return _stable_hash(payload)

def _identity_filter(
    identity: str | tuple[str, ...] | None,
) -> tuple[str, tuple[str, ...]]:
    if identity is None:
        return "1", ()
    if isinstance(identity, str):
        return "processing_identity_hash = ?", (identity,)
    if not identity:
        return "0", ()
    placeholders = ",".join("?" for _ in identity)
    return f"processing_identity_hash IN ({placeholders})", identity

def _decode_work_row(row: Mapping[str, Any]) -> dict[str, Any]:
    item = dict(row)
    try:
        metadata = json.loads(item.pop("metadata_json") or "{}")
    except (TypeError, json.JSONDecodeError):
        metadata = {}
    item["metadata"] = metadata if isinstance(metadata, Mapping) else {}
    return item

def _stage(value: Any) -> str:
    normalized = str(value or "").strip().lower()
    if normalized not in WORK_STAGES:
        raise ValueError(f"unsupported business-profile work stage: {value}")
    return normalized
