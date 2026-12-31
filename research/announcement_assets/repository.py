"""SQLite repository for canonical official announcement assets."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from research.announcements import AnnouncementAttachment, AnnouncementRecord

from .models import (
    AssetAvailability,
    AssetOperation,
    AssetOperationSubscription,
    BatchOutcome,
    EffectiveAnnualReport,
    EffectiveAnnualReportDecision,
    EffectiveDecisionKind,
    EffectiveDecisionState,
    IntegrityStatus,
    OfficialAnnouncement,
    OfficialAnnouncementAttachment,
    OfficialAttachmentVersion,
    OfficialDocumentBlob,
    OperationStage,
    OperationStatus,
    ResultOrigin,
)
from .asset_store import AnnouncementAssetStore
from .delivery_audit_store import DeliveryAuditStore
from .discovery_retry_store import DiscoveryRetryStore
from .effective_report_store import _UPSERT_EFFECTIVE_SQL, EffectiveReportStore
from .readiness_queries import ReadinessQueries
from .request_queue_store import RequestQueueStore
from .schema_store import (
    ASSET_REQUEST_ACTIVE_TTL_SECONDS,
    ASSET_REQUEST_RETENTION_POLICY_VERSION,
    ASSET_REQUEST_TOMBSTONE_TTL_SECONDS,
    AnnouncementAssetSchemaStore,
    BootstrapRunIdentityError,
    CHANGE_EVENT_POLICY_VERSION,
    DiscoveryRetryBlockedError,
    DiscoveryRetryNotDueError,
    DiscoveryStateFenceError,
    IdempotencyConflictError,
    READ_LEASE_PIN_TYPE,
    _ALLOWED_OPERATION_TRANSITIONS,
    _CONFIRMED_MISSING_REQUIRED_SCOPE_FIELDS,
    _UNSET,
    _confirmed_missing_evidence_error,
    _decode_row,
    _iso_after,
    _json_load,
    _optional_int,
    _parse_iso_datetime,
    _require_effective,
    _require_row,
    _snapshot_at_not_after,
)


class AnnouncementAssetRepository:
    """Own shared-asset tables without mutating unrelated storage contracts."""

    def __init__(self, db_path: str | Path, *, timeout_seconds: float = 30.0) -> None:
        self.db_path = Path(db_path)
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self._read_connection_state = threading.local()
        self._schema_store = AnnouncementAssetSchemaStore(self)
        self._asset_store = AnnouncementAssetStore(self)
        self._effective_report_store = EffectiveReportStore(self)
        self._request_queue_store = RequestQueueStore(self)
        self._discovery_retry_store = DiscoveryRetryStore(self)
        self._delivery_audit_store = DeliveryAuditStore(self)
        self._readiness_queries = ReadinessQueries(self)

    def initialize_schema(self) -> None:
        return self._schema_store.initialize_schema()

    def schema_initialized(self) -> bool:
        return self._schema_store.schema_initialized()

    @staticmethod
    def _migrate_universe_census_contract(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_universe_census_contract(conn)

    @staticmethod
    def _migrate_attachment_version_temporal_columns(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_attachment_version_temporal_columns(conn)

    @staticmethod
    def _migrate_attachment_version_visibility(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_attachment_version_visibility(conn)

    @staticmethod
    def _migrate_effective_visibility_column(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_effective_visibility_column(conn)

    @staticmethod
    def _migrate_attachment_retry_columns(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_attachment_retry_columns(conn)

    @staticmethod
    def _add_missing_columns(conn: sqlite3.Connection, table: str, additions: Sequence[tuple[str, str]]) -> None:
        return AnnouncementAssetSchemaStore._add_missing_columns(conn, table, additions)

    @classmethod
    def _migrate_canonical_contract_columns(cls, conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_canonical_contract_columns(conn)

    @staticmethod
    def _migrate_effective_decision_history(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_effective_decision_history(conn)

    @staticmethod
    def _migrate_discovery_state_fencing(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_discovery_state_fencing(conn)

    @staticmethod
    def _migrate_operation_status_contract(conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_operation_status_contract(conn)

    @classmethod
    def _migrate_operation_lease_fencing(cls, conn: sqlite3.Connection) -> None:
        return AnnouncementAssetSchemaStore._migrate_operation_lease_fencing(conn)

    @contextmanager
    def connection(self) -> Generator[sqlite3.Connection, None, None]:
        with self._schema_store.connection() as conn:
            yield conn

    @contextmanager
    def read_connection_scope(self) -> Generator[None, None, None]:
        with self._schema_store.read_connection_scope():
            yield

    @contextmanager
    def transaction(self, *, immediate: bool=True) -> Generator[sqlite3.Connection, None, None]:
        with self._schema_store.transaction(immediate=immediate) as conn:
            yield conn

    def upsert_announcement(self, record: AnnouncementRecord, *, instrument_id: str | None=None, status: str='observed', observed_at: str | None=None) -> OfficialAnnouncement:
        return self._asset_store.upsert_announcement(record, instrument_id=instrument_id, status=status, observed_at=observed_at)

    def upsert_attachment(self, announcement_id: str, attachment: AnnouncementAttachment, *, observed_at: str | None=None) -> OfficialAnnouncementAttachment:
        return self._asset_store.upsert_attachment(announcement_id, attachment, observed_at=observed_at)

    def update_attachment_metadata(self, attachment_id: str, metadata: Mapping[str, object], *, updated_at: str | None=None) -> OfficialAnnouncementAttachment:
        return self._asset_store.update_attachment_metadata(attachment_id, metadata, updated_at=updated_at)

    def get_announcement(self, announcement_id: str) -> OfficialAnnouncement | None:
        return self._asset_store.get_announcement(announcement_id)

    def get_attachment(self, attachment_id: str) -> OfficialAnnouncementAttachment | None:
        return self._asset_store.get_attachment(attachment_id)

    def list_attachments(self, announcement_id: str) -> list[OfficialAnnouncementAttachment]:
        return self._asset_store.list_attachments(announcement_id)

    def list_candidate_rows(self, *, instrument_id: str | None=None, fiscal_year: int | None=None, source: str | None=None, source_announcement_id: str | None=None, attachment_ids: Iterable[str] | None=None, observation_cutoff: str | None=None, include_shadow: bool=False, prefer_content_observation: bool=False) -> list[dict[str, Any]]:
        return self._readiness_queries.list_candidate_rows(instrument_id=instrument_id, fiscal_year=fiscal_year, source=source, source_announcement_id=source_announcement_id, attachment_ids=attachment_ids, observation_cutoff=observation_cutoff, include_shadow=include_shadow, prefer_content_observation=prefer_content_observation)

    def list_annual_report_asset_records(self, *, document_family: str='annual_report', instrument_id: str | None=None, fiscal_year: int | None=None, source: str | None=None, source_announcement_id: str | None=None, integrity: str | None=None, acquisition_status: str | None=None, effective_state: str | None=None, asset_availability: str | None=None, limit: int=100, offset: int=0) -> list[dict[str, Any]]:
        return self._readiness_queries.list_annual_report_asset_records(document_family=document_family, instrument_id=instrument_id, fiscal_year=fiscal_year, source=source, source_announcement_id=source_announcement_id, integrity=integrity, acquisition_status=acquisition_status, effective_state=effective_state, asset_availability=asset_availability, limit=limit, offset=offset)

    def register_blob(self, blob: OfficialDocumentBlob) -> OfficialDocumentBlob:
        return self._asset_store.register_blob(blob)

    def get_blob(self, content_hash: str) -> OfficialDocumentBlob | None:
        return self._asset_store.get_blob(content_hash)

    def update_blob_integrity(self, content_hash: str, status: IntegrityStatus, *, verified_at: str | None=None) -> None:
        return self._asset_store.update_blob_integrity(content_hash, status, verified_at=verified_at)

    def add_attachment_version(self, version: OfficialAttachmentVersion) -> OfficialAttachmentVersion:
        return self._asset_store.add_attachment_version(version)

    def get_attachment_version(self, version_id: str) -> OfficialAttachmentVersion | None:
        return self._asset_store.get_attachment_version(version_id)

    def get_latest_attachment_version(self, attachment_id: str, *, include_shadow: bool=False) -> OfficialAttachmentVersion | None:
        return self._asset_store.get_latest_attachment_version(attachment_id, include_shadow=include_shadow)

    def get_latest_valid_attachment_version(self, attachment_id: str, *, include_shadow: bool=False) -> OfficialAttachmentVersion | None:
        return self._asset_store.get_latest_valid_attachment_version(attachment_id, include_shadow=include_shadow)

    def acquire_attachment_lease(self, attachment_id: str, *, lease_owner: str, lease_expires_at: str, now: str | None=None) -> bool:
        return self._asset_store.acquire_attachment_lease(attachment_id, lease_owner=lease_owner, lease_expires_at=lease_expires_at, now=now)

    def heartbeat_attachment_lease(self, attachment_id: str, *, lease_owner: str, lease_generation: int, lease_expires_at: str, now: str | None=None) -> bool:
        return self._asset_store.heartbeat_attachment_lease(attachment_id, lease_owner=lease_owner, lease_generation=lease_generation, lease_expires_at=lease_expires_at, now=now)

    def release_attachment_lease(self, attachment_id: str, *, lease_owner: str, lease_generation: int) -> bool:
        return self._asset_store.release_attachment_lease(attachment_id, lease_owner=lease_owner, lease_generation=lease_generation)

    def get_attachment_lease(self, attachment_id: str) -> dict[str, Any] | None:
        return self._asset_store.get_attachment_lease(attachment_id)

    def artifact_lease_is_active(self, metadata: Mapping[str, Any], *, now: str | None=None, safety_grace_seconds: int=0) -> bool:
        return self._asset_store.artifact_lease_is_active(metadata, now=now, safety_grace_seconds=safety_grace_seconds)

    def upsert_effective_report(self, report: EffectiveAnnualReport) -> EffectiveAnnualReport:
        return self._effective_report_store.upsert_effective_report(report)

    def activate_effective_report(self, report: EffectiveAnnualReport, *, expected_current_asset_id: str | None | object=_UNSET) -> tuple[EffectiveAnnualReport | None, str | None, bool]:
        return self._effective_report_store.activate_effective_report(report, expected_current_asset_id=expected_current_asset_id)

    def withdraw_effective_report_without_replacement(self, instrument_id: str, fiscal_year: int, *, expected_current_asset_id: str, classifier_version: str, decision_policy_version: str, decision_reasons: Sequence[str], decision_evidence: Mapping[str, Any], activated_at: str | None=None) -> tuple[str | None, bool]:
        return self._effective_report_store.withdraw_effective_report_without_replacement(instrument_id, fiscal_year, expected_current_asset_id=expected_current_asset_id, classifier_version=classifier_version, decision_policy_version=decision_policy_version, decision_reasons=decision_reasons, decision_evidence=decision_evidence, activated_at=activated_at)

    def list_effective_decisions(self, *, instrument_id: str | None=None, fiscal_year: int | None=None) -> list[EffectiveAnnualReportDecision]:
        return self._effective_report_store.list_effective_decisions(instrument_id=instrument_id, fiscal_year=fiscal_year)

    def get_effective_decision(self, decision_id: str) -> EffectiveAnnualReportDecision | None:
        return self._effective_report_store.get_effective_decision(decision_id)

    def get_effective_report(self, instrument_id: str, fiscal_year: int | None=None, *, document_family: str='annual_report', knowledge_cutoff: str | None=None, include_shadow: bool=False) -> EffectiveAnnualReport | None:
        return self._effective_report_store.get_effective_report(instrument_id, fiscal_year, document_family=document_family, knowledge_cutoff=knowledge_cutoff, include_shadow=include_shadow)

    def get_effective_report_by_asset_id(self, asset_id: str, *, include_shadow: bool=False) -> EffectiveAnnualReport | None:
        return self._effective_report_store.get_effective_report_by_asset_id(asset_id, include_shadow=include_shadow)

    def list_effective_reports(self, *, instrument_id: str | None=None, document_family: str='annual_report', source: str | None=None, availability: AssetAvailability | None=None, include_shadow: bool=False, limit: int=100, offset: int=0) -> list[EffectiveAnnualReport]:
        return self._effective_report_store.list_effective_reports(instrument_id=instrument_id, document_family=document_family, source=source, availability=availability, include_shadow=include_shadow, limit=limit, offset=offset)

    def mark_effective_content_invalid(self, asset_id: str, *, integrity_status: IntegrityStatus, reason: str) -> EffectiveAnnualReport:
        return self._effective_report_store.mark_effective_content_invalid(asset_id, integrity_status=integrity_status, reason=reason)

    def mark_content_hash_invalid(self, content_hash: str, *, integrity_status: IntegrityStatus, reason: str) -> tuple[EffectiveAnnualReport, ...]:
        return self._effective_report_store.mark_content_hash_invalid(content_hash, integrity_status=integrity_status, reason=reason)

    @staticmethod
    def _mark_content_hash_invalid_conn(conn: sqlite3.Connection, *, content_hash: str, integrity_status: IntegrityStatus, reason: str, now: str) -> None:
        return EffectiveReportStore._mark_content_hash_invalid_conn(conn, content_hash=content_hash, integrity_status=integrity_status, reason=reason, now=now)

    def create_or_reuse_operation(self, *, operation_type: str, idempotency_key: str, scope: Mapping[str, Any], policy_version: str, owner: str | None=None, stage: OperationStage | None=None) -> tuple[AssetOperation, bool]:
        return self._request_queue_store.create_or_reuse_operation(operation_type=operation_type, idempotency_key=idempotency_key, scope=scope, policy_version=policy_version, owner=owner, stage=stage)

    def create_or_reuse_asset_request(self, *, operation_type: str, operation_idempotency_key: str, scope: Mapping[str, Any], policy_version: str, principal: str, request_idempotency_key: str, request_fingerprint: str, consumer: str | None=None, stage: OperationStage | None=None, metadata: Mapping[str, Any] | None=None, authorized_projection: Mapping[str, Any] | None=None, consumer_continuation_id: str | None=None, expires_at: str | None=None, retention_policy_version: str=ASSET_REQUEST_RETENTION_POLICY_VERSION) -> tuple[AssetOperationSubscription, AssetOperation, bool, bool]:
        return self._request_queue_store.create_or_reuse_asset_request(operation_type=operation_type, operation_idempotency_key=operation_idempotency_key, scope=scope, policy_version=policy_version, principal=principal, request_idempotency_key=request_idempotency_key, request_fingerprint=request_fingerprint, consumer=consumer, stage=stage, metadata=metadata, authorized_projection=authorized_projection, consumer_continuation_id=consumer_continuation_id, expires_at=expires_at, retention_policy_version=retention_policy_version)

    @staticmethod
    def _assert_operation_reuse_compatible(row: sqlite3.Row, *, operation_type: str, scope: Mapping[str, Any], policy_version: str, idempotency_key: str) -> None:
        return RequestQueueStore._assert_operation_reuse_compatible(row, operation_type=operation_type, scope=scope, policy_version=policy_version, idempotency_key=idempotency_key)

    def get_asset_request(self, asset_request_id: str, *, principal: str | None=None) -> AssetOperationSubscription | None:
        return self._request_queue_store.get_asset_request(asset_request_id, principal=principal)

    def cancel_asset_request(self, asset_request_id: str, *, principal: str) -> AssetOperationSubscription:
        return self._request_queue_store.cancel_asset_request(asset_request_id, principal=principal)

    def expire_asset_request(self, asset_request_id: str, *, principal: str, tombstone_until: str) -> AssetOperationSubscription:
        return self._request_queue_store.expire_asset_request(asset_request_id, principal=principal, tombstone_until=tombstone_until)

    def list_asset_requests(self, *, operation_id: str | None=None, principal: str | None=None, active_only: bool=False) -> list[AssetOperationSubscription]:
        return self._request_queue_store.list_asset_requests(operation_id=operation_id, principal=principal, active_only=active_only)

    def get_operation(self, operation_id: str) -> AssetOperation | None:
        return self._request_queue_store.get_operation(operation_id)

    def list_operations(self, *, operation_type: str | None=None, status: OperationStatus | None=None, limit: int=100) -> list[AssetOperation]:
        return self._request_queue_store.list_operations(operation_type=operation_type, status=status, limit=limit)

    def request_operation_stop(self, operation_id: str, *, principal: str) -> AssetOperation:
        return self._request_queue_store.request_operation_stop(operation_id, principal=principal)

    def operation_stop_requested(self, operation_id: str) -> bool:
        return self._request_queue_store.operation_stop_requested(operation_id)

    def resume_operation(self, operation_id: str, *, principal: str) -> AssetOperation:
        return self._request_queue_store.resume_operation(operation_id, principal=principal)

    def heartbeat_operation(self, operation_id: str, *, lease_owner: str, lease_generation: int, lease_expires_at: str, progress: Mapping[str, Any] | None=None) -> AssetOperation:
        return self._request_queue_store.heartbeat_operation(operation_id, lease_owner=lease_owner, lease_generation=lease_generation, lease_expires_at=lease_expires_at, progress=progress)

    def claim_operation(self, operation_id: str, *, lease_owner: str, lease_expires_at: str, stage: OperationStage | None=None) -> AssetOperation:
        return self._request_queue_store.claim_operation(operation_id, lease_owner=lease_owner, lease_expires_at=lease_expires_at, stage=stage)

    def transition_operation(self, operation_id: str, status: OperationStatus, *, stage: OperationStage | None=None, outcome: BatchOutcome | None=None, progress: Mapping[str, Any] | None=None, result_asset_id: str | None=None, result_origin: ResultOrigin | None=None, reason_code: str | None=None, diagnostics: Mapping[str, Any] | None=None, next_retry_at: str | None=None, expected_lease_owner: str | None=None, expected_lease_generation: int | None=None) -> AssetOperation:
        return self._request_queue_store.transition_operation(operation_id, status, stage=stage, outcome=outcome, progress=progress, result_asset_id=result_asset_id, result_origin=result_origin, reason_code=reason_code, diagnostics=diagnostics, next_retry_at=next_retry_at, expected_lease_owner=expected_lease_owner, expected_lease_generation=expected_lease_generation)

    def append_change_event(self, *, event_key: str, event_type: str, instrument_id: str, fiscal_year: int, asset_id: str | None, predecessor_asset_id: str | None, content_hash: str | None, trigger_origin: str, dispatch_policy_version: str, payload: Mapping[str, Any] | None=None) -> int:
        return self._delivery_audit_store.append_change_event(event_key=event_key, event_type=event_type, instrument_id=instrument_id, fiscal_year=fiscal_year, asset_id=asset_id, predecessor_asset_id=predecessor_asset_id, content_hash=content_hash, trigger_origin=trigger_origin, dispatch_policy_version=dispatch_policy_version, payload=payload)

    def list_change_events(self, *, after_event_id: int=0, limit: int=100) -> list[dict[str, Any]]:
        return self._delivery_audit_store.list_change_events(after_event_id=after_event_id, limit=limit)

    def acquire_read_lease(self, *, blob_hash: str, owner: str, ttl_seconds: int, metadata: Mapping[str, Any] | None=None) -> dict[str, Any]:
        return self._asset_store.acquire_read_lease(blob_hash=blob_hash, owner=owner, ttl_seconds=ttl_seconds, metadata=metadata)

    def heartbeat_read_lease(self, lease_id: str, *, owner: str, expected_generation: int, ttl_seconds: int) -> dict[str, Any] | None:
        return self._asset_store.heartbeat_read_lease(lease_id, owner=owner, expected_generation=expected_generation, ttl_seconds=ttl_seconds)

    def release_read_lease(self, lease_id: str, *, owner: str, expected_generation: int, retain_audit: bool=False) -> bool:
        return self._asset_store.release_read_lease(lease_id, owner=owner, expected_generation=expected_generation, retain_audit=retain_audit)

    def get_read_lease(self, lease_id: str) -> dict[str, Any] | None:
        return self._asset_store.get_read_lease(lease_id)

    def get_asset_content_lifecycle_state(self, asset_id: str) -> str | None:
        return self._asset_store.get_asset_content_lifecycle_state(asset_id)

    def claim_discovery_state(self, *, source: str, exchange: str, category: str, scope_key: str, config_fingerprint: str, lease_owner: str, lease_expires_at: str, now: str | None=None, operation_id: str | None=None, observation_key: str | None=None, max_attempts: int=4, reopen_reason: str | None=None, repair_actor: str | None=None) -> dict[str, Any]:
        return self._discovery_retry_store.claim_discovery_state(source=source, exchange=exchange, category=category, scope_key=scope_key, config_fingerprint=config_fingerprint, lease_owner=lease_owner, lease_expires_at=lease_expires_at, now=now, operation_id=operation_id, observation_key=observation_key, max_attempts=max_attempts, reopen_reason=reopen_reason, repair_actor=repair_actor)

    def upsert_discovery_state(self, *, source: str, exchange: str, category: str, scope_key: str, config_fingerprint: str, status: str, is_complete: bool, covered_until: str | None, run_cutoff: str | None, item_cursor_kind: str | None=None, item_cursor_value: str | None=None, next_page: int | None=None, gap_reason: str | None=None, checkpoint: Mapping[str, Any] | None=None, expected_lease_owner: str | None=None, expected_lease_generation: int | None=None, expected_state_version: int | None=None, release_lease: bool=True, next_retry_at: str | None=None, error_code: str | None=None, failure_class: str | None=None, operator_action_required: bool=False, consumes_retry_budget: bool=True, project_parent_block: bool=True) -> dict[str, Any]:
        return self._discovery_retry_store.upsert_discovery_state(source=source, exchange=exchange, category=category, scope_key=scope_key, config_fingerprint=config_fingerprint, status=status, is_complete=is_complete, covered_until=covered_until, run_cutoff=run_cutoff, item_cursor_kind=item_cursor_kind, item_cursor_value=item_cursor_value, next_page=next_page, gap_reason=gap_reason, checkpoint=checkpoint, expected_lease_owner=expected_lease_owner, expected_lease_generation=expected_lease_generation, expected_state_version=expected_state_version, release_lease=release_lease, next_retry_at=next_retry_at, error_code=error_code, failure_class=failure_class, operator_action_required=operator_action_required, consumes_retry_budget=consumes_retry_budget, project_parent_block=project_parent_block)

    def get_discovery_state(self, *, source: str, exchange: str, category: str, scope_key: str, config_fingerprint: str) -> dict[str, Any] | None:
        return self._discovery_retry_store.get_discovery_state(source=source, exchange=exchange, category=category, scope_key=scope_key, config_fingerprint=config_fingerprint)

    def list_discovery_states(self, *, category: str | None=None, scope_prefix: str | None=None) -> list[dict[str, Any]]:
        return self._discovery_retry_store.list_discovery_states(category=category, scope_prefix=scope_prefix)

    def enqueue_attachment_retry(self, *, attachment_id: str, source: str, operation_id: str | None=None, next_retry_at: str | None=None, error_code: str | None=None, observation_key: str | None=None, max_attempts: int=4, failure_class: str | None=None, operator_action_required: bool=False, consumes_retry_budget: bool=True, reopen_reason: str | None=None, repair_actor: str | None=None, metadata: Mapping[str, Any] | None=None) -> dict[str, Any]:
        return self._discovery_retry_store.enqueue_attachment_retry(attachment_id=attachment_id, source=source, operation_id=operation_id, next_retry_at=next_retry_at, error_code=error_code, observation_key=observation_key, max_attempts=max_attempts, failure_class=failure_class, operator_action_required=operator_action_required, consumes_retry_budget=consumes_retry_budget, reopen_reason=reopen_reason, repair_actor=repair_actor, metadata=metadata)

    def claim_attachment_retry(self, attachment_id: str, *, now: str | None=None) -> dict[str, Any]:
        return self._discovery_retry_store.claim_attachment_retry(attachment_id, now=now)

    def finish_attachment_retry(self, attachment_id: str, *, success: bool, retryable: bool=True, next_retry_at: str | None=None, error_code: str | None=None, failure_class: str | None=None, operator_action_required: bool=False, consumes_retry_budget: bool=True, max_attempts: int | None=None, project_parent_block: bool=True) -> dict[str, Any]:
        return self._discovery_retry_store.finish_attachment_retry(attachment_id, success=success, retryable=retryable, next_retry_at=next_retry_at, error_code=error_code, failure_class=failure_class, operator_action_required=operator_action_required, consumes_retry_budget=consumes_retry_budget, max_attempts=max_attempts, project_parent_block=project_parent_block)

    def get_attachment_retry(self, attachment_id: str) -> dict[str, Any] | None:
        return self._discovery_retry_store.get_attachment_retry(attachment_id)

    def list_attachment_retries(self, *, due_at: str | None=None, limit: int=100) -> list[dict[str, Any]]:
        return self._discovery_retry_store.list_attachment_retries(due_at=due_at, limit=limit)

    def complete_attachment_retries(self, attachment_ids: Iterable[str]) -> int:
        return self._discovery_retry_store.complete_attachment_retries(attachment_ids)

    def count_attachment_retries(self) -> int:
        return self._discovery_retry_store.count_attachment_retries()

    def upsert_period_reconciliation(self, *, instrument_id: str, fiscal_year: int, status: str, next_retry_at: str | None=None, last_reconciled_at: str | None=None, checkpoint: Mapping[str, Any] | None=None, error_code: str | None=None) -> dict[str, Any]:
        return self._discovery_retry_store.upsert_period_reconciliation(instrument_id=instrument_id, fiscal_year=fiscal_year, status=status, next_retry_at=next_retry_at, last_reconciled_at=last_reconciled_at, checkpoint=checkpoint, error_code=error_code)

    def get_period_reconciliation(self, instrument_id: str, fiscal_year: int) -> dict[str, Any] | None:
        return self._discovery_retry_store.get_period_reconciliation(instrument_id, fiscal_year)

    def mark_period_reconciliation_attempt(self, instrument_id: str, fiscal_year: int) -> dict[str, Any]:
        return self._discovery_retry_store.mark_period_reconciliation_attempt(instrument_id, fiscal_year)

    def list_period_reconciliation(self, *, due_at: str | None=None, limit: int=100) -> list[dict[str, Any]]:
        return self._discovery_retry_store.list_period_reconciliation(due_at=due_at, limit=limit)

    def append_job_command_audit(self, *, operation_id: str | None, command: str, principal: str, effective_permission: str, trigger_kind: str, config_version: str, request_fingerprint: str, payload: Mapping[str, Any] | None=None) -> int:
        return self._delivery_audit_store.append_job_command_audit(operation_id=operation_id, command=command, principal=principal, effective_permission=effective_permission, trigger_kind=trigger_kind, config_version=config_version, request_fingerprint=request_fingerprint, payload=payload)

    def list_job_command_audit(self, *, operation_id: str | None=None, limit: int=100) -> list[dict[str, Any]]:
        return self._delivery_audit_store.list_job_command_audit(operation_id=operation_id, limit=limit)

    def persist_operational_report(self, *, report_kind: str, schema_version: str, config_fingerprint: str, status: str, generated_at: str, payload: Mapping[str, Any], operation_id: str | None=None, scope_key: str='global', report_id: str | None=None) -> dict[str, Any]:
        return self._delivery_audit_store.persist_operational_report(report_kind=report_kind, schema_version=schema_version, config_fingerprint=config_fingerprint, status=status, generated_at=generated_at, payload=payload, operation_id=operation_id, scope_key=scope_key, report_id=report_id)

    def list_operational_reports(self, *, report_kind: str | None=None, scope_key: str | None=None, operation_id: str | None=None, limit: int=30) -> list[dict[str, Any]]:
        return self._delivery_audit_store.list_operational_reports(report_kind=report_kind, scope_key=scope_key, operation_id=operation_id, limit=limit)

    def upsert_universe_snapshot(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        return self._delivery_audit_store.upsert_universe_snapshot(snapshot)

    def get_universe_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        return self._readiness_queries.get_universe_snapshot(snapshot_id)

    def upsert_listed_security_census_snapshot(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        return self._delivery_audit_store.upsert_listed_security_census_snapshot(snapshot)

    def get_listed_security_census_snapshot(self, census_snapshot_id: str) -> dict[str, Any] | None:
        return self._readiness_queries.get_listed_security_census_snapshot(census_snapshot_id)

    def get_latest_complete_listed_security_census_snapshot(self) -> dict[str, Any] | None:
        return self._readiness_queries.get_latest_complete_listed_security_census_snapshot()

    def get_latest_complete_universe_snapshot(self) -> dict[str, Any] | None:
        return self._readiness_queries.get_latest_complete_universe_snapshot()

    def get_complete_universe_snapshot_as_of(self, as_of: str) -> dict[str, Any] | None:
        return self._readiness_queries.get_complete_universe_snapshot_as_of(as_of)

    def get_latest_full_market_universe_snapshot(self) -> dict[str, Any] | None:
        return self._readiness_queries.get_latest_full_market_universe_snapshot()

    def get_full_market_universe_snapshot_as_of(self, as_of: str) -> dict[str, Any] | None:
        return self._readiness_queries.get_full_market_universe_snapshot_as_of(as_of)

    def _select_complete_universe_snapshot(self, *, as_of: str | None) -> dict[str, Any] | None:
        return self._readiness_queries._select_complete_universe_snapshot(as_of=as_of)

    def _select_full_market_universe_snapshot(self, *, as_of: str | None) -> dict[str, Any] | None:
        return self._readiness_queries._select_full_market_universe_snapshot(as_of=as_of)

    def create_or_resume_bootstrap_run(self, *, operation_id: str, universe_snapshot_id: str, scope: Mapping[str, Any], as_of: str, evidence_visibility_cutoff: str, query_fingerprint: str) -> tuple[dict[str, Any], bool]:
        return self._delivery_audit_store.create_or_resume_bootstrap_run(operation_id=operation_id, universe_snapshot_id=universe_snapshot_id, scope=scope, as_of=as_of, evidence_visibility_cutoff=evidence_visibility_cutoff, query_fingerprint=query_fingerprint)

    def get_bootstrap_run(self, operation_id: str) -> dict[str, Any] | None:
        return self._delivery_audit_store.get_bootstrap_run(operation_id)

    def update_bootstrap_run(self, operation_id: str, *, status: str | None=None, checkpoint: Mapping[str, Any] | None=None, expected_query_fingerprint: str | None=None) -> dict[str, Any]:
        return self._delivery_audit_store.update_bootstrap_run(operation_id, status=status, checkpoint=checkpoint, expected_query_fingerprint=expected_query_fingerprint)

    def upsert_asset_coverage(self, *, universe_snapshot_id: str, instrument_id: str, status: str, as_of: str, fiscal_year: int | None=None, expected_fiscal_year: int | None=None, earliest_search_year: int | None=None, evidence_expires_at: str | None=None, last_reconciled_at: str | None=None, retry_at: str | None=None, evidence: Mapping[str, Any] | None=None) -> dict[str, Any]:
        return self._delivery_audit_store.upsert_asset_coverage(universe_snapshot_id=universe_snapshot_id, instrument_id=instrument_id, status=status, as_of=as_of, fiscal_year=fiscal_year, expected_fiscal_year=expected_fiscal_year, earliest_search_year=earliest_search_year, evidence_expires_at=evidence_expires_at, last_reconciled_at=last_reconciled_at, retry_at=retry_at, evidence=evidence)

    def list_asset_coverage(self, universe_snapshot_id: str, *, instrument_ids: Iterable[str] | None=None, now: str | None=None, fingerprints: Mapping[str, str] | None=None) -> list[dict[str, Any]]:
        return self._readiness_queries.list_asset_coverage(universe_snapshot_id, instrument_ids=instrument_ids, now=now, fingerprints=fingerprints)

    def get_latest_asset_coverage_for_query(self, *, instrument_id: str, query_fingerprint: str) -> dict[str, Any] | None:
        return self._readiness_queries.get_latest_asset_coverage_for_query(instrument_id=instrument_id, query_fingerprint=query_fingerprint)

    def list_latest_asset_coverage_for_query(self, query_fingerprint: str) -> list[dict[str, Any]]:
        return self._readiness_queries.list_latest_asset_coverage_for_query(query_fingerprint)

    @staticmethod
    def _append_effective_decision_conn(conn: sqlite3.Connection, *, decision_id: str, decision_kind: EffectiveDecisionKind, prior: EffectiveAnnualReport | None, replacement: EffectiveAnnualReport | None, decision_state: EffectiveDecisionState, classifier_version: str, decision_policy_version: str, decision_reasons: Sequence[str], decision_evidence: Mapping[str, Any], activated_at: str, outbox_event_key: str, created_at: str) -> None:
        return EffectiveReportStore._append_effective_decision_conn(conn, decision_id=decision_id, decision_kind=decision_kind, prior=prior, replacement=replacement, decision_state=decision_state, classifier_version=classifier_version, decision_policy_version=decision_policy_version, decision_reasons=decision_reasons, decision_evidence=decision_evidence, activated_at=activated_at, outbox_event_key=outbox_event_key, created_at=created_at)

    @staticmethod
    def _legal_filing_identity_conn(conn: sqlite3.Connection, report: EffectiveAnnualReport | None) -> tuple[str | None, str | None]:
        return EffectiveReportStore._legal_filing_identity_conn(conn, report)

    @staticmethod
    def _upsert_effective_conn(conn: sqlite3.Connection, report: EffectiveAnnualReport, *, now: str) -> None:
        return EffectiveReportStore._upsert_effective_conn(conn, report, now=now)

    @staticmethod
    def _announcement_from_row(row: sqlite3.Row) -> OfficialAnnouncement:
        return AnnouncementAssetSchemaStore._announcement_from_row(row)

    @staticmethod
    def _attachment_from_row(row: sqlite3.Row) -> OfficialAnnouncementAttachment:
        return AnnouncementAssetSchemaStore._attachment_from_row(row)

    @staticmethod
    def _blob_from_row(row: sqlite3.Row) -> OfficialDocumentBlob:
        return AnnouncementAssetSchemaStore._blob_from_row(row)

    @staticmethod
    def _version_from_row(row: sqlite3.Row) -> OfficialAttachmentVersion:
        return AnnouncementAssetSchemaStore._version_from_row(row)

    @staticmethod
    def _effective_from_row(row: sqlite3.Row) -> EffectiveAnnualReport:
        return AnnouncementAssetSchemaStore._effective_from_row(row)

    @staticmethod
    def _effective_decision_from_row(row: sqlite3.Row) -> EffectiveAnnualReportDecision:
        return AnnouncementAssetSchemaStore._effective_decision_from_row(row)

    @staticmethod
    def _operation_from_row(row: sqlite3.Row) -> AssetOperation:
        return AnnouncementAssetSchemaStore._operation_from_row(row)

    @staticmethod
    def _subscription_from_row(row: sqlite3.Row) -> AssetOperationSubscription:
        return AnnouncementAssetSchemaStore._subscription_from_row(row)
