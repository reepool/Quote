"""Announcements, attachments, blobs, attachment versions, and artifact/read leases."""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from research.announcements import AnnouncementAttachment, AnnouncementRecord

from .models import (
    ANNOUNCEMENT_SCHEMA_VERSION,
    ATTACHMENT_SCHEMA_VERSION,
    ATTACHMENT_VERSION_SCHEMA_VERSION,
    BLOB_SCHEMA_VERSION,
    IntegrityStatus,
    OfficialAnnouncement,
    OfficialAnnouncementAttachment,
    OfficialAttachmentVersion,
    OfficialDocumentBlob,
    canonical_json,
    normalize_instrument_id,
    normalize_source,
    normalize_source_url,
    stable_id,
    utc_now_iso,
)
from .schema_store import (
    AnnouncementAssetSchemaStore,
    READ_LEASE_PIN_TYPE,
    _decode_row,
    _iso_after,
    _json_load,
    _optional_int,
    _require_row,
)


class AnnouncementAssetStore:
    """Announcements, attachments, blobs, attachment versions, and artifact/read leases."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def upsert_announcement(
        self,
        record: AnnouncementRecord,
        *,
        instrument_id: str | None = None,
        status: str = "observed",
        observed_at: str | None = None,
    ) -> OfficialAnnouncement:
        source = normalize_source(record.source)
        observed = observed_at or utc_now_iso()
        announcement_id = stable_id("ann", source, record.source_announcement_id)
        payload_hash = hashlib.sha256(
            canonical_json(record.raw_payload).encode("utf-8")
        ).hexdigest()
        normalized_instrument = (
            normalize_instrument_id(instrument_id) if instrument_id else None
        )
        metadata = {
            "market": record.market,
            "symbols": list(record.symbols),
            "security_names": list(record.security_names),
            "organization_ids": list(record.organization_ids),
            "diagnostics": list(record.diagnostics),
            "identity_is_derived": bool(record.identity_is_derived),
        }
        source_category = next(
            (
                str(record.raw_payload[key]).strip()
                for key in ("category", "announcement_category", "announcementType")
                if record.raw_payload.get(key) not in (None, "")
            ),
            None,
        )
        published_at_precision = (
            "date"
            if "published_at_date_only" in record.diagnostics
            else "instant"
            if record.published_at
            else None
        )
        provider_diagnostics = {
            "diagnostics": list(record.diagnostics),
            "selection_reasons": list(record.selection_reasons),
        }
        if record.provider_route_evidence:
            provider_diagnostics["provider_route"] = dict(
                record.provider_route_evidence
            )
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_announcements(
                    announcement_id, schema_version, source,
                    source_announcement_id, title, instrument_id, exchange,
                    source_category, published_at, published_at_raw,
                    published_at_precision, raw_payload_hash,
                    first_observed_at, last_observed_at, status,
                    provider_diagnostics_json, metadata_json, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, source_announcement_id) DO UPDATE SET
                    title=excluded.title,
                    instrument_id=COALESCE(excluded.instrument_id, official_announcements.instrument_id),
                    exchange=COALESCE(excluded.exchange, official_announcements.exchange),
                    source_category=COALESCE(excluded.source_category, official_announcements.source_category),
                    published_at=COALESCE(excluded.published_at, official_announcements.published_at),
                    published_at_raw=COALESCE(excluded.published_at_raw, official_announcements.published_at_raw),
                    published_at_precision=COALESCE(excluded.published_at_precision, official_announcements.published_at_precision),
                    raw_payload_hash=excluded.raw_payload_hash,
                    last_observed_at=excluded.last_observed_at,
                    status=excluded.status,
                    provider_diagnostics_json=excluded.provider_diagnostics_json,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    announcement_id,
                    ANNOUNCEMENT_SCHEMA_VERSION,
                    source,
                    record.source_announcement_id,
                    record.title,
                    normalized_instrument,
                    record.exchange,
                    source_category,
                    record.published_at,
                    (
                        None
                        if record.published_at_raw is None
                        else str(record.published_at_raw)
                    ),
                    published_at_precision,
                    payload_hash,
                    observed,
                    observed,
                    status,
                    canonical_json(provider_diagnostics),
                    canonical_json(metadata),
                    observed,
                    observed,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_announcements WHERE source=? AND source_announcement_id=?",
                (source, record.source_announcement_id),
            ).fetchone()
        return AnnouncementAssetSchemaStore._announcement_from_row(_require_row(row))

    def upsert_attachment(
        self,
        announcement_id: str,
        attachment: AnnouncementAttachment,
        *,
        observed_at: str | None = None,
    ) -> OfficialAnnouncementAttachment:
        observed = observed_at or utc_now_iso()
        normalized_url = normalize_source_url(
            attachment.resolved_url or attachment.source_url
        )
        identity = str(attachment.attachment_id or "").strip() or normalized_url
        attachment_id = stable_id("att", announcement_id, identity)
        length_hint = _optional_int(
            attachment.raw_metadata.get("content_length")
            or attachment.raw_metadata.get("fileSize")
        )
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_announcement_attachments(
                    attachment_id, schema_version, announcement_id,
                    attachment_identity, source_attachment_id, source_url,
                    normalized_source_url, name, media_type, content_length_hint,
                    first_observed_at, last_observed_at, metadata_json,
                    created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(announcement_id, attachment_identity) DO UPDATE SET
                    source_url=excluded.source_url,
                    normalized_source_url=excluded.normalized_source_url,
                    name=COALESCE(excluded.name, official_announcement_attachments.name),
                    media_type=COALESCE(excluded.media_type, official_announcement_attachments.media_type),
                    content_length_hint=COALESCE(excluded.content_length_hint, official_announcement_attachments.content_length_hint),
                    last_observed_at=excluded.last_observed_at,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    attachment_id,
                    ATTACHMENT_SCHEMA_VERSION,
                    announcement_id,
                    identity,
                    attachment.attachment_id,
                    attachment.source_url,
                    normalized_url,
                    attachment.name,
                    attachment.media_type,
                    length_hint,
                    observed,
                    observed,
                    canonical_json(attachment.raw_metadata),
                    observed,
                    observed,
                ),
            )
            row = conn.execute(
                """SELECT * FROM official_announcement_attachments
                   WHERE announcement_id=? AND attachment_identity=?""",
                (announcement_id, identity),
            ).fetchone()
        return AnnouncementAssetSchemaStore._attachment_from_row(_require_row(row))

    def update_attachment_metadata(
        self,
        attachment_id: str,
        metadata: Mapping[str, object],
        *,
        updated_at: str | None = None,
    ) -> OfficialAnnouncementAttachment:
        updated = updated_at or utc_now_iso()
        with self._repo.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE official_announcement_attachments
                SET metadata_json=?, updated_at=?
                WHERE attachment_id=?
                """,
                (canonical_json(metadata), updated, attachment_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"attachment not found: {attachment_id}")
            row = conn.execute(
                "SELECT * FROM official_announcement_attachments WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._attachment_from_row(_require_row(row))

    def get_announcement(self, announcement_id: str) -> OfficialAnnouncement | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_announcements WHERE announcement_id=?",
                (announcement_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._announcement_from_row(row)

    def get_attachment(
        self, attachment_id: str
    ) -> OfficialAnnouncementAttachment | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_announcement_attachments WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._attachment_from_row(row)

    def list_attachments(
        self, announcement_id: str
    ) -> list[OfficialAnnouncementAttachment]:
        with self._repo.connection() as conn:
            rows = conn.execute(
                """SELECT * FROM official_announcement_attachments
                   WHERE announcement_id=? ORDER BY attachment_id""",
                (announcement_id,),
            ).fetchall()
        return [AnnouncementAssetSchemaStore._attachment_from_row(row) for row in rows]

    def register_blob(self, blob: OfficialDocumentBlob) -> OfficialDocumentBlob:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM official_document_blobs WHERE content_hash=?",
                (blob.content_hash,),
            ).fetchone()
            if existing is not None:
                if int(existing["content_length"]) != int(blob.content_length):
                    raise ValueError(
                        "content hash already exists with a different length"
                    )
                if str(existing["canonical_path"]) != str(blob.canonical_path):
                    raise ValueError(
                        "content hash already exists at a different canonical path"
                    )
            conn.execute(
                """
                INSERT INTO official_document_blobs(
                    content_hash, schema_version, content_length, canonical_path,
                    signature_status, integrity_status, first_available_at,
                    last_verified_at, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(content_hash) DO UPDATE SET
                    signature_status=excluded.signature_status,
                    integrity_status=excluded.integrity_status,
                    last_verified_at=COALESCE(excluded.last_verified_at, official_document_blobs.last_verified_at),
                    updated_at=excluded.updated_at
                """,
                (
                    blob.content_hash,
                    BLOB_SCHEMA_VERSION,
                    int(blob.content_length),
                    blob.canonical_path,
                    blob.signature_status,
                    blob.integrity_status.value,
                    blob.first_available_at,
                    blob.last_verified_at,
                    now,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_document_blobs WHERE content_hash=?",
                (blob.content_hash,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._blob_from_row(_require_row(row))

    def get_blob(self, content_hash: str) -> OfficialDocumentBlob | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_document_blobs WHERE content_hash=?",
                (content_hash,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._blob_from_row(row)

    def update_blob_integrity(
        self,
        content_hash: str,
        status: IntegrityStatus,
        *,
        verified_at: str | None = None,
    ) -> None:
        now = verified_at or utc_now_iso()
        with self._repo.transaction() as conn:
            result = conn.execute(
                """UPDATE official_document_blobs
                   SET integrity_status=?, last_verified_at=?, updated_at=?
                   WHERE content_hash=?""",
                (status.value, now, now, content_hash),
            )
            if result.rowcount != 1:
                raise KeyError(f"blob not found: {content_hash}")

    def add_attachment_version(
        self, version: OfficialAttachmentVersion
    ) -> OfficialAttachmentVersion:
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_attachment_versions(
                    version_id, schema_version, attachment_id, observation_key,
                    content_hash, final_url, retrieval_status, integrity_status,
                    attempt, max_attempts, next_retry_at, error_code, observed_at,
                    first_observed_at, last_observed_at,
                    version_available_at, available_time_source,
                    available_time_precision, response_evidence_json,
                    content_length_observed, content_hash_observed,
                    lease_owner, lease_generation, temporary_path,
                    temporary_bytes, quarantine_path, metadata_json,
                    visibility_state, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(attachment_id, observation_key) DO UPDATE SET
                    content_hash=COALESCE(excluded.content_hash, official_attachment_versions.content_hash),
                    final_url=COALESCE(excluded.final_url, official_attachment_versions.final_url),
                    retrieval_status=excluded.retrieval_status,
                    integrity_status=excluded.integrity_status,
                    attempt=MAX(official_attachment_versions.attempt, excluded.attempt),
                    max_attempts=excluded.max_attempts,
                    next_retry_at=excluded.next_retry_at,
                    error_code=excluded.error_code,
                    last_observed_at=MAX(official_attachment_versions.last_observed_at, excluded.last_observed_at),
                    response_evidence_json=excluded.response_evidence_json,
                    content_length_observed=COALESCE(excluded.content_length_observed, official_attachment_versions.content_length_observed),
                    content_hash_observed=COALESCE(excluded.content_hash_observed, official_attachment_versions.content_hash_observed),
                    lease_owner=excluded.lease_owner,
                    lease_generation=excluded.lease_generation,
                    temporary_path=excluded.temporary_path,
                    temporary_bytes=excluded.temporary_bytes,
                    quarantine_path=excluded.quarantine_path,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    version.version_id,
                    ATTACHMENT_VERSION_SCHEMA_VERSION,
                    version.attachment_id,
                    version.observation_key,
                    version.content_hash,
                    version.final_url,
                    version.retrieval_status,
                    version.integrity_status.value,
                    max(0, int(version.attempt)),
                    max(1, int(version.max_attempts)),
                    version.next_retry_at,
                    version.error_code,
                    version.observed_at,
                    version.first_observed_at or version.observed_at,
                    version.last_observed_at or version.observed_at,
                    version.version_available_at or version.observed_at,
                    version.available_time_source or "first_observed",
                    version.available_time_precision or "instant",
                    canonical_json(version.response_evidence),
                    version.content_length_observed,
                    version.content_hash_observed,
                    version.lease_owner,
                    version.lease_generation,
                    version.temporary_path,
                    version.temporary_bytes,
                    version.quarantine_path,
                    canonical_json(version.metadata),
                    version.visibility_state,
                    now,
                    now,
                ),
            )
            row = conn.execute(
                """SELECT * FROM official_attachment_versions
                   WHERE attachment_id=? AND observation_key=?""",
                (version.attachment_id, version.observation_key),
            ).fetchone()
        return AnnouncementAssetSchemaStore._version_from_row(_require_row(row))

    def get_attachment_version(
        self, version_id: str
    ) -> OfficialAttachmentVersion | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_attachment_versions WHERE version_id=?",
                (version_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._version_from_row(row)

    def get_latest_attachment_version(
        self, attachment_id: str, *, include_shadow: bool = False
    ) -> OfficialAttachmentVersion | None:
        visibility = "" if include_shadow else " AND visibility_state='production'"
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT * FROM official_attachment_versions
                   WHERE attachment_id=?"""
                + visibility
                + """
                   ORDER BY version_available_at DESC, observed_at DESC,
                            version_id DESC LIMIT 1""",
                (attachment_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._version_from_row(row)

    def get_latest_valid_attachment_version(
        self, attachment_id: str, *, include_shadow: bool = False
    ) -> OfficialAttachmentVersion | None:
        visibility = "" if include_shadow else " AND visibility_state='production'"
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT * FROM official_attachment_versions
                   WHERE attachment_id=? AND integrity_status='valid'
                     AND content_hash IS NOT NULL"""
                + visibility
                + """
                   ORDER BY version_available_at DESC, observed_at DESC,
                            version_id DESC LIMIT 1""",
                (attachment_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._version_from_row(row)

    def acquire_attachment_lease(
        self,
        attachment_id: str,
        *,
        lease_owner: str,
        lease_expires_at: str,
        now: str | None = None,
    ) -> bool:
        owner = str(lease_owner or "").strip()
        if not owner:
            raise ValueError("lease_owner is required")
        timestamp = now or utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_acquisition_leases
                   WHERE attachment_id=?""",
                (attachment_id,),
            ).fetchone()
            if (
                row is not None
                and row["lease_owner"] != owner
                and _iso_after(row["lease_expires_at"], timestamp)
            ):
                return False
            attempt = 1 if row is None else int(row["attempt"]) + 1
            lease_generation = (
                1 if row is None else int(row["lease_generation"] or 0) + 1
            )
            created_at = timestamp if row is None else row["created_at"]
            conn.execute(
                """
                INSERT INTO official_asset_acquisition_leases(
                    attachment_id, lease_owner, lease_expires_at, heartbeat_at,
                    lease_generation, attempt, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(attachment_id) DO UPDATE SET
                    lease_owner=excluded.lease_owner,
                    lease_expires_at=excluded.lease_expires_at,
                    heartbeat_at=excluded.heartbeat_at,
                    lease_generation=excluded.lease_generation,
                    attempt=excluded.attempt,
                    updated_at=excluded.updated_at
                """,
                (
                    attachment_id,
                    owner,
                    lease_expires_at,
                    timestamp,
                    lease_generation,
                    attempt,
                    created_at,
                    timestamp,
                ),
            )
        return True

    def heartbeat_attachment_lease(
        self,
        attachment_id: str,
        *,
        lease_owner: str,
        lease_generation: int,
        lease_expires_at: str,
        now: str | None = None,
    ) -> bool:
        timestamp = now or utc_now_iso()
        with self._repo.transaction() as conn:
            result = conn.execute(
                """UPDATE official_asset_acquisition_leases
                   SET lease_expires_at=?, heartbeat_at=?, updated_at=?
                   WHERE attachment_id=? AND lease_owner=?
                     AND lease_generation=?""",
                (
                    lease_expires_at,
                    timestamp,
                    timestamp,
                    attachment_id,
                    lease_owner,
                    int(lease_generation),
                ),
            )
        return result.rowcount == 1

    def release_attachment_lease(
        self,
        attachment_id: str,
        *,
        lease_owner: str,
        lease_generation: int,
    ) -> bool:
        with self._repo.transaction() as conn:
            result = conn.execute(
                """DELETE FROM official_asset_acquisition_leases
                   WHERE attachment_id=? AND lease_owner=?
                     AND lease_generation=?""",
                (attachment_id, lease_owner, int(lease_generation)),
            )
        return result.rowcount == 1

    def get_attachment_lease(self, attachment_id: str) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_acquisition_leases WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return None if row is None else dict(row)

    def artifact_lease_is_active(
        self,
        metadata: Mapping[str, Any],
        *,
        now: str | None = None,
        safety_grace_seconds: int = 0,
    ) -> bool:
        """Fail closed unless a sidecar's exact owner/generation is abandoned."""

        attachment_id = str(metadata.get("attachment_id") or "").strip()
        owner = str(metadata.get("owner") or metadata.get("lease_owner") or "").strip()
        generation_text = str(
            metadata.get("lease_generation") or metadata.get("generation") or ""
        ).strip()
        if not attachment_id or not owner or not generation_text:
            return True
        try:
            generation = int(generation_text)
        except ValueError:
            return True
        timestamp = now or utc_now_iso()
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_acquisition_leases WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        if row is None:
            return False
        if (
            row["lease_owner"] != owner
            or int(row["lease_generation"] or 0) != generation
        ):
            return False
        if _iso_after(row["lease_expires_at"], timestamp):
            return True
        heartbeat = datetime.fromisoformat(
            str(row["heartbeat_at"]).replace("Z", "+00:00")
        )
        cutoff = datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        if heartbeat.tzinfo is None:
            heartbeat = heartbeat.replace(tzinfo=timezone.utc)
        if cutoff.tzinfo is None:
            cutoff = cutoff.replace(tzinfo=timezone.utc)
        return (cutoff - heartbeat).total_seconds() <= max(0, int(safety_grace_seconds))

    def acquire_read_lease(
        self,
        *,
        blob_hash: str,
        owner: str,
        ttl_seconds: int,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create a deletion-blocking reader lease for one physical blob."""

        normalized_hash = str(blob_hash or "").strip().lower()
        normalized_owner = str(owner or "").strip()
        bounded_ttl = int(ttl_seconds)
        if not normalized_hash or not normalized_owner:
            raise ValueError("read lease blob hash and owner are required")
        if bounded_ttl <= 0:
            raise ValueError("read lease ttl must be positive")
        now = datetime.now(timezone.utc)
        now_text = now.isoformat()
        expires_at = (now + timedelta(seconds=bounded_ttl)).isoformat()
        lease_id = stable_id(
            "read-lease",
            normalized_hash,
            normalized_owner,
            uuid.uuid4().hex,
        )
        evidence = {
            **dict(metadata or {}),
            "lease_id": lease_id,
            "lease_generation": 1,
            "heartbeat_at": now_text,
            "lease_expires_at": expires_at,
        }
        with self._repo.transaction() as conn:
            blob = conn.execute(
                "SELECT 1 FROM official_document_blobs WHERE content_hash=?",
                (normalized_hash,),
            ).fetchone()
            if blob is None:
                raise KeyError(f"announcement blob not found: {normalized_hash}")
            conn.execute(
                """INSERT INTO official_asset_retention_pins(
                       pin_id, blob_hash, pin_type, pin_key, owner, created_at,
                       expires_at, metadata_json
                   ) VALUES(?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    lease_id,
                    normalized_hash,
                    READ_LEASE_PIN_TYPE,
                    lease_id,
                    normalized_owner,
                    now_text,
                    expires_at,
                    canonical_json(evidence),
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_retention_pins WHERE pin_id=?",
                (lease_id,),
            ).fetchone()
        return _decode_row(_require_row(row), json_fields=("metadata_json",))

    def heartbeat_read_lease(
        self,
        lease_id: str,
        *,
        owner: str,
        expected_generation: int,
        ttl_seconds: int,
    ) -> dict[str, Any] | None:
        """Extend an unexpired reader lease using an owner/generation fence."""

        bounded_ttl = int(ttl_seconds)
        if bounded_ttl <= 0:
            raise ValueError("read lease ttl must be positive")
        now = datetime.now(timezone.utc)
        now_text = now.isoformat()
        expires_at = (now + timedelta(seconds=bounded_ttl)).isoformat()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_retention_pins
                   WHERE pin_id=? AND pin_type=?""",
                (str(lease_id), READ_LEASE_PIN_TYPE),
            ).fetchone()
            if row is None or row["released_at"] is not None:
                return None
            metadata = _json_load(row["metadata_json"], {})
            if (
                row["owner"] != str(owner).strip()
                or int(metadata.get("lease_generation") or 0)
                != int(expected_generation)
                or not _iso_after(row["expires_at"], now_text)
            ):
                return None
            metadata.update(
                {
                    "lease_generation": int(expected_generation) + 1,
                    "heartbeat_at": now_text,
                    "lease_expires_at": expires_at,
                }
            )
            previous_metadata = row["metadata_json"]
            updated = conn.execute(
                """UPDATE official_asset_retention_pins
                   SET expires_at=?, metadata_json=?
                   WHERE pin_id=? AND pin_type=? AND owner=?
                     AND released_at IS NULL AND expires_at>?
                     AND metadata_json=?""",
                (
                    expires_at,
                    canonical_json(metadata),
                    str(lease_id),
                    READ_LEASE_PIN_TYPE,
                    str(owner).strip(),
                    now_text,
                    previous_metadata,
                ),
            )
            if updated.rowcount != 1:
                return None
            refreshed = conn.execute(
                "SELECT * FROM official_asset_retention_pins WHERE pin_id=?",
                (str(lease_id),),
            ).fetchone()
        return _decode_row(_require_row(refreshed), json_fields=("metadata_json",))

    def release_read_lease(
        self,
        lease_id: str,
        *,
        owner: str,
        expected_generation: int,
        retain_audit: bool = False,
    ) -> bool:
        """Release a reader lease, retaining history only for explicit audit."""

        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_retention_pins
                   WHERE pin_id=? AND pin_type=?""",
                (str(lease_id), READ_LEASE_PIN_TYPE),
            ).fetchone()
            if row is None or row["released_at"] is not None:
                return False
            metadata = _json_load(row["metadata_json"], {})
            if row["owner"] != str(owner).strip() or int(
                metadata.get("lease_generation") or 0
            ) != int(expected_generation):
                return False
            if retain_audit:
                result = conn.execute(
                    """UPDATE official_asset_retention_pins SET released_at=?
                       WHERE pin_id=? AND pin_type=? AND owner=?
                         AND released_at IS NULL AND metadata_json=?""",
                    (
                        now,
                        str(lease_id),
                        READ_LEASE_PIN_TYPE,
                        str(owner).strip(),
                        row["metadata_json"],
                    ),
                )
            else:
                result = conn.execute(
                    """DELETE FROM official_asset_retention_pins
                       WHERE pin_id=? AND pin_type=? AND owner=?
                         AND released_at IS NULL AND metadata_json=?""",
                    (
                        str(lease_id),
                        READ_LEASE_PIN_TYPE,
                        str(owner).strip(),
                        row["metadata_json"],
                    ),
                )
        return result.rowcount == 1

    def get_read_lease(self, lease_id: str) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                """SELECT * FROM official_asset_retention_pins
                   WHERE pin_id=? AND pin_type=?""",
                (str(lease_id), READ_LEASE_PIN_TYPE),
            ).fetchone()
        return None if row is None else _decode_row(row, json_fields=("metadata_json",))

    def get_asset_content_lifecycle_state(self, asset_id: str) -> str | None:
        """Return the public content lifecycle state for one stable asset id."""

        normalized_id = str(asset_id or "").strip()
        if not normalized_id:
            return None
        with self._repo.connection() as conn:
            current = conn.execute(
                """SELECT availability FROM effective_annual_reports
                   WHERE asset_id=? AND visibility_state='production'""",
                (normalized_id,),
            ).fetchone()
            if current is not None:
                return str(current["availability"])
            decision = conn.execute(
                """SELECT decision_kind FROM official_annual_report_decisions
                   WHERE predecessor_asset_id=?
                   ORDER BY decision_sequence DESC LIMIT 1""",
                (normalized_id,),
            ).fetchone()
        if decision is None:
            return None
        if (
            decision is not None
            and decision["decision_kind"] == "withdrawn_without_replacement"
        ):
            return "withdrawn"
        return "superseded"
