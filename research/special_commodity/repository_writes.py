"""SQLite write and upsert operations mixin for special commodity storage."""

from __future__ import annotations

import sqlite3
import json
import math
from typing import Any, Dict, List, Mapping, Optional, Sequence

from research.change_watermarks import append_change_record
from utils.date_utils import get_shanghai_time

from .common import (
    SPECIAL_COMMODITY_SYNC_VERSION,
    _coerce_bool,
    _hash_payload,
    _json_dumps,
    _redact_url,
    _row_to_dict,
    logger,
    _source_document_semantic_hash,
    resolve_facade_override,
)
from .models import (
    CommodityInstrument,
    CommodityObservation,
    CommodityPolicyEvent,
    CommoditySeries,
)


class SpecialCommodityWriteMixin:
    """Idempotent persistence methods for master data, observations, policies, and governance."""

    def upsert_master_data(
        self,
        instruments: Sequence[CommodityInstrument],
        series: Sequence[CommoditySeries],
        manifests: Sequence[Mapping[str, Any]],
    ) -> Dict[str, int]:
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for item in instruments:
                conn.execute(
                    """
                    INSERT INTO commodity_price_instruments (
                        commodity_id, symbol, name, category, commodity_type,
                        default_currency, default_unit, active, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(commodity_id) DO UPDATE SET
                        symbol=excluded.symbol,
                        name=excluded.name,
                        category=excluded.category,
                        commodity_type=excluded.commodity_type,
                        default_currency=excluded.default_currency,
                        default_unit=excluded.default_unit,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.commodity_id,
                        item.symbol,
                        item.name,
                        item.category,
                        item.commodity_type,
                        item.default_currency,
                        item.default_unit,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
            for item in series:
                conn.execute(
                    """
                    INSERT INTO commodity_price_series (
                        series_id, commodity_id, venue, source_profile, source_symbol,
                        frequency, quote_type, currency, unit, active, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id) DO UPDATE SET
                        commodity_id=excluded.commodity_id,
                        venue=excluded.venue,
                        source_profile=excluded.source_profile,
                        source_symbol=excluded.source_symbol,
                        frequency=excluded.frequency,
                        quote_type=excluded.quote_type,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.series_id,
                        item.commodity_id,
                        item.venue,
                        item.source_profile,
                        item.source_symbol,
                        item.frequency,
                        item.quote_type,
                        item.currency,
                        item.unit,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
            for item in manifests:
                conn.execute(
                    """
                    INSERT INTO commodity_source_manifests (
                        manifest_id, venue, source_profile, source, source_mode,
                        source_interface, role, enabled, api_key_env, metadata_json,
                        notes, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(manifest_id) DO UPDATE SET
                        venue=excluded.venue,
                        source_profile=excluded.source_profile,
                        source=excluded.source,
                        source_mode=excluded.source_mode,
                        source_interface=excluded.source_interface,
                        role=excluded.role,
                        enabled=excluded.enabled,
                        api_key_env=excluded.api_key_env,
                        metadata_json=excluded.metadata_json,
                        notes=excluded.notes,
                        updated_at=excluded.updated_at
                    """,
                    (
                        str(item["manifest_id"]),
                        str(item.get("venue") or ""),
                        str(item.get("source_profile") or ""),
                        str(item.get("source") or ""),
                        str(item.get("source_mode") or ""),
                        str(item.get("source_interface") or ""),
                        str(item.get("role") or ""),
                        1 if _coerce_bool(item.get("enabled"), True) else 0,
                        str(item.get("api_key_env") or ""),
                        _json_dumps(dict(item.get("metadata") or {})),
                        str(item.get("notes") or ""),
                        now,
                        now,
                    ),
                )
        return {"instruments": len(instruments), "series": len(series), "manifests": len(manifests)}

    def upsert_observations(
        self,
        observations: Sequence[CommodityObservation],
        *,
        ingestion_run_id: Optional[int],
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "would_write": len(observations),
                "changelog_written": 0,
            }
        inserted = changed = unchanged = 0
        changelog_written = 0
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for item in observations:
                existing = conn.execute(
                    """
                    SELECT value, currency, unit, raw_value, raw_currency, raw_unit,
                           quality_flag, source_symbol, raw_payload_hash, row_version
                    FROM commodity_price_observations
                    WHERE series_id = ? AND observation_date = ? AND source_profile = ?
                    """,
                    (item.series_id, item.observation_date, item.source_profile),
                ).fetchone()
                if existing is None:
                    inserted += 1
                elif self._observation_semantics_equal(existing, item):
                    unchanged += 1
                    continue
                else:
                    changed += 1
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                conn.execute(
                    """
                    INSERT INTO commodity_price_observations (
                        series_id, observation_date, source_profile, value, currency,
                        unit, raw_value, raw_currency, raw_unit, source_url,
                        quality_flag, source_symbol, parser_version, raw_payload_hash,
                        row_version, metadata_json, ingestion_run_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id, observation_date, source_profile) DO UPDATE SET
                        value=excluded.value,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        raw_value=excluded.raw_value,
                        raw_currency=excluded.raw_currency,
                        raw_unit=excluded.raw_unit,
                        source_url=excluded.source_url,
                        quality_flag=excluded.quality_flag,
                        source_symbol=excluded.source_symbol,
                        parser_version=excluded.parser_version,
                        raw_payload_hash=excluded.raw_payload_hash,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        ingestion_run_id=excluded.ingestion_run_id,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.series_id,
                        item.observation_date,
                        item.source_profile,
                        item.value,
                        item.currency,
                        item.unit,
                        item.raw_value,
                        item.raw_currency,
                        item.raw_unit,
                        item.source_url,
                        item.quality_flag,
                        item.source_symbol,
                        item.parser_version,
                        item.raw_payload_hash,
                        row_version,
                        _json_dumps(item.metadata),
                        ingestion_run_id,
                        now,
                        now,
                    ),
                )
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="commodity",
                    dataset="commodity_price_observations",
                    change_type="update" if existing else "insert",
                    business_key={
                        "series_id": item.series_id,
                        "observation_date": item.observation_date,
                        "source_profile": item.source_profile,
                    },
                    series_id=item.series_id,
                    observation_date=item.observation_date,
                    old_hash=existing["raw_payload_hash"] if existing else None,
                    new_hash=item.raw_payload_hash,
                    row_version=row_version,
                    source=item.source_profile,
                    source_mode="observation",
                    source_profile=item.source_profile,
                    ingestion_run_id=ingestion_run_id,
                    changed_at=now,
                ):
                    changelog_written += 1
        return {
            "inserted": inserted,
            "changed": changed,
            "unchanged": unchanged,
            "would_write": 0,
            "changelog_written": changelog_written,
        }

    @staticmethod
    def _observation_semantics_equal(
        existing: sqlite3.Row,
        item: CommodityObservation,
    ) -> bool:
        """Compare canonical observation meaning, excluding volatile source metadata."""

        def _numbers_equal(left: Any, right: Any) -> bool:
            if left is None or right is None:
                return left is right
            return math.isclose(float(left), float(right), rel_tol=1e-12, abs_tol=1e-12)

        return (
            _numbers_equal(existing["value"], item.value)
            and _numbers_equal(existing["raw_value"], item.raw_value)
            and str(existing["currency"] or "") == item.currency
            and str(existing["unit"] or "") == item.unit
            and str(existing["raw_currency"] or "") == item.raw_currency
            and str(existing["raw_unit"] or "") == item.raw_unit
            and str(existing["quality_flag"] or "") == item.quality_flag
            and str(existing["source_symbol"] or "") == item.source_symbol
        )

    def upsert_policy_events(
        self,
        events: Sequence[CommodityPolicyEvent],
        *,
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "would_write": len(events),
                "changelog_written": 0,
            }
        inserted = changed = unchanged = 0
        changelog_written = 0
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for item in events:
                payload_hash = _hash_payload(
                    {
                        "value_low": item.value_low,
                        "value_high": item.value_high,
                        "value_mid": item.value_mid,
                        "commodity_id": item.commodity_id,
                        "policy_type": item.policy_type,
                        "effective_start": item.effective_start,
                        "currency": item.currency,
                        "unit": item.unit,
                        "effective_end": item.effective_end,
                        "source_profile": item.source_profile,
                        "quality_flag": item.quality_flag,
                        "metadata": item.metadata,
                    }
                )
                existing = conn.execute(
                    "SELECT metadata_json, row_version FROM commodity_policy_events WHERE event_id = ?",
                    (item.event_id,),
                ).fetchone()
                if existing is None:
                    inserted += 1
                else:
                    try:
                        old_payload = json.loads(existing["metadata_json"] or "{}")
                    except json.JSONDecodeError:
                        old_payload = {}
                    if old_payload.get("payload_hash") == payload_hash:
                        unchanged += 1
                        continue
                    else:
                        changed += 1
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                metadata = dict(item.metadata)
                metadata["payload_hash"] = payload_hash
                conn.execute(
                    """
                    INSERT INTO commodity_policy_events (
                        event_id, commodity_id, policy_type, effective_start,
                        effective_end, currency, unit, value_low, value_high,
                        value_mid, source_profile, source_url, quality_flag,
                        row_version, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(event_id) DO UPDATE SET
                        commodity_id=excluded.commodity_id,
                        policy_type=excluded.policy_type,
                        effective_start=excluded.effective_start,
                        effective_end=excluded.effective_end,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        value_low=excluded.value_low,
                        value_high=excluded.value_high,
                        value_mid=excluded.value_mid,
                        source_profile=excluded.source_profile,
                        source_url=excluded.source_url,
                        quality_flag=excluded.quality_flag,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.event_id,
                        item.commodity_id,
                        item.policy_type,
                        item.effective_start,
                        item.effective_end,
                        item.currency,
                        item.unit,
                        item.value_low,
                        item.value_high,
                        item.value_mid,
                        item.source_profile,
                        item.source_url,
                        item.quality_flag,
                        row_version,
                        _json_dumps(metadata),
                        now,
                        now,
                    ),
                )
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="policy",
                    dataset="commodity_policy_events",
                    change_type="update" if existing else "insert",
                    business_key={
                        "event_id": item.event_id,
                        "commodity_id": item.commodity_id,
                        "publication_or_effective_date": item.effective_start,
                        "policy_type": item.policy_type,
                    },
                    instrument_id=item.commodity_id,
                    period=item.effective_start,
                    old_hash=old_payload.get("payload_hash") if existing else None,
                    new_hash=payload_hash,
                    row_version=row_version,
                    source=item.source_profile,
                    source_mode="policy_event",
                    source_profile=item.source_profile,
                    changed_at=now,
                ):
                    changelog_written += 1
        return {
            "inserted": inserted,
            "changed": changed,
            "unchanged": unchanged,
            "would_write": 0,
            "changelog_written": changelog_written,
        }

    def upsert_source_documents(
        self,
        documents: Sequence[Mapping[str, Any]],
        *,
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "would_write": len(documents),
                "changelog_written": 0,
            }
        inserted = changed = unchanged = 0
        changelog_written = 0
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for document in documents:
                document_id = str(document["document_id"])
                content_hash = str(document["content_hash"])
                new_semantic_hash = _source_document_semantic_hash(document)
                existing = conn.execute(
                    """
                    SELECT document_id, source_profile, source_url, document_number,
                           title, published_date, content_hash, content_type,
                           parser_version, row_version
                    FROM commodity_source_documents WHERE document_id = ?
                    """,
                    (document_id,),
                ).fetchone()
                old_semantic_hash = (
                    _source_document_semantic_hash(dict(existing))
                    if existing is not None
                    else None
                )
                if existing is None:
                    inserted += 1
                elif old_semantic_hash == new_semantic_hash:
                    unchanged += 1
                    continue
                else:
                    changed += 1
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                conn.execute(
                    """
                    INSERT INTO commodity_source_documents (
                        document_id, source_profile, source_url, document_number,
                        title, published_date, retrieved_at, content_hash,
                        content_type, content_text, parser_version, row_version,
                        metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(document_id) DO UPDATE SET
                        source_profile=excluded.source_profile,
                        source_url=excluded.source_url,
                        document_number=excluded.document_number,
                        title=excluded.title,
                        published_date=excluded.published_date,
                        retrieved_at=excluded.retrieved_at,
                        content_hash=excluded.content_hash,
                        content_type=excluded.content_type,
                        content_text=excluded.content_text,
                        parser_version=excluded.parser_version,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        document_id,
                        str(document.get("source_profile") or ""),
                        _redact_url(str(document.get("source_url") or "")),
                        str(document.get("document_number") or ""),
                        str(document.get("title") or ""),
                        document.get("published_date"),
                        str(document.get("retrieved_at") or now),
                        content_hash,
                        str(document.get("content_type") or "text/html"),
                        str(document.get("content_text") or ""),
                        str(document.get("parser_version") or SPECIAL_COMMODITY_SYNC_VERSION),
                        row_version,
                        _json_dumps(dict(document.get("metadata") or {})),
                        now,
                        now,
                    ),
                )
                source_profile = str(document.get("source_profile") or "")
                published_date = document.get("published_date")
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="policy",
                    dataset="commodity_source_documents",
                    change_type="update" if existing else "insert",
                    business_key={
                        "document_id": document_id,
                        "published_date": published_date,
                        "source_profile": source_profile,
                    },
                    observation_date=str(published_date) if published_date else None,
                    old_hash=old_semantic_hash,
                    new_hash=new_semantic_hash,
                    row_version=row_version,
                    source=source_profile,
                    source_mode="policy_discovery",
                    source_profile=source_profile,
                    changed_at=now,
                ):
                    changelog_written += 1
        return {
            "inserted": inserted,
            "changed": changed,
            "unchanged": unchanged,
            "would_write": 0,
            "changelog_written": changelog_written,
        }

    def upsert_policy_candidates(
        self,
        candidates: Sequence[Mapping[str, Any]],
        *,
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "would_write": len(candidates),
                "changelog_written": 0,
            }
        inserted = changed = unchanged = 0
        changelog_written = 0
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for candidate in candidates:
                candidate_id = str(candidate["candidate_id"])
                payload_hash = _hash_payload(dict(candidate))
                existing = conn.execute(
                    """
                    SELECT metadata_json, review_status, row_version
                    FROM commodity_policy_candidates WHERE candidate_id = ?
                    """,
                    (candidate_id,),
                ).fetchone()
                old_metadata = json.loads(existing["metadata_json"] or "{}") if existing else {}
                if existing is None:
                    inserted += 1
                elif old_metadata.get("payload_hash") == payload_hash:
                    unchanged += 1
                    continue
                else:
                    changed += 1
                row_version = int(existing["row_version"] or 1) + 1 if existing else 1
                metadata = dict(candidate.get("metadata") or {})
                review_status = str(candidate.get("review_status") or "pending_review")
                if existing is not None and existing["review_status"] in {"approved", "rejected"}:
                    review_status = str(existing["review_status"])
                    if old_metadata.get("review"):
                        metadata["review"] = old_metadata["review"]
                metadata["payload_hash"] = payload_hash
                conn.execute(
                    """
                    INSERT INTO commodity_policy_candidates (
                        candidate_id, document_id, commodity_id, policy_type,
                        review_status, confidence, effective_start, effective_end,
                        currency, unit, value_low, value_high, value_mid,
                        field_lineage_json, row_version, metadata_json, created_at,
                        updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(candidate_id) DO UPDATE SET
                        document_id=excluded.document_id,
                        commodity_id=excluded.commodity_id,
                        policy_type=excluded.policy_type,
                        review_status=excluded.review_status,
                        confidence=excluded.confidence,
                        effective_start=excluded.effective_start,
                        effective_end=excluded.effective_end,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        value_low=excluded.value_low,
                        value_high=excluded.value_high,
                        value_mid=excluded.value_mid,
                        field_lineage_json=excluded.field_lineage_json,
                        row_version=excluded.row_version,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        candidate_id,
                        str(candidate["document_id"]),
                        candidate.get("commodity_id"),
                        str(candidate.get("policy_type") or "unknown"),
                        review_status,
                        float(candidate.get("confidence") or 0.0),
                        candidate.get("effective_start"),
                        candidate.get("effective_end"),
                        str(candidate.get("currency") or ""),
                        str(candidate.get("unit") or ""),
                        candidate.get("value_low"),
                        candidate.get("value_high"),
                        candidate.get("value_mid"),
                        _json_dumps(dict(candidate.get("field_lineage") or {})),
                        row_version,
                        _json_dumps(metadata),
                        now,
                        now,
                    ),
                )
                source_profile = str(candidate.get("source_profile") or "")
                effective_start = candidate.get("effective_start")
                if append_change_record(
                    conn,
                    config=self.change_watermark_config,
                    domain="policy",
                    dataset="commodity_policy_candidates",
                    change_type="update" if existing else "insert",
                    business_key={
                        "candidate_id": candidate_id,
                        "document_id": str(candidate["document_id"]),
                        "effective_start": effective_start,
                    },
                    instrument_id=str(candidate.get("commodity_id") or "") or None,
                    period=str(effective_start) if effective_start else None,
                    old_hash=old_metadata.get("payload_hash") if existing else None,
                    new_hash=payload_hash,
                    row_version=row_version,
                    source=source_profile,
                    source_mode="policy_candidate",
                    source_profile=source_profile,
                    changed_at=now,
                ):
                    changelog_written += 1
        return {
            "inserted": inserted,
            "changed": changed,
            "unchanged": unchanged,
            "would_write": 0,
            "changelog_written": changelog_written,
        }

    def resolve_policy_candidate(self, candidate_ref: str) -> Optional[Dict[str, Any]]:
        """Resolve an operator-friendly code, full ID, or document number."""
        normalized = str(candidate_ref or "").strip()
        if not normalized:
            raise ValueError("candidate_ref is required")
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT c.*
                FROM commodity_policy_candidates c
                JOIN commodity_source_documents d ON d.document_id = c.document_id
                WHERE c.candidate_id = ?
                   OR c.candidate_id LIKE ?
                   OR d.document_number = ?
                ORDER BY c.updated_at DESC
                """,
                (normalized, f"%{normalized}%", normalized),
            ).fetchall()
        if not rows:
            return None
        if len(rows) > 1:
            raise ValueError(f"ambiguous candidate_ref: {normalized}")
        return _row_to_dict(rows[0])

    def set_policy_candidate_review_status(
        self,
        *,
        candidate_id: str,
        review_status: str,
        reviewer: str,
        notes: str = "",
    ) -> bool:
        allowed = {"pending_review", "ready_for_promotion", "approved", "rejected"}
        if review_status not in allowed:
            raise ValueError(f"invalid policy candidate review status: {review_status}")
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            row = conn.execute(
                """
                SELECT metadata_json, review_status, row_version
                FROM commodity_policy_candidates WHERE candidate_id = ?
                """,
                (candidate_id,),
            ).fetchone()
            if row is None:
                return False
            metadata = json.loads(row["metadata_json"] or "{}")
            old_hash = _hash_payload(
                {"review_status": row["review_status"], "review": metadata.get("review")}
            )
            metadata["review"] = {
                "reviewer": reviewer,
                "notes": notes,
                "reviewed_at": now,
                "status": review_status,
            }
            new_hash = _hash_payload(
                {"review_status": review_status, "review": metadata.get("review")}
            )
            row_version = int(row["row_version"] or 1) + 1
            conn.execute(
                """
                UPDATE commodity_policy_candidates
                SET review_status = ?, row_version = ?, metadata_json = ?, updated_at = ?
                WHERE candidate_id = ?
                """,
                (review_status, row_version, _json_dumps(metadata), now, candidate_id),
            )
            append_change_record(
                conn,
                config=self.change_watermark_config,
                domain="policy",
                dataset="commodity_policy_candidates",
                change_type="metadata_change",
                business_key={"candidate_id": candidate_id, "review_status": review_status},
                old_hash=old_hash,
                new_hash=new_hash,
                row_version=row_version,
                source=reviewer,
                source_mode="policy_candidate_review",
                changed_at=now,
            )
        return True

    def upsert_series_candidates(
        self,
        candidates: Sequence[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> Dict[str, int]:
        if dry_run:
            return {"inserted": 0, "changed": 0, "unchanged": 0, "would_write": len(candidates)}
        inserted = changed = unchanged = 0
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for item in candidates:
                candidate_id = str(item["candidate_id"])
                payload_hash = _hash_payload(dict(item))
                existing = conn.execute(
                    """
                    SELECT metadata_json, currency, unit, rollout_state, scheduler_eligible
                    FROM commodity_series_candidates
                    WHERE candidate_id = ?
                    """,
                    (candidate_id,),
                ).fetchone()
                old_metadata = json.loads(existing["metadata_json"] or "{}") if existing else {}
                if existing is None:
                    inserted += 1
                elif old_metadata.get("payload_hash") == payload_hash:
                    unchanged += 1
                else:
                    changed += 1
                metadata = dict(item.get("metadata") or {})
                metadata["payload_hash"] = payload_hash
                state = str(item.get("rollout_state") or "discovered")
                diagnostics = dict(item.get("diagnostics") or {})
                if existing is not None:
                    conflicts = {}
                    for field_name in ("currency", "unit"):
                        old_value = str(existing[field_name] or "")
                        new_value = str(item.get(field_name) or "")
                        if old_value and new_value and old_value != new_value:
                            conflicts[field_name] = {"existing": old_value, "candidate": new_value}
                    if conflicts:
                        state = "blocked"
                        diagnostics["metadata_conflicts"] = conflicts
                scheduler_eligible = False
                conn.execute(
                    """
                    INSERT INTO commodity_series_candidates (
                        candidate_id, provider_id, source_profile, source_symbol,
                        proposed_commodity_id, proposed_series_id, name, category,
                        specification, region, frequency, currency, unit,
                        history_start, rollout_state, scheduler_eligible,
                        evidence_json, diagnostics_json, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(candidate_id) DO UPDATE SET
                        provider_id=excluded.provider_id,
                        source_profile=excluded.source_profile,
                        source_symbol=excluded.source_symbol,
                        proposed_commodity_id=excluded.proposed_commodity_id,
                        proposed_series_id=excluded.proposed_series_id,
                        name=excluded.name,
                        category=excluded.category,
                        specification=excluded.specification,
                        region=excluded.region,
                        frequency=excluded.frequency,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        history_start=excluded.history_start,
                        rollout_state=excluded.rollout_state,
                        scheduler_eligible=excluded.scheduler_eligible,
                        evidence_json=excluded.evidence_json,
                        diagnostics_json=excluded.diagnostics_json,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        candidate_id,
                        str(item.get("provider_id") or ""),
                        str(item.get("source_profile") or ""),
                        str(item.get("source_symbol") or ""),
                        str(item.get("proposed_commodity_id") or ""),
                        str(item.get("proposed_series_id") or ""),
                        str(item.get("name") or ""),
                        str(item.get("category") or "commodity"),
                        str(item.get("specification") or ""),
                        str(item.get("region") or ""),
                        str(item.get("frequency") or "daily"),
                        str(item.get("currency") or ""),
                        str(item.get("unit") or ""),
                        item.get("history_start"),
                        state,
                        1 if scheduler_eligible else 0,
                        _json_dumps(dict(item.get("evidence") or {})),
                        _json_dumps(diagnostics),
                        _json_dumps(metadata),
                        now,
                        now,
                    ),
                )
        return {"inserted": inserted, "changed": changed, "unchanged": unchanged, "would_write": 0}

    def delete_series_candidates_by_source_keys(
        self,
        source_keys: Sequence[tuple[str, str]],
        *,
        dry_run: bool = False,
    ) -> int:
        normalized = sorted(
            {
                (str(profile or ""), str(symbol or "").strip().upper())
                for profile, symbol in source_keys
                if profile and symbol
            }
        )
        if not normalized:
            return 0
        placeholders = ",".join("(?, ?)" for _ in normalized)
        params = [value for pair in normalized for value in pair]
        with self.get_connection() as conn:
            count = int(
                conn.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM commodity_series_candidates
                    WHERE (source_profile, UPPER(source_symbol)) IN ({placeholders})
                    """,
                    params,
                ).fetchone()[0]
            )
            if not dry_run and count:
                conn.execute(
                    f"""
                    DELETE FROM commodity_series_candidates
                    WHERE (source_profile, UPPER(source_symbol)) IN ({placeholders})
                    """,
                    params,
                )
        return count

    def resolve_series_candidate(self, candidate_ref: str) -> Optional[Dict[str, Any]]:
        normalized = str(candidate_ref or "").strip()
        if not normalized:
            raise ValueError("candidate_ref is required")
        with self.get_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM commodity_series_candidates
                WHERE candidate_id = ?
                   OR candidate_id LIKE ?
                   OR proposed_series_id = ?
                   OR source_symbol = ?
                ORDER BY updated_at DESC
                """,
                (normalized, f"%{normalized}%", normalized, normalized),
            ).fetchall()
        if not rows:
            return None
        if len(rows) > 1:
            raise ValueError(f"ambiguous series candidate_ref: {normalized}")
        return _row_to_dict(rows[0])

    def upsert_master_governance(
        self,
        records: Sequence[Mapping[str, Any]],
        *,
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {"written": 0, "would_write": len(records)}
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        written = 0
        preserved_verified = 0
        with self.get_connection() as conn:
            for record in records:
                existing = conn.execute(
                    "SELECT governance_status FROM commodity_master_governance WHERE series_id = ?",
                    (record["series_id"],),
                ).fetchone()
                if (
                    existing is not None
                    and str(existing["governance_status"]) == "success"
                    and str(record.get("governance_status") or "blocked") != "success"
                ):
                    preserved_verified += 1
                    logger.warning(
                        "[SpecialCommodityMasterGovernance] preserved last verified record series=%s incoming_status=%s",
                        record["series_id"],
                        record.get("governance_status") or "blocked",
                    )
                    continue
                conn.execute(
                    """
                    INSERT INTO commodity_master_governance (
                        series_id, commodity_id, venue, source_profile,
                        governance_status, quality_flag, source_name,
                        source_frequency, source_currency, source_unit,
                        lifecycle_start, lifecycle_end, evidence_url,
                        evidence_hash, governed_at, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id) DO UPDATE SET
                        commodity_id=excluded.commodity_id,
                        venue=excluded.venue,
                        source_profile=excluded.source_profile,
                        governance_status=excluded.governance_status,
                        quality_flag=excluded.quality_flag,
                        source_name=excluded.source_name,
                        source_frequency=excluded.source_frequency,
                        source_currency=excluded.source_currency,
                        source_unit=excluded.source_unit,
                        lifecycle_start=excluded.lifecycle_start,
                        lifecycle_end=excluded.lifecycle_end,
                        evidence_url=excluded.evidence_url,
                        evidence_hash=excluded.evidence_hash,
                        governed_at=excluded.governed_at,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        record["series_id"],
                        record["commodity_id"],
                        record["venue"],
                        record["source_profile"],
                        record.get("governance_status") or "blocked",
                        record.get("quality_flag") or "unverified",
                        record.get("source_name") or "",
                        record.get("source_frequency") or "",
                        record.get("source_currency") or "",
                        record.get("source_unit") or "",
                        record.get("lifecycle_start"),
                        record.get("lifecycle_end"),
                        _redact_url(str(record.get("evidence_url") or "")),
                        record.get("evidence_hash") or "",
                        record.get("governed_at") or now,
                        _json_dumps(dict(record.get("metadata") or {})),
                        now,
                        now,
                    ),
                )
                written += 1
        return {
            "written": written,
            "would_write": 0,
            "preserved_verified": preserved_verified,
        }

    def upsert_publication_calendar(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        dry_run: bool,
    ) -> Dict[str, int]:
        if dry_run:
            return {"written": 0, "would_write": len(rows)}
        now = resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat()
        with self.get_connection() as conn:
            for row in rows:
                conn.execute(
                    """
                    INSERT INTO commodity_publication_calendar (
                        series_id, observation_date, source_profile, frequency,
                        expected_observation, observed, status, quality_flag,
                        observation_period_start, observation_period_end,
                        expected_release_at, grace_deadline_at,
                        actual_published_at, first_seen_at, available_at,
                        availability_quality, release_status, evidence_url,
                        metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id, observation_date, source_profile) DO UPDATE SET
                        frequency=excluded.frequency,
                        expected_observation=excluded.expected_observation,
                        observed=excluded.observed,
                        status=excluded.status,
                        quality_flag=excluded.quality_flag,
                        observation_period_start=COALESCE(
                            excluded.observation_period_start,
                            commodity_publication_calendar.observation_period_start
                        ),
                        observation_period_end=COALESCE(
                            excluded.observation_period_end,
                            commodity_publication_calendar.observation_period_end
                        ),
                        expected_release_at=COALESCE(
                            excluded.expected_release_at,
                            commodity_publication_calendar.expected_release_at
                        ),
                        grace_deadline_at=COALESCE(
                            excluded.grace_deadline_at,
                            commodity_publication_calendar.grace_deadline_at
                        ),
                        actual_published_at=COALESCE(
                            excluded.actual_published_at,
                            commodity_publication_calendar.actual_published_at
                        ),
                        first_seen_at=CASE
                            WHEN commodity_publication_calendar.first_seen_at IS NULL
                                THEN excluded.first_seen_at
                            WHEN excluded.first_seen_at IS NULL
                                THEN commodity_publication_calendar.first_seen_at
                            WHEN julianday(excluded.first_seen_at) < julianday(
                                commodity_publication_calendar.first_seen_at
                            ) THEN excluded.first_seen_at
                            ELSE commodity_publication_calendar.first_seen_at
                        END,
                        available_at=CASE
                            WHEN commodity_publication_calendar.available_at IS NULL
                                THEN excluded.available_at
                            WHEN excluded.available_at IS NULL
                                THEN commodity_publication_calendar.available_at
                            WHEN julianday(excluded.available_at) < julianday(
                                commodity_publication_calendar.available_at
                            ) THEN excluded.available_at
                            ELSE commodity_publication_calendar.available_at
                        END,
                        availability_quality=CASE
                            WHEN commodity_publication_calendar.available_at IS NULL
                                THEN excluded.availability_quality
                            WHEN excluded.available_at IS NULL
                                THEN commodity_publication_calendar.availability_quality
                            WHEN julianday(excluded.available_at) < julianday(
                                commodity_publication_calendar.available_at
                            ) THEN excluded.availability_quality
                            ELSE commodity_publication_calendar.availability_quality
                        END,
                        release_status=COALESCE(
                            excluded.release_status,
                            commodity_publication_calendar.release_status
                        ),
                        evidence_url=COALESCE(
                            excluded.evidence_url,
                            commodity_publication_calendar.evidence_url
                        ),
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        row["series_id"],
                        row["observation_date"],
                        row["source_profile"],
                        row["frequency"],
                        1 if row.get("expected_observation") else 0,
                        1 if row.get("observed") else 0,
                        row["status"],
                        row.get("quality_flag") or "calendar_governed",
                        row.get("observation_period_start"),
                        row.get("observation_period_end"),
                        row.get("expected_release_at"),
                        row.get("grace_deadline_at"),
                        row.get("actual_published_at"),
                        row.get("first_seen_at"),
                        row.get("available_at"),
                        row.get("availability_quality"),
                        row.get("release_status"),
                        row.get("evidence_url"),
                        _json_dumps(dict(row.get("metadata") or {})),
                        now,
                        now,
                    ),
                )
        return {"written": len(rows), "would_write": 0}
