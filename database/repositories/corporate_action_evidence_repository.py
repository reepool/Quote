"""Corporate-action evidence, document bundle, LLM analysis, and resolved-terms repository."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pandas as pd
from sqlalchemy import func
from sqlalchemy.future import select

from utils import config_manager as default_config_manager
from utils import db_logger as default_db_logger
from utils.date_utils import get_shanghai_time

from ..connection import db_manager as default_db_manager
from ..models import (
    CorporateActionDocumentArtifactDB,
    CorporateActionDocumentPageDB,
    CorporateActionEffectiveDateEvidenceDB,
    CorporateActionLlmAnalysisDB,
    CorporateActionObservationDB,
    CorporateActionResolutionReviewDB,
    CorporateActionResolutionStateDB,
    CorporateActionResolvedTermsDB,
)

GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES = (
    "cninfo_reviewed_official_document",
    "cninfo_announcement_review",
    "cninfo_announcement",
    "cninfo_tdx_xdxr_review",
    "cninfo_tdx_xdxr_operator_review",
    "cninfo_operator_attestation",
)


class CorporateActionEvidenceRepository:
    """Repository for corporate-action evidence, documents, LLM analyses, and states."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
        db_logger: Any = None,
        config_manager: Any = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )

    def _ensure_db_initialized(self) -> None:
        if not self.db.TaskAsyncSessionLocal or not self.db.ApiAsyncSessionLocal:
            self.db.initialize()

    def get_async_session(self, workload: Optional[str] = None):
        """Return an async session routed across api/task pools."""
        if self._session_provider is not None:
            if workload is None:
                return self._session_provider()
            try:
                return self._session_provider(workload=workload)
            except TypeError:
                return self._session_provider()
        self._ensure_db_initialized()
        if workload is None:
            return self.db.get_async_session()
        return self.db.get_async_session(workload=workload)

    @staticmethod
    def _coerce_datetime(value: Any) -> Optional[datetime]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.replace(tzinfo=None)
        if isinstance(value, date):
            return datetime(value.year, value.month, value.day)
        parsed = pd.to_datetime(value, errors="coerce")
        if pd.isna(parsed):
            return None
        if hasattr(parsed, "to_pydatetime"):
            parsed = parsed.to_pydatetime()
        return parsed.replace(tzinfo=None) if isinstance(parsed, datetime) else None

    async def save_corporate_action_effective_date_evidence(
        self,
        evidence_rows: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[str] = None,
    ) -> Dict[str, int]:
        """Idempotently persist derived effective-date evidence."""
        stats = {"inserted": 0, "changed": 0, "unchanged": 0, "failed": 0}
        if not evidence_rows:
            return stats
        try:
            async with self.get_async_session() as session:
                for row in evidence_rows:
                    instrument_id = str(row.get("instrument_id") or "").strip()
                    source_event_key = str(row.get("source_event_key") or "").strip()
                    evidence_source = str(row.get("evidence_source") or "").strip()
                    evidence_key = str(row.get("evidence_key") or "").strip()
                    source_profile = str(row.get("source_profile") or "").strip()
                    if not all((
                        instrument_id,
                        source_event_key,
                        evidence_source,
                        evidence_key,
                        source_profile,
                    )):
                        stats["failed"] += 1
                        continue
                    raw_payload = row.get("raw_payload") or {}
                    resolution_status = str(
                        row.get("resolution_status") or "candidate"
                    ).strip().lower()
                    effective_date = self._coerce_datetime(row.get("effective_date"))
                    if resolution_status not in {"candidate", "resolved", "rejected"}:
                        stats["failed"] += 1
                        continue
                    if resolution_status == "resolved" and effective_date is None:
                        stats["failed"] += 1
                        continue
                    if resolution_status == "resolved" and not str(
                        row.get("date_basis") or ""
                    ).strip():
                        stats["failed"] += 1
                        continue
                    if resolution_status != "resolved":
                        effective_date = None
                    values = {
                        "observation_source": str(
                            row.get("observation_source") or "cninfo"
                        ).lower(),
                        "source_profile": source_profile,
                        "resolution_status": resolution_status,
                        "effective_date": effective_date,
                        "date_basis": row.get("date_basis"),
                        "announcement_id": row.get("announcement_id"),
                        "announcement_title": row.get("announcement_title"),
                        "announcement_time": self._coerce_datetime(
                            row.get("announcement_time")
                        ),
                        "evidence_url": row.get("evidence_url"),
                        "confidence": row.get("confidence"),
                        "ingestion_run_id": ingestion_run_id,
                        "raw_payload_json": json.dumps(
                            raw_payload,
                            ensure_ascii=True,
                            default=str,
                            sort_keys=True,
                        ),
                    }
                    hash_values = {
                        key: value
                        for key, value in values.items()
                        if key != "ingestion_run_id"
                    }
                    values["row_hash"] = hashlib.sha256(
                        json.dumps(
                            hash_values,
                            ensure_ascii=True,
                            default=str,
                            sort_keys=True,
                        ).encode("utf-8")
                    ).hexdigest()
                    existing = (await session.execute(
                        select(CorporateActionEffectiveDateEvidenceDB).where(
                            CorporateActionEffectiveDateEvidenceDB.instrument_id
                            == instrument_id,
                            CorporateActionEffectiveDateEvidenceDB.source_event_key
                            == source_event_key,
                            CorporateActionEffectiveDateEvidenceDB.evidence_source
                            == evidence_source,
                            CorporateActionEffectiveDateEvidenceDB.evidence_key
                            == evidence_key,
                        )
                    )).scalar_one_or_none()
                    if existing is None:
                        session.add(CorporateActionEffectiveDateEvidenceDB(
                            instrument_id=instrument_id,
                            source_event_key=source_event_key,
                            evidence_source=evidence_source,
                            evidence_key=evidence_key,
                            **values,
                        ))
                        stats["inserted"] += 1
                    elif (
                        resolution_status == "candidate"
                        and existing.resolution_status in {"resolved", "rejected"}
                    ):
                        existing.ingestion_run_id = ingestion_run_id
                        existing.updated_at = get_shanghai_time()
                        stats["unchanged"] += 1
                    elif existing.row_hash == values["row_hash"]:
                        existing.ingestion_run_id = ingestion_run_id
                        existing.updated_at = get_shanghai_time()
                        stats["unchanged"] += 1
                    else:
                        for key, value in values.items():
                            setattr(existing, key, value)
                        existing.updated_at = get_shanghai_time()
                        stats["changed"] += 1
                await session.commit()
            return stats
        except Exception as exc:
            self.db_logger.error(
                "Failed to save corporate-action effective-date evidence: %s", exc
            )
            return {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "failed": len(evidence_rows),
            }

    async def save_corporate_action_document_bundle(
        self,
        artifact: Dict[str, Any],
        pages: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Idempotently persist one official document and its page text."""
        announcement_id = str(artifact.get("announcement_id") or "").strip()
        content_hash = str(artifact.get("content_hash") or "").strip().lower()
        source_url = str(artifact.get("source_url") or "").strip()
        archive_path = str(artifact.get("archive_path") or "").strip()
        if not all((announcement_id, content_hash, source_url, archive_path)):
            raise ValueError("document artifact identity and paths are required")
        parser_version = str(artifact.get("parser_version") or "").strip()
        if not parser_version:
            raise ValueError("document artifact parser_version is required")
        async with self.get_async_session() as session:
            existing = (await session.execute(
                select(CorporateActionDocumentArtifactDB).where(
                    CorporateActionDocumentArtifactDB.announcement_id == announcement_id,
                    CorporateActionDocumentArtifactDB.content_hash == content_hash,
                )
            )).scalar_one_or_none()
            values = {
                "announcement_id": announcement_id,
                "source": str(artifact.get("source") or "cninfo").strip().lower(),
                "source_url": source_url,
                "announcement_title": artifact.get("announcement_title"),
                "announcement_time": self._coerce_datetime(
                    artifact.get("announcement_time")
                ),
                "content_hash": content_hash,
                "content_type": artifact.get("content_type"),
                "content_length": int(artifact.get("content_length") or 0),
                "archive_path": archive_path,
                "download_status": str(
                    artifact.get("download_status") or "downloaded"
                ).strip(),
                "extraction_status": str(
                    artifact.get("extraction_status") or "pending"
                ).strip(),
                "parser_version": parser_version,
                "error_message": artifact.get("error_message"),
                "metadata_json": json.dumps(
                    artifact.get("metadata") or {},
                    ensure_ascii=True,
                    sort_keys=True,
                    default=str,
                ),
            }
            if existing is None:
                existing = CorporateActionDocumentArtifactDB(**values)
                session.add(existing)
                await session.flush()
                artifact_status = "inserted"
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
                artifact_status = "unchanged"
            artifact_id = int(existing.id)
            page_count = 0
            for page in pages:
                page_number = int(page.get("page_number") or 0)
                text_value = str(page.get("text") or "").strip()
                page_parser_version = str(
                    page.get("parser_version") or parser_version
                ).strip()
                text_hash = str(page.get("text_hash") or "").strip().lower()
                if page_number < 1 or not text_value or not text_hash:
                    continue
                page_row = (await session.execute(
                    select(CorporateActionDocumentPageDB).where(
                        CorporateActionDocumentPageDB.artifact_id == artifact_id,
                        CorporateActionDocumentPageDB.page_number == page_number,
                        CorporateActionDocumentPageDB.parser_version
                        == page_parser_version,
                    )
                )).scalar_one_or_none()
                page_values = {
                    "artifact_id": artifact_id,
                    "page_number": page_number,
                    "extraction_method": str(
                        page.get("extraction_method") or "native_text"
                    ).strip(),
                    "quality_status": str(
                        page.get("quality_status") or "usable"
                    ).strip(),
                    "text": text_value,
                    "text_hash": text_hash,
                    "character_count": len(text_value),
                    "parser_version": page_parser_version,
                }
                if page_row is None:
                    session.add(CorporateActionDocumentPageDB(**page_values))
                else:
                    for key, value in page_values.items():
                        setattr(page_row, key, value)
                    page_row.updated_at = get_shanghai_time()
                page_count += 1
            await session.commit()
            return {
                "artifact_id": artifact_id,
                "artifact_status": artifact_status,
                "page_count": page_count,
            }

    async def get_corporate_action_document_bundle(
        self,
        *,
        announcement_id: Optional[str] = None,
        content_hash: Optional[str] = None,
        source_event_key: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return document/page metadata, optionally linked to an event candidate."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        async with self.get_async_session() as session:
            filters = []
            if announcement_id:
                filters.append(
                    CorporateActionDocumentArtifactDB.announcement_id
                    == announcement_id
                )
            if content_hash:
                filters.append(
                    CorporateActionDocumentArtifactDB.content_hash == content_hash
                )
            if source_event_key:
                filters.append(
                    select(CorporateActionEffectiveDateEvidenceDB.id).where(
                        CorporateActionEffectiveDateEvidenceDB.source_event_key
                        == source_event_key,
                        CorporateActionEffectiveDateEvidenceDB.announcement_id
                        == CorporateActionDocumentArtifactDB.announcement_id,
                    ).exists()
                )
            artifact_query = select(CorporateActionDocumentArtifactDB).where(*filters)
            total = await session.scalar(
                select(func.count()).select_from(
                    CorporateActionDocumentArtifactDB
                ).where(*filters)
            )
            artifacts = (await session.execute(
                artifact_query.order_by(
                    CorporateActionDocumentArtifactDB.announcement_time,
                    CorporateActionDocumentArtifactDB.id,
                ).offset(normalized_offset).limit(normalized_limit)
            )).scalars().all()
            items = []
            for artifact in artifacts:
                page_rows = (await session.execute(
                    select(CorporateActionDocumentPageDB).where(
                        CorporateActionDocumentPageDB.artifact_id == artifact.id
                    ).order_by(CorporateActionDocumentPageDB.page_number)
                )).scalars().all()
                item = {
                    "artifact_id": artifact.id,
                    "announcement_id": artifact.announcement_id,
                    "source": artifact.source,
                    "source_url": artifact.source_url,
                    "announcement_title": artifact.announcement_title,
                    "announcement_time": artifact.announcement_time,
                    "content_hash": artifact.content_hash,
                    "content_type": artifact.content_type,
                    "content_length": artifact.content_length,
                    "archive_path": artifact.archive_path,
                    "download_status": artifact.download_status,
                    "extraction_status": artifact.extraction_status,
                    "parser_version": artifact.parser_version,
                    "error_message": artifact.error_message,
                    "metadata": json.loads(artifact.metadata_json or "{}"),
                    "pages": [{
                        "page_id": page.id,
                        "page_number": page.page_number,
                        "extraction_method": page.extraction_method,
                        "quality_status": page.quality_status,
                        "text": page.text,
                        "text_hash": page.text_hash,
                        "character_count": page.character_count,
                        "parser_version": page.parser_version,
                    } for page in page_rows],
                }
                items.append(item)
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(artifacts) < total_value,
                "items": items,
            }

    async def save_corporate_action_llm_analysis(
        self,
        row: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Persist one versioned candidate analysis idempotently."""
        analysis_key = str(row.get("analysis_key") or "").strip()
        instrument_id = str(row.get("instrument_id") or "").strip()
        source_event_key = str(row.get("source_event_key") or "").strip()
        input_hash = str(row.get("input_hash") or "").strip().lower()
        if not all((analysis_key, instrument_id, source_event_key, input_hash)):
            raise ValueError("LLM analysis identity is required")
        values = {
            "analysis_key": analysis_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_status": str(row.get("analysis_status") or "manual_required"),
            "validation_status": str(row.get("validation_status") or "failed"),
            "profile": str(row.get("profile") or "semantic_extraction"),
            "model": row.get("model"),
            "source_label": row.get("source_label"),
            "selected_profile": row.get("selected_profile"),
            "route_fingerprint": row.get("route_fingerprint"),
            "lineage_json": json.dumps(
                row.get("lineage") or {}, ensure_ascii=True, sort_keys=True, default=str
            ),
            "failover_count": int(row.get("failover_count") or 0),
            "schema_version": str(row.get("schema_version") or ""),
            "prompt_version": str(row.get("prompt_version") or ""),
            "parser_version": str(row.get("parser_version") or ""),
            "input_hash": input_hash,
            "response_hash": row.get("response_hash"),
            "request_id": row.get("request_id"),
            "artifact_ids_json": json.dumps(
                row.get("artifact_ids") or [], ensure_ascii=True, sort_keys=True
            ),
            "result_json": json.dumps(
                row.get("result") or {}, ensure_ascii=True, sort_keys=True, default=str
            ),
            "gate_results_json": json.dumps(
                row.get("gate_results") or {},
                ensure_ascii=True,
                sort_keys=True,
                default=str,
            ),
            "usage_json": json.dumps(
                row.get("usage") or {}, ensure_ascii=True, sort_keys=True, default=str
            ),
            "latency_ms": row.get("latency_ms"),
            "attempt_count": int(row.get("attempt_count") or 0),
            "error_code": row.get("error_code"),
            "error_message": row.get("error_message"),
            "ingestion_run_id": row.get("ingestion_run_id"),
        }
        async with self.get_async_session() as session:
            existing = await session.scalar(
                select(CorporateActionLlmAnalysisDB).where(
                    CorporateActionLlmAnalysisDB.analysis_key == analysis_key
                )
            )
            if existing is None:
                existing = CorporateActionLlmAnalysisDB(**values)
                session.add(existing)
                status = "inserted"
            elif (
                values["validation_status"] == "failed"
                and existing.validation_status != "failed"
            ):
                status = "unchanged"
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
                status = "updated"
            await session.flush()
            analysis_id = int(existing.id)
            await session.commit()
            return {"analysis_id": analysis_id, "status": status}

    async def get_corporate_action_llm_analyses(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_event_key: Optional[str] = None,
        validation_status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return paginated versioned LLM analysis results."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        async with self.get_async_session() as session:
            filters = []
            if instrument_id:
                filters.append(CorporateActionLlmAnalysisDB.instrument_id == instrument_id)
            if source_event_key:
                filters.append(
                    CorporateActionLlmAnalysisDB.source_event_key == source_event_key
                )
            if validation_status:
                filters.append(
                    CorporateActionLlmAnalysisDB.validation_status == validation_status
                )
            total = await session.scalar(
                select(func.count()).select_from(CorporateActionLlmAnalysisDB).where(*filters)
            )
            rows = (await session.execute(
                select(CorporateActionLlmAnalysisDB).where(*filters).order_by(
                    CorporateActionLlmAnalysisDB.created_at.desc(),
                    CorporateActionLlmAnalysisDB.id.desc(),
                ).offset(normalized_offset).limit(normalized_limit)
            )).scalars().all()
            items = [{
                "analysis_id": row.id,
                "analysis_key": row.analysis_key,
                "instrument_id": row.instrument_id,
                "source_event_key": row.source_event_key,
                "analysis_status": row.analysis_status,
                "validation_status": row.validation_status,
                "profile": row.profile,
                "model": row.model,
                "source_label": row.source_label,
                "selected_profile": row.selected_profile,
                "route_fingerprint": row.route_fingerprint,
                "lineage": json.loads(row.lineage_json or "{}"),
                "failover_count": row.failover_count,
                "schema_version": row.schema_version,
                "prompt_version": row.prompt_version,
                "parser_version": row.parser_version,
                "input_hash": row.input_hash,
                "response_hash": row.response_hash,
                "request_id": row.request_id,
                "artifact_ids": json.loads(row.artifact_ids_json or "[]"),
                "result": json.loads(row.result_json or "{}"),
                "gate_results": json.loads(row.gate_results_json or "{}"),
                "usage": json.loads(row.usage_json or "{}"),
                "latency_ms": row.latency_ms,
                "attempt_count": row.attempt_count,
                "error_code": row.error_code,
                "error_message": row.error_message,
                "ingestion_run_id": row.ingestion_run_id,
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(items) < total_value,
                "items": items,
            }

    async def get_corporate_action_resolved_terms(
        self,
        source_event_keys: List[str],
    ) -> Dict[str, Dict[str, Any]]:
        """Return economic overlays plus explicit review-only no-effect policies."""
        keys = sorted({str(item).strip() for item in source_event_keys if str(item).strip()})
        if not keys:
            return {}
        rows = []
        review_rows = []
        async with self.get_async_session() as session:
            for offset in range(0, len(keys), 400):
                chunk = keys[offset: offset + 400]
                rows.extend((await session.execute(
                    select(CorporateActionResolvedTermsDB).where(
                        CorporateActionResolvedTermsDB.source_event_key.in_(
                            chunk
                        ),
                        CorporateActionResolvedTermsDB.is_active.is_(True),
                    )
                )).scalars().all())
                review_rows.extend((await session.execute(
                    select(CorporateActionResolutionReviewDB).where(
                        CorporateActionResolutionReviewDB.source_event_key.in_(
                            chunk
                        ),
                    ).order_by(
                        CorporateActionResolutionReviewDB.id.desc()
                    )
                )).scalars().all())
        result = {
            row.source_event_key: self._resolved_terms_payload(row)
            for row in rows
        }
        seen_review_events = set()
        for review in review_rows:
            if (
                review.source_event_key in result
                or review.source_event_key in seen_review_events
            ):
                continue
            seen_review_events.add(review.source_event_key)
            if str(review.decision or "").strip() != "resolved":
                continue
            payload = json.loads(review.review_payload_json or "{}")
            if (
                payload.get("resolution_policy")
                != "cninfo_operator_attested_passthrough_v1"
                or str(payload.get("factor_effect") or "").strip().lower()
                != "none"
            ):
                continue
            result[review.source_event_key] = {
                "cash_dividend_per_share": None,
                "bonus_shares_per_share": None,
                "capitalization_shares_per_share": None,
                "rights_shares_per_share": None,
                "rights_price": None,
                "currency": None,
                "resolved_fields": [],
                "evidence": payload,
                "factor_effect": "none",
                "factor_override": None,
                "factor_reference": {},
                "authoritative_override": False,
                "analysis_id": None,
                "review_id": review.id,
            }
        return result

    @staticmethod
    def _resolved_terms_payload(
        row: CorporateActionResolvedTermsDB,
    ) -> Dict[str, Any]:
        evidence = json.loads(row.evidence_json or "{}")
        return {
            "cash_dividend_per_share": row.cash_dividend_per_share,
            "bonus_shares_per_share": row.bonus_shares_per_share,
            "capitalization_shares_per_share": row.capitalization_shares_per_share,
            "rights_shares_per_share": row.rights_shares_per_share,
            "rights_price": row.rights_price,
            "currency": row.currency,
            "resolved_fields": json.loads(row.resolved_fields_json or "[]"),
            "evidence": evidence,
            "factor_effect": str(
                evidence.get("factor_effect") or "normal"
            ).strip().lower(),
            "factor_override": evidence.get("factor_override"),
            "factor_reference": evidence.get("factor_reference") or {},
            "authoritative_override": bool(
                evidence.get("authoritative_override")
            ),
            "analysis_id": row.analysis_id,
            "review_id": row.review_id,
        }

    async def get_corporate_action_resolved_terms_page(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_event_key: Optional[str] = None,
        active_only: bool = True,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return paginated reviewed economic-term overlays."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        filters = []
        if instrument_id:
            filters.append(CorporateActionResolvedTermsDB.instrument_id == instrument_id)
        if source_event_key:
            filters.append(
                CorporateActionResolvedTermsDB.source_event_key == source_event_key
            )
        if active_only:
            filters.append(CorporateActionResolvedTermsDB.is_active.is_(True))
        async with self.get_async_session() as session:
            total = await session.scalar(
                select(func.count()).select_from(CorporateActionResolvedTermsDB).where(
                    *filters
                )
            )
            rows = (await session.execute(
                select(CorporateActionResolvedTermsDB).where(*filters).order_by(
                    CorporateActionResolvedTermsDB.instrument_id,
                    CorporateActionResolvedTermsDB.source_event_key,
                ).offset(normalized_offset).limit(normalized_limit)
            )).scalars().all()
            items = [{
                "resolved_terms_id": row.id,
                "instrument_id": row.instrument_id,
                "source_event_key": row.source_event_key,
                "is_active": bool(row.is_active),
                "created_at": row.created_at,
                "updated_at": row.updated_at,
                **self._resolved_terms_payload(row),
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(items) < total_value,
                "items": items,
            }

    async def upsert_corporate_action_resolution_states(
        self,
        rows: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[str] = None,
    ) -> Dict[str, int]:
        """Persist current event-level governance projections idempotently."""
        allowed_states = {
            "resolved_source", "resolved_evidence", "not_applicable",
            "source_not_supported", "candidate_pending_analysis",
            "validated_candidate", "machine_rework", "document_rework",
            "manual_required",
            "conflict", "non_effective", "superseded",
            "scope_mismatch", "pre_listing",
            "official_archive_unavailable", "archive_gap_ignored",
            "evidence_unavailable", "discovery_pending", "retryable_error",
        }
        counters = {"inserted": 0, "changed": 0, "unchanged": 0, "failed": 0}
        if not rows:
            return counters
        async with self.get_async_session() as session:
            async with session.begin():
                for row in rows:
                    instrument_id = str(row.get("instrument_id") or "").strip()
                    source_event_key = str(row.get("source_event_key") or "").strip()
                    source_profile = str(row.get("source_profile") or "").strip()
                    exchange = str(row.get("exchange") or "").strip().upper()
                    state = str(row.get("resolution_state") or "").strip().lower()
                    if not all((instrument_id, source_event_key, source_profile, exchange)):
                        counters["failed"] += 1
                        continue
                    if state not in allowed_states:
                        raise ValueError(f"unsupported corporate-action resolution state: {state}")
                    values = {
                        "source_profile": source_profile,
                        "action_type": row.get("action_type"),
                        "exchange": exchange,
                        "policy_version": str(row.get("policy_version") or ""),
                        "state_version": str(row.get("state_version") or ""),
                        "resolution_state": state,
                        "is_terminal": bool(row.get("is_terminal")),
                        "factor_blocking": bool(row.get("factor_blocking")),
                        "state_reason": str(row.get("state_reason") or "unknown")[:128],
                        "next_action": str(row.get("next_action") or "unknown")[:64],
                        "candidate_count": max(0, int(row.get("candidate_count") or 0)),
                        "latest_analysis_id": row.get("latest_analysis_id"),
                        "latest_review_id": row.get("latest_review_id"),
                        "resolved_effective_date": self._coerce_datetime(
                            row.get("resolved_effective_date")
                        ),
                        "last_attempt_at": self._coerce_datetime(
                            row.get("last_attempt_at")
                        ),
                        "ingestion_run_id": ingestion_run_id,
                        "diagnostics_json": json.dumps(
                            row.get("diagnostics") or {},
                            ensure_ascii=True,
                            sort_keys=True,
                            default=str,
                        ),
                    }
                    if not values["policy_version"] or not values["state_version"]:
                        raise ValueError("resolution state versions are required")
                    existing = await session.scalar(
                        select(CorporateActionResolutionStateDB).where(
                            CorporateActionResolutionStateDB.instrument_id
                            == instrument_id,
                            CorporateActionResolutionStateDB.source_event_key
                            == source_event_key,
                        )
                    )
                    if existing is None:
                        session.add(CorporateActionResolutionStateDB(
                            instrument_id=instrument_id,
                            source_event_key=source_event_key,
                            **values,
                        ))
                        counters["inserted"] += 1
                        continue
                    if values["last_attempt_at"] is None:
                        values["last_attempt_at"] = existing.last_attempt_at
                    changed = any(getattr(existing, key) != value for key, value in values.items())
                    if changed:
                        for key, value in values.items():
                            setattr(existing, key, value)
                        existing.updated_at = get_shanghai_time()
                        counters["changed"] += 1
                    else:
                        counters["unchanged"] += 1
        return counters

    async def get_corporate_action_resolution_states(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_event_key: Optional[str] = None,
        resolution_state: Optional[str] = None,
        is_terminal: Optional[bool] = None,
        factor_blocking: Optional[bool] = None,
        next_action: Optional[str] = None,
        current_only: bool = True,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return paginated current corporate-action governance states."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        filters = []
        if instrument_id:
            filters.append(CorporateActionResolutionStateDB.instrument_id == instrument_id)
        if source_event_key:
            filters.append(
                CorporateActionResolutionStateDB.source_event_key == source_event_key
            )
        if resolution_state:
            filters.append(
                CorporateActionResolutionStateDB.resolution_state == resolution_state
            )
        if is_terminal is not None:
            filters.append(
                CorporateActionResolutionStateDB.is_terminal.is_(bool(is_terminal))
            )
        if factor_blocking is not None:
            filters.append(
                CorporateActionResolutionStateDB.factor_blocking.is_(
                    bool(factor_blocking)
                )
            )
        if next_action:
            filters.append(CorporateActionResolutionStateDB.next_action == next_action)
        if current_only:
            filters.append(
                CorporateActionResolutionStateDB.source_event_key.in_(
                    select(CorporateActionObservationDB.source_event_key).where(
                        CorporateActionObservationDB.source == "cninfo",
                        CorporateActionObservationDB.is_current.is_(True),
                    )
                )
            )
        async with self.get_async_session() as session:
            total = await session.scalar(
                select(func.count())
                .select_from(CorporateActionResolutionStateDB)
                .where(*filters)
            )
            rows = (await session.execute(
                select(CorporateActionResolutionStateDB)
                .where(*filters)
                .order_by(
                    CorporateActionResolutionStateDB.is_terminal,
                    CorporateActionResolutionStateDB.instrument_id,
                    CorporateActionResolutionStateDB.source_event_key,
                )
                .offset(normalized_offset)
                .limit(normalized_limit)
            )).scalars().all()
            items = [{
                "state_id": row.id,
                "instrument_id": row.instrument_id,
                "source_event_key": row.source_event_key,
                "source_profile": row.source_profile,
                "action_type": row.action_type,
                "exchange": row.exchange,
                "policy_version": row.policy_version,
                "state_version": row.state_version,
                "resolution_state": row.resolution_state,
                "is_terminal": bool(row.is_terminal),
                "factor_blocking": bool(row.factor_blocking),
                "state_reason": row.state_reason,
                "next_action": row.next_action,
                "candidate_count": row.candidate_count,
                "latest_analysis_id": row.latest_analysis_id,
                "latest_review_id": row.latest_review_id,
                "resolved_effective_date": row.resolved_effective_date,
                "last_attempt_at": row.last_attempt_at,
                "ingestion_run_id": row.ingestion_run_id,
                "diagnostics": json.loads(row.diagnostics_json or "{}"),
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(items) < total_value,
                "items": items,
            }

    async def get_corporate_action_effective_date_evidence(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_event_key: Optional[str] = None,
        source_profile: Optional[str] = None,
        evidence_source: Optional[str] = None,
        resolution_status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return paginated special-action effective-date evidence."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        async with self.get_async_session() as session:
            filters = []
            if instrument_id:
                filters.append(
                    CorporateActionEffectiveDateEvidenceDB.instrument_id
                    == instrument_id
                )
            if source_event_key:
                filters.append(
                    CorporateActionEffectiveDateEvidenceDB.source_event_key
                    == source_event_key
                )
            if source_profile:
                filters.append(
                    CorporateActionEffectiveDateEvidenceDB.source_profile
                    == source_profile
                )
            if evidence_source:
                filters.append(
                    CorporateActionEffectiveDateEvidenceDB.evidence_source
                    == evidence_source
                )
            if resolution_status:
                filters.append(
                    CorporateActionEffectiveDateEvidenceDB.resolution_status
                    == resolution_status
                )
            total = await session.scalar(
                select(func.count())
                .select_from(CorporateActionEffectiveDateEvidenceDB)
                .where(*filters)
            )
            rows = (await session.execute(
                select(CorporateActionEffectiveDateEvidenceDB)
                .where(*filters)
                .order_by(
                    CorporateActionEffectiveDateEvidenceDB.instrument_id,
                    CorporateActionEffectiveDateEvidenceDB.source_event_key,
                    CorporateActionEffectiveDateEvidenceDB.announcement_time,
                )
                .offset(normalized_offset)
                .limit(normalized_limit)
            )).scalars().all()
            items = [{
                "instrument_id": row.instrument_id,
                "source_event_key": row.source_event_key,
                "observation_source": row.observation_source,
                "source_profile": row.source_profile,
                "evidence_source": row.evidence_source,
                "evidence_key": row.evidence_key,
                "resolution_status": row.resolution_status,
                "effective_date": row.effective_date,
                "date_basis": row.date_basis,
                "announcement_id": row.announcement_id,
                "announcement_title": row.announcement_title,
                "announcement_time": row.announcement_time,
                "evidence_url": row.evidence_url,
                "confidence": row.confidence,
                "ingestion_run_id": row.ingestion_run_id,
                "raw_payload": json.loads(row.raw_payload_json or "{}"),
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(items) < total_value,
                "items": items,
            }

    async def get_resolved_corporate_action_effective_dates(
        self,
        source_event_keys: List[str],
        *,
        _session: Any = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Return one resolved date per source event for factor derivation."""
        normalized_keys = sorted({
            str(value).strip() for value in source_event_keys if str(value).strip()
        })
        if not normalized_keys:
            return {}
        if _session is None:
            async with self.get_async_session() as session:
                return await self.get_resolved_corporate_action_effective_dates(
                    normalized_keys,
                    _session=session,
                )
        rows = []
        current_reviews_by_event: Dict[
            str, CorporateActionResolutionReviewDB
        ] = {}
        latest_reviews_by_event: Dict[
            str, CorporateActionResolutionReviewDB
        ] = {}
        operator_attestation_events = set()
        session = _session
        for offset in range(0, len(normalized_keys), 400):
            chunk = normalized_keys[offset: offset + 400]
            rows.extend((await session.execute(
                select(CorporateActionEffectiveDateEvidenceDB).where(
                    CorporateActionEffectiveDateEvidenceDB.source_event_key.in_(
                        chunk
                    ),
                    CorporateActionEffectiveDateEvidenceDB.resolution_status
                    == "resolved",
                    CorporateActionEffectiveDateEvidenceDB.observation_source
                    == "cninfo",
                    CorporateActionEffectiveDateEvidenceDB.evidence_source.in_(
                        GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
                    ),
                    CorporateActionEffectiveDateEvidenceDB.effective_date.is_not(
                        None
                    ),
                ).order_by(
                    CorporateActionEffectiveDateEvidenceDB.updated_at.desc(),
                    CorporateActionEffectiveDateEvidenceDB.id.desc(),
                )
            )).scalars().all())
            current_review_rows = (await session.execute(
                select(
                    CorporateActionResolvedTermsDB.source_event_key,
                    CorporateActionResolutionReviewDB,
                )
                .join(
                    CorporateActionResolutionReviewDB,
                    CorporateActionResolutionReviewDB.id
                    == CorporateActionResolvedTermsDB.review_id,
                )
                .where(
                    CorporateActionResolvedTermsDB.source_event_key.in_(
                        chunk
                    ),
                    CorporateActionResolvedTermsDB.is_active.is_(True),
                )
            )).all()
            current_reviews_by_event.update({
                source_event_key: review
                for source_event_key, review in current_review_rows
            })
            review_rows = (await session.execute(
                select(CorporateActionResolutionReviewDB).where(
                    CorporateActionResolutionReviewDB.source_event_key.in_(
                        chunk
                    ),
                ).order_by(
                    CorporateActionResolutionReviewDB.id.desc()
                )
            )).scalars().all()
            for review in review_rows:
                latest_reviews_by_event.setdefault(
                    review.source_event_key,
                    review,
                )
                try:
                    review_payload = json.loads(
                        review.review_payload_json or "{}"
                    )
                except (TypeError, ValueError):
                    review_payload = {}
                if (
                    review_payload.get("resolution_policy")
                    == "cninfo_operator_attested_passthrough_v1"
                ):
                    operator_attestation_events.add(
                        review.source_event_key
                    )
        for source_event_key in operator_attestation_events:
            current_review = latest_reviews_by_event.get(source_event_key)
            if current_review is not None:
                current_reviews_by_event.setdefault(
                    source_event_key,
                    current_review,
                )
        rows_by_event: Dict[str, List[Any]] = {}
        for row in rows:
            rows_by_event.setdefault(row.source_event_key, []).append(row)
        resolved = {}
        for source_event_key, event_rows in rows_by_event.items():
            current_review = current_reviews_by_event.get(source_event_key)
            if current_review is not None:
                if str(current_review.decision or "").strip() != "resolved":
                    continue
                current_review_key = str(
                    current_review.review_key or ""
                ).strip()
                current_evidence_key = str(
                    current_review.evidence_key or ""
                ).strip()
                review_key_rows = []
                for row in event_rows:
                    try:
                        raw_payload = json.loads(row.raw_payload_json or "{}")
                    except (TypeError, ValueError):
                        raw_payload = {}
                    if (
                        current_review_key
                        and str(raw_payload.get("review_key") or "").strip()
                        == current_review_key
                    ):
                        review_key_rows.append(row)
                matching_rows = review_key_rows
                if not matching_rows and current_evidence_key:
                    matching_rows = [
                        row for row in event_rows
                        if str(row.evidence_key or "").strip()
                        == current_evidence_key
                    ]
                if not matching_rows:
                    self.db_logger.warning(
                        "Current corporate-action review has no matching "
                        "resolved evidence: source_event_key=%s review_id=%s",
                        source_event_key,
                        current_review.id,
                    )
                    continue
                event_rows = matching_rows
            dates = {
                row.effective_date.date()
                if isinstance(row.effective_date, datetime)
                else row.effective_date
                for row in event_rows
            }
            if len(dates) != 1:
                self.db_logger.warning(
                    "Conflicting resolved corporate-action dates ignored: "
                    "source_event_key=%s dates=%s",
                    source_event_key,
                    sorted(str(value) for value in dates),
                )
                continue
            row = event_rows[0]
            resolved[source_event_key] = {
                "effective_date": row.effective_date,
                "date_basis": row.date_basis,
                "evidence_source": row.evidence_source,
                "evidence_key": row.evidence_key,
            }
        return resolved
