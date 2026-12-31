"""Corporate-action review queue, review bundles, and CNInfo resolution reset repository."""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pandas as pd
from sqlalchemy import and_, case, delete, func, literal, or_, tuple_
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
from .corporate_action_evidence_repository import (
    GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES,
    CorporateActionEvidenceRepository,
)


class CorporateActionReviewRepository:
    """Repository for corporate-action human/operator review workflows and resets."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
        db_logger: Any = None,
        config_manager: Any = None,
        evidence_repo: Optional[CorporateActionEvidenceRepository] = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )
        self._evidence_repo = evidence_repo

    def _get_evidence_repo(self) -> CorporateActionEvidenceRepository:
        if self._evidence_repo is None:
            self._evidence_repo = CorporateActionEvidenceRepository(
                db=self.db,
                session_provider=self.get_async_session,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        return self._evidence_repo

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

    async def get_corporate_action_review_queue(
        self,
        *,
        instrument_id: Optional[str] = None,
        validation_status: Optional[str] = None,
        review_tier: Optional[str] = None,
        failed_gate: Optional[str] = None,
        gate_signature: Optional[str] = None,
        source_profile: Optional[str] = None,
        action_type: Optional[str] = None,
        event_type: Optional[str] = None,
        reviewed_state: Optional[str] = None,
        include_machine_rework: bool = False,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return latest-analysis review cards with compact official lineage."""
        from data_sources.cninfo_special_action_resolution import (
            deterministic_title_match,
        )

        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        normalized_reviewed_state = str(reviewed_state or "").strip().lower()
        if normalized_reviewed_state not in {"", "reviewed", "unreviewed"}:
            raise ValueError("reviewed_state must be reviewed or unreviewed")
        normalized_failed_gate = str(failed_gate or "").strip()
        if normalized_failed_gate and not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]*", normalized_failed_gate
        ):
            raise ValueError("failed_gate contains unsupported characters")

        latest_analysis = select(
            func.max(CorporateActionLlmAnalysisDB.id).label("analysis_id")
        ).group_by(
            CorporateActionLlmAnalysisDB.instrument_id,
            CorporateActionLlmAnalysisDB.source_event_key,
        ).subquery()
        reviewed_exists = select(CorporateActionResolutionReviewDB.id).where(
            CorporateActionResolutionReviewDB.analysis_id
            == CorporateActionLlmAnalysisDB.id
        ).exists()
        active_candidate_exists = select(
            CorporateActionEffectiveDateEvidenceDB.id
        ).where(
            CorporateActionEffectiveDateEvidenceDB.instrument_id
            == CorporateActionLlmAnalysisDB.instrument_id,
            CorporateActionEffectiveDateEvidenceDB.source_event_key
            == CorporateActionLlmAnalysisDB.source_event_key,
            CorporateActionEffectiveDateEvidenceDB.evidence_source
            == "cninfo_announcement_metadata",
            CorporateActionEffectiveDateEvidenceDB.resolution_status == "candidate",
        ).exists()
        no_current_candidate_state_exists = select(
            CorporateActionResolutionStateDB.id
        ).where(
            CorporateActionResolutionStateDB.instrument_id
            == CorporateActionLlmAnalysisDB.instrument_id,
            CorporateActionResolutionStateDB.source_event_key
            == CorporateActionLlmAnalysisDB.source_event_key,
            CorporateActionResolutionStateDB.state_reason
            == "no_current_implementation_candidate",
        ).exists()
        review_tier_expression = case(
            (
                CorporateActionLlmAnalysisDB.validation_status == "failed",
                literal("machine_rework"),
            ),
            else_=func.coalesce(
                func.json_extract(
                    CorporateActionLlmAnalysisDB.result_json,
                    "$._review_classification.review_tier",
                ),
                literal("deep_review"),
            ),
        )
        gate_signature_expression = case(
            (
                CorporateActionLlmAnalysisDB.validation_status == "failed",
                func.coalesce(
                    CorporateActionLlmAnalysisDB.error_code,
                    literal("analysis_failed"),
                ),
            ),
            else_=func.coalesce(
                func.json_extract(
                    CorporateActionLlmAnalysisDB.result_json,
                    "$._review_classification.gate_signature",
                ),
                literal(""),
            ),
        )
        filters = [
            CorporateActionLlmAnalysisDB.id == latest_analysis.c.analysis_id,
            CorporateActionObservationDB.instrument_id
            == CorporateActionLlmAnalysisDB.instrument_id,
            CorporateActionObservationDB.source_event_key
            == CorporateActionLlmAnalysisDB.source_event_key,
            CorporateActionObservationDB.source == "cninfo",
            CorporateActionObservationDB.is_current.is_(True),
            or_(
                CorporateActionLlmAnalysisDB.validation_status == "failed",
                and_(
                    active_candidate_exists,
                    ~no_current_candidate_state_exists,
                ),
            ),
        ]
        if instrument_id:
            filters.append(
                CorporateActionLlmAnalysisDB.instrument_id == instrument_id
            )
        if validation_status:
            filters.append(
                CorporateActionLlmAnalysisDB.validation_status == validation_status
            )
        if source_profile:
            filters.append(
                CorporateActionObservationDB.source_profile == source_profile
            )
        if action_type:
            filters.append(CorporateActionObservationDB.action_type == action_type)
        if not include_machine_rework:
            filters.append(review_tier_expression != "machine_rework")
        if review_tier:
            filters.append(review_tier_expression == review_tier)
        if normalized_failed_gate:
            filters.append(
                func.json_extract(
                    CorporateActionLlmAnalysisDB.gate_results_json,
                    f'$."{normalized_failed_gate}"',
                ) == 0
            )
        if gate_signature:
            filters.append(gate_signature_expression == gate_signature)
        if event_type:
            filters.append(
                func.json_extract(
                    CorporateActionLlmAnalysisDB.result_json,
                    "$.event_type",
                ) == event_type
            )
        if normalized_reviewed_state == "reviewed":
            filters.append(reviewed_exists)
        elif normalized_reviewed_state == "unreviewed":
            filters.append(~reviewed_exists)

        async with self.get_async_session() as session:
            base_query = select(CorporateActionLlmAnalysisDB.id).select_from(
                CorporateActionLlmAnalysisDB
            ).join(
                latest_analysis,
                CorporateActionLlmAnalysisDB.id == latest_analysis.c.analysis_id,
            ).join(
                CorporateActionObservationDB,
                CorporateActionObservationDB.source_event_key
                == CorporateActionLlmAnalysisDB.source_event_key,
            ).where(*filters)
            total_value = int(await session.scalar(
                select(func.count()).select_from(base_query.subquery())
            ) or 0)
            tier_order_expression = case(
                (review_tier_expression == "quick_review", 0),
                (review_tier_expression == "deep_review", 1),
                (review_tier_expression == "machine_rework", 2),
                else_=3,
            )
            rows = (await session.execute(
                select(
                    CorporateActionLlmAnalysisDB,
                    CorporateActionObservationDB,
                    reviewed_exists.label("is_reviewed"),
                    review_tier_expression.label("review_tier"),
                    gate_signature_expression.label("gate_signature"),
                ).select_from(CorporateActionLlmAnalysisDB).join(
                    latest_analysis,
                    CorporateActionLlmAnalysisDB.id
                    == latest_analysis.c.analysis_id,
                ).join(
                    CorporateActionObservationDB,
                    CorporateActionObservationDB.source_event_key
                    == CorporateActionLlmAnalysisDB.source_event_key,
                ).where(*filters).order_by(
                    tier_order_expression,
                    CorporateActionLlmAnalysisDB.created_at,
                    CorporateActionLlmAnalysisDB.id,
                ).offset(normalized_offset).limit(normalized_limit)
            )).all()

            candidates: list[dict[str, Any]] = []
            for analysis, observation, is_reviewed, item_tier, item_signature in rows:
                result = json.loads(analysis.result_json or "{}")
                gates = json.loads(analysis.gate_results_json or "{}")
                classification = result.get("_review_classification") or {}
                if analysis.validation_status == "failed":
                    item_tier = str(item_tier or "machine_rework")
                    item_signature = str(item_signature or "analysis_failed")
                    review_reasons = [f"analysis_error:{item_signature}"]
                    reason_codes = [
                        "provider_retryable"
                        if any(
                            marker in item_signature
                            for marker in ("retry", "transport", "timeout")
                        )
                        else "provider_or_pipeline_error"
                    ]
                    operator_summary = [
                        "LLM/传输阶段失败，可重试，不应进入人工事实判断。"
                        if reason_codes[0] == "provider_retryable"
                        else "流水线失败，需先修复机器阶段。"
                    ]
                else:
                    item_tier = str(item_tier or "deep_review")
                    item_signature = str(item_signature or "")
                    review_reasons = list(
                        classification.get("review_reasons") or []
                    )
                    reason_codes = list(classification.get("reason_codes") or [])
                    operator_summary = list(
                        classification.get("operator_summary") or []
                    )
                failed_gates = sorted(
                    name for name, passed in gates.items() if not bool(passed)
                )
                candidates.append({
                    "analysis": analysis,
                    "observation": observation,
                    "is_reviewed": bool(is_reviewed),
                    "result": result,
                    "gates": gates,
                    "review_tier": item_tier,
                    "gate_signature": item_signature,
                    "review_reasons": review_reasons,
                    "reason_codes": reason_codes,
                    "operator_summary": operator_summary,
                    "failed_gates": failed_gates,
                })
            selected = candidates
            analysis_ids = [item["analysis"].id for item in selected]
            event_keys = [item["analysis"].source_event_key for item in selected]
            artifact_ids = sorted({
                int(artifact_id)
                for item in selected
                for artifact_id in json.loads(
                    item["analysis"].artifact_ids_json or "[]"
                )
                if str(artifact_id).isdigit()
            })

            reviews_by_analysis: dict[int, list[dict[str, Any]]] = defaultdict(list)
            if analysis_ids:
                review_rows = (await session.execute(
                    select(CorporateActionResolutionReviewDB).where(
                        CorporateActionResolutionReviewDB.analysis_id.in_(analysis_ids)
                    ).order_by(
                        CorporateActionResolutionReviewDB.created_at,
                        CorporateActionResolutionReviewDB.id,
                    )
                )).scalars().all()
                for review in review_rows:
                    reviews_by_analysis[int(review.analysis_id)].append({
                        "review_id": review.id,
                        "decision": review.decision,
                        "reviewer": review.reviewer,
                        "effective_date": review.effective_date,
                        "date_basis": review.date_basis,
                        "notes": review.notes,
                        "created_at": review.created_at,
                    })

            announcements_by_event: dict[str, list[dict[str, Any]]] = defaultdict(list)
            observations_by_event = {
                item["analysis"].source_event_key: item["observation"]
                for item in selected
            }
            if event_keys:
                announcement_rows = (await session.execute(
                    select(CorporateActionEffectiveDateEvidenceDB).where(
                        CorporateActionEffectiveDateEvidenceDB.source_event_key.in_(
                            event_keys
                        ),
                        CorporateActionEffectiveDateEvidenceDB.evidence_source
                        == "cninfo_announcement_metadata",
                    ).order_by(
                        CorporateActionEffectiveDateEvidenceDB.announcement_time,
                        CorporateActionEffectiveDateEvidenceDB.id,
                    )
                )).scalars().all()
                for evidence in announcement_rows:
                    raw_payload = {}
                    try:
                        parsed_payload = json.loads(
                            evidence.raw_payload_json or "{}"
                        )
                        if isinstance(parsed_payload, dict):
                            raw_payload = parsed_payload
                    except (TypeError, ValueError, json.JSONDecodeError):
                        raw_payload = {}
                    persisted_deterministic = raw_payload.get(
                        "deterministic_match"
                    )
                    observation = observations_by_event.get(
                        evidence.source_event_key
                    )
                    current_deterministic = deterministic_title_match(
                        "",
                        getattr(observation, "fiscal_period", None),
                        evidence.announcement_title,
                        getattr(observation, "action_type", None),
                    )
                    deterministic = (
                        current_deterministic
                        if current_deterministic.get("status") != "accepted"
                        or not isinstance(persisted_deterministic, dict)
                        else persisted_deterministic
                    )
                    effective_status = evidence.resolution_status
                    if (
                        effective_status == "candidate"
                        and deterministic.get("status") != "accepted"
                    ):
                        effective_status = "rejected_by_current_policy"
                    announcements_by_event[evidence.source_event_key].append({
                        "evidence_key": evidence.evidence_key,
                        "announcement_id": evidence.announcement_id,
                        "announcement_title": evidence.announcement_title,
                        "announcement_time": evidence.announcement_time,
                        "evidence_url": evidence.evidence_url,
                        "resolution_status": evidence.resolution_status,
                        "effective_status": effective_status,
                        "selection_reasons": raw_payload.get(
                            "selection_reasons"
                        ) or [],
                        "deterministic_match": deterministic,
                        "title_classification": raw_payload.get(
                            "title_classification"
                        ),
                        "search_windows": raw_payload.get(
                            "search_windows"
                        ) or [],
                    })

            artifacts_by_id: dict[int, dict[str, Any]] = {}
            if artifact_ids:
                artifact_rows = (await session.execute(
                    select(CorporateActionDocumentArtifactDB).where(
                        CorporateActionDocumentArtifactDB.id.in_(artifact_ids)
                    )
                )).scalars().all()
                page_rows = (await session.execute(
                    select(CorporateActionDocumentPageDB).where(
                        CorporateActionDocumentPageDB.artifact_id.in_(artifact_ids)
                    )
                )).scalars().all()
                page_metadata: dict[int, list[dict[str, Any]]] = defaultdict(list)
                for page in page_rows:
                    page_metadata[page.artifact_id].append({
                        "page_number": page.page_number,
                        "quality_status": page.quality_status,
                        "text_hash": page.text_hash,
                        "extraction_method": page.extraction_method,
                    })
                for artifact in artifact_rows:
                    artifacts_by_id[artifact.id] = {
                        "artifact_id": artifact.id,
                        "announcement_id": artifact.announcement_id,
                        "announcement_title": artifact.announcement_title,
                        "announcement_time": artifact.announcement_time,
                        "source_url": artifact.source_url,
                        "content_hash": artifact.content_hash,
                        "pages": sorted(
                            page_metadata.get(artifact.id, []),
                            key=lambda page: page["page_number"],
                        ),
                    }

            items = []
            for candidate in selected:
                analysis = candidate["analysis"]
                observation = candidate["observation"]
                result = candidate["result"]
                ids = json.loads(analysis.artifact_ids_json or "[]")
                items.append({
                    "analysis_id": analysis.id,
                    "instrument_id": analysis.instrument_id,
                    "source_event_key": analysis.source_event_key,
                    "validation_status": analysis.validation_status,
                    "review_tier": candidate["review_tier"],
                    "gate_signature": candidate["gate_signature"],
                    "review_reasons": candidate["review_reasons"],
                    "reason_codes": candidate["reason_codes"],
                    "operator_summary": candidate["operator_summary"],
                    "failed_gates": candidate["failed_gates"],
                    "reviewed": candidate["is_reviewed"],
                    "source": {
                        "source_profile": observation.source_profile,
                        "action_type": observation.action_type,
                        "fiscal_period": observation.fiscal_period,
                        "announcement_date": observation.announcement_date,
                        "record_date": observation.record_date,
                        "ex_date": observation.ex_date,
                        "pay_date": observation.pay_date,
                        "share_arrival_date": observation.share_arrival_date,
                        "cash_dividend_per_share": observation.cash_dividend_per_share,
                        "bonus_shares_per_share": observation.bonus_shares_per_share,
                        "capitalization_shares_per_share": (
                            observation.capitalization_shares_per_share
                        ),
                        "rights_shares_per_share": observation.rights_shares_per_share,
                        "rights_price": observation.rights_price,
                        "currency": observation.currency,
                        "description": str(observation.description or "")[:1000] or None,
                    },
                    "proposed": {
                        key: result.get(key)
                        for key in (
                            "event_type", "event_stage", "effective_date",
                            "effective_date_type", "date_basis",
                            "economic_terms", "alternative_dates", "conflicts",
                            "confidence", "reason",
                        )
                    },
                    "evidence": list(result.get("evidence") or []),
                    "announcements": announcements_by_event.get(
                        analysis.source_event_key, []
                    ),
                    "artifacts": [
                        artifacts_by_id[int(artifact_id)]
                        for artifact_id in ids
                        if str(artifact_id).isdigit()
                        and int(artifact_id) in artifacts_by_id
                    ],
                    "usage": json.loads(analysis.usage_json or "{}"),
                    "latency_ms": analysis.latency_ms,
                    "attempt_count": analysis.attempt_count,
                    "lineage": {
                        "profile": analysis.profile,
                        "model": analysis.model,
                        "schema_version": analysis.schema_version,
                        "prompt_version": analysis.prompt_version,
                        "parser_version": analysis.parser_version,
                        "input_hash": analysis.input_hash,
                        "response_hash": analysis.response_hash,
                        "request_id": analysis.request_id,
                        "created_at": analysis.created_at,
                    },
                    "prior_reviews": reviews_by_analysis.get(analysis.id, []),
                })
            return {
                "total": total_value,
                "limit": normalized_limit,
                "offset": normalized_offset,
                "returned": len(items),
                "has_more": normalized_offset + len(items) < total_value,
                "items": items,
            }

    async def save_corporate_action_resolution_review(
        self,
        row: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Persist an explicit resolution review with an idempotent review key."""
        review_key = str(row.get("review_key") or "").strip()
        instrument_id = str(row.get("instrument_id") or "").strip()
        source_event_key = str(row.get("source_event_key") or "").strip()
        reviewer = str(row.get("reviewer") or "").strip()
        decision = str(row.get("decision") or "").strip().lower()
        if not all((review_key, instrument_id, source_event_key, reviewer)):
            raise ValueError("review identity is required")
        if decision not in {"resolved", "rejected", "conflict", "manual_required"}:
            raise ValueError("unsupported corporate-action review decision")
        effective_date = self._coerce_datetime(row.get("effective_date"))
        if decision == "resolved" and not effective_date:
            raise ValueError("resolved review requires effective_date")
        if decision == "resolved" and not str(row.get("date_basis") or "").strip():
            raise ValueError("resolved review requires date_basis")
        values = {
            "review_key": review_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": row.get("analysis_id"),
            "evidence_key": row.get("evidence_key"),
            "decision": decision,
            "effective_date": effective_date,
            "date_basis": row.get("date_basis"),
            "reviewer": reviewer,
            "notes": row.get("notes"),
            "review_payload_json": json.dumps(
                row.get("review_payload") or {},
                ensure_ascii=True,
                sort_keys=True,
                default=str,
            ),
            "supersedes_review_id": row.get("supersedes_review_id"),
        }
        async with self.get_async_session() as session:
            existing = await session.scalar(
                select(CorporateActionResolutionReviewDB).where(
                    CorporateActionResolutionReviewDB.review_key == review_key
                )
            )
            if existing is None:
                existing = CorporateActionResolutionReviewDB(**values)
                session.add(existing)
                status = "inserted"
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
                status = "updated"
            await session.flush()
            review_id = int(existing.id)
            await session.commit()
            return {"review_id": review_id, "status": status}

    async def get_corporate_action_resolution_reviews(
        self,
        *,
        source_event_key: Optional[str] = None,
        decision: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return explicit company-action review decisions."""
        normalized_limit = max(1, min(int(limit), 1000))
        normalized_offset = max(0, int(offset))
        async with self.get_async_session() as session:
            filters = []
            if source_event_key:
                filters.append(
                    CorporateActionResolutionReviewDB.source_event_key == source_event_key
                )
            if decision:
                filters.append(CorporateActionResolutionReviewDB.decision == decision)
            total = await session.scalar(
                select(func.count()).select_from(CorporateActionResolutionReviewDB).where(*filters)
            )
            rows = (await session.execute(
                select(CorporateActionResolutionReviewDB).where(*filters).order_by(
                    CorporateActionResolutionReviewDB.created_at.desc(),
                    CorporateActionResolutionReviewDB.id.desc(),
                ).offset(normalized_offset).limit(normalized_limit)
            )).scalars().all()
            items = [{
                "review_id": row.id,
                "review_key": row.review_key,
                "instrument_id": row.instrument_id,
                "source_event_key": row.source_event_key,
                "analysis_id": row.analysis_id,
                "evidence_key": row.evidence_key,
                "decision": row.decision,
                "effective_date": row.effective_date,
                "date_basis": row.date_basis,
                "reviewer": row.reviewer,
                "notes": row.notes,
                "review_payload": json.loads(row.review_payload_json or "{}"),
                "supersedes_review_id": row.supersedes_review_id,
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

    async def save_corporate_action_resolved_terms(
        self,
        row: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Upsert the latest explicitly reviewed economic-term overlay."""
        instrument_id = str(row.get("instrument_id") or "").strip()
        source_event_key = str(row.get("source_event_key") or "").strip()
        analysis_id = int(row.get("analysis_id") or 0)
        review_id = int(row.get("review_id") or 0)
        if not all((instrument_id, source_event_key, analysis_id, review_id)):
            raise ValueError("resolved-term review identity is required")
        values = {
            "analysis_id": analysis_id,
            "review_id": review_id,
            "cash_dividend_per_share": row.get("cash_dividend_per_share"),
            "bonus_shares_per_share": row.get("bonus_shares_per_share"),
            "capitalization_shares_per_share": row.get("capitalization_shares_per_share"),
            "rights_shares_per_share": row.get("rights_shares_per_share"),
            "rights_price": row.get("rights_price"),
            "currency": row.get("currency"),
            "is_active": bool(row.get("is_active", True)),
            "resolved_fields_json": json.dumps(
                sorted({str(item) for item in row.get("resolved_fields", []) if str(item)}),
                ensure_ascii=True,
            ),
            "evidence_json": json.dumps(
                row.get("evidence") or {}, ensure_ascii=True, sort_keys=True, default=str
            ),
        }
        async with self.get_async_session() as session:
            existing = await session.scalar(
                select(CorporateActionResolvedTermsDB).where(
                    CorporateActionResolvedTermsDB.instrument_id == instrument_id,
                    CorporateActionResolvedTermsDB.source_event_key == source_event_key,
                )
            )
            if existing is None:
                existing = CorporateActionResolvedTermsDB(
                    instrument_id=instrument_id,
                    source_event_key=source_event_key,
                    **values,
                )
                session.add(existing)
                status = "inserted"
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
                status = "updated"
            await session.flush()
            resolved_terms_id = int(existing.id)
            await session.commit()
            return {"resolved_terms_id": resolved_terms_id, "status": status}

    async def save_corporate_action_review_bundle(
        self,
        *,
        review_row: Dict[str, Any],
        terms_row: Optional[Dict[str, Any]] = None,
        evidence_row: Optional[Dict[str, Any]] = None,
        ingestion_run_id: Optional[str] = None,
        reject_if_prior_event_review: bool = False,
    ) -> Dict[str, Any]:
        """Atomically persist a review, optional terms overlay, and evidence."""
        review_key = str(review_row.get("review_key") or "").strip()
        instrument_id = str(review_row.get("instrument_id") or "").strip()
        source_event_key = str(review_row.get("source_event_key") or "").strip()
        reviewer = str(review_row.get("reviewer") or "").strip()
        decision = str(review_row.get("decision") or "").strip().lower()
        raw_analysis_id = review_row.get("analysis_id")
        analysis_id = (
            int(raw_analysis_id)
            if raw_analysis_id not in (None, "", 0, "0")
            else None
        )
        if not all((review_key, instrument_id, source_event_key, reviewer)):
            raise ValueError("review identity is required")
        if terms_row is not None and analysis_id is None:
            raise ValueError("resolved-term overlay requires analysis_id")
        if decision not in {"resolved", "rejected", "conflict", "manual_required"}:
            raise ValueError("unsupported corporate-action review decision")
        effective_date = self._coerce_datetime(review_row.get("effective_date"))
        if decision == "resolved" and effective_date is None:
            raise ValueError("resolved review requires effective_date")
        if decision == "resolved" and not str(
            review_row.get("date_basis") or ""
        ).strip():
            raise ValueError("resolved review requires date_basis")
        review_values = {
            "review_key": review_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": analysis_id,
            "evidence_key": review_row.get("evidence_key"),
            "decision": decision,
            "effective_date": effective_date,
            "date_basis": review_row.get("date_basis"),
            "reviewer": reviewer,
            "notes": review_row.get("notes"),
            "review_payload_json": json.dumps(
                review_row.get("review_payload") or {},
                ensure_ascii=True,
                sort_keys=True,
                default=str,
            ),
            "supersedes_review_id": review_row.get("supersedes_review_id"),
        }
        terms_values = None
        if terms_row is not None:
            terms_values = {
                "analysis_id": analysis_id,
                "cash_dividend_per_share": terms_row.get(
                    "cash_dividend_per_share"
                ),
                "bonus_shares_per_share": terms_row.get(
                    "bonus_shares_per_share"
                ),
                "capitalization_shares_per_share": terms_row.get(
                    "capitalization_shares_per_share"
                ),
                "rights_shares_per_share": terms_row.get(
                    "rights_shares_per_share"
                ),
                "rights_price": terms_row.get("rights_price"),
                "currency": terms_row.get("currency"),
                "is_active": bool(terms_row.get("is_active", True)),
                "resolved_fields_json": json.dumps(
                    sorted({
                        str(item)
                        for item in terms_row.get("resolved_fields", [])
                        if str(item)
                    }),
                    ensure_ascii=True,
                ),
                "evidence_json": json.dumps(
                    terms_row.get("evidence") or {},
                    ensure_ascii=True,
                    sort_keys=True,
                    default=str,
                ),
            }
        if (
            terms_values is not None
            and bool(terms_values["is_active"]) != (decision == "resolved")
        ):
            raise ValueError("resolved-term activation must match review decision")
        if decision == "resolved" and evidence_row is None:
            raise ValueError("resolved review requires effective-date evidence")

        prepared_evidence: Optional[Dict[str, Any]] = None
        if evidence_row is not None:
            evidence_instrument = str(
                evidence_row.get("instrument_id") or ""
            ).strip()
            evidence_event = str(
                evidence_row.get("source_event_key") or ""
            ).strip()
            evidence_source = str(
                evidence_row.get("evidence_source") or ""
            ).strip()
            evidence_key = str(evidence_row.get("evidence_key") or "").strip()
            source_profile = str(
                evidence_row.get("source_profile") or ""
            ).strip()
            if (
                evidence_instrument != instrument_id
                or evidence_event != source_event_key
                or not all((evidence_source, evidence_key, source_profile))
            ):
                raise ValueError("review evidence identity is invalid")
            resolution_status = str(
                evidence_row.get("resolution_status") or ""
            ).strip().lower()
            if resolution_status not in {"resolved", "rejected"}:
                raise ValueError("review evidence must be resolved or rejected")
            expected_resolution = (
                "resolved" if decision == "resolved" else "rejected"
            )
            if resolution_status != expected_resolution:
                raise ValueError("review evidence status must match review decision")
            evidence_effective_date = self._coerce_datetime(
                evidence_row.get("effective_date")
            )
            if resolution_status == "resolved" and evidence_effective_date is None:
                raise ValueError("resolved evidence requires effective_date")
            if resolution_status == "resolved" and not str(
                evidence_row.get("date_basis") or ""
            ).strip():
                raise ValueError("resolved evidence requires date_basis")
            if resolution_status != "resolved":
                evidence_effective_date = None
            evidence_values = {
                "observation_source": str(
                    evidence_row.get("observation_source") or "cninfo"
                ).lower(),
                "source_profile": source_profile,
                "resolution_status": resolution_status,
                "effective_date": evidence_effective_date,
                "date_basis": evidence_row.get("date_basis"),
                "announcement_id": evidence_row.get("announcement_id"),
                "announcement_title": evidence_row.get("announcement_title"),
                "announcement_time": self._coerce_datetime(
                    evidence_row.get("announcement_time")
                ),
                "evidence_url": evidence_row.get("evidence_url"),
                "confidence": evidence_row.get("confidence"),
                "ingestion_run_id": ingestion_run_id,
                "raw_payload_json": json.dumps(
                    evidence_row.get("raw_payload") or {},
                    ensure_ascii=True,
                    default=str,
                    sort_keys=True,
                ),
            }
            evidence_values["row_hash"] = hashlib.sha256(
                json.dumps(
                    {
                        key: value
                        for key, value in evidence_values.items()
                        if key != "ingestion_run_id"
                    },
                    ensure_ascii=True,
                    default=str,
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()
            prepared_evidence = {
                "instrument_id": evidence_instrument,
                "source_event_key": evidence_event,
                "evidence_source": evidence_source,
                "evidence_key": evidence_key,
                "values": evidence_values,
            }

        async with self.get_async_session() as session:
            async with session.begin():
                observation_id = await session.scalar(
                    select(CorporateActionObservationDB.id)
                    .where(
                        CorporateActionObservationDB.instrument_id == instrument_id,
                        CorporateActionObservationDB.source_event_key
                        == source_event_key,
                    )
                    .order_by(
                        CorporateActionObservationDB.is_current.desc(),
                        CorporateActionObservationDB.id.desc(),
                    )
                    .limit(1)
                    .with_for_update()
                )
                if observation_id is None:
                    raise ValueError("reviewed corporate-action observation is missing")
                if reject_if_prior_event_review:
                    prior_review_id = await session.scalar(
                        select(CorporateActionResolutionReviewDB.id)
                        .where(
                            CorporateActionResolutionReviewDB.instrument_id
                            == instrument_id,
                            CorporateActionResolutionReviewDB.source_event_key
                            == source_event_key,
                        )
                        .limit(1)
                    )
                    if prior_review_id is not None:
                        raise ValueError(
                            "corporate-action event already has a review decision"
                        )
                review = await session.scalar(
                    select(CorporateActionResolutionReviewDB).where(
                        CorporateActionResolutionReviewDB.review_key == review_key
                    )
                )
                if review is None:
                    review = CorporateActionResolutionReviewDB(**review_values)
                    session.add(review)
                    review_status = "inserted"
                else:
                    for key, value in review_values.items():
                        setattr(review, key, value)
                    review.updated_at = get_shanghai_time()
                    review_status = "updated"
                await session.flush()
                review_id = int(review.id)

                terms = await session.scalar(
                    select(CorporateActionResolvedTermsDB).where(
                        CorporateActionResolvedTermsDB.instrument_id == instrument_id,
                        CorporateActionResolvedTermsDB.source_event_key
                        == source_event_key,
                    )
                )
                if terms_values is None:
                    if terms is None:
                        terms_write = {
                            "resolved_terms_id": None,
                            "status": "absent",
                        }
                    else:
                        terms_status = (
                            "deactivated" if terms.is_active else "unchanged"
                        )
                        terms.is_active = False
                        terms.updated_at = get_shanghai_time()
                        terms_write = {
                            "resolved_terms_id": int(terms.id),
                            "status": terms_status,
                        }
                else:
                    terms_values["review_id"] = review_id
                    if terms is None:
                        terms = CorporateActionResolvedTermsDB(
                            instrument_id=instrument_id,
                            source_event_key=source_event_key,
                            **terms_values,
                        )
                        session.add(terms)
                        terms_status = "inserted"
                    else:
                        for key, value in terms_values.items():
                            setattr(terms, key, value)
                        terms.updated_at = get_shanghai_time()
                        terms_status = "updated"
                    await session.flush()
                    terms_write = {
                        "resolved_terms_id": int(terms.id),
                        "status": terms_status,
                    }

                evidence_write = None
                if prepared_evidence is not None:
                    evidence = await session.scalar(
                        select(CorporateActionEffectiveDateEvidenceDB).where(
                            CorporateActionEffectiveDateEvidenceDB.instrument_id
                            == prepared_evidence["instrument_id"],
                            CorporateActionEffectiveDateEvidenceDB.source_event_key
                            == prepared_evidence["source_event_key"],
                            CorporateActionEffectiveDateEvidenceDB.evidence_source
                            == prepared_evidence["evidence_source"],
                            CorporateActionEffectiveDateEvidenceDB.evidence_key
                            == prepared_evidence["evidence_key"],
                        )
                    )
                    evidence_values = prepared_evidence["values"]
                    evidence_write = {
                        "inserted": 0,
                        "changed": 0,
                        "unchanged": 0,
                        "failed": 0,
                    }
                    if evidence is None:
                        evidence = CorporateActionEffectiveDateEvidenceDB(
                            instrument_id=prepared_evidence["instrument_id"],
                            source_event_key=prepared_evidence["source_event_key"],
                            evidence_source=prepared_evidence["evidence_source"],
                            evidence_key=prepared_evidence["evidence_key"],
                            **evidence_values,
                        )
                        session.add(evidence)
                        evidence_write["inserted"] = 1
                    elif evidence.row_hash == evidence_values["row_hash"]:
                        evidence.ingestion_run_id = ingestion_run_id
                        evidence.updated_at = get_shanghai_time()
                        evidence_write["unchanged"] = 1
                    else:
                        for key, value in evidence_values.items():
                            setattr(evidence, key, value)
                        evidence.updated_at = get_shanghai_time()
                        evidence_write["changed"] = 1

            return {
                "review": {"review_id": review_id, "status": review_status},
                "terms_write": terms_write,
                "evidence_write": evidence_write,
            }

    async def reset_cninfo_corporate_action_resolution_data(
        self,
        *,
        start_date: date,
        end_date: date,
        exchanges: List[str],
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        include_unanchored: bool = False,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """Preview or remove non-resolved CNInfo resolution development data."""
        normalized_start = self._coerce_datetime(start_date).date()
        normalized_end = self._coerce_datetime(end_date).date()
        if normalized_end < normalized_start:
            raise ValueError("end_date must not be earlier than start_date")
        suffixes = {"SSE": ".SH", "SZSE": ".SZ"}
        normalized_exchanges = sorted({
            str(item).strip().upper() for item in exchanges
            if str(item).strip().upper() in suffixes
        })
        if not normalized_exchanges:
            raise ValueError("reset requires SSE and/or SZSE")
        selected_ids = {
            str(item).strip() for item in (instrument_ids or []) if str(item).strip()
        }
        selected_event_keys = {
            str(item).strip() for item in (source_event_keys or []) if str(item).strip()
        }

        def observation_anchors(row: CorporateActionObservationDB) -> List[date]:
            anchors = [
                value.date() if isinstance(value, datetime) else value
                for value in (
                    row.announcement_date, row.record_date, row.share_arrival_date
                )
                if value is not None
            ]
            match = re.search(r"(19|20)\d{2}", str(row.fiscal_period or ""))
            if not anchors and match:
                anchors.append(date(int(match.group(0)), 12, 31))
            return anchors

        async with self.get_async_session() as session:
            filters = [
                CorporateActionObservationDB.source == "cninfo",
                CorporateActionObservationDB.source_profile.in_((
                    "cninfo_dividend", "cninfo_allotment"
                )),
            ]
            if selected_ids:
                filters.append(CorporateActionObservationDB.instrument_id.in_(selected_ids))
            if selected_event_keys:
                filters.append(
                    CorporateActionObservationDB.source_event_key.in_(selected_event_keys)
                )
            observations = (await session.execute(
                select(CorporateActionObservationDB).where(*filters)
            )).scalars().all()
            allowed_suffixes = tuple(suffixes[item] for item in normalized_exchanges)
            selected_identities = set()
            for row in observations:
                if not row.instrument_id.endswith(allowed_suffixes):
                    continue
                anchors = observation_anchors(row)
                if (
                    bool(selected_event_keys)
                    or any(
                        normalized_start <= anchor <= normalized_end
                        for anchor in anchors
                    )
                    or (
                        not anchors
                        and include_unanchored
                    )
                ):
                    selected_identities.add(
                        (row.instrument_id, row.source_event_key)
                    )
            empty_result = {
                "dry_run": bool(dry_run),
                "selected_events": len(selected_identities),
                "protected_resolved_events": 0,
                "reset_events": 0,
                "deleted": {},
                "selected_instrument_ids": sorted({item[0] for item in selected_identities}),
                "selected_source_event_keys": sorted({item[1] for item in selected_identities}),
                "reset_instrument_ids": [],
                "reset_source_event_keys": [],
                "protected_instrument_ids": [],
                "protected_announcement_ids": [],
            }
            if not selected_identities:
                return empty_result

            evidence_identity = tuple_(
                CorporateActionEffectiveDateEvidenceDB.instrument_id,
                CorporateActionEffectiveDateEvidenceDB.source_event_key,
            )
            protected_rows = (await session.execute(
                select(
                    CorporateActionEffectiveDateEvidenceDB.instrument_id,
                    CorporateActionEffectiveDateEvidenceDB.source_event_key,
                    CorporateActionEffectiveDateEvidenceDB.announcement_id,
                    CorporateActionEffectiveDateEvidenceDB.evidence_source,
                    CorporateActionEffectiveDateEvidenceDB.evidence_key,
                ).where(
                    evidence_identity.in_(selected_identities),
                    CorporateActionEffectiveDateEvidenceDB.observation_source == "cninfo",
                    CorporateActionEffectiveDateEvidenceDB.resolution_status == "resolved",
                    CorporateActionEffectiveDateEvidenceDB.evidence_source.in_(
                        GOVERNED_CORPORATE_ACTION_EFFECTIVE_DATE_EVIDENCE_SOURCES
                    ),
                    CorporateActionEffectiveDateEvidenceDB.effective_date.is_not(None),
                )
            )).all()
            attested_event_keys = {
                row.source_event_key for row in protected_rows
                if row.evidence_source == "cninfo_operator_attestation"
            }
            if attested_event_keys:
                current_dates = (
                    await self._get_evidence_repo().get_resolved_corporate_action_effective_dates(
                        sorted(attested_event_keys),
                        _session=session,
                    )
                )
                protected_rows = [
                    row for row in protected_rows
                    if (
                        row.source_event_key not in attested_event_keys
                        or (
                            current_dates.get(row.source_event_key, {}).get(
                                "evidence_source"
                            ) == row.evidence_source
                            and current_dates.get(
                                row.source_event_key, {}
                            ).get("evidence_key") == row.evidence_key
                        )
                    )
                ]
            protected_identities = {
                (row.instrument_id, row.source_event_key) for row in protected_rows
            }
            reset_identities = selected_identities - protected_identities
            empty_result.update({
                "protected_resolved_events": len(protected_identities),
                "reset_events": len(reset_identities),
                "reset_instrument_ids": sorted({item[0] for item in reset_identities}),
                "reset_source_event_keys": sorted({item[1] for item in reset_identities}),
                "protected_instrument_ids": sorted({
                    item[0] for item in protected_identities
                }),
                "protected_announcement_ids": sorted({
                    str(row.announcement_id) for row in protected_rows if row.announcement_id
                }),
            })
            if not reset_identities:
                return empty_result

            analysis_identity = tuple_(
                CorporateActionLlmAnalysisDB.instrument_id,
                CorporateActionLlmAnalysisDB.source_event_key,
            )
            review_identity = tuple_(
                CorporateActionResolutionReviewDB.instrument_id,
                CorporateActionResolutionReviewDB.source_event_key,
            )
            terms_identity = tuple_(
                CorporateActionResolvedTermsDB.instrument_id,
                CorporateActionResolvedTermsDB.source_event_key,
            )
            state_identity = tuple_(
                CorporateActionResolutionStateDB.instrument_id,
                CorporateActionResolutionStateDB.source_event_key,
            )
            evidence_filter = evidence_identity.in_(reset_identities)
            analysis_filter = analysis_identity.in_(reset_identities)
            review_filter = review_identity.in_(reset_identities)
            terms_filter = terms_identity.in_(reset_identities)
            state_filter = state_identity.in_(reset_identities)

            announcement_ids = set((await session.execute(
                select(CorporateActionEffectiveDateEvidenceDB.announcement_id).where(
                    evidence_filter,
                    CorporateActionEffectiveDateEvidenceDB.announcement_id.is_not(None),
                )
            )).scalars().all())
            artifact_rows = []
            if announcement_ids:
                artifact_rows = (await session.execute(
                    select(CorporateActionDocumentArtifactDB).where(
                        CorporateActionDocumentArtifactDB.announcement_id.in_(announcement_ids)
                    )
                )).scalars().all()
            remaining_evidence_announcements = set()
            if announcement_ids:
                remaining_evidence_announcements = set((await session.execute(
                    select(CorporateActionEffectiveDateEvidenceDB.announcement_id).where(
                        CorporateActionEffectiveDateEvidenceDB.announcement_id.in_(
                            announcement_ids
                        ),
                        ~evidence_filter,
                    )
                )).scalars().all())
            candidate_artifact_ids = {int(row.id) for row in artifact_rows}
            remaining_analysis_artifact_ids = set()
            if candidate_artifact_ids:
                remaining_analysis_rows = (await session.execute(
                    select(CorporateActionLlmAnalysisDB.artifact_ids_json).where(
                        ~analysis_filter
                    )
                )).scalars().all()
                for raw_ids in remaining_analysis_rows:
                    try:
                        parsed_ids = json.loads(raw_ids or "[]")
                    except (TypeError, json.JSONDecodeError):
                        continue
                    remaining_analysis_artifact_ids.update(
                        int(item) for item in parsed_ids if str(item).isdigit()
                    )
            unreferenced_artifact_ids = {
                int(row.id) for row in artifact_rows
                if row.announcement_id not in remaining_evidence_announcements
                and int(row.id) not in remaining_analysis_artifact_ids
            }

            async def row_count(model: Any, clause: Any) -> int:
                return int(await session.scalar(
                    select(func.count()).select_from(model).where(clause)
                ) or 0)

            counts = {
                "resolution_states": await row_count(
                    CorporateActionResolutionStateDB, state_filter
                ),
                "resolved_terms": await row_count(
                    CorporateActionResolvedTermsDB, terms_filter
                ),
                "reviews": await row_count(
                    CorporateActionResolutionReviewDB, review_filter
                ),
                "llm_analyses": await row_count(
                    CorporateActionLlmAnalysisDB, analysis_filter
                ),
                "effective_date_evidence": await row_count(
                    CorporateActionEffectiveDateEvidenceDB, evidence_filter
                ),
                "document_pages": 0,
                "document_artifacts": len(unreferenced_artifact_ids),
            }
            if unreferenced_artifact_ids:
                counts["document_pages"] = await row_count(
                    CorporateActionDocumentPageDB,
                    CorporateActionDocumentPageDB.artifact_id.in_(
                        unreferenced_artifact_ids
                    ),
                )

            if not dry_run:
                await session.execute(delete(CorporateActionResolutionStateDB).where(
                    state_filter
                ))
                await session.execute(delete(CorporateActionResolvedTermsDB).where(
                    terms_filter
                ))
                await session.execute(delete(CorporateActionResolutionReviewDB).where(
                    review_filter
                ))
                await session.execute(delete(CorporateActionLlmAnalysisDB).where(
                    analysis_filter
                ))
                await session.execute(delete(
                    CorporateActionEffectiveDateEvidenceDB
                ).where(evidence_filter))
                if unreferenced_artifact_ids:
                    await session.execute(delete(CorporateActionDocumentPageDB).where(
                        CorporateActionDocumentPageDB.artifact_id.in_(
                            unreferenced_artifact_ids
                        )
                    ))
                    await session.execute(delete(CorporateActionDocumentArtifactDB).where(
                        CorporateActionDocumentArtifactDB.id.in_(
                            unreferenced_artifact_ids
                        )
                    ))
                await session.commit()

            return {**empty_result, "deleted": counts}
