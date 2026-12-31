"""Unified facade for CNInfo corporate-action resolution orchestration & governance.

Migrated from ``data_manager.py``:
- ``_assert_current_cninfo_corporate_action_identity`` (L28886-28976)
- ``_maybe_auto_promote_cninfo_analysis`` (L28978-29079)
- ``_revalidate_resumable_cninfo_analysis`` (L29081-29198)
- ``_persist_revalidated_cninfo_analysis`` (L29200-29248)
- ``_load_cninfo_document_context_repair_source`` (L29250-29283)
- ``_select_cninfo_document_context_repair_pages`` (L29286-29360)
- ``_run_cninfo_candidate_resolution_pipeline`` (L29362-29957)

And delegates cleanly to:
- ``resolution_candidate_runner.analyze_cninfo_corporate_action_candidates``
- ``resolution_inventory.load_cninfo_resolution_governance_inventory``
- ``resolution_governance.reset_cninfo_corporate_action_resolution_governance``
- ``resolution_governance.govern_cninfo_corporate_action_resolutions``
- ``CorporateActionStateMachine`` (stage invariants & audit trail)
"""

from __future__ import annotations

import hashlib
import inspect
import logging
from copy import deepcopy
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Tuple, Union

from corporate_actions.models import CorporateActionStage
from corporate_actions.resolution_candidate_helpers import (
    build_analysis_summary_payload,
    build_llm_failure_record,
    build_llm_success_record,
    build_revalidated_analysis_record,
    build_stored_document_pages,
    effective_llm_requests_per_minute,
    lookup_resumable_analysis,
    make_analysis_key,
    min_member_llm_requests_per_minute,
    select_cninfo_document_context_repair_pages,
)
from corporate_actions.resolution_candidate_runner import (
    analyze_cninfo_corporate_action_candidates as _analyze_candidates,
)
from corporate_actions.resolution_governance import (
    govern_cninfo_corporate_action_resolutions as _govern_resolutions,
    reset_cninfo_corporate_action_resolution_governance as _reset_governance,
)
from corporate_actions.resolution_inventory import (
    load_cninfo_resolution_governance_inventory as _load_inventory,
)
from corporate_actions.state_machine import CorporateActionStateMachine
from utils.code_utils import convert_to_database_format

logger = logging.getLogger("quote_system.corporate_actions.resolution_service")


class CorporateActionResolutionService:
    """High-level facade for CNInfo corporate-action resolution and governance."""

    def __init__(
        self,
        *,
        db_ops: Any = None,
        config: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        research_config: Optional[Mapping[str, Any]] = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
        llm_client_provider: Optional[Callable[[], Any]] = None,
        official_announcement_service_builder: Optional[Callable[..., Any]] = None,
        asymmetric_passthrough_batch_runner: Optional[Callable[..., Any]] = None,
        tdx_asymmetric_match_batch_runner: Optional[Callable[..., Any]] = None,
        review_resolution_runner: Optional[Callable[..., Any]] = None,
        discovery_runner: Optional[Callable[..., Any]] = None,
        factor_rebuilder: Optional[Callable[..., Any]] = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        hooks: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.config = config
        self.data_config: Mapping[str, Any] = (
            data_config if data_config is not None else {}
        )
        self.research_config: Mapping[str, Any] = (
            research_config if research_config is not None else {}
        )
        self.state_machine = (
            state_machine if state_machine is not None else CorporateActionStateMachine()
        )
        self._llm_client_provider = llm_client_provider
        self._llm_client: Any = None
        self._official_announcement_service_builder = (
            official_announcement_service_builder
        )
        self._asymmetric_passthrough_batch_runner = (
            asymmetric_passthrough_batch_runner
        )
        self._tdx_asymmetric_match_batch_runner = (
            tdx_asymmetric_match_batch_runner
        )
        self._review_resolution_runner = review_resolution_runner
        self._discovery_runner = discovery_runner
        self._factor_rebuilder = factor_rebuilder
        self._research_storage_provider = research_storage_provider
        self.hooks: Dict[str, Any] = dict(hooks or {})

    # ------------------------------------------------------------------
    # Dependency / hook helpers
    # ------------------------------------------------------------------

    def _get_hook(self, name: str) -> Any:
        return self.hooks.get(name)

    def _resolve_discovery_runner(self) -> Optional[Callable[..., Any]]:
        return (
            self._get_hook("discover_cninfo_special_action_effective_dates")
            or self._discovery_runner
        )

    def _resolve_review_runner(self) -> Optional[Callable[..., Any]]:
        return (
            self._get_hook("review_cninfo_corporate_action_resolution")
            or self._review_resolution_runner
        )

    def _resolve_factor_rebuilder(self) -> Optional[Callable[..., Any]]:
        return (
            self._get_hook("rebuild_cninfo_primary_adjustment_factors")
            or self._factor_rebuilder
        )

    def _resolve_asymmetric_passthrough_runner(self) -> Optional[Callable[..., Any]]:
        return (
            self._get_hook("review_cninfo_asymmetric_passthrough_batch")
            or self._asymmetric_passthrough_batch_runner
        )

    def _resolve_tdx_asymmetric_match_runner(self) -> Optional[Callable[..., Any]]:
        return (
            self._get_hook("review_cninfo_tdx_asymmetric_match_batch")
            or self._tdx_asymmetric_match_batch_runner
        )

    def _resolve_research_storage_provider(self) -> Optional[Callable[[], Any]]:
        return (
            self._get_hook("research_storage_provider")
            or self._research_storage_provider
        )

    def _resolve_candidate_analyzer(self) -> Callable[..., Any]:
        return (
            self._get_hook("analyze_cninfo_corporate_action_candidates")
            or self.analyze_cninfo_corporate_action_candidates
        )

    def _get_or_create_llm_client(self) -> Any:
        provider = self._get_hook("llm_client_provider") or self._llm_client_provider
        if provider is not None:
            return provider()
        if self._llm_client is None:
            from utils.llm import LlmClient

            self._llm_client = LlmClient(self.config.get_llm_config())
        return self._llm_client

    def _build_official_announcement_acquisition_service(self, **kwargs: Any) -> Any:
        builder = (
            self._get_hook("official_announcement_service_builder")
            or self._official_announcement_service_builder
        )
        if builder is None:
            raise ValueError(
                "official_announcement_service_builder is not configured"
            )
        return builder(**kwargs)

    @staticmethod
    def _effective_llm_requests_per_minute(
        llm_config: Any,
        *,
        profile_name: str,
        business_override: int = 0,
    ) -> Optional[int]:
        return effective_llm_requests_per_minute(
            llm_config,
            profile_name=profile_name,
            business_override=business_override,
        )

    @staticmethod
    def _min_member_llm_requests_per_minute(
        llm_config: Any,
        *,
        profile_name: str,
    ) -> Optional[int]:
        return min_member_llm_requests_per_minute(
            llm_config,
            profile_name=profile_name,
        )

    # ------------------------------------------------------------------
    # Core resolution helpers (migrated from data_manager.py L28886-29360)
    # ------------------------------------------------------------------

    async def _assert_current_cninfo_corporate_action_identity(
        self,
        *,
        instrument_id: str,
        source_event_key: str,
        announcement_ids: Optional[Iterable[str]] = None,
    ) -> None:
        """Reject stale or cross-linked company-action work before a write."""
        hook = self._get_hook("_assert_current_cninfo_corporate_action_identity") or self._get_hook("assert_current_cninfo_corporate_action_identity")
        if hook is not None:
            return await hook(instrument_id=instrument_id, source_event_key=source_event_key, announcement_ids=announcement_ids)
        normalized_instrument = convert_to_database_format(
            str(instrument_id or "").strip()
        )
        normalized_event_key = str(source_event_key or "").strip()
        if not normalized_instrument or not normalized_event_key:
            raise ValueError("CNInfo company-action identity is incomplete")
        execute_read_query = getattr(self.db_ops, "execute_read_query", None)
        if inspect.iscoroutinefunction(execute_read_query):
            rows = await execute_read_query(
                """
                SELECT instrument_id, source_profile
                FROM corporate_action_observations
                WHERE source = 'cninfo'
                  AND is_current = 1
                  AND instrument_id = :instrument_id
                  AND source_event_key = :source_event_key
                """,
                {
                    "instrument_id": normalized_instrument,
                    "source_event_key": normalized_event_key,
                },
            )
        else:
            observations = await self.db_ops.get_corporate_action_observations(
                instrument_id=normalized_instrument,
                source_event_key=normalized_event_key,
                source="cninfo",
                is_current=True,
                limit=2,
                offset=0,
            )
            rows = observations.get("items") or []
        if len(rows) != 1:
            raise ValueError(
                "CNInfo company-action source event is stale or superseded"
            )
        expected_ids = sorted({
            str(value or "").strip()
            for value in (announcement_ids or [])
            if str(value or "").strip()
        })
        if not expected_ids:
            return
        params: Dict[str, Any] = {"source_event_key": normalized_event_key}
        placeholders = []
        for index, announcement_id in enumerate(expected_ids):
            key = f"announcement_{index}"
            params[key] = announcement_id
            placeholders.append(f":{key}")
        if inspect.iscoroutinefunction(execute_read_query):
            evidence_rows = await execute_read_query(
                f"""
                SELECT DISTINCT announcement_id
                FROM corporate_action_effective_date_evidence
                WHERE source_event_key = :source_event_key
                  AND observation_source = 'cninfo'
                  AND evidence_source = 'cninfo_announcement_metadata'
                  AND announcement_id IN ({', '.join(placeholders)})
                """,
                params,
            )
        else:
            evidence = await self.db_ops.get_corporate_action_effective_date_evidence(
                source_event_key=normalized_event_key,
                evidence_source="cninfo_announcement_metadata",
                limit=1000,
                offset=0,
            )
            evidence_rows = [
                item
                for item in (evidence.get("items") or [])
                if str(item.get("announcement_id") or "").strip()
                in set(expected_ids)
            ]
        current_ids = {
            str(item.get("announcement_id") or "").strip()
            for item in evidence_rows
        }
        missing = sorted(set(expected_ids) - current_ids)
        if missing:
            raise ValueError(
                "CNInfo company-action announcement identity is stale: "
                + ",".join(missing)
            )

    async def _maybe_auto_promote_cninfo_analysis(
        self,
        *,
        analysis: Dict[str, Any],
        pages: List[Any],
        enabled: bool,
        dry_run: bool,
    ) -> Dict[str, Any]:
        """Promote one eligible analysis through the governed review transaction."""
        hook = self._get_hook("_maybe_auto_promote_cninfo_analysis") or self._get_hook("maybe_auto_promote_cninfo_analysis")
        if hook is not None:
            return await hook(analysis=analysis, pages=pages, enabled=enabled, dry_run=dry_run)
        from data_sources.cninfo_corporate_action_llm import (
            AUTO_PROMOTION_POLICY_VERSION,
            AUTO_PROMOTION_REVIEWER,
            classify_auto_promotion_eligibility,
        )

        decision = classify_auto_promotion_eligibility(
            result=analysis.get("result") or {},
            gate_results=analysis.get("gate_results") or {},
            validation_status=str(analysis.get("validation_status") or ""),
            schema_version=str(analysis.get("schema_version") or ""),
            parser_version=str(analysis.get("parser_version") or ""),
            pages=pages,
        )
        outcome: Dict[str, Any] = {
            "policy_version": AUTO_PROMOTION_POLICY_VERSION,
            "eligible": bool(decision.get("eligible")),
            "promoted": False,
            "status": "skipped",
            "reason": None,
            "eligibility_reasons": list(decision.get("reasons") or []),
            "evidence_key": decision.get("evidence_key"),
            "analysis_id": int(analysis.get("analysis_id") or 0),
            "source_event_key": analysis.get("source_event_key"),
        }
        if not enabled:
            outcome["reason"] = "auto_promotion_disabled"
            return outcome
        if not outcome["eligible"]:
            outcome["reason"] = (
                outcome["eligibility_reasons"][0]
                if outcome["eligibility_reasons"]
                else "not_eligible"
            )
            return outcome

        try:
            prior_reviews = await self.db_ops.get_corporate_action_resolution_reviews(
                source_event_key=str(analysis.get("source_event_key") or ""),
                limit=1,
                offset=0,
            )
        except Exception as exc:
            outcome.update(
                status="failed",
                reason="prior_review_check_failed",
                error=str(exc),
            )
            return outcome
        if prior_reviews.get("items"):
            outcome["reason"] = "prior_event_review_exists"
            return outcome
        if dry_run:
            outcome["status"] = "eligible_dry_run"
            outcome["reason"] = "dry_run_no_write"
            return outcome
        if outcome["analysis_id"] <= 0:
            outcome.update(status="failed", reason="analysis_id_missing")
            return outcome

        try:
            announcement_ids = {
                str(item.get("announcement_id") or "").strip()
                for item in (analysis.get("result") or {}).get("evidence", [])
                if isinstance(item, dict)
                and str(item.get("announcement_id") or "").strip()
            }
            await self._assert_current_cninfo_corporate_action_identity(
                instrument_id=str(analysis.get("instrument_id") or ""),
                source_event_key=str(analysis.get("source_event_key") or ""),
                announcement_ids=announcement_ids,
            )
            review_runner = self._resolve_review_runner()
            if review_runner is None:
                raise ValueError(
                    "review_resolution_runner is required for auto-promotion"
                )
            review = await review_runner({
                "instrument_id": analysis.get("instrument_id"),
                "source_event_key": analysis.get("source_event_key"),
                "analysis_id": outcome["analysis_id"],
                "evidence_key": decision.get("evidence_key"),
                "decision": "resolved",
                "reviewer": AUTO_PROMOTION_REVIEWER,
                "_require_unreviewed_event": True,
                "notes": (
                    "Automatically promoted after all current-version official "
                    "evidence, semantic, and deterministic gates passed."
                ),
            })
        except Exception as exc:
            outcome.update(
                status="failed",
                reason="governed_review_failed",
                error=str(exc),
            )
            return outcome

        self.state_machine.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=str(analysis.get("source_event_key") or "") or None,
            approved=True,
            reason="auto_promoted_validated_candidate",
            metadata={
                "analysis_id": outcome["analysis_id"],
                "policy_version": AUTO_PROMOTION_POLICY_VERSION,
                "evidence_key": decision.get("evidence_key"),
            },
        )
        outcome.update(
            status="promoted",
            promoted=True,
            review=review.get("review"),
        )
        return outcome

    def _revalidate_resumable_cninfo_analysis(
        self,
        *,
        analysis: Optional[Dict[str, Any]],
        event: Dict[str, Any],
        pages: List[Any],
        allowed_start: date,
        allowed_end: date,
    ) -> Optional[Dict[str, Any]]:
        """Reuse only analyses whose completed semantic output passes current gates."""
        hook = self._get_hook("_revalidate_resumable_cninfo_analysis") or self._get_hook("revalidate_resumable_cninfo_analysis")
        if hook is not None:
            return hook(analysis=analysis, event=event, pages=pages, allowed_start=allowed_start, allowed_end=allowed_end)
        if not analysis:
            return None
        from data_sources.cninfo_corporate_action_llm import (
            PARSER_VERSION,
            validate_analysis,
        )

        result = deepcopy(analysis.get("result") or {})
        verifier = result.get("_semantic_verifier")
        verifier_status = (
            str(verifier.get("status") or "").strip().lower()
            if isinstance(verifier, dict)
            else ""
        )
        if (
            analysis.get("validation_status") == "validated_candidate"
            and analysis.get("parser_version") == PARSER_VERSION
        ):
            return analysis
        if verifier_status != "success":
            logger.info(
                "[CorporateActionResolution] CNInfo resume requires LLM retry: "
                "event=%s prior_validation=%s verifier_status=%s",
                event.get("source_event_key"),
                analysis.get("validation_status"),
                verifier_status or "missing",
            )
            return None
        result["analysis_status"] = "resolved_candidate"
        candidate_titles = [
            str(item.get("announcement_title") or "")
            for item in event.get("candidates") or []
            if isinstance(item, dict)
        ]
        try:
            status, gates, normalized = validate_analysis(
                result,
                instrument_id=str(event.get("instrument_id") or ""),
                source_event_key=str(event.get("source_event_key") or ""),
                pages=pages,
                allowed_start=allowed_start,
                allowed_end=allowed_end,
                source_profile=event.get("source_profile"),
                action_type=event.get("action_type"),
                candidate_titles=candidate_titles,
            )
        except Exception as exc:
            logger.warning(
                "[CorporateActionResolution] CNInfo resume revalidation failed: "
                "event=%s detail=%s",
                event.get("source_event_key"),
                str(exc),
            )
            return None
        if not gates.get("semantic_verification_complete"):
            verified_with_conflicts = False
            if normalized.get("semantic_verifier_conflicts"):
                conflict_free_probe = deepcopy(result)
                conflict_free_probe["semantic_verifier_conflicts"] = []
                try:
                    _, probe_gates, _ = validate_analysis(
                        conflict_free_probe,
                        instrument_id=str(event.get("instrument_id") or ""),
                        source_event_key=str(event.get("source_event_key") or ""),
                        pages=pages,
                        allowed_start=allowed_start,
                        allowed_end=allowed_end,
                        source_profile=event.get("source_profile"),
                        action_type=event.get("action_type"),
                        candidate_titles=candidate_titles,
                    )
                    verified_with_conflicts = bool(
                        probe_gates.get("semantic_verification_complete")
                    )
                except Exception:
                    verified_with_conflicts = False
            if not verified_with_conflicts:
                logger.info(
                    "[CorporateActionResolution] CNInfo resume requires semantic repair: "
                    "event=%s",
                    event.get("source_event_key"),
                )
                return None
        for key, value in result.items():
            if str(key).startswith("_") and key not in normalized:
                normalized[key] = value
        revalidated = dict(analysis)
        revalidated.update({
            "analysis_status": normalized.get("analysis_status"),
            "validation_status": status,
            "parser_version": PARSER_VERSION,
            "result": normalized,
            "gate_results": gates,
            "error_code": None,
            "error_message": None,
            "_resume_revalidated": True,
        })
        logger.info(
            "[CorporateActionResolution] CNInfo prior analysis revalidated: "
            "event=%s status=%s failed_gates=%s",
            event.get("source_event_key"),
            status,
            sorted(key for key, value in gates.items() if not bool(value)),
        )
        return revalidated

    async def _persist_revalidated_cninfo_analysis(
        self,
        *,
        analysis: Dict[str, Any],
        artifact_ids: List[int],
        run_id: str,
        fallback_profile: str,
    ) -> Tuple[Dict[str, Any], bool]:
        hook = self._get_hook("_persist_revalidated_cninfo_analysis") or self._get_hook("persist_revalidated_cninfo_analysis")
        if hook is not None:
            return await hook(analysis=analysis, artifact_ids=artifact_ids, run_id=run_id, fallback_profile=fallback_profile)
        if not analysis.get("_resume_revalidated"):
            return analysis, False
        current_analysis_key = make_analysis_key(
            analysis.get("source_event_key"),
            str(analysis.get("input_hash") or ""),
            str(analysis.get("schema_version") or ""),
        )
        saved = await self.db_ops.save_corporate_action_llm_analysis(
            build_revalidated_analysis_record(
                analysis=analysis,
                current_analysis_key=current_analysis_key,
                artifact_ids=artifact_ids,
                run_id=run_id,
                fallback_profile=fallback_profile,
            )
        )
        updated = dict(analysis)
        updated["analysis_key"] = current_analysis_key
        if isinstance(saved, dict) and saved.get("analysis_id"):
            updated["analysis_id"] = saved["analysis_id"]
        return updated, bool(saved)

    async def _load_cninfo_document_context_repair_source(
        self,
        *,
        instrument_id: str,
        source_event_key: str,
    ) -> Dict[str, Any]:
        """Return the latest incomplete prompt context used to plan one repair."""
        prior = await self.db_ops.get_corporate_action_llm_analyses(
            instrument_id=instrument_id,
            source_event_key=source_event_key,
            limit=1000,
            offset=0,
        )
        for analysis in prior.get("items") or []:
            result = analysis.get("result") or {}
            if not isinstance(result, Mapping):
                continue
            context = result.get("_input_context") or {}
            if (
                not isinstance(context, Mapping)
                or context.get("context_complete") is not False
            ):
                continue
            return {
                "source_analysis_id": analysis.get("analysis_id"),
                "source_input_hash": analysis.get("input_hash"),
                "omitted_sections": list(context.get("omitted_sections") or []),
                "truncated_sections": list(
                    context.get("truncated_sections") or []
                ),
            }
        return {}

    @staticmethod
    def _select_cninfo_document_context_repair_pages(
        pages: Iterable[Any],
        *,
        source_context: Mapping[str, Any],
        max_pages: int,
    ) -> Tuple[List[Any], Dict[str, Any]]:
        """Select a distinct archived-page slice led by prior omissions."""
        return select_cninfo_document_context_repair_pages(
            pages,
            source_context=source_context,
            max_pages=max_pages,
        )

    async def _run_cninfo_candidate_resolution_pipeline(
        self,
        *,
        batch: List[Dict[str, Any]],
        run_id: str,
        resolver: Any,
        pipeline_config: Any,
        normalized_start: date,
        normalized_end: date,
        profile: str,
        configured_profile: Any,
        resume: bool,
        dry_run: bool,
        download_documents: bool,
        run_ocr: bool,
        refresh_documents: bool,
        document_context_repair: bool,
        auto_promote_validated: bool,
        ocr_adapter: Any,
    ) -> Dict[str, Any]:
        """Run candidate events through bounded document, LLM, and write stages."""
        hook = self._get_hook("_run_cninfo_candidate_resolution_pipeline") or self._get_hook("run_cninfo_candidate_resolution_pipeline")
        if hook is not None:
            return await hook(batch=batch, run_id=run_id, resolver=resolver, pipeline_config=pipeline_config, normalized_start=normalized_start, normalized_end=normalized_end, profile=profile, configured_profile=configured_profile, resume=resume, dry_run=dry_run, download_documents=download_documents, run_ocr=run_ocr, refresh_documents=refresh_documents, document_context_repair=document_context_repair, auto_promote_validated=auto_promote_validated, ocr_adapter=ocr_adapter)
        from data_sources.cninfo_corporate_action_documents import (
            CninfoCorporateActionDocumentService,
            CorporateActionPageText,
            select_relevant_pages,
        )
        from data_sources.cninfo_corporate_action_llm import (
            MAX_EVENT_PAGES,
            PARSER_VERSION,
            PROMPT_VERSION,
            REVALIDATABLE_PARSER_VERSIONS,
            SCHEMA_VERSION,
        )
        from data_sources.cninfo_corporate_action_pipeline import (
            CninfoCorporateActionResolutionPipeline,
            CninfoDocumentPreparationStage,
            CorporateActionPipelineStage,
            InventoryPayload,
            PipelineIdentity,
            ResolutionStagePayload,
        )

        doc_service_cls = (
            self._get_hook("cninfo_document_service_cls")
            or CninfoCorporateActionDocumentService
        )
        payload_store: Dict[str, Dict[str, Any]] = {}

        for event in batch:
            self.state_machine.record_transition(
                CorporateActionStage.OBSERVATION,
                CorporateActionStage.RESOLUTION,
                candidate_key=str(event.get("source_event_key") or "") or None,
                reason=f"pipeline_resolution:{run_id}",
                metadata={"mode": "async", "instrument_id": event.get("instrument_id")},
            )

        with TemporaryDirectory(prefix="cninfo_ca_llm_") as temporary_root:
            archive_root = (
                temporary_root
                if dry_run
                else self.data_config.get("data_dir", "data")
            )
            doc_service = doc_service_cls(
                archive_root=Path(archive_root) / "filings" / "corporate_actions",
                ocr_adapter=ocr_adapter if run_ocr else None,
            )
            document_stage = CninfoDocumentPreparationStage(
                service=doc_service,
                download_concurrency=pipeline_config.download_concurrency,
                document_parse_concurrency=(
                    pipeline_config.document_parse_concurrency
                ),
            )

            async def prepare_event(item: Any) -> Any:
                event = dict(item.observation)
                source_event_key = item.identity.source_event_key
                logger.info(
                    "[CorporateActionResolution] CNInfo async document stage started: "
                    "run_id=%s instrument=%s event=%s candidates=%s",
                    run_id,
                    item.identity.instrument_id,
                    source_event_key,
                    len(event.get("candidates") or []),
                )
                pages: List[CorporateActionPageText] = []
                archived_pages: List[CorporateActionPageText] = []
                existing_artifact_ids: List[int] = []
                pending_bundles: List[Tuple[Any, Dict[str, Any]]] = []
                errors: List[Dict[str, Any]] = []
                repair_source = (
                    await self._load_cninfo_document_context_repair_source(
                        instrument_id=item.identity.instrument_id,
                        source_event_key=source_event_key,
                    )
                    if document_context_repair
                    else {}
                )
                for candidate in event.get("candidates") or []:
                    announcement_id = str(
                        candidate.get("announcement_id") or ""
                    ).strip()
                    source_url = str(candidate.get("evidence_url") or "").strip()
                    if not announcement_id or not source_url:
                        errors.append({
                            "source_event_key": source_event_key,
                            "announcement_id": announcement_id,
                            "code": "document_url_missing",
                        })
                        continue
                    try:
                        existing = (
                            await self.db_ops.get_corporate_action_document_bundle(
                                announcement_id=announcement_id,
                                limit=1000,
                                offset=0,
                            )
                        )
                        should_download = bool(download_documents) and (
                            refresh_documents or not existing.get("items")
                        )
                        if should_download:
                            bundle = await document_stage.prepare_bundle(
                                announcement_id=announcement_id,
                                source_url=source_url,
                                title=candidate.get("announcement_title"),
                                announcement_time=candidate.get("announcement_time"),
                            )
                            if document_context_repair:
                                archived_pages.extend(bundle.pages)
                            else:
                                pages.extend(select_relevant_pages(bundle.pages))
                            pending_bundles.append((bundle, dict(candidate)))
                        elif existing.get("items"):
                            stored = existing["items"][-1]
                            stored_pages = build_stored_document_pages(
                                stored,
                                announcement_id=announcement_id,
                                page_text_cls=CorporateActionPageText,
                            )
                            if document_context_repair:
                                archived_pages.extend(stored_pages)
                            else:
                                pages.extend(select_relevant_pages(stored_pages))
                            existing_artifact_ids.append(int(stored["artifact_id"]))
                        else:
                            errors.append({
                                "source_event_key": source_event_key,
                                "announcement_id": announcement_id,
                                "code": "document_download_disabled",
                            })
                    except Exception as exc:
                        error_code = str(exc)
                        if (
                            run_ocr
                            and ocr_adapter is None
                            and error_code == "ocr_unavailable"
                        ):
                            error_code = "ocr_adapter_unconfigured"
                        errors.append({
                            "source_event_key": source_event_key,
                            "announcement_id": announcement_id,
                            "code": error_code,
                        })
                if document_context_repair:
                    pages, repair_lineage = (
                        self._select_cninfo_document_context_repair_pages(
                            archived_pages,
                            source_context=repair_source,
                            max_pages=MAX_EVENT_PAGES,
                        )
                    )
                    event["_document_context_repair"] = repair_lineage
                if not pages and not errors:
                    errors.append({
                        "source_event_key": source_event_key,
                        "code": "document_has_no_usable_pages",
                    })
                reference = f"prepared:{source_event_key}"
                payload_store[reference] = {
                    "event": event,
                    "pages": pages,
                    "existing_artifact_ids": existing_artifact_ids,
                    "pending_bundles": pending_bundles,
                    "document_errors": errors,
                }
                logger.info(
                    "[CorporateActionResolution] CNInfo async document stage completed: "
                    "run_id=%s event=%s pages=%s pending_artifacts=%s "
                    "existing_artifacts=%s errors=%s",
                    run_id,
                    source_event_key,
                    len(pages),
                    len(pending_bundles),
                    len(existing_artifact_ids),
                    len(errors),
                )
                return ResolutionStagePayload(
                    identity=item.identity.advance(
                        CorporateActionPipelineStage.DOCUMENT_PARSE
                    ),
                    payload_ref=reference,
                    metadata={
                        "page_count": len(pages),
                        "document_failures": len(errors),
                    },
                )

            async def analyze_event(prepared: Any) -> Any:
                data = payload_store[prepared.payload_ref]
                event = data["event"]
                pages = data["pages"]
                source_event_key = prepared.identity.source_event_key
                if not pages:
                    current_input_hash = hashlib.sha256(
                        f"{source_event_key}:no_usable_pages".encode("utf-8")
                    ).hexdigest()
                    data.update({
                        "analysis": None,
                        "matching_analysis": None,
                        "analysis_error": None,
                        "input_hash": current_input_hash,
                    })
                else:
                    current_input_hash = resolver.input_hash(event, pages)
                    matching_analysis = None
                    if resume and not dry_run:
                        matching_analysis = await lookup_resumable_analysis(
                            db_ops=self.db_ops,
                            resolver=resolver,
                            event=event,
                            pages=pages,
                            current_input_hash=current_input_hash,
                            schema_version=SCHEMA_VERSION,
                            parser_version=PARSER_VERSION,
                            revalidatable_parser_versions=REVALIDATABLE_PARSER_VERSIONS,
                            revalidate_fn=self._revalidate_resumable_cninfo_analysis,
                            allowed_start=normalized_start,
                            allowed_end=normalized_end,
                        )
                    analysis = None
                    analysis_error = None
                    if matching_analysis is None:
                        logger.info(
                            "[CorporateActionResolution] CNInfo async semantic stage "
                            "started: run_id=%s instrument=%s event=%s pages=%s "
                            "input_hash=%s",
                            run_id,
                            prepared.identity.instrument_id,
                            source_event_key,
                            len(pages),
                            current_input_hash[:16],
                        )
                        try:
                            analysis = await resolver.analyze(
                                event=event,
                                pages=pages,
                                allowed_start=normalized_start,
                                allowed_end=normalized_end,
                            )
                        except Exception as exc:
                            analysis_error = exc
                    data.update({
                        "analysis": analysis,
                        "matching_analysis": matching_analysis,
                        "analysis_error": analysis_error,
                        "input_hash": current_input_hash,
                    })
                reference = f"analyzed:{source_event_key}:{current_input_hash}"
                payload_store[reference] = data
                payload_store.pop(prepared.payload_ref, None)
                return ResolutionStagePayload(
                    identity=prepared.identity.advance(
                        CorporateActionPipelineStage.DETERMINISTIC_VALIDATION,
                        input_hash=current_input_hash,
                        prompt_version=PROMPT_VERSION,
                        schema_version=SCHEMA_VERSION,
                        idempotency_key=make_analysis_key(
                            source_event_key,
                            current_input_hash,
                            SCHEMA_VERSION,
                        ),
                    ),
                    payload_ref=reference,
                )

            async def persist_event(analyzed: Any) -> Dict[str, Any]:
                data = payload_store[analyzed.payload_ref]
                event = data["event"]
                pages = data["pages"]
                source_event_key = analyzed.identity.source_event_key
                artifact_ids = list(data["existing_artifact_ids"])
                expected_announcement_ids = [
                    candidate.get("announcement_id")
                    for candidate in event.get("candidates") or []
                ]
                if not dry_run:
                    await self._assert_current_cninfo_corporate_action_identity(
                        instrument_id=analyzed.identity.instrument_id,
                        source_event_key=source_event_key,
                        announcement_ids=expected_announcement_ids,
                    )
                    for bundle, candidate in data["pending_bundles"]:
                        saved_bundle = (
                            await self.db_ops.save_corporate_action_document_bundle(
                                bundle.artifact_row(
                                    title=candidate.get("announcement_title"),
                                    announcement_time=candidate.get(
                                        "announcement_time"
                                    ),
                                ),
                                [page.to_row() for page in bundle.pages],
                            )
                        )
                        artifact_ids.append(int(saved_bundle["artifact_id"]))
                summary: Dict[str, Any] = {
                    "instrument_id": analyzed.identity.instrument_id,
                    "source_event_key": source_event_key,
                    "document_errors": list(data["document_errors"]),
                    "artifact_ids": artifact_ids,
                    "resumed": False,
                    "analysis": None,
                    "analysis_error": None,
                    "persisted_analysis": False,
                    "promotion": None,
                }
                matching_analysis = data.get("matching_analysis")
                if matching_analysis is not None:
                    if not dry_run:
                        matching_analysis, persisted = (
                            await self._persist_revalidated_cninfo_analysis(
                                analysis=matching_analysis,
                                artifact_ids=artifact_ids,
                                run_id=run_id,
                                fallback_profile=profile,
                            )
                        )
                        summary["persisted_analysis"] = persisted
                    summary["resumed"] = True
                    summary["analysis"] = matching_analysis
                    summary["promotion"] = (
                        await self._maybe_auto_promote_cninfo_analysis(
                            analysis=matching_analysis,
                            pages=pages,
                            enabled=bool(auto_promote_validated),
                            dry_run=False,
                        )
                    )
                    payload_store.pop(analyzed.payload_ref, None)
                    return summary
                analysis_error = data.get("analysis_error")
                if analysis_error is not None:
                    error_code = str(
                        getattr(analysis_error, "code", None) or "llm_failed"
                    )
                    summary["analysis_error"] = {
                        "source_event_key": source_event_key,
                        "code": error_code,
                        "error": str(analysis_error),
                        "attempt_count": getattr(
                            analysis_error, "attempt_count", None
                        ),
                    }
                    if not dry_run:
                        await self._assert_current_cninfo_corporate_action_identity(
                            instrument_id=analyzed.identity.instrument_id,
                            source_event_key=source_event_key,
                            announcement_ids=expected_announcement_ids,
                        )
                        await self.db_ops.save_corporate_action_llm_analysis(
                            build_llm_failure_record(
                                analysis_key=analyzed.identity.idempotency_key,
                                instrument_id=analyzed.identity.instrument_id,
                                source_event_key=source_event_key,
                                profile=profile,
                                schema_version=SCHEMA_VERSION,
                                prompt_version=PROMPT_VERSION,
                                parser_version=PARSER_VERSION,
                                input_hash=analyzed.identity.input_hash,
                                artifact_ids=artifact_ids,
                                exc=analysis_error,
                                error_code=error_code,
                                run_id=run_id,
                            )
                        )
                    payload_store.pop(analyzed.payload_ref, None)
                    return summary
                analysis = data.get("analysis")
                if analysis is None:
                    payload_store.pop(analyzed.payload_ref, None)
                    return summary
                saved = None
                if not dry_run:
                    await self._assert_current_cninfo_corporate_action_identity(
                        instrument_id=analyzed.identity.instrument_id,
                        source_event_key=source_event_key,
                        announcement_ids=expected_announcement_ids,
                    )
                    saved = await self.db_ops.save_corporate_action_llm_analysis(
                        build_llm_success_record(
                            analysis_key=analyzed.identity.idempotency_key,
                            instrument_id=analyzed.identity.instrument_id,
                            source_event_key=source_event_key,
                            profile=profile,
                            schema_version=SCHEMA_VERSION,
                            prompt_version=PROMPT_VERSION,
                            parser_version=PARSER_VERSION,
                            artifact_ids=artifact_ids,
                            analysis=analysis,
                            run_id=run_id,
                        )
                    )
                    summary["persisted_analysis"] = bool(saved)
                summary["analysis"] = build_analysis_summary_payload(
                    saved=saved,
                    instrument_id=analyzed.identity.instrument_id,
                    source_event_key=source_event_key,
                    schema_version=SCHEMA_VERSION,
                    parser_version=PARSER_VERSION,
                    analysis=analysis,
                )
                summary["promotion"] = (
                    await self._maybe_auto_promote_cninfo_analysis(
                        analysis=summary["analysis"],
                        pages=pages,
                        enabled=bool(auto_promote_validated),
                        dry_run=bool(dry_run),
                    )
                )
                payload_store.pop(analyzed.payload_ref, None)
                return summary

            def snapshot_extra() -> Dict[str, Any]:
                resources: Dict[str, Any] = {
                    "documents": document_stage.snapshot(),
                    "payload_store_entries": len(payload_store),
                }
                registry = getattr(
                    getattr(resolver, "client", None),
                    "provider_coordinator_registry",
                    None,
                )
                if registry is not None:
                    resources["providers"] = [
                        value.__dict__ for value in registry.snapshots()
                    ]
                return resources

            pipeline = CninfoCorporateActionResolutionPipeline(
                config=pipeline_config,
                prepare=prepare_event,
                analyze=analyze_event,
                persist=persist_event,
                logger=logger,
                snapshot_extra=snapshot_extra,
            )
            inventory = [
                InventoryPayload(
                    identity=PipelineIdentity(
                        instrument_id=str(event.get("instrument_id") or ""),
                        source_event_key=str(event.get("source_event_key") or ""),
                        run_id=run_id,
                        stage=CorporateActionPipelineStage.INVENTORY,
                        stage_sequence=0,
                        source_profile=str(event.get("source_profile") or ""),
                    ),
                    observation=event,
                )
                for event in batch
            ]
            pipeline_run = await pipeline.run(inventory)
        return {
            "pipeline_run": pipeline_run,
            "event_summaries": [
                outcome.output
                for outcome in pipeline_run.terminal_outcomes
                if outcome.status.value == "success"
                and isinstance(outcome.output, dict)
            ],
            "pipeline_failures": [
                {
                    "source_event_key": outcome.item.business_item_key,
                    "code": outcome.error_code or "pipeline_stage_failed",
                    "error": outcome.error_message or "pipeline stage failed",
                    "stage": outcome.item.stage,
                }
                for outcome in pipeline_run.terminal_outcomes
                if outcome.status.value != "success"
            ],
        }

    # ------------------------------------------------------------------
    # Public delegated operations
    # ------------------------------------------------------------------

    async def analyze_cninfo_corporate_action_candidates(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        max_events: int = 100,
        target_offset: int = 0,
        profile: str = "semantic_extraction",
        verifier_profile: str = "corporate_action_semantic_verification",
        resume: bool = True,
        dry_run: bool = True,
        download_documents: bool = True,
        run_ocr: bool = False,
        refresh_documents: bool = False,
        document_context_repair: bool = False,
        discover_candidates: bool = False,
        auto_promote_validated: bool = True,
        exclude_reviewed_events: bool = False,
        title_max_concurrency: int = 50,
        pipeline: Optional[Dict[str, Any]] = None,
        sample_limit: int = 20,
        llm_client: Any = None,
        ocr_adapter: Any = None,
    ) -> Dict[str, Any]:
        """Analyze CNInfo candidates and promote only fully governed results."""
        return await _analyze_candidates(
            self,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            source_event_keys=source_event_keys,
            max_events=max_events,
            target_offset=target_offset,
            profile=profile,
            verifier_profile=verifier_profile,
            resume=resume,
            dry_run=dry_run,
            download_documents=download_documents,
            run_ocr=run_ocr,
            refresh_documents=refresh_documents,
            document_context_repair=document_context_repair,
            discover_candidates=discover_candidates,
            auto_promote_validated=auto_promote_validated,
            exclude_reviewed_events=exclude_reviewed_events,
            title_max_concurrency=title_max_concurrency,
            pipeline=pipeline,
            sample_limit=sample_limit,
            llm_client=llm_client,
            ocr_adapter=ocr_adapter,
        )

    async def reset_cninfo_corporate_action_resolution_governance(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        include_unanchored: bool = False,
        dry_run: bool = True,
        confirm_reset: bool = False,
    ) -> Dict[str, Any]:
        """Reset non-resolved CNInfo governance artifacts before an LLM rebuild."""
        return await _reset_governance(
            db_ops=self.db_ops,
            research_storage_provider=self._resolve_research_storage_provider(),
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            source_event_keys=source_event_keys,
            include_unanchored=include_unanchored,
            dry_run=dry_run,
            confirm_reset=confirm_reset,
        )

    async def load_cninfo_resolution_governance_inventory(
        self,
        *,
        start_date: date,
        end_date: date,
        exchanges: List[str],
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        scan_status_by_event: Optional[Dict[str, str]] = None,
        error_by_event: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]:
        """Load authoritative layers and derive current unresolved event states."""
        custom_loader = self._get_hook("load_cninfo_resolution_governance_inventory")
        if custom_loader is not None:
            return await custom_loader(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_event_keys=source_event_keys,
                scan_status_by_event=scan_status_by_event,
                error_by_event=error_by_event,
            )
        return await _load_inventory(
            self.db_ops,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            source_event_keys=source_event_keys,
            scan_status_by_event=scan_status_by_event,
            error_by_event=error_by_event,
        )

    _load_cninfo_resolution_governance_inventory = (
        load_cninfo_resolution_governance_inventory
    )

    async def govern_cninfo_corporate_action_resolutions(
        self,
        *,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        scopes: Optional[List[str]] = None,
        max_events: int = 100,
        target_offset: int = 0,
        profile: str = "semantic_extraction",
        verifier_profile: str = "corporate_action_semantic_verification",
        resume: bool = True,
        dry_run: bool = True,
        download_documents: bool = True,
        run_ocr: bool = False,
        refresh_documents: bool = False,
        auto_promote_validated: bool = True,
        exclude_reviewed_events: bool = True,
        retry_evidence_unavailable: bool = False,
        window_before_days: int = 30,
        window_after_days: int = 30,
        max_window_days: int = 180,
        max_anchor_gap_days: int = 60,
        page_size: int = 30,
        max_pages: int = 5,
        request_interval_seconds: float = 0.5,
        per_event_timeout_sec: int = 60,
        classify_titles_with_llm: bool = True,
        title_classification_profile: str = "corporate_action_title_classification",
        title_max_titles_per_request: int = 80,
        title_max_concurrency: int = 50,
        pipeline: Optional[Dict[str, Any]] = None,
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Govern unresolved CNInfo events through bounded reusable stages."""
        return await _govern_resolutions(
            db_ops=self.db_ops,
            config=self.config,
            inventory_loader=self.load_cninfo_resolution_governance_inventory,
            candidate_analyzer=self._resolve_candidate_analyzer(),
            discovery_runner=self._resolve_discovery_runner(),
            hooks=self.hooks,
            factor_rebuilder=self._resolve_factor_rebuilder(),
            asymmetric_passthrough_batch_runner=(
                self._resolve_asymmetric_passthrough_runner()
            ),
            tdx_asymmetric_match_batch_runner=(
                self._resolve_tdx_asymmetric_match_runner()
            ),
            state_machine=self.state_machine,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            source_event_keys=source_event_keys,
            scopes=scopes,
            max_events=max_events,
            target_offset=target_offset,
            profile=profile,
            verifier_profile=verifier_profile,
            resume=resume,
            dry_run=dry_run,
            download_documents=download_documents,
            run_ocr=run_ocr,
            refresh_documents=refresh_documents,
            auto_promote_validated=auto_promote_validated,
            exclude_reviewed_events=exclude_reviewed_events,
            retry_evidence_unavailable=retry_evidence_unavailable,
            window_before_days=window_before_days,
            window_after_days=window_after_days,
            max_window_days=max_window_days,
            max_anchor_gap_days=max_anchor_gap_days,
            page_size=page_size,
            max_pages=max_pages,
            request_interval_seconds=request_interval_seconds,
            per_event_timeout_sec=per_event_timeout_sec,
            classify_titles_with_llm=classify_titles_with_llm,
            title_classification_profile=title_classification_profile,
            title_max_titles_per_request=title_max_titles_per_request,
            title_max_concurrency=title_max_concurrency,
            pipeline=pipeline,
            sample_limit=sample_limit,
        )
