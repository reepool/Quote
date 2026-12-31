"""Corporate-action human review, batch review, and terminal disposition service.

Migrates verbatim from ``data_manager.py``:
- ``review_cninfo_corporate_action_terminal_disposition`` (L32621-32788)
- ``review_cninfo_corporate_action_resolution`` (L32790-33445)
- ``review_cninfo_corporate_action_resolutions_batch`` (L33447-33499)

And delegates cleanly to ``asymmetric_review`` and ``asymmetric_batch_review``
while validating and recording ``RESOLUTION -> REVIEW`` transitions via
``CorporateActionStateMachine``.
"""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import date
from typing import Any, Callable, Dict, List, Mapping, Optional

from corporate_actions.asymmetric_batch_review import (
    review_cninfo_asymmetric_passthrough_batch as _passthrough_batch_impl,
    review_cninfo_tdx_asymmetric_match_batch as _tdx_match_batch_impl,
)
from corporate_actions.asymmetric_review import (
    review_cninfo_asymmetric_manual_override as _manual_override_impl,
    review_cninfo_tdx_asymmetric_operator_approval as _tdx_operator_approval_impl,
)
from corporate_actions.models import CorporateActionStage
from corporate_actions.state_machine import CorporateActionStateMachine
from utils.code_utils import convert_to_database_format


class CorporateActionReviewService:
    """Facade for single, batch, terminal, and asymmetric corporate-action reviews."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        state_machine: Optional[CorporateActionStateMachine] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
        assert_current_identity: Optional[Callable[..., Any]] = None,
        load_governance_inventory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.state_machine = (
            state_machine
            if state_machine is not None
            else CorporateActionStateMachine()
        )
        self._hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})
        self._assert_current_identity = assert_current_identity
        self._load_governance_inventory = load_governance_inventory

    def _resolve_hook(
        self,
        names: tuple[str, ...],
        fallback: Optional[Callable[..., Any]] = None,
    ) -> Callable[..., Any]:
        for name in names:
            hook = self._hooks.get(name)
            if callable(hook):
                return hook
        if callable(fallback):
            return fallback
        raise RuntimeError(
            f"CorporateActionReviewService missing required hook: {names[0]}"
        )

    def _identity_guard(self) -> Callable[..., Any]:
        return self._resolve_hook(
            (
                "assert_current_cninfo_corporate_action_identity",
                "assert_current_identity",
            ),
            self._assert_current_identity,
        )

    def _inventory_loader(self) -> Callable[..., Any]:
        return self._resolve_hook(
            (
                "load_cninfo_resolution_governance_inventory",
                "load_governance_inventory",
            ),
            self._load_governance_inventory,
        )

    def _lazy_inventory_loader(self) -> Callable[..., Any]:
        async def _load(**kwargs: Any) -> Any:
            return await self._inventory_loader()(**kwargs)

        return _load

    # ------------------------------------------------------------------
    # Asymmetric review delegations
    # ------------------------------------------------------------------

    async def review_cninfo_asymmetric_manual_override(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Apply an operator-approved asymmetric CNInfo correction locally."""
        return await _manual_override_impl(
            self.db_ops,
            payload,
            assert_current_identity=self._identity_guard(),
            load_governance_inventory=self._lazy_inventory_loader(),
            state_machine=self.state_machine,
        )

    async def review_cninfo_tdx_asymmetric_operator_approval(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Approve an exact asymmetric event with a TDX date only."""
        return await _tdx_operator_approval_impl(
            self.db_ops,
            payload,
            assert_current_identity=self._identity_guard(),
            load_governance_inventory=self._lazy_inventory_loader(),
            state_machine=self.state_machine,
        )

    async def review_cninfo_asymmetric_passthrough_batch(
        self,
        *,
        items: List[Mapping[str, Any]],
        dry_run: bool,
        exclude_reviewed_events: bool,
        ingestion_run_id: str,
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Review eligible asymmetric CNInfo events from persisted data only."""
        return await _passthrough_batch_impl(
            self.db_ops,
            items=items,
            dry_run=dry_run,
            exclude_reviewed_events=exclude_reviewed_events,
            ingestion_run_id=ingestion_run_id,
            sample_limit=sample_limit,
            state_machine=self.state_machine,
        )

    async def _review_cninfo_asymmetric_passthrough_batch(
        self,
        *,
        items: List[Mapping[str, Any]],
        dry_run: bool,
        exclude_reviewed_events: bool,
        ingestion_run_id: str,
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Compatibility alias matching legacy DataManager naming."""
        return await self.review_cninfo_asymmetric_passthrough_batch(
            items=items,
            dry_run=dry_run,
            exclude_reviewed_events=exclude_reviewed_events,
            ingestion_run_id=ingestion_run_id,
            sample_limit=sample_limit,
        )

    async def review_cninfo_tdx_asymmetric_match_batch(
        self,
        *,
        items: List[Mapping[str, Any]],
        start_date: date,
        end_date: date,
        exchanges: List[str],
        dry_run: bool,
        exclude_reviewed_events: bool,
        ingestion_run_id: str,
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Approve only unique persisted CNInfo/TDX special-event matches."""
        return await _tdx_match_batch_impl(
            self.db_ops,
            items=items,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            dry_run=dry_run,
            exclude_reviewed_events=exclude_reviewed_events,
            ingestion_run_id=ingestion_run_id,
            sample_limit=sample_limit,
            state_machine=self.state_machine,
        )

    async def _review_cninfo_tdx_asymmetric_match_batch(
        self,
        *,
        items: List[Mapping[str, Any]],
        start_date: date,
        end_date: date,
        exchanges: List[str],
        dry_run: bool,
        exclude_reviewed_events: bool,
        ingestion_run_id: str,
        sample_limit: int,
    ) -> Dict[str, Any]:
        """Compatibility alias matching legacy DataManager naming."""
        return await self.review_cninfo_tdx_asymmetric_match_batch(
            items=items,
            start_date=start_date,
            end_date=end_date,
            exchanges=exchanges,
            dry_run=dry_run,
            exclude_reviewed_events=exclude_reviewed_events,
            ingestion_run_id=ingestion_run_id,
            sample_limit=sample_limit,
        )

    # ------------------------------------------------------------------
    # Terminal disposition, single resolution review, and batch review
    # ------------------------------------------------------------------

    async def review_cninfo_corporate_action_terminal_disposition(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Persist an operator-confirmed no-factor disposition without a date."""
        instrument_id = convert_to_database_format(
            str(payload.get("instrument_id") or "").strip()
        )
        source_event_key = str(
            payload.get("source_event_key") or ""
        ).strip()
        reviewer = str(payload.get("reviewer") or "").strip()
        terminal_reason = str(
            payload.get("terminal_reason") or ""
        ).strip().lower()
        notes = str(payload.get("notes") or "").strip()
        expected_row_hash = str(
            payload.get("expected_row_hash") or ""
        ).strip()
        operator_attestation = payload.get("operator_attestation")
        allowed_terminal_reasons = {
            "archive_gap_ignored",
            "non_effective",
            "pre_listing",
            "scope_mismatch",
        }
        if not all((
            instrument_id,
            source_event_key,
            reviewer,
            terminal_reason,
            expected_row_hash,
        )):
            raise ValueError(
                "instrument_id, source_event_key, reviewer, terminal_reason, "
                "and expected_row_hash are required"
            )
        if terminal_reason not in allowed_terminal_reasons:
            raise ValueError(
                "unsupported terminal corporate-action disposition: "
                + terminal_reason
            )
        if len(reviewer) > 128:
            raise ValueError("reviewer exceeds 128 characters")
        if len(notes) > 4000:
            raise ValueError("notes exceeds 4000 characters")
        if not isinstance(operator_attestation, dict) or not operator_attestation:
            raise ValueError(
                "operator_attestation is required for a terminal disposition"
            )

        await self._identity_guard()(
            instrument_id=instrument_id,
            source_event_key=source_event_key,
        )
        observations = await self.db_ops.get_corporate_action_observations(
            instrument_id=instrument_id,
            source_event_key=source_event_key,
            source="cninfo",
            include_inactive=False,
            limit=10,
            offset=0,
        )
        current_rows = [
            item
            for item in observations.get("items", [])
            if bool(item.get("is_current", True))
        ]
        if len(current_rows) != 1:
            raise RuntimeError(
                "terminal disposition requires exactly one current CNInfo "
                "observation"
            )
        observation = current_rows[0]
        actual_row_hash = str(observation.get("row_hash") or "")
        if actual_row_hash != expected_row_hash:
            raise RuntimeError(
                "current CNInfo observation row hash drifted for "
                + source_event_key
            )

        review_payload = {
            "resolution_policy": (
                "cninfo_operator_terminal_disposition_v1"
            ),
            "terminal_reason": terminal_reason,
            "source_row_hash": actual_row_hash,
            "operator_attestation": operator_attestation,
            "effective_date_intentionally_absent": True,
            "raw_cninfo_observation_modified": False,
            "production_factor_modified": False,
        }
        review_key = hashlib.sha256(json.dumps({
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "decision": "rejected",
            "reviewer": reviewer,
            "notes": notes,
            "review_payload": review_payload,
        }, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
        ingestion_run_id = (
            "cninfo_terminal_" + review_key[:16]
        )
        self.state_machine.validate_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=False,
            reason=f"terminal_disposition:{terminal_reason}",
        )
        review_write = (
            await self.db_ops.save_corporate_action_resolution_review({
                "review_key": review_key,
                "instrument_id": instrument_id,
                "source_event_key": source_event_key,
                "analysis_id": None,
                "evidence_key": None,
                "decision": "rejected",
                "effective_date": None,
                "date_basis": None,
                "reviewer": reviewer,
                "notes": notes,
                "review_payload": review_payload,
                "supersedes_review_id": payload.get(
                    "supersedes_review_id"
                ),
            })
        )
        self.state_machine.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=False,
            reason=f"terminal_disposition:{terminal_reason}",
        )
        exchange = (
            "SZSE" if instrument_id.endswith(".SZ")
            else "SSE" if instrument_id.endswith(".SH")
            else ""
        )
        if not exchange:
            raise ValueError(
                "terminal CNInfo disposition supports SSE/SZSE only"
            )
        refreshed_inventory = (
            await self._inventory_loader()(
                start_date=date.min,
                end_date=date.max,
                exchanges=[exchange],
                instrument_ids=[instrument_id],
                source_event_keys=[source_event_key],
            )
        )
        if len(refreshed_inventory) != 1:
            raise RuntimeError(
                "terminal CNInfo disposition state refresh did not return "
                "exactly one event"
            )
        refreshed_state = refreshed_inventory[0]
        if refreshed_state.get("resolution_state") != terminal_reason:
            raise RuntimeError(
                "terminal CNInfo disposition projected an unexpected state: "
                + str(refreshed_state.get("resolution_state") or "")
            )
        state_write = (
            await self.db_ops.upsert_corporate_action_resolution_states(
                refreshed_inventory,
                ingestion_run_id=ingestion_run_id,
            )
        )
        if int(state_write.get("failed", 0) or 0) > 0:
            raise RuntimeError(
                "terminal CNInfo disposition state refresh failed"
            )
        return {
            "status": "success",
            "review": review_write,
            "resolution_state": refreshed_state,
            "state_write": state_write,
            "raw_observation_modified": False,
            "production_factor_modified": False,
        }

    async def review_cninfo_corporate_action_resolution(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Persist an evidence-bound review without changing raw CNInfo facts."""
        from data_sources.cninfo_corporate_action_documents import (
            CorporateActionPageText,
        )
        from data_sources.cninfo_corporate_action_llm import (
            analysis_result_for_schema_validation,
            analysis_schema_for_version,
            canonical_supported_economic_fields,
            normalize_analysis_result,
            official_quote_supports_date,
            validate_analysis,
        )
        from utils.llm import LlmSchemaValidationError
        from utils.llm.schema import validate_data

        instrument_id = convert_to_database_format(str(payload.get("instrument_id") or "").strip())
        source_event_key = str(payload.get("source_event_key") or "").strip()
        reviewer = str(payload.get("reviewer") or "").strip()
        decision = str(payload.get("decision") or "").strip().lower()
        analysis_id = int(payload.get("analysis_id") or 0)
        evidence_key = str(payload.get("evidence_key") or "").strip()
        archived_context_value = payload.get(
            "acknowledge_archived_context", False
        )
        if not isinstance(archived_context_value, bool):
            raise ValueError(
                "acknowledge_archived_context must be a boolean"
            )
        acknowledge_archived_context = archived_context_value
        if not all((instrument_id, source_event_key, reviewer, decision, analysis_id)):
            raise ValueError("instrument_id, source_event_key, analysis_id, decision, and reviewer are required")
        if len(reviewer) > 128:
            raise ValueError("reviewer exceeds 128 characters")
        if len(str(payload.get("notes") or "")) > 4000:
            raise ValueError("notes exceeds 4000 characters")
        await self._identity_guard()(
            instrument_id=instrument_id,
            source_event_key=source_event_key,
            announcement_ids=(evidence_key,) if evidence_key else (),
        )
        analyses = await self.db_ops.get_corporate_action_llm_analyses(
            instrument_id=instrument_id,
            source_event_key=source_event_key,
            limit=1000,
            offset=0,
        )
        analysis = next(
            (item for item in analyses.get("items", []) if int(item.get("analysis_id") or 0) == analysis_id),
            None,
        )
        if analysis is None:
            raise ValueError("analysis_id does not belong to the requested event")
        original_result = deepcopy(analysis.get("result") or {})
        original_classification = original_result.get("_review_classification") or {}
        original_input_context = original_result.get("_input_context") or {}
        if not isinstance(original_input_context, dict):
            original_input_context = {}
        original_context_complete = original_input_context.get(
            "context_complete", True
        )
        if acknowledge_archived_context and decision != "resolved":
            raise ValueError(
                "archived context acknowledgement is supported only for "
                "resolved reviews"
            )
        if (
            acknowledge_archived_context
            and original_classification.get("review_tier") != "quick_review"
        ):
            raise ValueError(
                "archived context acknowledgement requires quick_review tier"
            )
        if (
            payload.get("_batch_review")
            and decision == "resolved"
            and original_classification.get("review_tier") != "quick_review"
        ):
            raise ValueError("batch resolved review requires quick_review tier")
        corrected_result = payload.get("corrected_result")
        if corrected_result is not None and decision != "resolved":
            raise ValueError("corrected_result is supported only for resolved reviews")
        if corrected_result is not None and not isinstance(corrected_result, dict):
            raise ValueError("corrected_result must be an object")
        allowed_corrections = {
            "event_type",
            "effective_date",
            "effective_date_type",
            "date_basis",
            "economic_terms",
            "evidence",
            "alternative_dates",
            "date_facts",
            "economic_primitives",
            "conflicts",
        }
        unsupported_corrections = sorted(
            set((corrected_result or {}).keys()) - allowed_corrections
        )
        if unsupported_corrections:
            raise ValueError(
                "unsupported corrected_result fields: "
                + ", ".join(unsupported_corrections)
            )
        effective_date = payload.get("effective_date")
        date_basis = str(payload.get("date_basis") or "").strip() or None
        selected_evidence = None
        resolved_source_profile = None
        post_gate_results = None
        post_validation_status = None
        validated_result = original_result
        archived_pages_reloaded: Dict[str, int] = {}
        archived_context_lineage: List[Dict[str, Any]] = []
        archived_context_hash: Optional[str] = None
        if decision == "resolved":
            if analysis.get("validation_status") not in {
                "validated_candidate", "manual_required",
            }:
                raise ValueError(
                    "resolved review requires a candidate analysis"
                )
            proposed_result = analysis_result_for_schema_validation(
                original_result
            )
            if corrected_result:
                proposed_result.update(deepcopy(corrected_result))
            proposed_result.update({
                "schema_version": original_result.get("schema_version"),
                "instrument_id": instrument_id,
                "source_event_key": source_event_key,
                "event_match": True,
                "analysis_status": "resolved_candidate",
            })
            normalized_proposed = normalize_analysis_result(proposed_result)
            try:
                validate_data(
                    normalized_proposed,
                    analysis_schema_for_version(
                        normalized_proposed.get("schema_version")
                    ),
                )
            except (LlmSchemaValidationError, ValueError) as exc:
                raise ValueError("corrected_result does not match the analysis schema") from exc
            if not evidence_key:
                raise ValueError(
                    "resolved review requires evidence_key"
                )

            observation_page = await self.db_ops.get_corporate_action_observations(
                instrument_id=instrument_id,
                source_event_key=source_event_key,
                source="cninfo",
                include_inactive=True,
                limit=10,
                offset=0,
            )
            observation = next(iter(observation_page.get("items", [])), None)
            if observation is None:
                raise ValueError("stored CNInfo observation is missing")
            candidate_page = await self.db_ops.get_corporate_action_effective_date_evidence(
                instrument_id=instrument_id,
                source_event_key=source_event_key,
                evidence_source="cninfo_announcement_metadata",
                limit=1000,
                offset=0,
            )
            candidates = candidate_page.get("items", [])
            candidate_by_announcement = {
                str(item.get("announcement_id") or ""): item
                for item in candidates
                if str(item.get("announcement_id") or "")
            }
            if acknowledge_archived_context:
                if original_context_complete is not False:
                    raise ValueError(
                        "archived context acknowledgement requires an "
                        "incomplete original context"
                    )
                candidates_available = original_input_context.get(
                    "candidates_available"
                )
                candidates_included = original_input_context.get(
                    "candidates_included"
                )
                candidate_metadata_omitted = original_input_context.get(
                    "candidate_metadata_omitted"
                )
                if (
                    candidate_metadata_omitted != 0
                    or candidates_available is None
                    or candidates_included is None
                    or candidates_available != candidates_included
                ):
                    raise ValueError(
                        "archived context acknowledgement requires complete "
                        "candidate metadata"
                    )
            pages: list[CorporateActionPageText] = []
            announcement_ids = sorted({
                str(item.get("announcement_id") or "").strip()
                for item in normalized_proposed.get("evidence", [])
                if isinstance(item, dict)
                and str(item.get("announcement_id") or "").strip()
            })
            unsupported_announcements = sorted(
                set(announcement_ids) - set(candidate_by_announcement)
            )
            if unsupported_announcements:
                raise ValueError(
                    "corrected evidence is not linked to the requested event: "
                    + ", ".join(unsupported_announcements)
                )
            for announcement_id in announcement_ids:
                documents = await self.db_ops.get_corporate_action_document_bundle(
                    announcement_id=announcement_id,
                    limit=1000,
                    offset=0,
                )
                if (
                    acknowledge_archived_context
                    and bool(documents.get("has_more"))
                ):
                    raise ValueError(
                        "archived official document list is incomplete: "
                        + announcement_id
                    )
                announcement_page_count = 0
                complete_artifact_found = False
                for artifact in documents.get("items", []):
                    artifact_pages = artifact.get("pages", [])
                    page_lineage = [
                        {
                            "page_number": int(
                                page.get("page_number") or 0
                            ),
                            "text_hash": str(
                                page.get("text_hash") or ""
                            ),
                            "parser_version": str(
                                page.get("parser_version")
                                or artifact.get("parser_version")
                                or ""
                            ),
                            "extraction_method": str(
                                page.get("extraction_method") or ""
                            ),
                            "quality_status": str(
                                page.get("quality_status") or ""
                            ),
                            "character_count": int(
                                page.get("character_count")
                                or len(str(page.get("text") or ""))
                            ),
                        }
                        for page in sorted(
                            artifact_pages,
                            key=lambda value: (
                                int(value.get("page_number") or 0),
                                str(value.get("text_hash") or ""),
                            ),
                        )
                    ]
                    archived_context_lineage.append({
                        "artifact_id": int(
                            artifact.get("artifact_id") or 0
                        ),
                        "announcement_id": announcement_id,
                        "content_hash": str(
                            artifact.get("content_hash") or ""
                        ),
                        "parser_version": str(
                            artifact.get("parser_version") or ""
                        ),
                        "download_status": str(
                            artifact.get("download_status") or ""
                        ),
                        "extraction_status": str(
                            artifact.get("extraction_status") or ""
                        ),
                        "pages": page_lineage,
                    })
                    if (
                        acknowledge_archived_context
                        and str(artifact.get("download_status") or "")
                        == "downloaded"
                        and str(artifact.get("extraction_status") or "")
                        == "extracted"
                        and isinstance(artifact_pages, list)
                        and artifact_pages
                    ):
                        complete_artifact_found = True
                    for page in artifact_pages:
                        if acknowledge_archived_context and (
                            int(page.get("page_number") or 0) < 1
                            or not str(page.get("text") or "").strip()
                            or not str(page.get("text_hash") or "").strip()
                        ):
                            raise ValueError(
                                "archived official page is incomplete: "
                                + announcement_id
                            )
                        pages.append(CorporateActionPageText(
                            page_number=int(page.get("page_number") or 0),
                            text=str(page.get("text") or ""),
                            text_hash=str(page.get("text_hash") or ""),
                            announcement_id=announcement_id,
                            extraction_method=str(
                                page.get("extraction_method") or "native_text"
                            ),
                            quality_status=str(
                                page.get("quality_status") or "usable"
                            ),
                        ))
                        announcement_page_count += 1
                if (
                    acknowledge_archived_context
                    and not complete_artifact_found
                ):
                    raise ValueError(
                        "complete archived official pages are missing: "
                        + announcement_id
                    )
                archived_pages_reloaded[
                    announcement_id
                ] = announcement_page_count
            if not pages:
                raise ValueError("archived official pages are missing")
            archived_context_lineage.sort(key=lambda item: (
                str(item.get("announcement_id") or ""),
                int(item.get("artifact_id") or 0),
                str(item.get("content_hash") or ""),
            ))
            archived_context_hash = hashlib.sha256(json.dumps(
                archived_context_lineage,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")).hexdigest()
            allowed_start_value = original_input_context.get("allowed_start")
            allowed_end_value = original_input_context.get("allowed_end")
            post_validation_status, post_gate_results, validated_result = validate_analysis(
                normalized_proposed,
                instrument_id=instrument_id,
                source_event_key=source_event_key,
                pages=pages,
                allowed_start=(
                    date.fromisoformat(str(allowed_start_value)[:10])
                    if allowed_start_value else None
                ),
                allowed_end=(
                    date.fromisoformat(str(allowed_end_value)[:10])
                    if allowed_end_value else None
                ),
                source_profile=observation.get("source_profile"),
                action_type=observation.get("action_type"),
                candidate_titles=tuple(
                    str(item.get("announcement_title") or "")
                    for item in candidates
                ),
                context_complete=(
                    True
                    if acknowledge_archived_context
                    else bool(original_context_complete)
                ),
            )
            if post_validation_status != "validated_candidate" or not all(
                bool(value) for value in post_gate_results.values()
            ):
                failed = sorted(
                    name for name, passed in post_gate_results.items()
                    if not bool(passed)
                )
                raise ValueError(
                    "corrected result failed evidence gates: " + ", ".join(failed)
                )
            validated_effective_date = validated_result.get("effective_date")
            validated_date_basis = str(
                validated_result.get("date_basis") or ""
            ).strip() or None
            if payload.get("effective_date") and str(payload["effective_date"])[:10] != str(
                validated_effective_date or ""
            )[:10]:
                raise ValueError(
                    "review effective_date conflicts with validated result"
                )
            if payload.get("date_basis") and str(payload["date_basis"]).strip() != str(
                validated_date_basis or ""
            ).strip():
                raise ValueError("review date_basis conflicts with validated result")
            effective_date = payload.get("effective_date") or validated_effective_date
            date_basis = (
                str(payload.get("date_basis") or "").strip()
                or validated_date_basis
            )
            if not effective_date or not date_basis:
                raise ValueError(
                    "resolved review requires effective_date and date_basis"
                )
            result_evidence = [
                item for item in validated_result.get("evidence", [])
                if isinstance(item, dict)
            ]
            selected_date_fact = next((
                item for item in validated_result.get("date_facts", [])
                if isinstance(item, dict)
                and str(item.get("date") or "")[:10] == str(effective_date)[:10]
                and str(item.get("date_type") or "") == str(
                    validated_result.get("effective_date_type") or ""
                )
            ), None)
            preferred_evidence_ids = set(
                (selected_date_fact or {}).get("evidence_ids") or []
            )
            selected_evidence = next((
                item for item in result_evidence
                if str(item.get("announcement_id") or "") == evidence_key
                and (
                    not preferred_evidence_ids
                    or str(item.get("evidence_id") or "") in preferred_evidence_ids
                )
                and str(item.get("exact_quote") or "").strip()
                and int(item.get("page_number") or 0) > 0
                and str(item.get("text_hash") or "").strip()
            ), None)
            if selected_evidence is None:
                raise ValueError("selected official page evidence is missing or incomplete")
            try:
                date.fromisoformat(str(effective_date)[:10])
            except ValueError as exc:
                raise ValueError("resolved effective_date must be ISO formatted") from exc
            if not official_quote_supports_date(
                str(effective_date)[:10],
                str(selected_evidence.get("exact_quote") or ""),
            ):
                raise ValueError("review effective_date must appear in the selected official quote")
            resolved_source_profile = (
                candidate_by_announcement.get(evidence_key) or {}
            ).get("source_profile")
            if not resolved_source_profile:
                raise ValueError("selected evidence is not a stored CNInfo announcement candidate")
        elif decision not in {"rejected", "conflict", "manual_required"}:
            raise ValueError("unsupported corporate-action review decision")
        terminal_reason = str(payload.get("terminal_reason") or "").strip().lower()
        if terminal_reason and (
            decision != "rejected"
            or terminal_reason not in {"non_effective", "superseded"}
        ):
            raise ValueError(
                "terminal_reason is supported only for rejected "
                "non_effective or superseded reviews"
            )
        review_key = hashlib.sha256(json.dumps({
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": analysis_id,
            "decision": decision,
            "effective_date": str(effective_date or ""),
            "date_basis": date_basis,
            "evidence_key": evidence_key,
            "reviewer": reviewer,
            "notes": str(payload.get("notes") or ""),
            "corrected_result": corrected_result or {},
            "terminal_reason": terminal_reason,
            "acknowledge_archived_context": acknowledge_archived_context,
            "original_context_complete": original_context_complete,
            "archived_context_hash": archived_context_hash,
        }, sort_keys=True).encode()).hexdigest()
        review_row = {
            "review_key": review_key,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": analysis_id,
            "evidence_key": evidence_key or None,
            "decision": decision,
            "effective_date": effective_date,
            "date_basis": date_basis,
            "reviewer": reviewer,
            "notes": payload.get("notes"),
            "review_payload": {
                "original_result": original_result,
                "corrected_result": corrected_result,
                "validated_result": validated_result if decision == "resolved" else None,
                "pre_validation_status": analysis.get("validation_status"),
                "post_validation_status": post_validation_status,
                "pre_gate_results": analysis.get("gate_results") or {},
                "post_gate_results": post_gate_results,
                "terminal_reason": terminal_reason or None,
                "selected_evidence": selected_evidence,
                "archived_context_acknowledgement": {
                    "requested": acknowledge_archived_context,
                    "accepted": acknowledge_archived_context,
                    "original_context_complete": original_context_complete,
                    "review_context_complete": (
                        bool(post_gate_results.get("context_complete"))
                        if isinstance(post_gate_results, dict)
                        else None
                    ),
                    "candidates_available": original_input_context.get(
                        "candidates_available"
                    ),
                    "candidates_included": original_input_context.get(
                        "candidates_included"
                    ),
                    "candidate_metadata_omitted": original_input_context.get(
                        "candidate_metadata_omitted"
                    ),
                    "announcement_ids": sorted(
                        archived_pages_reloaded
                    ),
                    "pages_reloaded": archived_pages_reloaded,
                    "context_hash": archived_context_hash,
                    "artifacts": archived_context_lineage,
                },
                "analysis_versions": {
                    "schema_version": analysis.get("schema_version"),
                    "prompt_version": analysis.get("prompt_version"),
                    "parser_version": analysis.get("parser_version"),
                    "input_hash": analysis.get("input_hash"),
                    "response_hash": analysis.get("response_hash"),
                },
            },
            "supersedes_review_id": payload.get("supersedes_review_id"),
        }
        analysis_result = validated_result if decision == "resolved" else original_result
        economic_terms = analysis_result.get("economic_terms") or {}
        term_field_map = {
            "cash_dividend": "cash_dividend_per_share",
            "bonus_shares": "bonus_shares_per_share",
            "capitalization_shares": "capitalization_shares_per_share",
            "rights_shares": "rights_shares_per_share",
            "rights_price": "rights_price",
        }
        normalized_terms = {field_name: None for field_name in term_field_map.values()}
        resolved_fields = set()
        currency = None
        economic_field_evidence: Dict[str, List[Dict[str, Any]]] = {}
        if decision == "resolved":
            evidence_by_id = {
                str(item.get("evidence_id") or ""): item
                for item in analysis_result.get("evidence", [])
                if isinstance(item, dict)
                and str(item.get("evidence_id") or "")
            }
            for evidence in analysis_result.get("evidence", []):
                if not isinstance(evidence, dict):
                    continue
                for source_name in canonical_supported_economic_fields(
                    evidence.get("supports_fields")
                ):
                    economic_field_evidence.setdefault(source_name, []).append(evidence)
            for derivation in analysis_result.get("economic_derivations", []):
                if not isinstance(derivation, dict):
                    continue
                source_name = str(derivation.get("output_field") or "")
                if source_name not in term_field_map:
                    continue
                for evidence_id in derivation.get("evidence_ids") or []:
                    evidence = evidence_by_id.get(str(evidence_id))
                    if (
                        evidence is not None
                        and evidence not in economic_field_evidence.setdefault(
                            source_name, []
                        )
                    ):
                        economic_field_evidence[source_name].append(evidence)
            for source_name, field_name in term_field_map.items():
                term = economic_terms.get(source_name)
                if (
                    not isinstance(term, dict)
                    or term.get("value") is None
                    or not economic_field_evidence.get(source_name)
                ):
                    continue
                value = float(term["value"])
                unit = str(term.get("unit") or "")
                if unit == "per_10_shares":
                    value /= 10.0
                normalized_terms[field_name] = value
                resolved_fields.add(field_name)
                currency = currency or term.get("currency")
        terms_row = {
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "analysis_id": analysis_id,
            **normalized_terms,
            "currency": currency,
            "resolved_fields": sorted(resolved_fields),
            "evidence": {
                "selected_date_evidence": selected_evidence,
                "economic_field_evidence": economic_field_evidence,
            } if decision == "resolved" else {},
            "is_active": decision == "resolved",
        }
        evidence_row = None
        if decision == "resolved":
            evidence_row = {
                "instrument_id": instrument_id,
                "source_event_key": source_event_key,
                "observation_source": "cninfo",
                "source_profile": resolved_source_profile,
                "evidence_source": "cninfo_reviewed_official_document",
                "evidence_key": source_event_key,
                "resolution_status": "resolved",
                "effective_date": effective_date,
                "date_basis": date_basis,
                "announcement_id": evidence_key,
                "announcement_title": None,
                "evidence_url": None,
                "confidence": analysis_result.get("confidence"),
                "raw_payload": {
                    "review_key": review_key,
                    "analysis_id": analysis_id,
                    "selected_evidence": selected_evidence,
                    "corrected_result": corrected_result,
                },
            }
        else:
            prior = await self.db_ops.get_corporate_action_effective_date_evidence(
                instrument_id=instrument_id,
                source_event_key=source_event_key,
                evidence_source="cninfo_reviewed_official_document",
                limit=10,
                offset=0,
            )
            if prior.get("items"):
                prior_row = prior["items"][0]
                evidence_row = {
                    "instrument_id": instrument_id,
                    "source_event_key": source_event_key,
                    "observation_source": "cninfo",
                    "source_profile": prior_row.get("source_profile"),
                    "evidence_source": "cninfo_reviewed_official_document",
                    "evidence_key": source_event_key,
                    "resolution_status": "rejected",
                    "raw_payload": {"review_key": review_key, "decision": decision},
                }
        self.state_machine.validate_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=(decision == "resolved"),
            reason=f"resolution_review:{decision}",
        )
        bundle_write = await self.db_ops.save_corporate_action_review_bundle(
            review_row=review_row,
            terms_row=terms_row,
            evidence_row=evidence_row,
            ingestion_run_id=f"corporate_action_review_{review_key[:16]}",
            reject_if_prior_event_review=bool(
                payload.get("_require_unreviewed_event")
            ),
        )
        self.state_machine.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=source_event_key,
            approved=(decision == "resolved"),
            reason=f"resolution_review:{decision}",
        )
        return {
            "status": "success",
            "review": bundle_write["review"],
            "terms_write": bundle_write["terms_write"],
            "evidence_write": bundle_write["evidence_write"],
            "raw_observation_modified": False,
            "production_factor_modified": False,
        }

    async def review_cninfo_corporate_action_resolutions_batch(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Review at most 100 quick-review items with per-item isolation."""
        items = payload.get("items")
        if not isinstance(items, list) or not items:
            raise ValueError("batch review requires a non-empty items array")
        if len(items) > 100:
            raise ValueError("batch review accepts at most 100 items")
        default_reviewer = str(payload.get("reviewer") or "").strip()
        single_reviewer = self._resolve_hook(
            ("review_cninfo_corporate_action_resolution",),
            self.review_cninfo_corporate_action_resolution,
        )
        results = []
        succeeded = 0
        failed = 0
        for index, item in enumerate(items):
            if not isinstance(item, dict):
                failed += 1
                results.append({
                    "index": index,
                    "status": "failed",
                    "error": "batch item must be an object",
                })
                continue
            request = dict(item)
            request.setdefault("reviewer", default_reviewer)
            request["_batch_review"] = True
            try:
                reviewed = await single_reviewer(request)
                succeeded += 1
                results.append({
                    "index": index,
                    "status": "success",
                    "review": reviewed.get("review"),
                    "evidence_write": reviewed.get("evidence_write"),
                })
            except Exception as exc:
                failed += 1
                results.append({
                    "index": index,
                    "status": "failed",
                    "error": str(exc),
                })
        return {
            "status": "success" if failed == 0 else "partial",
            "total": len(items),
            "succeeded": succeeded,
            "failed": failed,
            "items": results,
            "raw_observation_modified": False,
            "production_factor_modified": False,
        }
