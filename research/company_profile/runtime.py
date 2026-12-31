"""Common-core Phase 1 workpaper runtime bound to the queue stage_runner interface.

This owner runs Phase 1 V9 LLM-led workpaper extraction/review and persists
only to ``company_profile_common_core.v1``. It does not import or call legacy
rule-based evidence selection, Stage 5 V1/V2 pipelines, or legacy semantic
writers. Production stays ``not_authorized``.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from utils.llm.budget import LlmRunBudget

from .contracts import (
    CompanyProfileTaskResult,
    SemanticProvider,
)
from .execution import (
    DEFAULT_EXTRACT_BASE_TOKENS,
    DEFAULT_TOTAL_TOKEN_BUDGET,
    DEFAULT_VERIFY_BASE_TOKENS,
    TRANSPORT_RETRY_LIMIT,
    CompanyProfileExecutionRecord,
    CompanyProfileModelAttempt,
    CompanyProfileScopeTokenAllocation,
    CompanyProfileTokenBudget,
    TransportRetryingProvider,
    build_execution_record,
    collect_semantic_disputes,
    processing_identity_from_item,
)
from .models import (
    PRODUCTION_AUTHORIZATION,
    ChapterTask,
    ReportIdentity,
    SemanticRecord,
)
from .record_models import (
    COMMON_CORE_MAPPING_VERSION,
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    ActivatedChapter,
    CompanyProfileCoreAssessment,
    CompanyProfileRuntimeRecord,
    CompanyProfileRuntimeRecordV3,
    CoreDimensionAssessment,
    json_compatible,
)
from .work_infra import _run_thread_call
from .workpaper import CompanyProfileWorkpaper
from .workpaper_llm import WORKPAPER_READING_STRATEGY, run_workpaper
from .workpaper_sections import SectionPacket

_RECORD_ADAPTER = TypeAdapter(SemanticRecord)

SCOPE_CHECKPOINT_SCHEMA = "company_profile_scope_checkpoint.v1"
LLM_LED_SEMANTIC_POLICY = "company_profile_llm_led.v2"
QUEUE_STAGES = ("acquire", "parse", "semantic", "verify", "publish")


class PublicationWritesStopped(ValueError):
    """Publication pause or rollback refused a new profile write."""


def _is_llm_led(identity: Mapping[str, Any]) -> bool:
    return identity.get("semantic_policy") == LLM_LED_SEMANTIC_POLICY


def _reading_policy(identity: Mapping[str, Any] | None) -> tuple:
    """Prompt and report policy. Budget plans and receipt blobs are not policy."""
    if not isinstance(identity, Mapping):
        return ()
    return tuple(
        identity.get(key)
        for key in (
            "semantic_policy",
            "prompt_version",
            "preprocessing_version",
            "section_guide_version",
            "product_contract",
            "workpaper_review_policy",
            "workpaper_review_owner_binding_policy",
            "workpaper_metric_limit_policy",
            "workpaper_subject_scope_limit_policy",
            "workpaper_business_role_review_policy",
            "workpaper_metric_format_policy",
            "source_recheck_policy",
            "current_review_binding",
            "workpaper_review_execution",
            "review_existing_draft_hash",
            "review_resume_hash",
            "review_seed_receipts_hash",
            "workpaper_format_recovery",
            "workpaper_gateway_json_contract",
            "workpaper_output_format",
            "workpaper_high_output_budget",
            "workpaper_split_extraction_fallback",
            "workpaper_review_recovery",
            "workpaper_extraction_resume_hash",
            "workpaper_enrichment",
            "enrichment_unread_recovery",
            "quality_review_profile",
            "repair_profile",
            "discovery_scope",
            "wire_protocol",
            "execution_mode",
            "reading_strategy",
        )
    )


@dataclass
class _WorkState:
    work_id: str
    report: ReportIdentity | None = None
    pages: tuple[Mapping[str, Any], ...] = ()
    accepted_records: tuple[SemanticRecord, ...] = ()
    evidence_gap_codes: tuple[str, ...] = ()
    parsed_ready: bool = False
    chapters: tuple[ActivatedChapter, ...] = ()
    task_results: tuple[CompanyProfileTaskResult, ...] = ()
    assessment: CompanyProfileCoreAssessment | None = None
    provider_calls: list[str] = field(default_factory=list)
    provider_blocked: bool = False
    published: CompanyProfileRuntimeRecord | None = None
    workpaper: CompanyProfileWorkpaper | None = None
    workpaper_packet: SectionPacket | None = None
    workpaper_receipts: list[dict[str, Any]] = field(default_factory=list)
    review_seed: CompanyProfileWorkpaper | None = None
    review_resume: dict[str, Any] | None = None
    workpaper_extraction_resume: dict[str, Any] | None = None
    source_pdf_path: str | None = None
    completed_scopes: dict[str, CompanyProfileTaskResult] = field(default_factory=dict)
    scope_digests: dict[str, str] = field(default_factory=dict)
    reused_scope_ids: list[str] = field(default_factory=list)
    predecessor_lineage: list[dict[str, Any]] = field(default_factory=list)
    processing_identity: dict[str, Any] = field(default_factory=dict)
    audit_opinion: dict[str, Any] | None = None
    model_attempts: list[CompanyProfileModelAttempt] = field(default_factory=list)
    transport_retries: int = 0
    tokens_used: int = 0
    tokens_restored: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    extract_max_output_tokens: int = DEFAULT_EXTRACT_BASE_TOKENS
    scope_token_allocations: dict[str, CompanyProfileScopeTokenAllocation] = field(
        default_factory=dict
    )


class CompanyProfileResearchWriter:
    """Persist research-only common-core results in an isolated namespace."""

    namespace = COMMON_CORE_STORAGE_NAMESPACE
    writer_name = COMMON_CORE_WRITER_NAME

    def __init__(
        self,
        output_root: str | Path,
        *,
        write_gate: Callable[[], bool] | None = None,
        checkpoint_root: str | Path | None = None,
    ) -> None:
        self.output_root = Path(output_root).resolve() / self.namespace
        self.output_root.mkdir(parents=True, exist_ok=True)
        self.paths: list[Path] = []
        self._write_gate = write_gate
        self.checkpoint_root = (
            Path(checkpoint_root).resolve() if checkpoint_root is not None else None
        )

    def allows_new_writes(self) -> bool:
        """Keep writes open unless a publication gate has stopped them."""
        if self._write_gate is None:
            return True
        return bool(self._write_gate())

    def persist(self, record: CompanyProfileRuntimeRecord) -> Path:
        if record.storage_namespace != self.namespace:
            raise ValueError("runtime writer namespace mismatch")
        if record.writer != self.writer_name:
            raise ValueError("runtime writer name mismatch")
        if record.production_authorization != PRODUCTION_AUTHORIZATION:
            raise ValueError("runtime writer cannot authorize production")
        if record.legacy_writers_invoked:
            raise ValueError("runtime writer cannot record legacy writer use")
        path = self.output_root / f"{record.work_id}.json"
        payload = record.model_dump_json(indent=2)

        def write() -> None:
            tmp = path.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(path)
            self.paths.append(path)
            self._upsert_read_index(path)

        if self.checkpoint_root is not None:
            from research.company_profile.publication import (
                commit_research_profile_write,
            )

            if not commit_research_profile_write(self.checkpoint_root, write):
                raise PublicationWritesStopped(
                    "research publication has stopped new writes"
                )
            return path
        if not self.allows_new_writes():
            raise PublicationWritesStopped(
                "research publication has stopped new writes"
            )
        write()
        return path

    def _upsert_read_index(self, path: Path) -> None:
        """Opportunistically refresh an existing per-root read index after write."""
        index_root = self.output_root.parent
        if not (index_root / "company_profile_read_index.sqlite3").exists():
            return
        try:
            import sqlite3

            from research.company_profile.reads import _CompanyProfileReadIndex

            _CompanyProfileReadIndex(index_root).upsert_file(path)
        except (ImportError, OSError, ValueError, sqlite3.Error):
            return

    def persist_evolution(self, record: Any) -> Path:
        """Atomically persist one immutable ``company_profile_evolution.v1`` ledger JSON."""
        from .evolution import EVOLUTION_SCHEMA_VERSION, EVOLUTION_STORAGE_NAMESPACE

        if getattr(record, "schema_version", None) != EVOLUTION_SCHEMA_VERSION:
            raise ValueError("evolution writer schema_version mismatch")
        evolution_id = str(getattr(record, "evolution_id", "") or "").strip()
        if not evolution_id or "/" in evolution_id or "\\" in evolution_id:
            raise ValueError("evolution writer requires a safe non-empty evolution_id")
        evo_dir = self.output_root.parent / EVOLUTION_STORAGE_NAMESPACE
        evo_dir.mkdir(parents=True, exist_ok=True)
        path = evo_dir / f"{evolution_id}.json"
        payload = record.model_dump_json(indent=2)

        def write() -> None:
            if path.is_file():
                existing = path.read_text(encoding="utf-8")
                if existing == payload:
                    self._upsert_evolution_index(path)
                    return
                raise ValueError(f"immutable evolution record conflict for {evolution_id}")
            tmp = path.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(path)
            self._upsert_evolution_index(path)

        if self.checkpoint_root is not None:
            from research.company_profile.publication import commit_research_profile_write

            if not commit_research_profile_write(self.checkpoint_root, write):
                raise PublicationWritesStopped("research publication has stopped new writes")
            return path
        if not self.allows_new_writes():
            raise PublicationWritesStopped("research publication has stopped new writes")
        write()
        return path

    def _upsert_evolution_index(self, path: Path) -> None:
        index_root = self.output_root.parent
        if not (index_root / "company_profile_read_index.sqlite3").exists():
            return
        try:
            import sqlite3

            from research.company_profile.reads import _CompanyProfileReadIndex

            _CompanyProfileReadIndex(index_root).upsert_evolution_file(path)
        except (ImportError, OSError, ValueError, sqlite3.Error):
            return

    def latest_path(self) -> Path:
        if not self.paths:
            raise FileNotFoundError("runtime writer has not persisted a record")
        return self.paths[-1]


class CompanyProfileStageRuntime:
    """Queue-compatible stage_runner for Phase 1 V9 workpaper reading."""

    def __init__(
        self,
        *,
        writer: CompanyProfileResearchWriter,
        provider: SemanticProvider | None = None,
        semantic_service: Any = None,
        page_source: Callable[[Mapping[str, Any]], Mapping[str, Any] | None]
        | None = None,
        stop_after_chapter: ChapterTask | None = None,
        token_budget: int = DEFAULT_TOTAL_TOKEN_BUDGET,
        extract_base_tokens: int = DEFAULT_EXTRACT_BASE_TOKENS,
        verify_base_tokens: int = DEFAULT_VERIFY_BASE_TOKENS,
        transport_retries: int = TRANSPORT_RETRY_LIMIT,
        execution_budget: LlmRunBudget | None = None,
    ) -> None:
        self.writer = writer
        self.execution_budget = execution_budget
        self._report_provider = provider
        self.page_source = page_source
        self.stop_after_chapter = stop_after_chapter
        self._total_token_budget = max(0, int(token_budget))
        self._extract_base_tokens = max(0, int(extract_base_tokens))
        self._verify_base_tokens = max(0, int(verify_base_tokens))
        self._active_state: _WorkState | None = None
        self.provider = (
            TransportRetryingProvider(
                provider,
                ledger_getter=self._active_ledger,
                max_retries=transport_retries,
                total_token_budget=self._total_token_budget,
            )
            if provider is not None
            else None
        )
        self._semantic_service = semantic_service
        self._states: dict[str, _WorkState] = {}
        self._semantic_attempt_order: list[str] = []

    def apply_token_budget(self, token_budget: int) -> None:
        """Push the remaining shared budget into this runtime and its provider."""
        self._total_token_budget = max(0, int(token_budget))
        apply = getattr(self.provider, "apply_total_token_budget", None)
        if callable(apply):
            apply(self._total_token_budget)

    def tokens_consumed(self) -> int:
        return sum(max(0, int(state.tokens_used)) for state in self._states.values())

    def begin_review_batch(self) -> None:
        """Do not carry a prior invocation's failure streak into a new run."""
        self._semantic_attempt_order.clear()

    def review_batch_stop_reason(self, work_ids: Sequence[str]) -> str | None:
        """Inspect this run's actual completion order, not unstable queue key order."""
        from .workpaper_review import consecutive_review_failure

        reviews = []
        selected = set(work_ids)
        for work_id in self._semantic_attempt_order:
            if work_id not in selected:
                continue
            state = self._states.get(work_id)
            record = state.published if state is not None else None
            reviews.append(
                (record.report.instrument_id, record.workpaper.quality_review)
                if isinstance(record, CompanyProfileRuntimeRecordV3)
                else None
            )
        return consecutive_review_failure(tuple(reviews))

    def fresh_tokens(self) -> int:
        """Tokens spent in this process, excluding a ledger restored from disk."""
        return sum(
            max(
                0,
                int(state.tokens_used) - int(getattr(state, "tokens_restored", 0) or 0),
            )
            for state in self._states.values()
        )

    def reused_scopes_by_instrument(self) -> dict[str, tuple[str, ...]]:
        """Expose actual runtime chapter reuse independently of tokens or enqueue."""
        return {
            state.report.instrument_id: tuple(state.reused_scope_ids)
            for state in self._states.values()
            if state.report is not None and state.reused_scope_ids
        }

    def _active_ledger(self) -> _WorkState:
        if self._active_state is None:
            raise RuntimeError("company-profile execution ledger is not bound")
        return self._active_state

    async def __call__(
        self,
        stage: str,
        item: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        identity = processing_identity_from_item(item)
        if (
            _is_llm_led(identity)
            or identity.get("reading_strategy") == WORKPAPER_READING_STRATEGY
        ):
            # The shared gateway's synchronous adapter owns its own async runner.
            # Keep it outside the application's running event loop.
            return await _run_thread_call(self.run_stage, stage, item)
        return self.run_stage(stage, item)

    def run_stage(
        self,
        stage: str,
        item: Mapping[str, Any],
    ) -> dict[str, Any]:
        if stage not in QUEUE_STAGES:
            raise ValueError(f"unsupported company-profile runtime stage: {stage}")
        if self.execution_budget is not None:
            if stage in {"verify", "publish"}:
                self.execution_budget.remaining_time()
            else:
                self.execution_budget.remaining()
        state = self._bind(item)
        self._active_state = state
        try:
            if stage == "acquire":
                return self._acquire(state, item)
            if stage == "parse":
                return self._parse(state)
            if stage == "semantic":
                return self._semantic(state)
            if stage == "verify":
                return self._verify(state)
            return self._publish(state)
        finally:
            self._active_state = None
            if (
                stage == "semantic"
                and state.work_id not in self._semantic_attempt_order
            ):
                self._semantic_attempt_order.append(state.work_id)

    def _bind(self, item: Mapping[str, Any]) -> _WorkState:
        work_id = str(item["work_id"])
        created = work_id not in self._states
        state = self._states.setdefault(work_id, _WorkState(work_id=work_id))
        if created:
            self._hydrate(state)
        prior_policy = _reading_policy(state.processing_identity)
        if item.get("report") is not None:
            state.report = (
                item["report"]
                if isinstance(item["report"], ReportIdentity)
                else ReportIdentity.model_validate(item["report"])
            )
        if item.get("pages") is not None:
            state.pages = tuple(item["pages"])
        if item.get("source_pdf_path"):
            state.source_pdf_path = str(item["source_pdf_path"])
        if item.get("accepted_records"):
            state.accepted_records = tuple(item["accepted_records"])
        state.processing_identity = processing_identity_from_item(item)
        if state.audit_opinion and "audit_opinion" not in state.processing_identity:
            state.processing_identity["audit_opinion"] = dict(state.audit_opinion)
        enrichment = state.processing_identity.get("workpaper_enrichment")
        if enrichment and state.report is not None:
            from .workpaper_enrichment import WorkpaperEnrichmentPlan

            plan = WorkpaperEnrichmentPlan.model_validate(enrichment)
            if state.report != plan.report:
                raise ValueError("enrichment source differs from the bound report")
        if not state.processing_identity.get("review_resume_hash"):
            state.review_resume = None
        if not state.processing_identity.get("workpaper_extraction_resume_hash"):
            state.workpaper_extraction_resume = None
        if item.get("review_seed") is not None:
            from .workpaper_review import ALL_REVIEW_POLICIES, workpaper_hash

            seed = CompanyProfileWorkpaper.model_validate(item["review_seed"])
            if (
                state.processing_identity.get("workpaper_review_policy")
                not in ALL_REVIEW_POLICIES
                or state.processing_identity.get("review_existing_draft_hash")
                != workpaper_hash(seed)
                or seed.report != state.report
            ):
                raise ValueError(
                    "explicit matching existing-draft review identity is required"
                )
            if state.processing_identity.get("source_recheck_policy"):
                from .workpaper_review import (
                    CURRENT_DRAFT_REVIEW_POLICY,
                    SAVED_REVIEW_RESUME_POLICY,
                    SAVED_WIRE_FOLLOWUP_POLICY,
                    current_review_binding,
                )

                if (
                    state.processing_identity["source_recheck_policy"]
                    == SAVED_REVIEW_RESUME_POLICY
                ):
                    if (
                        state.processing_identity.get(
                            "saved_review_input_binding", {}
                        ).get("original_seed_sha256")
                        != workpaper_hash(seed)
                    ):
                        raise ValueError(
                            "saved response seed differs from its explicit review binding"
                        )
                elif (
                    state.processing_identity["source_recheck_policy"]
                    == SAVED_WIRE_FOLLOWUP_POLICY
                ):
                    bound = state.processing_identity.get("saved_review_input_binding")
                    saved = item.get("review_resume") or {}
                    if (
                        saved.get("mode") != SAVED_WIRE_FOLLOWUP_POLICY
                        or saved.get("original_draft_hash") != workpaper_hash(seed)
                        or saved.get("document_version") != seed.report.document_version
                        or saved.get("input_sha256")
                        != hashlib.sha256(
                            json.dumps(bound, sort_keys=True).encode()
                        ).hexdigest()
                    ):
                        raise ValueError(
                            "saved-wire seed/source/input differs from its explicit review binding"
                        )
                elif (
                    state.processing_identity["source_recheck_policy"]
                    != CURRENT_DRAFT_REVIEW_POLICY
                    or state.processing_identity.get("current_review_binding")
                    != current_review_binding(seed)
                ):
                    raise ValueError(
                        "current draft/source packet differs from its explicit review binding"
                    )
            state.review_seed = seed
        if item.get("review_resume") is not None:
            resume = dict(item["review_resume"])
            if (
                state.review_seed is None
                or state.processing_identity.get("review_resume_hash")
                != hashlib.sha256(
                    json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()
                ).hexdigest()
            ):
                raise ValueError("explicit hash-bound review continuation is required")
            state.review_resume = resume
        if item.get("workpaper_extraction_resume") is not None:
            resume = dict(item["workpaper_extraction_resume"])
            if (
                state.review_seed is not None
                or state.processing_identity.get("workpaper_extraction_resume_hash")
                != hashlib.sha256(
                    json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()
                ).hexdigest()
            ):
                raise ValueError(
                    "explicit hash-bound extraction continuation is required"
                )
            state.workpaper_extraction_resume = resume
        if state.workpaper is not None and (
            state.workpaper.report != state.report
            or prior_policy != _reading_policy(state.processing_identity)
        ):
            state.workpaper = None
            state.workpaper_packet = None
            state.workpaper_receipts.clear()
            state.assessment = None
        if item.get("review_seed_receipts") is not None:
            receipts = [dict(receipt) for receipt in item["review_seed_receipts"]]
            if (
                state.review_seed is None
                or state.processing_identity.get("review_seed_receipts_hash")
                != hashlib.sha256(
                    json.dumps(receipts, ensure_ascii=False, sort_keys=True).encode()
                ).hexdigest()
            ):
                raise ValueError("review seed receipts do not match their explicit hash")
            state.workpaper_receipts = receipts
        return state

    def _acquire(
        self,
        state: _WorkState,
        item: Mapping[str, Any],
    ) -> dict[str, Any]:
        if (state.report is None or not state.pages) and self.page_source is not None:
            loaded = self.page_source(item)
            if isinstance(loaded, Mapping) and loaded.get("pdf_parse_failed"):
                return {
                    "status": "blocked",
                    "reason": "pdf_parse_failed",
                    "quality": {
                        "stage_ready": False,
                        "blocking_machine_rework": 1,
                        "machine_rework_reasons": {"pdf_parse_failed": 1},
                    },
                    "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
                    "production_authorization": PRODUCTION_AUTHORIZATION,
                }
            if loaded:
                state = self._bind(
                    {**dict(item), **dict(loaded), "work_id": state.work_id}
                )
        if state.report is None or not state.pages:
            return {
                "status": "blocked",
                "reason": "pages_not_bound",
                "quality": {
                    "stage_ready": False,
                    "blocking_machine_rework": 1,
                    "machine_rework_reasons": {"pages_not_bound": 1},
                },
                "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
                "production_authorization": PRODUCTION_AUTHORIZATION,
            }
        self._persist_work(state)
        return self._result(state, status="success", stage="acquire")

    def _require_workpaper_strategy(self, state: _WorkState) -> None:
        if state.processing_identity.get("reading_strategy") != WORKPAPER_READING_STRATEGY:
            raise ValueError(
                "legacy non-workpaper reading strategy has been retired; "
                f"expected reading_strategy={WORKPAPER_READING_STRATEGY!r}"
            )

    def _parse(self, state: _WorkState) -> dict[str, Any]:
        if state.report is None:
            raise ValueError("parse requires a bound report")
        self._require_workpaper_strategy(state)
        state.parsed_ready = True
        state.evidence_gap_codes = ()
        state.chapters = ()
        self._persist_work(state)
        return self._result(state, status="success", stage="parse")

    def _semantic(self, state: _WorkState) -> dict[str, Any]:
        if not state.parsed_ready or state.report is None:
            self._parse(state)
        assert state.report is not None
        self._require_workpaper_strategy(state)

        review_execution = state.processing_identity.get("workpaper_review_execution")
        if review_execution not in {None, "deferred"}:
            raise ValueError("unknown workpaper review execution mode")
        if review_execution == "deferred" and (
            not state.processing_identity.get("workpaper_review_policy")
            or state.processing_identity.get("workpaper_review_recovery")
            or state.review_seed is not None
        ):
            raise ValueError("deferred review is only valid for review-enabled first reads")
        resume_hash = state.processing_identity.get("workpaper_extraction_resume_hash")
        if resume_hash and (
            state.workpaper_extraction_resume is None
            or resume_hash
            != hashlib.sha256(
                json.dumps(
                    state.workpaper_extraction_resume,
                    ensure_ascii=False,
                    sort_keys=True,
                ).encode()
            ).hexdigest()
        ):
            raise ValueError(
                "persisted extraction continuation does not match its bound hash"
            )
        if (state.workpaper_extraction_resume or {}).get("mode") == "local_format_only" and state.processing_identity.get(
            "workpaper_review_policy"
        ):
            raise ValueError(
                "local-only format consumption cannot send model review requests"
            )
        if state.workpaper is None:
            if state.review_seed is not None:
                from .workpaper_review import seed_material

                state.workpaper, state.workpaper_packet, checked_pages = seed_material(
                    state.review_seed,
                    report=state.report,
                    source_pdf_path=state.source_pdf_path,
                    real=state.processing_identity.get("execution_mode") == "provider",
                    native_pages=state.pages,
                    selection_receipts=state.workpaper_receipts,
                    preserve_review_hash=(
                        state.review_resume is not None
                        or bool(
                            state.processing_identity.get("workpaper_review_recovery")
                        )
                    ),
                )
                state.pages = checked_pages or state.pages
                state.workpaper.validate_pages(state.pages)
            else:
                # Extract S5d audit opinion BEFORE run_workpaper replaces state.pages with selected subsections.
                if state.pages and "audit_opinion" not in state.processing_identity:
                    from .audit_opinion import extract_audit_opinion_from_pages

                    opinion = extract_audit_opinion_from_pages(state.pages)
                    if opinion.opinion_type != "unknown":
                        state.audit_opinion = opinion.model_dump(mode="json")
                        state.processing_identity["audit_opinion"] = dict(state.audit_opinion)
                elif isinstance(state.processing_identity.get("audit_opinion"), Mapping):
                    state.audit_opinion = dict(state.processing_identity["audit_opinion"])
                result = run_workpaper(
                    report=state.report,
                    pages=state.pages,
                    processing_identity=state.processing_identity,
                    provider=self._report_provider,
                    work_id=state.work_id,
                    source_pdf_path=state.source_pdf_path,
                    extraction_resume=state.workpaper_extraction_resume,
                )
                state.workpaper = result.workpaper
                state.workpaper_packet = result.packet
                state.pages = result.pages
                state.workpaper_receipts = [dict(item) for item in result.receipts]
            self._persist_work(state)
        if (
            state.processing_identity.get("workpaper_review_policy")
            and review_execution != "deferred"
        ):
            from .workpaper_review import ALL_REVIEW_POLICIES, review_workpaper

            if (
                state.processing_identity["workpaper_review_policy"]
                not in ALL_REVIEW_POLICIES
            ):
                raise ValueError("unknown workpaper review policy")
            if (
                state.processing_identity.get("review_resume_hash")
                and state.review_resume is None
            ):
                raise ValueError("hash-bound review continuation payload is missing")
            if state.review_resume is not None and state.processing_identity.get(
                "review_resume_hash"
            ) != hashlib.sha256(
                json.dumps(
                    state.review_resume, ensure_ascii=False, sort_keys=True
                ).encode()
            ).hexdigest():
                raise ValueError(
                    "persisted review continuation does not match its bound hash"
                )
            if state.workpaper.quality_review is None:
                # Make useful extraction readable before the slower review call.
                if not state.processing_identity.get("workpaper_review_recovery"):
                    self._verify(state)
                    self._publish(state)
                state.workpaper, receipts = review_workpaper(
                    state.workpaper,
                    packet=state.workpaper_packet,
                    provider=self._report_provider,
                    work_id=state.work_id,
                    identity=state.processing_identity,
                    resume=state.review_resume,
                )
                state.workpaper_receipts.extend(dict(item) for item in receipts)
        if state.processing_identity.get("workpaper_review_recovery"):
            from .workpaper_review import ReviewRecoveryLink, inherit_recovery_use_review

            state.workpaper = inherit_recovery_use_review(
                state.workpaper,
                ReviewRecoveryLink.model_validate(
                    state.processing_identity["workpaper_review_recovery"]
                ),
            )
        state.provider_calls = [
            str(item["purpose"]) for item in state.workpaper_receipts
        ]
        gateway_budget = getattr(self._report_provider, "run_budget", None)
        if gateway_budget is not None:
            state.tokens_used = int(
                gateway_budget.snapshot().get("charged_tokens") or 0
            )
        state.provider_blocked = False
        self._persist_work(state)
        # A pending workpaper is a deliverable, not a formally approved company.
        self._verify(state)
        self._publish(state)
        return self._result(state, status="success", stage="semantic")

    def _verify(self, state: _WorkState) -> dict[str, Any]:
        if state.report is None:
            raise ValueError("verify requires a bound report")
        self._require_workpaper_strategy(state)
        if state.workpaper is None:
            self._semantic(state)
        assert state.workpaper is not None
        state.workpaper.validate_pages(state.pages)
        state.assessment = CompanyProfileCoreAssessment(
            report=state.report,
            principal_business=CoreDimensionAssessment(
                dimension_id="principal_business",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            products_services=CoreDimensionAssessment(
                dimension_id="products_services",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            revenue_model=CoreDimensionAssessment(
                dimension_id="revenue_model",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            core_complete=False,
        )
        self._persist_work(state)
        return self._result(state, status="success", stage="verify")

    def _publish(self, state: _WorkState) -> dict[str, Any]:
        if state.assessment is None:
            self._verify(state)
        assert state.report is not None
        assert state.assessment is not None
        if state.audit_opinion and "audit_opinion" not in state.processing_identity:
            state.processing_identity["audit_opinion"] = dict(state.audit_opinion)
        elif state.pages and "audit_opinion" not in state.processing_identity:
            from .audit_opinion import extract_audit_opinion_from_pages

            opinion = extract_audit_opinion_from_pages(
                state.pages,
                sections=(
                    state.workpaper.reading_scope.sections
                    if state.workpaper is not None and state.workpaper.reading_scope is not None
                    else None
                ),
            )
            if opinion.opinion_type != "unknown":
                state.audit_opinion = opinion.model_dump(mode="json")
                state.processing_identity["audit_opinion"] = dict(state.audit_opinion)
        if state.workpaper is not None:
            record: CompanyProfileRuntimeRecord = CompanyProfileRuntimeRecordV3(
                work_id=state.work_id,
                report=state.report,
                assessment=state.assessment,
                activated_chapters=state.chapters,
                evidence_gap_codes=state.evidence_gap_codes,
                provider_calls=tuple(state.provider_calls),
                provider_blocked=state.provider_blocked,
                execution=self._execution_for(state),
                legacy_writers_invoked=(),
                workpaper=state.workpaper,
                workpaper_receipts=tuple(state.workpaper_receipts),
            )
        else:
            record = CompanyProfileRuntimeRecord(
                work_id=state.work_id,
                report=state.report,
                assessment=state.assessment,
                activated_chapters=state.chapters,
                evidence_gap_codes=state.evidence_gap_codes,
                provider_calls=tuple(state.provider_calls),
                provider_blocked=state.provider_blocked,
                execution=self._execution_for(state),
                legacy_writers_invoked=(),
            )
        try:
            self.writer.persist(record)
        except PublicationWritesStopped:
            return self._publication_blocked(state)
        state.published = record
        return self._result(state, status="success", stage="publish")

    def _publication_blocked(self, state: _WorkState) -> dict[str, Any]:
        payload = self._result(state, status="blocked", stage="publish")
        payload["reason"] = "research_publication_stopped"
        payload["quality"] = {
            "blocked_configuration": True,
            "blocked_configuration_reasons": {"research_publication_stopped": 1},
            "retry_after_seconds": 0,
        }
        return payload

    def _result(
        self,
        state: _WorkState,
        *,
        status: str,
        stage: str,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "status": status,
            "stage": stage,
            "work_id": state.work_id,
            "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
            "writer": COMMON_CORE_WRITER_NAME,
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "legacy_writers_invoked": [],
            "provider_calls": list(state.provider_calls),
            "provider_blocked": state.provider_blocked,
            "accepted_record_ids": [
                record.record_id
                for result in state.task_results
                for record in result.accepted_records()
            ],
            "reused_scope_ids": list(state.reused_scope_ids),
            "predecessor_lineage": list(state.predecessor_lineage),
            "execution": json_compatible(self._execution_for(state)),
            "evidence_gap_codes": list(state.evidence_gap_codes),
        }
        if state.assessment is not None:
            payload["assessment"] = json_compatible(state.assessment)
        if state.published is not None:
            payload["published_path"] = str(self.writer.latest_path())
        return payload

    def _execution_for(self, state: _WorkState) -> CompanyProfileExecutionRecord:
        used = max(0, int(state.tokens_used))
        verify_max = max(
            (
                item.verify_max_output_tokens
                for item in state.scope_token_allocations.values()
            ),
            default=self._verify_base_tokens,
        )
        record = build_execution_record(
            report=state.report,
            processing_identity=state.processing_identity,
            scope_digests=state.scope_digests,
            model_attempts=state.model_attempts,
            token_budget=CompanyProfileTokenBudget(
                total_token_budget=self._total_token_budget,
                extract_max_output_tokens=state.extract_max_output_tokens,
                verify_max_output_tokens=verify_max,
                tokens_used=used,
                tokens_remaining=max(0, self._total_token_budget - used),
            ),
            transport_retries=state.transport_retries,
            semantic_disputes=collect_semantic_disputes(state.task_results),
            predecessor_lineage=state.predecessor_lineage,
            scope_token_allocations=state.scope_token_allocations,
        )
        if _is_llm_led(state.processing_identity) and record.input_identity is not None:
            record = record.model_copy(
                update={
                    "input_identity": record.input_identity.model_copy(
                        update={
                            "policy_version": "company_profile_common_core_mapping.v2",
                        }
                    ),
                }
            )
        return record

    def _work_checkpoint_path(self, work_id: str) -> Path:
        return self.writer.output_root / "checkpoints" / f"{work_id}.json"

    def _hydrate(self, state: _WorkState) -> None:
        path = self._work_checkpoint_path(state.work_id)
        if not path.is_file():
            return
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(payload, Mapping):
            return
        if payload.get("schema_version") not in {
            SCOPE_CHECKPOINT_SCHEMA,
            "company_profile_scope_checkpoint.v2",
            "company_profile_scope_checkpoint.v3",
        }:
            return
        if payload.get("workpaper") is not None:
            state.workpaper = CompanyProfileWorkpaper.model_validate_json(
                json.dumps(payload["workpaper"], ensure_ascii=False)
            )
        if payload.get("review_seed") is not None:
            state.review_seed = CompanyProfileWorkpaper.model_validate(
                payload["review_seed"]
            )
        if payload.get("review_resume") is not None:
            state.review_resume = dict(payload["review_resume"])
        if payload.get("workpaper_extraction_resume") is not None:
            state.workpaper_extraction_resume = dict(
                payload["workpaper_extraction_resume"]
            )
        if payload.get("workpaper_packet") is not None:
            state.workpaper_packet = SectionPacket.model_validate_json(
                json.dumps(payload["workpaper_packet"], ensure_ascii=False)
            )
        state.workpaper_receipts = list(payload.get("workpaper_receipts") or ())
        state.source_pdf_path = payload.get("source_pdf_path")
        if payload.get("report") is not None:
            state.report = ReportIdentity.model_validate(payload["report"])
        if payload.get("pages"):
            state.pages = tuple(payload["pages"])
        if payload.get("accepted_records"):
            state.accepted_records = tuple(
                _RECORD_ADAPTER.validate_json(json.dumps(item, ensure_ascii=False))
                for item in payload["accepted_records"]
            )
        if payload.get("evidence_gap_codes"):
            state.evidence_gap_codes = tuple(
                str(code) for code in payload["evidence_gap_codes"] if str(code)
            )
        elif isinstance(payload.get("evidence"), Mapping):
            raw_gaps = payload["evidence"].get("gaps") or ()
            state.evidence_gap_codes = tuple(
                str(item.get("code"))
                for item in raw_gaps
                if isinstance(item, Mapping) and item.get("code")
            )
        if payload.get("chapters"):
            state.chapters = tuple(
                ActivatedChapter.model_validate_json(
                    json.dumps(item, ensure_ascii=False)
                )
                for item in payload["chapters"]
            )
        execution = payload.get("execution")
        if isinstance(execution, Mapping):
            identity = execution.get("input_identity")
            if isinstance(identity, Mapping) and identity.get("processing_identity"):
                state.processing_identity = dict(identity["processing_identity"])
            state.model_attempts = [
                CompanyProfileModelAttempt.model_validate(item)
                for item in execution.get("model_attempts") or ()
            ]
            state.transport_retries = int(execution.get("transport_retries") or 0)
            budget = execution.get("token_budget") or {}
            if isinstance(budget, Mapping):
                restored = int(budget.get("tokens_used") or 0)
                state.tokens_restored = restored
                state.tokens_used = restored
                state.extract_max_output_tokens = int(
                    budget.get("extract_max_output_tokens")
                    or DEFAULT_EXTRACT_BASE_TOKENS
                )
            state.predecessor_lineage = [
                dict(item) for item in execution.get("predecessor_lineage") or ()
            ]
            state.scope_token_allocations = {
                str(chapter): CompanyProfileScopeTokenAllocation.model_validate(item)
                for chapter, item in (
                    execution.get("scope_token_allocations") or {}
                ).items()
            }
        if isinstance(payload.get("audit_opinion"), Mapping):
            state.audit_opinion = dict(payload["audit_opinion"])
        elif isinstance(state.processing_identity.get("audit_opinion"), Mapping):
            state.audit_opinion = dict(state.processing_identity["audit_opinion"])

    def _persist_work(self, state: _WorkState) -> None:
        path = self._work_checkpoint_path(state.work_id)
        _atomic_write_json(
            path,
            {
                "schema_version": (
                    "company_profile_scope_checkpoint.v3"
                    if state.processing_identity.get("reading_strategy")
                    == WORKPAPER_READING_STRATEGY
                    else SCOPE_CHECKPOINT_SCHEMA
                ),
                **(
                    {
                        "workpaper": (
                            state.workpaper.model_dump(mode="json")
                            if state.workpaper
                            else None
                        ),
                        "workpaper_packet": (
                            state.workpaper_packet.model_dump(mode="json")
                            if state.workpaper_packet
                            else None
                        ),
                        "workpaper_receipts": state.workpaper_receipts,
                        "review_seed": (
                            state.review_seed.model_dump(mode="json")
                            if state.review_seed
                            else None
                        ),
                        "review_resume": state.review_resume,
                        "workpaper_extraction_resume": state.workpaper_extraction_resume,
                        "source_pdf_path": state.source_pdf_path,
                    }
                    if state.processing_identity.get("reading_strategy")
                    == WORKPAPER_READING_STRATEGY
                    else {}
                ),
                "work_id": state.work_id,
                "report": (
                    json_compatible(state.report) if state.report is not None else None
                ),
                "pages": [dict(page) for page in state.pages],
                "accepted_records": [
                    json_compatible(record) for record in state.accepted_records
                ],
                "evidence_gap_codes": list(state.evidence_gap_codes),
                "chapters": [json_compatible(item) for item in state.chapters],
                "completed_scopes": [
                    {
                        "chapter_task": chapter,
                        "source_digest": state.scope_digests.get(chapter, ""),
                        "policy_version": COMMON_CORE_MAPPING_VERSION,
                        "task_complete": result.task_complete,
                        "task_result": json_compatible(result),
                    }
                    for chapter, result in state.completed_scopes.items()
                ],
                "execution": json_compatible(self._execution_for(state)),
                **(
                    {"audit_opinion": dict(state.audit_opinion)}
                    if state.audit_opinion
                    else {}
                ),
            },
        )


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, tmp_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as writer:
            json.dump(payload, writer, ensure_ascii=False, indent=2)
            writer.flush()
            os.fsync(writer.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
