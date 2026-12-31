"""Published company-profile task operations for Stage 5 common-core.

This is the unique application owner for preview, run, status, pause and
resume. Scheduler, CLI and Telegram only forward here. Old backfill job
names stay disconnected from this chain. Production stays not_authorized.
"""

from __future__ import annotations

import logging
import hashlib
import json
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from research.company_profile.candidate_registry import (
    AShareCandidateRegistry,
    load_official_task_candidate_registry,
)
from research.company_profile.contracts import SemanticProvider
from research.company_profile.execution import (
    DEFAULT_TOTAL_TOKEN_BUDGET,
    default_processing_identity,
    processing_identity_from_item,
)
from research.company_profile.models import PRODUCTION_AUTHORIZATION
from research.company_profile.operator_closure import (
    RETIRED_OPERATOR_ENTRIES,
    persist_operator_closure_report,
    record_operator_closure_report,
)
from research.company_profile.publication import (
    load_publication_control,
    persist_publication_control,
    publication_allows_new_writes,
    record_publication_control,
)
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.record_models import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
)
from research.company_profile.runtime import (
    CompanyProfileResearchWriter,
    CompanyProfileStageRuntime,
)
from research.company_profile.work_infra import (
    BusinessProfileWorkRepository,
    CompanyProfileWorkQueueRunner,
    StageBudget,
    WORK_STAGES,
    _stable_hash,
    ensure_business_profile_storage_ready,
    get_business_profile_write_coordinator,
    versioned_work_identity_hash,
)
from research.company_profile.workpaper import (
    SOURCE_ACQUISITION_FLAG,
    SOURCE_ACQUISITION_POLICY,
    SOURCE_FOLLOW_UP_FLAG,
    SOURCE_REQUEST_CONTEXT_FLAG,
)
from typing import Any
from utils.code_utils import try_parse_instrument_key
from utils.date_utils import get_shanghai_time
from utils.llm.budget import LlmRunBudget
from utils.llm.errors import LlmDeadlineExceededError

from .operation_sources import (
    CONTROL_SCHEMA_VERSION,
    CompanyProfileTaskControl,
    DEFAULT_CHECKPOINT_ROOT,
    DEFAULT_MAX_ELAPSED_SECONDS,
    DEFAULT_MAX_ITEMS,
    DEFAULT_OUTPUT_ROOT,
    LEGACY_TASK_NAMES_NOT_CONNECTED,
    OfficialAnnualReportPageSource,
    PUBLISHED_ACTIONS,
    PUBLISHED_TASK_NAME,
    _knowledge_cutoff,
    _normalize_instrument_ids,
    _resolve_shared_asset_access,
    published_task_catalog,
)
from .operation_service import CompanyProfileTaskService

logger = logging.getLogger(__name__)

async def execute_published_task(
    *,
    action: str,
    storage: Any,
    output_root: str | Path = DEFAULT_OUTPUT_ROOT,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
    page_source: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
    provider: SemanticProvider | None = None,
    shared_asset_access: Any | None = None,
    knowledge_cutoff: str | None = None,
    instrument_ids: Sequence[str] | str | None = None,
    max_items: int = DEFAULT_MAX_ITEMS,
    token_budget: int = DEFAULT_TOTAL_TOKEN_BUDGET,
    max_elapsed_seconds: float = DEFAULT_MAX_ELAPSED_SECONDS,
    reason: str = "operator_request",
    output_directory: str | Path | None = None,
    candidate_registry: AShareCandidateRegistry | None = None,
    live_plan: Any = None,
    processing_identity: Mapping[str, Any] | None = None,
    work_id: str | None = None,
    plan_directory: str | Path | None = None,
    execution_budget: LlmRunBudget | None = None,
    enrichment_plan: Mapping[str, Any] | None = None,
    review_plans: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Unique owner entry for the published company-profile task operations."""

    entry_started = time.monotonic()
    if execution_budget is not None:
        execution_budget.remaining_time()
    normalized = str(action or "").strip().lower()
    if normalized in {"first_read", "review_batch"} and not 0 < max_elapsed_seconds < float("inf"):
        raise ValueError(f"{normalized} requires a finite positive time budget")
    if normalized in {"run", "resume", "enrich", "first_read", "review_batch"}:
        publication = load_publication_control(checkpoint_root)
        if not publication_allows_new_writes(publication):
            state = publication.state if publication is not None else "unknown"
            raise ValueError(
                f"research publication is {state}; new official writes are stopped"
            )
    access = shared_asset_access or _resolve_shared_asset_access(storage)
    registry = candidate_registry
    local_saved = (processing_identity or {}).get("local_format_only") is True
    explicit_workpaper = (
        (processing_identity or {}).get("workpaper_explicit_run") is True
        and (processing_identity or {}).get("reading_strategy") == "chapter_workpaper_v1"
        and bool((processing_identity or {}).get("task_route_snapshots"))
        and bool(instrument_ids) and provider is not None and execution_budget is not None
    )
    if local_saved and (
        normalized != "run"
        or provider is not None
        or execution_budget is not None
        or page_source is None
        or token_budget != 0
        or not processing_identity.get("workpaper_extraction_resume_hash")
        or processing_identity.get("workpaper_review_policy")
    ):
        raise ValueError("local saved-content execution cannot construct paid or expansion work")
    if str(action or "").strip().lower() == "run" and registry is None and not local_saved and not explicit_workpaper:
        logger.info("Company-profile entry: loading full-market registry")
        registry = load_official_task_candidate_registry(
            as_of=_knowledge_cutoff(knowledge_cutoff),
            storage=storage,
            shared_asset_access=access,
        )
        logger.info("Company-profile entry: registry loaded")
    logger.info("Company-profile entry: constructing task service")
    service = CompanyProfileTaskService(
        storage=storage,
        output_root=output_root,
        checkpoint_root=checkpoint_root,
        page_source=page_source,
        provider=provider,
        token_budget=token_budget,
        shared_asset_access=access,
        candidate_registry=registry,
        live_plan=live_plan,
        processing_identity=processing_identity,
        plan_directory=plan_directory,
        execution_budget=execution_budget,
    )
    logger.info("Company-profile entry: task service ready")
    if normalized in {"run", "resume", "enrich", "first_read", "review_batch"}:
        max_elapsed_seconds -= time.monotonic() - entry_started
        if max_elapsed_seconds <= 0:
            raise TimeoutError("company-profile entry budget exhausted before enqueue")
    return await service.execute(
        action,
        knowledge_cutoff=knowledge_cutoff,
        instrument_ids=instrument_ids,
        max_items=max_items,
        token_budget=token_budget,
        max_elapsed_seconds=max_elapsed_seconds,
        reason=reason,
        output_directory=output_directory,
        candidate_registry=registry,
        live_plan=live_plan,
        processing_identity=processing_identity,
        work_id=work_id,
        plan_directory=plan_directory,
        enrichment_plan=enrichment_plan,
        review_plans=review_plans,
    )

def record_published_operator_closure(
    *,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
) -> dict[str, Any]:
    """Unique owner entry for leftover-entry closure and M4 backlog."""

    publication = load_publication_control(checkpoint_root)
    if publication is None:
        raise ValueError(
            "research publication cutover is required before operator closure"
        )
    report = record_operator_closure_report(publication)
    path = persist_operator_closure_report(report, checkpoint_root)
    task_control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "operator_closure",
        "state": "recorded",
        "operator_closure": report.model_dump(mode="json"),
        "operator_closure_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "legacy_writer_enabled": False,
        "database_deletion_authorized": False,
        "executed": False,
    }
    if task_control.path.exists():
        snapshot = task_control.read()
        latest = dict(snapshot.get("latest_result") or {})
        latest["operator_closure"] = payload["operator_closure"]
        task_control.finish(
            state=str(snapshot.get("state") or "recorded"),
            result=latest,
        )
        payload["control"] = task_control.read()
    return payload

def apply_published_publication(
    *,
    action: str,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
) -> dict[str, Any]:
    """Unique owner entry for the new-contract research publication switch."""

    current = load_publication_control(checkpoint_root)
    publication = record_publication_control(action, current)
    path = persist_publication_control(publication, checkpoint_root)
    task_control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "publication",
        "state": publication.state,
        "publication": publication.model_dump(mode="json"),
        "publication_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "legacy_writer_enabled": False,
    }
    if task_control.path.exists():
        snapshot = task_control.read()
        latest = dict(snapshot.get("latest_result") or {})
        latest["publication"] = payload["publication"]
        task_control.finish(
            state=str(snapshot.get("state") or publication.state),
            result=latest,
        )
        payload["control"] = task_control.read()
    return payload

__all__ = [
    "AShareCandidateRegistry",
    "Any",
    "BusinessProfileWorkRepository",
    "COMMON_CORE_STORAGE_NAMESPACE",
    "COMMON_CORE_WRITER_NAME",
    "CONTROL_SCHEMA_VERSION",
    "Callable",
    "CompanyProfileReadService",
    "CompanyProfileResearchWriter",
    "CompanyProfileStageRuntime",
    "CompanyProfileTaskControl",
    "CompanyProfileTaskService",
    "CompanyProfileWorkQueueRunner",
    "DEFAULT_CHECKPOINT_ROOT",
    "DEFAULT_MAX_ELAPSED_SECONDS",
    "DEFAULT_MAX_ITEMS",
    "DEFAULT_OUTPUT_ROOT",
    "DEFAULT_TOTAL_TOKEN_BUDGET",
    "LEGACY_TASK_NAMES_NOT_CONNECTED",
    "LlmDeadlineExceededError",
    "LlmRunBudget",
    "Mapping",
    "OfficialAnnualReportPageSource",
    "PRODUCTION_AUTHORIZATION",
    "PUBLISHED_ACTIONS",
    "PUBLISHED_TASK_NAME",
    "Path",
    "RETIRED_OPERATOR_ENTRIES",
    "SOURCE_ACQUISITION_FLAG",
    "SOURCE_ACQUISITION_POLICY",
    "SOURCE_FOLLOW_UP_FLAG",
    "SOURCE_REQUEST_CONTEXT_FLAG",
    "SemanticProvider",
    "Sequence",
    "StageBudget",
    "WORK_STAGES",
    "_knowledge_cutoff",
    "_normalize_instrument_ids",
    "_resolve_shared_asset_access",
    "_stable_hash",
    "apply_published_publication",
    "default_processing_identity",
    "ensure_business_profile_storage_ready",
    "execute_published_task",
    "get_business_profile_write_coordinator",
    "get_shanghai_time",
    "hashlib",
    "json",
    "load_official_task_candidate_registry",
    "load_publication_control",
    "logging",
    "persist_operator_closure_report",
    "persist_publication_control",
    "processing_identity_from_item",
    "publication_allows_new_writes",
    "published_task_catalog",
    "re",
    "record_operator_closure_report",
    "record_publication_control",
    "record_published_operator_closure",
    "threading",
    "time",
    "try_parse_instrument_key",
    "uuid",
    "versioned_work_identity_hash",
]
