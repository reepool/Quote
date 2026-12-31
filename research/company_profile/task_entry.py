"""Explicit job-plan dependency wiring; operations remains the business owner."""
from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import time
from collections.abc import Callable
from dataclasses import asdict, replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, model_serializer, model_validator

from utils.config_manager import UnifiedConfigManager
from utils.llm import LlmClient, load_project_environment
from utils.llm.budget import (
    DEVELOPMENT_UNPRICED_BILLING,
    LlmRunBudget,
    LogicalRecoveryPolicy,
)
from utils.llm.models import project_root
from utils.llm.orchestration import (
    LlmPoolCoordinatorRegistry,
    ProviderCoordinatorRegistry,
)
from utils.llm.rate_limit import ProfileLimiterRegistry

from .models import PRODUCTION_AUTHORIZATION
from .operations import execute_published_task
from .publication import load_publication_control, publication_allows_new_writes
from .gateway_provider import CommonGatewaySemanticProvider
from .workpaper_enrichment import WorkpaperEnrichmentPlan
from .workpaper_llm import workpaper_processing_identity


def _build_task_llm_client(config: Any, *, physical_budget: Any) -> Any:
    """Construct LlmClient with fresh per-call registries when supported.

    Per-call isolated registries avoid cross-event-loop ``asyncio.Lock`` crashes
    when ``task_entry`` runs across concurrent tasks or distinct event loops,
    while staying compatible with unit-test stubs accepting only
    ``(config, physical_budget=...)``.
    """
    registry_kwargs: dict[str, Any] = {
        "limiter_registry": ProfileLimiterRegistry(),
        "provider_coordinator_registry": ProviderCoordinatorRegistry(),
        "pool_coordinator_registry": LlmPoolCoordinatorRegistry(),
    }
    try:
        sig = inspect.signature(LlmClient)
    except (TypeError, ValueError):
        return LlmClient(config, physical_budget=physical_budget, **registry_kwargs)
    params = sig.parameters
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return LlmClient(config, physical_budget=physical_budget, **registry_kwargs)
    accepted = {key: value for key, value in registry_kwargs.items() if key in params}
    return LlmClient(config, physical_budget=physical_budget, **accepted)


def supported_task_section_guides() -> tuple[str, ...]:
    """Only guides implemented by the workpaper owner may be selected."""
    from .workpaper_llm import (
        CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION,
        EARNING_CONSIDERATION_SECTION_GUIDE_VERSION,
        EARNING_FIRST_SECTION_GUIDE_VERSION,
        EVIDENCE_REVIEW_SECTION_GUIDE_VERSION,
        FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
        TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION,
    )

    return (EARNING_FIRST_SECTION_GUIDE_VERSION, EARNING_CONSIDERATION_SECTION_GUIDE_VERSION,
        EVIDENCE_REVIEW_SECTION_GUIDE_VERSION, CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION,
        TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION, FOCUSED_REVIEW_SECTION_GUIDE_VERSION)


def supported_task_review_policies() -> tuple[str, ...]:
    """Optional explicit review policies selectable on v2 task plans."""
    from .workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY

    return (WORKPAPER_FOCUSED_REVIEW_POLICY,)


def supported_task_metric_format_policies() -> tuple[str, ...]:
    """Optional explicit metric format policies selectable on v2 task plans."""
    from .workpaper_metric_format import LOCAL_PRESERVATION_POLICIES

    return LOCAL_PRESERVATION_POLICIES


def min_v19_physical_requests(fact_count: int, *, shard_size: int = 10) -> int:
    """Minimum physical requests for one v19 company review (K shards + macro + repair + verify)."""
    shards = math.ceil(fact_count / shard_size) if fact_count > 0 else 0
    return shards + 3


def recommended_v19_physical_requests(
    fact_count: int, *, shard_size: int = 10, recovery_headroom: int = 6,
) -> int:
    """Recommended physical request budget for one v19 company review including recovery headroom."""
    return min_v19_physical_requests(fact_count, shard_size=shard_size) + recovery_headroom


class _PlanModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, hide_input_in_errors=True)


class _Profile(_PlanModel):
    name: str = Field(min_length=1)
    model: str = Field(min_length=1)
    host: str = Field(min_length=1)
    attempt_seconds: float = Field(gt=0)
    reasoning_effort: str | None = None
    disable_thinking: bool | None = None
    max_output_tokens_field: Literal["max_tokens", "max_completion_tokens", "max_output_tokens"] | None = None


class _RouteMember(_PlanModel):
    name: str = Field(min_length=1)
    resource: str = Field(min_length=1)
    model: str = Field(min_length=1)
    host: str = Field(min_length=1)


class _RouteSnapshot(_PlanModel):
    name: str = Field(min_length=1)
    pool: str = Field(min_length=1)
    route_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    config_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    logical_seconds: float = Field(gt=0)
    members: tuple[_RouteMember, ...] = Field(min_length=1)


def logical_route_snapshot(
    config: Any, name: str, *, member_timeout_envelope: bool = False,
) -> dict[str, Any]:
    """Capture a route's permission set before authorizing a v2 task plan.

    The gateway route fingerprint intentionally omits transport/resource timing.
    Bind that configuration too, without persisting credentials or dispatching.
    Explicit member envelopes retain the longest configured logical window;
    the default keeps historical snapshots and plan hashes unchanged.
    """
    route = config.route_for_profile(name)
    description = config.describe_logical_profile(name)
    if route is None or not description.enabled:
        raise ValueError("task route must be an enabled configured pool")
    profiles = config.concrete_profiles_for(name)
    resources = {config.resource_for_profile(p).name: config.resource_for_profile(p) for p in profiles}
    contract = {"route": route.safe_dict(), "pool": config.pools[route.pool].safe_dict(),
        "profiles": [
            {k: v for k, v in asdict(p).items() if not (k == "max_output_tokens_cap" and v == 0)}
            for p in profiles
        ],
        "resources": {key: asdict(value) for key, value in sorted(resources.items())},
        "orchestration": asdict(config.orchestration)}
    return {"name": name, "pool": route.pool,
        "route_fingerprint": config.route_fingerprint(name),
        "config_fingerprint": hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest(),
        "logical_seconds": (max if member_timeout_envelope else min)(p.timeout_seconds for p in profiles),
        "members": [{"name": p.name, "resource": config.resource_for_profile(p).name,
            "model": p.model, "host": urlsplit(p.base_url).hostname} for p in profiles]}


def _validate_route_snapshot(config: Any, spec: _RouteSnapshot) -> None:
    frozen = spec.model_dump(mode="json")
    if (logical_route_snapshot(config, spec.name) != frozen
        and logical_route_snapshot(config, spec.name, member_timeout_envelope=True) != frozen):
        raise ValueError("task route configuration or permitted members changed since plan freeze")


class _Budget(_PlanModel):
    seconds: float = Field(gt=0, le=36000)
    tokens: int = Field(gt=0, le=15_000_000)
    physical_requests: int = Field(gt=0, le=192)
    recoveries: int = Field(ge=1)
    logical_seconds: float = Field(gt=0)
    priced_cost_cny: Decimal = Field(gt=0, le=5000)
    billing_mode: Literal["development_unpriced"]


class _RouteBudget(_Budget):
    """Explicit v2 allocation within the unchanged company recovery total."""
    max_per_logical_request: int = Field(ge=0)


class _ZeroRecoveryPolicy(LogicalRecoveryPolicy):
    """Use the gateway's existing zero-recovery admission without changing utils."""

    def __post_init__(self) -> None:
        if self.max_recoveries < 1 or self.max_per_logical_request != 0:
            raise ValueError("zero-recovery policy requires a positive company limit and zero per request")


class _SavedFile(_PlanModel):
    path: Path
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class _SavedSelection(_PlanModel):
    source_descriptor: _SavedFile
    selection_receipt: _SavedFile
    ledger: _SavedFile
    selection_sequence: int = Field(ge=1)


class CompanyProfileTaskPlan(_PlanModel):
    """Parameters of one explicitly authorized research invocation, not a grant."""
    schema_version: Literal["company_profile_task_plan.v1", "company_profile_task_plan.v2"]
    run_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")
    authorization_status: Literal["planned", "authorized"] = "planned"
    approval_reference: str = ""
    action: Literal["first_read", "review_batch", "enrich", "run"]
    instrument_ids: tuple[str, ...] = Field(min_length=1, max_length=100)
    document_versions: dict[str, str]
    knowledge_cutoff: date
    output_root: Path
    checkpoint_root: Path
    extract: _Profile | _RouteSnapshot
    review: _Profile | _RouteSnapshot
    budget: _Budget | _RouteBudget
    review_plans: tuple[dict[str, Any], ...] = ()
    enrichment_plan: WorkpaperEnrichmentPlan | None = None
    saved_selection: _SavedSelection | None = None
    subject_scope_limits: bool = False
    section_guide_version: str | None = None
    source_gap_follow_up: bool = False
    high_output_compact_mode: bool = False
    # Optional consumption identity; omission preserves historical plan hashes.
    review_owner_binding_policy: Literal[
        "unique_existing_fact_id.v1", "unique_existing_fact_id_and_review_local_additions.v2",
    ] | None = None
    workpaper_review_policy: Literal["company_profile_workpaper_review.v19.focused-source-review"] | None = None
    workpaper_semantic_boundary_policy: Literal["company_profile_semantic_boundary.v2"] | None = None
    workpaper_metric_format_policy: Literal[
        "source_metric_unparsed_value_null.v4.local-preservation",
        "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling",
    ] | None = None
    focused_review_shard_size: int | None = Field(default=None, ge=1, le=30)
    cross_year_strategy: dict[str, Any] | None = None
    update_metadata: dict[str, Any] | None = None

    @model_serializer(mode="wrap")
    def preserve_legacy_shape(self, handler):
        payload = handler(self)
        if not self.subject_scope_limits:
            payload.pop("subject_scope_limits", None)
        if self.section_guide_version is None:
            payload.pop("section_guide_version", None)
        if not self.source_gap_follow_up:
            payload.pop("source_gap_follow_up", None)
        if not self.high_output_compact_mode:
            payload.pop("high_output_compact_mode", None)
        if self.review_owner_binding_policy is None:
            payload.pop("review_owner_binding_policy", None)
        if self.workpaper_review_policy is None:
            payload.pop("workpaper_review_policy", None)
        if self.workpaper_semantic_boundary_policy is None:
            payload.pop("workpaper_semantic_boundary_policy", None)
        if self.workpaper_metric_format_policy is None:
            payload.pop("workpaper_metric_format_policy", None)
        if self.focused_review_shard_size is None:
            payload.pop("focused_review_shard_size", None)
        if self.saved_selection is None:
            payload.pop("saved_selection", None)
        if self.cross_year_strategy is None:
            payload.pop("cross_year_strategy", None)
        if self.update_metadata is None:
            payload.pop("update_metadata", None)
        return payload

    @model_validator(mode="after")
    def bound_scope(self):
        import re

        if (len(set(self.instrument_ids)) != len(self.instrument_ids)
            or any(not re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", code) for code in self.instrument_ids)
            or set(self.document_versions) != set(self.instrument_ids)
            or any(not value.strip() for value in self.document_versions.values())):
            raise ValueError("task plan requires distinct canonical stocks and their document versions")
        if self.authorization_status == "authorized" and not self.approval_reference.strip():
            raise ValueError("authorized task plan requires its approval reference")
        routed = self.schema_version == "company_profile_task_plan.v2"
        if self.workpaper_semantic_boundary_policy is not None and not routed:
            raise ValueError("workpaper_semantic_boundary_policy requires an explicit v2 task plan")
        if self.workpaper_metric_format_policy is not None and not routed:
            raise ValueError("workpaper_metric_format_policy requires an explicit v2 task plan")
        if self.saved_selection is not None and (
            not routed or len(self.instrument_ids) != 1 or self.action not in {"run", "first_read"}
        ):
            raise ValueError("saved_selection requires an explicit single-stock v2 run/first_read")
        if self.review_owner_binding_policy is not None and not routed:
            raise ValueError("review_owner_binding_policy requires an explicit v2 task plan")
        if self.workpaper_review_policy is not None:
            if not routed:
                raise ValueError("workpaper_review_policy requires an explicit v2 task plan")
            if self.action != "review_batch" and self.budget.physical_requests < 4:
                raise ValueError("v19 focused review requires budget.physical_requests >= 4 (shards + macro + repair + verify)")
        if self.focused_review_shard_size is not None and self.workpaper_review_policy is None:
            raise ValueError("focused_review_shard_size requires workpaper_review_policy=v19")
        if self.source_gap_follow_up and (
            not routed or len(self.instrument_ids) != 1
            or self.action not in {"run", "first_read", "review_batch"}
        ):
            raise ValueError("source_gap_follow_up requires a v2 single-stock run/first_read/review_batch")
        if self.budget.seconds > 12600 and not (self.source_gap_follow_up or self.high_output_compact_mode):
            raise ValueError("extended company time requires source_gap_follow_up or high_output_compact_mode")
        if self.action == "run" and not routed:
            raise ValueError("inline run requires an explicit v2 task plan")
        if self.section_guide_version is not None:
            if not routed:
                raise ValueError("section_guide_version requires an explicit v2 task plan")
            if self.section_guide_version not in supported_task_section_guides():
                raise ValueError("unsupported task section_guide_version")
        if routed:
            if (not isinstance(self.extract, _RouteSnapshot) or not isinstance(self.review, _RouteSnapshot)
                or (self.extract.name, self.extract.pool) != ("semantic_extraction", "shared_semantic")
                or (self.review.name, self.review.pool) != ("workpaper_review", "workpaper_review")):
                raise ValueError("v2 plans require frozen extraction and review logical pool routes")
            if "subject_scope_limits" in self.model_fields_set and not self.subject_scope_limits:
                raise ValueError("v2 plans retain the existing source-review subject limits")
            self.subject_scope_limits = True
        elif not isinstance(self.extract, _Profile) or not isinstance(self.review, _Profile):
            raise ValueError("v1 plans require concrete profile contracts")
        if isinstance(self.budget, _RouteBudget):
            if not routed:
                raise ValueError("max_per_logical_request requires an explicit v2 task plan")
            if self.budget.max_per_logical_request > self.budget.recoveries:
                raise ValueError("max_per_logical_request cannot exceed company recoveries")
        if (self.budget.logical_seconds > self.budget.seconds
            or self.budget.recoveries > self.budget.physical_requests
            or (not routed and any(p.attempt_seconds > self.budget.logical_seconds for p in (self.extract, self.review)))):
            raise ValueError("task plan time/recovery limits are inconsistent")
        if self.action != "review_batch" and self.review_plans:
            raise ValueError("only review_batch can load saved review plans")
        if self.action == "enrich":
            plan = self.enrichment_plan
            if (plan is None or self.instrument_ids != (plan.report.instrument_id,)
                or self.document_versions[plan.report.instrument_id] != plan.report.document_version):
                raise ValueError("enrich requires exactly its bound stock/report and enrichment plan")
        elif self.enrichment_plan is not None:
            raise ValueError("only enrich can load an enrichment plan")
        if self.action == "review_batch":
            from .workpaper_review import SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY, REVIEW_OWNER_BINDING_POLICY

            saved_resumes = [p for p in self.review_plans
                if p.get("source_recheck_policy") in {SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY}]
            if saved_resumes and (self.review_owner_binding_policy != REVIEW_OWNER_BINDING_POLICY
                or self.source_gap_follow_up or len(self.instrument_ids) != 1
                or any(not p.get("saved_review_input") for p in saved_resumes)):
                raise ValueError("saved response resume requires explicit single-stock ownership and no source follow-up")
            if (len(self.review_plans) != len(self.instrument_ids)
                or {p.get("instrument_id") for p in self.review_plans} != set(self.instrument_ids)
                or any(not isinstance(p.get("report"), dict)
                       or p["report"].get("document_version") != self.document_versions[p["instrument_id"]]
                       for p in self.review_plans)):
                raise ValueError("review plan scope/report version differs from the task plan")
        return self


def task_section_guide_version(plan: CompanyProfileTaskPlan, output_root: Path) -> str | None:
    """Resolve v2 selection, binding saved reviews before any gateway is created."""
    if plan.schema_version != "company_profile_task_plan.v2":
        return None
    from .workpaper_llm import EARNING_FIRST_SECTION_GUIDE_VERSION

    selected = plan.section_guide_version
    if plan.action == "review_batch":
        from .reads import CompanyProfileReadService, _record_processing_identity
        from .workpaper_review import workpaper_hash

        reader = CompanyProfileReadService(output_root)
        versions = set()
        for saved_plan in plan.review_plans:
            record = reader._latest_by_instrument(work_id=saved_plan.get("reading_work_id"),
                include_enrichments=True).get(saved_plan["instrument_id"])
            guide = _record_processing_identity(record).get("section_guide_version") if record is not None else None
            if selected is None and guide not in supported_task_section_guides()[1:]:
                # Historical authors (v4/v5/absent) retain the old v2 review
                # behavior. New v7/v8/v9 sources must keep their saved contract.
                versions.add(EARNING_FIRST_SECTION_GUIDE_VERSION)
                continue
            if (record is None or record.report.model_dump(mode="json") != saved_plan["report"]
                or workpaper_hash(record.workpaper) != saved_plan.get("workpaper_sha256")):
                raise ValueError("saved review processing policy requires its unchanged reading/report/hash")
            if guide not in supported_task_section_guides():
                raise ValueError("unsupported saved review section_guide_version")
            if record.workpaper.generation is None or record.workpaper.generation.section_guide_version != guide:
                raise ValueError("saved review section guide differs from its generation")
            versions.add(guide)
        if len(versions) != 1:
            raise ValueError("review_batch requires one saved section guide version")
        saved_version = versions.pop()
        if selected is not None and selected != saved_version:
            raise ValueError("task section_guide_version differs from saved review policy")
        return saved_version
    return selected or EARNING_FIRST_SECTION_GUIDE_VERSION


def task_semantic_boundary_policy(plan: CompanyProfileTaskPlan, output_root: Path) -> str | None:
    """Resolve saved-review policy before creating the gateway or starting a run."""
    from .workpaper_semantic_policy import SEMANTIC_BOUNDARY_FLAG, resolve_semantic_boundary_policy

    selected = plan.workpaper_semantic_boundary_policy
    if plan.action == "enrich":
        from .reads import CompanyProfileReadService, _record_processing_identity
        from .workpaper_review import workpaper_hash

        parent = plan.enrichment_plan
        record = CompanyProfileReadService(output_root)._latest_by_instrument(
            work_id=parent.base_work_id, include_enrichments=True).get(parent.report.instrument_id)
        original = _record_processing_identity(record).get(SEMANTIC_BOUNDARY_FLAG) if record is not None else None
        if selected is None and original is None:
            return None
        if record is None or record.report != parent.report or workpaper_hash(record.workpaper) != parent.base_workpaper_sha256:
            raise ValueError("enrichment semantic policy requires its unchanged parent reading/report/hash")
        return resolve_semantic_boundary_policy(selected, original)
    if plan.action != "review_batch":
        return selected
    from .reads import CompanyProfileReadService, _record_processing_identity
    from .workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, workpaper_hash

    reader = CompanyProfileReadService(output_root)
    policies = set()
    for saved in plan.review_plans:
        record = reader._latest_by_instrument(work_id=saved.get("reading_work_id"),
            include_enrichments=True).get(saved["instrument_id"])
        original = _record_processing_identity(record).get(SEMANTIC_BOUNDARY_FLAG) if record is not None else None
        if selected is None and original is None:
            policies.add(None)  # Historical plans keep their existing validation path.
            continue
        if (record is None or record.report.model_dump(mode="json") != saved["report"]
            or workpaper_hash(record.workpaper) != saved.get("workpaper_sha256")):
            raise ValueError("saved review semantic policy requires its unchanged reading/report/hash")
        retained = record.workpaper.quality_review is not None and saved.get("source_recheck_policy") != CURRENT_DRAFT_REVIEW_POLICY
        policies.add(resolve_semantic_boundary_policy(selected, original, retained=retained))
    if len(policies) > 1:
        raise ValueError("review_batch requires one saved semantic boundary policy")
    return policies.pop() if policies else selected


class _SavedDraft(_PlanModel):
    checkpoint: _SavedFile
    selection_receipt: _SavedFile
    failed_receipt: _SavedFile
    ledger: _SavedFile
    selection_sequence: int = Field(ge=1)
    failed_sequence: int = Field(ge=1)


class _SavedCompleteDraft(_PlanModel):
    source_descriptor: _SavedFile
    selection_receipt: _SavedFile
    failed_receipt: _SavedFile
    ledger: _SavedFile
    selection_sequence: int = Field(ge=1)
    failed_sequence: int = Field(ge=1)


class CompanyProfileLocalTaskPlan(_PlanModel):
    """One saved-content invocation; deliberately has no model or supplier budget."""
    schema_version: Literal["company_profile_local_task_plan.v1"]
    run_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")
    authorization_status: Literal["planned", "authorized"] = "planned"
    approval_reference: str = ""
    action: Literal["run"]
    instrument_ids: tuple[str, ...] = Field(min_length=1, max_length=1)
    document_versions: dict[str, str]
    knowledge_cutoff: date
    output_root: Path
    checkpoint_root: Path
    max_elapsed_seconds: float = Field(gt=0, le=7200)
    saved_draft: _SavedDraft | _SavedCompleteDraft
    consumption_mode: Literal["local_format_only", "local_enrichment_schema_only", "local_complete_response", "local_accepted_binding_response"] = "local_format_only"

    @model_validator(mode="after")
    def scope(self):
        import re

        if (not re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", self.instrument_ids[0])
            or set(self.document_versions) != set(self.instrument_ids)
            or any(not re.fullmatch(r"[0-9a-f]{64}", value) for value in self.document_versions.values())
            or self.authorization_status == "authorized" and not self.approval_reference.strip()):
            raise ValueError("local saved-content plan requires its explicit single report and authority")
        if (self.consumption_mode in {"local_complete_response", "local_accepted_binding_response"}) != isinstance(self.saved_draft, _SavedCompleteDraft):
            raise ValueError("complete saved response requires its explicit new source descriptor")
        return self


class _PlanProvider(CommonGatewaySemanticProvider):
    """Bind each original gateway request to this invocation's explicit source."""
    document_versions: dict[str, str]
    route_specs: tuple[_RouteSnapshot, ...] = ()

    def workpaper_request(self, **kwargs):
        report = kwargs["report"]
        if self.document_versions.get(report.instrument_id) != report.document_version:
            raise ValueError("task plan does not authorize this stock/report version")
        if self.route_specs:
            for spec in self.route_specs:
                _validate_route_snapshot(self._client.config, spec)
            is_review = kwargs["purpose"] in {"review_profile_workpaper", "verify_profile_workpaper_repair"}
            spec = self.route_specs[1 if is_review else 0]
            kwargs["profile_override"] = spec.name
            kwargs["timeout_seconds"] = min(spec.logical_seconds, self._timeout_seconds,
                self.run_budget.remaining_time())
            if kwargs["timeout_seconds"] <= 0:
                raise TimeoutError("task budget expired before role request")
        self.execution_authorization["document_version"] = report.document_version
        return super().workpaper_request(**kwargs)


def _save_result(path: Path, value: dict) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(path)


class _TaskReceiptTransport:
    """Keep this explicit research run's public wire bodies, never credentials."""

    def __init__(self, delegate: Any, directory: Path, before_send: Callable[[], None] | None = None) -> None:
        self.delegate, self.directory, self.sequence = delegate, directory, 0
        self.before_send = before_send

    async def send(self, url, headers, payload, timeout_seconds):
        if self.before_send is not None:
            self.before_send()
        self.sequence += 1
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / f"{self.sequence:03d}.json"
        receipt = {"host": urlsplit(url).hostname, "request": payload,
                   "physical_timeout_seconds": timeout_seconds,
                   "response_representation": "parsed_provider_envelope_preserving_content_strings"}
        _save_result(path, receipt)
        started = time.monotonic()
        try:
            from utils.llm.transport import strip_reasoning_fields

            response = await self.delegate.send(url, headers, payload, timeout_seconds)
            receipt.update(status_code=response.status_code, response=strip_reasoning_fields(response.data),
                           provider_request_id=response.provider_request_id)
            return response
        except BaseException as exc:
            receipt["error_type"] = type(exc).__name__
            raise
        finally:
            receipt["elapsed_seconds"] = time.monotonic() - started
            _save_result(path, receipt)

    async def release_client(self):
        release = getattr(self.delegate, "release_client", None)
        if release is not None:
            await release()

    async def close(self):
        await self.delegate.close()


async def execute_configured_task(
    *, action: str, storage: Any, execution_plan_file: str | Path,
    shared_asset_access: Any = None, output_directory: str | Path | None = None,
    reason: str = "operator_request", page_source: Any = None, llm_config: Any = None,
    shared_started_wall: float | None = None,
) -> dict[str, Any]:
    """Adapt an explicit job plan to the original application; never infer a run.

    Reusing a started run_id never constructs a fresh budget. An interrupted run
    remains inspectable; a new execution requires a new bounded authorized plan.
    """
    entry_started = time.monotonic()
    source = Path(execution_plan_file).read_text(encoding="utf-8")
    metadata = json.loads(source)
    local = isinstance(metadata, dict) and metadata.get("schema_version") == "company_profile_local_task_plan.v1"
    plan = (CompanyProfileLocalTaskPlan if local else CompanyProfileTaskPlan).model_validate_json(source)
    normalized = action.strip().lower()
    root = project_root()
    output_root = root / plan.output_root
    checkpoint_root = root / plan.checkpoint_root
    arguments = dict(storage=storage, output_root=output_root, checkpoint_root=checkpoint_root,
        shared_asset_access=shared_asset_access, page_source=page_source,
        knowledge_cutoff=plan.knowledge_cutoff.isoformat(), instrument_ids=plan.instrument_ids)
    if normalized in {"preview", "status", "pause", "query", "export"}:
        return await execute_published_task(action=normalized, reason=reason,
            output_directory=output_directory, **arguments)
    if normalized != plan.action or plan.authorization_status != "authorized":
        raise ValueError("execution requires a matching explicitly authorized task plan")
    local_started = time.monotonic()
    if local:
        from .saved_draft_input import load_saved_draft_input

        saved = load_saved_draft_input(plan, root)
    elif plan.saved_selection is not None:
        from .saved_draft_input import load_saved_selection_input

        saved = load_saved_selection_input(plan, root)
        arguments["page_source"] = saved.source
    parameters = plan.model_dump(mode="json")
    shared_remaining = None
    if shared_started_wall is not None:
        from .workpaper_review import SAVED_REVIEW_RESUME_POLICY

        if (local or plan.action != "review_batch" or len(plan.review_plans) != 1
            or plan.review_plans[0].get("source_recheck_policy") != SAVED_REVIEW_RESUME_POLICY
            or not math.isfinite(shared_started_wall) or not 0 < shared_started_wall <= time.time()):
            raise ValueError("shared card clock requires an explicit saved-response plan and A's started_wall")
        shared_remaining = shared_started_wall + 104400 - time.time()
        if shared_remaining <= 0:
            raise TimeoutError("shared 6.GV business deadline exhausted")
        parameters["shared_business_clock"] = {"started_wall": shared_started_wall, "total_seconds": 104400}
    if local and plan.consumption_mode == "local_format_only":
        parameters.pop("consumption_mode")  # Existing local fingerprints stay exact.
    if not local and plan.enrichment_plan is None:
        parameters.pop("enrichment_plan")  # Preserve fingerprints of existing v1 execution files.
    fingerprint = hashlib.sha256(json.dumps(parameters, sort_keys=True).encode()).hexdigest()
    run_root = checkpoint_root / "executions" / plan.run_id
    marker, result_path = run_root / "started.json", run_root / "result.json"
    if marker.exists():
        if json.loads(marker.read_text()) != {"plan_sha256": fingerprint}:
            raise ValueError("run_id already belongs to different task parameters")
        if result_path.exists():
            return json.loads(result_path.read_text())
        raise ValueError("task plan already started; inspect saved state instead of reopening its budget")
    guide_version = None if local else task_section_guide_version(plan, output_root)
    semantic_boundary_policy = None if local else task_semantic_boundary_policy(plan, output_root)
    if not local and plan.action == "review_batch" and plan.workpaper_review_policy is not None:
        from .reads import CompanyProfileReadService
        from .workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY, workpaper_elements
        from .workpaper_review import DEFAULT_FOCUSED_REVIEW_SHARD_SIZE

        if plan.workpaper_review_policy == WORKPAPER_FOCUSED_REVIEW_POLICY:
            from .workpaper_review import SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY, plan_review_follow_up

            shard_size = plan.focused_review_shard_size or DEFAULT_FOCUSED_REVIEW_SHARD_SIZE
            reader = CompanyProfileReadService(output_root)
            required_total = 0
            for saved_plan in plan.review_plans:
                rec = reader._latest_by_instrument(
                    work_id=saved_plan.get("reading_work_id"), include_enrichments=True,
                ).get(saved_plan["instrument_id"])
                if saved_plan.get("source_recheck_policy") == SAVED_WIRE_FOLLOWUP_POLICY:
                    current = reader.plan_review_recovery(saved_plan["instrument_id"],
                        request_id=saved_plan["request_id"], reading_work_id=saved_plan["reading_work_id"],
                        source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,
                        saved_review_input=saved_plan.get("saved_review_input"))
                    if current != saved_plan:
                        raise ValueError("saved-wire task plan is stale or its derived stage count changed")
                    required_total += current["review_follow_up"]["max_new_logical_requests"]
                elif saved_plan.get("source_recheck_policy") == SAVED_REVIEW_RESUME_POLICY:
                    required_total += 2
                elif rec is not None and getattr(rec, "workpaper", None) is not None:
                    if rec.workpaper.quality_review is not None and saved_plan.get("source_recheck_policy") is None:
                        follow_up = plan_review_follow_up(rec.workpaper, rec.workpaper_receipts)
                        if follow_up.get("resume_mode") == "verify_only":
                            required_total += 1
                            continue
                        if follow_up.get("resume_mode") == "repair_and_verify":
                            required_total += 2
                            continue
                    fact_count = sum(len(el.facts) for el in workpaper_elements(rec.workpaper).values())
                    required_total += min_v19_physical_requests(fact_count, shard_size=shard_size)
            if required_total > plan.budget.physical_requests:
                raise ValueError(
                    f"v19 focused review requires at least {required_total} physical_requests "
                    f"for saved draft fact counts (got {plan.budget.physical_requests})"
                )
    if not publication_allows_new_writes(load_publication_control(checkpoint_root)):
        raise ValueError("research publication is stopped; task plan was not started")
    if local:
        remaining = plan.max_elapsed_seconds - (time.monotonic() - local_started)
        if remaining <= 0:
            raise TimeoutError("local saved-content budget expired while binding inputs")
        run_root.mkdir(parents=True, exist_ok=True)
        with marker.open("x", encoding="utf-8") as stream:
            json.dump({"plan_sha256": fingerprint}, stream)
        try:
            result = await execute_published_task(action="run", provider=None,
                processing_identity=saved.identity, page_source=saved.source,
                token_budget=0, max_items=1, max_elapsed_seconds=remaining,
                **{k: v for k, v in arguments.items() if k != "page_source"})
            result["execution_plan"] = {"run_id": plan.run_id, "plan_sha256": fingerprint,
                "mode": plan.consumption_mode, "new_model_requests": 0, "added_supplier_usage": 0,
                "production_authorization": PRODUCTION_AUTHORIZATION}
            _save_result(result_path, result)
            return result
        except Exception as exc:
            _save_result(result_path, {"action": "run", "state": "failed", "error_type": type(exc).__name__,
                "production_authorization": PRODUCTION_AUTHORIZATION})
            raise
    load_project_environment()
    config = llm_config if llm_config is not None else UnifiedConfigManager("config").get_llm_config()
    if not config.enabled:
        raise ValueError("LLM gateway is disabled")
    routed = plan.schema_version == "company_profile_task_plan.v2"
    profiles = {}
    for spec in (plan.extract, plan.review):
        if routed:
            _validate_route_snapshot(config, spec)
            if any(not os.environ.get(config.profiles[p.name].api_key_env) for p in spec.members):
                raise ValueError("task route member credentials are not configured")
            continue
        profile = config.profiles.get(spec.name)
        if (profile is None or not profile.enabled or profile.model != spec.model
            or urlsplit(profile.base_url).hostname != spec.host
            or (spec.reasoning_effort is not None and profile.reasoning_effort != spec.reasoning_effort)):
            raise ValueError("task profile identity differs from enabled shared configuration")
        if not os.environ.get(profile.api_key_env):
            raise ValueError("task profile credentials are not configured")
        overrides = {key: getattr(spec, key) for key in ("disable_thinking", "max_output_tokens_field")
                     if getattr(spec, key) is not None}
        bound = replace(profile, timeout_seconds=plan.budget.logical_seconds,
            attempt_timeout_seconds=spec.attempt_seconds, max_retries=1, max_schema_repair_attempts=1, **overrides)
        if spec.name in profiles and profiles[spec.name] != bound:
            raise ValueError("one profile cannot carry conflicting task-local settings")
        profiles[spec.name] = bound
    if not routed:
        config = replace(config, profiles=profiles, routes={}, pools={})
    if plan.high_output_compact_mode:
        resolved_concrete = []
        for spec in (plan.extract, plan.review):
            if routed:
                resolved_concrete.extend(
                    p for p in config.concrete_profiles_for(spec.name) if p.enabled
                )
            else:
                p = config.profiles.get(spec.name)
                if p is not None and p.enabled:
                    resolved_concrete.append(p)
        missing_caps = sorted({p.name for p in resolved_concrete if p.max_output_tokens_cap <= 0})
        if missing_caps:
            raise ValueError(
                "high_output_compact_mode requires explicit max_output_tokens_cap > 0 "
                f"on all enabled profiles: {', '.join(missing_caps)}"
            )
    deadline = (entry_started if routed else time.monotonic()) + plan.budget.seconds
    if shared_remaining is not None:
        deadline = min(deadline, entry_started + shared_remaining)
    if deadline <= time.monotonic():
        raise TimeoutError("task budget expired while preparing route inputs")
    run_root.mkdir(parents=True, exist_ok=True)
    with marker.open("x", encoding="utf-8") as stream:
        json.dump({"plan_sha256": fingerprint}, stream)
    per_logical = plan.budget.max_per_logical_request if isinstance(plan.budget, _RouteBudget) else 1
    policy_type = _ZeroRecoveryPolicy if per_logical == 0 else LogicalRecoveryPolicy
    budget = LlmRunBudget(deadline=deadline, prices={},
        max_tokens=plan.budget.tokens, max_requests=plan.budget.physical_requests,
        max_cost_cny=plan.budget.priced_cost_cny, ledger_path=run_root/"budget.json",
        billing_mode=DEVELOPMENT_UNPRICED_BILLING, recovery_policy=policy_type(plan.budget.recoveries, per_logical),
        run_authorization="company_profile_workpaper_development.2026-11-11")
    client = None
    try:
        client = _build_task_llm_client(config, physical_budget=budget)
        def check_routes():
            for spec in (plan.extract, plan.review):
                _validate_route_snapshot(client.config, spec)
        client.transport = _TaskReceiptTransport(client.transport, run_root / "receipts",
            before_send=check_routes if routed else None)
        role_options = {}
        if routed:
            from .workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY

            role_options["business_role_review_policy"] = BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
        from .workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY

        focused_review = plan.workpaper_review_policy == WORKPAPER_FOCUSED_REVIEW_POLICY
        identity = workpaper_processing_identity(real=True, review=True, review_profile=plan.review.name,
            subject_scope_limits=plan.subject_scope_limits,
            compact_high_output=plan.high_output_compact_mode,
            review_owner_binding_policy=plan.review_owner_binding_policy,
            semantic_boundary_policy=semantic_boundary_policy,
            focused_review=focused_review, **role_options)
        if focused_review and plan.focused_review_shard_size is not None:
            identity["focused_review_shard_size"] = plan.focused_review_shard_size
        if plan.cross_year_strategy:
            identity["cross_year_strategy"] = dict(plan.cross_year_strategy)
            cy_mode = plan.cross_year_strategy.get("mode")
            if cy_mode:
                identity["update_mode"] = str(cy_mode)
            if plan.cross_year_strategy.get("regime"):
                identity["regime"] = dict(plan.cross_year_strategy["regime"])
        if plan.update_metadata:
            identity["update_metadata"] = dict(plan.update_metadata)
            if plan.update_metadata.get("change_tier"):
                identity["change_tier"] = str(plan.update_metadata["change_tier"])
        extract_max_out = int(identity.get("workpaper_max_output_tokens", 12000))
        review_max_out = int(identity.get("review_max_output_tokens", 16384)) if plan.high_output_compact_mode else 16384
        provider = _PlanProvider(client=client, profile=plan.extract.name, max_output_tokens=extract_max_out,
            timeout_seconds=plan.budget.logical_seconds,
            execution_authorization={"status": "authorized", "approval_reference": plan.approval_reference})
        provider.document_versions = plan.document_versions
        if routed:
            provider.route_specs = (plan.extract, plan.review)
        identity.update(logical_request_timeout_seconds=plan.budget.logical_seconds,
            review_max_output_tokens=review_max_out, repair_profile=plan.extract.name)
        if routed:
            from .workpaper_llm import (
                NESTED_NUMBERING_PREPROCESSING_VERSION,
            )
            from .workpaper_metric_format import (
                LOCAL_METRIC_PRESERVATION_POLICY,
                METRIC_FORMAT_FLAG,
            )

            identity[METRIC_FORMAT_FLAG] = (
                plan.workpaper_metric_format_policy or LOCAL_METRIC_PRESERVATION_POLICY
            )
            identity.update(section_guide_version=guide_version,
                preprocessing_version=NESTED_NUMBERING_PREPROCESSING_VERSION)
            identity["task_route_snapshots"] = [spec.model_dump(mode="json") for spec in provider.route_specs]
            if normalized == "run":
                identity["workpaper_explicit_run"] = True
        if plan.source_gap_follow_up:
            from .workpaper import SOURCE_ACQUISITION_FLAG, SOURCE_ACQUISITION_POLICY, SOURCE_FOLLOW_UP_FLAG

            identity[SOURCE_ACQUISITION_FLAG] = SOURCE_ACQUISITION_POLICY
            if normalized in {"run", "review_batch"}:
                identity[SOURCE_FOLLOW_UP_FLAG] = True
        if plan.saved_selection is not None:
            identity["workpaper_extraction_resume_hash"] = saved.identity["workpaper_extraction_resume_hash"]
            identity["workpaper_selection_only"] = True
        result = await execute_published_task(action=normalized, provider=provider,
            processing_identity=identity, execution_budget=budget, token_budget=plan.budget.tokens,
            max_items=len(plan.instrument_ids), max_elapsed_seconds=budget.remaining_time(),
            review_plans=plan.review_plans or None,
            enrichment_plan=plan.enrichment_plan.model_dump(mode="json") if plan.enrichment_plan else None,
            **arguments)
        result["execution_plan"] = {"run_id": plan.run_id, "plan_sha256": fingerprint,
            "budget_path": str(run_root/"budget.json"), "production_authorization": PRODUCTION_AUTHORIZATION}
        if routed:
            result["execution_plan"]["processing_policy"] = {
                key: identity[key] for key in ("section_guide_version", "prompt_version",
                    "preprocessing_version", "workpaper_review_policy")}
            if plan.review_owner_binding_policy is not None:
                from .workpaper_review import REVIEW_OWNER_BINDING_FLAG

                result["execution_plan"]["processing_policy"][REVIEW_OWNER_BINDING_FLAG] = plan.review_owner_binding_policy
            if semantic_boundary_policy is not None:
                from .workpaper_semantic_policy import SEMANTIC_BOUNDARY_FLAG

                result["execution_plan"]["processing_policy"][SEMANTIC_BOUNDARY_FLAG] = semantic_boundary_policy
            if plan.workpaper_metric_format_policy is not None:
                from .workpaper_metric_format import METRIC_FORMAT_FLAG

                result["execution_plan"]["processing_policy"][METRIC_FORMAT_FLAG] = identity[METRIC_FORMAT_FLAG]
        _save_result(result_path, result)
        return result
    except Exception as exc:
        _save_result(result_path, {"action": normalized, "state": "failed", "error_type": type(exc).__name__,
            "production_authorization": PRODUCTION_AUTHORIZATION})
        raise
    finally:
        _save_result(run_root/"budget.json", budget.snapshot())
        if client is not None:
            await client.close()
