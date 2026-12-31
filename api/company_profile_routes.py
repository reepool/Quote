"""Annual-profile reads/plans and separate, explicitly authorized task commands."""
from __future__ import annotations

import asyncio
import hmac
import os
from functools import lru_cache
from pathlib import Path
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.http_tasks import (
    CompanyProfileHttpTaskRequest, CompanyProfileHttpTasks, HttpTaskError, load_http_task_policy,
)
from research.company_profile.workpaper_enrichment import EnrichmentTarget
from utils.code_utils import convert_to_database_format
from .route_profiles import QuoteAPIRoute

router = APIRouter(tags=["Research"], route_class=QuoteAPIRoute)


def release_native_heap() -> None:
    """Return freed allocator arenas to the OS after a profile read."""
    import gc
    import ctypes
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except OSError:
        return




@lru_cache(maxsize=4)
def _annual_profile_reader_for_root(root: str) -> CompanyProfileReadService:
    """Retain lazy reader validation across requests for this exact local root."""
    return CompanyProfileReadService(root)


def annual_profile_reader() -> CompanyProfileReadService:
    from research.company_profile.operations import DEFAULT_OUTPUT_ROOT

    configured = os.environ.get("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT")
    if configured is not None:
        root = Path(configured).expanduser()
        if not configured.strip() or not root.is_dir():
            raise HTTPException(status_code=503, detail="configured company-profile research root is unavailable")
        return _annual_profile_reader_for_root(str(root.resolve()))
    return _annual_profile_reader_for_root(str(Path(DEFAULT_OUTPUT_ROOT).resolve()))


class EnrichmentPlanRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    base_work_id: str | None = None
    targets: list[EnrichmentTarget] = Field(min_length=1, max_length=12)


class ReviewRecoveryPlanRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    reading_work_id: str | None = Field(default=None, min_length=1)


class AnnualProfileBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instrument_ids: list[str] = Field(min_length=1, max_length=100)
    fiscal_year: int | None = Field(default=None, ge=1990, le=2100)
    as_of: str | None = None
    include_evolution: bool = False


def initialize_annual_profile_tasks(app) -> None:
    """Install once per API worker; initialization/restart never schedules work."""
    if hasattr(app.state, "company_profile_http_tasks"):
        return
    app.state.company_profile_http_tasks = None
    app.state.company_profile_http_task_error = "company_profile_tasks_not_configured"
    if not os.environ.get("QUOTE_COMPANY_PROFILE_TASK_TOKEN", "").strip():
        return
    try:
        app.state.company_profile_http_tasks = CompanyProfileHttpTasks(load_http_task_policy())
    except (HttpTaskError, OSError, ValueError):
        app.state.company_profile_http_task_error = "company_profile_tasks_unavailable"


async def close_annual_profile_tasks(app) -> None:
    service = getattr(app.state, "company_profile_http_tasks", None)
    if service is not None:
        await service.close()


def _require_task_credential(authorization: str | None) -> None:
    expected = os.environ.get("QUOTE_COMPANY_PROFILE_TASK_TOKEN", "").strip()
    if not expected:
        raise HTTPException(status_code=503, detail="company_profile_task_credential_not_configured")
    if not authorization or not hmac.compare_digest(authorization.encode(), ("Bearer " + expected).encode()):
        raise HTTPException(status_code=401, detail="company_profile_task_credential_required",
                            headers={"WWW-Authenticate": "Bearer"})


def annual_profile_tasks(request: Request, authorization: str | None = Header(default=None)) -> CompanyProfileHttpTasks:
    _require_task_credential(authorization)
    initialize_annual_profile_tasks(request.app)
    service = request.app.state.company_profile_http_tasks
    if service is None:
        raise HTTPException(status_code=503, detail=request.app.state.company_profile_http_task_error)
    return service


@router.get("/research/company/annual-profile-tasks")
async def get_annual_company_profile_task_window(
    request: Request, authorization: str | None = Header(default=None),
):
    """Inspect the installed finite window without initializing the command service."""
    _require_task_credential(authorization)
    service = getattr(request.app.state, "company_profile_http_tasks", None)
    try:
        policy = service.policy if service is not None else load_http_task_policy()
        return await asyncio.to_thread(CompanyProfileHttpTasks.window_status, policy,
            closing=service._closing.is_set() if service is not None else False,
            installed_pin=service._pin if service is not None else None)
    except (HttpTaskError, OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="company_profile_tasks_unavailable") from exc


@router.post("/research/company/annual-profile-tasks", status_code=202)
async def submit_annual_company_profile_task(
    request: CompanyProfileHttpTaskRequest,
    service: CompanyProfileHttpTasks = Depends(annual_profile_tasks),
):
    """The only HTTP command that can schedule a finite research invocation."""
    try:
        return await service.submit(request)
    except HttpTaskError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.code) from exc


@router.get("/research/company/annual-profile-tasks/{task_id}")
async def get_annual_company_profile_task(
    task_id: str, service: CompanyProfileHttpTasks = Depends(annual_profile_tasks),
):
    try:
        return await asyncio.to_thread(service.status, task_id)
    except HttpTaskError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.code) from exc


@router.get("/research/company/annual-profile-tasks/{task_id}/result")
async def get_annual_company_profile_task_result(
    task_id: str, service: CompanyProfileHttpTasks = Depends(annual_profile_tasks),
):
    try:
        return await asyncio.to_thread(service.result, task_id)
    except HttpTaskError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.code) from exc


@router.get("/research/company/annual-profiles")
async def get_annual_company_profile_catalog(
    instrument_id: str | None = None,
    exchange: str | None = None,
    review_status: str | None = None,
    fiscal_year: int | None = None,
    latest_only: bool = False,
    as_of: str | None = None,
    change_tier: str | None = None,
    freshness_status: str | None = None,
    listing_risk_status: str | None = None,
    audit_opinion_type: str | None = None,
    include_delisted: bool = True,
    limit: int | None = None,
    offset: int = 0,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """List saved profile headers. Do not project workpapers on this route."""
    try:
        if offset < 0:
            raise ValueError("offset must be >= 0")
        if limit is not None and limit < 1:
            raise ValueError("limit must be >= 1")
        normalized_instrument = (
            convert_to_database_format(instrument_id.strip())
            if instrument_id is not None and instrument_id.strip()
            else None
        )
        return await asyncio.to_thread(
            reader.research_profile_index,
            instrument_id=normalized_instrument,
            exchange=exchange,
            review_status=review_status,
            fiscal_year=fiscal_year,
            latest_only=latest_only,
            as_of=as_of,
            change_tier=change_tier,
            freshness_status=freshness_status,
            listing_risk_status=listing_risk_status,
            audit_opinion_type=audit_opinion_type,
            include_delisted=include_delisted,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        reader.release_retained_validation()
        release_native_heap()


@router.post("/research/company/annual-profiles/query")
async def query_annual_company_profiles(
    request: AnnualProfileBatchRequest,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Read saved annual profiles for a stock list; no model or task execution."""
    try:
        instruments = [convert_to_database_format(item.strip()) for item in request.instrument_ids]
        return await asyncio.to_thread(
            reader.research_profiles,
            instruments,
            fiscal_year=request.fiscal_year,
            as_of=request.as_of,
            include_evolution=request.include_evolution,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        reader.release_retained_validation()
        release_native_heap()


@router.get("/research/company/{instrument_id}/annual-profile/history")
async def get_annual_company_profile_history(
    instrument_id: str,
    as_of: str | None = None,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Return multi-year & same-year revision timeline; never call models on GET."""
    try:
        return await asyncio.to_thread(
            reader.research_profile_history,
            convert_to_database_format(instrument_id),
            as_of=as_of,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        reader.release_retained_validation()
        release_native_heap()


@router.get("/research/company/{instrument_id}/annual-profile/diff")
async def get_annual_company_profile_diff(
    instrument_id: str,
    from_fiscal_year: int | None = None,
    to_fiscal_year: int | None = None,
    from_work_id: str | None = None,
    to_work_id: str | None = None,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Return immutable evolution diff ledger (0 LLM, strictly read-only)."""
    try:
        return await asyncio.to_thread(
            reader.research_profile_diff,
            convert_to_database_format(instrument_id),
            from_fiscal_year=from_fiscal_year,
            to_fiscal_year=to_fiscal_year,
            from_work_id=from_work_id,
            to_work_id=to_work_id,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        reader.release_retained_validation()
        release_native_heap()


@router.get("/research/company/{instrument_id}/annual-profile")
async def get_annual_company_profile(
    instrument_id: str,
    fiscal_year: int | None = None,
    as_of: str | None = None,
    work_id: str | None = None,
    include_evolution: bool = False,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Return research facts, known gaps and scope; never call models on GET."""
    try:
        return await asyncio.to_thread(
            reader.research_profile,
            convert_to_database_format(instrument_id),
            fiscal_year=fiscal_year,
            as_of=as_of,
            work_id=work_id,
            include_evolution=include_evolution,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    finally:
        reader.release_retained_validation()
        release_native_heap()


@router.post("/research/company/{instrument_id}/annual-profile/enrichment-plan")
async def plan_annual_company_profile_enrichment(
    instrument_id: str, request: EnrichmentPlanRequest,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Plan only: execution requires the authorized TaskService and budget."""
    try:
        return await asyncio.to_thread(reader.plan_enrichment, convert_to_database_format(instrument_id),
            request_id=request.request_id, targets=request.targets, base_work_id=request.base_work_id)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/research/company/{instrument_id}/annual-profile/review-plan")
async def plan_annual_company_profile_review_recovery(
    instrument_id: str, request: ReviewRecoveryPlanRequest,
    reader: CompanyProfileReadService = Depends(annual_profile_reader),
):
    """Plan only: a failed reviewer never implies a fresh extraction or paid retry."""
    try:
        return await asyncio.to_thread(reader.plan_review_recovery, convert_to_database_format(instrument_id),
            request_id=request.request_id, reading_work_id=request.reading_work_id)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
