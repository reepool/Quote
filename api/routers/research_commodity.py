"""Special commodity and futures research API routes."""

import asyncio
import inspect
import json
import sys
import uuid
from datetime import date, datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, Query
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Set,
)
from database.connection import db_workload_context
from ..data_query_contract import DataQueryRoute
from ..security import require_scopes
from .common import _query_default, _research_service_target, _run_data_task_workload

router = APIRouter(route_class=DataQueryRoute)

_MAX_COMPLETED_SYNC_RUNS = 200
_ACTIVE_SYNC_STATES = frozenset({"queued", "running"})


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _get_scheduler_instance() -> Any:
    """Return initialized TaskScheduler singleton if already imported, without cold-import cost."""
    sched_mod = sys.modules.get("scheduler.scheduler")
    if sched_mod is None:
        return None
    cls = getattr(sched_mod, "TaskScheduler", None)
    if cls is None:
        return None
    return getattr(cls, "_instance", None)


class _ManagedSyncRunRegistry:
    """Bounded in-process registry for deduplicated, cancellable API sync runs."""

    def __init__(self, max_completed: int = _MAX_COMPLETED_SYNC_RUNS) -> None:
        self._max_completed = max(10, int(max_completed))
        self._runs: Dict[str, Dict[str, Any]] = {}
        self._active_by_key: Dict[str, str] = {}
        self._tasks: Dict[str, asyncio.Task[Any]] = {}
        self._bg_refs: Set[asyncio.Task[Any]] = set()

    def _prune_completed(self) -> None:
        completed = [
            (run_id, rec.get("finished_at") or rec.get("created_at") or "")
            for run_id, rec in self._runs.items()
            if rec.get("state") not in _ACTIVE_SYNC_STATES
        ]
        if len(completed) <= self._max_completed:
            return
        completed.sort(key=lambda pair: pair[1])
        excess = len(completed) - self._max_completed
        for run_id, _ in completed[:excess]:
            self._runs.pop(run_id, None)

    def _snapshot(self, record: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "run_id": record["run_id"],
            "job_name": record["job_name"],
            "state": record["state"],
            "cancel_requested": bool(record.get("cancel_requested", False)),
            "created_at": record["created_at"],
            "started_at": record.get("started_at"),
            "finished_at": record.get("finished_at"),
            "result": record.get("result"),
            "error": record.get("error"),
            "backend": record.get("backend", "managed_api_runner"),
        }

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        record = self._runs.get(run_id)
        if record is None:
            return None
        return self._snapshot(record)

    async def submit(
        self,
        job_name: str,
        target: Callable[..., Any],
        kwargs: Dict[str, Any],
    ) -> Dict[str, Any]:
        dedup_key = f"{job_name}:{json.dumps(kwargs, sort_keys=True, default=str)}"
        existing_id = self._active_by_key.get(dedup_key)
        if existing_id is not None:
            existing = self._runs.get(existing_id)
            if existing is not None and existing.get("state") in _ACTIVE_SYNC_STATES:
                snap = self._snapshot(existing)
                snap["status"] = "duplicate"
                snap["deduplicated"] = True
                return snap
            self._active_by_key.pop(dedup_key, None)

        run_id = uuid.uuid4().hex[:12]
        record: Dict[str, Any] = {
            "run_id": run_id,
            "job_name": job_name,
            "dedup_key": dedup_key,
            "state": "queued",
            "cancel_requested": False,
            "created_at": _utc_now_iso(),
            "started_at": None,
            "finished_at": None,
            "result": None,
            "error": None,
            "backend": "managed_api_runner",
        }
        self._runs[run_id] = record
        self._active_by_key[dedup_key] = run_id

        async def _runner() -> None:
            record["state"] = "running"
            record["started_at"] = _utc_now_iso()
            try:
                result = await _invoke_research_sync_callable(target, kwargs)
                if record.get("cancel_requested"):
                    record["state"] = "cancelled"
                else:
                    record["state"] = "succeeded"
                    record["result"] = result
            except asyncio.CancelledError:
                record["state"] = "cancelled"
                raise
            except Exception as exc:
                record["state"] = "failed"
                record["error"] = str(exc)
            finally:
                record["finished_at"] = _utc_now_iso()
                if self._active_by_key.get(dedup_key) == run_id:
                    self._active_by_key.pop(dedup_key, None)
                self._tasks.pop(run_id, None)
                self._prune_completed()

        task = asyncio.create_task(_runner())
        self._tasks[run_id] = task
        self._bg_refs.add(task)
        task.add_done_callback(self._bg_refs.discard)

        snap = self._snapshot(record)
        snap["status"] = "accepted"
        snap["deduplicated"] = False
        return snap

    def cancel(self, run_id: str) -> Optional[Dict[str, Any]]:
        record = self._runs.get(run_id)
        if record is None:
            return None
        if record["state"] in _ACTIVE_SYNC_STATES:
            record["cancel_requested"] = True
            task = self._tasks.get(run_id)
            if task is not None and not task.done():
                task.cancel()
            record["state"] = "cancelled"
            record["finished_at"] = _utc_now_iso()
            dedup_key = record.get("dedup_key")
            if dedup_key and self._active_by_key.get(dedup_key) == run_id:
                self._active_by_key.pop(dedup_key, None)
        snap = self._snapshot(record)
        snap["status"] = snap["state"]
        return snap


_SYNC_RUN_REGISTRY = _ManagedSyncRunRegistry()


async def _invoke_research_sync_callable(
    target: Callable[..., Any],
    kwargs: Dict[str, Any],
) -> Any:
    """Execute async targets directly and sync targets via worker thread."""
    if inspect.iscoroutinefunction(target):
        return await _run_data_task_workload(target, **kwargs)
    async with db_workload_context("task"):
        result = await asyncio.to_thread(target, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result


async def _execute_research_sync_target(
    job_name: str,
    target: Callable[..., Any],
    kwargs: Dict[str, Any],
    *,
    async_run: bool = False,
) -> Dict[str, Any]:
    """Run sync route directly (off-loop for sync fns) or via managed async runner."""
    if not async_run:
        return await _invoke_research_sync_callable(target, kwargs)

    scheduler = _get_scheduler_instance()
    submit_hook = getattr(scheduler, "submit_managed_job", None) if scheduler is not None else None
    if callable(submit_hook):
        submitted = submit_hook(job_name=job_name, target=target, parameters=kwargs)
        if inspect.isawaitable(submitted):
            submitted = await submitted
        if isinstance(submitted, dict):
            return submitted

    return await _SYNC_RUN_REGISTRY.submit(job_name, target, kwargs)


@router.get(
    "/research/tasks/runs/{run_id}",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_sync_task_run(run_id: str):
    """Query status of a managed research sync run by ``run_id``."""
    scheduler = _get_scheduler_instance()
    get_hook = getattr(scheduler, "get_managed_run", None) if scheduler is not None else None
    if callable(get_hook):
        external = get_hook(run_id)
        if external is not None:
            return external
    snapshot = _SYNC_RUN_REGISTRY.get_run(run_id)
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"Research sync run not found: {run_id}")
    return snapshot


@router.post(
    "/research/tasks/runs/{run_id}/cancel",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def cancel_research_sync_task_run(run_id: str):
    """Request cancellation of a managed research sync run by ``run_id``."""
    scheduler = _get_scheduler_instance()
    cancel_hook = getattr(scheduler, "cancel_managed_job", None) if scheduler is not None else None
    if callable(cancel_hook):
        external = cancel_hook(run_id)
        if external is not None:
            return external
    snapshot = _SYNC_RUN_REGISTRY.cancel(run_id)
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"Research sync run not found: {run_id}")
    return snapshot

@router.get(
    "/research/commodities/dictionary",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_dictionary():
    """读取特殊商品数据字典和序列元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_dictionary")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity dictionary: {str(e)}",
        )


@router.get(
    "/research/commodities/series",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_series(
    active_only: bool = Query(True, description="是否只返回启用序列"),
):
    """读取特殊商品序列元数据。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_series")(
            active_only=bool(_query_default(active_only, True)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity series: {str(e)}",
        )


@router.get(
    "/research/commodities/observations",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_observations(
    series_id: str = Query(..., description="商品价格 series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
):
    """读取特殊商品本地观测值。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_observations")(
            series_id=str(_query_default(series_id)),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity observations: {str(e)}",
        )


@router.get(
    "/research/commodities/diagnostics",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_diagnostics(
    target_currency: Optional[str] = Query(None, description="目标币种，例如 CNY"),
    max_fx_lag_days: Optional[int] = Query(None, description="最大允许 FX 滞后自然日", ge=0),
):
    """读取特殊商品本地诊断和可选 FX 依赖状态。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_diagnostics")(
            target_currency=_query_default(target_currency),
            max_fx_lag_days=_query_default(max_fx_lag_days),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity diagnostics: {str(e)}",
        )


@router.get(
    "/research/commodities/policy-events",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_policy_events(
    commodity_id: Optional[str] = Query(None, description="commodity_id"),
):
    """读取特殊商品政策/长协事件。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_policy_events")(
            commodity_id=_query_default(commodity_id),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research commodity policy events: {str(e)}",
        )


@router.get(
    "/research/commodities/policy-candidates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_policy_candidates(
    review_status: Optional[str] = Query(None, description="pending_review/ready_for_promotion"),
):
    """读取本地政策解析候选，不触发远程发现。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_policy_candidates")(
            review_status=_query_default(review_status),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get policy candidates: {str(e)}")


@router.post(
    "/research/commodities/policy-candidates/review",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("review"))],
)
async def review_research_special_commodity_policy_candidate_by_ref(
    candidate_ref: str = Query(..., description="报告中的8位 review_code、完整ID或文号"),
    decision: str = Query(..., description="approved/rejected"),
    reviewer: str = Query("api_operator", description="审核人标识"),
    notes: str = Query("", description="审核说明"),
    promote: bool = Query(True, description="批准后立即通过统一 validator 提升"),
):
    """使用短审核码完成候选审核，可一步批准并正式提升。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "review_special_commodity_policy_candidate")(
            candidate_ref=str(_query_default(candidate_ref) or ""),
            decision=str(_query_default(decision) or ""),
            reviewer=str(_query_default(reviewer) or "api_operator"),
            notes=str(_query_default(notes) or ""),
            promote=bool(_query_default(promote)),
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to review policy candidate: {str(e)}")


@router.post(
    "/research/commodities/policy-candidates/{candidate_id}/review",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("review"))],
)
async def review_research_special_commodity_policy_candidate(
    candidate_id: str,
    decision: str = Query(..., description="approved/rejected"),
    reviewer: str = Query("api_operator", description="审核人标识"),
    notes: str = Query("", description="审核说明"),
):
    """审核政策候选；批准不会绕过正式政策事件 validator。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "review_special_commodity_policy_candidate")(
            candidate_ref=candidate_id,
            decision=str(_query_default(decision) or ""),
            reviewer=str(_query_default(reviewer) or "api_operator"),
            notes=str(_query_default(notes) or ""),
            promote=True,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to review policy candidate: {str(e)}")


@router.get(
    "/research/commodities/source-documents",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_source_documents(
    source_profile: Optional[str] = Query(None, description="来源 profile"),
):
    """读取本地官方文档证据，不触发远程发现。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_source_documents")(
            source_profile=_query_default(source_profile),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get source documents: {str(e)}")


@router.get(
    "/research/commodities/indicators",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_indicators(
    category: Optional[str] = Query(None, description="商品分类"),
    series_id: Optional[str] = Query(None, description="产业指标 series_id"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
):
    """读取本地产业指标，当前无已治理序列时返回空集合。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_indicators")(
            category=_query_default(category),
            series_id=_query_default(series_id),
            start_date=_query_default(start_date),
            end_date=_query_default(end_date),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get commodity indicators: {str(e)}")


@router.get(
    "/research/commodities/series-candidates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_special_commodity_series_candidates(
    rollout_state: Optional[str] = Query(None, description="扩品上线状态"),
    category: Optional[str] = Query(None, description="商品分类"),
):
    """读取扩品候选及上线状态，不触发远程探测。"""
    try:
        return await _research_service_target("fx_and_commodity_orchestration_service", "get_special_commodity_series_candidates")(
            rollout_state=_query_default(rollout_state),
            category=_query_default(category),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get commodity series candidates: {str(e)}")


@router.post(
    "/research/commodities/series-catalog-sync",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def run_research_special_commodity_series_catalog_sync(
    dry_run: bool = Query(True, description="默认只演练"),
    async_run: bool = Query(
        False,
        description="Submit to managed scheduler background worker for deduplication and /stop cancellation",
    ),
):
    """同步配置化扩品候选目录，默认 dry-run。"""
    try:
        target = _research_service_target(
            "fx_and_commodity_orchestration_service",
            "run_special_commodity_series_catalog_sync",
        )
        return await _execute_research_sync_target(
            "commodity_series_catalog_sync",
            target,
            {"dry_run": bool(_query_default(dry_run))},
            async_run=bool(_query_default(async_run, False)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to sync commodity series catalog: {str(e)}")


@router.post(
    "/research/commodities/policy-discovery",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def run_research_special_commodity_policy_discovery(
    adapter_id: str = Query("ndrc", description="政策目录 adapter"),
    start_date: Optional[str] = Query(None, description="发布日期开始 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="发布日期结束 YYYY-MM-DD"),
    dry_run: bool = Query(True, description="默认只演练"),
    async_run: bool = Query(
        False,
        description="Submit to managed scheduler background worker for deduplication and /stop cancellation",
    ),
):
    """执行官方政策目录发现，默认 dry-run。"""
    try:
        target = _research_service_target(
            "fx_and_commodity_orchestration_service",
            "run_special_commodity_policy_discovery",
        )
        return await _execute_research_sync_target(
            "commodity_policy_discovery",
            target,
            {
                "adapter_id": str(_query_default(adapter_id) or "ndrc"),
                "start_date": _query_default(start_date),
                "end_date": _query_default(end_date),
                "dry_run": bool(_query_default(dry_run)),
            },
            async_run=bool(_query_default(async_run, False)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to discover commodity policies: {str(e)}")


@router.post(
    "/research/commodities/price-sync",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def run_research_special_commodity_price_sync(
    scope_id: Optional[str] = Query(None, description="特殊商品下载范围 ID"),
    venues: Optional[str] = Query(None, description="逗号分隔 venue"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    commodity_ids: Optional[str] = Query(None, description="逗号分隔 commodity_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    frequencies: Optional[str] = Query(None, description="逗号分隔频率"),
    start_date: Optional[str] = Query(None, description="开始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
    async_run: bool = Query(
        False,
        description="Submit to managed scheduler background worker for deduplication and /stop cancellation",
    ),
):
    """执行特殊商品价格同步。"""
    def _csv(value: Optional[str]) -> Optional[List[str]]:
        if not value:
            return None
        items = [item.strip() for item in str(value).split(",") if item.strip()]
        return items or None

    try:
        target = _research_service_target(
            "fx_and_commodity_orchestration_service",
            "run_special_commodity_price_sync",
        )
        return await _execute_research_sync_target(
            "commodity_price_sync",
            target,
            {
                "scope_id": _query_default(scope_id),
                "venues": _csv(_query_default(venues)),
                "categories": _csv(_query_default(categories)),
                "commodity_ids": _csv(_query_default(commodity_ids)),
                "series_ids": _csv(_query_default(series_ids)),
                "frequencies": _csv(_query_default(frequencies)),
                "start_date": _query_default(start_date),
                "end_date": _query_default(end_date),
                "dry_run": dry_run,
            },
            async_run=bool(_query_default(async_run, False)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research commodity price sync: {str(e)}",
        )


@router.post(
    "/research/commodities/calendar-governance",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def run_research_special_commodity_calendar_governance(
    scope_id: Optional[str] = Query(None, description="特殊商品下载范围 ID"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    start_date: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end_date: str = Query(..., description="结束日期 YYYY-MM-DD"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
    async_run: bool = Query(
        False,
        description="Submit to managed scheduler background worker for deduplication and /stop cancellation",
    ),
):
    """执行特殊商品观测日/发布期治理。"""
    def _csv(value: Optional[str]) -> Optional[List[str]]:
        if not value:
            return None
        items = [item.strip() for item in str(value).split(",") if item.strip()]
        return items or None

    try:
        target = _research_service_target(
            "fx_and_commodity_orchestration_service",
            "run_special_commodity_calendar_governance",
        )
        return await _execute_research_sync_target(
            "commodity_calendar_governance",
            target,
            {
                "scope_id": _query_default(scope_id),
                "series_ids": _csv(_query_default(series_ids)),
                "start_date": _query_default(start_date),
                "end_date": _query_default(end_date),
                "dry_run": dry_run,
            },
            async_run=bool(_query_default(async_run, False)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research commodity calendar governance: {str(e)}",
        )


@router.get(
    "/research/futures/readiness",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_readiness(
    scope_id: Optional[str] = Query(None, description="期货下载范围 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    instrument_ids: Optional[str] = Query(None, description="逗号分隔 instrument_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    series_types: Optional[str] = Query(None, description="逗号分隔序列类型"),
):
    """读取商品期货行情数据域 readiness。"""
    try:
        def _csv(value: Optional[str]) -> Optional[List[str]]:
            if not value:
                return None
            items = [item.strip() for item in str(value).split(",") if item.strip()]
            return items or None

        exchange_value = _query_default(exchange)
        kwargs: Dict[str, Any] = {}
        scope_value = _query_default(scope_id)
        if scope_value:
            kwargs["scope_id"] = scope_value
        if exchange_value:
            kwargs["exchanges"] = [exchange_value]
        categories_value = _csv(_query_default(categories))
        if categories_value:
            kwargs["categories"] = categories_value
        instrument_ids_value = _csv(_query_default(instrument_ids))
        if instrument_ids_value:
            kwargs["instrument_ids"] = instrument_ids_value
        series_ids_value = _csv(_query_default(series_ids))
        if series_ids_value:
            kwargs["series_ids"] = series_ids_value
        series_types_value = _csv(_query_default(series_types))
        if series_types_value:
            kwargs["series_types"] = series_types_value
        return await _research_service_target("futures_orchestration_service", "get_research_futures_readiness")(**kwargs)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures readiness: {str(e)}",
        )


@router.get(
    "/research/futures/instruments",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_instruments(
    active_only: bool = Query(True, description="是否只返回启用标的和序列"),
):
    """查询本地商品期货标的和连续序列注册表。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_instruments")(
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures instruments: {str(e)}",
        )


@router.get(
    "/research/futures/dictionary",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_dictionary():
    """查询商品期货本地数据字典，不触发远程同步。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_dictionary")()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures dictionary: {str(e)}",
        )


@router.get(
    "/research/futures/instruments/{instrument_id}",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_instrument_detail(instrument_id: str):
    """查询单个商品期货根品种的主数据、序列和合约。"""
    try:
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_instrument_detail")(instrument_id)
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures instrument not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures instrument detail: {str(e)}",
        )


@router.get(
    "/research/futures/contracts",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_contracts(
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    contract_month: Optional[str] = Query(None, description="合约月份 YYYY-MM"),
    active_only: bool = Query(True, description="是否只返回活跃合约"),
):
    """查询真实期货合约主数据。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_contracts")(
            instrument_id=_query_default(instrument_id),
            exchange=_query_default(exchange),
            contract_month=_query_default(contract_month),
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures contracts: {str(e)}",
        )


@router.get(
    "/research/futures/contracts/{contract_id}/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_contract_prices(
    contract_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询真实期货合约日 K，不替换为连续序列。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_contract_prices")(
            contract_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures contract not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures contract prices: {str(e)}",
        )


@router.get(
    "/research/futures/series",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_series(
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    series_type: Optional[str] = Query(None, description="序列类型"),
    source_profile: Optional[str] = Query(None, description="来源 profile"),
    active_only: bool = Query(True, description="是否只返回启用序列"),
):
    """查询商品期货研究序列清单。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_series")(
            instrument_id=_query_default(instrument_id),
            series_type=_query_default(series_type),
            source_profile=_query_default(source_profile),
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures series: {str(e)}",
        )


@router.get(
    "/research/futures/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_default_prices(
    instrument_id: str = Query(..., description="商品根品种 ID"),
    series_type: Optional[str] = Query(None, description="默认 main_continuous"),
    source_profile: Optional[str] = Query(None, description="来源 profile"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
    include_lineage: bool = Query(False, description="是否包含连续映射 lineage"),
):
    """按商品根品种查询默认研究日 K，默认主力连续，不触发远程同步。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_default_prices")(
            instrument_id=instrument_id,
            series_type=_query_default(series_type),
            source_profile=_query_default(source_profile),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
            include_lineage=_query_default(include_lineage, False),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures default series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures default prices: {str(e)}",
        )


@router.get(
    "/research/futures/calendar",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_calendar(
    exchange: Optional[str] = Query(None, description="交易所"),
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    trading_only: bool = Query(False, description="是否只返回交易日"),
):
    """查询本地商品期货交易日历。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_calendar")(
            exchange=_query_default(exchange),
            instrument_id=_query_default(instrument_id),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            trading_only=_query_default(trading_only, False),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures instrument not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures calendar: {str(e)}",
        )


@router.get(
    "/research/futures/trading-day-governance",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_trading_day_governance(
    exchange: Optional[str] = Query(None, description="交易所"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
):
    """查询商品期货交易日治理准备度。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_trading_day_governance")(
            exchange=_query_default(exchange),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures trading-day governance: {str(e)}",
        )


@router.post(
    "/research/futures/calendar/official-backfill",
    response_model=Dict[str, Any],
    tags=["Research"],
    dependencies=[Depends(require_scopes("sync"))],
)
async def run_research_futures_official_calendar_backfill(
    scope_id: Optional[str] = Query(None, description="期货下载范围 ID"),
    exchange: Optional[str] = Query(None, description="交易所"),
    categories: Optional[str] = Query(None, description="逗号分隔商品分类，支持 all"),
    instrument_ids: Optional[str] = Query(None, description="逗号分隔 instrument_id"),
    series_ids: Optional[str] = Query(None, description="逗号分隔 series_id"),
    series_types: Optional[str] = Query(None, description="逗号分隔序列类型"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    dry_run: bool = Query(False, description="是否只演练不落库"),
    max_days: Optional[int] = Query(None, ge=1, description="最多探测自然日数量"),
    async_run: bool = Query(
        False,
        description="Submit to managed scheduler background worker for deduplication and /stop cancellation",
    ),
):
    """执行官方商品期货交易日历回填，不下载行情价格。"""
    try:
        exchange_value = _query_default(exchange)
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        max_days_value = _query_default(max_days)
        def _csv(value: Optional[str]) -> Optional[List[str]]:
            if not value:
                return None
            items = [item.strip() for item in str(value).split(",") if item.strip()]
            return items or None

        target = _research_service_target(
            "futures_orchestration_service",
            "run_futures_official_calendar_backfill",
        )
        return await _execute_research_sync_target(
            "futures_official_calendar_backfill",
            target,
            {
                "scope_id": _query_default(scope_id),
                "exchanges": [exchange_value] if exchange_value else None,
                "categories": _csv(_query_default(categories)),
                "instrument_ids": _csv(_query_default(instrument_ids)),
                "series_ids": _csv(_query_default(series_ids)),
                "series_types": _csv(_query_default(series_types)),
                "start_date": start_value.isoformat() if start_value else None,
                "end_date": end_value.isoformat() if end_value else None,
                "dry_run": dry_run,
                "max_days": max_days_value,
            },
            async_run=bool(_query_default(async_run, False)),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to run research futures official calendar backfill: {str(e)}",
        )


@router.get(
    "/research/futures/calendar/evidence",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_calendar_evidence(
    exchange: Optional[str] = Query(None, description="交易所"),
    parse_status: Optional[str] = Query(None, description="公告解析状态"),
    review_status: Optional[str] = Query("review_required", description="人工复核状态"),
    limit: int = Query(100, ge=1, le=1000, description="最大返回数量"),
):
    """查询商品期货交易日历公告证据和人工复核项。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_calendar_evidence")(
            exchange=_query_default(exchange),
            parse_status=_query_default(parse_status),
            review_status=_query_default(review_status),
            limit=_query_default(limit, 100),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures calendar evidence: {str(e)}",
        )


@router.get(
    "/research/futures/target-dates",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_target_dates(
    exchange: Optional[str] = Query(None, description="交易所"),
    instrument_id: Optional[str] = Query(None, description="商品根品种 ID"),
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    purpose: str = Query("api", description="用途"),
    dry_run: bool = Query(True, description="是否按 dry-run 质量门禁解析"),
):
    """解析商品期货 governed target trading dates，不触发 provider 请求。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_target_dates")(
            exchange=_query_default(exchange),
            instrument_id=_query_default(instrument_id),
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            purpose=_query_default(purpose, "api"),
            dry_run=_query_default(dry_run, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures target dates: {str(e)}",
        )


@router.get(
    "/research/futures/source-manifests",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_source_manifests(
    enabled_only: bool = Query(False, description="是否只返回启用来源"),
):
    """查询商品期货来源 manifest。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_source_manifests")(
            enabled_only=_query_default(enabled_only, False),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures source manifests: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/mapping",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_mapping(
    series_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询连续期货序列对应真实合约的映射。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_mapping")(
            series_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures mapping: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/prices",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_prices(
    series_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询本地商品期货价格序列，不触发远程同步。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_prices")(
            series_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures prices: {str(e)}",
        )


@router.get(
    "/research/futures/{series_id}/cycle-diagnostics",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_cycle_diagnostics(
    series_id: str,
    as_of_date: Optional[date] = Query(None, description="诊断日期"),
):
    """查询本地商品期货周期诊断。"""
    try:
        as_of_value = _query_default(as_of_date)
        result = await _research_service_target("futures_orchestration_service", "get_research_futures_cycle_diagnostics")(
            series_id,
            as_of_date=as_of_value.isoformat() if as_of_value else None,
        )
        if result.get("status") == "not_found":
            raise HTTPException(status_code=404, detail="Research futures series not found")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures diagnostics: {str(e)}",
        )


@router.get(
    "/research/futures/spreads",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_spreads(
    active_only: bool = Query(True, description="是否只返回启用价差定义"),
):
    """查询商品期货价差定义。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_futures_spreads")(
            active_only=_query_default(active_only, True),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures spreads: {str(e)}",
        )


@router.get(
    "/research/futures/spreads/{spread_id}/values",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_futures_spread_values(
    spread_id: str,
    start_date: Optional[date] = Query(None, description="开始日期"),
    end_date: Optional[date] = Query(None, description="结束日期"),
    limit: Optional[int] = Query(None, description="最大返回行数", ge=1, le=5000),
):
    """查询商品期货价差时序。"""
    try:
        start_value = _query_default(start_date)
        end_value = _query_default(end_date)
        return await _research_service_target("futures_orchestration_service", "get_research_futures_spread_values")(
            spread_id,
            start_date=start_value.isoformat() if start_value else None,
            end_date=end_value.isoformat() if end_value else None,
            limit=_query_default(limit),
        )
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research futures spread values: {str(e)}",
        )


@router.get(
    "/research/company/{instrument_id}/futures-exposure",
    response_model=Dict[str, Any],
    tags=["Research"],
)
async def get_research_company_futures_exposure(instrument_id: str):
    """查询公司级商品期货暴露映射。"""
    try:
        return await _research_service_target("futures_orchestration_service", "get_research_company_futures_exposure")(instrument_id)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get research company futures exposure: {str(e)}",
        )
