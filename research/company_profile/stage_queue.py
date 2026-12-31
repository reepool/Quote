"""Stage budget, write coordinator, storage readiness, and work-queue runner for company-profile jobs."""

from __future__ import annotations

import logging
import asyncio
import functools
import json
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from utils.date_utils import get_shanghai_time

from .work_repository import BusinessProfileWorkRepository
from .asset_registry import _stable_hash

logger = logging.getLogger("research.company_profile.work_infra")


_WRITE_COORDINATOR_CREATION_LOCK = threading.Lock()

_ASYNC_IO_EXECUTOR_LOCK = threading.Lock()

_ASYNC_IO_EXECUTOR: ThreadPoolExecutor | None = None

def _get_async_io_executor() -> ThreadPoolExecutor:
    """Lazily initialize the shared I/O thread pool without import-time side effects."""
    global _ASYNC_IO_EXECUTOR
    executor = _ASYNC_IO_EXECUTOR
    if executor is not None:
        return executor
    with _ASYNC_IO_EXECUTOR_LOCK:
        executor = _ASYNC_IO_EXECUTOR
        if executor is None:
            executor = ThreadPoolExecutor(
                max_workers=32,
                thread_name_prefix="company-profile-io",
            )
            _ASYNC_IO_EXECUTOR = executor
    return executor

async def _run_thread_call(
    func: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Run blocking work without relying on cross-thread event-loop callbacks."""
    future = _get_async_io_executor().submit(functools.partial(func, *args, **kwargs))
    try:
        while not future.done():
            await asyncio.sleep(0.01)
        return future.result()
    except asyncio.CancelledError:
        future.cancel()
        raise

@dataclass(frozen=True)
class StageBudget:
    max_items: int = 10
    max_concurrency: int = 2
    max_elapsed_seconds: float = 300.0
    high_water_mark: int = 1000

    def __post_init__(self) -> None:
        if (
            min(
                self.max_items,
                self.max_concurrency,
                self.max_elapsed_seconds,
                self.high_water_mark,
            )
            <= 0
        ):
            raise ValueError("business-profile stage budgets must be positive")

@dataclass(frozen=True)
class BusinessProfileStorageReadiness:
    identity: str
    initialized_at: str
    initialization_count: int

def ensure_business_profile_storage_ready(
    storage: Any,
) -> BusinessProfileStorageReadiness:
    """Run full schema/migration initialization once per storage-manager lifetime."""

    token = getattr(storage, "_business_profile_storage_readiness", None)
    if isinstance(token, BusinessProfileStorageReadiness):
        return token
    lock = getattr(storage, "_business_profile_storage_readiness_lock", None)
    if lock is None or not hasattr(lock, "__enter__"):
        lock = threading.Lock()
        setattr(storage, "_business_profile_storage_readiness_lock", lock)
    with lock:
        token = getattr(storage, "_business_profile_storage_readiness", None)
        if isinstance(token, BusinessProfileStorageReadiness):
            return token
        storage.initialize()
        _migrate_unfinished_legacy_publish_items(storage)
        initialized_at = get_shanghai_time().isoformat()
        identity = _stable_hash(
            {
                "db_path": str(getattr(storage, "db_path", "")),
                "initialized_at": initialized_at,
            }
        )
        token = BusinessProfileStorageReadiness(
            identity=identity,
            initialized_at=initialized_at,
            initialization_count=1,
        )
        setattr(storage, "_business_profile_storage_readiness", token)
        return token

def _migrate_unfinished_legacy_publish_items(storage: Any) -> dict[str, int]:
    """Move pre-five-stage unfinished publish work to its checkpoint-safe stage."""

    now = get_shanghai_time().isoformat()
    moved_to_verify = retained_publish = 0
    conn_ctx = storage.get_connection()
    if not hasattr(conn_ctx, "__enter__"):
        return {"moved_to_verify": 0, "retained_publish": 0}
    with conn_ctx as conn:
        storage._apply_pragmas(conn)
        table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'business_profile_work_items'"
        ).fetchone()
        if table is None:
            return {"moved_to_verify": 0, "retained_publish": 0}
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            "SELECT work_id, checkpoint_path FROM business_profile_work_items "
            "WHERE stage = 'publish' "
            "AND status NOT IN ('completed', 'superseded', 'machine_rework', "
            "'terminal_failure') "
            "AND (status != 'running' OR lease_expires_at IS NULL "
            "OR lease_expires_at <= ?)",
            (now,),
        ).fetchall()
        for row in rows:
            completed_stages: set[str] = set()
            try:
                payload = json.loads(
                    Path(str(row["checkpoint_path"])).read_text(encoding="utf-8")
                )
                if isinstance(payload, Mapping):
                    completed_stages = {
                        str(stage) for stage in payload.get("completed_stages") or ()
                    }
            except (OSError, TypeError, ValueError, json.JSONDecodeError):
                pass
            if "verify" in completed_stages:
                retained_publish += 1
                continue
            cursor = conn.execute(
                "UPDATE business_profile_work_items SET stage = 'verify', "
                "updated_at = ? WHERE work_id = ? AND stage = 'publish'",
                (now, row["work_id"]),
            )
            moved_to_verify += int(cursor.rowcount or 0)
        conn.commit()
    if moved_to_verify or retained_publish:
        logger.info(
            "business-profile legacy publish migration moved_to_verify=%s "
            "retained_publish=%s",
            moved_to_verify,
            retained_publish,
        )
    return {
        "moved_to_verify": moved_to_verify,
        "retained_publish": retained_publish,
    }

class BusinessProfileWriteCoordinator:
    """Serialize short SQLite transactions without serializing worker computation."""

    def __init__(self, *, inter_write_seconds: float = 0.01) -> None:
        if inter_write_seconds < 0:
            raise ValueError(
                "business-profile inter_write_seconds must not be negative"
            )
        self.inter_write_seconds = float(inter_write_seconds)
        self._writer_lock = threading.RLock()
        self._metrics_lock = threading.Lock()
        self._local = threading.local()
        self._pending_writers = 0
        self._active_writers = 0
        self._max_pending_writers = 0
        self._max_active_writers = 0
        self._write_transactions = 0
        self._wait_seconds = 0.0
        self._write_seconds = 0.0
        self._observation_started_monotonic = time.monotonic()
        self._last_release_monotonic = 0.0
        self._inter_write_idle_seconds = 0.0
        self._transaction_durations: deque[float] = deque(maxlen=10000)

    @contextmanager
    def write_scope(self):
        """Hold the single-writer gate for one transaction, with reentrant safety."""

        depth = int(getattr(self._local, "depth", 0))
        if depth:
            self._local.depth = depth + 1
            try:
                yield
            finally:
                self._local.depth -= 1
            return

        wait_started = time.monotonic()
        with self._metrics_lock:
            self._pending_writers += 1
            self._max_pending_writers = max(
                self._max_pending_writers,
                self._pending_writers,
            )
        self._writer_lock.acquire()
        acquired_at = time.monotonic()
        with self._metrics_lock:
            self._pending_writers -= 1
            self._active_writers += 1
            self._max_active_writers = max(
                self._max_active_writers,
                self._active_writers,
            )
            last_release = self._last_release_monotonic
            if last_release:
                self._inter_write_idle_seconds += max(0.0, acquired_at - last_release)
        remaining_yield = self.inter_write_seconds - max(
            0.0, acquired_at - last_release
        )
        if last_release and remaining_yield > 0:
            time.sleep(remaining_yield)
        write_started = time.monotonic()
        self._local.depth = 1
        try:
            yield
        finally:
            finished_at = time.monotonic()
            self._local.depth = 0
            with self._metrics_lock:
                self._active_writers -= 1
                self._write_transactions += 1
                self._wait_seconds += max(0.0, acquired_at - wait_started)
                self._write_seconds += max(0.0, finished_at - write_started)
                self._transaction_durations.append(
                    max(0.0, finished_at - write_started)
                )
                self._last_release_monotonic = finished_at
            self._writer_lock.release()

    async def run(self, func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Run one short synchronous write unit outside the event-loop thread."""

        def invoke() -> Any:
            with self.write_scope():
                return func(*args, **kwargs)

        return await _run_thread_call(invoke)

    def snapshot(self) -> dict[str, Any]:
        with self._metrics_lock:
            durations = tuple(self._transaction_durations)
            elapsed = max(0.0, time.monotonic() - self._observation_started_monotonic)
            return {
                "pending_writers": self._pending_writers,
                "active_writers": self._active_writers,
                "max_pending_writers": self._max_pending_writers,
                "max_active_writers": self._max_active_writers,
                "write_transactions": self._write_transactions,
                "wait_seconds": round(self._wait_seconds, 6),
                "write_seconds": round(self._write_seconds, 6),
                "observation_seconds": round(elapsed, 6),
                "transaction_p50_seconds": round(_percentile(durations, 50), 6),
                "transaction_p95_seconds": round(_percentile(durations, 95), 6),
                "transaction_max_seconds": round(max(durations, default=0.0), 6),
                "writer_lock_duty": round(
                    self._write_seconds / elapsed if elapsed else 0.0, 6
                ),
                "inter_write_idle_seconds": round(self._inter_write_idle_seconds, 6),
                "inter_write_seconds": self.inter_write_seconds,
            }

def get_business_profile_write_coordinator(
    storage: Any,
    *,
    inter_write_seconds: float = 0.01,
) -> BusinessProfileWriteCoordinator:
    """Return the process-local single writer shared by one storage manager."""

    coordinator = getattr(storage, "_business_profile_write_coordinator", None)
    if coordinator is not None:
        return coordinator
    with _WRITE_COORDINATOR_CREATION_LOCK:
        coordinator = getattr(storage, "_business_profile_write_coordinator", None)
        if coordinator is None:
            coordinator = BusinessProfileWriteCoordinator(
                inter_write_seconds=inter_write_seconds
            )
            setattr(storage, "_business_profile_write_coordinator", coordinator)
    return coordinator

class CompanyProfileWorkQueueRunner:
    """Minimal async stage-drain runner for company-profile runtime tasks."""

    def __init__(
        self,
        *,
        repository: BusinessProfileWorkRepository,
        stage_runner: Callable[[str, Mapping[str, Any]], Awaitable[Mapping[str, Any]]],
        lease_seconds: int = 900,
        retry_backoff_seconds: int = 300,
        progress_log_interval_seconds: float = 30.0,
        write_coordinator: BusinessProfileWriteCoordinator | None = None,
    ) -> None:
        self.repository = repository
        self.stage_runner = stage_runner
        self.lease_seconds = max(1, int(lease_seconds))
        self.retry_backoff_seconds = max(1, int(retry_backoff_seconds))
        self.progress_log_interval_seconds = max(
            0.1, float(progress_log_interval_seconds)
        )
        self.write_coordinator = (
            write_coordinator
            or get_business_profile_write_coordinator(repository.storage)
        )

    async def _run_storage_operation(
        self,
        func: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Coordinate only mutating SQL inside a repository operation."""

        storage = getattr(self.repository, "storage", None)
        coordinated_writes = getattr(type(storage), "coordinated_writes", None)
        if not callable(coordinated_writes):
            def invoke_coordinated() -> Any:
                with self.write_coordinator.write_scope():
                    return func(*args, **kwargs)

            return await _run_thread_call(invoke_coordinated)

        def invoke() -> Any:
            with storage.coordinated_writes(self.write_coordinator):
                return func(*args, **kwargs)

        return await _run_thread_call(invoke)

    async def _drain_stage(
        self,
        stage: str,
        budget: StageBudget,
        *,
        processing_identity_hash: str | tuple[str, ...] | None = None,
        include_work_ids: Sequence[str] | None = None,
        upstream_done: asyncio.Event | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        started = time.monotonic()
        claimed = completed = finalized = retried = failed = lease_conflicts = 0
        configuration_blocked = 0
        machine_rework_deferred = 0
        artifact_replay_deferred = 0
        context_reselect_deferred = 0
        claimed_work_ids: set[str] = set()
        quality_totals: dict[str, Any] = {}
        execution_modes: set[str] = set()
        errors: list[dict[str, str]] = []
        stopped = False
        effective_concurrency = budget.max_concurrency
        provider_congestion_events = 0
        provider_congestion_failures = 0
        admitted_requests = 0
        empty_polls = 0
        underfilled_claim_slots = 0
        peak_in_flight = 0
        active_work_seconds = 0.0
        active_interval_started: float | None = None
        active_tasks: set[asyncio.Task[bool]] = set()
        last_progress_log = started
        empty_poll_delay_seconds = 0.05
        lease_owner = f"async-{stage}-{get_shanghai_time().strftime('%Y%m%d%H%M%S%f')}"
        logger.info(
            "business-profile stage start stage=%s max_items=%s concurrency=%s "
            "max_elapsed_seconds=%s high_water_mark=%s",
            stage,
            budget.max_items,
            budget.max_concurrency,
            budget.max_elapsed_seconds,
            budget.high_water_mark,
        )

        def active_elapsed(now: float | None = None) -> float:
            current = time.monotonic() if now is None else now
            return active_work_seconds + (
                current - active_interval_started
                if active_interval_started is not None
                else 0.0
            )

        async def run_one(item: Mapping[str, Any]) -> bool:
            nonlocal completed, finalized, retried, failed, lease_conflicts
            nonlocal configuration_blocked, machine_rework_deferred
            nonlocal artifact_replay_deferred, context_reselect_deferred
            nonlocal provider_congestion_failures, active_work_seconds
            nonlocal active_interval_started
            congestion_failure = False
            item_started = time.monotonic()
            if active_interval_started is None:
                active_interval_started = item_started
            lease_stop = asyncio.Event()
            lease_errors: list[Exception] = []

            async def renew_lease() -> None:
                interval = max(0.1, self.lease_seconds / 3)
                while True:
                    try:
                        await asyncio.wait_for(lease_stop.wait(), timeout=interval)
                        return
                    except asyncio.TimeoutError:
                        pass
                    try:
                        renewed = await self._run_storage_operation(
                            self.repository.renew_lease,
                            str(item["work_id"]),
                            lease_owner=lease_owner,
                            lease_seconds=self.lease_seconds,
                        )
                    except Exception as exc:  # storage failure is a typed worker failure
                        lease_errors.append(exc)
                        return
                    if not renewed:
                        lease_errors.append(
                            RuntimeError("business-profile lease renewal lost ownership")
                        )
                        return

            heartbeat = asyncio.create_task(renew_lease())
            try:
                result = dict(await self.stage_runner(stage, item))
                if lease_errors:
                    raise lease_errors[0]
                execution_mode = str(result.get("execution_mode") or "").strip()
                if execution_mode:
                    execution_modes.add(execution_mode)
                quality = dict(result.get("quality") or {})
                for key in (
                    "blocking_machine_rework",
                    "selected_documents",
                    "selected_pages",
                    "outline_pages_scoped",
                    "evidence_records",
                    "record_count",
                    "verified_records",
                    "empty_output_documents",
                    "expected_non_disclosure_documents",
                    "structured_fallback_required",
                    "structured_fallback_calls",
                    "structured_fallback_accepted_records",
                    "structured_fallback_rejected",
                    "page_artifact_cache_hits",
                    "page_artifact_cache_misses",
                    "pdf_parser_warning_count",
                ):
                    quality_totals[key] = quality_totals.get(key, 0) + int(
                        quality.get(key) or 0
                    )
                for key in (
                    "candidate_records",
                    "promoted_records",
                    "value_chain_roles_published",
                    "commodity_exposure_facts_published",
                    "commodity_exposures_published",
                    "publication_gaps",
                ):
                    if key in quality:
                        quality_totals[key] = quality_totals.get(key, 0) + int(
                            quality.get(key) or 0
                        )
                for key in (
                    "pdf_hash_read_seconds",
                    "pdf_cache_read_seconds",
                    "pdf_extract_seconds",
                    "page_artifact_write_seconds",
                    "outline_seconds",
                    "selection_seconds",
                    "selected_artifact_write_seconds",
                    "toc_recovery_seconds",
                    "section_recovery_seconds",
                ):
                    if key in quality:
                        quality_totals[key] = float(
                            quality_totals.get(key) or 0
                        ) + float(quality.get(key) or 0)
                for counter_name in (
                    "outline_sources",
                    "outline_confidences",
                    "recovery_states",
                    "empty_output_reasons",
                    "blocked_configuration_reasons",
                    "machine_rework_reasons",
                    "origin_counts",
                ):
                    if counter_name in {"recovery_states", "origin_counts"} and not quality.get(
                        counter_name
                    ):
                        # Recovery provenance is optional. Do not manufacture an
                        # empty map in reports that never entered recovery; this
                        # keeps the quality payload stable and meaningful.
                        continue
                    target = quality_totals.setdefault(counter_name, {})
                    for label, count in dict(quality.get(counter_name) or {}).items():
                        target[str(label)] = target.get(str(label), 0) + int(count or 0)
                if quality.get("blocked_configuration") is True:
                    reasons = ",".join(
                        sorted(dict(quality.get("blocked_configuration_reasons") or {}))
                    )
                    retry_after = quality.get("retry_after_seconds")
                    deferred_status = await self._run_storage_operation(
                        self.repository.defer_configuration,
                        str(item["work_id"]),
                        lease_owner=lease_owner,
                        reason="blocked_configuration:"
                        + (reasons or "semantic_gateway_unavailable"),
                        retry_after_seconds=(
                            int(retry_after)
                            if retry_after is not None
                            else self.retry_backoff_seconds
                        ),
                    )
                    if deferred_status == "configuration_blocked":
                        configuration_blocked += 1
                    else:
                        lease_conflicts += 1
                    return False
                if quality and not bool(quality.get("stage_ready", True)):
                    machine_rework_reasons = dict(
                        quality.get("machine_rework_reasons") or {}
                    )
                    deterministic_reasons = {
                        reason
                        for reason in machine_rework_reasons
                        if reason != "gateway_failure"
                    }
                    if int(quality.get("blocking_machine_rework") or 0) > 0 and (
                        stage not in {"semantic", "verify"} or deterministic_reasons
                    ):
                        reasons = ",".join(sorted(machine_rework_reasons))
                        deferred_status = await self._run_storage_operation(
                            self.repository.finalize_machine_rework,
                            str(item["work_id"]),
                            lease_owner=lease_owner,
                            reason="machine_rework:"
                            + (reasons or "classified_quality_rejection"),
                            result=result,
                        )
                        if deferred_status == "machine_rework":
                            machine_rework_deferred += 1
                        elif deferred_status == "artifact_replay_deferred":
                            artifact_replay_deferred += 1
                        elif deferred_status == "context_reselect_deferred":
                            context_reselect_deferred += 1
                        else:
                            lease_conflicts += 1
                        return False
                    if (
                        stage in {"semantic", "verify"}
                        and "gateway_failure" in machine_rework_reasons
                        and not deterministic_reasons
                    ):
                        raise RuntimeError(
                            "business-profile semantic provider congestion: gateway_failure"
                        )
                    raise RuntimeError(
                        "business-profile stage quality gate failed: "
                        f"stage={stage} "
                        f"blocking_machine_rework={int(quality.get('blocking_machine_rework') or 0)} "
                        f"selected_documents={int(quality.get('selected_documents') or 0)}"
                    )
                status = str(result.get("status") or "").lower()
                if status not in {"success", "completed", "unchanged"}:
                    raise RuntimeError(
                        str(result.get("reason") or status or "stage_failed")
                    )
                await self._run_storage_operation(
                    self.repository.acknowledge,
                    str(item["work_id"]),
                    lease_owner=lease_owner,
                    result=result,
                )
                completed += 1
                if result.get("finalize_work") is True:
                    finalized += 1
            except Exception as exc:
                congestion_failure = (
                    stage in {"semantic", "verify"}
                    and _is_provider_congestion_error(exc)
                )
                if congestion_failure:
                    provider_congestion_failures += 1
                try:
                    terminal_status = await self._run_storage_operation(
                        self.repository.fail,
                        str(item["work_id"]),
                        lease_owner=lease_owner,
                        error=f"{type(exc).__name__}: {exc}",
                        retryable=_retryable(exc),
                        initial_backoff_seconds=self.retry_backoff_seconds,
                    )
                except Exception as storage_exc:
                    terminal_status = "storage_failure"
                    errors.append(
                        {
                            "work_id": str(item["work_id"]),
                            "reason_code": "failure_recording_storage_error",
                            "error": f"{type(storage_exc).__name__}: {storage_exc}"[:1000],
                        }
                    )
                if terminal_status == "retry_due":
                    retried += 1
                elif terminal_status == "lease_lost":
                    lease_conflicts += 1
                else:
                    failed += 1
                errors.append(
                    {
                        "work_id": str(item["work_id"]),
                        "error": f"{type(exc).__name__}: {exc}"[:1000],
                    }
                )
                logger.warning(
                    "business-profile work failed work_id=%s instrument_id=%s "
                    "stage=%s disposition=%s category=%s error=%s",
                    item.get("work_id"),
                    item.get("instrument_id"),
                    stage,
                    terminal_status,
                    type(exc).__name__,
                    str(exc).replace("\n", " ")[:1000],
                )
                logger.debug(
                    "business-profile work failure traceback work_id=%s "
                    "instrument_id=%s stage=%s",
                    item.get("work_id"),
                    item.get("instrument_id"),
                    stage,
                    exc_info=True,
                )
            finally:
                lease_stop.set()
                await heartbeat
                logger.info(
                    "business-profile stage item stage=%s work_id=%s instrument_id=%s "
                    "duration_seconds=%.3f claimed=%s completed=%s retried=%s "
                    "terminal_failures=%s",
                    stage,
                    item.get("work_id"),
                    item.get("instrument_id"),
                    time.monotonic() - item_started,
                    claimed,
                    completed,
                    retried,
                    failed,
                )
            return congestion_failure

        try:
            while claimed < budget.max_items or active_tasks:
                now = time.monotonic()
                stop_requested = should_stop is not None and should_stop()
                budget_exhausted = active_elapsed(now) >= budget.max_elapsed_seconds
                if stop_requested:
                    stopped = True
                may_claim = (
                    not stopped and not budget_exhausted and claimed < budget.max_items
                )
                available_slots = max(0, effective_concurrency - len(active_tasks))
                items: Sequence[Mapping[str, Any]] = ()
                if may_claim and available_slots:
                    batch_limit = min(available_slots, budget.max_items - claimed)
                    claim_kwargs = {
                        "processing_identity_hash": processing_identity_hash,
                        "exclude_work_ids": tuple(claimed_work_ids),
                    }
                    if include_work_ids is not None:
                        claim_kwargs["include_work_ids"] = include_work_ids
                    try:
                        probe = getattr(self.repository, "has_claimable", None)
                        claimable = True
                        if callable(probe):
                            claimable = await _run_thread_call(
                                probe, stage, **claim_kwargs
                            )
                        if claimable:
                            items = await self._run_storage_operation(
                                self.repository.claim,
                                stage,
                                limit=batch_limit,
                                lease_owner=lease_owner,
                                lease_seconds=self.lease_seconds,
                                **claim_kwargs,
                            )
                    except Exception as exc:
                        stopped = True
                        failed += 1
                        errors.append(
                            {
                                "reason_code": "claim_storage_error",
                                "error": f"{type(exc).__name__}: {exc}"[:1000],
                            }
                        )
                        logger.exception(
                            "business-profile claim failed stage=%s", stage
                        )
                    if items:
                        claimed += len(items)
                        admitted_requests += len(items)
                        underfilled_claim_slots += max(0, batch_limit - len(items))
                        claimed_work_ids.update(str(item["work_id"]) for item in items)
                        for item in items:
                            active_tasks.add(asyncio.create_task(run_one(item)))
                        peak_in_flight = max(peak_in_flight, len(active_tasks))
                        empty_poll_delay_seconds = 0.05
                    else:
                        empty_polls += 1
                        underfilled_claim_slots += batch_limit

                if not active_tasks:
                    active_interval_started = None
                    if stopped or budget_exhausted or claimed >= budget.max_items:
                        break
                    if not items and (upstream_done is None or upstream_done.is_set()):
                        break
                    await asyncio.sleep(empty_poll_delay_seconds)
                    empty_poll_delay_seconds = min(0.5, empty_poll_delay_seconds * 2)
                    continue

                wait_timeout = (
                    min(self.progress_log_interval_seconds, empty_poll_delay_seconds)
                    if may_claim and available_slots and not items
                    else self.progress_log_interval_seconds
                )
                done, pending = await asyncio.wait(
                    active_tasks,
                    timeout=wait_timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                active_tasks = set(pending)
                if done:
                    congestion_failures = sum([bool(await task) for task in done])
                    if not active_tasks and active_interval_started is not None:
                        active_work_seconds += (
                            time.monotonic() - active_interval_started
                        )
                        active_interval_started = None
                    if stage in {"semantic", "verify"}:
                        if congestion_failures:
                            provider_congestion_events += 1
                            effective_concurrency = max(1, effective_concurrency // 2)
                        elif effective_concurrency < budget.max_concurrency:
                            effective_concurrency += 1
                    logger.info(
                        "business-profile stage progress stage=%s finished=%s in_flight=%s "
                        "claimed=%s completed=%s retried=%s terminal_failures=%s "
                        "effective_concurrency=%s elapsed_seconds=%.3f active_seconds=%.3f",
                        stage,
                        len(done),
                        len(active_tasks),
                        claimed,
                        completed,
                        retried,
                        failed,
                        effective_concurrency,
                        time.monotonic() - started,
                        active_elapsed(),
                    )
                if (
                    time.monotonic() - last_progress_log
                    >= self.progress_log_interval_seconds
                ):
                    last_progress_log = time.monotonic()
                    logger.info(
                        "business-profile stage heartbeat stage=%s elapsed_seconds=%.3f "
                        "active_seconds=%.3f in_flight=%s peak_in_flight=%s claimed=%s "
                        "completed=%s retried=%s terminal_failures=%s "
                        "configuration_blocked=%s queue_underfilled_slots=%s "
                        "claim_exclusions=%s writer=%s",
                        stage,
                        time.monotonic() - started,
                        active_elapsed(),
                        len(active_tasks),
                        peak_in_flight,
                        claimed,
                        completed,
                        retried,
                        failed,
                        configuration_blocked,
                        underfilled_claim_slots,
                        len(claimed_work_ids),
                        self.write_coordinator.snapshot(),
                    )
        except asyncio.CancelledError:
            for task in active_tasks:
                task.cancel()
            await asyncio.gather(*active_tasks, return_exceptions=True)
            raise
        result = {
            "status": "stopped" if stopped else "success",
            "stop_requested": stopped,
            "claimed": claimed,
            "completed": completed,
            "finalized": finalized,
            "retried": retried,
            "terminal_failures": failed,
            "lease_conflicts": lease_conflicts,
            "configuration_blocked": configuration_blocked,
            "machine_rework_deferred": machine_rework_deferred,
            "artifact_replay_deferred": artifact_replay_deferred,
            "context_reselect_deferred": context_reselect_deferred,
            "claim_exclusions": len(claimed_work_ids),
            "empty_polls": empty_polls,
            "queue_underfilled_slots": underfilled_claim_slots,
            "peak_in_flight": peak_in_flight,
            "active_work_seconds": round(active_elapsed(), 3),
            "errors": errors[:20],
            "quality": quality_totals,
            "execution_mode": (
                next(iter(execution_modes))
                if len(execution_modes) == 1
                else "mixed"
                if execution_modes
                else None
            ),
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "writer": self.write_coordinator.snapshot(),
            "gateway_admission": {
                "requested_concurrency": budget.max_concurrency,
                "effective_concurrency": effective_concurrency,
                "admitted_requests": admitted_requests,
                "throttled_requests": 0,
                "queue_underfilled_slots": underfilled_claim_slots,
                "provider_congestion_events": provider_congestion_events,
                "provider_congestion_failures": provider_congestion_failures,
                "in_flight": 0,
                "peak_in_flight": peak_in_flight,
            },
        }
        log = (
            logger.warning
            if failed
            or retried
            or configuration_blocked
            or machine_rework_deferred
            or artifact_replay_deferred
            else logger.info
        )
        log(
            "business-profile stage end stage=%s status=%s claimed=%s completed=%s "
            "retried=%s terminal_failures=%s configuration_blocked=%s "
            "machine_rework_deferred=%s "
            "artifact_replay_deferred=%s "
            "context_reselect_deferred=%s lease_conflicts=%s "
            "claim_exclusions=%s elapsed_seconds=%s active_work_seconds=%s "
            "peak_in_flight=%s queue_underfilled_slots=%s writer=%s",
            stage,
            result["status"],
            claimed,
            completed,
            retried,
            failed,
            configuration_blocked,
            machine_rework_deferred,
            artifact_replay_deferred,
            context_reselect_deferred,
            lease_conflicts,
            result["claim_exclusions"],
            result["elapsed_seconds"],
            result["active_work_seconds"],
            result["peak_in_flight"],
            result["queue_underfilled_slots"],
            result["writer"],
        )
        return result

def _retryable(exc: Exception) -> bool:
    return isinstance(exc, (OSError, RuntimeError, TimeoutError, asyncio.TimeoutError))

def _is_provider_congestion_error(exc: Exception) -> bool:
    code = str(getattr(exc, "code", "") or "").strip().lower()
    if code in {
        "rate_limit_error",
        "transient_transport_error",
        "deadline_exceeded",
    }:
        return True
    if code == "provider_error" and bool(getattr(exc, "retryable", False)):
        return True
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return True
    text = str(exc).strip().lower()
    return any(
        marker in text
        for marker in (
            "gateway_failure",
            "provider congestion",
            "rate limit",
            "http 429",
            "timed out",
            "timeout",
        )
    )

def _percentile(values: Sequence[float], percentile: int) -> float:
    if not values:
        return 0.0
    ordered = sorted(float(value) for value in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * max(0, min(int(percentile), 100)) / 100
    lower = int(rank)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = rank - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction
