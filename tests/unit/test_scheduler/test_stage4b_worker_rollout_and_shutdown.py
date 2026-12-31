"""Stage 4B tests: full worker-loop rollout, managed job submission & graceful shutdown."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import pytest

import scheduler.tasks as task_module
from scheduler.scheduler import _MAX_COMPLETED_MANAGED_RUNS, TaskScheduler
from utils import worker_context

_SCHEDULER_CONFIG_PATH = Path(__file__).resolve().parents[3] / "config" / "05_scheduler.json"


@dataclass
class _FakeJobConfig:
    job_id: str
    parameters: dict = field(default_factory=dict)
    enabled: bool = True
    manual_only: bool = False
    max_instances: int = 1
    report: bool = False


class _FakeJobConfigManager:
    def __init__(self, configs: dict):
        self._configs = configs

    def get_job_config(self, job_id: str):
        return self._configs.get(job_id)

    def get_all_job_configs(self):
        return dict(self._configs)


def _install_task(monkeypatch, job_id: str, func) -> None:
    monkeypatch.setattr(task_module.scheduled_tasks, job_id, func, raising=False)


def _cleanup_task(monkeypatch, job_id: str) -> None:
    monkeypatch.delattr(task_module.scheduled_tasks, job_id, raising=False)


@pytest.fixture
def isolated_scheduler(monkeypatch):
    """Return TaskScheduler singleton with clean per-test trackers."""
    instance = TaskScheduler()
    saved_configs = getattr(instance, "job_configs", {})
    saved_jcm = instance.job_config_manager
    saved_dep = getattr(instance, "dependency_executor", None)
    instance.running_tasks.clear()
    instance._worker_runs.clear()
    instance._managed_runs.clear()
    instance._managed_run_tasks.clear()
    instance._background_tasks.clear()
    instance.dependency_executor = None
    try:
        yield instance
    finally:
        instance.job_configs = saved_configs
        instance.job_config_manager = saved_jcm
        instance.dependency_executor = saved_dep
        instance.running_tasks.clear()
        instance._worker_runs.clear()
        instance._managed_runs.clear()
        instance._managed_run_tasks.clear()
        instance._background_tasks.clear()


def test_all_30_automatic_jobs_opted_into_worker_loop_with_safe_global_default():
    """All 30 enabled non-manual automatic jobs must set run_on_main_loop=false."""
    payload = json.loads(_SCHEDULER_CONFIG_PATH.read_text(encoding="utf-8"))
    scheduler_cfg = payload["scheduler_config"]
    assert scheduler_cfg["worker_isolation"]["default_run_on_main_loop"] is True

    auto_jobs = {
        job_id: cfg
        for job_id, cfg in scheduler_cfg["jobs"].items()
        if cfg.get("enabled") is True and cfg.get("manual_only", False) is False
    }
    assert len(auto_jobs) == 30, f"expected 30 enabled automatic jobs, got {len(auto_jobs)}"

    not_migrated = [
        job_id
        for job_id, cfg in auto_jobs.items()
        if cfg.get("parameters", {}).get("run_on_main_loop") is not False
    ]
    assert not not_migrated, f"automatic jobs missing run_on_main_loop=false: {not_migrated}"


@pytest.mark.asyncio
async def test_per_job_escape_hatch_overrides_false_default(isolated_scheduler, monkeypatch):
    """Explicit run_on_main_loop=True overrides job-level run_on_main_loop=False."""
    job_id = "stage4b_override_probe"
    observed = {}

    async def fake_task(job_config=None):
        observed["is_worker"] = worker_context.is_worker_loop()
        observed["thread"] = threading.get_ident()
        return True

    _install_task(monkeypatch, job_id, fake_task)
    try:
        isolated_scheduler.job_configs = {
            job_id: _FakeJobConfig(job_id=job_id, parameters={"run_on_main_loop": False})
        }
        result = await isolated_scheduler._run_configured_task_raw(
            job_id,
            {"run_on_main_loop": True},
            include_dependencies=False,
        )
        assert result is True
        assert observed["is_worker"] is False
        assert observed["thread"] == threading.get_ident()
    finally:
        _cleanup_task(monkeypatch, job_id)


@pytest.mark.asyncio
async def test_worker_job_with_yield_checkpoint_keeps_main_loop_latency_under_100ms(
    isolated_scheduler, monkeypatch
):
    """A heavy worker-isolated job must keep main-loop API read coroutine latency < 100ms."""
    job_id = "stage4b_latency_probe"

    async def heavy_worker_job(job_config=None):
        for step in range(8):
            # Simulate CPU/sync work inside the worker thread without yielding main loop.
            total = sum(i * i for i in range(2000))
            assert total > 0
            time.sleep(0.05)  # noqa: ASYNC251 - intentionally blocks worker thread
            await worker_context.yield_checkpoint(phase="heavy_step", completed=step + 1, total=8)
        return True

    _install_task(monkeypatch, job_id, heavy_worker_job)
    try:
        isolated_scheduler.job_configs = {
            job_id: _FakeJobConfig(job_id=job_id, parameters={"run_on_main_loop": False})
        }
        latencies_ms = []
        stop = asyncio.Event()

        async def simulated_api_read_loop():
            while not stop.is_set():
                t0 = time.monotonic()
                await asyncio.sleep(0.01)
                latencies_ms.append((time.monotonic() - t0 - 0.01) * 1000.0)

        job_task = asyncio.create_task(
            isolated_scheduler._run_configured_task_raw(
                job_id, {"run_on_main_loop": False}, include_dependencies=False
            )
        )
        reader_task = asyncio.create_task(simulated_api_read_loop())
        result = await asyncio.wait_for(job_task, timeout=3.0)
        stop.set()
        await reader_task

        assert result is True
        assert latencies_ms
        max_overhead_ms = max(latencies_ms)
        assert max_overhead_ms < 100.0, f"main-loop read latency spike: {max_overhead_ms:.1f}ms"
    finally:
        _cleanup_task(monkeypatch, job_id)


@pytest.mark.asyncio
async def test_submit_managed_job_deduplicates_tracks_and_cancels_at_checkpoint(
    isolated_scheduler, monkeypatch
):
    """submit_managed_job deduplicates concurrent calls, exposes status, and cancels cleanly."""
    job_id = "stage4b_managed_probe"
    started = threading.Event()
    cancelled = threading.Event()

    async def cancellable_worker(job_config=None):
        started.set()
        try:
            for step in range(200):
                await worker_context.yield_checkpoint(phase="scanning", completed=step, total=200)
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return True

    _install_task(monkeypatch, job_id, cancellable_worker)
    try:
        cfg = _FakeJobConfig(job_id=job_id, parameters={"run_on_main_loop": False})
        isolated_scheduler.job_configs = {job_id: cfg}
        isolated_scheduler.job_config_manager = _FakeJobConfigManager({job_id: cfg})

        first = await isolated_scheduler.submit_managed_job(
            job_id, include_dependencies=False, source="api"
        )
        assert first["accepted"] is True
        assert first["status"] == "queued"
        assert first["source"] == "api"

        second = await isolated_scheduler.submit_managed_job(
            job_id, include_dependencies=False, source="telegram"
        )
        assert second["accepted"] is False
        assert second["status"] == "already_running"
        assert second["run_id"] == first["run_id"]

        for _ in range(50):
            if started.is_set():
                break
            await asyncio.sleep(0.02)
        assert started.is_set()

        info = isolated_scheduler.get_managed_run(first["run_id"])
        assert info is not None
        assert info["job_id"] == job_id
        assert info["status"] == "running"

        cancel_resp = isolated_scheduler.cancel_managed_run(first["run_id"])
        assert cancel_resp["found"] is True
        assert cancel_resp["cancelled"] is True

        for _ in range(60):
            final = isolated_scheduler.get_managed_run(first["run_id"])
            if final and final["status"] == "cancelled":
                break
            await asyncio.sleep(0.02)

        assert cancelled.is_set()
        final = isolated_scheduler.get_managed_run(first["run_id"])
        assert final is not None
        assert final["status"] == "cancelled"
        assert final["success"] is False
        assert not isolated_scheduler.get_worker_run_snapshots()
        assert isolated_scheduler.get_managed_run("missing_run_id") is None
    finally:
        _cleanup_task(monkeypatch, job_id)


@pytest.mark.asyncio
async def test_graceful_shutdown_cancels_active_run_without_half_writes_and_reruns_idempotently(
    isolated_scheduler, monkeypatch, tmp_path: Path
):
    """Graceful shutdown cancels mid-batch cleanly, leaves no partial SQLite writes, and reruns."""
    job_id = "stage4b_shutdown_tx_probe"
    db_path = tmp_path / "stage4b_tx.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE items (item_id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
    conn.commit()
    conn.close()

    in_tx = threading.Event()
    should_interrupt = True

    async def transactional_job(job_config=None):
        local_conn = sqlite3.connect(db_path)
        try:
            # Batch 1 commits atomically.
            with local_conn:
                local_conn.execute(
                    "INSERT OR REPLACE INTO items (item_id, val) VALUES (1, 'committed')"
                )
            await worker_context.yield_checkpoint(phase="batch_1_done", completed=1, total=2)

            # Batch 2 starts uncommitted; cancellation here must roll back cleanly.
            local_conn.execute("BEGIN")
            local_conn.execute(
                "INSERT OR REPLACE INTO items (item_id, val) VALUES (2, 'uncommitted')"
            )
            if should_interrupt:
                in_tx.set()
                for _ in range(100):
                    await worker_context.yield_checkpoint(phase="batch_2_inflight", completed=1, total=2)
                    await asyncio.sleep(0.02)
            local_conn.commit()
            return True
        except asyncio.CancelledError:
            local_conn.rollback()
            raise
        finally:
            local_conn.close()

    _install_task(monkeypatch, job_id, transactional_job)
    try:
        cfg = _FakeJobConfig(job_id=job_id, parameters={"run_on_main_loop": False})
        isolated_scheduler.job_configs = {job_id: cfg}
        isolated_scheduler.job_config_manager = _FakeJobConfigManager({job_id: cfg})

        sub = await isolated_scheduler.submit_managed_job(job_id, include_dependencies=False)
        for _ in range(60):
            if in_tx.is_set():
                break
            await asyncio.sleep(0.02)
        assert in_tx.is_set()

        t0 = time.monotonic()
        summary = await isolated_scheduler.stop(grace_seconds=3.0)
        elapsed = time.monotonic() - t0
        assert elapsed < 3.0
        assert summary["timed_out"] is False
        assert summary["surviving"] == []
        assert not isolated_scheduler.get_worker_run_snapshots()

        # Verify zero half-write: row 1 exists, uncommitted row 2 does not.
        verify_conn = sqlite3.connect(db_path)
        rows = verify_conn.execute("SELECT item_id, val FROM items ORDER BY item_id").fetchall()
        verify_conn.close()
        assert rows == [(1, "committed")]

        # Idempotent rerun completes cleanly and commits both rows.
        should_interrupt = False
        rerun = await isolated_scheduler.submit_managed_job(job_id, include_dependencies=False)
        assert rerun["accepted"] is True
        for _ in range(60):
            rec = isolated_scheduler.get_managed_run(rerun["run_id"])
            if rec and rec["status"] in {"succeeded", "failed", "cancelled"}:
                break
            await asyncio.sleep(0.02)
        rec = isolated_scheduler.get_managed_run(rerun["run_id"])
        assert rec is not None and rec["status"] == "succeeded"

        verify_conn = sqlite3.connect(db_path)
        rows_after = verify_conn.execute("SELECT item_id, val FROM items ORDER BY item_id").fetchall()
        verify_conn.close()
        assert rows_after == [(1, "committed"), (2, "uncommitted")]
    finally:
        _cleanup_task(monkeypatch, job_id)


def test_managed_runs_completed_history_is_bounded(isolated_scheduler):
    """Completed entries in _managed_runs are capped at _MAX_COMPLETED_MANAGED_RUNS."""
    for idx in range(_MAX_COMPLETED_MANAGED_RUNS + 25):
        isolated_scheduler._managed_runs[f"run_{idx}"] = {
            "run_id": f"run_{idx}",
            "job_id": "probe",
            "status": "succeeded",
        }
    isolated_scheduler._prune_managed_runs()
    assert len(isolated_scheduler._managed_runs) == _MAX_COMPLETED_MANAGED_RUNS
    assert "run_0" not in isolated_scheduler._managed_runs
    assert f"run_{_MAX_COMPLETED_MANAGED_RUNS + 24}" in isolated_scheduler._managed_runs
