"""Unit tests for deployment topology validation, multi-worker fail-fast guards, and PID/lock isolation."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from runtime.bootstrap import (
    DEPLOYMENT_TOPOLOGY_RUNBOOK,
    RuntimeMode,
    validate_deployment_topology,
)
from utils.exceptions import ConfigurationError
from utils.process_manager import ProcessManager


def _make_pm_config(tmp_path: Path) -> dict:
    log_dir = tmp_path / "log"
    return {
        "pid_file": str(log_dir / "process.pid"),
        "lock_file": str(log_dir / "process.lock"),
        "single_instance": True,
        "cleanup_on_startup": True,
        "persistent_pids": {
            "scheduler": str(log_dir / "scheduler.pid"),
            "api_server": str(log_dir / "api_server.pid"),
        },
    }


@pytest.mark.parametrize("mode", ["full", "scheduler", RuntimeMode.FULL, RuntimeMode.SCHEDULER])
def test_validate_deployment_topology_rejects_multi_worker_explicit(mode):
    with pytest.raises(ConfigurationError) as exc_info:
        validate_deployment_topology(mode, workers=2)

    msg = str(exc_info.value)
    assert "duplicate scheduler" in msg.lower()
    assert DEPLOYMENT_TOPOLOGY_RUNBOOK in msg
    assert "deployment_topology_runbook.md" in msg


@pytest.mark.parametrize("mode", ["full", "scheduler"])
def test_validate_deployment_topology_rejects_multi_worker_via_env(mode, monkeypatch):
    monkeypatch.setenv("QUOTE_API_WORKERS", "2")
    monkeypatch.delenv("API_WORKERS", raising=False)

    with pytest.raises(ConfigurationError) as exc_info:
        validate_deployment_topology(mode)

    msg = str(exc_info.value)
    assert "duplicate scheduler" in msg.lower()
    assert "deployment_topology_runbook.md" in msg


def test_validate_deployment_topology_respects_legacy_api_workers_env(monkeypatch):
    monkeypatch.delenv("QUOTE_API_WORKERS", raising=False)
    monkeypatch.setenv("API_WORKERS", "3")

    with pytest.raises(ConfigurationError) as exc_info:
        validate_deployment_topology("scheduler")

    assert "workers=3" in str(exc_info.value)


def test_validate_deployment_topology_allows_settings_override(monkeypatch):
    monkeypatch.delenv("QUOTE_API_WORKERS", raising=False)
    monkeypatch.delenv("API_WORKERS", raising=False)
    fake_settings = SimpleNamespace(api=SimpleNamespace(workers=2))

    with pytest.raises(ConfigurationError):
        validate_deployment_topology("full", settings=fake_settings)

    summary = validate_deployment_topology("api", settings=fake_settings)
    assert summary["mode"] == "api_readonly"
    assert summary["topology"] == "dual_process_api"
    assert summary["workers"] == 2
    assert summary["multi_worker_allowed"] is True


@pytest.mark.parametrize(
    "mode,workers,expected_topology",
    [
        ("api", 4, "dual_process_api"),
        ("api_readonly", 4, "dual_process_api"),
        (RuntimeMode.API_READONLY, 4, "dual_process_api"),
        ("full", 1, "single_process_full"),
        ("scheduler", 1, "dual_process_scheduler"),
        ("cli", 1, "cli"),
    ],
)
def test_validate_deployment_topology_allows_valid_combinations(mode, workers, expected_topology):
    summary = validate_deployment_topology(mode, workers=workers)
    assert summary["workers"] == workers
    assert summary["topology"] == expected_topology
    assert summary["runbook"] == DEPLOYMENT_TOPOLOGY_RUNBOOK


def test_process_manager_allows_dual_process_api_and_scheduler_concurrently(tmp_path):
    cfg = _make_pm_config(tmp_path)
    api_pm = ProcessManager(cfg)
    sched_pm = ProcessManager(cfg)

    try:
        assert api_pm.check_single_instance("api_server") is True
        assert sched_pm.check_single_instance("scheduler") is True

        assert (tmp_path / "log" / "api_server.pid").exists()
        assert (tmp_path / "log" / "api_server.lock").exists()
        assert (tmp_path / "log" / "scheduler.pid").exists()
        assert (tmp_path / "log" / "scheduler.lock").exists()
        # Dual-process roles must not collide on shared single-process files
        assert not (tmp_path / "log" / "process.pid").exists()
        assert not (tmp_path / "log" / "process.lock").exists()

        # Cleaning up one dual-process role leaves the other untouched
        api_pm.cleanup("api_server")
        assert not (tmp_path / "log" / "api_server.pid").exists()
        assert not (tmp_path / "log" / "api_server.lock").exists()
        assert (tmp_path / "log" / "scheduler.pid").exists()
        assert (tmp_path / "log" / "scheduler.lock").exists()
    finally:
        api_pm.cleanup("api_server")
        sched_pm.cleanup("scheduler")


def test_process_manager_blocks_duplicate_same_role(tmp_path):
    cfg = _make_pm_config(tmp_path)

    for role in ("scheduler", "api_server", "QuoteSystem"):
        pm1 = ProcessManager(cfg)
        pm2 = ProcessManager(cfg)
        try:
            assert pm1.check_single_instance(role) is True
            assert pm2.check_single_instance(role) is False
        finally:
            pm1.cleanup(role)
            pm2.cleanup(role)


def test_process_manager_blocks_full_vs_dual_process_conflicts(tmp_path):
    cfg = _make_pm_config(tmp_path)

    # Active scheduler blocks QuoteSystem (full)
    sched_pm = ProcessManager(cfg)
    full_pm = ProcessManager(cfg)
    try:
        assert sched_pm.check_single_instance("scheduler") is True
        assert full_pm.check_single_instance("QuoteSystem") is False
    finally:
        sched_pm.cleanup("scheduler")
        full_pm.cleanup("QuoteSystem")

    # Active api_server blocks QuoteSystem (full)
    api_pm = ProcessManager(cfg)
    full_pm = ProcessManager(cfg)
    try:
        assert api_pm.check_single_instance("api_server") is True
        assert full_pm.check_single_instance("QuoteSystem") is False
    finally:
        api_pm.cleanup("api_server")
        full_pm.cleanup("QuoteSystem")

    # Active QuoteSystem (full) blocks both scheduler and api_server
    full_pm = ProcessManager(cfg)
    sched_pm = ProcessManager(cfg)
    api_pm = ProcessManager(cfg)
    try:
        assert full_pm.check_single_instance("QuoteSystem") is True
        assert sched_pm.check_single_instance("scheduler") is False
        assert api_pm.check_single_instance("api_server") is False
    finally:
        full_pm.cleanup("QuoteSystem")
        sched_pm.cleanup("scheduler")
        api_pm.cleanup("api_server")


def test_process_manager_recovers_stale_pid_and_lock_files(tmp_path):
    cfg = _make_pm_config(tmp_path)
    log_dir = tmp_path / "log"
    log_dir.mkdir(parents=True, exist_ok=True)
    dead_pid = 99999999

    (log_dir / "scheduler.pid").write_text(f"{dead_pid}\nscheduler\n1.0\n", encoding="utf-8")
    (log_dir / "scheduler.lock").write_text(f"{dead_pid}\n", encoding="utf-8")
    (log_dir / "process.pid").write_text(f"{dead_pid}\nQuoteSystem\n1.0\n", encoding="utf-8")
    (log_dir / "process.lock").write_text(f"{dead_pid}\n", encoding="utf-8")

    pm = ProcessManager(cfg)
    try:
        assert pm.check_single_instance("scheduler") is True
        status = pm.get_service_status("scheduler")
        assert status["pid_files"]["scheduler"]["pid"] == os.getpid()
        assert status["pid_files"]["scheduler"]["running"] is True
        assert status["lock_files"]["scheduler"]["locked"] is True
        assert not (log_dir / "process.pid").exists()
        assert not (log_dir / "process.lock").exists()
    finally:
        pm.cleanup("scheduler")

    assert not (log_dir / "scheduler.pid").exists()
    assert not (log_dir / "scheduler.lock").exists()
