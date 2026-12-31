"""Fast offline unit tests for utils.native_runtime_supervisor and integrations."""

from __future__ import annotations

import ast
import asyncio
import json
import os
import subprocess
import sys
import threading
import time
import types
from pathlib import Path

import pytest

from utils.native_runtime_supervisor import (
    NativeResourcePool,
    NativeRuntimePolicy,
    NativeRuntimeSupervisor,
    NativeRuntimeTimeoutError,
    reset_native_runtime_supervisor,
)


def _make_supervisor(tmp_path: Path, **policy_kwargs) -> NativeRuntimeSupervisor:
    policy = NativeRuntimePolicy(quote_bak_dir=str(tmp_path), **policy_kwargs)
    return NativeRuntimeSupervisor(policy=policy)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    stat_path = Path(f"/proc/{pid}/stat")
    if stat_path.is_file():
        fields = stat_path.read_text(encoding="utf-8").rsplit(")", 1)[1].split()
        if fields and fields[0] == "Z":
            return False
    return True


def _collect_top_level_imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imports: set[str] = set()

    def _visit(node: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name.split(".")[0])
            return
        if isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module.split(".")[0])
            return
        for child in ast.iter_child_nodes(node):
            _visit(child)

    _visit(tree)
    return imports


def test_cold_import_skips_heavy_dependencies() -> None:
    supervisor_path = (
        Path(__file__).resolve().parents[3] / "utils" / "native_runtime_supervisor.py"
    )
    forbidden_top_level = {
        "nodriver",
        "pyvirtualdisplay",
        "paddleocr",
        "paddlepaddle",
        "psutil",
        "pandas",
        "numpy",
    }
    found_top_level = sorted(_collect_top_level_imports(supervisor_path) & forbidden_top_level)
    assert not found_top_level, (
        f"unexpected top-level imports in native_runtime_supervisor.py: {found_top_level}"
    )

    code = (
        "import sys; import utils.native_runtime_supervisor; "
        "heavy = ('nodriver', 'pyvirtualdisplay', 'paddleocr', 'paddlepaddle', "
        "'pdf_inspector', 'torch', 'playwright'); "
        "loaded = sorted(m for m in sys.modules if m in heavy or any(m.startswith(f'{h}.') for h in heavy)); "
        "assert not loaded, f'unexpected heavy imports: {loaded}'"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=15.0,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


@pytest.mark.parametrize(
    ("pool", "limit_field", "limit_value"),
    [
        (NativeResourcePool.BROWSER, "browser_max_concurrency", 2),
        (NativeResourcePool.PDF_NATIVE, "pdf_native_max_concurrency", 2),
        (NativeResourcePool.GPU_OCR, "gpu_ocr_max_concurrency", 1),
    ],
)
def test_pool_concurrency_cap_and_timeout(tmp_path: Path, pool, limit_field, limit_value) -> None:
    supervisor = _make_supervisor(
        tmp_path,
        acquire_timeout_seconds=0.05,
        **{limit_field: limit_value},
    )
    entered = [threading.Event() for _ in range(limit_value)]
    release = threading.Event()
    threads = []

    def holder(idx: int) -> None:
        with supervisor.acquire_slot(pool):
            entered[idx].set()
            release.wait(timeout=2.0)

    for idx in range(limit_value):
        t = threading.Thread(target=holder, args=(idx,), daemon=True)
        t.start()
        threads.append(t)
    for event in entered:
        assert event.wait(timeout=1.0)

    try:
        with pytest.raises(NativeRuntimeTimeoutError):
            with supervisor.acquire_slot(pool, timeout=0.05):
                pytest.fail("should not acquire slot beyond pool cap")
        stats = supervisor.snapshot_stats()[pool.value]
        assert stats["active"] == limit_value
        assert stats["total_timeouts"] == 1
    finally:
        release.set()
        for t in threads:
            t.join(timeout=1.0)

    after = supervisor.snapshot_stats()[pool.value]
    assert after["active"] == 0
    assert after["total_completed"] == limit_value


def test_async_slot_cap_and_timeout(tmp_path: Path) -> None:
    supervisor = _make_supervisor(tmp_path, gpu_ocr_max_concurrency=1)

    async def scenario() -> None:
        async with supervisor.acquire_slot_async(NativeResourcePool.GPU_OCR, timeout=0.1):
            with pytest.raises(NativeRuntimeTimeoutError):
                async with supervisor.acquire_slot_async(
                    NativeResourcePool.GPU_OCR, timeout=0.05
                ):
                    pytest.fail("async slot should respect limit=1")
        assert supervisor.snapshot_stats()["gpu_ocr"]["active"] == 0

    asyncio.run(scenario())


def test_run_subprocess_supervised_kills_process_group_and_reaps_zombie(tmp_path: Path) -> None:
    supervisor = _make_supervisor(tmp_path, graceful_kill_timeout_seconds=0.2)
    pid_file = tmp_path / "pids.json"
    script = (
        "import json, os, subprocess, sys, time; "
        "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"open({str(pid_file)!r}, 'w').write(json.dumps({{'child': os.getpid(), 'grandchild': gc.pid}})); "
        "time.sleep(30)"
    )
    parent_pgid = os.getpgrp()
    with pytest.raises(subprocess.TimeoutExpired):
        supervisor.run_subprocess_supervised(
            [sys.executable, "-c", script],
            pool=NativeResourcePool.GPU_OCR,
            timeout_seconds=0.25,
        )

    assert os.getpgrp() == parent_pgid
    assert pid_file.is_file()
    pids = json.loads(pid_file.read_text(encoding="utf-8"))
    child_pid = int(pids["child"])
    grandchild_pid = int(pids["grandchild"])

    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        if not _pid_alive(child_pid) and not _pid_alive(grandchild_pid):
            break
        time.sleep(0.03)
    assert not _pid_alive(child_pid), f"child {child_pid} survived timeout"
    assert not _pid_alive(grandchild_pid), f"grandchild {grandchild_pid} survived timeout"
    stats = supervisor.snapshot_stats()["gpu_ocr"]
    assert stats["active"] == 0
    assert stats["total_killed_groups"] >= 1


def test_terminate_process_group_refuses_parent_group(tmp_path: Path) -> None:
    supervisor = _make_supervisor(tmp_path)
    with pytest.raises(ValueError, match="parent process group"):
        supervisor.terminate_process_group(os.getpid())


def test_temp_profile_dir_creates_under_quote_bak_and_cleans_on_exception(
    tmp_path: Path,
) -> None:
    supervisor = _make_supervisor(tmp_path)
    created_path: Path | None = None
    with pytest.raises(RuntimeError, match="boom"):
        with supervisor.temp_profile_dir(prefix="uc_test_") as profile_dir:
            created_path = Path(profile_dir)
            assert created_path.is_dir()
            assert created_path.parent == tmp_path
            assert "uc_test_" in created_path.name
            raise RuntimeError("boom")
    assert created_path is not None
    assert not created_path.exists()


def test_quote_bak_dir_never_defaults_to_tmp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QUOTE_BAK_DIR", raising=False)
    monkeypatch.setenv("TMPDIR", "/tmp")
    supervisor = NativeRuntimeSupervisor(policy=NativeRuntimePolicy())
    resolved = supervisor.quote_bak_dir()
    assert "QuoteBak" in resolved.parts
    assert str(resolved) != "/tmp"


def test_nodriver_session_reclaims_profile_dir_on_start_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from research.providers.nodriver_session import (
        managed_nodriver_session,
        start_nodriver_with_reclaim,
    )

    supervisor = _make_supervisor(tmp_path, browser_max_concurrency=1)
    seen_dirs: list[Path] = []
    stopped = []

    async def fake_start(**kwargs):
        seen_dirs.append(Path(kwargs["user_data_dir"]))
        raise asyncio.TimeoutError("connect timed out")

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(
        "research.providers.nodriver_session.kill_browser_processes_for_user_data_dir",
        lambda _d: 0,
    )

    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(
            start_nodriver_with_reclaim(
                start_timeout_seconds=0.1,
                retry_attempts=1,
                retry_backoff_seconds=0.0,
                supervisor=supervisor,
            )
        )
    assert len(seen_dirs) == 2
    for directory in seen_dirs:
        assert directory.parent == tmp_path
        assert not directory.exists()

    class _FakeBrowser:
        def stop(self):
            stopped.append(True)

    async def fake_start_ok(**kwargs):
        seen_dirs.append(Path(kwargs["user_data_dir"]))
        return _FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start_ok))

    async def run_managed() -> None:
        async with managed_nodriver_session(
            start_timeout_seconds=0.5,
            retry_attempts=0,
            supervisor=supervisor,
        ) as (browser, user_data_dir):
            assert isinstance(browser, _FakeBrowser)
            assert Path(user_data_dir).parent == tmp_path
            assert Path(user_data_dir).exists()
            assert supervisor.snapshot_stats()["browser"]["active"] == 1

    asyncio.run(run_managed())
    assert stopped == [True]
    assert not seen_dirs[-1].exists()
    assert supervisor.snapshot_stats()["browser"]["active"] == 0


def test_managed_virtual_display_restores_env_and_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[tuple[str, object]] = []

    class _FakeDisplay:
        def __init__(self, **kwargs):
            events.append(("init", (kwargs, os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD"))))

        def start(self):
            events.append(("start", os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD")))

        def stop(self):
            events.append(("stop", os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD")))

    monkeypatch.setitem(
        sys.modules, "pyvirtualdisplay", types.SimpleNamespace(Display=_FakeDisplay)
    )
    monkeypatch.delenv("PYVIRTUALDISPLAY_DISPLAYFD", raising=False)
    supervisor = _make_supervisor(tmp_path)

    with pytest.raises(RuntimeError, match="after start"):
        with supervisor.managed_virtual_display(size=(1024, 768), retries=2):
            raise RuntimeError("after start")

    assert events[0][0] == "init"
    assert events[0][1] == ({"visible": False, "size": (1024, 768), "retries": 2}, "0")
    assert events[1] == ("start", "0")
    assert events[2] == ("stop", None)
    assert os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD") is None


def test_reset_native_runtime_supervisor_replaces_singleton(tmp_path: Path) -> None:
    first = reset_native_runtime_supervisor(
        NativeRuntimePolicy(browser_max_concurrency=3, quote_bak_dir=str(tmp_path))
    )
    second = reset_native_runtime_supervisor(
        NativeRuntimePolicy(browser_max_concurrency=1, quote_bak_dir=str(tmp_path))
    )
    assert first is not second
    assert second.policy.browser_max_concurrency == 1


def test_dce_browser_releases_slot_when_virtual_display_start_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from research.providers.official_futures_pkg.common import (
        OfficialFuturesSourceUnavailable,
    )
    from research.providers.official_futures_pkg.dce_browser import (
        DceOfficialBrowserClient,
    )

    supervisor = _make_supervisor(tmp_path, browser_max_concurrency=1)
    client = DceOfficialBrowserClient()
    client._supervisor = supervisor
    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace())

    def fail_display() -> None:
        assert supervisor.snapshot_stats()["browser"]["active"] == 1
        raise OfficialFuturesSourceUnavailable("xvfb failed")

    monkeypatch.setattr(client, "_start_virtual_display_if_needed", fail_display)

    with pytest.raises(OfficialFuturesSourceUnavailable, match="xvfb failed"):
        asyncio.run(client._ensure_started())

    stats = supervisor.snapshot_stats()["browser"]
    assert stats["active"] == 0
    assert stats["total_acquired"] == 1
    assert stats["total_completed"] == 1
    assert client._browser_slot_cm is None
