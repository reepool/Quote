"""Unit tests for Quote System service lifecycle scripts."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import time

REPO_ROOT = Path(__file__).resolve().parents[3]
GRACEFUL_SHUTDOWN_SCRIPT = REPO_ROOT / "scripts" / "graceful_shutdown.py"
START_SCRIPT = REPO_ROOT / "scripts" / "start_simple_final.sh"


def _setup_project_config(
    project_root: Path,
    *,
    pid_file: str = "log/process.pid",
    lock_file: str = "log/process.lock",
    persistent_pids: dict[str, str] | None = None,
) -> None:
    config_dir = project_root / "config"
    config_dir.mkdir(parents=True, exist_ok=True)
    (project_root / "log").mkdir(parents=True, exist_ok=True)
    payload = {
        "sys_config": {
            "pid_file": pid_file,
            "lock_file": lock_file,
            "single_instance": True,
            "cleanup_on_startup": True,
            "persistent_pids": persistent_pids if persistent_pids is not None else {},
        }
    }
    (config_dir / "00_sys.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_pid_file(path: Path, pid: int, service: str = "QuoteSystem") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{pid}\n{service}\n{time.time()}\n", encoding="utf-8")


def _write_lock_file(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _wait_for_file(path: Path, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for marker file: {path}")


def _load_graceful_shutdown_module():
    import importlib.util

    spec = importlib.util.spec_from_file_location("quote_graceful_shutdown_test", GRACEFUL_SHUTDOWN_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_graceful_shutdown_has_no_heavy_project_imports() -> None:
    """Importing graceful_shutdown.py must not load utils/config/data_manager/scheduler."""
    probe = textwrap.dedent(
        f"""
        import importlib.util
        import json
        import sys

        spec = importlib.util.spec_from_file_location("gs", {str(GRACEFUL_SHUTDOWN_SCRIPT)!r})
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        forbidden = ("utils", "config", "data_manager", "scheduler")
        loaded = sorted(
            name for name in sys.modules
            if name in forbidden or any(name.startswith(prefix + ".") for prefix in forbidden)
        )
        print(json.dumps(loaded))
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", probe],
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(result.stdout) == []


def test_graceful_shutdown_waits_for_sigterm_without_sigkill(tmp_path: Path) -> None:
    """A Quote process that handles SIGTERM and exits in ~0.3s exits cleanly without SIGKILL."""
    _setup_project_config(tmp_path)
    marker = tmp_path / "sigterm_received.txt"
    ready = tmp_path / "ready.txt"
    pid_file = tmp_path / "log" / "process.pid"
    lock_file = tmp_path / "log" / "process.lock"

    # Name stub script main.py so real /proc/<pid>/cmdline verification accepts it.
    stub = tmp_path / "main.py"
    stub.write_text(
        textwrap.dedent(
            f"""
            import signal
            import sys
            import time
            from pathlib import Path

            def handle_term(_signum, _frame):
                Path({str(marker)!r}).write_text("sigterm", encoding="utf-8")
                time.sleep(0.3)
                sys.exit(0)

            signal.signal(signal.SIGTERM, handle_term)
            Path({str(ready)!r}).write_text("ready", encoding="utf-8")
            while True:
                time.sleep(0.05)
            """
        ),
        encoding="utf-8",
    )

    proc = subprocess.Popen([sys.executable, str(stub), "full"])
    try:
        _wait_for_file(ready)
        _write_pid_file(pid_file, proc.pid, "QuoteSystem")
        _write_lock_file(lock_file, f"{proc.pid}\n")

        start = time.monotonic()
        result = subprocess.run(
            [
                sys.executable,
                str(GRACEFUL_SHUTDOWN_SCRIPT),
                "--project-root",
                str(tmp_path),
                "--timeout",
                "5.0",
                "--poll-interval",
                "0.05",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        elapsed = time.monotonic() - start
        exit_code = proc.wait(timeout=2.0)

        assert result.returncode == 0, result.stdout + result.stderr
        assert marker.read_text(encoding="utf-8") == "sigterm"
        assert exit_code == 0  # exited cleanly on SIGTERM, not killed by SIGKILL (-9)
        assert elapsed < 1.5
        assert not pid_file.exists()
        assert not lock_file.exists()

        # Idempotent re-run after process already removed pid/lock files
        rerun = subprocess.run(
            [sys.executable, str(GRACEFUL_SHUTDOWN_SCRIPT), "--project-root", str(tmp_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert rerun.returncode == 0, rerun.stdout + rerun.stderr
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)


def test_graceful_shutdown_escalates_to_sigkill_after_timeout(tmp_path: Path) -> None:
    """If a process ignores SIGTERM past grace_timeout, graceful_shutdown escalates to SIGKILL."""
    _setup_project_config(tmp_path)
    ready = tmp_path / "ready.txt"
    pid_file = tmp_path / "log" / "process.pid"
    lock_file = tmp_path / "log" / "process.lock"

    stub = tmp_path / "main.py"
    stub.write_text(
        textwrap.dedent(
            f"""
            import signal
            import time
            from pathlib import Path

            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            Path({str(ready)!r}).write_text("ready", encoding="utf-8")
            while True:
                time.sleep(0.05)
            """
        ),
        encoding="utf-8",
    )

    proc = subprocess.Popen([sys.executable, str(stub), "full"])
    try:
        _wait_for_file(ready)
        _write_pid_file(pid_file, proc.pid, "QuoteSystem")
        _write_lock_file(lock_file, f"{proc.pid}\n")

        start = time.monotonic()
        result = subprocess.run(
            [
                sys.executable,
                str(GRACEFUL_SHUTDOWN_SCRIPT),
                "--project-root",
                str(tmp_path),
                "--timeout",
                "0.4",
                "--kill-timeout",
                "2.0",
                "--poll-interval",
                "0.05",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        elapsed = time.monotonic() - start
        exit_code = proc.wait(timeout=2.0)

        assert result.returncode == 0, result.stdout + result.stderr
        assert exit_code == -9  # terminated by SIGKILL
        assert elapsed >= 0.35
        assert "SIGKILL" in result.stdout
        assert not pid_file.exists()
        assert not lock_file.exists()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)


def test_graceful_shutdown_protects_unrelated_process_and_active_lock(tmp_path: Path) -> None:
    """When pid_file points to an unrelated process, do not signal it or remove its lock."""
    _setup_project_config(
        tmp_path,
        persistent_pids={"scheduler": "log/scheduler.pid"},
    )
    ready = tmp_path / "ready.txt"
    pid_file = tmp_path / "log" / "process.pid"
    lock_file = tmp_path / "log" / "process.lock"
    sched_pid_file = tmp_path / "log" / "scheduler.pid"
    sched_lock_file = tmp_path / "log" / "scheduler.lock"

    # Unrelated script (cmdline does not contain main.py or uvicorn)
    unrelated_script = tmp_path / "unrelated_backfill.py"
    unrelated_script.write_text(
        textwrap.dedent(
            f"""
            import fcntl
            import time
            from pathlib import Path

            lock_fh = open({str(lock_file)!r}, "a+", encoding="utf-8")
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock_fh.seek(0)
            lock_fh.truncate()
            lock_fh.write(f"{{__import__('os').getpid()}}\\n")
            lock_fh.flush()
            Path({str(ready)!r}).write_text("ready", encoding="utf-8")
            try:
                while True:
                    time.sleep(0.05)
            finally:
                lock_fh.close()
            """
        ),
        encoding="utf-8",
    )

    proc = subprocess.Popen([sys.executable, str(unrelated_script)])
    try:
        _wait_for_file(ready)
        _write_pid_file(pid_file, proc.pid, "QuoteSystem")
        # Also test injected process_verifier returning False on a second role
        _write_pid_file(sched_pid_file, proc.pid, "scheduler")
        _write_lock_file(sched_lock_file, f"{proc.pid}\n")

        # 1) Real /proc verification via CLI
        result = subprocess.run(
            [
                sys.executable,
                str(GRACEFUL_SHUTDOWN_SCRIPT),
                "--project-root",
                str(tmp_path),
                "--timeout",
                "0.5",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert proc.poll() is None, "Unrelated process must not be killed"
        assert pid_file.exists()
        assert lock_file.exists()
        assert sched_pid_file.exists()
        assert sched_lock_file.exists()

        # 2) Explicit injected process_verifier=False
        gs_mod = _load_graceful_shutdown_module()
        rc = gs_mod.graceful_shutdown(
            project_root=tmp_path,
            grace_timeout=0.5,
            process_verifier=lambda _pid: False,
        )
        assert rc == 0
        assert proc.poll() is None
        assert lock_file.exists()
        assert sched_lock_file.exists()
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=2.0)


def test_graceful_shutdown_idempotent_on_missing_or_stale_files(tmp_path: Path) -> None:
    """Missing PID files or stale PIDs/locks are cleaned up safely and return 0."""
    _setup_project_config(
        tmp_path,
        persistent_pids={"api_server": "log/api_server.pid"},
    )
    # 1) Empty directory (no pid/lock files at all)
    result_empty = subprocess.run(
        [sys.executable, str(GRACEFUL_SHUTDOWN_SCRIPT), "--project-root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result_empty.returncode == 0, result_empty.stdout + result_empty.stderr

    # 2) Create a definitely-dead PID by spawning and reaping a short-lived process
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_proc.wait(timeout=2.0)
    dead_pid = dead_proc.pid

    main_pid = tmp_path / "log" / "process.pid"
    main_lock = tmp_path / "log" / "process.lock"
    api_pid = tmp_path / "log" / "api_server.pid"
    api_lock = tmp_path / "log" / "api_server.lock"
    _write_pid_file(main_pid, dead_pid, "QuoteSystem")
    _write_lock_file(main_lock, f"{dead_pid}\n")
    _write_pid_file(api_pid, dead_pid, "api_server")
    _write_lock_file(api_lock, "")  # empty/corrupted unlocked lock file

    # Protected empty lock file held via flock must NOT be deleted
    held_lock = tmp_path / "log" / "held.lock"
    held_lock.write_text("", encoding="utf-8")
    gs_mod = _load_graceful_shutdown_module()
    with held_lock.open("r+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert gs_mod._remove_stale_lock_file(held_lock, set(), paired_pid_skipped=False) is False
        assert held_lock.exists()

    result_stale = subprocess.run(
        [sys.executable, str(GRACEFUL_SHUTDOWN_SCRIPT), "--project-root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result_stale.returncode == 0, result_stale.stdout + result_stale.stderr
    assert not main_pid.exists()
    assert not main_lock.exists()
    assert not api_pid.exists()
    assert not api_lock.exists()


def test_start_script_syntax_valid() -> None:
    """start_simple_final.sh must pass bash -n syntax validation."""
    result = subprocess.run(["bash", "-n", str(START_SCRIPT)], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_start_script_fast_path_preserves_env_and_hooks(tmp_path: Path) -> None:
    """Fast path avoids conda.sh and passes CONDA_*, PATH, activate.d hooks, and args to main.py."""
    project_root = tmp_path / "project"
    project_root.mkdir()
    conda_base = tmp_path / "miniconda3"
    env_prefix = conda_base / "envs" / "Quote"
    env_bin = env_prefix / "bin"
    activate_d = env_prefix / "etc" / "conda" / "activate.d"
    conda_sh_dir = conda_base / "etc" / "profile.d"
    env_bin.mkdir(parents=True)
    activate_d.mkdir(parents=True)
    conda_sh_dir.mkdir(parents=True)

    # Plant a poisoned conda.sh that must NOT be sourced in the fast path
    (conda_sh_dir / "conda.sh").write_text("echo POISONED_CONDA_SH >&2\nexit 99\n", encoding="utf-8")

    # Fake conda activate.d hook
    (activate_d / "test_hook.sh").write_text(
        'export TEST_HOOK_VAR="hook-ok:$CONDA_PREFIX"\n',
        encoding="utf-8",
    )

    # Fake python binary that handles --version and executes main.py
    fake_python = env_bin / "python"
    fake_python.write_text(
        textwrap.dedent(
            f"""\
            #!/bin/bash
            if [ "$1" = "--version" ]; then
                echo "Python 3.11.fake"
                exit 0
            fi
            exec {sys.executable} "$@"
            """
        ),
        encoding="utf-8",
    )
    fake_python.chmod(0o755)

    report_path = tmp_path / "env_report.json"
    (project_root / "main.py").write_text(
        textwrap.dedent(
            f"""
            import json
            import os
            import sys
            from pathlib import Path

            Path({str(report_path)!r}).write_text(
                json.dumps({{
                    "argv": sys.argv,
                    "cwd": os.getcwd(),
                    "CONDA_PREFIX": os.environ.get("CONDA_PREFIX"),
                    "CONDA_DEFAULT_ENV": os.environ.get("CONDA_DEFAULT_ENV"),
                    "CONDA_SHLVL": os.environ.get("CONDA_SHLVL"),
                    "PATH": os.environ.get("PATH"),
                    "TEST_HOOK_VAR": os.environ.get("TEST_HOOK_VAR"),
                }}),
                encoding="utf-8",
            )
            """
        ),
        encoding="utf-8",
    )

    env = os.environ.copy()
    env.update(
        {
            "PROJECT_ROOT": str(project_root),
            "CONDA_BASE": str(conda_base),
            "CONDA_ENV": "Quote",
        }
    )
    result = subprocess.run(
        ["bash", str(START_SCRIPT)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "POISONED_CONDA_SH" not in result.stderr

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["argv"] == ["main.py", "full"]
    assert report["cwd"] == str(project_root)
    assert report["CONDA_PREFIX"] == str(env_prefix)
    assert report["CONDA_DEFAULT_ENV"] == "Quote"
    assert report["CONDA_SHLVL"] == "1"
    assert report["PATH"].split(os.pathsep)[0] == str(env_bin)
    assert report["TEST_HOOK_VAR"] == f"hook-ok:{env_prefix}"
