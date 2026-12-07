"""6.HB-only finite user-service operator; not a business worker or scheduler.

Run ``python3 hosted_execution.py --help`` for start/status/stop. Start takes
an explicit argv after ``--``; that worker must still use the original
TaskService and its own absolute business deadline/request/token ledger.
No environment/credentials are copied, enumerated or logged. The user manager
supplies its existing execution environment; worker output belongs to the
worker's private business artifacts, not this operator (stdio is /dev/null).

Each new run directory is an irreversible, private run marker. Never remove
it to retry an uncertain supplier call. An acknowledged submission is NOT a
completed business result. Only ExecStopPost writes terminal.json, atomically,
before collection; missing terminal evidence remains unknown, even if the
unit is gone. No automatic restart, reconciliation, resend or budget reset.

RuntimeMaxSec = business window + shutdown margin; TimeoutStopSec is a
separate TERM-to-KILL grace (also bounds the post hook). Allow up to two
additional stop graces for cgroup termination and terminal persistence, plus
the bounded start phase. This is not a real-time/disk-availability guarantee.
The four project temporary environment values remain the fixed QuoteBak root;
only explicit private work/cache/evidence paths are task-scoped. A may wrap
the explicit worker argv in quote_dev_env.sh without changing this contract.
Linger=no: logout/session shutdown can stop the user manager and this worker.
Host crash, unavailable storage or an interrupted post hook may leave unknown;
no claim of permanent hosting or reconstruction of the historical SIGTERM.

Lifecycle: card-specific operator, removable when this card's host execution
and evidence have been accepted. No production module imports this file.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from typing import Any


QUOTE_BAK = Path("/home/python/Quote/data/QuoteBak")
SCRIPT = Path(__file__).resolve()
SESSION_LIMIT = "Linger=no: user-manager/session shutdown may stop this run"


def _path(value: str | Path) -> Path:
    """Limit all operator writes to its own private 6.HB/B2 temporary scope."""
    path = Path(value).resolve()
    try:
        relative = path.relative_to(QUOTE_BAK)
    except ValueError:
        raise ValueError("run/work directory must be in QuoteBak/B2 scope") from None
    if not relative.parts or not relative.parts[0].startswith("company-profile-6hb-b2-"):
        raise ValueError("directory must be under company-profile-6hb-b2-*")
    # Host transport arguments must not contain systemd variable/specifier syntax.
    # Arbitrary worker argv is preserved separately as private JSON, without a shell.
    if not re.fullmatch(r"[A-Za-z0-9_./-]+", str(path)):
        raise ValueError("host directory requires plain ASCII path characters")
    return path


def _write_once(path: Path, value: dict[str, Any]) -> None:
    """Publish complete private JSON without replacing any existing evidence."""
    descriptor, temporary = tempfile.mkstemp(prefix=".publish-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)  # atomic, exclusive; never expose partial JSON
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        os.unlink(temporary)


def _read(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def _unit(path: Path) -> str:
    return "quote-cp-6hb-" + hashlib.sha256(str(path).encode()).hexdigest()[:24] + ".service"


def _marker(path: Path) -> dict[str, Any]:
    marker = _read(path / "run.json")
    if marker["unit"] != _unit(path):
        raise ValueError("run marker does not match this directory")
    return marker


def _host_call(argv: list[str], timeout: int) -> int:
    # Do not echo command arguments, environment, journal, or raw host errors.
    return subprocess.run(
        argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, timeout=timeout, check=False,
    ).returncode


def start(
    run_directory: str | Path,
    command: list[str],
    *,
    business_window_sec: int,
    shutdown_margin_sec: int,
    stop_grace_sec: int = 5,
    work_directory: str | Path | None = None,
) -> dict[str, Any]:
    """Submit exactly once to systemd --user; never wait for/retry the worker."""
    path = _path(run_directory)
    if not os.path.ismount(QUOTE_BAK) or not os.access(QUOTE_BAK, os.W_OK):
        raise ValueError("QuoteBak must be mounted and writable; no fallback")
    if any(type(value) is not int or value <= 0 for value in (
        business_window_sec, shutdown_margin_sec, stop_grace_sec,
    )) or shutdown_margin_sec < stop_grace_sec:
        raise ValueError("positive integer windows required; margin must cover stop grace")
    if not command or not Path(command[0]).is_absolute() or any("\0" in x for x in command):
        raise ValueError("explicit argv with absolute executable required")
    work = _path(work_directory) if work_directory is not None else path / "work"
    if work.exists() and (not work.is_dir() or work.stat().st_mode & 0o077):
        raise ValueError("existing work directory must be private (0700)")
    # mkdir is the cross-process duplicate-start exclusion, even before JSON exists.
    path.mkdir(mode=0o700, parents=False, exist_ok=False)
    if work != path:
        work.mkdir(mode=0o700, exist_ok=True)
    temporary = path / "tmp"
    temporary.mkdir(mode=0o700)
    marker = {
        "unit": _unit(path), "created_at": time.time(),
        "created_monotonic": time.monotonic(),
        "business_window_sec": business_window_sec,
        "shutdown_margin_sec": shutdown_margin_sec,
        "runtime_max_sec": business_window_sec + shutdown_margin_sec,
        "stop_grace_sec": stop_grace_sec, "work_directory": str(work),
        "session_limit": SESSION_LIMIT,
    }
    _write_once(path / "run.json", marker)
    _write_once(path / "command.json", {"argv": command})
    # Only trusted, plain host paths are used in systemd command/property syntax.
    # The _exec mode uses execv for literal worker argv (including $, %, spaces).
    post = f"{sys.executable} {SCRIPT} _post --run-directory {path}"
    properties = {
        "Type": "exec", "Restart": "no", "KillMode": "control-group",
        "KillSignal": "SIGTERM", "SendSIGKILL": "yes",
        "RuntimeMaxSec": f"{marker['runtime_max_sec']}s",
        "TimeoutStartSec": "15s", "TimeoutStopSec": f"{stop_grace_sec}s",
        "WorkingDirectory": str(work), "UMask": "0077",
        "StandardInput": "null", "StandardOutput": "null", "StandardError": "null",
        "ExecStopPost": post,
    }
    argv = [
        "/usr/bin/systemd-run", "--user", "--no-ask-password", "--quiet", "--collect",
        f"--unit={marker['unit']}", "--description=Quote 6.HB bounded research worker",
        *(f"--property={key}={value}" for key, value in properties.items()),
        *(f"--setenv={key}={QUOTE_BAK}" for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR")),
        f"--setenv=XDG_CACHE_HOME={temporary}/cache", "--setenv=PYTHONDONTWRITEBYTECODE=1",
        "--", sys.executable, str(SCRIPT), "_exec", "--run-directory", str(path),
    ]
    try:
        code = _host_call(argv, timeout=20)
        submission = {"state": "submitted" if code == 0 else "unknown", "returncode": code}
    except subprocess.TimeoutExpired:
        # The manager may already own the service. Never erase the run marker.
        submission = {"state": "unknown", "reason": "submission-timeout"}
    except OSError:
        submission = {"state": "unknown", "reason": "submission-unavailable"}
    _write_once(path / "submission.json", submission)
    return status(path)


def status(run_directory: str | Path) -> dict[str, Any]:
    """Read durable evidence only; a collected/inactive unit never implies success."""
    path = _path(run_directory)
    marker = _marker(path)
    terminal = path / "terminal.json"
    if terminal.exists():
        return _read(terminal)
    submission = path / "submission.json"
    return {
        "unit": marker["unit"], "result": "unknown", "state": "not-terminal",
        "submission": _read(submission) if submission.exists() else {"state": "unknown"},
        "worker_started": (path / "started.json").exists(),
        "stop_requested": (path / "stop-request.json").exists(),
        "runtime_max_sec": marker["runtime_max_sec"],
        "stop_grace_sec": marker["stop_grace_sec"], "session_limit": SESSION_LIMIT,
    }


def stop(run_directory: str | Path) -> dict[str, Any]:
    """Request TERM/KILL via the exact unit; do not kill PIDs or infer completion."""
    path = _path(run_directory)
    marker = _marker(path)
    if (path / "terminal.json").exists():
        return status(path)
    if not (path / "submission.json").exists():
        raise ValueError("submission is still in progress; do not race its launch")
    try:
        _write_once(path / "stop-request.json", {
            "requested_at": time.time(), "requested_monotonic": time.monotonic(),
        })
    except FileExistsError:
        return status(path)  # an uncertain stop is not automatically reissued
    try:
        code = _host_call([
            "/usr/bin/systemctl", "--user", "--no-ask-password", "stop", marker["unit"],
        ], timeout=2 * marker["stop_grace_sec"] + 20)
        response = {"returncode": code}
    except subprocess.TimeoutExpired:
        response = {"state": "unknown"}
    except OSError:
        response = {"state": "not-submitted"}
    _write_once(path / "stop-response.json", response)
    return status(path)


def _execute(run_directory: str | Path) -> None:
    """Replace this service's main process, with no business logic or shell."""
    path = _path(run_directory)
    _marker(path)
    command = _read(path / "command.json")["argv"]
    _write_once(path / "started.json", {
        "started_at": time.time(), "started_monotonic": time.monotonic(),
    })
    os.execv(command[0], command)


def _post(run_directory: str | Path) -> dict[str, Any]:
    """ExecStopPost: persist only allowlisted systemd exit telemetry and intent."""
    path = _path(run_directory)
    marker = _marker(path)
    telemetry = {key: os.environ.get(key) for key in ("SERVICE_RESULT", "EXIT_CODE", "EXIT_STATUS")}
    request_path = path / "stop-request.json"
    request = _read(request_path) if request_path.exists() else None
    requested = request is not None
    response_path = path / "stop-response.json"
    response = _read(response_path) if response_path.exists() else None
    effective_stop = requested and (
        response is None or response.get("returncode") == 0 or response.get("state") == "unknown"
    )
    service = telemetry["SERVICE_RESULT"]
    started_path = path / "started.json"
    started = _read(started_path) if started_path.exists() else None
    # The manager is active before _exec runs: started + RuntimeMaxSec is a
    # conservative latest runtime bound, not a timer measured from submission.
    deadline = started["started_monotonic"] + marker["runtime_max_sec"] if started else None
    observed = time.monotonic()
    earlier_stop = bool(effective_stop and (
        deadline is None or request["requested_monotonic"] < deadline
    ))
    result = "failed"
    if service is None:
        result = "unknown"
    elif service == "timeout" and deadline is not None and observed >= deadline and not earlier_stop:
        result = "runtime-limit"
    elif service == "success" and effective_stop:
        result = "explicit-stop"
    elif service == "success" and telemetry["EXIT_CODE"] == "exited" and telemetry["EXIT_STATUS"] == "0":
        result = "normal"
    # A timeout without sufficient runtime evidence remains failed/timeout,
    # NEVER merely explicit-stop. Operator intent is independent of host cause;
    # elapsed stop grace or post-hook delay cannot turn an earlier stop into a
    # proven RuntimeMaxSec event. No historical/external signal sender is inferred.
    terminal = {
        "unit": marker["unit"], "state": "terminal", "result": result,
        "finished_at": time.time(), "telemetry": telemetry, "stop_requested": requested,
        "stop_response": response,
        "runtime_limit_evidence": {
            "latest_runtime_bound_monotonic": deadline, "observed_monotonic": observed,
            "earlier_effective_stop": earlier_stop,
        },
        "runtime_max_sec": marker["runtime_max_sec"],
        "stop_grace_sec": marker["stop_grace_sec"], "session_limit": SESSION_LIMIT,
    }
    try:
        _write_once(path / "terminal.json", terminal)
    except FileExistsError:
        pass  # preserve the first terminal evidence
    return status(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)
    launch = subparsers.add_parser("start")
    launch.add_argument("--run-directory", required=True)
    launch.add_argument("--work-directory")
    launch.add_argument("--business-window-sec", type=int, required=True)
    launch.add_argument("--shutdown-margin-sec", type=int, required=True)
    launch.add_argument("--stop-grace-sec", type=int, default=5)
    launch.add_argument("command", nargs=argparse.REMAINDER)
    for name in ("status", "stop", "_exec", "_post"):
        child = subparsers.add_parser(name)
        child.add_argument("--run-directory", required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == "start":
            command = args.command[1:] if args.command[:1] == ["--"] else args.command
            output = start(
                args.run_directory, command, work_directory=args.work_directory,
                business_window_sec=args.business_window_sec,
                shutdown_margin_sec=args.shutdown_margin_sec, stop_grace_sec=args.stop_grace_sec,
            )
        elif args.action == "_exec":
            _execute(args.run_directory)
            return 0
        elif args.action == "_post":
            _post(args.run_directory)
            return 0
        else:
            output = {"status": status, "stop": stop}[args.action](args.run_directory)
    except (OSError, ValueError, KeyError):
        # Do not print exceptions containing command arguments or external data.
        print("hosted operator failed; marker is not cleared; inspect private evidence", file=sys.stderr)
        return 2
    print(json.dumps(output, ensure_ascii=False, sort_keys=True))
    if args.action == "start" and output.get("submission", {}).get("state") == "unknown":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
