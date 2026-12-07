"""Bounded, zero-network process-lifetime probe; record and obey stop signals."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import signal
import time
from datetime import datetime, timezone


TEMP_PARENT = Path("/home/python/Quote/data/QuoteBak")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def process_identity(pid: int) -> dict:
    """Read process metadata only, never argv, environ or credentials."""
    result: dict = {"pid": pid}
    for key, filename in (("comm", "comm"), ("exe", "exe")):
        try:
            path = Path(f"/proc/{pid}/{filename}")
            result[key] = str(path.readlink()) if key == "exe" else path.read_text().strip()
        except (OSError, UnicodeError) as exc:
            result[f"{key}_unavailable"] = type(exc).__name__
    try:
        # The comm field is parenthesized and can contain spaces.
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        result.update(ppid=int(fields[1]), process_group=int(fields[2]), session=int(fields[3]))
    except (OSError, UnicodeError, ValueError, IndexError) as exc:
        result["stat_unavailable"] = type(exc).__name__
    return result


def save(root: Path, name: str, value: dict) -> None:
    target = root / name
    partial = root / f"{name}.partial"
    with partial.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    partial.replace(target)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-parent", type=Path, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--seconds", type=float, required=True)
    args = parser.parse_args()
    parent = args.run_parent.resolve(strict=True)
    if parent.parent != TEMP_PARENT or not parent.name.startswith("company-profile-6ha-"):
        parser.error("run-parent must be an existing owned 6ha directory in QuoteBak")
    if not re.fullmatch(r"[a-z0-9-]{1,48}", args.label):
        parser.error("invalid label")
    if not 0 < args.seconds <= 1950:
        parser.error("seconds must be positive and <=1950")
    root = parent / args.label
    root.mkdir(mode=0o700)  # Refuse accidental reuse/overwrite of a case.
    stop_signals = {signal.SIGTERM, signal.SIGINT, signal.SIGHUP}
    signal.pthread_sigmask(signal.SIG_BLOCK, stop_signals)
    started = time.monotonic()
    ancestors = []
    pid = os.getpid()
    for _ in range(6):
        identity = process_identity(pid)
        ancestors.append(identity)
        pid = identity.get("ppid", 0)
        if pid <= 0:
            break
    start = {
        "schema_version": "zero_llm_lifecycle_probe.v1",
        "label": args.label,
        "started_at": utc_now(),
        "duration_seconds": args.seconds,
        "process_ancestry": ancestors,
        "network_or_model_calls": 0,
        "signals": "sigtimedwait records sender and immediately exits; no detach or signal suppression",
    }
    save(root, "started.json", start)
    print(json.dumps({"event": "started", "label": args.label, "pid": os.getpid()}, separators=(",", ":")), flush=True)
    next_heartbeat = started
    while True:
        now = time.monotonic()
        elapsed = now - started
        if now >= next_heartbeat:
            save(root, "heartbeat.json", {"at": utc_now(), "elapsed_seconds": elapsed, "pid": os.getpid()})
            next_heartbeat = now + 30
        info = signal.sigtimedwait(stop_signals, max(0.0, min(1.0, args.seconds - elapsed)))
        if info is not None:
            result = {
                "status": "signaled",
                "completed_at": utc_now(),
                "elapsed_seconds": time.monotonic() - started,
                "signal": signal.Signals(info.si_signo).name,
                "signal_number": info.si_signo,
                "si_pid": info.si_pid,
                "si_uid": info.si_uid,
                "si_code": info.si_code,
                "sender": process_identity(info.si_pid) if info.si_pid > 0 else None,
                "exit_code": 128 + info.si_signo,
            }
            save(root, "terminal.json", result)
            print(json.dumps(result, separators=(",", ":")), flush=True)
            return result["exit_code"]
        if time.monotonic() - started >= args.seconds:
            result = {"status": "completed", "completed_at": utc_now(), "elapsed_seconds": time.monotonic() - started, "exit_code": 0}
            save(root, "terminal.json", result)
            print(json.dumps(result, separators=(",", ":")), flush=True)
            return 0


if __name__ == "__main__":
    raise SystemExit(main())
