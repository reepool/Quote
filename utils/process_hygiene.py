"""Detect and clean orphaned browser-session processes and stale profile dirs.

Headed browser sessions (nodriver Chrome, chromedriver, Xvfb) are owned by the
python process that spawned them. When the owner dies or a browser start fails
midway, the survivors are reparented to init: they serve nobody, hold memory,
and slow down later browser startups. The hourly system health check calls
`sweep_orphan_browser_artifacts`; the sweep never touches target processes that
still have a live parent.
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set

import psutil

logger = logging.getLogger(__name__)

# Name fragments identifying browser-session helper processes. Matched by
# substring because Chrome ships as "chrome", "chrome_crashpad_handler",
# "chromium", and renderers share the main binary name.
TARGET_NAME_PARTS = (
    "chrome",
    "chromium",
    "chromedriver",
    "xvfb",
    "geckodriver",
    "phantomjs",
)

# nodriver creates its temp profile dirs with this prefix; the DCE browser
# client uses "uc_dce_" which matches it too.
PROFILE_DIR_PREFIX = "uc_"


def _is_target_process(name: str) -> bool:
    lowered = (name or "").lower()
    return any(part in lowered for part in TARGET_NAME_PARTS)


def classify_orphan_processes(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Split target-process rows into orphans (ppid==1) and live sessions.

    `rows` are psutil info dicts with pid, ppid, name, status, and rss bytes.
    Orphans are processes whose owning parent has died (reparented to init);
    live sessions keep their ppid so callers can report them by owner.
    """
    orphans: List[Dict[str, Any]] = []
    live_by_parent: Dict[str, int] = {}
    live_count = 0
    for row in rows:
        if not _is_target_process(str(row.get("name") or "")):
            continue
        ppid = int(row.get("ppid") or 0)
        if ppid <= 0:
            continue
        if ppid == 1:
            # zombie orphans have nothing left to kill; live sessions of a
            # dead owner are the reclamation targets
            if row.get("status") != psutil.STATUS_ZOMBIE:
                orphans.append(row)
            continue
        live_count += 1
        live_by_parent[str(ppid)] = live_by_parent.get(str(ppid), 0) + 1
    rss_freed_bytes = sum(int(row.get("rss_bytes") or 0) for row in orphans)
    return {
        "orphans": orphans,
        "live_target_count": live_count,
        "live_by_parent": live_by_parent,
        "rss_freed_bytes": rss_freed_bytes,
    }


def _parse_user_data_dirs_from_cmdline(tokens: Iterable[str]) -> Set[Path]:
    """Extract normalized --user-data-dir paths from a process argv sequence."""
    result: Set[Path] = set()
    is_ordered = isinstance(tokens, Sequence) and not isinstance(tokens, (str, bytes))
    items = list(tokens)
    idx = 0
    while idx < len(items):
        token = items[idx]
        raw = ""
        if isinstance(token, str):
            if token.startswith("--user-data-dir="):
                raw = token.split("=", 1)[1].strip()
            elif is_ordered and token == "--user-data-dir" and idx + 1 < len(items):
                nxt = items[idx + 1]
                if isinstance(nxt, str) and not nxt.startswith("-"):
                    raw = nxt.strip()
                    idx += 1
        if raw:
            try:
                result.add(Path(os.path.realpath(raw)))
            except OSError:
                pass
        idx += 1
    return result


def collect_active_browser_profile_dirs(
    cmdline_tokens: Optional[Iterable[Any]] = None,
) -> Set[Path]:
    """Collect realpath-normalized --user-data-dir paths owned by running processes.

    Accepts either a collection of per-process argv sequences, a flat iterable of
    argv tokens, or ``None`` to inspect live processes via psutil.
    """
    active_dirs: Set[Path] = set()
    if cmdline_tokens is None:
        for proc in psutil.process_iter(["cmdline"]):
            info = getattr(proc, "info", None) or {}
            try:
                cmdline = info.get("cmdline") or []
            except (psutil.NoSuchProcess, psutil.AccessDenied, OSError):
                continue
            if cmdline:
                active_dirs.update(_parse_user_data_dirs_from_cmdline(cmdline))
        return active_dirs

    flat_tokens: List[str] = []
    for item in cmdline_tokens:
        if isinstance(item, str):
            flat_tokens.append(item)
        elif isinstance(item, Iterable):
            active_dirs.update(_parse_user_data_dirs_from_cmdline(item))
    if flat_tokens:
        is_ordered_flat = isinstance(cmdline_tokens, Sequence) and not isinstance(
            cmdline_tokens, (str, bytes)
        )
        source: Iterable[str] = flat_tokens if is_ordered_flat else set(flat_tokens)
        active_dirs.update(_parse_user_data_dirs_from_cmdline(source))
    return active_dirs


def stale_profile_dirs(
    profile_dirs: Iterable[str],
    referenced_tokens: Set[str],
) -> List[str]:
    """Return profile dirs no running process references via --user-data-dir.

    nodriver removes its temp profiles on clean close only; crashed or killed
    sessions leave the dirs behind forever. `referenced_tokens` is the set of
    all argv tokens of running processes, so an exact-token comparison avoids
    prefix false positives between uc_dce_a and uc_dce_ab.
    """
    stale: List[str] = []
    for profile_dir in profile_dirs:
        marker = f"--user-data-dir={profile_dir}"
        if marker not in referenced_tokens:
            stale.append(profile_dir)
    return stale


def _default_profile_roots() -> List[Path]:
    """Return existing default browser-profile root directories without creating any."""
    raw_roots: List[Path] = [Path(tempfile.gettempdir())]
    try:
        from utils.native_runtime_supervisor import _resolve_quote_bak_dir

        quote_bak_dir = _resolve_quote_bak_dir()
        raw_roots.append(quote_bak_dir)
    except Exception:
        logger.debug("[ProcessHygiene] failed to resolve QuoteBak dir", exc_info=True)
    return raw_roots


def _dedupe_existing_dir_roots(roots: Iterable[str | Path]) -> List[Path]:
    deduped: List[Path] = []
    seen: Set[Path] = set()
    for root in roots:
        try:
            path = Path(root)
            if not path.exists() or not path.is_dir():
                continue
            real = Path(os.path.realpath(path))
        except OSError:
            continue
        if real in seen:
            continue
        seen.add(real)
        deduped.append(path)
    return deduped


def sweep_orphan_browser_artifacts(
    profile_roots: Optional[Iterable[str | Path]] = None,
) -> Dict[str, Any]:
    """Reclaim orphaned browser processes and unreferenced nodriver profiles."""
    rows: List[Dict[str, Any]] = []
    cmdline_tokens: Set[str] = set()
    proc_cmdlines: List[List[str]] = []
    for proc in psutil.process_iter(
        ["pid", "ppid", "name", "status", "memory_info", "cmdline"]
    ):
        info = proc.info or {}
        try:
            cmdline = info.get("cmdline") or []
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            cmdline = []
        str_cmdline = [token for token in cmdline if isinstance(token, str)]
        if str_cmdline:
            proc_cmdlines.append(str_cmdline)
            cmdline_tokens.update(str_cmdline)
        memory = info.get("memory_info")
        rows.append(
            {
                "pid": info.get("pid"),
                "ppid": info.get("ppid"),
                "name": info.get("name"),
                "status": info.get("status"),
                "rss_bytes": int(getattr(memory, "rss", 0) or 0),
                "_proc": proc,
            }
        )
    classification = classify_orphan_processes(rows)
    orphans = classification["orphans"]

    killed = 0
    for row in orphans:
        proc = row.get("_proc")
        try:
            proc.terminate()
            killed += 1
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    if orphans:
        psutil.wait_procs(
            [row["_proc"] for row in orphans if row.get("_proc")], timeout=3.0
        )
        for row in orphans:
            proc = row.get("_proc")
            try:
                if proc.is_running():
                    proc.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue

    active_profile_real_dirs = collect_active_browser_profile_dirs(proc_cmdlines)
    scan_roots = _dedupe_existing_dir_roots(
        _default_profile_roots() if profile_roots is None else profile_roots
    )
    candidates: List[str] = []
    seen_candidates: Set[Path] = set()
    for root in scan_roots:
        try:
            entries = list(root.glob(f"{PROFILE_DIR_PREFIX}*"))
        except OSError:
            continue
        for entry in entries:
            try:
                if not entry.is_dir():
                    continue
                entry_real = Path(os.path.realpath(entry))
            except OSError:
                continue
            if entry_real in seen_candidates:
                continue
            seen_candidates.add(entry_real)
            candidates.append(str(entry))

    stale_raw = stale_profile_dirs(candidates, cmdline_tokens)
    stale: List[str] = []
    for profile_dir in stale_raw:
        try:
            real_candidate = Path(os.path.realpath(profile_dir))
        except OSError:
            continue
        if real_candidate in active_profile_real_dirs:
            continue
        stale.append(profile_dir)
    for profile_dir in stale:
        shutil.rmtree(profile_dir, ignore_errors=True)

    samples = [
        f"pid={row.get('pid')} name={row.get('name')} rss_mb={row.get('rss_bytes', 0) // (1024 * 1024)}"
        for row in orphans[:10]
    ]
    result = {
        "orphans_found": len(orphans),
        "orphans_killed": killed,
        "rss_freed_mb": round(
            classification["rss_freed_bytes"] / (1024 * 1024), 1
        ),
        "live_target_count": classification["live_target_count"],
        "live_by_parent": classification["live_by_parent"],
        "stale_profile_dirs_removed": len(stale),
        "samples": samples,
    }
    if orphans or stale:
        logger.warning("[ProcessHygiene] browser leak sweep result: %s", result)
    return result
