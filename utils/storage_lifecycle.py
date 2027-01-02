"""Storage capacity, SQLite WAL health, and transient artifact lifecycle governance."""

from __future__ import annotations

import contextlib
import logging
import os
import shutil
import sqlite3
import stat
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger("Monitor")

_BYTES_PER_MB = 1024 * 1024
_BYTES_PER_GB = 1024 * 1024 * 1024
_SECONDS_PER_DAY = 86400.0

PROTECTED_DB_SUFFIXES: Tuple[str, ...] = (
    ".db", ".db-wal", ".db-shm", ".db-journal",
    ".sqlite", ".sqlite3", ".sqlite3-wal", ".sqlite3-shm",
)
PROTECTED_DATA_SUBDIRS: frozenset[str] = frozenset({"research", "filings"})
PROTECTED_QUOTEBAK_SUBDIRS: frozenset[str] = frozenset({"cache", ".cache", "logs"})


@dataclass(frozen=True)
class DiskHeadroomReport:
    target_path: str
    free_bytes: int
    total_bytes: int
    free_gb: float
    free_pct: float
    min_free_gb: float
    min_free_pct: float
    ok: bool
    alerts: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["free_gb"] = round(self.free_gb, 3)
        data["free_pct"] = round(self.free_pct, 3)
        return data


@dataclass(frozen=True)
class WalHealthReport:
    db_path: str
    exists: bool
    journal_mode: Optional[str] = None
    wal_bytes: int = 0
    wal_mb: float = 0.0
    page_size: int = 0
    page_count: int = 0
    freelist_count: int = 0
    freelist_ratio: float = 0.0
    checkpoint_ran: bool = False
    checkpoint_busy: Optional[int] = None
    checkpoint_log_pages: Optional[int] = None
    checkpoint_checkpointed_pages: Optional[int] = None
    alerts: List[str] = field(default_factory=list)
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["wal_mb"] = round(self.wal_mb, 3)
        data["freelist_ratio"] = round(self.freelist_ratio, 4)
        return data


@dataclass(frozen=True)
class TransientCleanupReport:
    data_root: str
    quotebak_root: str
    dry_run: bool
    deleted_paths: List[str] = field(default_factory=list)
    deleted_bytes: int = 0
    skipped_protected: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["deleted_count"] = len(self.deleted_paths)
        return data


@dataclass(frozen=True)
class StorageLifecycleReport:
    checked_at: str
    disk_headroom: DiskHeadroomReport
    wal_reports: List[WalHealthReport]
    cleanup: Optional[TransientCleanupReport]
    alerts: List[str]
    ok: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "checked_at": self.checked_at,
            "ok": self.ok,
            "alerts": list(self.alerts),
            "disk_headroom": self.disk_headroom.to_dict(),
            "wal_reports": [r.to_dict() for r in self.wal_reports],
            "cleanup": self.cleanup.to_dict() if self.cleanup is not None else None,
        }


def _nearest_existing_path(target_path: Path) -> Path:
    candidate = target_path
    while not candidate.exists() and candidate.parent != candidate:
        candidate = candidate.parent
    return candidate


def check_disk_headroom(
    target_path: str | Path,
    *,
    min_free_gb: float = 10.0,
    min_free_pct: float = 5.0,
) -> DiskHeadroomReport:
    """Inspect filesystem free-space headroom and return threshold alerts."""
    path = Path(target_path)
    probe_path = _nearest_existing_path(path)
    usage = shutil.disk_usage(probe_path)
    free_bytes, total_bytes = int(usage.free), int(usage.total)
    free_gb = free_bytes / _BYTES_PER_GB
    free_pct = (free_bytes / total_bytes * 100.0) if total_bytes > 0 else 0.0
    alerts: List[str] = []
    if free_gb < min_free_gb:
        alerts.append(
            f"Low disk free space at {probe_path}: {free_gb:.2f} GiB free (threshold {min_free_gb:.2f} GiB)"
        )
    if free_pct < min_free_pct:
        alerts.append(
            f"Low disk free ratio at {probe_path}: {free_pct:.2f}% free (threshold {min_free_pct:.2f}%)"
        )
    return DiskHeadroomReport(
        str(path), free_bytes, total_bytes, free_gb, free_pct,
        min_free_gb, min_free_pct, not alerts, alerts,
    )


def inspect_sqlite_wal_health(
    db_path: str | Path,
    *,
    wal_warn_mb: float = 512.0,
    freelist_warn_ratio: float = 0.25,
    run_passive_checkpoint: bool = True,
) -> WalHealthReport:
    """Inspect SQLite WAL size and freelist ratio via non-blocking PASSIVE checkpoint only."""
    path = Path(db_path)
    if not path.exists():
        return WalHealthReport(db_path=str(path), exists=False)

    wal_file = Path(f"{path}-wal")
    uri = f"{path.resolve().as_uri()}?mode={'rw' if run_passive_checkpoint else 'ro'}"
    journal_mode: Optional[str] = None
    page_size = page_count = freelist_count = 0
    checkpoint_ran = False
    cp_busy = cp_log = cp_done = None
    alerts: List[str] = []
    error: Optional[str] = None

    try:
        with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as conn:
            conn.execute("PRAGMA busy_timeout=5000")
            jm_row = conn.execute("PRAGMA journal_mode").fetchone()
            journal_mode = str(jm_row[0]).lower() if jm_row and jm_row[0] is not None else None
            if run_passive_checkpoint and journal_mode == "wal":
                cp_row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                checkpoint_ran = True
                if cp_row is not None and len(cp_row) >= 3:
                    cp_busy, cp_log, cp_done = int(cp_row[0]), int(cp_row[1]), int(cp_row[2])
            page_size = int((conn.execute("PRAGMA page_size").fetchone() or (0,))[0] or 0)
            page_count = int((conn.execute("PRAGMA page_count").fetchone() or (0,))[0] or 0)
            freelist_count = int((conn.execute("PRAGMA freelist_count").fetchone() or (0,))[0] or 0)
    except (sqlite3.Error, OSError) as exc:
        error = str(exc)
        logger.warning("[StorageLifecycle] SQLite WAL inspection failed for %s: %s", path, exc)
        alerts.append(f"SQLite WAL inspection failed for {path}: {exc}")

    wal_bytes = 0
    if wal_file.exists():
        try:
            wal_bytes = int(wal_file.stat().st_size)
        except OSError as exc:
            logger.warning("[StorageLifecycle] Failed to stat WAL file %s: %s", wal_file, exc)

    wal_mb = wal_bytes / _BYTES_PER_MB
    freelist_ratio = (freelist_count / page_count) if page_count > 0 else 0.0
    if wal_mb > wal_warn_mb:
        alerts.append(
            f"SQLite WAL file for {path} is {wal_mb:.2f} MiB (threshold {wal_warn_mb:.2f} MiB); "
            "schedule an offline maintenance window to truncate/checkpoint (online blocking VACUUM is disabled)."
        )
    if freelist_ratio >= freelist_warn_ratio:
        alerts.append(
            f"SQLite freelist ratio for {path} is {freelist_ratio:.2%} "
            f"(threshold {freelist_warn_ratio:.2%}); schedule an offline maintenance window "
            "for controlled VACUUM (online blocking VACUUM is disabled)."
        )
    return WalHealthReport(
        db_path=str(path), exists=True, journal_mode=journal_mode,
        wal_bytes=wal_bytes, wal_mb=wal_mb, page_size=page_size,
        page_count=page_count, freelist_count=freelist_count,
        freelist_ratio=freelist_ratio, checkpoint_ran=checkpoint_ran,
        checkpoint_busy=cp_busy, checkpoint_log_pages=cp_log,
        checkpoint_checkpointed_pages=cp_done, alerts=alerts, error=error,
    )


def _is_protected_db_file(path: Path) -> bool:
    name_lower = path.name.lower()
    return any(name_lower.endswith(suffix) for suffix in PROTECTED_DB_SUFFIXES)


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _effective_timestamp(st: os.stat_result, *, respect_ctime: bool) -> float:
    return max(st.st_mtime, st.st_ctime) if respect_ctime else st.st_mtime


def _normalize_real_paths(paths: Iterable[str | Path]) -> Tuple[Path, ...]:
    normalized: List[Path] = []
    seen: set[Path] = set()
    for raw in paths:
        try:
            real = Path(os.path.realpath(raw))
        except (FileNotFoundError, OSError):
            continue
        if real not in seen:
            seen.add(real)
            normalized.append(real)
    return tuple(normalized)


def _remove_entry(path: Path, *, is_dir: bool, dry_run: bool, errors: List[str]) -> Optional[bool]:
    if dry_run:
        return True
    try:
        path.rmdir() if is_dir else path.unlink()
        return True
    except FileNotFoundError:
        return None
    except OSError as exc:
        errors.append(f"Failed to delete {path}: {exc}")
        return False


def _prune_directory(
    directory: Path,
    *,
    allow_root_real: Path,
    protected_roots: Sequence[Path],
    active_profile_real_dirs: Sequence[Path],
    protected_child_names: frozenset[str],
    cutoff_ts: float,
    respect_ctime: bool,
    dry_run: bool,
    deleted_paths: List[str],
    skipped_protected: List[str],
    errors: List[str],
) -> Tuple[int, bool]:
    deleted_bytes = 0
    has_retained = False
    try:
        entries = list(os.scandir(directory))
    except FileNotFoundError:
        return 0, False
    except OSError as exc:
        errors.append(f"Failed to scan {directory}: {exc}")
        return 0, True

    for entry in entries:
        entry_path = Path(entry.path)
        if entry.name.startswith(".nfs"):
            # NFS silly-rename placeholders belong to live open file descriptors.
            skipped_protected.append(str(entry_path))
            has_retained = True
            continue
        if protected_child_names and entry.name in protected_child_names:
            skipped_protected.append(str(entry_path))
            has_retained = True
            continue
        try:
            st = entry.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        except OSError as exc:
            errors.append(f"Failed to stat {entry_path}: {exc}")
            has_retained = True
            continue

        entry_ts = _effective_timestamp(st, respect_ctime=respect_ctime)

        if stat.S_ISLNK(st.st_mode):
            try:
                resolved = Path(os.path.realpath(entry_path))
            except FileNotFoundError:
                continue
            except OSError as exc:
                errors.append(f"Failed to resolve symlink {entry_path}: {exc}")
                has_retained = True
                continue
            escapes = not _is_within(resolved, allow_root_real)
            protected = _is_protected_db_file(resolved) or any(
                _is_within(resolved, r) for r in protected_roots
            )
            if escapes or protected or _is_protected_db_file(entry_path):
                skipped_protected.append(str(entry_path))
                has_retained = True
            elif entry_ts < cutoff_ts:
                removed = _remove_entry(entry_path, is_dir=False, dry_run=dry_run, errors=errors)
                if removed is True:
                    deleted_paths.append(str(entry_path))
                elif removed is False:
                    has_retained = True
            else:
                has_retained = True
            continue

        if stat.S_ISDIR(st.st_mode):
            if active_profile_real_dirs:
                try:
                    entry_real = Path(os.path.realpath(entry_path))
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    errors.append(f"Failed to resolve directory {entry_path}: {exc}")
                    has_retained = True
                    continue
                if any(_is_within(entry_real, ap) for ap in active_profile_real_dirs):
                    skipped_protected.append(str(entry_path))
                    has_retained = True
                    continue
            # Capture effective timestamp before child removal updates parent mtime/ctime.
            dir_ts = entry_ts
            child_bytes, child_retained = _prune_directory(
                entry_path, allow_root_real=allow_root_real,
                protected_roots=protected_roots,
                active_profile_real_dirs=active_profile_real_dirs,
                protected_child_names=frozenset(),
                cutoff_ts=cutoff_ts, respect_ctime=respect_ctime,
                dry_run=dry_run, deleted_paths=deleted_paths,
                skipped_protected=skipped_protected, errors=errors,
            )
            deleted_bytes += child_bytes
            if not child_retained and dir_ts < cutoff_ts:
                removed = _remove_entry(entry_path, is_dir=True, dry_run=dry_run, errors=errors)
                if removed is True:
                    deleted_paths.append(str(entry_path))
                elif removed is False:
                    has_retained = True
            else:
                has_retained = True
            continue

        if _is_protected_db_file(entry_path):
            skipped_protected.append(str(entry_path))
            has_retained = True
        elif entry_ts < cutoff_ts:
            removed = _remove_entry(entry_path, is_dir=False, dry_run=dry_run, errors=errors)
            if removed is True:
                deleted_paths.append(str(entry_path))
                deleted_bytes += int(st.st_size)
            elif removed is False:
                has_retained = True
        else:
            has_retained = True

    return deleted_bytes, has_retained


def prune_expired_transient_artifacts(
    data_root: str | Path,
    *,
    quotebak_root: str | Path | None = None,
    checkpoints_ttl_days: int = 14,
    runtime_ttl_days: int = 7,
    quotebak_scratch_ttl_days: int = 7,
    dry_run: bool = False,
    now: float | None = None,
    respect_ctime: bool | None = None,
    active_profile_dirs: Iterable[str | Path] | None = None,
) -> TransientCleanupReport:
    """Prune expired artifacts strictly inside checkpoints/, runtime/, and QuoteBak/ scratch."""
    data_path = Path(data_root)
    bak_path = Path(quotebak_root) if quotebak_root is not None else data_path / "QuoteBak"
    now_ts = float(now) if now is not None else time.time()
    use_ctime = (now is None) if respect_ctime is None else bool(respect_ctime)

    if active_profile_dirs is None:
        from utils.process_hygiene import collect_active_browser_profile_dirs

        raw_active_profiles: Iterable[str | Path] = collect_active_browser_profile_dirs()
    else:
        raw_active_profiles = active_profile_dirs
    active_profile_real_dirs = _normalize_real_paths(raw_active_profiles)

    protected_data_roots = [(data_path / name).resolve() for name in PROTECTED_DATA_SUBDIRS]
    protected_roots = [
        *protected_data_roots,
        *((bak_path / name).resolve() for name in PROTECTED_QUOTEBAK_SUBDIRS),
        *active_profile_real_dirs,
    ]
    allowlist = (
        (data_path / "checkpoints", checkpoints_ttl_days, frozenset()),
        (data_path / "runtime", runtime_ttl_days, frozenset()),
        (bak_path, quotebak_scratch_ttl_days, PROTECTED_QUOTEBAK_SUBDIRS),
    )
    deleted_paths: List[str] = []
    deleted_bytes = 0
    skipped_protected: List[str] = []
    errors: List[str] = []

    for root, ttl_days, protected_children in allowlist:
        if not root.exists():
            continue
        if root.is_symlink():
            skipped_protected.append(str(root))
            continue
        if not root.is_dir():
            continue
        try:
            root_real = Path(os.path.realpath(root))
        except FileNotFoundError:
            continue
        if any(_is_within(root_real, pr) for pr in protected_data_roots) or any(
            _is_within(root_real, ap) for ap in active_profile_real_dirs
        ):
            skipped_protected.append(str(root))
            continue
        removed_bytes, _ = _prune_directory(
            root, allow_root_real=root_real, protected_roots=protected_roots,
            active_profile_real_dirs=active_profile_real_dirs,
            protected_child_names=protected_children,
            cutoff_ts=now_ts - float(ttl_days) * _SECONDS_PER_DAY,
            respect_ctime=use_ctime,
            dry_run=dry_run, deleted_paths=deleted_paths,
            skipped_protected=skipped_protected, errors=errors,
        )
        deleted_bytes += removed_bytes

    return TransientCleanupReport(
        str(data_path), str(bak_path), dry_run,
        deleted_paths, deleted_bytes, skipped_protected, errors,
    )


def _setting(settings: Any, name: str, default: Any) -> Any:
    if settings is None:
        return default
    return settings.get(name, default) if isinstance(settings, dict) else getattr(settings, name, default)


def run_storage_lifecycle_check(
    data_root: str | Path,
    db_paths: Iterable[str | Path],
    *,
    quotebak_root: str | Path | None = None,
    dry_run: bool = False,
    settings: Any = None,
    alert_callback: Optional[Callable[[StorageLifecycleReport], Any]] = None,
) -> StorageLifecycleReport:
    """Orchestrate disk headroom checks, non-blocking WAL checks, and optional TTL cleanup."""
    headroom = check_disk_headroom(
        data_root,
        min_free_gb=float(_setting(settings, "min_free_space_gb", 10.0)),
        min_free_pct=float(_setting(settings, "min_free_space_pct", 5.0)),
    )
    wal_warn_mb = float(_setting(settings, "wal_warn_mb", 512.0))
    freelist_warn_ratio = float(_setting(settings, "freelist_warn_ratio", 0.25))
    wal_reports = [
        inspect_sqlite_wal_health(
            db_path, wal_warn_mb=wal_warn_mb,
            freelist_warn_ratio=freelist_warn_ratio, run_passive_checkpoint=True,
        )
        for db_path in db_paths
    ]
    cleanup: Optional[TransientCleanupReport] = None
    if bool(_setting(settings, "enable_auto_prune", True)) or dry_run:
        cleanup = prune_expired_transient_artifacts(
            data_root, quotebak_root=quotebak_root,
            checkpoints_ttl_days=int(_setting(settings, "checkpoints_ttl_days", 14)),
            runtime_ttl_days=int(_setting(settings, "runtime_ttl_days", 7)),
            quotebak_scratch_ttl_days=int(_setting(settings, "quotebak_scratch_ttl_days", 7)),
            dry_run=dry_run,
        )

    alerts: List[str] = list(headroom.alerts)
    for wal_report in wal_reports:
        alerts.extend(wal_report.alerts)
    if cleanup is not None and cleanup.errors:
        alerts.extend(cleanup.errors)

    report = StorageLifecycleReport(
        checked_at=datetime.now(timezone.utc).isoformat(),
        disk_headroom=headroom, wal_reports=wal_reports,
        cleanup=cleanup, alerts=alerts, ok=not alerts,
    )
    if alerts:
        for alert in alerts:
            logger.warning("[StorageLifecycle] %s", alert)
        if alert_callback is not None:
            alert_callback(report)
    return report


__all__ = [
    "DiskHeadroomReport", "PROTECTED_DATA_SUBDIRS", "PROTECTED_DB_SUFFIXES",
    "PROTECTED_QUOTEBAK_SUBDIRS", "StorageLifecycleReport", "TransientCleanupReport",
    "WalHealthReport", "check_disk_headroom", "inspect_sqlite_wal_health",
    "prune_expired_transient_artifacts", "run_storage_lifecycle_check",
]
