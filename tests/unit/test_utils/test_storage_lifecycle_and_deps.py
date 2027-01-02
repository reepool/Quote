"""Unit tests for layered dependencies, dead monitoring cleanup, and storage lifecycle."""

from __future__ import annotations

import ast
import contextlib
import json
import os
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path
from unittest.mock import patch

import pytest

from config.schemas import LoggingSettings, SystemSettings
from utils.config_manager import LoggingConfig, UnifiedConfigManager
from utils.storage_lifecycle import (
    check_disk_headroom,
    inspect_sqlite_wal_health,
    prune_expired_transient_artifacts,
    run_storage_lifecycle_check,
)

REPO_ROOT = Path(__file__).resolve().parents[3]

GHOST_DIST_NAMES = ("redis", "prometheus-client", "asyncio-throttle")
GHOST_IMPORT_NAMES = ("redis", "prometheus_client", "asyncio_throttle")
OPTIONAL_NATIVE_PACKAGES = ("paddlepaddle", "paddleocr", "nodriver", "pyvirtualdisplay")

PRODUCTION_SCAN_DIRS = ("research", "scheduler", "api", "database", "utils", "data_sources", "runtime", "config")
PRODUCTION_ROOT_FILES = (
    "data_manager.py",
    "main.py",
    "instrument_master_governance.py",
    "proxy_patch_bootstrap.py",
)


def _iter_req_names(path: Path) -> list[str]:
    names: list[str] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        names.append(line.lower())
    return names


def _requirement_base_name(spec: str) -> str:
    for sep in ("==", ">=", "<=", "~=", "!=", ">", "<", "["):
        if sep in spec:
            spec = spec.split(sep, 1)[0]
    return spec.strip().lower().replace("_", "-")


@pytest.mark.unit
def test_layered_requirements_and_pyproject_are_clean() -> None:
    req_dir = REPO_ROOT / "requirements"
    files = {role: req_dir / f"{role}.txt" for role in ("core", "ocr", "browser", "dev")}
    for role, path in files.items():
        assert path.is_file(), f"Missing requirements/{role}.txt"

    pyproject_path = REPO_ROOT / "pyproject.toml"
    assert pyproject_path.is_file(), "Missing pyproject.toml"
    pyproject = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))

    project = pyproject["project"]
    core_specs = _iter_req_names(files["core"])
    core_bases = {_requirement_base_name(spec) for spec in core_specs}

    for ghost in GHOST_DIST_NAMES:
        for role, path in files.items():
            raw_lower = path.read_text(encoding="utf-8").lower()
            assert ghost not in raw_lower, f"Ghost dependency {ghost!r} found in requirements/{role}.txt"
        assert ghost not in pyproject_path.read_text(encoding="utf-8").lower(), (
            f"Ghost dependency {ghost!r} found in pyproject.toml"
        )

    for optional_pkg in OPTIONAL_NATIVE_PACKAGES:
        assert optional_pkg not in core_bases, f"{optional_pkg!r} must not be in requirements/core.txt"

    ocr_bases = {_requirement_base_name(s) for s in _iter_req_names(files["ocr"])}
    browser_bases = {_requirement_base_name(s) for s in _iter_req_names(files["browser"])}
    dev_bases = {_requirement_base_name(s) for s in _iter_req_names(files["dev"])}
    assert {"paddlepaddle", "paddleocr", "pdf-inspector"}.issubset(ocr_bases)
    assert {"nodriver", "pyvirtualdisplay"}.issubset(browser_bases)
    assert {"pytest", "pytest-asyncio", "httpx", "mypy", "black", "flake8", "isort"}.issubset(dev_bases)

    pyproject_core_bases = {_requirement_base_name(s) for s in project["dependencies"]}
    assert pyproject_core_bases == core_bases

    opt_deps = project["optional-dependencies"]
    assert {_requirement_base_name(s) for s in opt_deps["ocr"]} == ocr_bases
    assert {_requirement_base_name(s) for s in opt_deps["browser"]} == browser_bases
    assert {_requirement_base_name(s) for s in opt_deps["dev"]} == dev_bases
    assert {_requirement_base_name(s) for s in opt_deps["all"]} == (
        ocr_bases | browser_bases | dev_bases
    )


@pytest.mark.unit
def test_zero_production_imports_of_ghost_dependencies() -> None:
    offenders: list[str] = []
    targets: list[Path] = []
    for directory in PRODUCTION_SCAN_DIRS:
        dir_path = REPO_ROOT / directory
        if dir_path.is_dir():
            targets.extend(
                p for p in dir_path.rglob("*.py") if "__pycache__" not in p.parts
            )
    for root_name in PRODUCTION_ROOT_FILES:
        root_path = REPO_ROOT / root_name
        if root_path.is_file():
            targets.append(root_path)

    for py_file in targets:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if top in GHOST_IMPORT_NAMES:
                        offenders.append(f"{py_file.relative_to(REPO_ROOT)}:{node.lineno}:{alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".", 1)[0]
                if top in GHOST_IMPORT_NAMES:
                    offenders.append(f"{py_file.relative_to(REPO_ROOT)}:{node.lineno}:{node.module}")

    assert not offenders, "Found ghost dependency imports:\n" + "\n".join(offenders)


@pytest.mark.unit
def test_dead_performance_monitoring_removed_and_system_settings_typed() -> None:
    assert not (REPO_ROOT / "utils" / "performance_utils.py").exists()

    log_cfg = json.loads((REPO_ROOT / "config" / "01_log.json").read_text(encoding="utf-8"))
    assert "performance_monitoring" not in log_cfg["logging_config"]

    assert "performance_monitoring" not in LoggingSettings.model_fields
    # Legacy JSON containing the retired key must still validate cleanly (extra="allow").
    legacy_validated = LoggingSettings.model_validate(
        {"level": "INFO", "performance_monitoring": {"enabled": True}}
    )
    assert legacy_validated.level == "INFO"

    assert "performance_monitoring" not in LoggingConfig.__dataclass_fields__
    manager = UnifiedConfigManager(str(REPO_ROOT / "config"))
    loaded_log_cfg = manager.get_logging_config()
    assert not hasattr(loaded_log_cfg, "performance_monitoring")

    sys_settings = SystemSettings()
    assert sys_settings.native_runtime.browser_max_concurrency == 2
    assert sys_settings.native_runtime.pdf_native_max_concurrency == 2
    assert sys_settings.native_runtime.gpu_ocr_max_concurrency == 1
    assert sys_settings.native_runtime.acquire_timeout_seconds == 60.0
    assert sys_settings.native_runtime.default_execution_timeout_seconds == 120.0
    assert sys_settings.native_runtime.graceful_kill_timeout_seconds == 3.0

    assert sys_settings.storage_lifecycle.min_free_space_gb == 10.0
    assert sys_settings.storage_lifecycle.min_free_space_pct == 5.0
    assert sys_settings.storage_lifecycle.wal_warn_mb == 512.0
    assert sys_settings.storage_lifecycle.freelist_warn_ratio == 0.25
    assert sys_settings.storage_lifecycle.checkpoints_ttl_days == 14
    assert sys_settings.storage_lifecycle.runtime_ttl_days == 7
    assert sys_settings.storage_lifecycle.quotebak_scratch_ttl_days == 7
    assert sys_settings.storage_lifecycle.enable_auto_prune is True


@pytest.mark.unit
def test_readonly_config_and_runtime_import_without_optional_native_deps() -> None:
    script = """
import importlib.abc
import sys

BLOCKED = {"paddleocr", "paddlepaddle", "nodriver", "pyvirtualdisplay", "redis", "prometheus_client", "asyncio_throttle"}

class Blocker(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname.split(".", 1)[0] in BLOCKED:
            raise ModuleNotFoundError(f"Blocked optional package: {fullname}")
        return None

sys.meta_path.insert(0, Blocker())
from config.schemas import validate_config_directory
from runtime.bootstrap import RuntimeCapabilities, RuntimeMode
from utils.storage_lifecycle import check_disk_headroom

settings = validate_config_directory("config", env={})
assert settings.system.native_runtime.gpu_ocr_max_concurrency == 1
assert settings.system.storage_lifecycle.min_free_space_gb == 10.0
caps = RuntimeCapabilities.default_for_mode(RuntimeMode.API_READONLY)
assert caps.read_only_storage is True
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, f"stdout={completed.stdout}\nstderr={completed.stderr}"


@pytest.mark.unit
def test_check_disk_headroom_thresholds(tmp_path: Path) -> None:
    Usage = type("Usage", (), {"total": 100 * 1024**3, "used": 80 * 1024**3, "free": 20 * 1024**3})
    with patch("utils.storage_lifecycle.shutil.disk_usage", return_value=Usage()):
        ok_report = check_disk_headroom(tmp_path, min_free_gb=10.0, min_free_pct=5.0)
        assert ok_report.ok is True
        assert ok_report.free_gb == pytest.approx(20.0)
        assert ok_report.free_pct == pytest.approx(20.0)
        assert ok_report.alerts == []

    LowUsage = type("Usage", (), {"total": 100 * 1024**3, "used": 97 * 1024**3, "free": 3 * 1024**3})
    with patch("utils.storage_lifecycle.shutil.disk_usage", return_value=LowUsage()):
        low_report = check_disk_headroom(tmp_path, min_free_gb=10.0, min_free_pct=5.0)
        assert low_report.ok is False
        assert len(low_report.alerts) == 2


@pytest.mark.unit
def test_inspect_sqlite_wal_health_runs_passive_checkpoint_and_never_vacuums(tmp_path: Path) -> None:
    db_path = tmp_path / "sample.db"
    with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT)")
        conn.executemany(
            "INSERT INTO items (payload) VALUES (?)",
            [("x" * 2048,) for _ in range(200)],
        )
        conn.execute("DELETE FROM items WHERE id > 20")
        conn.commit()

    executed_sql: list[str] = []
    real_connect = sqlite3.connect

    class TracingConnection:
        def __init__(self, inner: sqlite3.Connection) -> None:
            self._inner = inner

        def execute(self, sql: str, *args, **kwargs):
            executed_sql.append(sql)
            return self._inner.execute(sql, *args, **kwargs)

        def close(self) -> None:
            self._inner.close()

    def tracing_connect(*args, **kwargs):
        return TracingConnection(real_connect(*args, **kwargs))

    with patch("utils.storage_lifecycle.sqlite3.connect", side_effect=tracing_connect):
        report = inspect_sqlite_wal_health(
            db_path,
            wal_warn_mb=0.0001,
            freelist_warn_ratio=0.10,
            run_passive_checkpoint=True,
        )

    assert report.exists is True
    assert report.journal_mode == "wal"
    assert report.checkpoint_ran is True
    assert report.freelist_count > 0
    assert report.freelist_ratio >= 0.10
    assert any("PRAGMA wal_checkpoint(PASSIVE)" in sql for sql in executed_sql)
    assert not any("VACUUM" in sql.upper() for sql in executed_sql)
    assert any("offline maintenance window" in alert for alert in report.alerts)


@pytest.mark.unit
def test_prune_expired_transient_artifacts_enforces_strict_allowlist_and_denylist(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    bak_root = data_root / "QuoteBak"
    now = 1_800_000_000.0
    old_mtime = now - 30 * 86400.0
    recent_mtime = now - 1 * 86400.0

    def touch_with_mtime(path: Path, content: bytes, mtime: float) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        os.utime(path, (mtime, mtime))
        return path

    # Expired removable transient artifacts
    old_ckpt = touch_with_mtime(data_root / "checkpoints" / "old.ckpt", b"ckpt", old_mtime)
    old_rt_dir = data_root / "runtime" / "stale_task"
    old_rt_file = touch_with_mtime(old_rt_dir / "state.json", b"{}", old_mtime)
    os.utime(old_rt_dir, (old_mtime, old_mtime))
    old_scratch_dir = bak_root / "task_scratch_old"
    old_scratch_file = touch_with_mtime(old_scratch_dir / "tmp.bin", b"1234", old_mtime)
    os.utime(old_scratch_dir, (old_mtime, old_mtime))

    # Recent transient artifacts (MUST survive)
    fresh_ckpt = touch_with_mtime(data_root / "checkpoints" / "fresh.ckpt", b"fresh", recent_mtime)
    fresh_rt = touch_with_mtime(data_root / "runtime" / "fresh.json", b"{}", recent_mtime)

    # Protected authoritative assets with VERY OLD mtimes (MUST survive 100%)
    main_db = touch_with_mtime(data_root / "quotes.db", b"sqlite", old_mtime)
    read_index = touch_with_mtime(data_root / "company_profile_read_index.sqlite3", b"idx", old_mtime)
    stray_db_in_ckpt = touch_with_mtime(data_root / "checkpoints" / "backup.db", b"db", old_mtime)
    stray_wal_in_rt = touch_with_mtime(data_root / "runtime" / "live.db-wal", b"wal", old_mtime)
    v3_json = touch_with_mtime(data_root / "research" / "company_profile" / "v3" / "000001.json", b"{}", old_mtime)
    official_pdf = touch_with_mtime(data_root / "filings" / "annual_reports" / "000001_2024.pdf", b"%PDF", old_mtime)
    cache_file = touch_with_mtime(bak_root / "cache" / "entry.bin", b"cache", old_mtime)
    dotcache_file = touch_with_mtime(bak_root / ".cache" / "entry.bin", b"dotcache", old_mtime)
    log_file = touch_with_mtime(bak_root / "logs" / "run.log", b"log", old_mtime)

    # Escaping symlink inside allowlisted dir pointing at protected PDF (MUST survive)
    escaping_link = data_root / "checkpoints" / "pdf_escape.link"
    escaping_link.symlink_to(official_pdf)
    if os.utime in os.supports_follow_symlinks:
        os.utime(escaping_link, (old_mtime, old_mtime), follow_symlinks=False)

    report = prune_expired_transient_artifacts(
        data_root,
        quotebak_root=bak_root,
        checkpoints_ttl_days=14,
        runtime_ttl_days=7,
        quotebak_scratch_ttl_days=7,
        dry_run=False,
        now=now,
    )

    assert not report.errors
    assert not old_ckpt.exists()
    assert not old_rt_file.exists()
    assert not old_rt_dir.exists()
    assert not old_scratch_file.exists()
    assert not old_scratch_dir.exists()

    for survivor in (
        fresh_ckpt,
        fresh_rt,
        main_db,
        read_index,
        stray_db_in_ckpt,
        stray_wal_in_rt,
        v3_json,
        official_pdf,
        cache_file,
        dotcache_file,
        log_file,
        escaping_link,
    ):
        assert survivor.exists(), f"Protected/recent artifact was deleted: {survivor}"


@pytest.mark.unit
def test_run_storage_lifecycle_check_invokes_alert_callback_and_serializes(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()
    db_path = data_root / "test.db"
    with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE t (x INT)")
        conn.commit()

    received: list = []
    LowUsage = type("Usage", (), {"total": 100 * 1024**3, "used": 98 * 1024**3, "free": 2 * 1024**3})
    with patch("utils.storage_lifecycle.shutil.disk_usage", return_value=LowUsage()):
        report = run_storage_lifecycle_check(
            data_root,
            [db_path],
            dry_run=True,
            settings=SystemSettings().storage_lifecycle,
            alert_callback=received.append,
        )

    assert report.ok is False
    assert len(received) == 1
    payload = report.to_dict()
    json.dumps(payload)  # Must be JSON-serializable
    assert payload["ok"] is False
    assert payload["disk_headroom"]["ok"] is False


@pytest.mark.unit
def test_prune_skips_nfs_placeholders_and_active_browser_profiles(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    bak_root = data_root / "QuoteBak"
    now = 1_800_000_000.0
    old_mtime = now - 30 * 86400.0

    def touch_old(path: Path, content: bytes = b"x") -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        os.utime(path, (old_mtime, old_mtime))
        return path

    # NFS silly-rename placeholder inside an otherwise expired scratch dir
    nfs_dir = bak_root / "nfs_holder"
    nfs_file = touch_old(nfs_dir / ".nfs000000000000abcd00000001")
    expired_sibling = touch_old(nfs_dir / "old.tmp")
    os.utime(nfs_dir, (old_mtime, old_mtime))

    # Active Chrome profile dir referenced via symlink alias
    active_profile = bak_root / "uc_cninfo_live"
    profile_nested = touch_old(active_profile / "Default" / "Cache" / "blob")
    os.utime(active_profile / "Default" / "Cache", (old_mtime, old_mtime))
    os.utime(active_profile / "Default", (old_mtime, old_mtime))
    os.utime(active_profile, (old_mtime, old_mtime))
    profile_alias = tmp_path / "uc_cninfo_alias"
    profile_alias.symlink_to(active_profile)

    # Inactive expired profile dir (MUST be removed)
    stale_profile = bak_root / "uc_cninfo_stale"
    stale_file = touch_old(stale_profile / "old.bin")
    os.utime(stale_profile, (old_mtime, old_mtime))

    report = prune_expired_transient_artifacts(
        data_root,
        quotebak_root=bak_root,
        quotebak_scratch_ttl_days=7,
        dry_run=False,
        now=now,
        active_profile_dirs=[profile_alias],
    )

    assert not report.errors
    assert nfs_file.exists()
    assert nfs_dir.exists()
    assert not expired_sibling.exists()
    assert profile_nested.exists()
    assert active_profile.exists()
    assert not stale_file.exists()
    assert not stale_profile.exists()
    assert str(nfs_file) in report.skipped_protected
    assert str(active_profile) in report.skipped_protected


@pytest.mark.unit
def test_prune_respect_ctime_protects_backdated_mtime_and_ignores_enoent(tmp_path: Path) -> None:
    import time as time_mod

    data_root = tmp_path / "data"
    bak_root = data_root / "QuoteBak"
    old_mtime = time_mod.time() - 30 * 86400.0

    # Newly written file whose mtime is backdated (like ZIP/CRX extraction):
    # ctime is "now", so respect_ctime=True must retain it while False deletes it.
    extracted = bak_root / "crx_extract" / "manifest.json"
    extracted.parent.mkdir(parents=True, exist_ok=True)
    extracted.write_bytes(b"{}")
    os.utime(extracted, (old_mtime, old_mtime))

    kept_report = prune_expired_transient_artifacts(
        data_root,
        quotebak_root=bak_root,
        quotebak_scratch_ttl_days=7,
        dry_run=False,
        now=None,
        respect_ctime=True,
        active_profile_dirs=[],
    )
    assert not kept_report.errors
    assert extracted.exists()

    removed_report = prune_expired_transient_artifacts(
        data_root,
        quotebak_root=bak_root,
        quotebak_scratch_ttl_days=7,
        dry_run=False,
        now=None,
        respect_ctime=False,
        active_profile_dirs=[],
    )
    assert not removed_report.errors
    assert not extracted.exists()

    # Concurrent FileNotFoundError during unlink must not surface as an alert error.
    race_file = bak_root / "race.tmp"
    race_file.parent.mkdir(parents=True, exist_ok=True)
    race_file.write_bytes(b"tmp")
    os.utime(race_file, (old_mtime, old_mtime))
    real_unlink = Path.unlink

    def vanished_unlink(self: Path, missing_ok: bool = False) -> None:
        if self == race_file:
            raise FileNotFoundError(str(self))
        real_unlink(self, missing_ok=missing_ok)

    with patch.object(Path, "unlink", vanished_unlink):
        race_report = prune_expired_transient_artifacts(
            data_root,
            quotebak_root=bak_root,
            quotebak_scratch_ttl_days=7,
            dry_run=False,
            now=None,
            respect_ctime=False,
            active_profile_dirs=[],
        )
    assert not race_report.errors
    assert str(race_file) not in race_report.deleted_paths
