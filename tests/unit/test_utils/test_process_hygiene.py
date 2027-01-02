"""Tests for utils.process_hygiene orphan browser-process sweeping."""

import types

from utils.process_hygiene import (
    PROFILE_DIR_PREFIX,
    classify_orphan_processes,
    collect_active_browser_profile_dirs,
    stale_profile_dirs,
    sweep_orphan_browser_artifacts,
)


def _row(pid, ppid, name, status="sleeping", rss_bytes=0):
    return {
        "pid": pid,
        "ppid": ppid,
        "name": name,
        "status": status,
        "rss_bytes": rss_bytes,
    }


def test_classify_separates_orphans_from_live_sessions():
    rows = [
        _row(11, 1, "chrome", rss_bytes=100 * 1024 * 1024),
        _row(12, 1, "chrome_crashpad_handler"),
        _row(13, 500, "chrome"),
        _row(14, 500, "Xvfb"),
        _row(15, 1, "python"),
        _row(16, 1, "chrome", status="zombie"),
    ]
    result = classify_orphan_processes(rows)
    assert [row["pid"] for row in result["orphans"]] == [11, 12]
    assert result["live_target_count"] == 2
    assert result["live_by_parent"] == {"500": 2}
    assert result["rss_freed_bytes"] == 100 * 1024 * 1024


def test_classify_ignores_non_target_processes():
    rows = [_row(21, 1, "python3"), _row(22, 1, "node"), _row(23, 900, "chromium")]
    result = classify_orphan_processes(rows)
    assert result["orphans"] == []
    assert result["live_target_count"] == 1


def test_stale_profile_dirs_requires_exact_token_reference():
    referenced = {
        "--user-data-dir=/tmp/uc_dce_abc",
        "--user-data-dir=/tmp/uc_keep",
    }
    stale = stale_profile_dirs(
        ["/tmp/uc_dce_abc", "/tmp/uc_dce_abcd", "/tmp/uc_old"],
        referenced,
    )
    assert stale == ["/tmp/uc_dce_abcd", "/tmp/uc_old"]


def test_sweep_kills_orphans_and_removes_stale_dirs(monkeypatch, tmp_path):
    class FakeProc:
        def __init__(self, pid, kill_should_fail=False):
            self.pid = pid
            self.terminated = False
            self.killed = False
            self._running = not kill_should_fail

        def terminate(self):
            self.terminated = True

        def is_running(self):
            return self._running

        def kill(self):
            self.killed = True
            self._running = False

    orphan = FakeProc(31)
    live = FakeProc(32)
    keep_dir = tmp_path / f"{PROFILE_DIR_PREFIX}keep"
    stale_dir = tmp_path / f"{PROFILE_DIR_PREFIX}stale"
    keep_dir.mkdir()
    stale_dir.mkdir()

    def fake_process_iter(attrs=None):
        def make(pid, ppid, name, proc):
            memory = types.SimpleNamespace(rss=50 * 1024 * 1024)
            info = {
                "pid": pid,
                "ppid": ppid,
                "name": name,
                "status": "sleeping",
                "memory_info": memory,
                "cmdline": ["chrome", f"--user-data-dir={keep_dir}"],
            }
            proc.info = info
            return proc

        return [
            make(31, 1, "chrome", orphan),
            make(32, 900, "chrome", live),
        ]

    def fake_wait_procs(procs, timeout=None):
        return [], procs

    monkeypatch.setattr("utils.process_hygiene.psutil.process_iter", fake_process_iter)
    monkeypatch.setattr("utils.process_hygiene.psutil.wait_procs", fake_wait_procs)
    monkeypatch.setattr("utils.process_hygiene.tempfile.gettempdir", lambda: str(tmp_path))
    monkeypatch.setattr(
        "utils.native_runtime_supervisor._resolve_quote_bak_dir",
        lambda: tmp_path / "isolated_quotebak_absent",
    )

    result = sweep_orphan_browser_artifacts()

    assert result["orphans_killed"] == 1
    assert result["live_target_count"] == 1
    assert result["stale_profile_dirs_removed"] == 1
    assert keep_dir.exists()
    assert not stale_dir.exists()
    assert orphan.terminated
    assert not live.terminated


def test_collect_active_browser_profile_dirs_handles_both_forms_and_symlinks(tmp_path):
    real_dir = tmp_path / f"{PROFILE_DIR_PREFIX}real_a"
    real_dir.mkdir()
    alias_dir = tmp_path / f"{PROFILE_DIR_PREFIX}alias_a"
    alias_dir.symlink_to(real_dir)
    space_dir = tmp_path / f"{PROFILE_DIR_PREFIX}space_b"
    space_dir.mkdir()

    active = collect_active_browser_profile_dirs(
        [
            ["chrome", f"--user-data-dir={alias_dir}", "--no-sandbox"],
            ["chrome", "--user-data-dir", str(space_dir), "--disable-gpu"],
        ]
    )
    assert real_dir.resolve() in active
    assert space_dir.resolve() in active


def test_sweep_scans_tempdir_and_quotebak_dedupes_and_protects_space_arg(monkeypatch, tmp_path):
    temp_root = tmp_path / "temp_root"
    bak_root = tmp_path / "quotebak_root"
    temp_root.mkdir()
    bak_root.mkdir()
    bak_alias = tmp_path / "quotebak_alias"
    bak_alias.symlink_to(bak_root)

    stale_in_temp = temp_root / f"{PROFILE_DIR_PREFIX}stale_temp"
    stale_in_bak = bak_root / f"{PROFILE_DIR_PREFIX}stale_bak"
    active_space_bak = bak_root / f"{PROFILE_DIR_PREFIX}active_space"
    active_alias_bak = bak_root / f"{PROFILE_DIR_PREFIX}active_alias"
    for d in (stale_in_temp, stale_in_bak, active_space_bak, active_alias_bak):
        d.mkdir()
    alias_profile = tmp_path / f"{PROFILE_DIR_PREFIX}alias_ptr"
    alias_profile.symlink_to(active_alias_bak)

    class FakeProc:
        def __init__(self, pid, cmdline):
            self.pid = pid
            self.info = {
                "pid": pid,
                "ppid": 900,
                "name": "chrome",
                "status": "sleeping",
                "memory_info": types.SimpleNamespace(rss=10 * 1024 * 1024),
                "cmdline": cmdline,
            }

    def fake_process_iter(attrs=None):
        return [
            FakeProc(41, ["chrome", "--user-data-dir", str(active_space_bak)]),
            FakeProc(42, ["chrome", f"--user-data-dir={alias_profile}"]),
        ]

    monkeypatch.setattr("utils.process_hygiene.psutil.process_iter", fake_process_iter)
    monkeypatch.setattr("utils.process_hygiene.psutil.wait_procs", lambda procs, timeout=None: ([], []))
    monkeypatch.setattr("utils.process_hygiene.tempfile.gettempdir", lambda: str(temp_root))
    monkeypatch.setattr(
        "utils.native_runtime_supervisor._resolve_quote_bak_dir",
        lambda: bak_root,
    )

    result = sweep_orphan_browser_artifacts()

    assert result["stale_profile_dirs_removed"] == 2
    assert not stale_in_temp.exists()
    assert not stale_in_bak.exists()
    assert active_space_bak.exists()
    assert active_alias_bak.exists()

    # Passing duplicate roots (real + symlink) must not double-count or fail.
    second_stale = bak_root / f"{PROFILE_DIR_PREFIX}stale_once"
    second_stale.mkdir()
    dedup_result = sweep_orphan_browser_artifacts(profile_roots=[bak_root, bak_alias])
    assert dedup_result["stale_profile_dirs_removed"] == 1
    assert not second_stale.exists()
