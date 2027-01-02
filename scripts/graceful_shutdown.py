#!/usr/bin/env python3
"""
Quote System 优雅关闭脚本
用于 systemd 服务的 ExecStop 指令

仅使用 Python 标准库，避免在高磁盘 I/O 下拉起日志系统、配置加载和重型依赖。
"""

import argparse
import fcntl
import json
import os
from pathlib import Path
import signal
import sys
import time

DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_GRACE_TIMEOUT = 22.0
DEFAULT_KILL_TIMEOUT = 3.0
DEFAULT_POLL_INTERVAL = 0.2
DEFAULT_PID_FILE = "log/process.pid"
DEFAULT_LOCK_FILE = "log/process.lock"
SYS_CONFIG_REL_PATH = Path("config/00_sys.json")


def _log(message: str) -> None:
    """输出实时刷新日志，便于 systemd journal 捕获。"""
    print(message, flush=True)


def _derive_lock_path(pid_file: str) -> str:
    """与 ProcessManager._derive_lock_path 保持一致的角色锁路径推导规则。"""
    return str(Path(pid_file).with_suffix(".lock"))


def _resolve_path(project_root: Path, raw_path: str) -> Path:
    """将配置中的相对路径解析到项目根目录下。"""
    path = Path(raw_path)
    return path if path.is_absolute() else (project_root / path)


def load_lifecycle_targets(project_root: Path) -> list[tuple[str, Path, Path]]:
    """从 config/00_sys.json 读取并展开 (label, pid_file, lock_file) 目标列表。"""
    config_path = project_root / SYS_CONFIG_REL_PATH
    sys_config: dict = {}
    if config_path.exists():
        with config_path.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        if not isinstance(payload, dict):
            raise ValueError(f"Invalid config root in {config_path}: expected JSON object")
        raw_sys = payload.get("sys_config", {})
        if not isinstance(raw_sys, dict):
            raise ValueError(f"Invalid sys_config in {config_path}: expected JSON object")
        sys_config = raw_sys

    main_pid = str(sys_config.get("pid_file") or DEFAULT_PID_FILE)
    main_lock = str(sys_config.get("lock_file") or DEFAULT_LOCK_FILE)
    persistent_raw = sys_config.get("persistent_pids") or {}
    if not isinstance(persistent_raw, dict):
        raise ValueError(f"Invalid persistent_pids in {config_path}: expected JSON object")

    targets: list[tuple[str, Path, Path]] = [
        ("main", _resolve_path(project_root, main_pid), _resolve_path(project_root, main_lock))
    ]
    for role, role_pid in persistent_raw.items():
        if not role_pid:
            continue
        role_pid_str = str(role_pid)
        role_lock_str = _derive_lock_path(role_pid_str)
        targets.append(
            (str(role), _resolve_path(project_root, role_pid_str), _resolve_path(project_root, role_lock_str))
        )
    return targets


def _read_pid_file(pid_file: Path) -> int | None:
    """读取 PID 文件首行的整数 PID。"""
    try:
        if not pid_file.exists():
            return None
        lines = [line.strip() for line in pid_file.read_text(encoding="utf-8").splitlines() if line.strip()]
        if not lines:
            return None
        return int(lines[0])
    except (OSError, ValueError):
        return None


def _read_lock_pid(lock_file: Path) -> int | None:
    """读取锁文件中的整数 PID。"""
    try:
        if not lock_file.exists():
            return None
        content = lock_file.read_text(encoding="utf-8").strip()
        return int(content) if content else None
    except (OSError, ValueError):
        return None


def is_protected_pid(pid: int) -> bool:
    """拒绝向 init/kernel、自身或父进程发送信号。"""
    return pid <= 1 or pid == os.getpid() or pid == os.getppid()


def is_process_running(pid: int) -> bool:
    """检查进程是否仍在运行，将 Linux 僵尸进程 (Z) 视为已退出。"""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    except OSError:
        return False

    stat_path = Path(f"/proc/{pid}/stat")
    if Path("/proc").is_dir():
        try:
            stat_text = stat_path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return False
        except OSError:
            return True
        rparen = stat_text.rfind(")")
        if rparen != -1:
            fields = stat_text[rparen + 1 :].split()
            if fields and fields[0] in {"Z", "X", "x"}:
                return False
    return True


def is_quote_process(pid: int) -> bool:
    """在 Linux /proc/<pid>/cmdline 可读时校验目标进程确为 Quote 服务进程。"""
    if not Path("/proc").is_dir():
        return True
    cmdline_path = Path(f"/proc/{pid}/cmdline")
    try:
        raw = cmdline_path.read_bytes()
    except FileNotFoundError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True

    args = [part.decode("utf-8", errors="replace") for part in raw.split(b"\x00") if part]
    if not args:
        return False
    cmdline_text = " ".join(args)
    if "graceful_shutdown.py" in cmdline_text:
        return False
    return "main.py" in cmdline_text or "uvicorn" in cmdline_text


def _wait_for_exit(pids: set[int], timeout: float, poll_interval: float) -> set[int]:
    """轮询等待指定 PID 集合全部退出，返回超时后仍存活的 PID 集合。"""
    remaining = {pid for pid in pids if is_process_running(pid)}
    if not remaining:
        return set()

    deadline = time.monotonic() + max(0.0, timeout)
    while remaining:
        wait_left = deadline - time.monotonic()
        if wait_left <= 0:
            break
        time.sleep(min(poll_interval, wait_left))
        remaining = {pid for pid in remaining if is_process_running(pid)}
    return remaining


def _remove_stale_pid_file(pid_file: Path, skipped_pids: set[int]) -> bool:
    """仅在 PID 文件记录的进程已退出时删除该文件。"""
    if not pid_file.exists():
        return False
    pid = _read_pid_file(pid_file)
    if pid is None:
        return False
    if pid in skipped_pids or is_process_running(pid):
        return False
    try:
        pid_file.unlink()
        _log(f"已清理陈旧 PID 文件: {pid_file}")
        return True
    except FileNotFoundError:
        return False
    except OSError as e:
        _log(f"清理 PID 文件失败 ({pid_file}): {e}")
        return False


def _remove_stale_lock_file(lock_file: Path, skipped_pids: set[int], *, paired_pid_skipped: bool) -> bool:
    """仅在锁文件未被活跃进程持有时安全删除。"""
    if not lock_file.exists():
        return False

    lock_pid = _read_lock_pid(lock_file)
    if lock_pid is not None:
        if lock_pid in skipped_pids or is_process_running(lock_pid):
            return False
    elif paired_pid_skipped:
        return False

    fd = None
    try:
        fd = open(lock_file, "r", encoding="utf-8")
        fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        # 持锁后再次核对 PID，防止与刚启动并写入的新进程发生竞争
        rechecked_pid = _read_lock_pid(lock_file)
        if rechecked_pid is not None and (rechecked_pid in skipped_pids or is_process_running(rechecked_pid)):
            return False
        lock_file.unlink()
        _log(f"已清理陈旧锁文件: {lock_file}")
        return True
    except FileNotFoundError:
        return False
    except BlockingIOError:
        _log(f"锁文件仍被活跃进程持有，跳过清理: {lock_file}")
        return False
    except OSError as e:
        _log(f"无法清理锁文件 ({lock_file}): {e}")
        return False
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                fd.close()
            except OSError:
                pass


def graceful_shutdown(
    project_root: Path | str | None = None,
    *,
    grace_timeout: float = DEFAULT_GRACE_TIMEOUT,
    kill_timeout: float = DEFAULT_KILL_TIMEOUT,
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    process_verifier=None,
) -> int:
    """优雅关闭 Quote System 服务进程并返回幂等退出码。"""
    if grace_timeout < 0:
        raise ValueError("grace_timeout must be >= 0")
    if kill_timeout < 0:
        raise ValueError("kill_timeout must be >= 0")
    if poll_interval <= 0:
        raise ValueError("poll_interval must be > 0")

    root = Path(project_root).resolve() if project_root is not None else DEFAULT_PROJECT_ROOT
    verifier = process_verifier if process_verifier is not None else is_quote_process

    try:
        _log("开始优雅关闭 Quote System...")
        targets = load_lifecycle_targets(root)

        pid_labels: dict[int, list[str]] = {}
        skipped_pids: set[int] = set()
        skipped_pid_files: set[Path] = set()

        for label, pid_file, _lock_file in targets:
            pid = _read_pid_file(pid_file)
            if pid is None:
                continue
            if pid <= 0:
                _log(f"跳过非法 PID {pid} ({label}: {pid_file})")
                continue
            if is_protected_pid(pid):
                _log(f"拒绝向受保护进程 PID {pid} 发送信号 ({label}: {pid_file})")
                skipped_pids.add(pid)
                skipped_pid_files.add(pid_file)
                continue
            if not is_process_running(pid):
                continue
            if not verifier(pid):
                _log(f"PID {pid} ({label}) 身份校验未通过（疑似 PID 复用或非 Quote 进程），跳过发信号")
                skipped_pids.add(pid)
                skipped_pid_files.add(pid_file)
                continue
            labels = pid_labels.setdefault(pid, [])
            if label not in labels:
                labels.append(label)

        pending_pids: set[int] = set()
        signaled_count = 0
        for pid, labels in pid_labels.items():
            label_text = ",".join(labels)
            try:
                os.kill(pid, signal.SIGTERM)
                _log(f"已发送 SIGTERM 到进程 {pid} ({label_text})")
                pending_pids.add(pid)
                signaled_count += 1
            except ProcessLookupError:
                _log(f"进程 {pid} ({label_text}) 在发送 SIGTERM 前已退出")
            except OSError as e:
                _log(f"无法向进程 {pid} ({label_text}) 发送 SIGTERM: {e}")
                if is_process_running(pid):
                    pending_pids.add(pid)

        still_alive = _wait_for_exit(pending_pids, grace_timeout, poll_interval)
        if still_alive:
            _log(f"优雅关闭超时 ({grace_timeout:.1f}s)，向残留进程升级发送 SIGKILL: {sorted(still_alive)}")
            kill_targets: set[int] = set()
            for pid in sorted(still_alive):
                label_text = ",".join(pid_labels.get(pid, ["unknown"]))
                try:
                    os.kill(pid, signal.SIGKILL)
                    _log(f"已发送 SIGKILL 到进程 {pid} ({label_text})")
                    kill_targets.add(pid)
                except ProcessLookupError:
                    _log(f"进程 {pid} ({label_text}) 在发送 SIGKILL 前已退出")
                except OSError as e:
                    _log(f"无法向进程 {pid} ({label_text}) 发送 SIGKILL: {e}")
                    if is_process_running(pid):
                        kill_targets.add(pid)
            still_alive = _wait_for_exit(kill_targets, kill_timeout, poll_interval)

        cleaned_files: set[Path] = set()
        for _label, pid_file, lock_file in targets:
            if pid_file not in cleaned_files:
                cleaned_files.add(pid_file)
                _remove_stale_pid_file(pid_file, skipped_pids)
            if lock_file not in cleaned_files:
                cleaned_files.add(lock_file)
                _remove_stale_lock_file(
                    lock_file,
                    skipped_pids,
                    paired_pid_skipped=(pid_file in skipped_pid_files),
                )

        if still_alive:
            _log(f"强制终止后仍有进程存活: {sorted(still_alive)}")
            return 1

        _log(f"Quote System 已关闭，处理了 {signaled_count} 个进程")
        return 0
    except Exception as e:
        _log(f"关闭过程中发生致命错误: {e}")
        return 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Quote System 优雅关闭脚本")
    parser.add_argument(
        "--project-root",
        type=Path,
        default=DEFAULT_PROJECT_ROOT,
        help="项目根目录路径（默认由脚本位置推导）",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_GRACE_TIMEOUT,
        help=f"优雅退出等待超时秒数（默认 {DEFAULT_GRACE_TIMEOUT}）",
    )
    parser.add_argument(
        "--kill-timeout",
        type=float,
        default=DEFAULT_KILL_TIMEOUT,
        help=f"SIGKILL 后等待回收超时秒数（默认 {DEFAULT_KILL_TIMEOUT}）",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=DEFAULT_POLL_INTERVAL,
        help=f"进程退出轮询间隔秒数（默认 {DEFAULT_POLL_INTERVAL}）",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        return graceful_shutdown(
            project_root=args.project_root,
            grace_timeout=args.timeout,
            kill_timeout=args.kill_timeout,
            poll_interval=args.poll_interval,
        )
    except ValueError as e:
        _log(f"参数错误: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
