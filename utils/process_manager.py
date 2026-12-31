"""
进程管理器
处理单实例检查、单/双进程拓扑 PID 与锁文件隔离管理
"""

import fcntl
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from utils import scheduler_logger


class ProcessManager:
    """进程管理器 - 支持 single-process (full) 与 dual-process (api_server + scheduler) 锁隔离"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """初始化进程管理器"""
        self.config = config or {}
        self.pid_file = str(self.config.get('pid_file', 'log/process.pid'))
        self.lock_file = str(self.config.get('lock_file', 'log/process.lock'))
        self.single_instance = self.config.get('single_instance', True)
        self.cleanup_on_startup = self.config.get('cleanup_on_startup', True)
        self.persistent_pids: Dict[str, str] = {
            str(k): str(v) for k, v in (self.config.get('persistent_pids') or {}).items()
        }
        self._lock_fds: Dict[str, Any] = {}

        # 确保所有 PID / 锁文件父目录存在
        for path in (
            self.pid_file,
            self.lock_file,
            *self.persistent_pids.values(),
            *(self._derive_lock_path(p) for p in self.persistent_pids.values()),
        ):
            Path(path).parent.mkdir(parents=True, exist_ok=True)

        scheduler_logger.info(
            f"[ProcessManager] Initialized with config: single_instance={self.single_instance}"
        )

    @staticmethod
    def _derive_lock_path(pid_file: str) -> str:
        """根据角色 PID 文件推导独立的锁文件路径"""
        return str(Path(pid_file).with_suffix('.lock'))

    def _resolve_role_files(self, service_name: str) -> Tuple[str, str, bool]:
        """返回 (pid_file, lock_file, is_dual_role)"""
        if service_name in self.persistent_pids:
            pid_file = self.persistent_pids[service_name]
            return pid_file, self._derive_lock_path(pid_file), True
        return self.pid_file, self.lock_file, False

    def _conflict_targets(self, service_name: str) -> List[Tuple[str, str, str]]:
        """返回必须互斥检查的 (label, pid_file, lock_file) 列表"""
        pid_file, lock_file, is_dual_role = self._resolve_role_files(service_name)
        targets: List[Tuple[str, str, str]] = [(service_name, pid_file, lock_file)]
        if is_dual_role:
            # 双进程角色（api_server / scheduler）彼此不冲突，但与单进程 full 互斥
            targets.append(("QuoteSystem", self.pid_file, self.lock_file))
        else:
            # 单进程 full (QuoteSystem) 与所有双进程角色互斥，避免双调度器
            for role, role_pid in self.persistent_pids.items():
                targets.append((role, role_pid, self._derive_lock_path(role_pid)))
        return targets

    def _write_pid(self, pid_file: str, service_name: Optional[str] = None) -> None:
        """写入 PID 文件"""
        try:
            with open(pid_file, 'w', encoding='utf-8') as f:
                f.write(f"{os.getpid()}\n")
                f.write(f"{service_name or 'QuoteSystem'}\n")
                f.write(f"{time.time()}\n")
            scheduler_logger.debug(f"[ProcessManager] PID {os.getpid()} written to {pid_file}")
        except OSError as e:
            scheduler_logger.error(f"[ProcessManager] Failed to write PID to {pid_file}: {e}")

    def _read_pid(self, pid_file: str) -> Optional[Dict[str, Any]]:
        """读取 PID 文件"""
        try:
            if not os.path.exists(pid_file):
                return None

            with open(pid_file, 'r', encoding='utf-8') as f:
                lines = [line.strip() for line in f.read().strip().splitlines() if line.strip()]
            if not lines:
                return None
            if len(lines) >= 3:
                return {
                    'pid': int(lines[0]),
                    'service': lines[1],
                    'timestamp': float(lines[2]),
                }
            return {
                'pid': int(lines[0]),
                'service': lines[1] if len(lines) >= 2 else 'unknown',
                'timestamp': time.time(),
            }
        except (OSError, ValueError) as e:
            scheduler_logger.error(f"[ProcessManager] Failed to read PID from {pid_file}: {e}")
            return None

    def _read_lock_pid(self, lock_file: str) -> Optional[int]:
        """读取锁文件中的 PID"""
        try:
            if not os.path.exists(lock_file):
                return None
            with open(lock_file, 'r', encoding='utf-8') as f:
                content = f.read().strip()
            return int(content) if content else None
        except (OSError, ValueError):
            return None

    def _is_process_running(self, pid: int) -> bool:
        """检查进程是否仍在运行"""
        if pid <= 0:
            return False
        try:
            os.kill(pid, 0)
            return True
        except PermissionError:
            return True
        except OSError:
            return False

    def _is_lock_file_locked(self, lock_file: str) -> bool:
        """检测指定锁文件是否被活跃进程持有；若为陈旧锁文件则自动清理"""
        if not os.path.exists(lock_file):
            return False

        lock_pid = self._read_lock_pid(lock_file)
        if lock_pid is not None:
            if self._is_process_running(lock_pid):
                return True
            try:
                os.remove(lock_file)
                scheduler_logger.info(f"[ProcessManager] Cleaned up stale lock file: {lock_file}")
            except OSError as e:
                scheduler_logger.warning(f"[ProcessManager] Failed to remove stale lock {lock_file}: {e}")
            return False

        # 内容为空或损坏时，通过非阻塞 flock 判断是否正被其他进程持有
        try:
            with open(lock_file, 'a+', encoding='utf-8') as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            if self.cleanup_on_startup:
                try:
                    os.remove(lock_file)
                    scheduler_logger.info(f"[ProcessManager] Cleaned up corrupted lock file: {lock_file}")
                except OSError:
                    pass
            return False
        except OSError:
            return True

    def _is_locked(self, lock_file: Optional[str] = None) -> bool:
        """检查锁文件状态（默认检查主锁文件）"""
        return self._is_lock_file_locked(lock_file or self.lock_file)

    def _cleanup_old_pids(self) -> None:
        """清理无效的 PID 文件与陈旧锁文件"""
        if not self.cleanup_on_startup:
            return

        pid_files = [self.pid_file, *self.persistent_pids.values()]
        cleaned_count = 0

        for pid_file in pid_files:
            pid_info = self._read_pid(pid_file)
            if pid_info and not self._is_process_running(pid_info['pid']):
                try:
                    os.remove(pid_file)
                    cleaned_count += 1
                    scheduler_logger.info(f"[ProcessManager] Cleaned up stale PID file: {pid_file}")
                except OSError as e:
                    scheduler_logger.error(f"[ProcessManager] Failed to remove stale PID file {pid_file}: {e}")

        for lock_file in (self.lock_file, *(self._derive_lock_path(p) for p in self.persistent_pids.values())):
            self._is_lock_file_locked(lock_file)

        if cleaned_count > 0:
            scheduler_logger.info(f"[ProcessManager] Cleaned up {cleaned_count} stale PID files")

    def check_single_instance(self, service_name: str = "QuoteSystem") -> bool:
        """检查单实例与拓扑互斥规则；允许 api_server + scheduler 并存"""
        if not self.single_instance:
            return True

        self._cleanup_old_pids()

        for label, target_pid_file, target_lock_file in self._conflict_targets(service_name):
            if self._is_lock_file_locked(target_lock_file):
                scheduler_logger.warning(
                    f"[ProcessManager] Conflict for {service_name}: {label} lock active ({target_lock_file})"
                )
                return False

            pid_info = self._read_pid(target_pid_file)
            if pid_info and self._is_process_running(pid_info['pid']):
                scheduler_logger.warning(
                    f"[ProcessManager] Conflict for {service_name}: {label} is already running "
                    f"(PID: {pid_info['pid']}, file: {target_pid_file})"
                )
                return False

        pid_file, lock_file, _ = self._resolve_role_files(service_name)
        if not self._acquire_lock(lock_file):
            scheduler_logger.warning(
                f"[ProcessManager] Failed to acquire lock {lock_file} for {service_name}"
            )
            return False

        self._write_pid(pid_file, service_name)
        scheduler_logger.info(
            f"[ProcessManager] {service_name} started with PID {os.getpid()} "
            f"(pid={pid_file}, lock={lock_file})"
        )
        return True

    def _acquire_lock(self, lock_file: Optional[str] = None) -> bool:
        """获取并持有指定文件锁（使用 a+ 避免在加锁前截断现有锁文件）"""
        target_lock = lock_file or self.lock_file
        if target_lock in self._lock_fds:
            return True
        fd = None
        try:
            Path(target_lock).parent.mkdir(parents=True, exist_ok=True)
            fd = open(target_lock, 'a+', encoding='utf-8')
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fd.seek(0)
            fd.truncate()
            fd.write(f"{os.getpid()}\n")
            fd.flush()
            self._lock_fds[target_lock] = fd
            scheduler_logger.debug(
                f"[ProcessManager] Lock acquired ({target_lock}) for PID {os.getpid()}"
            )
            return True
        except OSError:
            if fd is not None:
                try:
                    fd.close()
                except OSError:
                    pass
            return False

    def _release_lock(self, lock_file: Optional[str] = None) -> None:
        """释放并清理指定锁文件（仅在当前进程持有时删除）"""
        target_lock = lock_file or self.lock_file
        held_fd = self._lock_fds.pop(target_lock, None)
        if held_fd is not None:
            try:
                fcntl.flock(held_fd.fileno(), fcntl.LOCK_UN)
            except OSError as e:
                scheduler_logger.error(f"[ProcessManager] Error unlocking {target_lock}: {e}")
            finally:
                try:
                    held_fd.close()
                except OSError:
                    pass
            try:
                if os.path.exists(target_lock):
                    os.remove(target_lock)
                    scheduler_logger.debug(f"[ProcessManager] Lock released: {target_lock}")
            except OSError as e:
                scheduler_logger.error(f"[ProcessManager] Error removing lock {target_lock}: {e}")
            return

        lock_pid = self._read_lock_pid(target_lock)
        if lock_pid == os.getpid() and os.path.exists(target_lock):
            try:
                os.remove(target_lock)
                scheduler_logger.debug(f"[ProcessManager] Lock removed by owner PID: {target_lock}")
            except OSError as e:
                scheduler_logger.error(f"[ProcessManager] Error removing lock {target_lock}: {e}")

    def _remove_pid_if_owned(self, pid_file: str, *, force: bool = False) -> None:
        if not os.path.exists(pid_file):
            return
        if not force:
            pid_info = self._read_pid(pid_file)
            if pid_info and pid_info['pid'] != os.getpid():
                return
        try:
            os.remove(pid_file)
        except OSError as e:
            scheduler_logger.error(f"[ProcessManager] Error removing PID file {pid_file}: {e}")

    def cleanup(self, service_name: Optional[str] = None) -> None:
        """清理当前服务所属的 PID 文件和锁文件，不影响其他并行角色"""
        try:
            if service_name:
                pid_file, lock_file, _ = self._resolve_role_files(service_name)
                was_held = lock_file in self._lock_fds
                self._release_lock(lock_file)
                self._remove_pid_if_owned(pid_file, force=was_held)
            else:
                for held_lock in list(self._lock_fds.keys()):
                    self._release_lock(held_lock)
                self._release_lock(self.lock_file)
                self._remove_pid_if_owned(self.pid_file)

            scheduler_logger.info(f"[ProcessManager] Process {service_name} cleanup completed")
        except OSError as e:
            scheduler_logger.error(f"[ProcessManager] Error during cleanup: {e}")

    def get_service_status(self, service_name: Optional[str] = None) -> Dict[str, Any]:
        """获取服务与锁状态"""
        role_locks = {
            service: self._derive_lock_path(pid_file)
            for service, pid_file in self.persistent_pids.items()
        }
        status: Dict[str, Any] = {
            'current_pid': os.getpid(),
            'is_locked': self._is_lock_file_locked(self.lock_file)
            or any(self._is_lock_file_locked(lp) for lp in role_locks.values()),
            'pid_files': {},
            'lock_files': {
                'main': {'path': self.lock_file, 'locked': self._is_lock_file_locked(self.lock_file)},
            },
        }

        main_pid_info = self._read_pid(self.pid_file)
        if main_pid_info:
            status['pid_files']['main'] = {
                'pid': main_pid_info['pid'],
                'service': main_pid_info['service'],
                'timestamp': main_pid_info['timestamp'],
                'running': self._is_process_running(main_pid_info['pid']),
            }

        for service, pid_file in self.persistent_pids.items():
            lock_path = role_locks[service]
            status['lock_files'][service] = {
                'path': lock_path,
                'locked': self._is_lock_file_locked(lock_path),
            }
            pid_info = self._read_pid(pid_file)
            if pid_info:
                status['pid_files'][service] = {
                    'pid': pid_info['pid'],
                    'service': pid_info['service'],
                    'timestamp': pid_info['timestamp'],
                    'running': self._is_process_running(pid_info['pid']),
                }

        return status


# 全局进程管理器实例
_process_manager: Optional[ProcessManager] = None


def get_process_manager(config: Optional[Dict[str, Any]] = None) -> ProcessManager:
    """获取进程管理器实例"""
    global _process_manager
    if _process_manager is None:
        from utils import config_manager

        _process_manager = ProcessManager(config or config_manager.get_settings().system.model_dump())
    return _process_manager
