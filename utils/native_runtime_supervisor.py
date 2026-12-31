"""Unified supervision for native browser, Xvfb, PDFium, and GPU OCR runtimes.

Heavy dependencies (``nodriver``, ``pyvirtualdisplay``, ``paddleocr``,
``psutil``) are deliberately NOT imported at module import time.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, AsyncIterator, Dict, Iterator, Mapping, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)
_REPO_ROOT = Path(__file__).resolve().parent.parent


class NativeResourcePool(str, Enum):
    """Named concurrency pools managed by :class:`NativeRuntimeSupervisor`."""

    BROWSER = "browser"
    PDF_NATIVE = "pdf_native"
    GPU_OCR = "gpu_ocr"


class NativeRuntimeTimeoutError(TimeoutError):
    """Raised when waiting for a native runtime concurrency slot times out."""


def _coerce_pool_name(pool: str | NativeResourcePool) -> str:
    value = pool.value if isinstance(pool, NativeResourcePool) else str(pool)
    if value not in {p.value for p in NativeResourcePool}:
        raise ValueError(f"Unknown native resource pool: {pool!r}")
    return value


def _positive_int(value: Any, default: int) -> int:
    try:
        return v if (v := int(value)) >= 1 else default
    except (TypeError, ValueError):
        return default


def _non_negative_float(value: Any, default: float) -> float:
    try:
        return v if (v := float(value)) >= 0.0 else default
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class NativeRuntimePolicy:
    """Typed concurrency and timeout policy for native runtimes."""

    browser_max_concurrency: int = 2
    pdf_native_max_concurrency: int = 2
    gpu_ocr_max_concurrency: int = 1
    acquire_timeout_seconds: float = 60.0
    default_execution_timeout_seconds: float = 120.0
    graceful_kill_timeout_seconds: float = 3.0
    quote_bak_dir: Optional[str] = None

    def limit_for(self, pool: str | NativeResourcePool) -> int:
        name = _coerce_pool_name(pool)
        if name == NativeResourcePool.BROWSER.value:
            return max(1, int(self.browser_max_concurrency))
        if name == NativeResourcePool.PDF_NATIVE.value:
            return max(1, int(self.pdf_native_max_concurrency))
        return max(1, int(self.gpu_ocr_max_concurrency))

    @classmethod
    def from_settings(cls) -> "NativeRuntimePolicy":
        """Load overrides from ``utils.config_manager.config_manager.get_settings().system.native_runtime``."""
        d = cls()
        try:
            from utils.config_manager import config_manager

            raw_cfg = getattr(getattr(config_manager.get_settings(), "system", None), "native_runtime", None)
        except Exception:
            logger.debug("[NativeRuntime] config_manager unavailable; using defaults", exc_info=True)
            return d
        if raw_cfg is None:
            return d
        get = (lambda k, v: raw_cfg.get(k, v)) if isinstance(raw_cfg, Mapping) else (lambda k, v: getattr(raw_cfg, k, v))
        raw_dir = get("quote_bak_dir", d.quote_bak_dir)
        return cls(
            browser_max_concurrency=_positive_int(get("browser_max_concurrency", d.browser_max_concurrency), d.browser_max_concurrency),
            pdf_native_max_concurrency=_positive_int(get("pdf_native_max_concurrency", d.pdf_native_max_concurrency), d.pdf_native_max_concurrency),
            gpu_ocr_max_concurrency=_positive_int(get("gpu_ocr_max_concurrency", d.gpu_ocr_max_concurrency), d.gpu_ocr_max_concurrency),
            acquire_timeout_seconds=_non_negative_float(get("acquire_timeout_seconds", d.acquire_timeout_seconds), d.acquire_timeout_seconds),
            default_execution_timeout_seconds=_non_negative_float(get("default_execution_timeout_seconds", d.default_execution_timeout_seconds), d.default_execution_timeout_seconds),
            graceful_kill_timeout_seconds=_non_negative_float(get("graceful_kill_timeout_seconds", d.graceful_kill_timeout_seconds), d.graceful_kill_timeout_seconds),
            quote_bak_dir=str(raw_dir).strip() if raw_dir else None,
        )


def _resolve_quote_bak_dir(override: Optional[str] = None) -> Path:
    """Resolve the writable QuoteBak base directory without falling back to system temp."""
    if override and str(override).strip():
        return Path(str(override).strip())
    env_override = str(os.environ.get("QUOTE_BAK_DIR") or "").strip()
    if env_override:
        return Path(env_override)
    tmpdir = str(os.environ.get("TMPDIR") or "").strip()
    if tmpdir and "QuoteBak" in Path(tmpdir).parts:
        return Path(tmpdir)
    return _REPO_ROOT / "data" / "QuoteBak"


class _PoolState:
    __slots__ = ("active", "waiting", "total_acquired", "total_timeouts", "total_completed")

    def __init__(self) -> None:
        self.active = self.waiting = self.total_acquired = self.total_timeouts = self.total_completed = 0


def _reap_pid_nonblocking(pid: int) -> bool:
    try:
        return os.waitpid(pid, os.WNOHANG)[0] == pid
    except ChildProcessError:
        return True


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_popen_quiet(proc: subprocess.Popen[Any], timeout: float = 0.5) -> None:
    try:
        proc.wait(timeout=timeout)
    except (subprocess.TimeoutExpired, OSError):
        pass


class NativeRuntimeSupervisor:
    """Coordinates bounded concurrency, process-group cleanup, and temp profiles."""

    def __init__(self, policy: Optional[NativeRuntimePolicy] = None) -> None:
        self.policy = policy if policy is not None else NativeRuntimePolicy.from_settings()
        self._cond = threading.Condition()
        self._pools: Dict[str, _PoolState] = {pool.value: _PoolState() for pool in NativeResourcePool}
        self._total_killed_groups = 0

    def quote_bak_dir(self) -> Path:
        root = _resolve_quote_bak_dir(self.policy.quote_bak_dir)
        root.mkdir(parents=True, exist_ok=True)
        return root

    def create_temp_profile_dir(self, prefix: str = "uc_nodriver_") -> str:
        """Create a unique profile/workdir strictly under ``QuoteBak``."""
        return tempfile.mkdtemp(prefix=prefix, dir=str(self.quote_bak_dir()))

    @contextlib.contextmanager
    def temp_profile_dir(self, prefix: str = "uc_nodriver_", *, reclaim_browser: bool = False) -> Iterator[str]:
        path = self.create_temp_profile_dir(prefix=prefix)
        try:
            yield path
        finally:
            if reclaim_browser:
                try:
                    from research.providers.nodriver_session import kill_browser_processes_for_user_data_dir

                    kill_browser_processes_for_user_data_dir(path)
                except Exception:
                    logger.debug("[NativeRuntime] browser reclaim failed for %s", path, exc_info=True)
            shutil.rmtree(path, ignore_errors=True)

    def _try_acquire(self, pool_name: str) -> bool:
        limit = self.policy.limit_for(pool_name)
        with self._cond:
            state = self._pools[pool_name]
            if state.active < limit:
                state.active += 1
                state.total_acquired += 1
                return True
            return False

    def _release(self, pool_name: str) -> None:
        with self._cond:
            state = self._pools[pool_name]
            if state.active > 0:
                state.active -= 1
            state.total_completed += 1
            self._cond.notify_all()

    def _timeout_error(self, pool_name: str, limit: int, timeout: float) -> NativeRuntimeTimeoutError:
        return NativeRuntimeTimeoutError(f"Timed out waiting for native runtime pool={pool_name} (limit={limit}, timeout={timeout:.2f}s)")

    @contextlib.contextmanager
    def acquire_slot(self, pool: str | NativeResourcePool, *, timeout: Optional[float] = None) -> Iterator[None]:
        """Synchronously acquire a bounded concurrency slot for ``pool``."""
        pool_name = _coerce_pool_name(pool)
        wait_timeout = self.policy.acquire_timeout_seconds if timeout is None else float(timeout)
        limit = self.policy.limit_for(pool_name)
        deadline = time.monotonic() + max(0.0, wait_timeout)
        with self._cond:
            state = self._pools[pool_name]
            if state.active >= limit:
                state.waiting += 1
                try:
                    while state.active >= limit:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0.0:
                            state.total_timeouts += 1
                            raise self._timeout_error(pool_name, limit, wait_timeout)
                        self._cond.wait(timeout=remaining)
                finally:
                    state.waiting -= 1
            state.active += 1
            state.total_acquired += 1
        try:
            yield
        finally:
            self._release(pool_name)

    @contextlib.asynccontextmanager
    async def acquire_slot_async(self, pool: str | NativeResourcePool, *, timeout: Optional[float] = None) -> AsyncIterator[None]:
        """Asynchronously acquire a bounded concurrency slot without leaking on cancel."""
        pool_name = _coerce_pool_name(pool)
        wait_timeout = self.policy.acquire_timeout_seconds if timeout is None else float(timeout)
        limit = self.policy.limit_for(pool_name)
        deadline = time.monotonic() + max(0.0, wait_timeout)
        if not self._try_acquire(pool_name):
            with self._cond:
                self._pools[pool_name].waiting += 1
            try:
                while not self._try_acquire(pool_name):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        with self._cond:
                            self._pools[pool_name].total_timeouts += 1
                        raise self._timeout_error(pool_name, limit, wait_timeout)
                    await asyncio.sleep(min(0.02, remaining))
            finally:
                with self._cond:
                    self._pools[pool_name].waiting -= 1
        try:
            yield
        finally:
            self._release(pool_name)

    def _handle_proc_exit(self, proc_or_pid: Any, is_popen: bool) -> int:
        if is_popen and proc_or_pid.poll() is None:
            _wait_popen_quiet(proc_or_pid)
        return 0

    def terminate_process_group(self, proc_or_pid: Any, grace_seconds: Optional[float] = None) -> int:
        """Terminate an isolated child process group and reap its leader zombie."""
        is_popen = isinstance(proc_or_pid, subprocess.Popen)
        pid = int(proc_or_pid.pid if hasattr(proc_or_pid, "pid") else proc_or_pid)
        grace = self.policy.graceful_kill_timeout_seconds if grace_seconds is None else max(0.0, float(grace_seconds))
        try:
            pgid = os.getpgid(pid)
        except ProcessLookupError:
            return self._handle_proc_exit(proc_or_pid, is_popen)
        if pgid == os.getpgrp():
            raise ValueError(f"Refusing to terminate parent process group pgid={pgid} (pid={pid})")
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            return self._handle_proc_exit(proc_or_pid, is_popen)
        signalled = 1
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and _group_alive(pgid):
            proc_or_pid.poll() if is_popen else _reap_pid_nonblocking(pid)
            time.sleep(0.02)
        if _group_alive(pgid):
            try:
                os.killpg(pgid, signal.SIGKILL)
                signalled += 1
            except ProcessLookupError:
                pass
        if is_popen:
            _wait_popen_quiet(proc_or_pid, timeout=max(1.0, grace))
        else:
            reap_deadline = time.monotonic() + max(1.0, grace)
            while time.monotonic() < reap_deadline and not _reap_pid_nonblocking(pid):
                time.sleep(0.02)
        with self._cond:
            self._total_killed_groups += 1
        return signalled

    def run_subprocess_supervised(
        self,
        cmd: Sequence[str],
        *,
        pool: str | NativeResourcePool,
        timeout_seconds: Optional[float] = None,
        acquire_timeout_seconds: Optional[float] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str | os.PathLike[str]] = None,
        input_bytes: Optional[bytes] = None,
        check: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        """Run a subprocess in its own session under a concurrency slot and timeout."""
        exec_timeout = self.policy.default_execution_timeout_seconds if timeout_seconds is None else max(0.01, float(timeout_seconds))
        command = [str(part) for part in cmd]
        with self.acquire_slot(pool, timeout=acquire_timeout_seconds):
            proc = subprocess.Popen(
                command,
                stdin=subprocess.PIPE if input_bytes is not None else None,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=dict(env) if env is not None else None,
                cwd=cwd,
                start_new_session=True,
            )
            try:
                stdout, stderr = proc.communicate(input=input_bytes, timeout=exec_timeout)
            except subprocess.TimeoutExpired:
                self.terminate_process_group(proc)
                try:
                    proc.communicate(timeout=1.0)
                except (subprocess.TimeoutExpired, ValueError, OSError):
                    pass
                raise
            except BaseException:
                self.terminate_process_group(proc)
                raise
            completed = subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)
            if check and completed.returncode != 0:
                raise subprocess.CalledProcessError(completed.returncode, command, output=stdout, stderr=stderr)
            return completed

    def start_virtual_display(
        self,
        *,
        visible: bool = False,
        size: Tuple[int, int] = (1920, 1080),
        retries: Optional[int] = None,
        extra_args: Optional[Sequence[str]] = None,
        disable_displayfd: bool = True,
        log_prefix: str = "[NativeRuntime]",
    ) -> Any:
        """Start a ``pyvirtualdisplay.Display`` (lazy import) with safe env restoration."""
        from pyvirtualdisplay import Display

        kwargs: Dict[str, Any] = {"visible": visible, "size": tuple(size)}
        if retries is not None:
            kwargs["retries"] = int(retries)
        if extra_args is not None:
            kwargs["extra_args"] = list(extra_args)
        old_displayfd = os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD")
        if disable_displayfd:
            os.environ["PYVIRTUALDISPLAY_DISPLAYFD"] = "0"
        display: Any = None
        try:
            display = Display(**kwargs)
            display.start()
            return display
        except Exception:
            if display is not None:
                self.stop_virtual_display(display, log_prefix=log_prefix)
            raise
        finally:
            if old_displayfd is None:
                os.environ.pop("PYVIRTUALDISPLAY_DISPLAYFD", None)
            else:
                os.environ["PYVIRTUALDISPLAY_DISPLAYFD"] = old_displayfd

    def stop_virtual_display(self, display: Any, *, log_prefix: str = "[NativeRuntime]") -> None:
        """Stop a virtual display and safely reap any lingering child process."""
        if display is None:
            return
        try:
            stopper = getattr(display, "stop", None)
            if callable(stopper):
                stopper()
        except Exception:
            logger.debug("%s virtual display stop failed", log_prefix, exc_info=True)
        proc = getattr(display, "popen", None) or getattr(display, "_obj", None)
        if not isinstance(proc, subprocess.Popen) or proc.poll() is not None:
            return
        try:
            pgid = os.getpgid(proc.pid)
        except ProcessLookupError:
            return
        if pgid != os.getpgrp():
            self.terminate_process_group(proc)
            return
        try:
            proc.terminate()
            proc.wait(timeout=1.5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=1.5)
        except OSError:
            pass

    @contextlib.contextmanager
    def managed_virtual_display(self, **kwargs: Any) -> Iterator[Any]:
        """Context manager wrapping Xvfb startup and guaranteed cleanup."""
        display = self.start_virtual_display(**kwargs)
        try:
            yield display
        finally:
            self.stop_virtual_display(display, log_prefix=str(kwargs.get("log_prefix") or "[NativeRuntime]"))

    def snapshot_stats(self) -> Dict[str, Dict[str, int]]:
        with self._cond:
            return {
                name: {
                    "limit": self.policy.limit_for(name),
                    "active": s.active,
                    "waiting": s.waiting,
                    "total_acquired": s.total_acquired,
                    "total_timeouts": s.total_timeouts,
                    "total_completed": s.total_completed,
                    "total_killed_groups": self._total_killed_groups,
                }
                for name, s in self._pools.items()
            }


_SUPERVISOR_LOCK = threading.Lock()
_SUPERVISOR_INSTANCE: Optional[NativeRuntimeSupervisor] = None


def get_native_runtime_supervisor() -> NativeRuntimeSupervisor:
    global _SUPERVISOR_INSTANCE
    if _SUPERVISOR_INSTANCE is None:
        with _SUPERVISOR_LOCK:
            if _SUPERVISOR_INSTANCE is None:
                _SUPERVISOR_INSTANCE = NativeRuntimeSupervisor()
    return _SUPERVISOR_INSTANCE


def reset_native_runtime_supervisor(policy: Optional[NativeRuntimePolicy] = None) -> NativeRuntimeSupervisor:
    global _SUPERVISOR_INSTANCE
    with _SUPERVISOR_LOCK:
        _SUPERVISOR_INSTANCE = NativeRuntimeSupervisor(policy=policy)
        return _SUPERVISOR_INSTANCE
