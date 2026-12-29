"""Exercise the real company process environment and worker lifetime on Linux."""

import os
import select
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest

from research.company_profile.batch_service import _build_worker_subprocess_env
from research.document_processing.pdf import (
    DEFAULT_PROFILES,
    build_router,
    extract_selected_native_pages,
    resolve_profile,
)
from tests.unit.pdf_fixtures import blank_pdf


def _hang_during_extraction(worker_id, input_queue, output_queue):
    import ctypes

    input_queue.get()
    print("native-worker-ready", os.getpid(), flush=True)
    # Simulate native code that cannot run a Python-level shutdown callback.
    ctypes.PyDLL(None).sleep(300)


def _run_parent(mode, start_method):
    profile = replace(resolve_profile("pypdf_native"), native_start_method=start_method)
    DEFAULT_PROFILES["pypdf_native"] = profile
    pool = build_router(profile).native.pool
    assert pool.max_workers == 1
    assert not pool._slots
    if mode in {"busy", "thread-busy"}:
        pool.worker_target = _hang_during_extraction

    content = blank_pdf()

    def extract():
        result = extract_selected_native_pages(
            content, target_pages=(1,), extraction_mode="layout",
        )
        assert result.pages[0].page_number == 1

    if mode in {"thread", "thread-busy"}:
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(extract).result()
    else:
        extract()

    assert len(pool._slots) == 1
    assert pool._slots[0].process.is_alive()
    print("native-worker-ready", pool._slots[0].process.pid, flush=True)
    time.sleep(300)


def test_company_worker_pool_cap_leaves_main_service_width(monkeypatch):
    monkeypatch.delenv("QUOTE_PDF_NATIVE_SINGLE_WORKER", raising=False)
    profile = resolve_profile("pdfium_native")
    pool = build_router(profile).native.pool
    assert pool.max_workers == profile.native_max_concurrency == 4
    assert _build_worker_subprocess_env()["QUOTE_PDF_NATIVE_SINGLE_WORKER"] == "1"
    assert "QUOTE_PDF_NATIVE_SINGLE_WORKER" not in os.environ


def _worker_status(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return None
    fields = stat.rsplit(")", 1)[1].split()
    # stat fields 3 (state) and 22 (starttime) identify a live process.
    return fields[0], fields[19]


@pytest.mark.skipif(sys.platform != "linux", reason="uses Linux process status")
@pytest.mark.parametrize(
    ("mode", "parent_signal", "start_method"),
    [
        ("idle", signal.SIGTERM, "spawn"),
        ("thread", signal.SIGTERM, "spawn"),
        ("busy", signal.SIGKILL, "spawn"),
        ("thread-busy", signal.SIGKILL, "spawn"),
        ("thread-busy", signal.SIGKILL, "fork"),
    ],
)
def test_company_parent_exit_reaps_native_worker(mode, parent_signal, start_method):
    with subprocess.Popen(
        [
            sys.executable, "-m",
            "tests.unit.test_research.document_processing.test_pdf_native_worker_lifetime",
            mode, start_method,
        ],
        env=_build_worker_subprocess_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as parent:
        worker_pid = None
        worker_status = None
        try:
            output = b""
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if not select.select([parent.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                    break
                chunk = os.read(parent.stdout.fileno(), 4096)
                if not chunk:
                    break
                output += chunk
                ready = next((line for line in output.splitlines(keepends=True)
                              if line.startswith(b"native-worker-ready ") and line.endswith(b"\n")), None)
                if ready:
                    worker_pid = int(ready.split()[1])
                    worker_status = _worker_status(worker_pid)
                    break
            assert worker_status is not None, output.decode(errors="replace")
            assert worker_status[0] != "Z"

            parent.send_signal(parent_signal)
            assert parent.wait(timeout=5) == -parent_signal
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                state = _worker_status(worker_pid)
                if state is None or state[0] == "Z" or state[1] != worker_status[1]:
                    break
                time.sleep(0.02)
            else:
                pytest.fail(f"native worker {worker_pid} survived parent")
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait(timeout=5)
            if worker_status is not None:
                state = _worker_status(worker_pid)
                if state is not None and state[0] != "Z" and state[1] == worker_status[1]:
                    os.kill(worker_pid, signal.SIGKILL)


if __name__ == "__main__":
    _run_parent(sys.argv[1], sys.argv[2])
