"""Gate 5: Cold-startup timing and heavy-library import budget harness (ARCH-23).

Stage 0A runs in baseline-report mode (recording wall time and top-level heavy
library imports with a generous smoke timeout ceiling). Stage 0B flips
``ENFORCE_STAGE0B_BUDGET=1`` to enforce <0.5s and zero heavy-library imports
without changing this harness interface.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
HEAVY_LIBRARIES: tuple[str, ...] = (
    "akshare",
    "yfinance",
    "baostock",
    "pytdx",
    "paddleocr",
    "fastapi",
    "telethon",
)
STAGE0A_SMOKE_CEILING_SECONDS = 30.0
STAGE0B_HARD_CEILING_SECONDS = 0.5

_PROBE_SCRIPT = """
import json
import runpy
import sys
import time
from contextlib import redirect_stdout
from io import StringIO

heavy = json.loads(sys.argv[1])
main_path = sys.argv[2]

orig_argv = sys.argv
sys.argv = [main_path, "--help"]
buf = StringIO()
exit_code = 0
started = time.perf_counter()
try:
    with redirect_stdout(buf):
        runpy.run_path(main_path, run_name="__main__")
except SystemExit as exc:
    exit_code = 0 if exc.code in (None, 0) else int(exc.code) if isinstance(exc.code, int) else 1
elapsed = time.perf_counter() - started
sys.argv = orig_argv

loaded = sorted(
    lib
    for lib in heavy
    if any(mod == lib or mod.startswith(f"{lib}.") for mod in sys.modules)
)
print(json.dumps({
    "exit_code": exit_code,
    "elapsed_seconds": round(elapsed, 4),
    "heavy_imports": loaded,
    "help_output_chars": len(buf.getvalue()),
}))
"""


def _is_truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


@pytest.mark.architecture
def test_gate5_main_help_cold_startup_budget():
    """Measure main.py --help wall time and heavy-library imports in a clean subprocess."""
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.setdefault("PYTHONUNBUFFERED", "1")
    main_path = str(REPO_ROOT / "main.py")

    proc = subprocess.run(
        [sys.executable, "-c", _PROBE_SCRIPT, json.dumps(HEAVY_LIBRARIES), main_path],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Gate 5 probe subprocess failed (rc={proc.returncode}):\n"
        f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )

    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    assert lines, f"Gate 5 probe produced no JSON output. STDERR:\n{proc.stderr}"
    metrics = json.loads(lines[-1])

    elapsed = float(metrics["elapsed_seconds"])
    heavy_imports = list(metrics["heavy_imports"])
    exit_code = int(metrics["exit_code"])
    help_chars = int(metrics["help_output_chars"])

    enforce_stage0b = _is_truthy(os.environ.get("ENFORCE_STAGE0B_BUDGET"))
    mode = "STAGE0B_HARD" if enforce_stage0b else "STAGE0A_BASELINE"
    print(
        f"\n[Gate 5 | {mode}] main.py --help: "
        f"elapsed={elapsed:.4f}s, heavy_imports={heavy_imports}, help_chars={help_chars}"
    )

    assert exit_code == 0, f"main.py --help exited with code {exit_code}"
    assert help_chars > 0, "main.py --help produced empty output"

    if enforce_stage0b:
        assert elapsed < STAGE0B_HARD_CEILING_SECONDS, (
            f"Gate 5 (Stage 0B) cold-startup exceeded {STAGE0B_HARD_CEILING_SECONDS}s: "
            f"got {elapsed:.4f}s"
        )
        assert not heavy_imports, (
            f"Gate 5 (Stage 0B) heavy libraries imported during main.py --help: "
            f"{heavy_imports}"
        )
    else:
        assert elapsed < STAGE0A_SMOKE_CEILING_SECONDS, (
            f"Gate 5 (Stage 0A smoke ceiling) exceeded {STAGE0A_SMOKE_CEILING_SECONDS}s: "
            f"got {elapsed:.4f}s"
        )
