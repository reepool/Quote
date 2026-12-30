"""Progress, logging, and JSON reporting helpers for L1 financial full import."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Literal, Mapping, Optional, Sequence

from research.financial_cli_helpers import json_ready


DEFAULT_SCHEDULER_LOG_ROOT = Path("log") / "financial_l1_full_import"
DEFAULT_CLI_LOG_ROOT = Path("logs") / "financial_full_import"
COMPLETED_BATCH_STATUSES = {"success", "success_with_accepted_source_gaps"}


def _batch_index_set(values: Iterable[Any]) -> set[int]:
    return {int(item) for item in values or [] if item is not None and str(item) != ""}


def _review_batch_indexes(progress: Mapping[str, Any]) -> set[int]:
    indexes: set[int] = set()
    for item in progress.get("review_batches") or []:
        if isinstance(item, Mapping):
            index = int(item.get("batch_index") or 0)
        else:
            index = int(item or 0)
        if index:
            indexes.add(index)
    return indexes


def _drop_review_batch(progress: Dict[str, Any], batch_index: int) -> None:
    progress["review_batches"] = [
        item
        for item in progress.get("review_batches") or []
        if int((item.get("batch_index") if isinstance(item, Mapping) else item) or 0)
        != batch_index
    ]


def apply_batch_status_to_progress(
    progress: Dict[str, Any],
    *,
    batch_index: int,
    status: str,
    continue_on_needs_review: bool,
    blocking_not_ready_read_count: int = 0,
    evidence_path: str = "",
) -> Literal["completed", "review", "failed"]:
    """Update progress for one batch without treating review as completed."""
    completed = _batch_index_set(progress.get("completed_batches") or [])
    failed = [
        int(item)
        for item in progress.get("failed_batches") or []
        if int(item) != batch_index
    ]
    if status in COMPLETED_BATCH_STATUSES:
        completed.add(batch_index)
        progress["completed_batches"] = sorted(completed)
        progress["failed_batches"] = failed
        _drop_review_batch(progress, batch_index)
        return "completed"
    if status == "needs_review" and continue_on_needs_review:
        progress["completed_batches"] = sorted(completed)
        progress["failed_batches"] = failed
        _drop_review_batch(progress, batch_index)
        progress.setdefault("review_batches", []).append(
            {
                "batch_index": batch_index,
                "status": status,
                "blocking_not_ready_read_count": blocking_not_ready_read_count,
                "evidence_path": evidence_path,
            }
        )
        return "review"
    progress["completed_batches"] = sorted(completed)
    progress["failed_batches"] = failed + [batch_index]
    return "failed"


def full_import_run_is_resumable(log_dir: Path) -> bool:
    """Return True when a previous run still has unfinished or review batches."""
    if not progress_path(log_dir).exists():
        return False
    progress = load_progress(log_dir)
    completed = _batch_index_set(progress.get("completed_batches") or [])
    if progress.get("failed_batches"):
        return True
    if any(index not in completed for index in _review_batch_indexes(progress)):
        return True
    manifest_path = log_dir / "manifest.json"
    if manifest_path.exists():
        manifest = read_json(manifest_path)
        batch_indexes = _batch_index_set(
            batch.get("batch_index")
            for batch in manifest.get("batches") or []
            if isinstance(batch, Mapping)
        )
        return bool(batch_indexes) and not batch_indexes.issubset(completed)
    return not (log_dir / "final_summary.json").exists()


def find_resumable_full_import_log_dir(root: Path) -> Optional[Path]:
    if not root.exists():
        return None
    candidates = [
        child
        for child in root.iterdir()
        if child.is_dir() and full_import_run_is_resumable(child)
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda path: progress_path(path).stat().st_mtime)


def resolve_full_import_log_dir(
    log_dir: Optional[str | Path],
    *,
    resume: bool = False,
    root: Optional[Path] = None,
    now: Optional[datetime] = None,
) -> Path:
    """Reuse the latest incomplete run when resume is on and no log_dir is given."""
    if log_dir:
        return Path(log_dir)
    resolved_root = root or DEFAULT_SCHEDULER_LOG_ROOT
    if resume:
        existing = find_resumable_full_import_log_dir(resolved_root)
        if existing is not None:
            return existing
    stamp = (now or datetime.now()).strftime("%Y%m%d_%H%M%S")
    return resolved_root / stamp


def setup_logging(log_dir: Path) -> Path:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / "full_import.log"
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.INFO)
    root_logger.addHandler(file_handler)
    return log_path


def read_json(path: Path) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as file_obj:
        return json.load(file_obj)


def write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(json_ready(payload), ensure_ascii=False, indent=2, sort_keys=True)
        + "\n",
        encoding="utf-8",
    )


def progress_path(log_dir: Path) -> Path:
    return log_dir / "progress_state.json"


def load_progress(log_dir: Path) -> Dict[str, Any]:
    path = progress_path(log_dir)
    if not path.exists():
        return {"completed_batches": [], "failed_batches": [], "batch_results": []}
    return read_json(path)


def save_progress(log_dir: Path, progress: Dict[str, Any]) -> None:
    progress["updated_at_epoch"] = time.time()
    write_json(progress_path(log_dir), progress)


def append_progress_line(log_dir: Path, message: str) -> None:
    path = log_dir / "progress.log"
    line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {message}\n"
    with path.open("a", encoding="utf-8") as file_obj:
        file_obj.write(line)


def selected_batches(
    batches: Sequence[Dict[str, Any]],
    *,
    start_batch: Optional[int] = None,
    end_batch: Optional[int] = None,
    max_batches: Optional[int] = None,
) -> List[Dict[str, Any]]:
    selected = []
    for batch in batches:
        index = int(batch.get("batch_index") or 0)
        if start_batch is not None and index < start_batch:
            continue
        if end_batch is not None and index > end_batch:
            continue
        selected.append(batch)
    if max_batches is not None:
        selected = selected[: max(0, int(max_batches))]
    return selected
