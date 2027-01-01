"""Subprocess worker execution, progress formatting, and annual batch orchestration."""

from __future__ import annotations

import logging
import argparse
import asyncio
import contextlib
import json
import os
import shutil
import sys
import time
from collections.abc import Awaitable, Mapping, Sequence
from dataclasses import asdict
from datetime import date
from pathlib import Path
from research.company_profile import task_entry
from research.company_profile.operations import OfficialAnnualReportPageSource
from research.company_profile.task_entry import logical_route_snapshot
from research.company_profile.work_infra import (
    BusinessProfileWorkRepository,
    register_business_profile_shared_annual_report_asset,
)
from research.document_processing.annual_report_pdf_artifacts import (
    BusinessProfilePdfArtifact,
    BusinessProfilePdfArtifactStore,
)
from research.storage import ResearchStorageManager
from typing import Any
from utils import worker_context
from utils.config_manager import ResearchConfig, ResearchStorageConfig, UnifiedConfigManager
from utils.date_utils import get_shanghai_time
from utils.llm.models import project_root

from .batch_candidates import (
    BAD_FOLLOW_UP_STATES,
    BATCH_PROGRESS_SCHEMA_VERSION,
    BatchCandidate,
    COMPLETE_REVIEW_STATUSES,
    CompanyBatchOutcome,
    CompanyExecutor,
    DEFAULT_APPROVAL_REFERENCE,
    DEFAULT_BATCH_CHECKPOINT_ROOT,
    DEFAULT_CONCURRENCY,
    DEFAULT_FISCAL_YEAR,
    DEFAULT_LAUNCH_STAGGER_SECONDS,
    DEFAULT_LOG_EVERY_COMPANIES,
    DEFAULT_LOG_INTERVAL_SECONDS,
    DEFAULT_MAX_CONSECUTIVE_FAILURES,
    DEFAULT_PDF_WORKERS,
    DEFAULT_PROGRESS_EVERY_COMPANIES,
    DEFAULT_PROGRESS_INTERVAL_SECONDS,
    DEFAULT_ST_INCLUSION_POLICY,
    DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS,
    DEFAULT_UPDATE_STRATEGY,
    MAX_CONCURRENCY,
    MAX_PDF_WORKERS,
    MIN_CONCURRENCY,
    MIN_PDF_WORKERS,
    PdfPreparser,
    ProgressCallback,
    WORKER_SPEC_SCHEMA_VERSION,
    _PinnedPdfArtifactStore,
    _SingleCandidateAssetAccess,
    _coerce_bool,
    _coerce_float,
    _coerce_int,
    _coerce_str_list,
    _extract_budget_metrics,
    _normalize_exchanges,
    _normalize_st_inclusion_policy,
    _normalize_update_strategy,
    _preparse_candidate_pdf,
    _publish_staged_v3_outputs,
    _resolve_path,
    _write_json_atomic,
    build_company_task_plan,
    discover_triage_universe,
    find_existing_document_versions,
    resolve_default_output_root,
)

logger = logging.getLogger("research.company_profile.batch_service")


def _build_worker_subprocess_env() -> dict[str, str]:
    """Build subprocess environment inheriting os.environ with QuoteBak temp defaults."""
    env = os.environ.copy()
    default_tmp = str((project_root() / "data" / "QuoteBak").resolve())
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if not str(env.get(key) or "").strip():
            env[key] = default_tmp
    env["PYTHONUNBUFFERED"] = "1"
    env["QUOTE_PDF_NATIVE_SINGLE_WORKER"] = "1"
    return env

def _read_log_tail(log_path: Path, *, max_chars: int = 200) -> str:
    """Return the last non-empty line from a worker log file without unbounded reads."""
    if not log_path.is_file():
        return ""
    try:
        with log_path.open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - 8192), os.SEEK_SET)
            chunk = stream.read()
    except OSError:
        return ""
    lines = [
        line.strip()
        for line in chunk.decode("utf-8", errors="replace").splitlines()
        if line.strip()
    ]
    if not lines:
        return ""
    return lines[-1][-max_chars:]

async def _terminate_subprocess(
    proc: asyncio.subprocess.Process,
    *,
    timeout_seconds: float = DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS,
) -> None:
    """Gracefully terminate a child worker subprocess (SIGTERM -> wait -> SIGKILL)."""
    if proc.returncode is not None:
        return
    with contextlib.suppress(ProcessLookupError):
        proc.terminate()
    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout_seconds)
        return
    except (asyncio.TimeoutError, TimeoutError):
        pass
    except asyncio.CancelledError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(BaseException):
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        raise
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), timeout=5.0)

async def _execute_worker_spec(
    spec_path: Path,
    *,
    llm_config: Any = None,
) -> CompanyBatchOutcome:
    """Execute one isolated company worker spec inside the child process."""
    started = time.monotonic()
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    candidate = BatchCandidate(**spec["candidate"])
    comp_dir = Path(spec["comp_dir"])
    comp_checkpoints = Path(spec["comp_checkpoints"])
    plan_file = Path(spec["plan_file"])
    plan_run_id = str(spec["plan_run_id"])
    plan_action = str(spec.get("action") or "run")
    result_path = Path(spec["result_path"])
    artifact_path_raw = spec.get("artifact_path")

    comp_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = comp_checkpoints / "executions" / plan_run_id / "budget.json"
    storage: ResearchStorageManager | None = None
    outcome: CompanyBatchOutcome | None = None
    try:
        resolved_llm_config = (
            llm_config
            if llm_config is not None
            else UnifiedConfigManager("config").get_llm_config()
        )
        db_path = comp_dir / "research.db"
        storage_cfg = ResearchStorageConfig(
            db_path=str(db_path),
            financials_db_path=str(db_path),
            valuation_db_path=str(db_path),
            interests_db_path=str(db_path),
            quotes_db_path=str(comp_dir / "quotes.db"),
            attach_quotes_db=False,
        )
        storage = ResearchStorageManager(ResearchConfig(storage=storage_cfg))
        storage.initialize()
        register_business_profile_shared_annual_report_asset(
            storage=storage, asset=candidate.to_asset_dict()
        )

        access = _SingleCandidateAssetAccess(candidate)
        artifact_store: _PinnedPdfArtifactStore | None = None
        if artifact_path_raw:
            artifact_file = Path(str(artifact_path_raw))
            artifact = BusinessProfilePdfArtifactStore().read_artifact(
                artifact_file,
                source_file_id=candidate.asset_id,
                source_pdf_path=candidate.canonical_path,
                expected_content_hash=candidate.content_hash,
            )
            artifact_store = _PinnedPdfArtifactStore(
                expected_hash=candidate.content_hash,
                artifact_path=artifact_file,
                artifact=artifact,
            )

        repo = BusinessProfileWorkRepository(
            storage,
            checkpoint_root=comp_checkpoints,
            shared_asset_access=access,
        )
        page_source = OfficialAnnualReportPageSource(
            repo, artifact_store=artifact_store
        )
        result = await task_entry.execute_configured_task(
            action=plan_action,
            storage=storage,
            execution_plan_file=plan_file,
            shared_asset_access=access,
            page_source=page_source,
            llm_config=resolved_llm_config,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception(
            "[CompanyProfileBatchWorker] execution failed for %s",
            candidate.instrument_id,
        )
        req, tok, rec = _extract_budget_metrics(ledger_path)
        outcome = CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=req,
            conservative_tokens=tok,
            recoveries=rec,
            error=f"{type(exc).__name__}: {str(exc)[:300]}",
        )
    finally:
        if storage is not None:
            with contextlib.suppress(Exception):
                storage.close()

    if outcome is None:
        req, tok, rec = _extract_budget_metrics(ledger_path)
        batch_block = result.get("review_batch") or {}
        items = batch_block.get("items") or []
        item = items[0] if len(items) == 1 else {}
        follow = item.get("source_gap_follow_up") or {}
        review_status = item.get("review_status")
        succeeded = (
            result.get("state") == "completed"
            and review_status in COMPLETE_REVIEW_STATUSES
            and follow.get("state") not in BAD_FOLLOW_UP_STATES
        )
        if succeeded:
            outcome = CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="succeeded",
                elapsed_seconds=round(time.monotonic() - started, 3),
                physical_requests=req,
                conservative_tokens=tok,
                recoveries=rec,
                review_status=str(review_status),
            )
        else:
            detail = (
                result.get("stop_reason")
                or batch_block.get("stop_reason")
                or f"state={result.get('state')},review={review_status},follow_up={follow.get('state')}"
            )
            outcome = CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="failed",
                elapsed_seconds=round(time.monotonic() - started, 3),
                physical_requests=req,
                conservative_tokens=tok,
                recoveries=rec,
                review_status=None if review_status is None else str(review_status),
                error=str(detail)[:300],
            )

    _write_json_atomic(result_path, asdict(outcome))
    return outcome

def _run_single_company_worker(
    spec_path: Path,
    *,
    llm_config: Any = None,
) -> int:
    """Run one company worker synchronously from a spec JSON file."""
    outcome = asyncio.run(_execute_worker_spec(spec_path, llm_config=llm_config))
    return 0 if outcome.outcome == "succeeded" else 1

async def _execute_single_company_default(
    *,
    batch_run_id: str,
    candidate: BatchCandidate,
    output_root: Path,
    checkpoint_root: Path,
    extract_snapshot: Mapping[str, Any],
    review_snapshot: Mapping[str, Any],
    llm_config: Any,
    knowledge_cutoff: date,
    pdf_semaphore: asyncio.Semaphore,
    ocr_fallback_enabled: bool,
    pdf_preparser: PdfPreparser | None = None,
    approval_reference: str = DEFAULT_APPROVAL_REFERENCE,
    cross_year_strategy: Mapping[str, Any] | None = None,
    update_metadata: Mapping[str, Any] | None = None,
    company_budget: Mapping[str, Any] | None = None,
) -> CompanyBatchOutcome:
    """Execute one company in an isolated child subprocess and atomically publish v3 output."""
    del llm_config
    started = time.monotonic()
    preparser = pdf_preparser or (
        lambda cand, ocr_on: _preparse_candidate_pdf(cand, ocr_fallback_enabled=ocr_on)
    )
    async with pdf_semaphore:
        parsed = await asyncio.to_thread(preparser, candidate, ocr_fallback_enabled)
    parse_status = str(parsed.get("status") or "parse_failed")
    if parse_status == "ocr_required_skipped":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="ocr_required_skipped",
            elapsed_seconds=round(time.monotonic() - started, 3),
            error=str(parsed.get("reason") or "document_zero_native_text"),
        )
    if parse_status != "ready":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            error=str(parsed.get("reason") or "pdf_preparse_failed"),
        )

    comp_dir = (checkpoint_root / "runs" / batch_run_id / candidate.instrument_id).resolve()
    comp_checkpoints = comp_dir / "checkpoints"
    staged_output_root = comp_dir / "staged_output"
    comp_dir.mkdir(parents=True, exist_ok=True)
    if staged_output_root.exists():
        shutil.rmtree(staged_output_root, ignore_errors=True)
    staged_output_root.mkdir(parents=True, exist_ok=True)

    artifact_path: Path | None = None
    artifact = parsed.get("artifact")
    if isinstance(artifact, BusinessProfilePdfArtifact):
        try:
            write_result = await asyncio.to_thread(
                BusinessProfilePdfArtifactStore().write,
                artifact,
                source_pdf_path=comp_dir / "pdf_cache" / "source.pdf",
            )
            artifact_path = Path(write_result.artifact_path)
        except Exception as exc:  # noqa: BLE001 - isolate cache persistence failure
            return CompanyBatchOutcome(
                instrument_id=candidate.instrument_id,
                name=candidate.name,
                outcome="failed",
                elapsed_seconds=round(time.monotonic() - started, 3),
                error=f"pdf_cache_write_failed:{type(exc).__name__}:{str(exc)[:240]}",
            )

    plan = build_company_task_plan(
        batch_run_id=batch_run_id,
        candidate=candidate,
        output_root=staged_output_root,
        company_checkpoint_root=comp_checkpoints,
        extract_snapshot=extract_snapshot,
        review_snapshot=review_snapshot,
        knowledge_cutoff=knowledge_cutoff,
        approval_reference=approval_reference,
        cross_year_strategy=cross_year_strategy,
        update_metadata=update_metadata,
        company_budget=company_budget,
    )
    plan_file = comp_dir / "authorized-plan.json"
    _write_json_atomic(plan_file, plan.model_dump(mode="json"))

    result_path = comp_dir / "worker_result.json"
    if result_path.exists():
        with contextlib.suppress(OSError):
            result_path.unlink()

    spec_path = comp_dir / "worker_spec.json"
    _write_json_atomic(
        spec_path,
        {
            "schema_version": WORKER_SPEC_SCHEMA_VERSION,
            "batch_run_id": batch_run_id,
            "action": plan.action,
            "candidate": asdict(candidate),
            "comp_dir": str(comp_dir),
            "staged_output_root": str(staged_output_root),
            "comp_checkpoints": str(comp_checkpoints),
            "plan_file": str(plan_file),
            "plan_run_id": plan.run_id,
            "artifact_path": str(artifact_path) if artifact_path is not None else None,
            "result_path": str(result_path),
        },
    )

    log_path = comp_dir / "worker.log"
    ledger_path = comp_checkpoints / "executions" / plan.run_id / "budget.json"
    with log_path.open("wb") as log_file:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "research.company_profile.batch_service",
            "--worker",
            str(spec_path),
            cwd=str(project_root()),
            env=_build_worker_subprocess_env(),
            stdout=log_file,
            stderr=asyncio.subprocess.STDOUT,
        )

    try:
        returncode = await proc.wait()
    except asyncio.CancelledError:
        await _terminate_subprocess(proc)
        raise

    worker_outcome: CompanyBatchOutcome | None = None
    if result_path.is_file():
        try:
            raw_result = json.loads(result_path.read_text(encoding="utf-8"))
            if isinstance(raw_result, Mapping):
                worker_outcome = _coerce_outcome(
                    candidate, raw_result, time.monotonic() - started
                )
        except (OSError, ValueError):
            worker_outcome = None

    if worker_outcome is None:
        req, tok, rec = _extract_budget_metrics(ledger_path)
        tail = _read_log_tail(log_path)
        detail = f"worker_exit_code={returncode}" + (f": {tail}" if tail else "")
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=req,
            conservative_tokens=tok,
            recoveries=rec,
            error=detail[:300],
        )

    if worker_outcome.outcome != "succeeded":
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome=worker_outcome.outcome,
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=worker_outcome.physical_requests,
            conservative_tokens=worker_outcome.conservative_tokens,
            recoveries=worker_outcome.recoveries,
            review_status=worker_outcome.review_status,
            error=worker_outcome.error,
        )

    try:
        await asyncio.to_thread(
            _publish_staged_v3_outputs,
            staged_output_root,
            output_root,
            expected_instrument_id=candidate.instrument_id,
            expected_document_version=candidate.content_hash,
        )
    except Exception as exc:  # noqa: BLE001 - preserve staged debug artifacts on publish failure
        return CompanyBatchOutcome(
            instrument_id=candidate.instrument_id,
            name=candidate.name,
            outcome="failed",
            elapsed_seconds=round(time.monotonic() - started, 3),
            physical_requests=worker_outcome.physical_requests,
            conservative_tokens=worker_outcome.conservative_tokens,
            recoveries=worker_outcome.recoveries,
            review_status=worker_outcome.review_status,
            error=f"publish_failed:{type(exc).__name__}:{str(exc)[:240]}",
        )

    shutil.rmtree(comp_dir, ignore_errors=True)
    return CompanyBatchOutcome(
        instrument_id=candidate.instrument_id,
        name=candidate.name,
        outcome="succeeded",
        elapsed_seconds=round(time.monotonic() - started, 3),
        physical_requests=worker_outcome.physical_requests,
        conservative_tokens=worker_outcome.conservative_tokens,
        recoveries=worker_outcome.recoveries,
        review_status=worker_outcome.review_status,
    )

def _coerce_outcome(
    candidate: BatchCandidate,
    raw: CompanyBatchOutcome | Mapping[str, Any],
    elapsed_seconds: float,
) -> CompanyBatchOutcome:
    if isinstance(raw, CompanyBatchOutcome):
        return raw
    status = str(raw.get("outcome") or raw.get("status") or "failed").strip().lower()
    if status in {"succeeded", "success", "completed"}:
        outcome = "succeeded"
    elif status == "ocr_required_skipped":
        outcome = "ocr_required_skipped"
    else:
        outcome = "failed"
    return CompanyBatchOutcome(
        instrument_id=candidate.instrument_id,
        name=candidate.name,
        outcome=outcome,
        elapsed_seconds=round(float(raw.get("elapsed_seconds", elapsed_seconds)), 3),
        physical_requests=int(raw.get("physical_requests", 0) or 0),
        conservative_tokens=int(raw.get("conservative_tokens", 0) or 0),
        recoveries=int(raw.get("recoveries", 0) or 0),
        review_status=(
            None if raw.get("review_status") is None else str(raw.get("review_status"))
        ),
        error=None if raw.get("error") is None else str(raw.get("error"))[:300],
    )

def _format_duration(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "-"
    total_sec = round(seconds)
    hours, rem = divmod(total_sec, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h{minutes:02d}m"
    if minutes > 0:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"

def format_batch_progress_message(snapshot: Mapping[str, Any]) -> str:
    """Format a compact Telegram Markdown progress card for the batch run."""
    phase = str(snapshot.get("phase") or "running")
    icon = {
        "running": "⏳",
        "completed": "✅",
        "dry_run": "🧪",
        "stopped": "🛑",
        "circuit_broken": "🚨",
        "failed": "❌",
    }.get(phase, "📊")
    fiscal_year = snapshot.get("fiscal_year", DEFAULT_FISCAL_YEAR)
    run_id = snapshot.get("run_id", "-")
    total = int(snapshot.get("target_count", 0) or 0)
    completed = int(snapshot.get("completed", 0) or 0)
    skipped = int(snapshot.get("skipped_existing", 0) or 0)
    succeeded = int(snapshot.get("succeeded", 0) or 0)
    failed = int(snapshot.get("failed", 0) or 0)
    ocr_skipped = int(snapshot.get("ocr_skipped", 0) or 0)
    in_flight = int(snapshot.get("in_flight", 0) or 0)
    pct = (completed / total * 100.0) if total > 0 else 100.0
    rate_cph = float(snapshot.get("rate_cph", 0.0) or 0.0)
    elapsed_sec = float(snapshot.get("elapsed_seconds", 0.0) or 0.0)
    eta_hours = snapshot.get("eta_hours")
    eta_text = (
        f"{float(eta_hours):.1f}h"
        if eta_hours is not None
        else "-"
    )
    req = int(snapshot.get("physical_requests", 0) or 0)
    tokens = int(snapshot.get("conservative_tokens", 0) or 0)
    recoveries = int(snapshot.get("recoveries", 0) or 0)

    def _fmt(v: int | str | float) -> str:
        return f"`{v}`"

    lines = [
        f"{icon} *公司画像批量处理* ({_fmt(fiscal_year)} | {_fmt(phase)})",
        f"批次: {_fmt(run_id)}",
        f"进度: `{completed}/{total}` (`{pct:.1f}%`) | 跳过已有: {_fmt(skipped)}",
        f"明细: 成功 {_fmt(succeeded)} | 失败 {_fmt(failed)} | 零文本跳过 {_fmt(ocr_skipped)} | 进行中 {_fmt(in_flight)}",
        f"速度: `{rate_cph:.1f}` 家/小时 | 已耗时 `{_format_duration(elapsed_sec)}` | 预计剩余 `{eta_text}`",
        f"资源: 请求 {_fmt(req)} | 保守Token `{tokens:,}` | 恢复 {_fmt(recoveries)}",
    ]
    st_policy = snapshot.get("st_inclusion_policy")
    has_st_breakdown = any(k in snapshot for k in ("non_st_candidates", "st_candidates", "non_st_target_count", "st_target_count"))
    if has_st_breakdown:
        ps = f" (`{st_policy}`)" if st_policy else ""
        lines.append(
            f"结构{ps}: 非ST 候选 `{int(snapshot.get('non_st_candidates', 0) or 0)}`/待办 `{int(snapshot.get('non_st_target_count', 0) or 0)}` | "
            f"`ST/*ST` 候选 `{int(snapshot.get('st_candidates', 0) or 0)}`/待办 `{int(snapshot.get('st_target_count', 0) or 0)}`"
        )
    elif st_policy:
        lines.append(f"ST策略: {_fmt(st_policy)}")
    st_s, st_f, st_o = int(snapshot.get("st_succeeded", 0) or 0), int(snapshot.get("st_failed", 0) or 0), int(snapshot.get("st_ocr_skipped", 0) or 0)
    if st_s or st_f or st_o:
        lines.append(f"`ST/*ST` 进度: 成功 {_fmt(st_s)} | 失败 {_fmt(st_f)} | 零文本跳过 {_fmt(st_o)}")
    if phase == "dry_run":
        est_hours = snapshot.get("estimated_hours")
        est_text = f"{float(est_hours):.1f}h" if est_hours is not None else "-"
        lines.append(f"预检: 有效候选 `{snapshot.get('total_candidates', 0)}` | 待处理 {_fmt(total)} | 预计耗时 `{est_text}` (0 LLM调用)")
    if snapshot.get("triage_summary"):
        from .change_triage import format_triage_summary_lines

        lines.extend(format_triage_summary_lines(snapshot))
    if snapshot.get("fiscal_years") or snapshot.get("mode_counts") or snapshot.get("auto_revisions_summary") or snapshot.get("revisions_summary") or snapshot.get("reconciliation_summary"):
        from .batch_auto_orchestrator import format_orchestration_summary_lines

        lines.extend(format_orchestration_summary_lines(snapshot))
    stop_reason = snapshot.get("stop_reason")
    if stop_reason:
        lines.append(f"原因: `{stop_reason}`")
    recent_failures = list(snapshot.get("recent_failures") or [])[-3:]
    if recent_failures:
        lines.append("最近失败:")
        for item in recent_failures:
            code = item.get("instrument_id", "?")
            reason = str(item.get("reason") or "failed")[:80]
            lines.append(f"• `{code}`: {reason}")
    return "\n".join(lines)

async def _emit_progress(
    callback: ProgressCallback | None,
    snapshot: Mapping[str, Any],
    *,
    timeout_seconds: float | None = 30.0,
) -> None:
    if callback is None:
        return
    message = format_batch_progress_message(snapshot)
    try:
        maybe = callback(message)
        if asyncio.iscoroutine(maybe) or isinstance(maybe, Awaitable):
            if timeout_seconds is not None:
                await asyncio.wait_for(maybe, timeout=timeout_seconds)
            else:
                await maybe
    except Exception as exc:  # noqa: BLE001 - Telegram hiccup must never crash batch
        logger.warning("[CompanyProfileBatch] progress callback failed: %s", exc)

async def run_company_profile_annual_batch(
    *,
    fiscal_year: int | str | None = DEFAULT_FISCAL_YEAR,
    fiscal_years: str | Sequence[int | str] | None = None,
    change_tiers: str | Sequence[str] | None = None,
    concurrency: int | str = DEFAULT_CONCURRENCY,
    pdf_workers: int | str = DEFAULT_PDF_WORKERS,
    launch_stagger_seconds: float | str = DEFAULT_LAUNCH_STAGGER_SECONDS,
    limit: int | str = 0,
    exchanges: str | Sequence[str] | None = None,
    instrument_ids: str | Sequence[str] | None = None,
    st_inclusion_policy: str | None = DEFAULT_ST_INCLUSION_POLICY,
    update_strategy: str | None = DEFAULT_UPDATE_STRATEGY,
    include_delisted_backfill: bool | str = False,
    include_correction_notices: bool | str = True,
    include_prior_year_revisions: bool | str = False,
    skip_existing: bool | str = True,
    dry_run: bool | str = False,
    progress_interval_seconds: float | str = DEFAULT_PROGRESS_INTERVAL_SECONDS,
    progress_every_companies: int | str = DEFAULT_PROGRESS_EVERY_COMPANIES,
    log_every_companies: int | str = DEFAULT_LOG_EVERY_COMPANIES,
    log_interval_seconds: float | str = DEFAULT_LOG_INTERVAL_SECONDS,
    max_consecutive_failures: int | str = DEFAULT_MAX_CONSECUTIVE_FAILURES,
    ocr_fallback_enabled: bool | str = True,
    output_root: str | Path | None = None,
    checkpoint_root: str | Path | None = None,
    db_dir: str | Path = "data",
    llm_config: Any = None,
    company_executor: CompanyExecutor | None = None,
    pdf_preparser: PdfPreparser | None = None,
    revision_provider: Any = None,
    reconciler_provider: Any = None,
    progress_callback: ProgressCallback | None = None,
    notify_on_complete: bool = True,
    approval_reference: str = DEFAULT_APPROVAL_REFERENCE,
    run_id: str | None = None,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Run the authoritative company-profile annual batch pipeline."""
    from .batch_auto_orchestrator import (
        AutoRevisionPrepassResult,
        BatchRunFileLock, build_auto_company_execution_context, build_sequenced_fy_queues,
        drain_skipped_after_failure, format_skipped_lock_message, has_queued_candidates,
        normalize_change_tiers, pop_next_eligible_candidate, prepare_batch_worklist,
        reconcile_published_cross_year_snapshot, resolve_target_fiscal_years,
    )
    target_fys = resolve_target_fiscal_years(
        fiscal_year, fiscal_years, db_dir=db_dir,
        output_root=_resolve_path(resolve_default_output_root(output_root), base_dir=base_dir),
        base_dir=base_dir,
    )
    fy, tier_filter = target_fys[-1], normalize_change_tiers(change_tiers)
    conc = _coerce_int(
        concurrency,
        DEFAULT_CONCURRENCY,
        min_value=MIN_CONCURRENCY,
        max_value=MAX_CONCURRENCY,
    )
    pdf_w = _coerce_int(
        pdf_workers,
        DEFAULT_PDF_WORKERS,
        min_value=MIN_PDF_WORKERS,
        max_value=MAX_PDF_WORKERS,
    )
    stagger = _coerce_float(
        launch_stagger_seconds, DEFAULT_LAUNCH_STAGGER_SECONDS, min_value=0.0
    )
    lim = _coerce_int(limit, 0, min_value=0)
    st_policy = _normalize_st_inclusion_policy(st_inclusion_policy)
    strategy = _normalize_update_strategy(update_strategy)
    delisted_backfill = _coerce_bool(include_delisted_backfill, False)
    with_correction_notices = _coerce_bool(include_correction_notices, True)
    with_prior_year_revisions = _coerce_bool(include_prior_year_revisions, False)
    skip_exist = _coerce_bool(skip_existing, True)
    is_dry_run = _coerce_bool(dry_run, False)
    prog_interval = _coerce_float(
        progress_interval_seconds, DEFAULT_PROGRESS_INTERVAL_SECONDS, min_value=1.0
    )
    prog_every = _coerce_int(
        progress_every_companies, DEFAULT_PROGRESS_EVERY_COMPANIES, min_value=1
    )
    log_every = _coerce_int(
        log_every_companies, DEFAULT_LOG_EVERY_COMPANIES, min_value=1
    )
    log_interval = _coerce_float(
        log_interval_seconds, DEFAULT_LOG_INTERVAL_SECONDS, min_value=1.0
    )
    max_consec_fail = _coerce_int(
        max_consecutive_failures, DEFAULT_MAX_CONSECUTIVE_FAILURES, min_value=0
    )
    ocr_enabled = _coerce_bool(ocr_fallback_enabled, True)

    resolved_output_root = _resolve_path(
        resolve_default_output_root(output_root), base_dir=base_dir
    )
    resolved_checkpoint_root = _resolve_path(
        checkpoint_root if checkpoint_root is not None else DEFAULT_BATCH_CHECKPOINT_ROOT,
        base_dir=base_dir,
    )
    resolved_checkpoint_root.mkdir(parents=True, exist_ok=True)
    progress_file = resolved_checkpoint_root / "batch_progress.json"

    now_sh = get_shanghai_time()
    batch_run_id = run_id or f"cp-batch-{fy}-{now_sh.strftime('%Y%m%d%H%M%S')}"
    started_at_iso = now_sh.isoformat()
    started_mono = time.monotonic()

    batch_lock: BatchRunFileLock | None = None
    if not is_dry_run and strategy != "triage_only":
        batch_lock = BatchRunFileLock(resolved_output_root)
        acquired, holder = batch_lock.acquire(run_id=batch_run_id, fiscal_years=target_fys)
        if not acquired:
            msg = format_skipped_lock_message(holder, run_id=batch_run_id, fiscal_years=target_fys)
            if notify_on_complete and progress_callback is not None:
                with contextlib.suppress(Exception):
                    maybe = progress_callback(msg)
                    if asyncio.iscoroutine(maybe) or isinstance(maybe, Awaitable):
                        await asyncio.wait_for(maybe, timeout=15.0)
            return {
                "schema_version": BATCH_PROGRESS_SCHEMA_VERSION, "run_id": batch_run_id,
                "status": "skipped_already_running", "phase": "skipped_already_running",
                "fiscal_year": fy, "fiscal_years": target_fys, "lock_holder": holder or {}, "summary": msg,
            }
    try:
        await worker_context.yield_checkpoint(phase="discovering", completed=0, total=0)
        existing_versions = (
            await asyncio.to_thread(find_existing_document_versions, resolved_output_root)
            if (skip_exist or st_policy == "existing_profiled_st") else {}
        )
        if strategy in {"triage_only", "reconcile_only", "revisions_only"}:
            candidates, pending, prepass = [], [], AutoRevisionPrepassResult()
            skipped_existing = st_skipped_existing = st_candidates = non_st_candidates = non_st_skipped_existing = 0
        else:
            wl = await asyncio.to_thread(
                prepare_batch_worklist, target_fys=target_fys, db_dir=db_dir, exchanges=exchanges,
                instrument_ids=instrument_ids, st_policy=st_policy, delisted_backfill=delisted_backfill,
                existing_versions=existing_versions, skip_exist=skip_exist, strategy=strategy,
                tier_filter=tier_filter, with_correction_notices=with_correction_notices,
                with_prior_year_revisions=with_prior_year_revisions, is_dry_run=is_dry_run, lim=lim,
                output_root=resolved_output_root, checkpoint_root=resolved_checkpoint_root,
                revision_provider=revision_provider, allow_live_rev_provider=(company_executor is None),
                llm_config=llm_config, base_dir=base_dir,
            )
            candidates, pending, prepass = wl["candidates"], wl["pending"], wl["prepass"]
            skipped_existing, st_skipped_existing = int(wl["skipped_existing"]), int(wl["st_skipped_existing"])
            st_candidates = sum(1 for cand in candidates if cand.is_st)
            non_st_candidates = len(candidates) - st_candidates
            non_st_skipped_existing = skipped_existing - st_skipped_existing
    except BaseException:
        if batch_lock is not None:
            batch_lock.release()
        raise

    try:
        return await _execute_batch_body(
            locals(),
            build_auto_company_execution_context=build_auto_company_execution_context,
            build_sequenced_fy_queues=build_sequenced_fy_queues,
            drain_skipped_after_failure=drain_skipped_after_failure,
            has_queued_candidates=has_queued_candidates,
            pop_next_eligible_candidate=pop_next_eligible_candidate,
            reconcile_published_cross_year_snapshot=reconcile_published_cross_year_snapshot,
        )
    finally:
        if batch_lock is not None:
            batch_lock.release()


async def _execute_batch_body(env: dict[str, Any], **ops: Any) -> dict[str, Any]:
    """Run batch pool under held lock (when non-read-only)."""
    globals_need = (
        "batch_run_id", "started_at_iso", "started_mono", "now_sh", "fy", "target_fys", "tier_filter",
        "conc", "pdf_w", "stagger", "lim", "exchanges", "instrument_ids", "st_policy", "strategy",
        "delisted_backfill", "with_correction_notices", "with_prior_year_revisions", "skip_exist",
        "is_dry_run", "prog_interval", "prog_every", "log_every", "log_interval", "max_consec_fail",
        "ocr_enabled", "resolved_output_root", "resolved_checkpoint_root", "progress_file", "db_dir",
        "llm_config", "company_executor", "pdf_preparser", "revision_provider", "reconciler_provider", "progress_callback",
        "notify_on_complete", "approval_reference", "base_dir", "candidates", "pending", "prepass",
        "existing_versions", "skipped_existing", "st_skipped_existing", "st_candidates",
        "non_st_candidates", "non_st_skipped_existing",
    )
    (batch_run_id, started_at_iso, started_mono, now_sh, fy, target_fys, tier_filter,
     conc, pdf_w, stagger, lim, exchanges, instrument_ids, st_policy, strategy,
     delisted_backfill, with_correction_notices, with_prior_year_revisions, skip_exist,
     is_dry_run, prog_interval, prog_every, log_every, log_interval, max_consec_fail,
     ocr_enabled, resolved_output_root, resolved_checkpoint_root, progress_file, db_dir,
     llm_config, company_executor, pdf_preparser, revision_provider, reconciler_provider, progress_callback,
     notify_on_complete, approval_reference, base_dir, candidates, pending, prepass,
     existing_versions, skipped_existing, st_skipped_existing, st_candidates,
     non_st_candidates, non_st_skipped_existing) = (env[k] for k in globals_need)

    target_count = len(pending) + len(prepass.outcomes)
    st_pre = int(getattr(prepass, "st_succeeded_count", 0) or 0)
    st_target_count = sum(1 for cand in pending if cand.is_st) + st_pre
    non_st_target_count = target_count - st_target_count
    succeeded = len(prepass.outcomes)
    failed = 0
    ocr_skipped = 0
    st_succeeded = st_pre
    st_failed = 0
    st_ocr_skipped = 0
    in_flight = 0
    consecutive_failures = 0
    physical_requests = sum(o.physical_requests for o in prepass.outcomes)
    conservative_tokens = sum(o.conservative_tokens for o in prepass.outcomes)
    recoveries = sum(o.recoveries for o in prepass.outcomes)
    mode_counts: dict[str, int] = {}
    for po in prepass.outcomes:
        if po.update_mode:
            mode_counts[po.update_mode] = mode_counts.get(po.update_mode, 0) + 1
    reconciliation_failed_count = 0
    recent_failures: list[dict[str, Any]] = []
    stop_reason: str | None = None
    phase = "running"

    sanitized_params = {
        "fiscal_year": fy, "fiscal_years": list(target_fys), "concurrency": conc,
        "pdf_workers": pdf_w, "launch_stagger_seconds": stagger, "limit": lim,
        "exchanges": sorted(_normalize_exchanges(exchanges) or ()),
        "instrument_ids_count": len(_coerce_str_list(instrument_ids, upper=True)),
        "st_inclusion_policy": st_policy, "update_strategy": strategy,
        "change_tiers": sorted(tier_filter) if tier_filter else None,
        "include_delisted_backfill": delisted_backfill,
        "include_correction_notices": with_correction_notices,
        "include_prior_year_revisions": with_prior_year_revisions,
        "skip_existing": skip_exist, "dry_run": is_dry_run,
        "progress_interval_seconds": prog_interval, "progress_every_companies": prog_every,
        "log_every_companies": log_every, "max_consecutive_failures": max_consec_fail,
        "ocr_fallback_enabled": ocr_enabled, "output_root": str(resolved_output_root),
        "checkpoint_root": str(resolved_checkpoint_root),
    }

    def _build_snapshot(
        current_phase: str,
        *,
        estimated_hours: float | None = None,
    ) -> dict[str, Any]:
        completed = succeeded + failed + ocr_skipped
        elapsed = max(0.0, time.monotonic() - started_mono)
        rate_cph = (completed / (elapsed / 3600.0)) if (completed > 0 and elapsed > 0) else 0.0
        remaining = max(0, target_count - completed)
        eta_hours = (remaining / rate_cph) if (rate_cph > 0 and remaining > 0) else (
            0.0 if remaining == 0 else None
        )
        snap: dict[str, Any] = {
            "schema_version": BATCH_PROGRESS_SCHEMA_VERSION,
            "run_id": batch_run_id,
            "fiscal_year": fy,
            "fiscal_years": list(target_fys),
            "update_strategy": strategy,
            "change_tiers": sorted(tier_filter) if tier_filter else None,
            "mode_counts": dict(mode_counts),
            "auto_revisions_summary": dict(prepass.summary) if prepass.summary else {},
            "reconciliation_failed_count": reconciliation_failed_count,
            "phase": current_phase,
            "started_at": started_at_iso,
            "updated_at": get_shanghai_time().isoformat(),
            "elapsed_seconds": round(elapsed, 2),
            "st_inclusion_policy": st_policy,
            "total_candidates": len(candidates),
            "non_st_candidates": non_st_candidates,
            "st_candidates": st_candidates,
            "skipped_existing": skipped_existing,
            "non_st_skipped_existing": non_st_skipped_existing,
            "st_skipped_existing": st_skipped_existing,
            "target_count": target_count,
            "non_st_target_count": non_st_target_count,
            "st_target_count": st_target_count,
            "completed": completed,
            "succeeded": succeeded,
            "failed": failed,
            "ocr_skipped": ocr_skipped,
            "st_succeeded": st_succeeded,
            "st_failed": st_failed,
            "st_ocr_skipped": st_ocr_skipped,
            "in_flight": in_flight,
            "consecutive_failures": consecutive_failures,
            "rate_cph": round(rate_cph, 2),
            "eta_hours": None if eta_hours is None else round(eta_hours, 2),
            "physical_requests": physical_requests,
            "conservative_tokens": conservative_tokens,
            "recoveries": recoveries,
            "recent_failures": list(recent_failures[-5:]),
            "stop_reason": stop_reason,
            "progress_file": str(progress_file),
            "parameters": sanitized_params,
        }
        if estimated_hours is not None:
            snap["estimated_hours"] = round(estimated_hours, 2)
        return snap

    if strategy == "reconcile_only":
        from .cross_year_reconciler import run_batch_reconcile_only

        inst_arg = _coerce_str_list(instrument_ids, upper=True)
        rec_items = [
            await asyncio.to_thread(
                run_batch_reconcile_only, fiscal_year=tfy, output_root=resolved_output_root,
                instrument_ids=inst_arg, dry_run=is_dry_run, provider=reconciler_provider,
            )
            for tfy in target_fys
        ]
        rec_summary = {
            **rec_items[-1],
            "fiscal_years": list(target_fys),
            "candidate_count": sum(int(r.get("candidate_count", 0)) for r in rec_items),
            "reconciled_count": sum(int(r.get("reconciled_count", 0)) for r in rec_items),
            "skipped_up_to_date": sum(int(r.get("skipped_up_to_date", 0)) for r in rec_items),
            "failed_count": sum(int(r.get("failed_count", 0)) for r in rec_items),
        }
        snap = _build_snapshot("dry_run" if is_dry_run else "completed", estimated_hours=0.0)
        snap["update_strategy"], snap["reconciliation_summary"] = strategy, rec_summary
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase=snap["phase"], completed=int(rec_summary["reconciled_count"]),
            total=int(rec_summary["candidate_count"]), skipped=int(rec_summary["skipped_up_to_date"]),
        )
        summary_text = format_batch_progress_message(snap)
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "dry_run" if is_dry_run else "success", "summary": summary_text}

    if strategy == "revisions_only":
        from .batch_auto_orchestrator import run_revisions_only_multi_fy

        rev_summary = await asyncio.to_thread(
            run_revisions_only_multi_fy, target_fys=target_fys,
            db_dir=_resolve_path(db_dir, base_dir=base_dir), output_root=resolved_output_root,
            checkpoint_root=resolved_checkpoint_root,
            instrument_ids=_coerce_str_list(instrument_ids, upper=True),
            include_correction_notices=with_correction_notices,
            include_prior_year_revisions=with_prior_year_revisions, dry_run=is_dry_run,
            exchanges=_normalize_exchanges(exchanges), max_items=lim,
            revision_provider=revision_provider, allow_live_provider=(company_executor is None),
            llm_config=llm_config,
        )
        snap = _build_snapshot("dry_run" if is_dry_run else "completed", estimated_hours=0.0)
        snap["update_strategy"], snap["revisions_summary"] = strategy, rev_summary
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase=snap["phase"], completed=int(rev_summary["pending_full_revision_count"]),
            total=int(rev_summary["pending_full_revision_count"]), skipped=int(rev_summary["skipped_current"]),
        )
        summary_text = format_batch_progress_message(snap)
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "dry_run" if is_dry_run else "success", "summary": summary_text}

    if strategy == "triage_only":
        from .change_triage import run_batch_triage

        triage_universe = await asyncio.to_thread(
            discover_triage_universe,
            db_dir=db_dir,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            st_inclusion_policy=st_policy,
            include_delisted_backfill=delisted_backfill,
            existing_profiled_instruments=(
                existing_versions.keys() if st_policy == "existing_profiled_st" else None
            ),
            base_dir=base_dir,
        )
        triage_ids = triage_universe[:lim] if lim > 0 else triage_universe
        triage_reports, triage_summary = await asyncio.to_thread(
            run_batch_triage,
            triage_ids,
            fiscal_year=fy,
            db_dir=_resolve_path(db_dir, base_dir=base_dir),
            output_root=resolved_output_root,
            include_delisted_backfill=delisted_backfill,
        )
        by_mode = triage_summary.get("by_mode") or {}
        logger.info(
            "[CompanyProfileBatch] triage_only run_id=%s fiscal_year=%d total=%d "
            "R0=%d R1=%d I1=%d F1=%d F2=%d L0=%d st=%d degraded_fin=%d negated=%d",
            batch_run_id, fy, triage_summary["total_evaluated"],
            by_mode.get("R0", 0), by_mode.get("R1", 0), by_mode.get("I1", 0),
            by_mode.get("F1", 0), by_mode.get("F2", 0), by_mode.get("L0", 0),
            triage_summary.get("st_count", 0),
            triage_summary.get("degraded_financial_count", 0),
            triage_summary.get("negated_boilerplate_total", 0),
        )
        snap = _build_snapshot("dry_run" if is_dry_run else "completed", estimated_hours=0.0)
        snap["update_strategy"] = strategy
        snap["triage_summary"] = triage_summary
        snap["triage_report_count"] = len(triage_reports)
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase=snap["phase"], completed=len(triage_reports), total=len(triage_reports), skipped=skipped_existing
        )
        summary_text = format_batch_progress_message(snap)
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "dry_run" if is_dry_run else "success", "summary": summary_text}

    if is_dry_run:
        # Calibrated from S3 (concurrency 10 -> ~14-16 cph; concurrency 16 -> ~20-24 cph).
        est_cph = max(1.0, conc * 1.4)
        est_hours = (target_count / est_cph) if target_count > 0 else 0.0
        snap = _build_snapshot("dry_run", estimated_hours=est_hours)
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase="dry_run",
            completed=0,
            total=target_count,
            skipped=skipped_existing,
        )
        summary_text = format_batch_progress_message(snap)
        logger.info(
            "[CompanyProfileBatch] dry_run run_id=%s fiscal_year=%d st_policy=%s "
            "total_candidates=%d (non_st=%d st=%d) skipped_existing=%d (non_st=%d st=%d) "
            "pending=%d (non_st=%d st=%d) est_hours=%.1f output_root=%s",
            batch_run_id,
            fy,
            st_policy,
            len(candidates),
            non_st_candidates,
            st_candidates,
            skipped_existing,
            non_st_skipped_existing,
            st_skipped_existing,
            target_count,
            non_st_target_count,
            st_target_count,
            est_hours,
            resolved_output_root,
        )
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "dry_run", "summary": summary_text}

    if not pending:
        snap = _build_snapshot("completed")
        _write_json_atomic(progress_file, snap)
        await worker_context.yield_checkpoint(
            phase="completed", completed=succeeded, total=target_count,
            succeeded=succeeded, failed=failed, skipped=skipped_existing,
        )
        summary_text = format_batch_progress_message(snap)
        logger.info(
            "[CompanyProfileBatch] completed_empty run_id=%s st_policy=%s total_candidates=%d skipped=%d prepass_succeeded=%d",
            batch_run_id, st_policy, len(candidates), skipped_existing, succeeded,
        )
        if notify_on_complete:
            await _emit_progress(progress_callback, snap)
        return {**snap, "status": "success", "summary": summary_text}

    # Prepare default authoritative execution wiring once per batch.
    extract_snap: dict[str, Any] = {}
    review_snap: dict[str, Any] = {}
    resolved_llm_config = llm_config
    if company_executor is None:
        resolved_output_root.mkdir(parents=True, exist_ok=True)
        if resolved_llm_config is None:
            resolved_llm_config = UnifiedConfigManager("config").get_llm_config()
        extract_snap = logical_route_snapshot(
            resolved_llm_config, "semantic_extraction", member_timeout_envelope=True
        )
        review_snap = logical_route_snapshot(
            resolved_llm_config, "workpaper_review", member_timeout_envelope=True
        )

    knowledge_cutoff_date = now_sh.date()
    pdf_semaphore = asyncio.Semaphore(pdf_w)

    async def _run_one(cand: BatchCandidate) -> CompanyBatchOutcome:
        t0 = time.monotonic()
        if company_executor is not None:
            if pdf_preparser is not None:
                async with pdf_semaphore:
                    parsed = await asyncio.to_thread(pdf_preparser, cand, ocr_enabled)
                p_status = str(parsed.get("status") or "ready")
                if p_status == "ocr_required_skipped":
                    return CompanyBatchOutcome(
                        instrument_id=cand.instrument_id,
                        name=cand.name,
                        outcome="ocr_required_skipped",
                        elapsed_seconds=round(time.monotonic() - t0, 3),
                        error=str(parsed.get("reason") or "document_zero_native_text"),
                    )
                if p_status != "ready":
                    return CompanyBatchOutcome(
                        instrument_id=cand.instrument_id,
                        name=cand.name,
                        outcome="failed",
                        elapsed_seconds=round(time.monotonic() - t0, 3),
                        error=str(parsed.get("reason") or "pdf_preparse_failed"),
                    )
            try:
                raw = await company_executor(
                    cand, resolved_output_root, resolved_checkpoint_root
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                return CompanyBatchOutcome(
                    instrument_id=cand.instrument_id, name=cand.name, outcome="failed",
                    elapsed_seconds=round(time.monotonic() - t0, 3),
                    fiscal_year=int(cand.fiscal_year),
                    error=f"{type(exc).__name__}: {str(exc)[:300]}",
                )
            out = _coerce_outcome(cand, raw, time.monotonic() - t0)
            recon: dict[str, Any] = {}
            if strategy in {"auto", "incremental_only", "full_only"} and out.outcome == "succeeded" and out.update_mode in {"I1", "F1", "F2"}:
                recon = await asyncio.to_thread(
                    ops["reconcile_published_cross_year_snapshot"], cand,
                    output_root=resolved_output_root,
                    update_mode=(out.update_mode or "I1"),
                    reconciler_provider=reconciler_provider,
                )
            return CompanyBatchOutcome(
                instrument_id=out.instrument_id, name=out.name, outcome=out.outcome,
                elapsed_seconds=out.elapsed_seconds, physical_requests=out.physical_requests,
                conservative_tokens=out.conservative_tokens, recoveries=out.recoveries,
                review_status=out.review_status, error=out.error, fiscal_year=int(cand.fiscal_year),
                update_mode=out.update_mode, change_tier=out.change_tier,
                evolution_id=recon.get("evolution_id"),
                reconciliation_status=recon.get("reconciliation_status"),
                reconciliation_error=recon.get("error"),
            )
        auto_ctx = None
        if strategy in {"auto", "incremental_only", "full_only"}:
            ov = prepass.escalated_overrides.get((cand.instrument_id, int(cand.fiscal_year)))
            auto_ctx = await asyncio.to_thread(
                ops["build_auto_company_execution_context"], cand,
                output_root=resolved_output_root, db_dir=db_dir,
                include_delisted_backfill=delisted_backfill,
                forced_update_mode=ov[0] if ov else None,
                forced_change_tier=ov[1] if ov else None, base_dir=base_dir,
            )
            if tier_filter is not None and auto_ctx.change_tier not in tier_filter:
                return CompanyBatchOutcome(
                    instrument_id=cand.instrument_id, name=cand.name, outcome="skipped_by_tier",
                    elapsed_seconds=0.0, fiscal_year=int(cand.fiscal_year),
                    update_mode=auto_ctx.update_mode, change_tier=auto_ctx.change_tier,
                )
        out = await _execute_single_company_default(
            batch_run_id=(f"{batch_run_id}-fy{cand.fiscal_year}" if len(target_fys) > 1 else batch_run_id),
            candidate=cand, output_root=resolved_output_root, checkpoint_root=resolved_checkpoint_root,
            extract_snapshot=extract_snap, review_snapshot=review_snap, llm_config=resolved_llm_config,
            knowledge_cutoff=knowledge_cutoff_date, pdf_semaphore=pdf_semaphore,
            ocr_fallback_enabled=ocr_enabled, pdf_preparser=pdf_preparser,
            approval_reference=approval_reference,
            cross_year_strategy=(auto_ctx.cross_year_strategy if auto_ctx else None),
            update_metadata=(auto_ctx.update_metadata if auto_ctx else None),
            company_budget=(auto_ctx.company_budget if auto_ctx else None),
        )
        recon: dict[str, Any] = {}
        if strategy in {"auto", "incremental_only", "full_only"} and out.outcome == "succeeded" and (auto_ctx is None or auto_ctx.update_mode != "initial"):
            recon = await asyncio.to_thread(
                ops["reconcile_published_cross_year_snapshot"], cand,
                output_root=resolved_output_root,
                update_mode=(auto_ctx.update_mode if auto_ctx else "I1"),
                regime_summary=(auto_ctx.regime_summary if auto_ctx else None),
                reconciler_provider=reconciler_provider,
            )
        return CompanyBatchOutcome(
            instrument_id=out.instrument_id, name=out.name, outcome=out.outcome,
            elapsed_seconds=out.elapsed_seconds, physical_requests=out.physical_requests,
            conservative_tokens=out.conservative_tokens, recoveries=out.recoveries,
            review_status=out.review_status, error=out.error, fiscal_year=int(cand.fiscal_year),
            update_mode=(auto_ctx.update_mode if auto_ctx else None),
            change_tier=(auto_ctx.change_tier if auto_ctx else None),
            evolution_id=recon.get("evolution_id"),
            reconciliation_status=recon.get("reconciliation_status"),
            reconciliation_error=recon.get("error"),
        )

    logger.info(
        "[CompanyProfileBatch] start run_id=%s fiscal_year=%d st_policy=%s total=%d (non_st=%d st=%d) skipped=%d target=%d conc=%d pdf_w=%d stagger=%.1fs out=%s",
        batch_run_id, fy, st_policy, len(candidates), non_st_candidates, st_candidates,
        skipped_existing, target_count, conc, pdf_w, stagger, resolved_output_root,
    )
    init_snap = _build_snapshot("running")
    _write_json_atomic(progress_file, init_snap)
    await _emit_progress(progress_callback, init_snap)

    fy_queues, inst_order = ops["build_sequenced_fy_queues"](pending)
    active_insts: set[str] = set()
    active: dict[asyncio.Task[CompanyBatchOutcome], BatchCandidate] = {}
    last_launch_mono: float | None = None
    last_push_mono = started_mono
    last_push_completed = 0
    last_log_mono = started_mono
    last_log_completed = 0
    circuit_broken = False

    async def _handle_completed_task(
        task: asyncio.Task[CompanyBatchOutcome],
        cand: BatchCandidate,
    ) -> None:
        nonlocal succeeded, failed, ocr_skipped, in_flight, reconciliation_failed_count
        nonlocal target_count, st_target_count, non_st_target_count
        nonlocal st_succeeded, st_failed, st_ocr_skipped
        nonlocal consecutive_failures, physical_requests, conservative_tokens, recoveries
        nonlocal last_push_mono, last_push_completed, last_log_mono, last_log_completed
        nonlocal circuit_broken, stop_reason, phase

        in_flight = max(0, in_flight - 1)
        active_insts.discard(cand.instrument_id)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            outcome = CompanyBatchOutcome(
                instrument_id=cand.instrument_id,
                name=cand.name,
                outcome="failed",
                elapsed_seconds=0.0,
                error=f"{type(exc).__name__}: {str(exc)[:300]}",
            )
        else:
            outcome = task.result()

        physical_requests += outcome.physical_requests
        conservative_tokens += outcome.conservative_tokens
        recoveries += outcome.recoveries
        if outcome.update_mode and outcome.outcome != "skipped_by_tier":
            mode_counts[outcome.update_mode] = mode_counts.get(outcome.update_mode, 0) + 1
        if outcome.reconciliation_status == "failed_pending_retry":
            reconciliation_failed_count += 1

        if outcome.outcome == "succeeded":
            succeeded += 1
            if cand.is_st:
                st_succeeded += 1
            consecutive_failures = 0
        elif outcome.outcome == "ocr_required_skipped":
            ocr_skipped += 1
            if cand.is_st:
                st_ocr_skipped += 1
        elif outcome.outcome == "skipped_by_tier":
            target_count = max(0, target_count - 1)
            if cand.is_st:
                st_target_count = max(0, st_target_count - 1)
            else:
                non_st_target_count = max(0, non_st_target_count - 1)
        else:
            failed += 1
            if cand.is_st:
                st_failed += 1
            consecutive_failures += 1
            recent_failures.append(
                {
                    "instrument_id": outcome.instrument_id,
                    "name": outcome.name,
                    "reason": outcome.error or "failed",
                    "at": get_shanghai_time().isoformat(),
                }
            )
            if len(recent_failures) > 20:
                del recent_failures[:-20]
            for skipped_out in ops["drain_skipped_after_failure"](
                fy_queues, cand.instrument_id, int(cand.fiscal_year)
            ):
                failed += 1
                if cand.is_st:
                    st_failed += 1
                recent_failures.append(
                    {"instrument_id": skipped_out.instrument_id, "name": skipped_out.name,
                     "reason": skipped_out.error or "prior_fy_failed", "at": get_shanghai_time().isoformat()}
                )

        completed = succeeded + failed + ocr_skipped
        logger.info(
            "[CompanyProfileBatch] company_done run_id=%s inst=%s outcome=%s elapsed=%.1fs %d/%d succ=%d fail=%d ocr=%d req=%d tok=%d rec=%d%s",
            batch_run_id, outcome.instrument_id, outcome.outcome, outcome.elapsed_seconds,
            completed, target_count, succeeded, failed, ocr_skipped,
            outcome.physical_requests, outcome.conservative_tokens, outcome.recoveries,
            f" error={outcome.error}" if outcome.error else "",
        )

        if max_consec_fail > 0 and consecutive_failures >= max_consec_fail:
            circuit_broken = True
            phase = "circuit_broken"
            stop_reason = f"circuit_breaker:consecutive_failures={consecutive_failures}"

        snap = _build_snapshot(phase)
        _write_json_atomic(progress_file, snap)

        now_mono = time.monotonic()
        if (
            completed - last_log_completed >= log_every
            or (now_mono - last_log_mono >= log_interval and completed > last_log_completed)
            or circuit_broken
        ):
            last_log_completed = completed
            last_log_mono = now_mono
            logger.info(
                "[CompanyProfileBatch] summary run_id=%s phase=%s %d/%d (%.1f%%) succ=%d fail=%d ocr=%d inflight=%d rate=%.1f/hr elapsed=%.1fs eta=%s req=%d tok=%d rec=%d",
                batch_run_id, snap["phase"], completed, target_count,
                (completed / target_count * 100.0) if target_count else 100.0,
                succeeded, failed, ocr_skipped, in_flight, snap["rate_cph"],
                snap["elapsed_seconds"], snap["eta_hours"], physical_requests, conservative_tokens, recoveries,
            )

        await worker_context.yield_checkpoint(
            phase=snap["phase"],
            completed=completed,
            total=target_count,
            succeeded=succeeded,
            failed=failed,
            skipped=skipped_existing,
            ocr_skipped=ocr_skipped,
            in_flight=in_flight,
            rate_cph=snap["rate_cph"],
            eta_hours=snap["eta_hours"],
        )

        if not circuit_broken and (
            completed - last_push_completed >= prog_every
            or (now_mono - last_push_mono >= prog_interval and completed > last_push_completed)
        ):
            last_push_completed = completed
            last_push_mono = now_mono
            await _emit_progress(progress_callback, snap)

    try:
        while (ops["has_queued_candidates"](fy_queues) and not circuit_broken) or active:
            while ops["has_queued_candidates"](fy_queues) and not circuit_broken and len(active) < conc:
                if stagger > 0 and last_launch_mono is not None:
                    wait_sec = stagger - (time.monotonic() - last_launch_mono)
                    if wait_sec > 0:
                        if active:
                            done, _ = await asyncio.wait(
                                list(active.keys()), timeout=wait_sec,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            for finished in done:
                                cand = active.pop(finished)
                                await _handle_completed_task(finished, cand)
                            if circuit_broken:
                                break
                            continue
                        await asyncio.sleep(wait_sec)
                if circuit_broken:
                    break
                next_cand = ops["pop_next_eligible_candidate"](fy_queues, inst_order, active_insts)
                if next_cand is None:
                    break
                task = asyncio.create_task(_run_one(next_cand))
                active[task] = next_cand
                in_flight += 1
                last_launch_mono = time.monotonic()
                await worker_context.yield_checkpoint(
                    phase=phase,
                    completed=succeeded + failed + ocr_skipped,
                    total=target_count,
                    succeeded=succeeded,
                    failed=failed,
                    skipped=skipped_existing,
                    ocr_skipped=ocr_skipped,
                    in_flight=in_flight,
                )

            if circuit_broken:
                for pending_task in list(active.keys()):
                    pending_task.cancel()
                if active:
                    await asyncio.gather(*active.keys(), return_exceptions=True)
                    active.clear()
                    in_flight = 0
                break

            if active:
                done, _ = await asyncio.wait(
                    list(active.keys()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for finished in done:
                    cand = active.pop(finished)
                    await _handle_completed_task(finished, cand)
                    if circuit_broken:
                        break
    except asyncio.CancelledError:
        for pending_task in list(active.keys()):
            pending_task.cancel()
        if active:
            with contextlib.suppress(Exception):
                await asyncio.gather(*active.keys(), return_exceptions=True)
            active.clear()
        in_flight = 0
        phase = "stopped"
        stop_reason = "operator_stop_or_cancelled"
        stopped_snap = _build_snapshot("stopped")
        _write_json_atomic(progress_file, stopped_snap)
        logger.warning(
            "[CompanyProfileBatch] stopped run_id=%s completed=%d/%d succeeded=%d "
            "failed=%d ocr_skipped=%d elapsed=%.1fs",
            batch_run_id,
            stopped_snap["completed"],
            target_count,
            succeeded,
            failed,
            ocr_skipped,
            stopped_snap["elapsed_seconds"],
        )
        with contextlib.suppress(BaseException):
            await _emit_progress(progress_callback, stopped_snap, timeout_seconds=10.0)
        raise

    if circuit_broken:
        final_snap = _build_snapshot("circuit_broken")
        final_status = "circuit_broken"
    else:
        phase = "completed"
        final_snap = _build_snapshot("completed")
        final_status = "success" if failed == 0 else "partial"

    _write_json_atomic(progress_file, final_snap)
    await worker_context.yield_checkpoint(
        phase=final_snap["phase"],
        completed=final_snap["completed"],
        total=target_count,
        succeeded=succeeded,
        failed=failed,
        skipped=skipped_existing,
        ocr_skipped=ocr_skipped,
        in_flight=0,
        rate_cph=final_snap["rate_cph"],
        eta_hours=0.0,
    )
    summary_text = format_batch_progress_message(final_snap)
    logger.info(
        "[CompanyProfileBatch] finished run_id=%s status=%s st_policy=%s completed=%d/%d succ=%d(st=%d) fail=%d(st=%d) ocr=%d(st=%d) elapsed=%.1fs req=%d tok=%d rec=%d",
        batch_run_id, final_status, st_policy, final_snap["completed"], target_count,
        succeeded, st_succeeded, failed, st_failed, ocr_skipped, st_ocr_skipped,
        final_snap["elapsed_seconds"], physical_requests, conservative_tokens, recoveries,
    )
    if circuit_broken or notify_on_complete:
        await _emit_progress(progress_callback, final_snap)
    return {**final_snap, "status": final_status, "summary": summary_text}

def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Company-profile annual batch isolated worker entrypoint"
    )
    parser.add_argument(
        "--worker",
        type=Path,
        required=True,
        help="Path to per-company worker_spec.json",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return _run_single_company_worker(args.worker)
