"""Resumable Sina/THS L1 local-core financial import into financials.db."""

from __future__ import annotations

import inspect
import logging
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from research.financial_coverage_audit import DEFAULT_REQUIRED_CANONICAL_FACTS
from research.financial_l1_full_import_reporting import (
    COMPLETED_BATCH_STATUSES,
    DEFAULT_CLI_LOG_ROOT,
    DEFAULT_SCHEDULER_LOG_ROOT,
    _batch_index_set,
    _drop_review_batch,
    _review_batch_indexes,
    append_progress_line,
    apply_batch_status_to_progress,
    find_resumable_full_import_log_dir,
    full_import_run_is_resumable,
    load_progress,
    progress_path,
    read_json,
    resolve_full_import_log_dir,
    save_progress,
    selected_batches,
    setup_logging,
    write_json,
)
from research.financial_local_core_dryrun import (
    DEFAULT_SOURCE_ORDER,
    dryrun_console_summary,
    parse_accepted_source_gaps,
    parse_dryrun_targets,
    run_local_core_dryrun,
)
from research.financial_local_core_manifest import (
    DEFAULT_EXCHANGES,
    build_local_core_import_manifest,
    collect_target_instruments,
    load_financial_disclosure_events,
    manifest_console_summary,
    parse_report_periods,
    parse_required_canonical_facts,
    write_batch_target_files,
    write_target_file,
)
from research.financial_source_field_mapping import MAPPING_VERSION
from research.financial_statements_sync import build_financial_report_periods


LOGGER = logging.getLogger(__name__)

DEFAULT_ACCEPTED_SOURCE_GAPS = (
    "920020.BJ:2024-09-30:total_assets,total_liabilities,equity_parent",
    "920027.BJ:2024-09-30:total_assets,total_liabilities,equity_parent",
    "920028.BJ:2024-09-30:total_assets,total_liabilities,equity_parent",
    "920045.BJ:2024-09-30:total_assets,total_liabilities,equity_parent",
    (
        "688807.SH:2024-09-30:total_assets,total_liabilities,equity_parent:"
        "pre_listing_incomplete_structured_statement"
    ),
    (
        "688809.SH:2024-09-30:total_assets,total_liabilities,equity_parent:"
        "pre_listing_incomplete_structured_statement"
    ),
    (
        "688816.SH:2024-09-30:total_assets,total_liabilities,equity_parent:"
        "pre_listing_incomplete_structured_statement"
    ),
    (
        "688818.SH:2024-09-30:total_assets,total_liabilities,equity_parent:"
        "pre_listing_incomplete_structured_statement"
    ),
)
DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES = ("BSE",)


async def _initialize_manager_lightweight(manager: Any) -> None:
    """Initialize DataManager in lightweight research-only mode when supported."""
    initialize = getattr(manager, "initialize")
    try:
        parameters = inspect.signature(initialize).parameters
    except (TypeError, ValueError):
        parameters = {}
    supports_kwargs = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    if (
        "include_data_sources" in parameters
        or "load_progress" in parameters
        or supports_kwargs
    ):
        await initialize(include_data_sources=False, load_progress=False)
        return
    await initialize()


def target_has_required_facts(
    db_path: Path,
    *,
    instrument_id: str,
    report_period: str,
    required_canonical_facts: Sequence[str],
) -> bool:
    if not db_path.exists():
        return False
    required = {str(fact) for fact in required_canonical_facts if str(fact)}
    if not required:
        return True
    placeholders = ",".join("?" for _ in required)
    with closing(sqlite3.connect(db_path)) as conn:
        available = {
            str(row[0])
            for row in conn.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type IN ('table', 'view')
                  AND name IN (
                    'financial_numeric_facts_hot',
                    'financial_numeric_facts_history',
                    'financial_numeric_facts'
                  )
                """
            ).fetchall()
        }
        if {
            "financial_numeric_facts_hot",
            "financial_numeric_facts_history",
        }.issubset(available):
            source_sql = (
                "SELECT * FROM financial_numeric_facts_hot "
                "UNION ALL "
                "SELECT * FROM financial_numeric_facts_history"
            )
        elif "financial_numeric_facts" in available:
            source_sql = "SELECT * FROM financial_numeric_facts"
        else:
            return False
        query = (
            "SELECT DISTINCT canonical_fact_name "
            f"FROM ({source_sql}) "
            "WHERE instrument_id = ? AND report_period = ? "
            f"AND canonical_fact_name IN ({placeholders}) "
            "AND fact_value IS NOT NULL"
        )
        rows = conn.execute(
            query,
            [instrument_id, report_period, *sorted(required)],
        ).fetchall()
    present = {str(row[0]) for row in rows if row and row[0]}
    return required.issubset(present)


def split_ready_existing_targets(
    db_path: Path,
    *,
    targets: Sequence[Any],
    report_periods: Sequence[str],
    required_canonical_facts: Sequence[str],
) -> tuple[List[Any], List[Any]]:
    """Split targets into already-ready and pending groups using local facts."""
    ready_targets: List[Any] = []
    pending_targets: List[Any] = []
    for target in targets:
        instrument_id = str(getattr(target, "instrument_id", "") or "")
        if instrument_id and all(
            target_has_required_facts(
                db_path,
                instrument_id=instrument_id,
                report_period=str(report_period),
                required_canonical_facts=required_canonical_facts,
            )
            for report_period in report_periods
        ):
            ready_targets.append(target)
        else:
            pending_targets.append(target)
    return ready_targets, pending_targets


def accepted_source_gaps_from_manifest_lifecycle(
    manifest: Dict[str, Any],
    *,
    required_canonical_facts: Sequence[str],
) -> Dict[tuple[str, str], Dict[str, Any]]:
    """Treat manifest lifecycle exclusions as accepted readback gaps."""
    required = {str(fact) for fact in required_canonical_facts if str(fact)}
    accepted: Dict[tuple[str, str], Dict[str, Any]] = {}
    if not required:
        return accepted
    for target in manifest.get("targets") or []:
        instrument_id = str(target.get("instrument_id") or "")
        if not instrument_id:
            continue
        for item in target.get("excluded_report_periods") or []:
            report_period = str(item.get("report_period") or "")
            classification = str(item.get("classification") or "")
            if not report_period or not classification:
                continue
            entry = accepted.setdefault(
                (instrument_id, report_period),
                {"facts": set(), "classification": classification},
            )
            entry["facts"].update(required)
            if entry["classification"] != classification:
                entry["classification"] = "mixed_lifecycle_exclusion"
    return accepted


def merge_accepted_source_gaps(
    base: Dict[tuple[str, str], Dict[str, Any]],
    extra: Dict[tuple[str, str], Dict[str, Any]],
) -> Dict[tuple[str, str], Dict[str, Any]]:
    merged = dict(base)
    for key, item in extra.items():
        entry = merged.setdefault(
            key,
            {
                "facts": set(),
                "classification": item.get("classification"),
            },
        )
        entry["facts"].update(set(item.get("facts") or set()))
        classification = item.get("classification")
        if classification and entry.get("classification") != classification:
            entry["classification"] = "mixed_accepted_source_gap"
    return merged


async def build_or_load_manifest(
    *,
    log_dir: Path,
    report_periods: Sequence[str],
    exchanges: Sequence[str],
    limit_per_exchange: Optional[int],
    batch_size: int,
    mapping_version: str,
    required_canonical_facts: Sequence[str],
    financial_disclosure_events: Optional[Sequence[Dict[str, Any]]],
    instrument_master_governance_enabled: bool,
    resume: bool,
) -> Dict[str, Any]:
    manifest_path = log_dir / "manifest.json"
    if resume and manifest_path.exists():
        LOGGER.info("[FinancialL1FullImport] loading existing manifest path=%s", manifest_path)
        return read_json(manifest_path)

    LOGGER.info(
        "[FinancialL1FullImport] building manifest exchanges=%s report_periods=%s "
        "batch_size=%s limit_per_exchange=%s",
        list(exchanges),
        list(report_periods),
        batch_size,
        limit_per_exchange,
    )
    from data_manager import data_manager

    await _initialize_manager_lightweight(data_manager)
    try:
        instrument_master_governance = None
        if instrument_master_governance_enabled:
            ensure_master = getattr(data_manager, "ensure_instrument_master_fresh", None)
            if ensure_master is not None:
                instrument_master_governance = await ensure_master(
                    list(exchanges),
                    job_name="financial_l1_full_import",
                    job_type="current",
                )
        instruments_by_exchange = await collect_target_instruments(
            data_manager.db_ops,
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
        )
        manifest = build_local_core_import_manifest(
            instruments_by_exchange=instruments_by_exchange,
            storage=data_manager.research_storage,
            report_periods=report_periods,
            mapping_version=mapping_version,
            required_canonical_facts=required_canonical_facts,
            batch_size=batch_size,
            financial_disclosure_events=financial_disclosure_events,
        )
        if instrument_master_governance is not None:
            manifest["instrument_master_governance"] = instrument_master_governance
    finally:
        close = getattr(data_manager, "close", None)
        if close is not None:
            await close()

    write_json(manifest_path, manifest)
    write_target_file(log_dir / "targets.txt", manifest["target_lines"])
    batch_files = write_batch_target_files(log_dir / "batches", manifest["batches"])
    manifest["batch_target_files"] = batch_files
    write_json(manifest_path, manifest)
    write_json(
        log_dir / "manifest_summary.json",
        manifest_console_summary(
            manifest,
            output_path=manifest_path,
            target_output_path=log_dir / "targets.txt",
            batch_target_dir=log_dir / "batches",
        ),
    )
    return manifest


async def run_full_import(
    *,
    log_dir: Path,
    db_path: Path,
    report_periods: Sequence[str],
    exchanges: Sequence[str],
    limit_per_exchange: Optional[int],
    batch_size: int,
    mapping_version: str,
    source_order: Sequence[str],
    required_canonical_facts: Sequence[str],
    financial_disclosure_events: Optional[Sequence[Dict[str, Any]]],
    accepted_source_gap_specs: Sequence[str],
    accepted_source_gap_exchanges: Sequence[str],
    continue_on_needs_review: bool,
    skip_ready_targets: bool,
    request_interval_seconds: float,
    request_timeout_seconds: float,
    instrument_master_governance_enabled: bool,
    resume: bool,
    manifest_only: bool,
    start_batch: Optional[int],
    end_batch: Optional[int],
    max_batches: Optional[int],
) -> Dict[str, Any]:
    log_dir.mkdir(parents=True, exist_ok=True)
    setup_logging(log_dir)
    started = time.perf_counter()
    LOGGER.info(
        "[FinancialL1FullImport] start log_dir=%s db_path=%s resume=%s manifest_only=%s",
        log_dir,
        db_path,
        resume,
        manifest_only,
    )
    append_progress_line(log_dir, f"START db_path={db_path}")

    manifest = await build_or_load_manifest(
        log_dir=log_dir,
        report_periods=report_periods,
        exchanges=exchanges,
        limit_per_exchange=limit_per_exchange,
        batch_size=batch_size,
        mapping_version=mapping_version,
        required_canonical_facts=required_canonical_facts,
        financial_disclosure_events=financial_disclosure_events,
        instrument_master_governance_enabled=instrument_master_governance_enabled,
        resume=resume,
    )
    if manifest.get("status") == "blocked":
        raise RuntimeError("Manifest is blocked; inspect manifest.json before import")
    if manifest_only:
        LOGGER.info("[FinancialL1FullImport] manifest-only complete")
        append_progress_line(log_dir, "MANIFEST_ONLY_COMPLETE")
        return {"status": "manifest_ready", "manifest": manifest, "log_dir": str(log_dir)}

    progress = load_progress(log_dir) if resume else {
        "completed_batches": [],
        "failed_batches": [],
        "batch_results": [],
    }
    completed = {int(item) for item in progress.get("completed_batches") or []}
    accepted_source_gaps = merge_accepted_source_gaps(
        parse_accepted_source_gaps(accepted_source_gap_specs),
        accepted_source_gaps_from_manifest_lifecycle(
            manifest,
            required_canonical_facts=required_canonical_facts,
        ),
    )
    batches = selected_batches(
        manifest.get("batches") or [],
        start_batch=start_batch,
        end_batch=end_batch,
        max_batches=max_batches,
    )
    LOGGER.info(
        "[FinancialL1FullImport] import batches selected=%s completed=%s target_count=%s",
        len(batches),
        len(completed),
        manifest.get("target_count"),
    )

    failed = False
    for batch in batches:
        batch_index = int(batch.get("batch_index") or 0)
        batch_name = f"batch_{batch_index:04d}"
        if batch_index in completed:
            LOGGER.info("[FinancialL1FullImport] skip completed %s", batch_name)
            append_progress_line(log_dir, f"SKIP {batch_name}")
            continue
        target_lines = batch.get("target_lines") or []
        targets = parse_dryrun_targets(target_lines)
        skipped_ready_targets: List[Any] = []
        if skip_ready_targets:
            skipped_ready_targets, targets = split_ready_existing_targets(
                db_path,
                targets=targets,
                report_periods=report_periods,
                required_canonical_facts=required_canonical_facts,
            )
            if skipped_ready_targets:
                LOGGER.info(
                    "[FinancialL1FullImport] batch %s skip ready targets=%s pending=%s",
                    batch_name,
                    len(skipped_ready_targets),
                    len(targets),
                )
        if not targets:
            result = {
                "status": "success",
                "target_count": 0,
                "skipped_ready_target_count": len(skipped_ready_targets),
                "ready_read_count": len(skipped_ready_targets) * len(report_periods),
                "accepted_source_gap_reads": [],
                "blocking_not_ready_reads": [],
                "elapsed_seconds": 0.0,
                "batch_index": batch_index,
                "batch_name": batch_name,
                "batch_elapsed_seconds": 0.0,
            }
            write_json(log_dir / f"{batch_name}.json", result)
            write_json(log_dir / f"{batch_name}_summary.json", result)
            apply_batch_status_to_progress(
                progress,
                batch_index=batch_index,
                status="success",
                continue_on_needs_review=continue_on_needs_review,
                evidence_path=str(log_dir / f"{batch_name}.json"),
            )
            completed = _batch_index_set(progress.get("completed_batches") or [])
            progress.setdefault("batch_results", []).append(
                {
                    "batch_index": batch_index,
                    "status": "success",
                    "target_count": 0,
                    "skipped_ready_target_count": len(skipped_ready_targets),
                    "ready_read_count": result["ready_read_count"],
                    "blocking_not_ready_read_count": 0,
                    "accepted_source_gap_read_count": 0,
                    "elapsed_seconds": 0.0,
                    "evidence_path": str(log_dir / f"{batch_name}.json"),
                }
            )
            append_progress_line(
                log_dir,
                f"DONE {batch_name} status=success skipped_ready_targets={len(skipped_ready_targets)}",
            )
            save_progress(log_dir, progress)
            continue
        batch_started = time.perf_counter()
        LOGGER.info(
            "[FinancialL1FullImport] batch start %s targets=%s exchanges=%s profiles=%s",
            batch_name,
            len(targets),
            batch.get("target_count_by_exchange"),
            batch.get("target_count_by_profile"),
        )
        append_progress_line(log_dir, f"START {batch_name} targets={len(targets)}")
        result = await run_local_core_dryrun(
            targets=targets,
            report_periods=report_periods,
            db_path=db_path,
            mapping_version=mapping_version,
            source_order=source_order,
            required_canonical_facts=required_canonical_facts,
            request_interval_seconds=request_interval_seconds,
            request_timeout_seconds=request_timeout_seconds,
            accepted_source_gaps=accepted_source_gaps,
            accepted_source_gap_exchanges=accepted_source_gap_exchanges,
        )
        result["batch_index"] = batch_index
        result["batch_name"] = batch_name
        result["batch_elapsed_seconds"] = round(time.perf_counter() - batch_started, 3)
        write_json(log_dir / f"{batch_name}.json", result)
        write_json(log_dir / f"{batch_name}_summary.json", dryrun_console_summary(result))
        status = str(result.get("status") or "")
        progress.setdefault("batch_results", []).append(
            {
                "batch_index": batch_index,
                "status": status,
                "target_count": len(targets),
                "skipped_ready_target_count": len(skipped_ready_targets),
                "ready_read_count": result.get("ready_read_count"),
                "blocking_not_ready_read_count": len(
                    result.get("blocking_not_ready_reads") or []
                ),
                "accepted_source_gap_read_count": len(
                    result.get("accepted_source_gap_reads") or []
                ),
                "elapsed_seconds": result.get("batch_elapsed_seconds"),
                "evidence_path": str(log_dir / f"{batch_name}.json"),
            }
        )
        outcome = apply_batch_status_to_progress(
            progress,
            batch_index=batch_index,
            status=status,
            continue_on_needs_review=continue_on_needs_review,
            blocking_not_ready_read_count=len(
                result.get("blocking_not_ready_reads") or []
            ),
            evidence_path=str(log_dir / f"{batch_name}.json"),
        )
        completed = _batch_index_set(progress.get("completed_batches") or [])
        if outcome == "completed":
            append_progress_line(log_dir, f"DONE {batch_name} status={status}")
            LOGGER.info("[FinancialL1FullImport] batch done %s status=%s", batch_name, status)
        elif outcome == "review":
            append_progress_line(log_dir, f"REVIEW {batch_name} status={status}")
            LOGGER.warning(
                "[FinancialL1FullImport] batch needs review but continuing %s",
                batch_name,
            )
        else:
            append_progress_line(log_dir, f"FAIL {batch_name} status={status}")
            LOGGER.error("[FinancialL1FullImport] batch failed %s status=%s", batch_name, status)
            failed = True
            save_progress(log_dir, progress)
            break
        save_progress(log_dir, progress)

    review_batches = progress.get("review_batches") or []
    final_status = "failed" if failed else ("success_with_review" if review_batches else "success")
    summary = {
        "status": final_status,
        "log_dir": str(log_dir),
        "db_path": str(db_path),
        "report_periods": list(report_periods),
        "manifest_path": str(log_dir / "manifest.json"),
        "instrument_master_governance": manifest.get("instrument_master_governance"),
        "report_period_lifecycle_summary": manifest.get(
            "report_period_lifecycle_summary"
        ),
        "progress_path": str(progress_path(log_dir)),
        "target_count": manifest.get("target_count"),
        "batch_count": manifest.get("batch_count"),
        "selected_batch_count": len(batches),
        "completed_batch_count": len(completed),
        "failed_batches": progress.get("failed_batches") or [],
        "review_batches": review_batches,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }
    write_json(log_dir / "final_summary.json", summary)
    append_progress_line(log_dir, f"FINISH status={final_status}")
    LOGGER.info("[FinancialL1FullImport] finish status=%s", final_status)
    return summary


def parse_csv(raw: Optional[str]) -> List[str]:
    if not raw:
        return []
    return [part.strip() for part in str(raw).split(",") if part.strip()]


def resolve_report_periods(
    *,
    report_periods: Optional[str],
    period_window: str,
    rolling_quarters: int,
    baseline_report_period: str,
    latest_report_period: Optional[str],
    optional_anchor_period: Optional[str],
    include_optional_anchor: bool,
) -> List[str]:
    """Resolve explicit or rolling-latest report periods for full import."""
    explicit_periods = parse_report_periods(report_periods or "")
    if explicit_periods:
        return explicit_periods
    if period_window != "latest":
        raise ValueError("--report-periods is required when --period-window is not latest")
    return build_financial_report_periods(
        baseline_report_period=baseline_report_period,
        rolling_min_quarters=rolling_quarters,
        latest_report_period=latest_report_period,
        optional_anchor_period=optional_anchor_period,
        include_optional_anchor=include_optional_anchor,
    )


__all__ = [
    "COMPLETED_BATCH_STATUSES",
    "DEFAULT_ACCEPTED_SOURCE_GAPS",
    "DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES",
    "DEFAULT_CLI_LOG_ROOT",
    "DEFAULT_EXCHANGES",
    "DEFAULT_REQUIRED_CANONICAL_FACTS",
    "DEFAULT_SCHEDULER_LOG_ROOT",
    "DEFAULT_SOURCE_ORDER",
    "accepted_source_gaps_from_manifest_lifecycle",
    "append_progress_line",
    "apply_batch_status_to_progress",
    "build_or_load_manifest",
    "find_resumable_full_import_log_dir",
    "full_import_run_is_resumable",
    "load_financial_disclosure_events",
    "load_progress",
    "merge_accepted_source_gaps",
    "parse_csv",
    "progress_path",
    "read_json",
    "resolve_full_import_log_dir",
    "resolve_report_periods",
    "run_full_import",
    "save_progress",
    "selected_batches",
    "setup_logging",
    "split_ready_existing_targets",
    "target_has_required_facts",
    "write_json",
]
