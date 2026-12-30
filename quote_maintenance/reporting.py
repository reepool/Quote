"""Lightweight reporting and retry-sample helpers for quote maintenance."""

from __future__ import annotations

import json
import logging
import os
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from utils.date_utils import get_shanghai_time

from .models import DataGapInfo, DownloadProgress

qm_logger = logging.getLogger("quote_maintenance.reporting")


def empty_official_retry_stats() -> Dict[str, Any]:
    """Return the canonical empty unresolved-retry statistics structure."""
    return {
        "attempted": 0,
        "recovered": 0,
        "still_unresolved": 0,
        "quotes_added": 0,
        "capped": False,
        "sources": [],
        "recovered_samples": [],
    }


def remove_integrity_sample(integrity_stats: Dict[str, Any], instrument_id: str) -> None:
    """Drop all anomaly samples matching ``instrument_id``."""
    samples = integrity_stats.get("samples")
    if not isinstance(samples, list):
        return
    integrity_stats["samples"] = [
        sample
        for sample in samples
        if not (isinstance(sample, dict) and sample.get("instrument_id") == instrument_id)
    ]


def patch_integrity_sample(
    integrity_stats: Dict[str, Any],
    instrument_id: str,
    patch: Dict[str, Any],
) -> None:
    """Update anomaly samples matching ``instrument_id`` in place."""
    samples = integrity_stats.get("samples")
    if not isinstance(samples, list):
        return
    for sample in samples:
        if isinstance(sample, dict) and sample.get("instrument_id") == instrument_id:
            sample.update(patch)


def _json_serializer(obj: Any) -> Any:
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    if hasattr(obj, "total_seconds"):
        total = obj.total_seconds()
        return {
            "total_seconds": total,
            "hours": total // 3600,
            "minutes": (total % 3600) // 60,
        }
    return str(obj)


def save_json_report(
    report_data: Dict[str, Any],
    report_path: str,
    *,
    use_rich_serializer: bool = False,
) -> bool:
    """Persist a JSON report file safely, returning True on success."""
    try:
        parent = os.path.dirname(report_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as fh:
            if use_rich_serializer:
                json.dump(
                    report_data,
                    fh,
                    ensure_ascii=False,
                    indent=2,
                    default=_json_serializer,
                )
            else:
                json.dump(report_data, fh, ensure_ascii=False, indent=2, default=str)
        return True
    except Exception as exc:
        qm_logger.warning("Failed to save JSON report to %s: %s", report_path, exc)
        return False


async def generate_download_report(
    db_ops: Any,
    progress: DownloadProgress,
    exchanges: List[str],
) -> Dict[str, Any]:
    """Generate a detailed historical-download report matching legacy format."""
    try:
        qm_logger.info("[QuoteMaintenance] Generating detailed download report...")
        now = get_shanghai_time()
        report: Dict[str, Any] = {
            "summary": {
                "batch_id": progress.batch_id,
                "total_instruments": progress.total_instruments,
                "processed_instruments": progress.processed_instruments,
                "successful_downloads": progress.successful_downloads,
                "failed_downloads": progress.failed_downloads,
                "total_quotes": progress.total_quotes,
                "data_gaps_detected": progress.data_gaps_detected,
                "quality_score": progress.get_data_quality_score(),
                "start_time": progress.start_time,
                "duration": now - progress.start_time,
            },
            "exchange_stats": {},
            "database_stats": {},
            "performance_metrics": {},
            "errors": progress.errors[-10:] if progress.errors else [],
        }

        for exchange in exchanges:
            try:
                exchange_query = """
                SELECT
                    COUNT(DISTINCT i.instrument_id) as total_instruments,
                    COUNT(dq.instrument_id) as total_quotes,
                    MIN(dq.time) as earliest_date,
                    MAX(dq.time) as latest_date
                FROM instruments i
                LEFT JOIN daily_quotes dq ON i.instrument_id = dq.instrument_id
                WHERE i.exchange = :exchange AND i.is_active = 1
                """
                result = await db_ops.execute_read_query(exchange_query, {"exchange": exchange})
                if result:
                    stats = result[0]
                    total_inst = stats["total_instruments"]
                    total_q = stats["total_quotes"]
                    report["exchange_stats"][exchange] = {
                        "total_instruments": total_inst,
                        "total_quotes": total_q,
                        "earliest_date": stats["earliest_date"],
                        "latest_date": stats["latest_date"],
                        "coverage_ratio": (total_q / (total_inst * 1000)) if total_inst > 0 else 0,
                    }
            except Exception as exc:
                qm_logger.warning("[QuoteMaintenance] Failed to generate stats for %s: %s", exchange, exc)
                report["exchange_stats"][exchange] = {"error": str(exc)}

        try:
            report["database_stats"] = await db_ops.get_database_statistics()
        except Exception as exc:
            qm_logger.warning("[QuoteMaintenance] Failed to get database statistics: %s", exc)
            report["database_stats"] = {"error": str(exc)}

        duration_seconds = report["summary"]["duration"].total_seconds()
        if duration_seconds > 0:
            report["performance_metrics"] = {
                "quotes_per_second": progress.total_quotes / duration_seconds,
                "instruments_per_minute": progress.processed_instruments / (duration_seconds / 60),
                "average_quotes_per_instrument": (
                    progress.total_quotes / progress.processed_instruments
                    if progress.processed_instruments > 0
                    else 0
                ),
            }

        qm_logger.info("[QuoteMaintenance] Download report generated successfully")
        return report
    except Exception as exc:
        qm_logger.error("[QuoteMaintenance] Failed to generate download report: %s", exc)
        return {
            "summary": {"error": str(exc)},
            "exchange_stats": {},
            "database_stats": {},
            "performance_metrics": {},
            "errors": [str(exc)],
        }


async def generate_daily_update_report(
    exchanges: List[str],
    target_date: date,
    update_results: Dict[str, Any],
) -> Dict[str, Any]:
    """Generate a daily update report matching legacy ``DataManager`` payload 1:1."""
    try:
        qm_logger.info("[QuoteMaintenance] Generating daily update report...")

        exchange_stats = update_results.get("exchange_stats", {})
        if not isinstance(exchange_stats, dict):
            exchange_stats = {}
        instrument_master_sync = update_results.get("instrument_master_sync")
        instrument_master_governance = (
            update_results.get("instrument_master_governance") or instrument_master_sync
        )
        index_master_governance = update_results.get("index_master_governance")
        if not index_master_governance and isinstance(instrument_master_governance, dict):
            index_master_governance = instrument_master_governance.get("index_master_governance")
        catchup_stats = update_results.get("catchup_stats")
        if not isinstance(catchup_stats, dict):
            catchup_stats = {}
        changelog_stats = update_results.get("changelog_stats")
        if not isinstance(changelog_stats, dict):
            changelog_stats = {}
        factor_stats = update_results.get("factor_stats")
        if not isinstance(factor_stats, dict):
            factor_stats = {}
        quote_composite_watermark = update_results.get("quote_composite_watermark")
        integrity_stats = update_results.get("integrity_stats")
        if not isinstance(integrity_stats, dict):
            integrity_stats = {}
        official_retry_stats = update_results.get("official_retry_stats")
        if not isinstance(official_retry_stats, dict):
            official_retry_stats = integrity_stats.get("official_retry") or {}

        report: Dict[str, Any] = {
            "summary": {
                "target_date": target_date.isoformat(),
                "exchanges": exchanges,
                "total_instruments_checked": 0,
                "updated_instruments": 0,
                "new_quotes_added": 0,
                "success_rate": 0,
                "update_time": datetime.now().strftime("%H:%M:%S"),
            },
            "exchange_stats": {},
            "update_results": exchange_stats,
            "instrument_master_sync": instrument_master_sync,
            "instrument_master_governance": instrument_master_governance,
            "index_master_governance": index_master_governance,
            "catchup_stats": catchup_stats,
            "changelog_stats": changelog_stats,
            "factor_stats": factor_stats,
            "quote_composite_watermark": quote_composite_watermark,
            "integrity_stats": integrity_stats,
            "official_retry_stats": official_retry_stats,
            "errors": [],
        }

        for exchange in exchanges:
            try:
                stats = exchange_stats.get(exchange, update_results.get(exchange, {}))
                if stats and "error" not in stats:
                    if "updated_count" in stats:
                        updated_count = stats.get("updated_count", 0)
                        total_count = stats.get("total_active", 0)
                        new_quotes = stats.get("new_quotes", 0)
                        rate = (updated_count / total_count * 100) if total_count > 0 else 0
                        report["exchange_stats"][exchange] = {
                            "updated_instruments": updated_count,
                            "total_active_instruments": total_count,
                            "new_quotes_added": new_quotes,
                            "update_rate": rate,
                        }
                        report["summary"]["total_instruments_checked"] += total_count
                        report["summary"]["updated_instruments"] += updated_count
                        report["summary"]["new_quotes_added"] += new_quotes
                    elif "success_count" in stats:
                        success_count = stats.get("success_count", 0)
                        total_count = stats.get("total_instruments", stats.get("total_count", 0))
                        quotes_count = stats.get("quotes_added", stats.get("quotes_count", 0))
                        report["exchange_stats"][exchange] = {
                            "success_count": success_count,
                            "failure_count": stats.get("failure_count", 0),
                            "total_count": total_count,
                            "quotes_count": quotes_count,
                            "catchup_stats": stats.get("catchup_stats", {}),
                            "changelog_stats": stats.get("changelog_stats", {}),
                            "factor_stats": dict(factor_stats.get(exchange) or {}),
                            "integrity_stats": dict(stats.get("integrity_stats") or {}),
                        }
                        report["summary"]["total_instruments_checked"] += total_count
                        report["summary"]["updated_instruments"] += success_count
                        report["summary"]["new_quotes_added"] += quotes_count
                else:
                    err_text = str(stats.get("error", "Unknown error"))
                    report["exchange_stats"][exchange] = {"error": err_text}
                    report["errors"].append(f"Exchange {exchange}: {err_text}")
            except Exception as exc:
                qm_logger.error("[QuoteMaintenance] Error processing %s update results: %s", exchange, exc)
                report["exchange_stats"][exchange] = {"error": str(exc)}
                report["errors"].append(f"Exchange {exchange}: {str(exc)}")

        total_checked = report["summary"]["total_instruments_checked"]
        total_updated = report["summary"]["updated_instruments"]
        failure_count = sum(
            int(stats.get("failure_count", 0) or 0)
            for stats in report["exchange_stats"].values()
            if isinstance(stats, dict) and "error" not in stats
        )
        no_op = (
            total_checked > 0
            and total_updated == 0
            and report["summary"]["new_quotes_added"] == 0
            and failure_count == 0
            and not report["errors"]
        )
        if no_op:
            report["summary"]["success_rate"] = 100.0
            report["summary"]["no_op"] = True
            report["summary"]["no_op_reason"] = "target_date_already_covered"
            report["summary"]["summary_note"] = "目标日期已覆盖，无新增行情"
        else:
            report["summary"]["success_rate"] = (
                (total_updated / total_checked * 100) if total_checked > 0 else 100.0
            )
            report["summary"]["no_op"] = False

        return report
    except Exception as exc:
        qm_logger.error("[QuoteMaintenance] Failed to generate daily update report: %s", exc)
        return {
            "summary": {
                "target_date": target_date.isoformat(),
                "exchanges": exchanges,
                "total_instruments_checked": 0,
                "updated_instruments": 0,
                "new_quotes_added": 0,
                "success_rate": 0,
                "update_time": datetime.now().strftime("%H:%M:%S"),
            },
            "exchange_stats": {},
            "update_results": update_results.get("exchange_stats", {}),
            "instrument_master_sync": update_results.get("instrument_master_sync"),
            "instrument_master_governance": update_results.get("instrument_master_governance"),
            "index_master_governance": update_results.get("index_master_governance"),
            "changelog_stats": update_results.get("changelog_stats", {}),
            "factor_stats": update_results.get("factor_stats", {}),
            "quote_composite_watermark": update_results.get("quote_composite_watermark"),
            "integrity_stats": update_results.get("integrity_stats", {}),
            "official_retry_stats": update_results.get("official_retry_stats", {}),
            "errors": [str(exc)],
        }


async def generate_analysis_report(
    gaps: List[DataGapInfo],
    progress: DownloadProgress,
    data_config: Dict[str, Any],
) -> Optional[str]:
    """Generate and save a post-download gap analysis JSON report."""
    try:
        report_dir = os.path.join(data_config.get("data_dir", "data"), "reports")
        report_file = os.path.join(report_dir, f"data_analysis_{progress.batch_id}.json")
        report_data = {
            "batch_id": progress.batch_id,
            "generated_at": get_shanghai_time().isoformat(),
            "download_progress": {
                "total_instruments": progress.total_instruments,
                "processed_instruments": progress.processed_instruments,
                "successful_downloads": progress.successful_downloads,
                "failed_downloads": progress.failed_downloads,
                "total_quotes": progress.total_quotes,
                "success_rate": progress.get_success_rate(),
                "quality_score": progress.get_data_quality_score(),
                "data_gaps_detected": len(gaps),
            },
            "data_gaps": [
                {
                    "instrument_id": gap.instrument_id,
                    "symbol": gap.symbol,
                    "exchange": gap.exchange,
                    "gap_start": gap.gap_start.isoformat(),
                    "gap_end": gap.gap_end.isoformat(),
                    "gap_days": gap.gap_days,
                    "gap_type": gap.gap_type,
                    "severity": gap.severity,
                    "recommendation": gap.recommendation,
                }
                for gap in gaps
            ],
            "gap_summary": {
                "total_gaps": len(gaps),
                "by_severity": {
                    severity: len([g for g in gaps if g.severity == severity])
                    for severity in ["low", "medium", "high", "critical"]
                },
                "by_exchange": {
                    exchange: len([g for g in gaps if g.exchange == exchange])
                    for exchange in {g.exchange for g in gaps}
                },
            },
        }
        if save_json_report(report_data, report_file):
            qm_logger.info("Analysis report saved to %s", report_file)
            return report_file
        return None
    except Exception as exc:
        qm_logger.error("Failed to generate analysis report: %s", exc)
        return None
