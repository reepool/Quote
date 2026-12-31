"""Stage 4A verification tests for scheduler adapters, ReportProjector, and job metadata."""

from __future__ import annotations

import json
from pathlib import Path

from research.futures import reporting as futures_reporting
from scheduler.report_projector import ReportProjector, report_projector
from scheduler.tasks import ScheduledTasks, scheduled_tasks
from utils.sync_contracts import ExecutionResult, SyncMode

REPO_ROOT = Path(__file__).resolve().parents[3]
VALID_CATEGORIES = frozenset({"prod_daily", "prod_weekly", "manual_ops", "retired"})


def test_all_89_scheduler_jobs_have_valid_category_and_resolve():
    cfg = json.loads((REPO_ROOT / "config" / "05_scheduler.json").read_text(encoding="utf-8"))
    jobs = cfg["scheduler_config"]["jobs"]
    assert len(jobs) == 89
    for job_id, job_cfg in jobs.items():
        category = job_cfg.get("category")
        assert category in VALID_CATEGORIES, f"{job_id} has invalid category {category!r}"
        handler = getattr(scheduled_tasks, job_id, None)
        assert callable(handler), f"{job_id} does not resolve to a callable on scheduled_tasks"
        assert callable(getattr(ScheduledTasks, job_id, None))


def test_report_projector_handles_execution_result_and_dict_payloads():
    projector = ReportProjector()
    exec_result = ExecutionResult(
        job_name="daily_data_update",
        mode=SyncMode.INCREMENTAL,
        status="success",
        counts={"inserted": 12, "updated": 3},
        elapsed_sec=4.2,
    )
    projected_exec = projector.project("generic_test", exec_result)
    assert projected_exec["status"] == "success"
    assert projected_exec["name"] == "daily_data_update"
    assert "inserted=12" in projected_exec["content"]
    assert "updated=3" in projected_exec["content"]

    projected_dict = report_projector.project(
        "fx_market_data",
        {"status": "success", "job_name": "fx_rate_sync", "totals": {"inserted": 5}},
    )
    assert projected_dict["status"] == "success"
    assert projected_dict["name"] == "fx_rate_sync"
    assert isinstance(projected_dict["content"], str)
    assert projected_dict["content"]


def test_futures_reporting_exports_and_parity():
    assert callable(futures_reporting._summarize_futures_master_governance_results)
    assert callable(futures_reporting._format_futures_market_data_scheduler_reports)
    summary = futures_reporting._summarize_futures_master_governance_results(
        [
            {
                "exchange": "SHFE",
                "status": "warning",
                "counts": {"master_discovery_candidates": 2, "contracts_written": 3},
            }
        ]
    )
    assert summary["status"] == "warning"
    assert summary["counts"]["candidates"] == 2
    assert summary["counts"]["contracts_written"] == 3

    reports = futures_reporting._format_futures_market_data_scheduler_reports(
        {
            "domain": "futures_master_governance",
            "status": "success",
            "exchange": "SHFE",
            "counts": {"instruments": 1, "contracts_discovered": 2},
            "contracts": [],
        }
    )
    assert len(reports) == 1
    assert "SHFE" in reports[0]


def test_stage4a_scheduler_file_line_caps():
    tasks_path = REPO_ROOT / "scheduler" / "tasks.py"
    tasks_lines = len(tasks_path.read_text(encoding="utf-8").splitlines())
    assert tasks_lines < 650, f"scheduler/tasks.py is {tasks_lines}L (must be < 650L)"

    futures_rep_path = REPO_ROOT / "research" / "futures" / "reporting.py"
    futures_rep_lines = len(futures_rep_path.read_text(encoding="utf-8").splitlines())
    assert futures_rep_lines <= 350, (
        f"research/futures/reporting.py is {futures_rep_lines}L (must be <= 350L)"
    )

    checked_paths = [
        *sorted((REPO_ROOT / "scheduler" / "adapters").glob("*.py")),
        *sorted((REPO_ROOT / "scheduler").glob("report_projector*.py")),
        *sorted((REPO_ROOT / "scheduler").glob("report_formatters_*.py")),
    ]
    assert checked_paths
    for path in checked_paths:
        line_count = len(path.read_text(encoding="utf-8").splitlines())
        assert line_count <= 1350, (
            f"{path.relative_to(REPO_ROOT).as_posix()} is {line_count}L (must be <= 1350L)"
        )
