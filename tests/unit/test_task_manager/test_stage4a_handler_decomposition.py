"""Stage 4A-3 structural & DI contract tests for TaskManagerHandlers decomposition."""

import ast
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from utils.task_manager.handlers import TaskManagerHandlers

REPO_ROOT = Path(__file__).resolve().parents[3]
TASK_MANAGER_DIR = REPO_ROOT / "utils" / "task_manager"

EXPECTED_METHODS = frozenset(
    {
        "__init__",
        "_publish_retired_operator_entry_notice",
        "handle_start_command",
        "handle_status_command",
        "_send_worker_run_details",
        "handle_stop_command",
        "handle_help_command",
        "handle_detail_command",
        "handle_callback_query",
        "_handle_task_detail",
        "_show_task_detail_safe",
        "_handle_task_action",
        "_handle_confirmation",
        "_handle_cancellation",
        "_handle_refresh",
        "_handle_navigation",
        "_handle_retry",
        "_handle_unknown_action",
        "_handle_error",
        "_show_task_status_simple",
        "_show_task_status",
        "_handle_error_simple",
        "_execute_task_action",
        "_get_all_tasks_status",
        "_get_task_detail",
        "_get_task_executions",
        "_perform_task_action",
        "_enable_task",
        "_disable_task",
        "_edit_message",
        "_get_user_state",
        "handle_hkex_review_command",
        "handle_run_command",
        "handle_backfill_command",
        "_get_default_backfill_exchanges",
        "_build_backfill_dates",
        "handle_backfill_factors_command",
        "_run_backfill_factors_task",
        "handle_industry_standard_sync_command",
        "handle_industry_standard_rebuild_command",
        "handle_industry_index_analysis_sync_command",
        "handle_industry_index_analysis_backfill_command",
        "handle_futures_calendar_backfill_command",
        "_send_futures_calendar_backfill_usage",
        "handle_futures_master_governance_command",
        "_send_futures_master_governance_usage",
        "handle_futures_master_discovery_governance_command",
        "_send_futures_master_discovery_governance_usage",
        "handle_futures_market_data_command",
        "_send_futures_market_data_usage",
        "_split_csv_arg",
        "_run_futures_market_data_task",
        "_run_futures_calendar_backfill_task",
        "_run_futures_master_governance_task",
        "_run_futures_master_discovery_governance_task",
        "_run_industry_standard_sync_task",
        "_run_industry_standard_rebuild_task",
        "_run_industry_index_analysis_sync_task",
        "_run_industry_index_analysis_backfill_task",
        "_format_industry_index_analysis_result",
        "_format_industry_standard_result",
        "_parse_date_arg",
        "_parse_run_runtime_parameters",
        "_execute_task_direct",
        "_dispatch_managed_quote_job",
        "_parse_flag_args",
        "handle_smart_fill_gaps_command",
        "handle_audit_factors_command",
        "handle_find_gap_and_repair_command",
        "cleanup_user_state",
    }
)


def test_task_manager_handlers_preserves_all_70_methods():
    assert len(EXPECTED_METHODS) == 70
    missing = sorted(
        name for name in EXPECTED_METHODS if not callable(getattr(TaskManagerHandlers, name, None))
    )
    assert missing == [], f"Missing TaskManagerHandlers methods: {missing}"


def test_no_scheduler_imports_anywhere_under_utils_task_manager():
    violations = []
    for py_file in sorted(TASK_MANAGER_DIR.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "scheduler" or alias.name.startswith("scheduler."):
                        violations.append((py_file.relative_to(REPO_ROOT), node.lineno, alias.name))
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                if module == "scheduler" or module.startswith("scheduler."):
                    violations.append((py_file.relative_to(REPO_ROOT), node.lineno, module))
    assert violations == [], f"Forbidden utils -> scheduler imports found: {violations}"


def test_task_manager_module_line_count_limits():
    py_files = sorted(TASK_MANAGER_DIR.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        line_count = len(py_file.read_text(encoding="utf-8").splitlines())
        assert line_count <= 1500, f"{py_file.relative_to(REPO_ROOT)} has {line_count} lines (>1500)"
    handlers_lines = len((TASK_MANAGER_DIR / "handlers.py").read_text(encoding="utf-8").splitlines())
    assert handlers_lines < 250, f"handlers.py has {handlers_lines} lines (>=250)"


def test_resolve_scheduled_tasks_prefers_scheduler_di(monkeypatch):
    di_executor = object()
    task_scheduler_executor = object()
    direct_executor = object()
    module_executor = object()

    monkeypatch.setitem(
        sys.modules,
        "scheduler.tasks",
        SimpleNamespace(scheduled_tasks=module_executor),
    )

    task_manager = SimpleNamespace(
        scheduler=SimpleNamespace(scheduled_tasks=di_executor),
        task_scheduler=SimpleNamespace(scheduled_tasks=task_scheduler_executor),
        scheduled_tasks=direct_executor,
    )
    assert TaskManagerHandlers(task_manager)._resolve_scheduled_tasks() is di_executor

    task_manager_ts = SimpleNamespace(
        task_scheduler=SimpleNamespace(scheduled_tasks=task_scheduler_executor),
        scheduled_tasks=direct_executor,
    )
    assert TaskManagerHandlers(task_manager_ts)._resolve_scheduled_tasks() is task_scheduler_executor

    task_manager_direct = SimpleNamespace(scheduled_tasks=direct_executor)
    assert TaskManagerHandlers(task_manager_direct)._resolve_scheduled_tasks() is direct_executor


def test_resolve_scheduled_tasks_respects_sys_modules_override_and_mock_guards(monkeypatch):
    override_executor = object()
    monkeypatch.setitem(
        sys.modules,
        "scheduler.tasks",
        SimpleNamespace(scheduled_tasks=override_executor),
    )

    # Bare Mock() must not synthesize a fake child instead of respecting sys.modules patch
    mock_tm = Mock()
    assert TaskManagerHandlers(mock_tm)._resolve_scheduled_tasks() is override_executor

    # Explicitly attached mock scheduler executor still wins over sys.modules
    explicit_executor = object()
    mock_tm.scheduler.scheduled_tasks = explicit_executor
    assert TaskManagerHandlers(mock_tm)._resolve_scheduled_tasks() is explicit_executor


def test_resolve_scheduled_tasks_raises_when_unavailable(monkeypatch):
    monkeypatch.delitem(sys.modules, "scheduler.tasks", raising=False)
    handler = TaskManagerHandlers(SimpleNamespace())
    with pytest.raises(RuntimeError, match="scheduled_tasks executor is not attached"):
        handler._resolve_scheduled_tasks()
