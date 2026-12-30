"""Focused unit tests for ARCH-25 sync contracts and ARCH-18 backup manifest."""

from __future__ import annotations

import json
import sqlite3
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import pytest

from data_manager import DataManager
from instrument_master_governance import build_master_governance_pre_step
from scheduler.database_backup import DatabaseBackupService
from scheduler.job_config import JobConfigManager
from utils.sync_contracts import ExecutionResult, SubStepResult, SyncMode


def _build_dm_config() -> Mock:
    cfg = Mock()
    cfg.get_nested.side_effect = lambda key, default=None: {
        "telegram_config.enabled": False,
        "data_config": {"data_dir": "data", "download_chunk_days": 7},
    }.get(key, default)
    return cfg


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("incremental", SyncMode.INCREMENTAL),
        ("BACKFILL", SyncMode.BACKFILL),
        (" reconcile ", SyncMode.RECONCILE),
        ("rebuild", SyncMode.REBUILD),
        ("audit", SyncMode.AUDIT),
        (SyncMode.AUDIT, SyncMode.AUDIT),
    ],
)
def test_sync_mode_parse_accepts_canonical_values(raw, expected):
    assert SyncMode.parse(raw) is expected


@pytest.mark.unit
@pytest.mark.parametrize("invalid", ["", "catchup", "shadow", "full", None, 123])
def test_sync_mode_parse_rejects_invalid_values(invalid):
    with pytest.raises(ValueError, match="Invalid SyncMode"):
        SyncMode.parse(invalid)


@pytest.mark.unit
def test_execution_result_roundtrip_and_strict_count_isolation():
    step = SubStepResult(
        name="instrument_master_sync",
        status="success",
        reason="master_sync_executed",
        counts={"exchanges_checked": 3, "created": 5, "updated": 12, "delisted": 1},
        warnings=["minor warn"],
        errors=[],
        details={"action": "synced"},
    )
    result = ExecutionResult(
        job_name="daily_data_update",
        mode=SyncMode.INCREMENTAL,
        status="success",
        counts={"success_count": 100, "failure_count": 0, "total_quotes_added": 98},
        started_at="2026-12-30T10:00:00+08:00",
        finished_at="2026-12-30T10:02:00+08:00",
        elapsed_sec=120.0,
        metadata={"target_date": "2026-12-30"},
    )
    result.add_pre_step(step)

    # Pre-step counts must never leak into main ingestion counts.
    assert result.counts == {
        "success_count": 100,
        "failure_count": 0,
        "total_quotes_added": 98,
    }
    assert result.pre_steps["instrument_master_sync"].counts == {
        "exchanges_checked": 3,
        "created": 5,
        "updated": 12,
        "delisted": 1,
    }

    payload = result.to_dict()
    assert payload["mode"] == "incremental"
    restored = ExecutionResult.from_dict(payload)
    assert restored == result


@pytest.mark.unit
def test_build_master_governance_pre_step_extracts_explicit_counts():
    governance_result = {
        "status": "warning",
        "action": "governed",
        "reason": "merged_2_master_governance_policy_results",
        "started_at": "2026-12-30T09:00:00+08:00",
        "finished_at": "2026-12-30T09:00:05+08:00",
        "elapsed_sec": 5.0,
        "exchanges": {"SSE": {}, "SZSE": {}, "BSE": {}},
        "summary": {
            "exchanges": ["SSE", "SZSE", "BSE"],
            "added_instruments": 4,
            "master_rows_saved": 20,
            "deactivated_instruments": 2,
            "suspended_instruments": 1,
            "reactivated_instruments": 0,
            "active_count": 5300,
            "review_required": 3,
        },
        "warnings": ["stale symbol sample"],
        "errors": ["bse timeout"],
        "index_master_governance": {"status": "success"},
    }

    step = build_master_governance_pre_step(governance_result)

    assert step.name == "instrument_master_sync"
    assert step.status == "warning"
    assert step.reason == "merged_2_master_governance_policy_results"
    assert step.counts == {
        "exchanges_checked": 3,
        "created": 4,
        "updated": 20,
        "delisted": 2,
        "suspended": 1,
        "reactivated": 0,
        "active_count": 5300,
        "review_required": 3,
        "warnings_count": 1,
        "errors_count": 1,
    }
    assert step.warnings == ["stale symbol sample"]
    assert step.errors == ["bse timeout"]
    assert step.details["has_index_master_governance"] is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_daily_data_surfaces_explicit_pre_step_and_execution_result(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    with patch("data_manager.config_manager", _build_dm_config()):
        manager = DataManager()

    master_payload = {
        "status": "success",
        "action": "synced",
        "reason": "master_sync_executed",
        "exchanges": {"SSE": {"status": "success"}},
        "summary": {
            "exchanges": ["SSE"],
            "added_instruments": 7,
            "master_rows_saved": 11,
            "deactivated_instruments": 2,
            "active_count": 2000,
        },
        "warnings": [],
        "errors": [],
        "index_master_governance": {"status": "success", "reason": "index_ok"},
    }
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value=master_payload
    )
    manager._record_a_share_quote_composite_watermark = AsyncMock(
        return_value={"status": "skipped"}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={"summary": {}})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[])

    results = await manager.update_daily_data(
        exchanges=["SSE"],
        target_date=date(2026, 12, 30),
        run_factor_audit=False,
    )

    # Legacy compatibility keys remain intact.
    assert results["instrument_master_sync"] == master_payload
    assert results["instrument_master_governance"] == master_payload
    assert results["index_master_governance"] == {"status": "success", "reason": "index_ok"}

    # Explicit structured pre-step and ExecutionResult are present and isolated.
    pre_step = results["pre_steps"]["instrument_master_sync"]
    assert pre_step["status"] == "success"
    assert pre_step["counts"]["created"] == 7
    assert pre_step["counts"]["updated"] == 11
    assert pre_step["counts"]["delisted"] == 2

    exec_result = ExecutionResult.from_dict(results["execution_result"])
    assert exec_result.job_name == "daily_data_update"
    assert exec_result.mode is SyncMode.INCREMENTAL
    assert exec_result.status == "success"
    assert exec_result.counts["total_quotes_added"] == 0
    assert exec_result.counts["success_count"] == 0
    assert exec_result.pre_steps["instrument_master_sync"].counts["created"] == 7


@pytest.mark.unit
def test_legacy_shadow_sync_jobs_load_with_canonical_sync_mode():
    raw_scheduler = json.loads(
        Path("config/05_scheduler.json").read_text(encoding="utf-8")
    )["scheduler_config"]

    sched_cfg = Mock()
    sched_cfg.jobs = raw_scheduler["jobs"]
    sched_cfg.max_instances = raw_scheduler.get("max_instances", 1)
    sched_cfg.misfire_grace_time = raw_scheduler.get("misfire_grace_time", 300)
    sched_cfg.coalesce = raw_scheduler.get("coalesce", True)

    cfg_mgr = Mock()
    cfg_mgr.get_scheduler_config.return_value = sched_cfg

    loaded = JobConfigManager(cfg_mgr).load_job_configs()
    expected = {
        "industry_shadow_sync": "incremental",
        "financial_summary_shadow_sync": "incremental",
        "shareholder_shadow_sync": "reconcile",
        "financial_statements_shadow_sync": "incremental",
    }
    for job_id, expected_mode in expected.items():
        assert job_id in loaded
        assert loaded[job_id].sync_mode == expected_mode
        assert SyncMode.parse(loaded[job_id].sync_mode).value == expected_mode


@pytest.mark.unit
@pytest.mark.asyncio
async def test_backup_manifest_explicitly_lists_seven_dbs_and_backs_up_temp_dbs(tmp_path):
    raw_db = json.loads(Path("config/04_database.json").read_text(encoding="utf-8"))
    manifest = raw_db["database_backup_config"]
    names = [item["name"] for item in manifest["databases"]]
    assert names == [
        "quotes",
        "research",
        "financials",
        "valuation",
        "futures",
        "fx",
        "interests",
    ]
    interests_entry = next(
        item for item in manifest["databases"] if item["name"] == "interests"
    )
    assert interests_entry["path"] == "data/interests.db"
    assert interests_entry["enabled"] is True

    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "backups"
    data_dir.mkdir()
    remapped = []
    for item in manifest["databases"]:
        db_file = data_dir / Path(item["path"]).name
        with sqlite3.connect(db_file) as conn:
            conn.execute("CREATE TABLE t (k TEXT)")
            conn.execute("INSERT INTO t VALUES (?)", (item["name"],))
        remapped.append({**item, "path": str(db_file)})

    cfg = Mock()
    cfg.get_nested.side_effect = lambda path, default=None: (
        {
            **manifest,
            "backup_directory": str(backup_dir),
            "include_globs": [str(data_dir / "*.db")],
            "databases": remapped,
            "performance": {**manifest["performance"], "min_free_space_multiplier": 0.1},
        }
        if path == "database_backup_config"
        else default
    )
    run_result = await DatabaseBackupService.from_config_manager(cfg, Mock()).run()
    assert run_result.success is True
    assert run_result.success_count == 7
    assert run_result.failure_count == 0
