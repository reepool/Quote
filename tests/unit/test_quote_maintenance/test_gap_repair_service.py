"""GapRepairService (3 strategies), TdxFactorAuditService, and AST hygiene tests."""

from __future__ import annotations

import ast
import json
import sqlite3
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from data_manager import DataManager
from database.connection import DatabaseManager
from database.models import InstrumentDB, TradingCalendarDB
from database.operations import DatabaseOperations
from quote_maintenance import (
    DataGapInfo,
    GapRepairCommand,
    GapRepairService,
    GapRepairStrategy,
    TdxFactorAuditCommand,
    TdxFactorAuditService,
)
from utils.sync_contracts import ExecutionResult, SyncMode

REPO_ROOT = Path(__file__).resolve().parents[3]
PKG_DIR = REPO_ROOT / "quote_maintenance"


async def _create_temp_ops(db_path):
    manager = DatabaseManager(str(db_path))
    manager.initialize()
    manager.create_tables()
    ops = DatabaseOperations(auto_initialize=False)
    ops.db = manager
    ops.engine = manager.sync_engine
    ops.async_engine = manager.async_engine
    ops.SessionLocal = manager.SessionLocal
    ops.AsyncSessionLocal = manager.TaskAsyncSessionLocal
    return manager, ops


def _bar(instrument_id: str, d: date, close: float = 10.0):
    return {
        "time": datetime.combine(d, datetime.min.time()),
        "instrument_id": instrument_id,
        "open": close - 0.1,
        "high": close + 0.2,
        "low": close - 0.2,
        "close": close,
        "volume": 5000,
        "amount": close * 5000,
        "pre_close": close,
        "change": 0.0,
        "pct_change": 0.0,
        "tradestatus": 1,
        "factor": 1.0,
        "adjustment_type": "none",
        "is_complete": True,
        "quality_score": 1.0,
        "source": "unit",
        "batch_id": "gap-batch",
    }


def _dump_dates(db_path, instrument_id: str):
    conn = sqlite3.connect(str(db_path))
    try:
        return [
            r[0]
            for r in conn.execute(
                "SELECT date(time) FROM daily_quotes WHERE instrument_id = ? ORDER BY time",
                (instrument_id,),
            ).fetchall()
        ]
    finally:
        conn.close()


def _seed_gap_fixture(mgr: DatabaseManager, trading_days):
    with mgr.get_session() as session:
        session.add_all(
            [
                InstrumentDB(
                    instrument_id="600000.SH",
                    symbol="600000",
                    name="PF Bank",
                    exchange="SSE",
                    type="stock",
                    currency="CNY",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
                InstrumentDB(
                    instrument_id="00001.HK",
                    symbol="00001",
                    name="CKH Holdings",
                    exchange="HKEX",
                    type="stock",
                    currency="HKD",
                    listed_date=date(2020, 1, 1),
                    is_active=True,
                    trading_status=1,
                    status="active",
                    source="unit",
                ),
            ]
        )
        for ex in ("SSE", "HKEX"):
            cal_source = "baostock" if ex == "SSE" else "hkex_official"
            for d in trading_days:
                session.add(
                    TradingCalendarDB(
                        exchange=ex,
                        date=d,
                        is_trading_day=True,
                        session_type="full_day",
                        source=cal_source,
                    )
                )
        session.commit()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_standard_gap_repair_equivalence_with_legacy_dm(tmp_path):
    """STANDARD strategy writes identical rows to legacy DataManager.fill_data_gaps."""
    days = [date(2026, 11, 2), date(2026, 11, 3), date(2026, 11, 4)]
    old_db = tmp_path / "old_gap.db"
    new_db = tmp_path / "new_gap.db"
    old_mgr, old_ops = await _create_temp_ops(old_db)
    new_mgr, new_ops = await _create_temp_ops(new_db)
    try:
        for mgr, ops in ((old_mgr, old_ops), (new_mgr, new_ops)):
            _seed_gap_fixture(mgr, days)
            # Only day 1 and day 3 exist -> day 2 (2026-11-03) is missing
            await ops.save_daily_quotes([_bar("600000.SH", days[0], 10.0), _bar("600000.SH", days[2], 10.6)])

        def _make_sf():
            sf = Mock()
            sf.get_trading_days = AsyncMock(return_value=days)
            sf.get_daily_data = AsyncMock(return_value=[_bar("600000.SH", days[1], 10.3)])
            sf.get_adjustment_factors = AsyncMock(return_value=[])
            return sf

        old_dm = DataManager.__new__(DataManager)
        old_dm.db_ops = old_ops
        old_dm.data_config = {"instrument_types": ["stock"]}
        old_dm.config = Mock()
        old_dm.config.get_nested.side_effect = lambda key, default=None: default
        old_dm.source_factory = _make_sf()
        old_res = await old_dm.fill_data_gaps(
            exchange="SSE",
            start_date=days[0],
            end_date=days[2],
            instrument_ids=["600000.SH"],
        )

        new_svc = GapRepairService(
            db_ops=new_ops,
            source_factory=_make_sf(),
            data_config={"instrument_types": ["stock"]},
            sleep_sec=0.0,
        )
        new_res = await new_svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.STANDARD,
                exchanges=["SSE"],
                start_date=days[0],
                end_date=days[2],
                instrument_ids=["600000.SH"],
            )
        )

        assert _dump_dates(new_db, "600000.SH") == _dump_dates(old_db, "600000.SH") == [
            "2026-11-02",
            "2026-11-03",
            "2026-11-04",
        ]
        assert new_res["gaps_detected"] == old_res["gaps_detected"] == 1
        assert new_res["filled_count"] == old_res["filled_count"] == 1
        exec_res = ExecutionResult.from_dict(new_res["execution_result"])
        assert exec_res.mode == SyncMode.RECONCILE
        assert exec_res.status == "success"
    finally:
        await old_mgr.close_async()
        await new_mgr.close_async()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_chunked_range_smart_fill_gaps_sql_lead_and_dry_run(tmp_path):
    """CHUNKED_RANGE scans via SQL LEAD() and fills through the calendar write guard."""
    db_path = tmp_path / "smart_fill.db"
    mgr, ops = await _create_temp_ops(db_path)
    try:
        start_d = date(2026, 1, 2)
        fill_d = date(2026, 1, 12)
        end_d = date(2026, 1, 25)
        _seed_gap_fixture(mgr, [start_d, fill_d, end_d])
        await ops.save_daily_quotes([_bar("600000.SH", start_d, 10.0), _bar("600000.SH", end_d, 11.0)])

        sf = Mock()
        sf.get_daily_data = AsyncMock(return_value=[_bar("600000.SH", fill_d, 10.5)])
        sf.get_adjustment_factors = AsyncMock(return_value=[])
        svc = GapRepairService(db_ops=ops, source_factory=sf, sleep_sec=0.0)

        dry = await svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.CHUNKED_RANGE,
                exchanges=["SSE"],
                min_gap_days=15,
                dry_run=True,
            )
        )
        assert dry["total_gaps"] == 1
        assert dry["filled"] == 0
        assert ExecutionResult.from_dict(dry["execution_result"]).status == "dry_run"
        sf.get_daily_data.assert_not_called()

        filled = await svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.CHUNKED_RANGE,
                exchanges=["SSE"],
                min_gap_days=15,
                dry_run=False,
            )
        )
        assert filled["total_gaps"] == 1
        assert filled["filled"] == 1
        assert filled["total_records"] == 1
        assert ExecutionResult.from_dict(filled["execution_result"]).mode == SyncMode.RECONCILE
        assert _dump_dates(db_path, "600000.SH") == ["2026-01-02", "2026-01-12", "2026-01-25"]
    finally:
        await mgr.close_async()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_exact_daily_repair_hkex_guard_and_skip_list_limit(tmp_path):
    """EXACT_DAILY enforces HKEX gap guard, per-instrument no_data limits, and skip list."""
    db_path = tmp_path / "exact_gap.db"
    mgr, ops = await _create_temp_ops(db_path)
    try:
        # 5 non-contiguous trading days separated by weekends/gaps
        days = [date(2026, 10, 1) + timedelta(days=i * 3) for i in range(5)]
        _seed_gap_fixture(mgr, days)

        # HKEX guard skips instrument with >1 segment
        hkex_sf = Mock()
        hkex_sf.get_trading_days = AsyncMock(return_value=days)
        hkex_sf.get_daily_data = AsyncMock(return_value=[])
        svc = GapRepairService(db_ops=ops, source_factory=hkex_sf, sleep_sec=0.0)
        hk_res = await svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.EXACT_DAILY,
                exchanges=["HKEX"],
                start_date=days[0],
                end_date=days[-1],
                hkex_max_gap_segments_per_instrument=1,
            )
        )
        assert hk_res["summary"]["skipped_by_hkex_guard"] == 5
        assert hk_res["summary"]["reportable_gaps"] == 0

        # SSE hits max_no_data_failures_per_instrument=1 -> remaining 4 segments skip-listed
        sse_res = await svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.EXACT_DAILY,
                exchanges=["SSE"],
                start_date=days[0],
                end_date=days[-1],
                max_no_data_failures_per_instrument=1,
            )
        )
        assert sse_res["summary"]["failed_repairs"] == 1
        assert sse_res["summary"]["skipped_after_no_data_failures"] == 4
        assert ExecutionResult.from_dict(sse_res["execution_result"]).mode == SyncMode.RECONCILE
        skip_set = await svc.load_gap_skip_set(ttl_days=30)
        assert len(skip_set) == 5

        # Second run honors skip list with zero source fetches
        hkex_sf.get_daily_data.reset_mock()
        rerun = await svc.execute(
            GapRepairCommand(
                strategy=GapRepairStrategy.EXACT_DAILY,
                exchanges=["SSE"],
                start_date=days[0],
                end_date=days[-1],
            )
        )
        assert rerun["summary"]["skipped_known_failures"] == 5
        hkex_sf.get_daily_data.assert_not_called()
    finally:
        await mgr.close_async()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_tdx_factor_audit_service_contract():
    """TdxFactorAuditService validates parameters and emits SyncMode.AUDIT ExecutionResult."""
    fake_mgr = Mock()
    fake_mgr.run_audit = AsyncMock(return_value="data/reports/tdx_audit_SSE.md")
    svc = TdxFactorAuditService(audit_manager_factory=lambda: fake_mgr)

    res = await svc.execute(TdxFactorAuditCommand(exchange="sse", mode="resume", limit=5))
    assert res["status"] == "success"
    assert res["exchange"] == "SSE"
    assert res["report_path"] == "data/reports/tdx_audit_SSE.md"
    exec_res = ExecutionResult.from_dict(res["execution_result"])
    assert exec_res.mode == SyncMode.AUDIT
    assert exec_res.counts == {"reports_generated": 1}

    with pytest.raises(ValueError):
        await svc.run_audit(exchange="HKEX")
    with pytest.raises(ValueError):
        await svc.run_audit(exchange="SSE", mode="invalid")
    with pytest.raises(ValueError):
        await svc.run_audit(exchange="SSE", limit=-1)


@pytest.mark.unit
def test_quote_maintenance_package_ast_and_size_hygiene():
    """Every file in quote_maintenance/ must be <= 1,200 lines with zero forbidden imports."""
    forbidden = ("data_manager", "scheduler", "api", "main", "scripts", "utils.task_manager")
    heavy = ("akshare", "pytdx", "baostock", "yfinance", "telethon", "paddleocr", "fastapi")
    files = sorted(PKG_DIR.glob("*.py"))
    assert files, "quote_maintenance package must exist"
    for path in files:
        source = path.read_text(encoding="utf-8")
        line_count = len(source.splitlines())
        assert line_count <= 1200, f"{path.name} has {line_count} lines (> 1,200)"
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            modules = []
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                modules = [node.module]
            for mod in modules:
                for target in forbidden:
                    assert not (mod == target or mod.startswith(f"{target}.")), (
                        f"{path.name}:{node.lineno} forbidden import {mod!r}"
                    )
                for lib in heavy:
                    assert not (mod == lib or mod.startswith(f"{lib}.")), (
                        f"{path.name}:{node.lineno} heavy import {mod!r}"
                    )


@pytest.mark.unit
def test_quote_maintenance_import_has_zero_db_or_heavy_side_effects():
    """Importing quote_maintenance must open zero SQLite files and load zero heavy libs."""
    probe = """
import json, sqlite3, sys
opened = []
orig = sqlite3.connect
sqlite3.connect = lambda *a, **k: (opened.append(str(a[0]) if a else ""), orig(*a, **k))[1]
import quote_maintenance
heavy = ["akshare", "pytdx", "baostock", "yfinance", "telethon", "paddleocr", "fastapi", "data_manager"]
loaded = [lib for lib in heavy if any(m == lib or m.startswith(lib + ".") for m in sys.modules)]
print(json.dumps({"opened": opened, "loaded": loaded}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"Import probe failed:\n{proc.stderr}"
    metrics = json.loads(proc.stdout.strip().splitlines()[-1])
    assert metrics["opened"] == []
    assert metrics["loaded"] == []
