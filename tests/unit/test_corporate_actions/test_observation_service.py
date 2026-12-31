"""Offline unit tests for ``corporate_actions.observation_service`` (Wave 1B).

Covers OpenSpec ``extract-corporate-actions-domain-and-state-flow`` Task 3.2
(Observation & Daily Maintenance) using temporary SQLite databases under
``tmp_path`` (redirected to ``data/QuoteBak`` by ``scripts/quote_dev_env.sh``).
"""

from __future__ import annotations

import ast
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from corporate_actions.models import CorporateActionStage
from corporate_actions.observation_service import CorporateActionObservationService
from corporate_actions.state_machine import CorporateActionStateMachine
from database.models import (
    AdjustmentFactorDB,
    AdjustmentFactorTdxDB,
    Base,
    CorporateActionEffectiveDateEvidenceDB,
    CorporateActionInstrumentStatusDB,
    CorporateActionObservationDB,
    CorporateActionResolutionStateDB,
    DailyQuoteDB,
    InstrumentDB,
    TradingCalendarDB,
)
from database.operations import DatabaseOperations

REPO_ROOT = Path(__file__).resolve().parents[3]
CA_DIR = REPO_ROOT / "corporate_actions"

WAVE_1B_FILES = (
    "observation_service.py",
    "cninfo_backfill.py",
    "special_action_discovery.py",
    "special_action_discovery_helpers.py",
    "cninfo_daily_discovery.py",
    "cninfo_daily_anomalies.py",
    "cninfo_daily_maintenance.py",
    "cninfo_daily_maintenance_helpers.py",
    "validation_service.py",
    "tdx_xdxr_observation.py",
)

_TEST_TABLES = [
    InstrumentDB.__table__,
    TradingCalendarDB.__table__,
    DailyQuoteDB.__table__,
    AdjustmentFactorDB.__table__,
    AdjustmentFactorTdxDB.__table__,
    CorporateActionObservationDB.__table__,
    CorporateActionInstrumentStatusDB.__table__,
    CorporateActionEffectiveDateEvidenceDB.__table__,
    CorporateActionResolutionStateDB.__table__,
]


def _make_clock():
    ticks = [0]

    def _next() -> str:
        ticks[0] += 1
        return f"2026-12-30T14:00:{ticks[0]:02d}+00:00"

    return _next


async def _create_sqlite_db_ops(tmp_path: Path) -> tuple[DatabaseOperations, Any, Any]:
    db_path = tmp_path / "observation_test.db"
    sync_engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(sync_engine, tables=_TEST_TABLES)
    sync_session_factory = sessionmaker(bind=sync_engine, expire_on_commit=False)

    async_engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async_session_factory = async_sessionmaker(async_engine, expire_on_commit=False)

    db_ops = DatabaseOperations(auto_initialize=False)
    db_ops.engine = sync_engine
    db_ops.SessionLocal = sync_session_factory
    db_ops.async_engine = async_engine
    db_ops.AsyncSessionLocal = async_session_factory
    db_ops.get_session = sync_session_factory
    db_ops.get_async_session = async_session_factory
    return db_ops, async_engine, sync_engine


async def _seed_common_universe(db_ops: DatabaseOperations) -> None:
    async with db_ops.AsyncSessionLocal() as session:
        session.add_all([
            InstrumentDB(
                instrument_id="600000.SH",
                symbol="600000",
                name="浦发银行",
                exchange="SSE",
                type="stock",
                currency="CNY",
                status="active",
                is_active=True,
                listed_date=datetime(1999, 11, 10),
            ),
            InstrumentDB(
                instrument_id="600001.SH",
                symbol="600001",
                name="邯郸钢铁",
                exchange="SSE",
                type="stock",
                currency="CNY",
                status="active",
                is_active=True,
                listed_date=datetime(1998, 1, 22),
            ),
            InstrumentDB(
                instrument_id="000001.SZ",
                symbol="000001",
                name="平安银行",
                exchange="SZSE",
                type="stock",
                currency="CNY",
                status="active",
                is_active=True,
                listed_date=datetime(1991, 4, 3),
            ),
        ])
        for d in (
            datetime(2024, 6, 10),
            datetime(2024, 6, 11),
            datetime(2024, 6, 12),
            datetime(2024, 6, 13),
            datetime(2024, 6, 14),
            datetime(2024, 6, 17),
            datetime(2024, 6, 18),
        ):
            session.add(TradingCalendarDB(exchange="SSE", date=d, is_trading_day=True))
            session.add(TradingCalendarDB(exchange="SZSE", date=d, is_trading_day=True))
        await session.commit()


def _dispose(sync_engine: Any) -> None:
    sync_engine.dispose()


class TestWave1BStaticBoundaries:
    def test_file_line_counts_and_zero_forbidden_imports(self):
        forbidden = {
            "data_manager",
            "api",
            "scheduler",
            "main",
            "utils.task_manager",
            "scripts",
            "tests",
            "openspec",
        }
        for filename in WAVE_1B_FILES:
            path = CA_DIR / filename
            assert path.exists(), f"missing {path}"
            lines = path.read_text(encoding="utf-8").splitlines()
            assert len(lines) <= 1350, f"{filename} exceeds 1350 lines: {len(lines)}"

            tree = ast.parse("\n".join(lines), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        name = alias.name
                        assert name not in forbidden and not any(
                            name.startswith(prefix + ".") for prefix in forbidden
                        ), f"{filename}:{node.lineno} forbidden import {name}"
                elif isinstance(node, ast.ImportFrom) and node.module:
                    mod = node.module
                    assert mod not in forbidden and not any(
                        mod.startswith(prefix + ".") for prefix in forbidden
                    ), f"{filename}:{node.lineno} forbidden import {mod}"


class TestObservationValidationAndTdx:
    @pytest.mark.asyncio
    async def test_validate_a_share_corporate_actions_real_sqlite(self, tmp_path: Path):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            async with db_ops.AsyncSessionLocal() as session:
                session.add(
                    AdjustmentFactorTdxDB(
                        instrument_id="600000.SH",
                        ex_date=datetime(2024, 6, 14),
                        factor=1.05,
                        cumulative_factor=1.05,
                        pre_close=8.40,
                        fenhong=4.0,
                        songzhuangu=0.0,
                        peigu=0.0,
                        peigujia=0.0,
                        validation_result="computed_unvalidated",
                        source="tdx_xdxr",
                    )
                )
                session.add(
                    AdjustmentFactorDB(
                        instrument_id="600000.SH",
                        ex_date=datetime(2024, 6, 14),
                        source="baostock",
                        factor=1.05,
                        cumulative_factor=1.05,
                    )
                )
                await session.commit()

            async def _fake_eastmoney(**kwargs: Any) -> Dict[str, Any]:
                return {
                    "status": "success",
                    "source": "eastmoney_stock_fhps",
                    "rows": [
                        {
                            "代码": "600000",
                            "方案进度": "实施分配",
                            "除权除息日": "2024-06-14",
                            "现金分红-现金分红比例": 4.0,
                            "送转股份-送转总比例": 0.0,
                            "股权登记日": "2024-06-13",
                        }
                    ],
                }

            sm = CorporateActionStateMachine(clock=_make_clock())
            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=sm,
                hooks={"fetch_eastmoney_corporate_action_rows": _fake_eastmoney},
            )
            result = await svc.validate_a_share_corporate_actions(
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                exchanges=["SSE"],
                instrument_ids=["600000.SH"],
                reference_sources=["baostock"],
                scan_official_announcements=False,
            )
            assert result["operation"] == "a_share_corporate_action_validation"
            assert result["read_only"] is True
            assert result["universe"]["instrument_count"] == 1
            assert result["universe"]["tdx_events"] == 1
            assert result["universe"]["eastmoney_events"] == 1
            assert result["official_validation"]["status"] == "skipped"

            trail = svc.observation_audit_trail()
            assert len(trail) == 1
            assert trail[0]["from_stage"] == CorporateActionStage.OBSERVATION.value
            assert trail[0]["to_stage"] == CorporateActionStage.OBSERVATION.value
            assert trail[0]["reason"] == "validate_a_share_corporate_actions"
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_validate_empty_universe_returns_blocked(self, tmp_path: Path):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            svc = CorporateActionObservationService(db_ops=db_ops)
            result = await svc.validate_a_share_corporate_actions(
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                exchanges=["SSE"],
            )
            assert result["status"] == "blocked"
            assert "validation_universe_empty" in result["blockers"]
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_reconcile_tdx_xdxr_history_exact_shifted_and_conflict(
        self, tmp_path: Path
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            async with db_ops.AsyncSessionLocal() as session:
                session.add_all([
                    # Exact match on 600000.SH
                    AdjustmentFactorTdxDB(
                        instrument_id="600000.SH",
                        ex_date=datetime(2024, 6, 14),
                        factor=1.05,
                        cumulative_factor=1.05,
                        pre_close=8.40,
                        fenhong=4.0,
                        validation_result="computed_unvalidated",
                        source="tdx_xdxr",
                    ),
                    AdjustmentFactorDB(
                        instrument_id="600000.SH",
                        ex_date=datetime(2024, 6, 14),
                        source="baostock",
                        factor=1.05,
                        cumulative_factor=1.05,
                    ),
                    # Shifted match by 1 trading session on 600001.SH
                    AdjustmentFactorTdxDB(
                        instrument_id="600001.SH",
                        ex_date=datetime(2024, 6, 13),
                        factor=1.10,
                        cumulative_factor=1.10,
                        pre_close=5.0,
                        songzhuangu=1.0,
                        validation_result="computed_unvalidated",
                        source="tdx_xdxr",
                    ),
                    AdjustmentFactorDB(
                        instrument_id="600001.SH",
                        ex_date=datetime(2024, 6, 14),
                        source="baostock",
                        factor=1.10,
                        cumulative_factor=1.10,
                    ),
                    # Factor conflict on 000001.SZ
                    AdjustmentFactorTdxDB(
                        instrument_id="000001.SZ",
                        ex_date=datetime(2024, 6, 14),
                        factor=1.20,
                        cumulative_factor=1.20,
                        pre_close=10.0,
                        fenhong=10.0,
                        validation_result="computed_unvalidated",
                        source="tdx_xdxr",
                    ),
                    AdjustmentFactorDB(
                        instrument_id="000001.SZ",
                        ex_date=datetime(2024, 6, 14),
                        source="akshare",
                        factor=1.05,
                        cumulative_factor=1.05,
                    ),
                ])
                await session.commit()

            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=CorporateActionStateMachine(clock=_make_clock()),
            )
            result = await svc.reconcile_tdx_xdxr_history(
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                instrument_ids=["600000.SH", "600001.SH", "000001.SZ"],
                reference_sources=["baostock", "akshare"],
            )
            assert result["status"] == "partial"
            assert result["totals"]["exact_factor_matches"] == 1
            assert result["totals"]["shifted_factor_matches"] == 1
            assert result["totals"]["factor_conflicts"] == 1
            assert result["totals"]["tdx_event_only"] == 0
            assert result["totals"]["reference_factor_change_only"] == 0
            assert result["shifted_match_samples"][0]["trading_session_distance"] == 1
            assert svc.observation_audit_trail()[-1]["reason"] == "reconcile_tdx_xdxr_history"
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_backfill_tdx_xdxr_history_persists_raw_and_derived(
        self, tmp_path: Path
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)

            class _FakeXdxrClient:
                async def prepare_exchange(self, exchange: str) -> None:
                    return None

                async def get_xdxr_events(self, instrument_id: str) -> List[Dict[str, Any]]:
                    if instrument_id == "600000.SH":
                        return [
                            {
                                "date": date(2024, 6, 14),
                                "fenhong": 4.0,
                                "songzhuangu": 0.0,
                                "peigu": 0.0,
                                "peigujia": 0.0,
                            }
                        ]
                    return []

                async def get_adjustment_factors(
                    self,
                    instrument_id: str,
                    symbol: str,
                    start_dt: datetime,
                    end_dt: datetime,
                    *,
                    pre_close_overrides: Any = None,
                    events: Any = None,
                ) -> List[Dict[str, Any]]:
                    return [
                        {
                            "instrument_id": instrument_id,
                            "ex_date": datetime(2024, 6, 14),
                            "factor": 1.05,
                            "cumulative_factor": 1.05,
                            "pre_close": 8.40,
                            "fenhong": 4.0,
                            "songzhuangu": 0.0,
                            "peigu": 0.0,
                            "peigujia": 0.0,
                        }
                    ]

            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=CorporateActionStateMachine(clock=_make_clock()),
            )
            result = await svc.backfill_tdx_xdxr_history(
                exchanges=["SSE"],
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                instrument_ids=["600000.SH"],
                derive_factors=True,
                dry_run=False,
                xdxr_client=_FakeXdxrClient(),
            )
            assert result["status"] == "success"
            assert result["totals"]["raw_events"] == 1
            assert result["totals"]["saved_events"] == 1
            assert result["totals"]["derived_factors"] == 1
            assert result["event_instrument_ids"] == ["600000.SH"]
            rows = await db_ops.execute_read_query(
                "SELECT instrument_id, factor, pre_close FROM adjustment_factors_tdx"
            )
            assert len(rows) == 1
            assert rows[0]["instrument_id"] == "600000.SH"
            assert float(rows[0]["pre_close"]) == pytest.approx(8.40)
            assert svc.observation_audit_trail()[-1]["reason"] == "backfill_tdx_xdxr_history"
        finally:
            await engine.dispose()
            _dispose(sync_engine)


class TestDiscoveryBackfillAndMaintenance:
    @pytest.mark.asyncio
    async def test_discover_a_share_cninfo_daily_candidates_incremental(
        self, tmp_path: Path
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            async with db_ops.AsyncSessionLocal() as session:
                session.add(
                    CorporateActionInstrumentStatusDB(
                        instrument_id="600000.SH",
                        source="cninfo",
                        source_profile="cninfo_dividend",
                        coverage_status="indeterminate",
                        event_count=0,
                        missing_ex_date_count=0,
                        requested_start_date=datetime(2024, 1, 1),
                        requested_end_date=datetime(2024, 6, 1),
                        last_attempt_at=datetime(2024, 6, 10, 12, 0, 0),
                    )
                )
                session.add(
                    CorporateActionObservationDB(
                        instrument_id="600001.SH",
                        source="cninfo",
                        source_profile="cninfo_dividend",
                        source_event_key="cninfo:600001.SH:2024-06-14",
                        action_type="dividend",
                        announcement_date=datetime(2024, 6, 12),
                        ex_date=datetime(2024, 6, 14),
                        quality_status="complete",
                        is_current=True,
                        row_hash="hash_600001",
                        last_seen_run_id="r1",
                    )
                )
                await session.commit()

            async def _fake_scan(**kwargs: Any) -> Dict[str, Any]:
                return {
                    "status": "success",
                    "announcement_instrument_ids": ["000001.SZ"],
                    "announcement_source_profiles": {"000001.SZ": ["cninfo_dividend"]},
                    "deferred_announcement_instrument_ids": [],
                    "deferred_factor_instrument_ids": [],
                    "pages_scanned": 1,
                    "announcements_seen": 1,
                    "route_results": {},
                    "matched_records_by_exchange": {},
                    "matched_instruments_by_record": {},
                }

            sm = CorporateActionStateMachine(clock=_make_clock())
            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=sm,
                hooks={"scan_cninfo_daily_announcement_activity": _fake_scan},
            )
            result = await svc.discover_a_share_cninfo_daily_candidates(
                active_instruments=[
                    {"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SSE"},
                    {"instrument_id": "600001.SH", "symbol": "600001", "exchange": "SSE"},
                    {"instrument_id": "000001.SZ", "symbol": "000001", "exchange": "SZSE"},
                ],
                exchanges=["SSE", "SZSE"],
                start_date=date(2024, 6, 10),
                end_date=date(2024, 6, 15),
                safety_sweep_size=0,
            )
            assert result["status"] == "success"
            assert result["selection_mode"] == "incremental"
            assert result["retry_instrument_count"] == 1
            assert result["recent_event_instrument_count"] == 1
            assert set(result["candidate_ids"]) == {
                "600000.SH",
                "600001.SH",
                "000001.SZ",
            }
            assert "_announcement_governance_context" in result
            assert sm.history[-1].reason == "discover_a_share_cninfo_daily_candidates"
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_backfill_a_share_cninfo_corporate_actions_dry_run_and_execute(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            sm = CorporateActionStateMachine(clock=_make_clock())
            svc = CorporateActionObservationService(
                db_ops=db_ops,
                data_config={"data_dir": str(tmp_path)},
                state_machine=sm,
            )
            dry_res = await svc.backfill_a_share_cninfo_corporate_actions(
                start_date="2024-06-01",
                end_date="2024-06-30",
                exchanges=["SSE"],
                instrument_ids=["600000.SH"],
                dry_run=True,
            )
            assert dry_res["status"] == "dry_run"
            assert dry_res["endpoint_plan"]["target_count"] == 2

            from data_sources import cninfo_corporate_actions as cninfo_mod

            class _FakeProvider:
                def __init__(self, request_timeout_seconds: int = 60):
                    self.timeout = request_timeout_seconds

                def fetch_dividends(
                    self, instrument_id: str, symbol: str, *, start_date: date, end_date: date
                ):
                    return cninfo_mod.CninfoEndpointResult(
                        source_profile=cninfo_mod.DIVIDEND_PROFILE,
                        coverage_status="complete_with_events",
                        observations=[
                            {
                                "instrument_id": instrument_id,
                                "source": cninfo_mod.CNINFO_SOURCE,
                                "source_profile": cninfo_mod.DIVIDEND_PROFILE,
                                "source_event_key": f"cninfo:{instrument_id}:2024-06-14",
                                "action_type": "dividend",
                                "announcement_date": date(2024, 6, 7),
                                "record_date": date(2024, 6, 13),
                                "ex_date": date(2024, 6, 14),
                                "cash_dividend_per_share": 0.4,
                                "quality_status": "complete",
                            }
                        ],
                        rows_received=1,
                    )

                def fetch_allotments(
                    self, instrument_id: str, symbol: str, *, start_date: date, end_date: date
                ):
                    return cninfo_mod.CninfoEndpointResult(
                        source_profile=cninfo_mod.ALLOTMENT_PROFILE,
                        coverage_status="complete_no_events",
                        observations=[],
                        rows_received=0,
                    )

            monkeypatch.setattr(cninfo_mod, "CninfoCorporateActionProvider", _FakeProvider)

            exec_res = await svc.backfill_a_share_cninfo_corporate_actions(
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                exchanges=["SSE"],
                instrument_ids=["600000.SH"],
                dry_run=False,
                resume=False,
                request_interval_seconds=0.0,
                checkpoint_id="test_cninfo_obs_ckpt",
            )
            assert exec_res["status"] == "success"
            assert exec_res["counters"]["observations_inserted"] == 1
            assert exec_res["affected_instrument_ids"] == ["600000.SH"]
            assert len(sm.audit_trail()) == 2
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_maintain_primary_factors_xdxr_triage_and_mixed_event_isolation(
        self, tmp_path: Path
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            merged_calls: List[Dict[str, Any]] = []
            invalidated: List[str] = []
            persisted_governance: List[Dict[str, Any]] = []
            captured_xdxr_modes: List[str] = []

            async def _fake_status_light(series_version: str) -> Dict[str, Any]:
                return {
                    "series_version": series_version,
                    "status": "promoted",
                    "promotion_eligible": True,
                }

            async def _fake_list_statuses(*, series_version: str) -> List[Dict[str, Any]]:
                return [
                    {"instrument_id": "600000.SH"},
                    {"instrument_id": "600001.SH"},
                ]

            async def _fake_latest_quote_dates(*args: Any, **kwargs: Any) -> Dict[str, date]:
                return {"SSE": date(2024, 6, 18)}

            db_ops.get_adjustment_factor_series_status_light = _fake_status_light
            db_ops.list_adjustment_factor_instrument_statuses = _fake_list_statuses
            db_ops.get_latest_stock_quote_dates_by_exchange = _fake_latest_quote_dates

            async def _fake_discovery(**kwargs: Any) -> Dict[str, Any]:
                return {
                    "status": "success",
                    "selection_mode": "incremental",
                    "candidate_ids": ["600000.SH", "600001.SH"],
                    "candidate_count": 2,
                    "endpoint_targets": [],
                    "candidates": [
                        {"instrument_id": "600000.SH", "reasons": ["announcement_activity"]},
                        {"instrument_id": "600001.SH", "reasons": ["announcement_activity"]},
                    ],
                    "announcement_scan": {
                        "announcement_instrument_ids": ["600000.SH", "600001.SH"],
                        "deferred_factor_instrument_ids": [],
                    },
                    "_announcement_governance_context": {
                        "announcement_scan": {"deferred_factor_instrument_ids": []},
                        "pending_candidate_ids": ["600001.SH"],
                        "active_instruments": {
                            "600000.SH": {"exchange": "SSE"},
                            "600001.SH": {"exchange": "SSE"},
                        },
                    },
                }

            async def _fake_cninfo_backfill(**kwargs: Any) -> Dict[str, Any]:
                return {
                    "status": "success",
                    "affected_instrument_ids": ["600000.SH", "600001.SH"],
                    "errors": [],
                }

            async def _fake_tdx_backfill(**kwargs: Any) -> Dict[str, Any]:
                return {
                    "status": "success",
                    "event_instrument_ids": ["600000.SH"],
                }

            async def _fake_rebuild(**kwargs: Any) -> Dict[str, Any]:
                ids = list(kwargs.get("instrument_ids") or [])
                if kwargs.get("build_canonical"):
                    return {
                        "status": "success",
                        "candidate": {
                            "staging_series_version": f"staging_{len(ids)}",
                            "incremental_merge_eligible": True,
                            "row_count": len(ids),
                            "blocked_segment_count": 0,
                            "low_confidence_segment_count": 0,
                            "blocked_instrument_ids": [],
                            "blocking_quality_gates": {"candidate_write_success": True},
                        },
                        "cninfo_path": {"pending_count": 0, "pending_instrument_ids": []},
                        "tdx_path": {"pending_count": 0, "pending_instrument_ids": []},
                    }
                return {
                    "status": "success",
                    "cninfo_path": {"pending_count": 0, "pending_instrument_ids": []},
                    "tdx_path": {"pending_count": 0, "pending_instrument_ids": []},
                    "reconciliation": {"totals": {}},
                    "overall_completeness": {"overall_incomplete_instruments": 0},
                    "source_completeness": {
                        "cninfo": {"status": "success", "incomplete_instruments": 0, "all_instrument_ids": ids},
                        "tdx_reference": {"status": "success", "incomplete_instruments": 0, "all_instrument_ids": ids},
                    },
                }

            async def _fake_govern(**kwargs: Any) -> Dict[str, Any]:
                captured_xdxr_modes.append(str(kwargs.get("announcement_xdxr_llm_mode")))
                return {
                    "status": "success",
                    "execution_status": "success",
                    "readiness_status": "success",
                    "deferred_instrument_ids": [],
                    "unmatched_instrument_ids": [],
                    "promoted_instrument_ids": [],
                    "promoted_source_event_keys": [],
                    "announcement_only_triage": {
                        "inactive_instrument_ids": ["600001.SH"],
                    },
                    "llm": {
                        "unresolved_asymmetric_events": [
                            {
                                "instrument_id": "600001.SH",
                                "source_event_key": "cninfo:600001.SH:asym",
                                "effective_date": "2024-06-14",
                            }
                        ],
                    },
                }

            async def _fake_predecessor(*args: Any, **kwargs: Any) -> Dict[str, Any]:
                return {"eligible": True, "reason": "ready"}

            async def _fake_merge(**kwargs: Any) -> Dict[str, Any]:
                merged_calls.append(dict(kwargs))
                return {"status": "merged", "merged_count": len(kwargs["canonical_scope_ids"])}

            def _fake_persist_gov(discovery: Any, **kwargs: Any) -> Dict[str, int]:
                persisted_governance.append(dict(kwargs))
                return {"scan_states_persisted": 1, "audits_persisted": 0}

            sm = CorporateActionStateMachine(clock=_make_clock())
            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=sm,
                merge_promoted_target_runner=_fake_merge,
                hooks={
                    "effective_adjustment_factor_governance": lambda: (
                        {
                            "read_dataset": "canonical",
                            "canonical_series_version": "a_share_cninfo_primary_v1",
                        },
                        {"source": "runtime_manifest"},
                    ),
                    "discover_a_share_cninfo_daily_candidates": _fake_discovery,
                    "backfill_a_share_cninfo_corporate_actions": _fake_cninfo_backfill,
                    "backfill_tdx_xdxr_history": _fake_tdx_backfill,
                    "rebuild_cninfo_primary_adjustment_factors": _fake_rebuild,
                    "govern_cninfo_daily_anomalies": _fake_govern,
                    "canonical_predecessor_readiness": _fake_predecessor,
                    "invalidate_factor_cache": lambda inst_id=None: invalidated.append(str(inst_id)),
                    "persist_cninfo_daily_announcement_activity": _fake_persist_gov,
                },
            )
            result = await svc.maintain_a_share_cninfo_primary_factors(
                start_date=date(2024, 6, 10),
                end_date=date(2024, 6, 18),
                exchanges=["SSE"],
                announcement_xdxr_llm_mode="active",
                maintain_promoted_canonical=True,
                build_canonical=True,
            )
            assert captured_xdxr_modes == ["active"]
            assert persisted_governance[0]["pending_candidate_ids"] == []
            assert len(merged_calls) == 1
            assert merged_calls[0]["canonical_scope_ids"] == ["600000.SH"]
            assert invalidated == ["600000.SH"]
            cm = result["canonical_maintenance"]
            assert cm["status"] == "partial"
            assert cm["merged_instrument_count"] == 1
            assert cm["isolated_blocked_instrument_ids"] == ["600001.SH"]
            assert result["production_isolation"] is False
            assert [rec.reason for rec in sm.history] == [
                "maintain_a_share_cninfo_primary_factors",
                "discover_a_share_cninfo_daily_candidates",
                "backfill_a_share_cninfo_corporate_actions",
                "backfill_tdx_xdxr_history",
            ]
        finally:
            await engine.dispose()
            _dispose(sync_engine)

    @pytest.mark.asyncio
    async def test_discover_special_action_effective_dates_dry_run(
        self, tmp_path: Path
    ):
        db_ops, engine, sync_engine = await _create_sqlite_db_ops(tmp_path)
        try:
            await _seed_common_universe(db_ops)
            async with db_ops.AsyncSessionLocal() as session:
                session.add(
                    CorporateActionObservationDB(
                        instrument_id="600000.SH",
                        source="cninfo",
                        source_profile="cninfo_dividend",
                        source_event_key="cninfo:600000.SH:partial_1",
                        action_type="dividend",
                        announcement_date=datetime(2024, 6, 12),
                        record_date=datetime(2024, 6, 13),
                        ex_date=None,
                        cash_dividend_per_share=0.4,
                        quality_status="partial_missing_ex_date",
                        is_current=True,
                        row_hash="hash_p1",
                        last_seen_run_id="r1",
                    )
                )
                await session.commit()

            class _FakeScanResult:
                records = ()
                selected_records = ()
                announcements_seen = 0
                status = "success_empty"
                stop_reason = "empty"
                cursor_commit_allowed = True
                errors = ()

            class _FakeAnnouncementService:
                def acquire(self, query: Any, selectors: Any = None) -> Any:
                    return SimpleNamespace(scan_result=_FakeScanResult(), attempts=())

            sm = CorporateActionStateMachine(clock=_make_clock())
            svc = CorporateActionObservationService(
                db_ops=db_ops,
                state_machine=sm,
                official_announcement_service_builder=lambda **kw: _FakeAnnouncementService(),
            )
            result = await svc.discover_cninfo_special_action_effective_dates(
                start_date=date(2024, 6, 1),
                end_date=date(2024, 6, 30),
                exchanges=["SSE"],
                instrument_ids=["600000.SH"],
                dry_run=True,
            )
            assert result["status"] == "dry_run"
            assert result["operation"] == "a_share_cninfo_special_action_discovery"
            assert result["targets"]["batch_events"] == 1
            assert sm.history[-1].candidate_key is None
            assert sm.history[-1].reason == "discover_cninfo_special_action_effective_dates"
        finally:
            await engine.dispose()
            _dispose(sync_engine)
