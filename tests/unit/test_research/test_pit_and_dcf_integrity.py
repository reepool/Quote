"""Slice 1 regression tests: strict PIT zero-leakage, DCF v1/v2 parity, sector routing, and guardrails."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from research.dcf.v2 import (
    DcfV2Request,
    InstitutionalDcfV2Engine,
    MultiStageAssumptions,
    TerminalValueConfig,
    project_multistage_fcff,
)
from research.dcf_orchestration_service import DcfOrchestrationService
from research.engine.builtin_modules import (
    DcfV2ValuationModule,
    DcfValuationModule,
    RelativeValuationModule,
)
from research.engine.contracts import (
    ModuleExecutionResult,
    ModuleReadiness,
    ResearchExecutionContext,
    ResearchModule,
)
from research.engine.pipeline import (
    PipelineStepSpec,
    ResearchPipelineRunner,
    ResearchPipelineSpec,
)
from research.engine.registry import ResearchModuleRegistry
from research.market_regime import resolve_st_and_price_limits
from research.probability.conditional_probability import estimate_conditional_probability
from research.probability.contracts import ConditionalEventRequest, EventObservation
from research.repositories.valuation_repository import ValuationRepository
from research.valuation_service import ResearchValuationService


def _run(coro):
    return asyncio.run(coro)


def _create_temp_pit_valuation_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            """
            CREATE TABLE industry_taxonomy (
                taxonomy_system TEXT NOT NULL,
                taxonomy_version TEXT NOT NULL DEFAULT '',
                industry_code TEXT NOT NULL,
                industry_name TEXT NOT NULL,
                industry_level INTEGER NOT NULL DEFAULT 1,
                parent_code TEXT,
                sw_index_code TEXT,
                is_active INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE industry_memberships (
                instrument_id TEXT NOT NULL,
                taxonomy_system TEXT NOT NULL,
                taxonomy_version TEXT NOT NULL DEFAULT '',
                mapping_status TEXT NOT NULL,
                sw_l1_code TEXT,
                sw_l2_code TEXT,
                sw_l3_code TEXT,
                effective_date TEXT
            );
            CREATE TABLE industry_classification_history (
                row_hash TEXT NOT NULL PRIMARY KEY,
                instrument_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                exchange TEXT NOT NULL,
                taxonomy_system TEXT NOT NULL,
                taxonomy_version TEXT NOT NULL DEFAULT '',
                official_industry_code TEXT NOT NULL,
                official_start_date TEXT,
                official_update_time TEXT,
                classification_json TEXT NOT NULL,
                source TEXT NOT NULL,
                source_mode TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE valuation_history (
                instrument_id TEXT NOT NULL,
                symbol TEXT,
                exchange TEXT,
                as_of_date TEXT NOT NULL,
                currency TEXT,
                close_price REAL,
                market_cap REAL,
                float_market_cap REAL,
                pe_ratio REAL,
                pb_ratio REAL,
                ps_ratio REAL,
                pe_static REAL,
                pe_ttm REAL,
                pe_forward REAL,
                pb_mrq REAL,
                ps_static REAL,
                ps_ttm REAL,
                ps_forward REAL,
                calc_method TEXT,
                calc_version TEXT,
                parameter_hash TEXT,
                source TEXT,
                source_mode TEXT,
                data_as_of TEXT,
                details_json TEXT,
                ingestion_run_id INTEGER,
                created_at TEXT,
                updated_at TEXT
            );
            INSERT INTO industry_taxonomy VALUES
                ('sw', 'sw_2021', '340000', '食品饮料', 1, NULL, '801120', 1),
                ('sw', 'sw_2021', '340300', '饮料乳品', 2, '340000', '801124', 1),
                ('sw', 'sw_2021', '340301', '白酒', 3, '340300', '851231', 1);
            INSERT INTO industry_memberships VALUES
                ('600519.SH', 'sw', 'sw_2021', 'authoritative', '340000', '340300', '340301', '2020-01-01'),
                ('000858.SZ', 'sw', 'sw_2021', 'authoritative', '340000', '340300', '340301', '2020-01-01'),
                ('000568.SZ', 'sw', 'sw_2021', 'authoritative', '340000', '340300', '340301', '2026-01-01');
            INSERT INTO industry_classification_history VALUES
                ('h1', '600519.SH', '600519', 'SSE', 'sw', 'sw_2021', '340301', '2020-01-01', '2020-01-01', '{}', 'sw', 'official', '2020-01-01', '2020-01-01'),
                ('h2', '000858.SZ', '000858', 'SZSE', 'sw', 'sw_2021', '340301', '2020-01-01', '2020-01-01', '{}', 'sw', 'official', '2020-01-01', '2020-01-01'),
                ('h3', '000568.SZ', '000568', 'SZSE', 'sw', 'sw_2021', '340301', '2026-01-01', '2026-01-01', '{}', 'sw', 'official', '2026-01-01', '2026-01-01');
            INSERT INTO valuation_history (instrument_id, symbol, exchange, as_of_date, close_price, market_cap, pe_ratio, pe_ttm, pb_ratio, pb_mrq, ps_ratio, ps_ttm, data_as_of, details_json)
            VALUES
                ('600519.SH', '600519', 'SSE', '2025-06-27', 1400.0, 17500.0, 20.0, 20.0, 7.0, 7.0, 10.0, 10.0, '2026-12-31T10:00:00', '{}'),
                ('600519.SH', '600519', 'SSE', '2026-12-31', 1900.0, 23800.0, 30.0, 30.0, 10.0, 10.0, 15.0, 15.0, '2026-12-31T10:00:00', '{}'),
                ('000858.SZ', '000858', 'SZSE', '2025-06-27', 120.0, 4600.0, 15.0, 15.0, 3.5, 3.5, 5.0, 5.0, '2026-12-31T10:00:00', '{}'),
                ('000858.SZ', '000858', 'SZSE', '2026-12-31', 200.0, 7700.0, 25.0, 25.0, 6.0, 6.0, 9.0, 9.0, '2026-12-31T10:00:00', '{}'),
                ('000568.SZ', '000568', 'SZSE', '2026-12-31', 180.0, 2600.0, 22.0, 22.0, 5.0, 5.0, 8.0, 8.0, '2026-12-31T10:00:00', '{}');
            """
        )
        conn.commit()
    finally:
        conn.close()


def _make_fake_storage_for_relative(db_path: Path):
    class _ConnCtx:
        def __init__(self, path: Path):
            self._path = path
            self._conn = None

        def __enter__(self):
            self._conn = sqlite3.connect(str(self._path))
            self._conn.row_factory = sqlite3.Row
            return self._conn

        def __exit__(self, *_args):
            if self._conn is not None:
                self._conn.close()

    from contextlib import contextmanager

    class _FakeStorage:
        def __init__(self, path: Path):
            self.db_path = path
            self._repo = ValuationRepository(self)

        @contextmanager
        def valuation_database_scope(self):
            yield

        def get_connection(self):
            return _ConnCtx(self.db_path)

        def _apply_pragmas(self, conn):
            conn.execute("PRAGMA synchronous=NORMAL")

        def _deserialize_json(self, val):
            return {}

        def get_valuation_history_rows(self, *args, **kwargs):
            return self._repo.get_valuation_history_rows(*args, **kwargs)

        def get_latest_valuation_history_row(self, *args, **kwargs):
            return self._repo.get_latest_valuation_history_row(*args, **kwargs)

        def get_latest_peer_valuation_rows(self, *args, **kwargs):
            return self._repo.get_latest_peer_valuation_rows(*args, **kwargs)

        def get_industry_membership_as_of(self, instrument_id, as_of_date, *, taxonomy_system=None, include_snapshot=True):
            if str(as_of_date)[:10] >= "2020-01-01":
                return {
                    "instrument_id": instrument_id,
                    "taxonomy_system": taxonomy_system or "sw",
                    "taxonomy_version": "sw_2021",
                    "official_industry_code": "340301",
                    "mapping_status": "authoritative",
                    "effective_date": "2020-01-01",
                }
            return None

        def list_industry_taxonomy_records(self, *, taxonomy_system, taxonomy_version, industry_code, active_only=False, limit=1):
            nodes = {
                "340301": {"industry_code": "340301", "industry_name": "白酒", "industry_level": 3, "parent_code": "340300"},
                "340300": {"industry_code": "340300", "industry_name": "饮料乳品", "industry_level": 2, "parent_code": "340000"},
                "340000": {"industry_code": "340000", "industry_name": "食品饮料", "industry_level": 1, "parent_code": None},
            }
            return [nodes[industry_code]] if industry_code in nodes else []

        def list_industry_index_analysis_daily(self, **_kwargs):
            return []

        def get_financial_statement_bundles(self, _iid, include_statements=True, limit=20):
            return [
                {
                    "report_period": "2026-09-30",
                    "data_available_date": "2026-10-28",
                    "revenue": 99999.0,
                    "operating_profit": 55555.0,
                    "latest_facts": {"revenue": 99999.0, "operating_profit": 55555.0},
                },
                {
                    "report_period": "2025-03-31",
                    "data_available_date": "2025-04-28",
                    "revenue": 5000.0,
                    "operating_profit": 2500.0,
                    "operating_cf": 2200.0,
                    "capital_expenditure": 200.0,
                    "cash_and_equivalents": 1000.0,
                    "total_debt": 100.0,
                    "latest_facts": {
                        "revenue": 5000.0,
                        "operating_profit": 2500.0,
                        "operating_cf": 2200.0,
                        "capital_expenditure": 200.0,
                        "cash_and_equivalents": 1000.0,
                        "total_debt": 100.0,
                    },
                },
            ]

    return _FakeStorage(db_path)


def test_task_1_1_relative_valuation_enforces_full_pit_as_of_date(tmp_path):
    db_path = tmp_path / "pit_rel.db"
    _create_temp_pit_valuation_db(db_path)
    ident = ResearchValuationService().history_identity()
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            "UPDATE valuation_history SET calc_method = ?, calc_version = ?, parameter_hash = ?",
            (ident["calc_method"], ident["calc_version"], ident["parameter_hash"]),
        )
        conn.commit()
    storage = _make_fake_storage_for_relative(db_path)

    cfg = SimpleNamespace(
        modules={
            "valuation": {
                "enabled": True,
                "relative": {
                    "require_authoritative": True,
                    "benchmark_field": "sw_l2_code",
                    "min_peer_count": 1,
                    "max_peer_rows": 20,
                },
            }
        }
    )
    db_ops = Mock()
    db_ops.get_instrument_by_id = AsyncMock(
        return_value={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"}
    )
    svc = DcfOrchestrationService(
        db_ops=db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={"get_research_industry_index_benchmark_for_membership": AsyncMock(return_value=None)},
    )

    mod = RelativeValuationModule()
    res = _run(
        mod.execute(
            ResearchExecutionContext(as_of_date="2025-06-30"),
            mod.input_model(instrument_id="600519.SH"),
            mod.config_model(),
            services={"dcf_orchestration_service": svc},
        )
    )
    assert res.status == "success"
    assert res.data_available_cutoff <= "2025-06-30"
    assert res.data["valuation_date"] == "2025-06-27"
    assert res.data["subject_valuation"]["pe_ratio"] == pytest.approx(20.0)
    peer_ids = [p["instrument_id"] for p in res.data["peers"]]
    assert peer_ids == ["000858.SZ"]
    assert "000568.SZ" not in peer_ids
    assert all(p["as_of_date"] <= "2025-06-30" for p in res.data["peers"])

    # Date before any valuation row returns unavailable without leaking 2025/2026 rows
    res_old = _run(svc.get_research_relative_valuation("600519.SH", as_of_date="2020-01-01"))
    assert res_old["status"] == "unavailable"
    assert res_old["missing_reason"] == "no_valuation_on_or_before_as_of_date"
    assert res_old["valuation_date"] is None


def test_task_1_2_dcf_v1_and_v2_block_future_financials_even_in_research_mode():
    cfg = SimpleNamespace(modules={"valuation": {"enabled": True, "dcf": {"beta": {"enabled": False}}}})
    db_ops = Mock()
    db_ops.get_instrument_by_id = AsyncMock(
        return_value={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"}
    )
    db_ops.get_daily_data = AsyncMock(return_value=pd.DataFrame([{"close": 1500.0}]))
    storage = Mock()
    storage.get_financial_statement_bundles = Mock(
        return_value=[
            {
                "report_period": "2025-12-31",
                "data_available_date": "2026-03-30",
                "revenue": 1000.0,
                "operating_profit": 500.0,
                "capital_expenditure": 50.0,
                "shares_outstanding": 10.0,
            }
        ]
    )
    storage.get_industry_membership_as_of = Mock(return_value=None)
    storage.get_latest_valuation_input = Mock(return_value=None)
    svc = DcfOrchestrationService(
        db_ops=db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={"_get_dcf_risk_free_rate_context": AsyncMock(return_value=None)},
    )

    v1 = _run(
        svc.get_research_dcf_valuation(
            "600519.SH",
            valuation_date="2020-01-01",
            research_mode=True,
        )
    )
    assert v1["status"] == "unavailable"
    assert v1["missing_reason"] == "no_pit_financial_data_before_valuation_date"
    assert v1.get("equity_value") is None

    v2 = _run(
        svc.get_research_dcf_v2_valuation(
            "600519.SH",
            valuation_date="2020-01-01",
            request_payload={"research_mode": True},
        )
    )
    assert v2["status"] == "unavailable"
    assert v2["missing_reason"] == "no_pit_financial_data_before_valuation_date"
    assert v2.get("equity_value") is None

    # Direct engine invocation with explicit future financial bundle + research_mode=True
    engine_v2 = InstitutionalDcfV2Engine()
    direct = engine_v2.run(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-30",
            "revenue": 1000.0,
            "operating_profit": 500.0,
            "capital_expenditure": 50.0,
            "shares_outstanding": 10.0,
        },
        latest_close=150.0,
        overrides={"valuation_date": "2020-01-01", "research_mode": True},
    )
    assert direct["status"] == "unavailable"
    assert direct["missing_reason"] == "financial_fact_after_valuation_date"
    assert direct.get("equity_value") is None


def test_task_1_3_pipeline_blocks_pit_leak_and_unavailable_partial_dcf():
    from pydantic import BaseModel

    class _Empty(BaseModel):
        pass

    class _FutureLeakModule(ResearchModule):
        module_id = "test.future_leak.v1"
        version = "1.0.0"
        category = "primitive"
        display_name = "Future Leak"
        input_model = _Empty
        config_model = _Empty
        output_model = _Empty

        async def execute(self, context, inputs, config, *, services=None):
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="success",
                data={"x": 1},
                readiness=ModuleReadiness(status="production_ready", ready=True),
                input_hash="h1",
                parameter_hash="p1",
                data_available_cutoff="2026-12-31",
            )

    class _PartialBlockedModule(ResearchModule):
        module_id = "test.partial_blocked.v1"
        version = "1.0.0"
        category = "valuation_model"
        display_name = "Partial Blocked"
        input_model = _Empty
        config_model = _Empty
        output_model = _Empty

        async def execute(self, context, inputs, config, *, services=None):
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="partial",
                data={"equity_value": 999.0},
                readiness=ModuleReadiness(status="unavailable", ready=False, blockers=["missing_capex"]),
                blockers=["missing_capex"],
                input_hash="h1",
                parameter_hash="p1",
                data_available_cutoff="2025-06-01",
            )

    class _DownstreamModule(ResearchModule):
        module_id = "test.downstream.v1"
        version = "1.0.0"
        category = "decision"
        display_name = "Downstream"
        input_model = _Empty
        config_model = _Empty
        output_model = _Empty

        async def execute(self, context, inputs, config, *, services=None):
            return ModuleExecutionResult(
                module_id=self.module_id,
                version=self.version,
                status="success",
                data={"sized": True},
                readiness=ModuleReadiness(status="production_ready", ready=True),
                input_hash="h1",
                parameter_hash="p1",
                data_available_cutoff="2025-06-01",
            )

    reg = ResearchModuleRegistry()
    reg.register(_FutureLeakModule())
    reg.register(_PartialBlockedModule())
    reg.register(_DownstreamModule())
    runner = ResearchPipelineRunner(reg)

    # 1) Future cutoff > as_of fails pipeline and skips downstream
    leak_res = _run(
        runner.run(
            ResearchPipelineSpec(
                pipeline_id="leak_test",
                as_of_date="2025-06-30",
                steps=[
                    PipelineStepSpec(step_id="s1", module_id="test.future_leak.v1"),
                    PipelineStepSpec(step_id="s2", module_id="test.downstream.v1", depends_on=["s1"]),
                ],
            )
        )
    )
    assert leak_res.status == "failed"
    assert leak_res.steps["s1"].status == "failed"
    assert "pit_cutoff_exceeded:2026-12-31>2025-06-30" in leak_res.steps["s1"].error
    assert leak_res.steps["s2"].status == "skipped"

    # 2) Partial + unavailable/blocked upstream blocks downstream sizing
    part_res = _run(
        runner.run(
            ResearchPipelineSpec(
                pipeline_id="partial_block_test",
                as_of_date="2025-06-30",
                steps=[
                    PipelineStepSpec(step_id="dcf", module_id="test.partial_blocked.v1"),
                    PipelineStepSpec(step_id="size", module_id="test.downstream.v1", depends_on=["dcf"]),
                ],
            )
        )
    )
    assert part_res.status != "success"
    assert part_res.steps["size"].status == "skipped"

    # 3) DcfV2ValuationModule readiness.ready must be False when status=partial and readiness=unavailable
    mock_svc = Mock()
    mock_svc.get_research_dcf_v2_valuation = AsyncMock(
        return_value={
            "status": "partial",
            "readiness": {"level": "unavailable", "blockers": ["revenue_required"]},
            "diagnostics": {"blockers": ["revenue_required"]},
            "warnings": [],
            "data_available_cutoff": "2025-06-01",
        }
    )
    v2_mod = DcfV2ValuationModule()
    v2_env = _run(
        v2_mod.execute(
            ResearchExecutionContext(as_of_date="2025-06-30"),
            v2_mod.input_model(instrument_id="600519.SH"),
            v2_mod.config_model(),
            services={"dcf_orchestration_service": mock_svc},
        )
    )
    assert v2_env.readiness.ready is False
    assert v2_env.readiness.status == "unavailable"


def test_task_1_4_st_limit_and_conditional_probability_pit_guards():
    lim = resolve_st_and_price_limits(
        "600519.SH",
        trade_date="2026-12-31",
        as_of_date="2025-06-30",
        pre_close=1500.0,
    )
    assert lim.status == "unavailable"
    assert "trade_date_after_as_of_date" in lim.warnings

    # Trading-day mode without calendar fails closed (excludes missing outcome_date)
    prob_no_cal = estimate_conditional_probability(
        ConditionalEventRequest(
            as_of_date="2026-12-31",
            horizon_days=20,
            observations=[
                EventObservation(
                    event_date="2026-01-10",
                    outcome_date=None,
                    condition_met=True,
                    target_occurred=True,
                ),
            ],
        )
    )
    assert prob_no_cal.excluded_missing_outcome_date == 1
    assert prob_no_cal.total_observations == 0
    assert "missing_outcome_date_excluded_unresolved_trading_horizon" in prob_no_cal.warnings

    # Explicit calendar_days mode infers calendar days conservatively
    prob_cal_days = estimate_conditional_probability(
        ConditionalEventRequest(
            as_of_date="2026-12-31",
            horizon_days=20,
            horizon_unit="calendar_days",
            observations=[
                EventObservation(
                    event_date="2026-01-10",
                    outcome_date=None,
                    condition_met=True,
                    target_occurred=True,
                ),
                EventObservation(
                    event_date="2026-12-20",
                    outcome_date=None,
                    condition_met=True,
                    target_occurred=True,
                ),
            ],
        )
    )
    assert prob_cal_days.excluded_future_events == 1
    assert prob_cal_days.total_observations == 1
    assert "outcome_date_inferred_calendar_days" in prob_cal_days.warnings

    # National Day long holiday: 2025-09-25 + 20 trading days = 2025-10-31 > 2025-10-27 -> EXCLUDED!
    trading_cal = [
        "2025-09-25", "2025-09-26", "2025-09-29", "2025-09-30",
        "2025-10-09", "2025-10-10", "2025-10-13", "2025-10-14",
        "2025-10-15", "2025-10-16", "2025-10-17", "2025-10-20",
        "2025-10-21", "2025-10-22", "2025-10-23", "2025-10-24",
        "2025-10-27", "2025-10-28", "2025-10-29", "2025-10-30",
        "2025-10-31",
    ]
    prob_holiday = estimate_conditional_probability(
        ConditionalEventRequest(
            as_of_date="2025-10-27",
            horizon_days=20,
            horizon_unit="trading_days",
            trading_dates=trading_cal,
            observations=[
                EventObservation(
                    event_date="2025-09-25",
                    outcome_date=None,
                    condition_met=True,
                    target_occurred=True,
                ),
            ],
        )
    )
    assert prob_holiday.excluded_future_events == 1
    assert prob_holiday.total_observations == 0
    assert "outcome_date_inferred_trading_calendar" in prob_holiday.warnings


def test_task_1_5_dcf_v2_inherits_shared_local_market_inputs_from_v1():
    cfg = SimpleNamespace(
        modules={
            "valuation": {
                "enabled": True,
                "dcf": {
                    "beta": {"enabled": True, "benchmark_family": "market_default", "window_days": 252}
                },
            }
        }
    )
    db_ops = Mock()
    db_ops.get_instrument_by_id = AsyncMock(
        return_value={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE", "sw_l1_name": "食品饮料"}
    )
    db_ops.get_daily_data = AsyncMock(return_value=pd.DataFrame([{"close": 1500.0}]))
    storage = Mock()
    storage.get_financial_statement_bundles = Mock(
        return_value=[
            {
                "report_period": "2025-12-31",
                "data_available_date": "2026-03-30",
                "revenue": 1000.0,
                "operating_profit": 400.0,
                "capital_expenditure": 50.0,
                "depreciation_and_amortization": 30.0,
                "change_in_working_capital": 10.0,
                "cash_and_equivalents": 200.0,
                "total_debt": 0.0,
                "shares_outstanding": 10.0,
            }
        ]
    )
    storage.get_industry_membership = Mock(return_value={"sw_l1_name": "食品饮料", "mapping_status": "authoritative"})
    storage.get_latest_valuation_input = Mock(return_value=None)

    rf_mock = AsyncMock(
        return_value={
            "value": 0.0178,
            "source": "local_china_treasury_10y",
            "source_profile": "interests_db",
            "quality_flag": "official",
            "as_of_date": "2026-04-18",
        }
    )
    beta_mock = AsyncMock(
        return_value={
            "items": [
                {
                    "status": "success",
                    "beta": 0.72,
                    "quality_flag": "high",
                    "benchmark_family": "market_default",
                    "benchmark_instrument_id": "000300.SH",
                    "window_days": 252,
                    "as_of_date": "2026-04-18",
                }
            ]
        }
    )
    svc = DcfOrchestrationService(
        db_ops=db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={
            "_get_dcf_risk_free_rate_context": rf_mock,
            "get_research_beta": beta_mock,
        },
    )

    v1 = _run(svc.get_research_dcf_valuation("600519.SH", valuation_date="2026-04-20"))
    v2 = _run(svc.get_research_dcf_v2_valuation("600519.SH", valuation_date="2026-04-20"))
    assert v1["status"] == "success"
    assert v2["status"] == "success"
    assert v2["beta"] == pytest.approx(v1["beta"]) == pytest.approx(0.72)
    assert v2["beta_source"] == v1["beta_source"] == "beta_on_demand"
    assert v2["risk_free_rate"] == pytest.approx(0.0178)
    assert v2["risk_free_rate_source"] == "local_china_treasury_10y"


def test_task_1_6_sector_routing_hard_constraints_nwc_and_anomaly_guardrails():
    engine = InstitutionalDcfV2Engine()
    base_fin = {
        "report_period": "2025-12-31",
        "data_available_date": "2026-03-30",
        "revenue": 1000.0,
        "operating_profit": 200.0,
        "capital_expenditure": 60.0,
        "depreciation_and_amortization": 40.0,
        "change_in_working_capital": -150.0,
        "cash_and_equivalents": 100.0,
        "total_debt": 200.0,
        "inventory": 600.0,
        "shares_outstanding": 10.0,
    }

    # 1) CATL profile (电力设备 / 电池) MUST NOT select utility_fcfe_or_ddm.v1
    catl_res = engine.run(
        instrument={
            "instrument_id": "300750.SZ",
            "symbol": "300750",
            "exchange": "SZSE",
            "name": "宁德时代",
            "sw_l1_name": "电力设备",
            "sw_l2_name": "电池",
        },
        financial_bundle=base_fin,
        latest_close=200.0,
        overrides={"valuation_date": "2026-04-20", "discount_rate": 0.10},
    )
    assert catl_res["model_profile"] != "utility_fcfe_or_ddm.v1"

    # 2) Loss-making real estate developer (Vanke profile) MUST select real_estate_nav_dcf.v1
    vanke_fin = {**base_fin, "operating_profit": -100.0, "net_income": -120.0}
    vanke_res = engine.run(
        instrument={
            "instrument_id": "000002.SZ",
            "symbol": "000002",
            "exchange": "SZSE",
            "name": "万科A",
            "sw_l1_name": "房地产",
            "sw_l2_name": "房地产开发",
        },
        financial_bundle=vanke_fin,
        latest_close=10.0,
        overrides={"valuation_date": "2026-04-20", "discount_rate": 0.10},
    )
    assert vanke_res["model_profile"] == "real_estate_nav_dcf.v1"

    # 3) Bank requesting nonfinancial_fcff.v1 without force_model=True MUST be rejected
    bank_rej = engine.run(
        instrument={
            "instrument_id": "600036.SH",
            "symbol": "600036",
            "exchange": "SSE",
            "name": "招商银行",
            "sw_l1_name": "银行",
        },
        financial_bundle=base_fin,
        latest_close=35.0,
        overrides={"valuation_date": "2026-04-20", "model_profile": "nonfinancial_fcff.v1"},
    )
    assert bank_rej["status"] == "unavailable"
    assert bank_rej["missing_reason"] == "financial_model_constraint_violation"

    # 4) Negative NWC fades linearly to >= 0 in terminal year
    proj = project_multistage_fcff(
        scenario="base",
        starting_revenue=1000.0,
        initial_growth=0.10,
        terminal_growth=0.03,
        initial_operating_margin=0.15,
        target_operating_margin=0.15,
        tax_rate=0.25,
        depreciation_to_sales=0.04,
        capex_to_sales=0.05,
        working_capital_to_sales=-0.10,
        wacc=0.10,
        explicit_years=5,
        fade_years=5,
        discounting_convention="end_of_year",
        fade_shape="linear",
        tv_config=TerminalValueConfig(method="gordon_growth"),
        net_debt_bridge={"net_debt": 0.0},
        shares_outstanding=10.0,
        latest_close=100.0,
    )
    assert proj["forecast_rows"][-1]["working_capital_to_sales"] == pytest.approx(0.0)
    assert proj["forecast_rows"][-1]["change_in_working_capital"] >= 0.0

    # 5) Narrow WACC - g spread + extreme price divergence downgrades valuation_confidence to anomalous
    anom = engine.run_request(
        DcfV2Request(
            instrument_id="600519.SH",
            valuation_date="2026-04-20",
            model_profile="nonfinancial_fcff.v1",
            discount_rate=0.033,
            assumptions=MultiStageAssumptions(terminal_growth=0.03),
        ),
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={**base_fin, "change_in_working_capital": 10.0},
        latest_close=5.0,
    )
    assert anom["valuation_confidence"] == "anomalous"
    assert anom["readiness"]["ready"] is False
    assert anom["readiness"]["level"] == "anomalous"
    assert "narrow_wacc_terminal_growth_spread" in anom["anomaly_flags"]
    assert "extreme_price_divergence" in anom["anomaly_flags"]


def test_task_2_1_historical_sw_l2_beta_resolves_official_industry_code():
    from datetime import date
    from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService

    storage = Mock()
    storage.get_industry_membership_as_of = Mock(
        return_value={
            "instrument_id": "600519.SH",
            "taxonomy_system": "sw",
            "taxonomy_version": "sw_2021",
            "official_industry_code": "340301",
            "effective_date": "2020-01-01",
        }
    )
    storage.list_industry_taxonomy_records = Mock(
        side_effect=lambda **kw: (
            [{"industry_code": "340301", "industry_name": "白酒", "industry_level": 3, "parent_code": "340300"}]
            if kw["industry_code"] == "340301"
            else [{"industry_code": "340300", "industry_name": "饮料乳品", "industry_level": 2, "parent_code": "340000", "sw_index_code": "801124"}]
        )
    )
    svc = CompanyAndAnalyticsReadService(research_storage_provider=lambda: storage)
    bm = _run(
        svc._resolve_research_beta_industry_benchmark(
            {"instrument_id": "600519.SH", "exchange": "SSE"},
            as_of_date=date(2025, 6, 30),
        )
    )
    assert bm["benchmark_instrument_id"] == "801124"
    assert bm["benchmark_name"] == "饮料乳品"
    assert bm["selection_rule"] == "historical_pit_sw_l2_membership"


def test_task_2_2_legacy_schemas_accept_bank_broker_and_extended_relative():
    from api.schemas.financials import (
        ResearchDcfScenarioResponse,
        ResearchDcfSensitivityPointResponse,
        ResearchRelativeValuationResponse,
    )

    sc = ResearchDcfScenarioResponse(
        scenario="base",
        roe=0.14,
        cost_of_equity=0.095,
        implied_pb=1.15,
        excess_capital=120.0,
        equity_value=950.0,
        intrinsic_value_per_share=38.0,
    )
    assert sc.growth_rate is None
    assert sc.roe == pytest.approx(0.14)

    sp = ResearchDcfSensitivityPointResponse(roe=0.13, cost_of_equity=0.10, intrinsic_value_per_share=35.0)
    assert sp.growth_rate is None

    rel = ResearchRelativeValuationResponse(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SSE",
        status="success",
        calc_method="relative_valuation_builtin",
        calc_version="relative_valuation.v2",
        parameter_hash="abc",
        peer_count=3,
        as_of_date="2025-06-30",
        valuation_date="2025-06-27",
        data_available_cutoff="2025-06-27",
        extended_multiples={"dividend_yield": {"value": 0.032, "status": "available"}},
    )
    assert rel.data_available_cutoff == "2025-06-27"
    assert rel.extended_multiples["dividend_yield"]["value"] == pytest.approx(0.032)


def test_task_2_3_research_engine_router_resolves_dm_config(tmp_path):
    from api.routers.research_engine import _build_services

    fake_cfg = Mock()
    fake_cfg.get_database_path = Mock(side_effect=lambda name: tmp_path / f"{name}.db")
    dm = SimpleNamespace(config=fake_cfg)
    services = _build_services(dm)
    assert services["quotes_db_path"] == tmp_path / "quotes.db"
    assert services["interests_db_path"] == tmp_path / "interests.db"


def test_task_2_5_commodity_exposure_bridge_and_cyclical_dcf_sensitivity(tmp_path):
    import json
    from research.dcf_context_assembler import DcfContextAssembler
    from research.knowledge.company_profile_adapter import CompanyProfileKnowledgeAdapter

    # Minimal read index + V3 JSON artifact
    corpus = tmp_path / "corpus"
    corpus.mkdir()
    artifact_file = corpus / "sample.json"
    artifact_file.write_text(json.dumps({"work_id": "w1", "workpaper": {"elements": {}, "evidence": []}}), encoding="utf-8")
    idx_db = corpus / "company_profile_read_index.sqlite3"
    with sqlite3.connect(str(idx_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE record_files (
                filename TEXT, source_sha256 TEXT, parse_status TEXT, schema_version TEXT,
                work_id TEXT, instrument_id TEXT, exchange TEXT, report_period TEXT,
                fiscal_year INTEGER, document_type TEXT, document_version TEXT,
                review_status TEXT, is_enrichment INTEGER, is_review_recovery INTEGER,
                has_independent_release INTEGER, fact_count INTEGER, metric_count INTEGER,
                non_null_metric_count INTEGER, published_at TEXT,
                effective_knowledge_date TEXT, audit_opinion_type TEXT
            );
            INSERT INTO record_files VALUES (
                'sample.json', 'sha1', 'ok', 'v3', 'w1', '601088.SH', 'SSE',
                '2025-12-31', 2025, 'annual_report', 'v1', 'completed', 0, 0, 0,
                5, 2, 2, '2026-03-31', '2026-03-31', 'unqualified'
            );
            """
        )

    res_db = tmp_path / "research.db"
    with sqlite3.connect(str(res_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE company_commodity_exposures (
                exposure_id TEXT, instrument_id TEXT, report_period TEXT, commodity_id TEXT,
                exposure_role TEXT, direction TEXT, materiality TEXT, mapping_basis TEXT,
                price_series_id TEXT, evidence_id TEXT, data_available_date TEXT,
                confidence REAL, review_status TEXT, effective_from TEXT, effective_to TEXT,
                knowledge_from TEXT, knowledge_to TEXT, fact_ids_json TEXT, metadata_json TEXT
            );
            INSERT INTO company_commodity_exposures VALUES
                ('e_app', '601088.SH', '2025-12-31', 'COMMODITY.polymer', 'revenue', 'positive', 'medium', 'direct', NULL, 'ev1', '2026-03-31', 0.9, 'approved', '2026-01-01', NULL, '2026-03-31', NULL, '[]', '{}'),
                ('e_coal', '601088.SH', '2025-12-31', 'COMMODITY.coal.thermal_coal', 'revenue', 'positive', 'high', 'direct', 'CMD.COAL.TEST', 'ev2', '2026-03-31', 0.85, 'derived_from_v3_profile', '2026-01-01', NULL, '2026-03-31', NULL, '[]', '{"mention_count": 12}'),
                ('e_fut', '601088.SH', '2026-12-31', 'COMMODITY.future', 'revenue', 'positive', 'high', 'direct', 'CMD.FUTURE', 'ev3', '2026-12-31', 0.99, 'approved', '2026-12-31', NULL, '2026-12-31', NULL, '[]', '{}');
            """
        )

    adapter = CompanyProfileKnowledgeAdapter(corpus_root=corpus, research_db_path=res_db)
    ctx = adapter.get_profile_context("601088.SH", as_of_date="2026-04-20")
    assert len(ctx["approved_exposures"]) == 1
    assert ctx["approved_exposures"][0]["exposure_id"] == "e_app"
    assert len(ctx["candidate_exposures"]) == 1
    assert ctx["candidate_exposures"][0]["exposure_id"] == "e_coal"
    assert ctx["candidate_exposures"][0]["governance_tier"] == "v3_profile_derived_evidence_backed"
    assert ctx["candidate_exposures"][0]["price_series_id"] == "CMD.COAL.TEST"
    # Default executable_exposure_mappings MUST stay strictly approved-only (zero derived rows)
    assert ctx["executable_exposure_mappings"] == []
    assert ctx["market_link_status"] == "not_linked"
    assert ctx["readiness"]["approved_company_exposure_count"] == 1
    assert ctx["readiness"]["derived_v3_exposure_count"] == 1
    assert ctx["readiness"]["executable_mapping_count"] == 0

    # Futures DB with strictly PIT observations (post-cutoff ignored)
    fut_db = tmp_path / "futures.db"
    with sqlite3.connect(str(fut_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE commodity_price_observations (
                series_id TEXT, observation_date TEXT, value REAL, currency TEXT, unit TEXT
            );
            INSERT INTO commodity_price_observations VALUES
                ('CMD.COAL.TEST', '2024-01-10', 600.0, 'CNY', 'ton'),
                ('CMD.COAL.TEST', '2024-06-10', 700.0, 'CNY', 'ton'),
                ('CMD.COAL.TEST', '2025-01-10', 800.0, 'CNY', 'ton'),
                ('CMD.COAL.TEST', '2026-04-10', 950.0, 'CNY', 'ton'),
                ('CMD.COAL.TEST', '2026-12-31', 5000.0, 'CNY', 'ton');
            """
        )

    assembler = DcfContextAssembler()
    # Default (allow_derived=False): derived mapping MUST NOT alter automatic DCF
    cyc_default = _run(
        assembler.resolve_cyclical_commodity_context(
            "601088.SH",
            valuation_date="2026-04-20",
            business_profile_context=ctx,
            futures_db_path=str(fut_db),
        )
    )
    assert cyc_default is None

    # Explicit opt-in (allow_derived=True): derived mapping drives mid-cycle normalization
    cyc = _run(
        assembler.resolve_cyclical_commodity_context(
            "601088.SH",
            valuation_date="2026-04-20",
            business_profile_context=ctx,
            futures_db_path=str(fut_db),
            allow_derived=True,
        )
    )
    assert cyc is not None
    assert cyc["review_status"] == "derived_from_v3_profile"
    assert cyc["latest_price"] == pytest.approx(950.0)
    assert cyc["latest_observation_date"] == "2026-04-10"
    assert cyc["price_percentile"] == pytest.approx(1.0)
    assert cyc["cycle_state"] == "peak"

    # Cyclical DCF v2 uses price_percentile to normalize margin & emits sensitivity & disclosed params
    engine = InstitutionalDcfV2Engine()
    res_default = engine.run(
        instrument={"instrument_id": "601088.SH", "symbol": "601088", "exchange": "SSE", "sw_l1_name": "煤炭"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-31",
            "revenue": 1000.0,
            "operating_profit": 300.0,
            "capital_expenditure": 80.0,
            "depreciation_and_amortization": 50.0,
            "change_in_working_capital": 5.0,
            "cash_and_equivalents": 100.0,
            "total_debt": 100.0,
            "shares_outstanding": 10.0,
        },
        latest_close=30.0,
        overrides={
            "valuation_date": "2026-04-20",
            "discount_rate": 0.10,
        },
    )
    assert res_default["cyclical_model_diagnostics"]["target_midcycle_margin"] == pytest.approx(
        res_default["cyclical_model_diagnostics"]["current_operating_margin"]
    )
    assert res_default["cyclical_model_diagnostics"]["commodity_margin_pass_through"] == pytest.approx(0.35)
    assert res_default["cyclical_model_diagnostics"]["cycle_reversion_strength"] == pytest.approx(0.16)

    res = engine.run(
        instrument={"instrument_id": "601088.SH", "symbol": "601088", "exchange": "SSE", "sw_l1_name": "煤炭"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-31",
            "revenue": 1000.0,
            "operating_profit": 300.0,
            "capital_expenditure": 80.0,
            "depreciation_and_amortization": 50.0,
            "change_in_working_capital": 5.0,
            "cash_and_equivalents": 100.0,
            "total_debt": 100.0,
            "shares_outstanding": 10.0,
        },
        latest_close=30.0,
        overrides={
            "valuation_date": "2026-04-20",
            "discount_rate": 0.10,
            "commodity_cycle_context": cyc,
            "sector_overrides": {"allow_derived_commodity_exposures": True},
        },
    )
    assert res["status"] == "success"
    assert res["model_profile"] == "cyclical_fcff_midcycle.v1"
    assert "cyclical_commodity_mapping_derived_unapproved" in res["warnings"]
    diag = res["cyclical_model_diagnostics"]
    assert diag["target_midcycle_margin"] < diag["current_operating_margin"]
    assert res["assumptions"]["cyclical_transmission"]["commodity_margin_pass_through"] == pytest.approx(0.35)
    sens = diag["commodity_price_sensitivity"]
    assert len(sens) == 3
    assert sens[0]["intrinsic_value_per_share"] < sens[1]["intrinsic_value_per_share"] < sens[2]["intrinsic_value_per_share"]


def test_round1_fixes_futures_fallback_sw_name_lookup_and_macro_pit_blocker(tmp_path):
    from research.dcf_context_assembler import DcfContextAssembler
    from research.engine.decision_modules import MacroAndMarketRegimeModule

    # Fix #1: Top-ranked series missing; falls through to second series stored as .main in futures_price_bars
    fut_db = tmp_path / "fut_bars.db"
    with sqlite3.connect(str(fut_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE commodity_price_observations (
                series_id TEXT, observation_date TEXT, value REAL
            );
            CREATE TABLE futures_price_bars (
                series_id TEXT, trade_date TEXT, close REAL, settlement REAL
            );
            INSERT INTO futures_price_bars VALUES
                ('CNF.AU.SHFE.main', '2024-06-01', 550.0, 552.0),
                ('CNF.AU.SHFE.main', '2025-06-01', 720.0, 725.0),
                ('CNF.AU.SHFE.main', '2026-04-10', 800.0, 805.0),
                ('CNF.AU.SHFE.main', '2026-12-31', 1500.0, 1500.0);
            """
        )
    assembler = DcfContextAssembler()
    cyc = _run(
        assembler.resolve_cyclical_commodity_context(
            "601899.SH",
            valuation_date="2026-04-20",
            business_profile_context={
                "candidate_exposures": [
                    {"exposure_id": "e1", "price_series_id": "CNF.LC.GFEX", "evidence_id": "ev1", "exposure_role": "revenue", "review_status": "derived_from_v3_profile", "confidence": 0.95},
                    {"exposure_id": "e2", "price_series_id": "CNF.AU.SHFE", "evidence_id": "ev2", "exposure_role": "revenue", "review_status": "derived_from_v3_profile", "confidence": 0.85},
                ]
            },
            futures_db_path=str(fut_db),
            allow_derived=True,
        )
    )
    assert cyc is not None
    assert cyc["series_id"] == "CNF.AU.SHFE.main"
    assert cyc["latest_price"] == pytest.approx(805.0)
    assert cyc["latest_observation_date"] == "2026-04-10"

    # Fix #2: MacroAndMarketRegimeModule rejects trade_date > as_of_date with ready=False and blocker
    macro_mod = MacroAndMarketRegimeModule()
    mod_res = _run(
        macro_mod.execute(
            ResearchExecutionContext(as_of_date="2025-06-30"),
            macro_mod.input_model(instrument_id="600519.SH", trade_date="2026-12-31", pre_close=1500.0),
            macro_mod.config_model(include_macro_regime=False, include_price_limits=True),
        )
    )
    assert mod_res.status == "unavailable"
    assert mod_res.readiness.ready is False
    assert "trade_date_after_as_of_date" in mod_res.blockers
    assert "trade_date_after_as_of_date" in mod_res.readiness.blockers

    # Pipeline fails when MacroAndMarketRegimeModule receives future trade_date
    reg = ResearchModuleRegistry()
    reg.register(macro_mod)
    pipe_res = _run(
        ResearchPipelineRunner(reg).run(
            ResearchPipelineSpec(
                pipeline_id="macro_pit_guard",
                as_of_date="2025-06-30",
                steps=[
                    PipelineStepSpec(
                        step_id="regime",
                        module_id="market_regime.macro_st_limit.v1",
                        inputs={"instrument_id": "600519.SH", "trade_date": "2026-12-31", "pre_close": 1500.0},
                        config={"include_macro_regime": False, "include_price_limits": True},
                    )
                ],
            )
        )
    )
    assert pipe_res.status == "failed"

    # Fix #3: resolve_historical_sw_index_code falls back to industry_index_analysis_daily name lookup
    idx_db = tmp_path / "idx.db"
    with sqlite3.connect(str(idx_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE industry_index_analysis_daily (sw_index_code TEXT, sw_index_name TEXT);
            INSERT INTO industry_index_analysis_daily VALUES ('801125', '白酒Ⅱ'), ('801125', '白酒Ⅱ');
            """
        )
    from contextlib import contextmanager

    class _IdxStorage:
        def list_industry_taxonomy_records(self, **_kw):
            return [{"industry_code": "340500", "industry_name": "白酒Ⅱ", "sw_index_code": None}]

        @contextmanager
        def get_connection(self):
            c = sqlite3.connect(str(idx_db))
            try:
                yield c
            finally:
                c.close()

    resolved_code = _run(
        assembler.resolve_historical_sw_index_code(
            _IdxStorage(),
            {"taxonomy_system": "sw", "taxonomy_version": "sw_2021", "sw_l2_code": "340500"},
            "sw_l2_code",
        )
    )
    assert resolved_code == "801125"


@pytest.mark.parametrize("discount_rate", [0.026, 0.030])
def test_round3_a1_anomalous_dcf_v2_blocked_from_position_sizing(discount_rate: float):
    """A1: Real DCF v2 with narrow WACC-g spread must be blocked from Kelly sizing."""
    from research.engine.builtin_modules import DcfV2ValuationModule
    from research.engine.decision_modules import PositionSizingModule

    engine = InstitutionalDcfV2Engine()
    dcf_payload = engine.run(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE", "sw_l1_name": "食品饮料"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-31",
            "revenue": 1500.0,
            "operating_profit": 800.0,
            "capital_expenditure": 50.0,
            "depreciation_and_amortization": 40.0,
            "change_in_working_capital": 10.0,
            "cash_and_equivalents": 500.0,
            "total_debt": 0.0,
            "shares_outstanding": 12.5,
        },
        latest_close=150.0,
        overrides={
            "valuation_date": "2026-04-20",
            "discount_rate": discount_rate,
            "assumptions": {"terminal_growth": 0.025, "initial_growth_rate": 0.08},
            "terminal_value": {"method": "gordon_growth"},
        },
    )
    assert dcf_payload["status"] == "success"
    assert dcf_payload["valuation_confidence"] == "anomalous"
    assert dcf_payload["readiness"]["ready"] is False
    assert dcf_payload["readiness"]["level"] == "anomalous"

    mock_svc = SimpleNamespace(get_research_dcf_v2_valuation=AsyncMock(return_value=dcf_payload))
    reg = ResearchModuleRegistry()
    reg.register(DcfV2ValuationModule())
    reg.register(PositionSizingModule())

    spec = ResearchPipelineSpec(
        pipeline_id="anomalous_dcf_block_test",
        as_of_date="2026-04-20",
        fail_fast=True,
        steps=[
            PipelineStepSpec(
                step_id="dcf",
                module_id="valuation.dcf.v2",
                inputs={"instrument_id": "600519.SH"},
                config={"discount_rate": discount_rate},
            ),
            PipelineStepSpec(
                step_id="size",
                module_id="portfolio.position_sizing.v1",
                depends_on=["dcf"],
                inputs={"assets": [{"asset_id": "600519.SH", "win_probability": 0.8, "win_loss_ratio": 2.0}]},
                input_bindings={"assets.0.expected_return": "steps.dcf.data.scenarios.1.upside_to_last_close"},
                config={"method": "fractional_kelly", "constraints": {"max_single_weight": 0.20}},
            ),
        ],
    )
    pipe_res = _run(ResearchPipelineRunner(reg).run(spec, services={"dcf_orchestration_service": mock_svc}))
    assert pipe_res.status == "failed"
    assert pipe_res.steps["dcf"].result is not None
    assert pipe_res.steps["dcf"].result.data["valuation_confidence"] == "anomalous"
    assert pipe_res.steps["dcf"].result.readiness.ready is False
    assert "anomalies=" in (pipe_res.steps["dcf"].error or "")
    assert pipe_res.steps["size"].status == "skipped"
    assert pipe_res.steps["size"].result is None


def test_round3_a2_historical_st_zero_contamination_and_ohlc_violation(tmp_path):
    """A2: Historical dates must never use current ST master or unverified IPO backfills."""
    from research.backtest_data.quote_store import BacktestQuoteStore
    from research.engine.decision_modules import MacroAndMarketRegimeModule

    db_path = tmp_path / "quotes_st.db"
    store = BacktestQuoteStore(db_path)
    store.initialize()
    with sqlite3.connect(str(db_path)) as conn:
        conn.executescript(
            """
            CREATE TABLE instruments (
                instrument_id TEXT PRIMARY KEY, name TEXT, exchange TEXT,
                market TEXT, is_st INTEGER, status TEXT, updated_at TEXT
            );
            CREATE TABLE daily_quotes (
                time TEXT, instrument_id TEXT, open REAL, high REAL,
                low REAL, close REAL, pre_close REAL
            );
            INSERT INTO instruments VALUES ('600079.SH', 'ST人福', 'SSE', 'MAIN', 1, 'active', '2027-01-02 00:15:42');
            INSERT INTO daily_quotes VALUES ('2020-02-05 00:00:00', '600079.SH', 15.97, 15.97, 15.57, 15.97, 14.52);
            """
        )
        conn.execute(
            "INSERT INTO security_state_interval_revisions ("
            "interval_revision_id, interval_key, instrument_id, state, "
            "valid_from, valid_to_exclusive, decision_available_at, "
            "availability_quality, confidence, status, input_event_ids_json, "
            "evidence_json, semantic_hash, created_at"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "ssi_bad_st",
                "600079.SH:1997-06-06",
                "600079.SH",
                "st",
                "1997-06-06",
                None,
                "2027-01-02T00:15:42+08:00",
                "local_master_backfilled_not_pit_verified",
                "medium_master_baseline",
                "confirmed",
                "[]",
                "{}",
                "hash_bad",
                "2027-01-02T12:00:00+08:00",
            ),
        )
        conn.commit()

    # Querying historical date with known_at after backfill timestamp must still reject unverified ST backfill
    lim = resolve_st_and_price_limits(
        "600079.SH",
        trade_date="2020-02-05",
        as_of_date="2027-01-02",
        quotes_db_path=db_path,
    )
    assert lim.status == "unavailable"
    assert lim.is_st is None
    assert lim.security_state == "unknown"
    assert lim.availability_quality == "historical_st_unknown"
    assert "unverified_backfilled_st_rejected" in lim.warnings
    assert "historical_st_state_unavailable" in lim.warnings
    assert lim.limit_up is None

    # Explicit ST flag on a +10% day triggers OHLC consistency violation and blocks production_ready
    bad_ohlc = resolve_st_and_price_limits(
        "600079.SH",
        trade_date="2020-02-05",
        as_of_date="2020-02-05",
        quotes_db_path=db_path,
        is_st=True,
    )
    assert bad_ohlc.availability_quality == "inconsistent_with_ohlc"
    assert "ohlc_violates_computed_price_limit" in bad_ohlc.warnings
    assert bad_ohlc.evidence["ohlc_limit_violation"]["violations"]

    macro_mod = MacroAndMarketRegimeModule()
    mod_res = _run(
        macro_mod.execute(
            ResearchExecutionContext(as_of_date="2027-01-02"),
            macro_mod.input_model(instrument_id="600079.SH", trade_date="2020-02-05"),
            macro_mod.config_model(include_macro_regime=False, include_price_limits=True, quotes_db_path=str(db_path)),
        )
    )
    assert mod_res.readiness.ready is False
    assert mod_res.readiness.status != "production_ready"
    assert "historical_st_state_unavailable" in mod_res.blockers


def test_round3_a3_five_state_pit_validity_matrix_and_dual_leg_ambiguity(tmp_path):
    """A3: Enforce all 5 strict half-open PIT validity rules and fail closed on dual-leg conflicts."""
    import json
    from research.dcf_context_assembler import DcfContextAssembler
    from research.knowledge.company_profile_adapter import CompanyProfileKnowledgeAdapter

    corpus = tmp_path / "corpus_5state"
    corpus.mkdir()
    (corpus / "p.json").write_text(json.dumps({"work_id": "w5", "workpaper": {"elements": {}, "evidence": []}}), encoding="utf-8")
    idx_db = corpus / "company_profile_read_index.sqlite3"
    with sqlite3.connect(str(idx_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE record_files (
                filename TEXT, source_sha256 TEXT, parse_status TEXT, schema_version TEXT,
                work_id TEXT, instrument_id TEXT, exchange TEXT, report_period TEXT,
                fiscal_year INTEGER, document_type TEXT, document_version TEXT,
                review_status TEXT, is_enrichment INTEGER, is_review_recovery INTEGER,
                has_independent_release INTEGER, fact_count INTEGER, metric_count INTEGER,
                non_null_metric_count INTEGER, published_at TEXT,
                effective_knowledge_date TEXT, audit_opinion_type TEXT
            );
            INSERT INTO record_files VALUES (
                'p.json', 'sha5', 'ok', 'v3', 'w5', '601088.SH', 'SSE',
                '2025-12-31', 2025, 'annual_report', 'v1', 'completed', 0, 0, 0,
                5, 2, 2, '2026-03-31', '2026-03-31', 'unqualified'
            );
            """
        )

    res_db = tmp_path / "res_5state.db"
    cutoff = "2026-04-20"
    with sqlite3.connect(str(res_db)) as conn:
        conn.executescript(
            """
            CREATE TABLE company_commodity_exposures (
                exposure_id TEXT, instrument_id TEXT, report_period TEXT, commodity_id TEXT,
                exposure_role TEXT, direction TEXT, materiality TEXT, mapping_basis TEXT,
                price_series_id TEXT, evidence_id TEXT, data_available_date TEXT,
                confidence REAL, review_status TEXT, effective_from TEXT, effective_to TEXT,
                knowledge_from TEXT, knowledge_to TEXT, fact_ids_json TEXT, metadata_json TEXT
            );
            INSERT INTO company_commodity_exposures VALUES
                ('1_active',      '601088.SH', '2025-12-31', 'CMD.A', 'revenue', 'positive', 'high', 'direct', 'S.A', 'ev1', '2026-03-31', 0.9, 'approved', '2026-01-01', '2026-04-21', '2026-03-31', '2026-04-21', '[]', '{}'),
                ('2_future_eff',  '601088.SH', '2025-12-31', 'CMD.B', 'revenue', 'positive', 'high', 'direct', 'S.B', 'ev2', '2026-03-31', 0.9, 'approved', '2026-04-21', NULL,         '2026-03-31', NULL,         '[]', '{}'),
                ('3_future_know', '601088.SH', '2025-12-31', 'CMD.C', 'revenue', 'positive', 'high', 'direct', 'S.C', 'ev3', '2026-03-31', 0.9, 'approved', '2026-01-01', NULL,         '2026-04-21', NULL,         '[]', '{}'),
                ('4_eff_end_eq',  '601088.SH', '2025-12-31', 'CMD.D', 'revenue', 'positive', 'high', 'direct', 'S.D', 'ev4', '2026-03-31', 0.9, 'approved', '2026-01-01', '2026-04-20', '2026-03-31', NULL,         '[]', '{}'),
                ('5_know_end_eq', '601088.SH', '2025-12-31', 'CMD.E', 'revenue', 'positive', 'high', 'direct', 'S.E', 'ev5', '2026-03-31', 0.9, 'approved', '2026-01-01', NULL,         '2026-03-31', '2026-04-20', '[]', '{}');
            """
        )

    adapter = CompanyProfileKnowledgeAdapter(corpus_root=corpus, research_db_path=res_db)
    ctx = adapter.get_profile_context("601088.SH", as_of_date=cutoff)
    ids = [m["exposure_id"] for m in ctx["executable_exposure_mappings"]]
    assert ids == ["1_active"]

    # Dual-leg ambiguity: same commodity with both revenue (+) and cost (-) legs fails closed
    assembler = DcfContextAssembler()
    dual_ctx = {
        "executable_exposure_mappings": [
            {"exposure_id": "rev", "commodity_id": "CMD.COAL", "exposure_role": "revenue", "direction": "positive", "price_series_id": "S.COAL", "review_status": "approved", "confidence": 0.9},
            {"exposure_id": "cost", "commodity_id": "CMD.COAL", "exposure_role": "feedstock_cost", "direction": "negative", "price_series_id": "S.COAL", "review_status": "approved", "confidence": 0.8},
        ]
    }
    cyc = _run(assembler.resolve_cyclical_commodity_context("601088.SH", valuation_date=cutoff, business_profile_context=dual_ctx))
    assert cyc is not None
    assert cyc["status"] == "ambiguous_dual_leg_exposure"
    assert cyc["commodity_id"] == "CMD.COAL"
    assert cyc["price_percentile"] is None

    engine = InstitutionalDcfV2Engine()
    res = engine.run(
        instrument={"instrument_id": "601088.SH", "symbol": "601088", "exchange": "SSE", "sw_l1_name": "煤炭"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-03-31",
            "revenue": 1000.0,
            "operating_profit": 250.0,
            "capital_expenditure": 50.0,
            "depreciation_and_amortization": 40.0,
            "change_in_working_capital": 5.0,
            "cash_and_equivalents": 100.0,
            "total_debt": 100.0,
            "shares_outstanding": 10.0,
        },
        latest_close=25.0,
        overrides={"valuation_date": cutoff, "discount_rate": 0.10, "commodity_cycle_context": cyc},
    )
    assert "cyclical_commodity_dual_leg_ambiguous" in res["warnings"]
    assert res["cyclical_model_diagnostics"]["target_midcycle_margin"] == pytest.approx(0.25)
    assert "commodity_price_sensitivity" not in res["cyclical_model_diagnostics"]


@pytest.mark.parametrize("bad_vdate", ["2025-05-01", "2026-12-31"])
def test_round3_a4_conflicting_valuation_date_rejected(bad_vdate: str):
    """A4: DcfV2ValuationModule rejects conflicting config valuation_date overrides."""
    from research.engine.builtin_modules import DcfV2ValuationModule

    mod = DcfV2ValuationModule()
    mock_svc = SimpleNamespace(get_research_dcf_v2_valuation=AsyncMock())
    res = _run(
        mod.execute(
            ResearchExecutionContext(as_of_date="2025-06-30"),
            mod.input_model(instrument_id="600519.SH"),
            mod.config_model(valuation_date=bad_vdate),
            services={"dcf_orchestration_service": mock_svc},
        )
    )
    assert res.status == "invalid_parameters"
    assert res.readiness.ready is False
    assert "conflicting_valuation_date" in res.blockers
    mock_svc.get_research_dcf_v2_valuation.assert_not_called()


def test_round3_a5_sw_l2_index_filters_level_and_date_and_fails_closed_on_ambiguity(tmp_path):
    """A5: resolve_sw_index_code must pick L2 801193 (证券Ⅱ), never L3 851931 (证券Ⅲ)."""
    from contextlib import contextmanager
    from research.dcf_cyclical_context import lookup_sw_index_code_by_name, resolve_sw_index_code

    db_path = tmp_path / "sw_idx.db"
    with sqlite3.connect(str(db_path)) as conn:
        conn.executescript(
            """
            CREATE TABLE industry_index_analysis_daily (
                sw_index_code TEXT, sw_index_name TEXT, index_type TEXT, trade_date TEXT
            );
            INSERT INTO industry_index_analysis_daily VALUES
                ('851931', '证券Ⅲ', '三级行业', '2025-06-27'),
                ('851931', '证券Ⅲ', '三级行业', '2025-06-26'),
                ('851931', '证券Ⅲ', '三级行业', '2025-06-25'),
                ('801193', '证券Ⅱ', '二级行业', '2025-06-27'),
                ('999001', '歧义Ⅱ', '二级行业', '2025-06-27'),
                ('999002', '歧义Ⅱ', '二级行业', '2025-06-27'),
                ('801999', '未来Ⅱ', '二级行业', '2026-12-31');
            """
        )

    class _SwStorage:
        def list_industry_taxonomy_records(self, **_kw):
            return [{"industry_code": "490100", "industry_name": "证券Ⅱ", "industry_level": 2, "sw_index_code": None}]

        @contextmanager
        def get_connection(self):
            c = sqlite3.connect(str(db_path))
            try:
                yield c
            finally:
                c.close()

    st = _SwStorage()
    code = _run(
        resolve_sw_index_code(
            st,
            {"taxonomy_system": "sw", "taxonomy_version": "sw_2021", "sw_l2_code": "490100", "sw_l2_name": "证券Ⅱ"},
            benchmark_field="sw_l2_code",
            as_of_date="2025-06-30",
        )
    )
    assert code == "801193"
    # Ambiguous tie at same level fails closed
    assert lookup_sw_index_code_by_name(st, "歧义Ⅱ", target_level=2, as_of_date="2025-06-30") is None
    # Future index row after as_of_date excluded
    assert lookup_sw_index_code_by_name(st, "未来Ⅱ", target_level=2, as_of_date="2025-06-30") is None


def test_round3_a8_b53_b51_mc_exit_multiple_equity_ke_and_kelly_signal_mode():
    """A8: exit_multiple_std drives MC spread; B5.3: bank/broker honor ke/discount_rate; B5.1: Kelly signal_mode."""
    from research.dcf.v2 import (
        DcfV2Request,
        MonteCarloConfig,
        MultiStageAssumptions,
        TerminalValueConfig,
    )
    from research.portfolio import AssetSignalInput, PositionSizingRequest, size_portfolio

    engine = InstitutionalDcfV2Engine()
    fin = {
        "report_period": "2025-12-31",
        "data_available_date": "2026-03-31",
        "revenue": 1000.0,
        "operating_profit": 250.0,
        "net_income": 180.0,
        "equity": 1000.0,
        "capital_expenditure": 60.0,
        "depreciation_and_amortization": 40.0,
        "change_in_working_capital": 10.0,
        "cash_and_equivalents": 150.0,
        "total_debt": 200.0,
        "shares_outstanding": 10.0,
    }
    mc_low = engine.run_request(
        DcfV2Request(
            instrument_id="600519.SH", valuation_date="2026-04-20",
            model_profile="nonfinancial_fcff.v1", discount_rate=0.10,
            assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025),
            terminal_value=TerminalValueConfig(method="exit_multiple", exit_ev_ebitda=12.0),
            monte_carlo=MonteCarloConfig(enabled=True, num_trials=400, seed=7, growth_std=0.0, margin_std=0.0, wacc_std=0.0, terminal_growth_std=0.0, exit_multiple_std=0.0),
        ),
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle=fin, latest_close=150.0,
    )
    mc_wide = engine.run_request(
        DcfV2Request(
            instrument_id="600519.SH", valuation_date="2026-04-20",
            model_profile="nonfinancial_fcff.v1", discount_rate=0.10,
            assumptions=MultiStageAssumptions(explicit_years=5, fade_years=0, terminal_growth=0.025),
            terminal_value=TerminalValueConfig(method="exit_multiple", exit_ev_ebitda=12.0),
            monte_carlo=MonteCarloConfig(enabled=True, num_trials=400, seed=7, growth_std=0.0, margin_std=0.0, wacc_std=0.0, terminal_growth_std=0.0, exit_multiple_std=5.0),
        ),
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle=fin, latest_close=150.0,
    )
    assert mc_low["monte_carlo"]["std"] == pytest.approx(0.0, abs=1e-6)
    assert mc_wide["monte_carlo"]["p10"] < mc_wide["monte_carlo"]["p50"] < mc_wide["monte_carlo"]["p90"]
    assert "exit_multiple" in mc_wide["monte_carlo"]["sampled_drivers"]

    # Gordon mode warns on non-default exit_multiple_std
    mc_gordon = engine.run_request(
        DcfV2Request(
            instrument_id="600519.SH", valuation_date="2026-04-20",
            model_profile="nonfinancial_fcff.v1", discount_rate=0.10,
            terminal_value=TerminalValueConfig(method="gordon_growth"),
            monte_carlo=MonteCarloConfig(enabled=True, num_trials=100, seed=7, exit_multiple_std=3.0),
        ),
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle=fin, latest_close=150.0,
    )
    assert "exit_multiple_std_unused_in_gordon_mode" in mc_gordon["warnings"]

    # B5.3: Bank model respects cost_of_equity & discount_rate overrides
    bank_inst = {"instrument_id": "600036.SH", "symbol": "600036", "exchange": "SSE", "name": "招商银行", "sw_l1_name": "银行"}
    b1 = engine.run_request(
        DcfV2Request(instrument_id="600036.SH", valuation_date="2026-04-20", model_profile="bank_residual_income.v1", discount_rate=0.09),
        instrument=bank_inst, financial_bundle=fin, latest_close=35.0,
    )
    b2 = engine.run_request(
        DcfV2Request(instrument_id="600036.SH", valuation_date="2026-04-20", model_profile="bank_residual_income.v1", cost_of_equity=0.12),
        instrument=bank_inst, financial_bundle=fin, latest_close=35.0,
    )
    assert "discount_rate_applied_as_cost_of_equity" in b1["warnings"]
    assert b2["scenarios"][1]["intrinsic_value_per_share"] < b1["scenarios"][1]["intrinsic_value_per_share"]

    # B5.1: Binary Kelly warns when expected_return is ignored
    sized = size_portfolio(
        PositionSizingRequest(
            method="fractional_kelly",
            assets=[AssetSignalInput(asset_id="600519.SH", win_probability=0.65, win_loss_ratio=2.0, expected_return=0.25)],
        )
    )
    assert sized.signal_mode == "binary_kelly"
    assert "kelly_expected_return_ignored_in_binary_mode:600519.SH" in sized.warnings


def test_round3_a9_four_layer_readiness_and_unavailable_blocker():
    """A9: Four-layer readiness anchors to recommended model & unavailable never says research_ready."""
    from research.dcf_readiness_service import build_dcf_readiness_payload
    from research.professional_dcf import ProfessionalDcfEngine

    engine = ProfessionalDcfEngine({})
    # Insurer missing embedded value/NBV must NOT report ready=True even if generic FCFF inputs exist
    ins_payload = build_dcf_readiness_payload(
        engine,
        instrument={"instrument_id": "601318.SH", "symbol": "601318", "exchange": "SSE", "name": "中国平安", "sw_l1_name": "非银金融", "sw_l2_name": "保险"},
        normalized_id="601318.SH",
        financial_bundle={
            "report_period": "2025-12-31", "data_available_date": "2026-03-31",
            "revenue": 1000.0, "operating_profit": 200.0, "capital_expenditure": 20.0,
            "depreciation_and_amortization": 10.0, "cash_and_equivalents": 100.0,
            "total_debt": 50.0, "shares_outstanding": 18.0,
        },
        valuation_date="2026-04-20",
    )
    assert ins_payload["recommended_model"] == "insurance_embedded_value_or_ddm.v1"
    assert ins_payload["hard_model_constraint"] == "insurance_embedded_value_or_ddm.v1"
    assert ins_payload["ready"] is False
    ins_row = next(p for p in ins_payload["profiles"] if p["model_profile"] == "insurance_embedded_value_or_ddm.v1")
    assert ins_row["applicable"] is True
    assert ins_row["implemented_v2"] is True
    assert ins_row["downstream_usable"] is False
    fcff_row = next(p for p in ins_payload["profiles"] if p["model_profile"] == "nonfinancial_fcff.v1")
    assert fcff_row["applicable"] is False

    # _unavailable_result must include missing_reason in blockers so level != research_ready
    v2 = InstitutionalDcfV2Engine()
    unavail = v2.run(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={"report_period": "2025-12-31", "data_available_date": "2026-03-31", "revenue": 100.0, "operating_profit": 20.0, "capital_expenditure": 5.0, "depreciation_and_amortization": 5.0, "shares_outstanding": 10.0},
        latest_close=10.0,
        overrides={"valuation_date": "2026-04-20", "model_profile": "unknown_profile.v9"},
    )
    assert unavail["status"] == "unavailable"
    assert unavail["readiness"]["level"] != "research_ready"
    assert "model_profile_not_implemented" in unavail["readiness"]["blockers"]

    # Real estate NAV v2 parity: inventory + total_debt (without contract_liabilities) -> ready_v1=False, ready_v2=True, ready=True
    re_payload = build_dcf_readiness_payload(
        engine,
        instrument={"instrument_id": "000002.SZ", "symbol": "000002", "exchange": "SZSE", "name": "万科A", "sw_l1_name": "房地产"},
        normalized_id="000002.SZ",
        financial_bundle={
            "report_period": "2025-12-31", "data_available_date": "2026-03-31",
            "inventory": 5000.0, "total_debt": 3000.0, "shares_outstanding": 11.9,
        },
        valuation_date="2026-04-20",
    )
    assert re_payload["recommended_model"] == "real_estate_nav_dcf.v1"
    assert re_payload["ready_v1"] is False
    assert re_payload["ready_v2"] is True
    assert re_payload["ready"] is True


