"""Offline golden parity test suite for ``corporate_actions`` (Track B1a).

Covers OpenSpec ``extract-corporate-actions-domain-and-state-flow`` Tasks 1.2,
1.3, and 2.1 using only temporary SQLite databases under ``tmp_path``
(redirected to ``data/QuoteBak`` by ``scripts/quote_dev_env.sh``).
"""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from corporate_actions import (
    ALLOWED_TRANSITIONS,
    AdjustmentFactorService,
    CorporateActionCandidate,
    CorporateActionReadService,
    CorporateActionStage,
    CorporateActionStateMachine,
    FactorActivationUnavailableError,
    IllegalStageTransitionError,
    ResolutionOutcome,
    ReviewDecision,
    build_factor_target_dates,
    classify_xdxr_announcement_triage,
    corporate_action_report_periods,
    is_a_share_canonical_instrument,
    is_asymmetric_review_approval,
    is_reference_price_factor_basis,
    normalize_ex_dividend_discovery,
    rebuild_cninfo_primary_adjustment_factors,
    select_authoritative_source_order,
)
from corporate_actions.policies import (
    build_ex_dividend_report_periods,
    build_tdx_raw_event_row,
)
from data_manager import DataManager
from database.models import (
    AdjustmentFactorCanonicalDB,
    AdjustmentFactorDB,
    AdjustmentFactorObservationDB,
    AdjustmentFactorTdxDB,
    Base,
    DailyQuoteDB,
    DataChangeLogDB,
    InstrumentDB,
    TradingCalendarDB,
)
from database.operations import DatabaseOperations
from utils.adjustment import AdjustmentEngine

REPO_ROOT = Path(__file__).resolve().parents[3]
CA_DIR = REPO_ROOT / "corporate_actions"


def _make_bare_dm(
    db_ops: Any,
    *,
    data_config: Dict[str, Any] | None = None,
    config: Any = None,
    source_factory: Any = None,
) -> DataManager:
    dm = object.__new__(DataManager)
    dm.db_ops = db_ops
    dm.data_config = dict(data_config or {})
    dm.config = config
    dm.source_factory = source_factory
    dm._factor_cache = {}
    dm._FACTOR_CACHE_TTL = 3600.0
    dm._factor_activation_signature = None
    dm._factor_activation = None
    dm._factor_activation_error = None
    return dm


def _make_clock():
    ticks = [0]

    def _next() -> str:
        ticks[0] += 1
        return f"2026-12-30T00:00:{ticks[0]:02d}+00:00"

    return _next


class _FakeConfig:
    def __init__(self, values: Dict[str, Any] | None = None):
        self._values = dict(values or {})

    def get_nested(self, key: str, default: Any = None) -> Any:
        return self._values.get(key, default)


# ---------------------------------------------------------------------------
# 1. Explicit five-stage state machine & audit trail
# ---------------------------------------------------------------------------


class TestCorporateActionStateMachine:
    def test_full_legal_lifecycle_and_deterministic_audit_trail(self):
        sm = CorporateActionStateMachine(clock=_make_clock())
        key = "cninfo:600000.SH:2024-06-14"

        candidate = CorporateActionCandidate(
            source_event_key=key,
            instrument_id="600000.SH",
            exchange="SSE",
            source="cninfo",
            source_profile="cninfo_dividend",
            action_type="cash_dividend",
            ex_date=date(2024, 6, 14),
            cash_dividend_per_share=0.5,
        )
        assert candidate.stage == CorporateActionStage.OBSERVATION

        outcome = ResolutionOutcome(
            source_event_key=key,
            instrument_id="600000.SH",
            resolution_state="resolved",
            effective_date=date(2024, 6, 14),
            resolved_fields=("cash_dividend_per_share",),
        )
        assert outcome.stage == CorporateActionStage.RESOLUTION

        decision = ReviewDecision(
            source_event_key=key,
            instrument_id="600000.SH",
            decision="resolved",
            approved=True,
            approval_classification="approved_asymmetric",
            asymmetric_override=True,
        )
        assert decision.stage == CorporateActionStage.REVIEW

        sm.record_transition(
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.RESOLUTION,
            candidate_key=key,
            reason="parsed_announcement",
        )
        sm.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.OBSERVATION,
            candidate_key=key,
            reason="reobserve_missing_date",
        )
        sm.record_transition(
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.RESOLUTION,
            candidate_key=key,
            reason="re_resolved",
        )
        sm.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=key,
            reason="submitted_for_review",
        )
        sm.record_transition(
            CorporateActionStage.REVIEW,
            CorporateActionStage.RESOLUTION,
            candidate_key=key,
            reason="reviewer_requested_recheck",
        )
        sm.record_transition(
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            candidate_key=key,
            reason="resubmitted",
        )
        sm.assert_can_promote(
            CorporateActionStage.REVIEW,
            candidate_key=key,
            approved=decision.approved,
        )
        sm.record_transition(
            CorporateActionStage.REVIEW,
            CorporateActionStage.CANONICAL_PROMOTION,
            candidate_key=key,
            approved=True,
            reason="review_approved",
        )
        sm.assert_can_rebuild_canonical_factors(
            CorporateActionStage.CANONICAL_PROMOTION,
            candidate_key=key,
            promoted=True,
        )
        sm.record_transition(
            CorporateActionStage.CANONICAL_PROMOTION,
            CorporateActionStage.FACTOR_REBUILD,
            candidate_key=key,
            promoted=True,
            reason="canonical_promoted",
        )
        sm.record_transition(
            CorporateActionStage.FACTOR_REBUILD,
            CorporateActionStage.FACTOR_READ,
            candidate_key=key,
            reason="factors_rebuilt",
        )
        sm.record_transition(
            CorporateActionStage.FACTOR_READ,
            CorporateActionStage.OBSERVATION,
            candidate_key=key,
            reason="next_event_cycle",
        )

        trail = sm.audit_trail(candidate_key=key)
        assert [row["seq"] for row in trail] == list(range(1, 11))
        assert trail[0]["from_stage"] == "observation"
        assert trail[0]["to_stage"] == "resolution"
        assert trail[-1]["from_stage"] == "factor_read"
        assert trail[-1]["to_stage"] == "observation"
        assert len(sm.history) == 10
        assert sm.is_transition_allowed("review", "canonical_promotion") is True
        assert sm.is_transition_allowed("observation", "factor_rebuild") is False
        assert set(ALLOWED_TRANSITIONS.keys()) == set(CorporateActionStage)

    @pytest.mark.parametrize(
        ("src", "dst"),
        [
            (CorporateActionStage.OBSERVATION, CorporateActionStage.REVIEW),
            (CorporateActionStage.OBSERVATION, CorporateActionStage.CANONICAL_PROMOTION),
            (CorporateActionStage.OBSERVATION, CorporateActionStage.FACTOR_REBUILD),
            (CorporateActionStage.OBSERVATION, CorporateActionStage.FACTOR_READ),
            (CorporateActionStage.RESOLUTION, CorporateActionStage.CANONICAL_PROMOTION),
            (CorporateActionStage.RESOLUTION, CorporateActionStage.FACTOR_REBUILD),
            (CorporateActionStage.RESOLUTION, CorporateActionStage.FACTOR_READ),
            (CorporateActionStage.REVIEW, CorporateActionStage.FACTOR_REBUILD),
            (CorporateActionStage.REVIEW, CorporateActionStage.FACTOR_READ),
        ],
    )
    def test_illegal_skips_raise_error(self, src, dst):
        sm = CorporateActionStateMachine()
        with pytest.raises(IllegalStageTransitionError) as exc_info:
            sm.validate_transition(src, dst, candidate_key="evt:1")
        assert exc_info.value.from_stage == src
        assert exc_info.value.to_stage == dst
        assert exc_info.value.candidate_key == "evt:1"

    def test_promotion_and_rebuild_guards_reject_unapproved_or_unpromoted(self):
        sm = CorporateActionStateMachine()

        with pytest.raises(IllegalStageTransitionError):
            sm.validate_transition(
                CorporateActionStage.REVIEW,
                CorporateActionStage.CANONICAL_PROMOTION,
                approved=False,
            )
        with pytest.raises(IllegalStageTransitionError):
            sm.validate_transition(
                CorporateActionStage.CANONICAL_PROMOTION,
                CorporateActionStage.FACTOR_REBUILD,
                promoted=False,
            )
        with pytest.raises(IllegalStageTransitionError):
            sm.assert_can_promote(
                CorporateActionStage.OBSERVATION,
                approved=True,
            )
        with pytest.raises(IllegalStageTransitionError):
            sm.assert_can_promote(
                CorporateActionStage.REVIEW,
                approved=False,
            )
        with pytest.raises(IllegalStageTransitionError):
            sm.assert_can_rebuild_canonical_factors(
                CorporateActionStage.RESOLUTION,
                promoted=True,
            )
        with pytest.raises(IllegalStageTransitionError):
            sm.assert_can_rebuild_canonical_factors(
                CorporateActionStage.CANONICAL_PROMOTION,
                promoted=False,
            )


# ---------------------------------------------------------------------------
# 2. Policies, XD/XR announcement triage, asymmetric overrides, HKEX/B-share
# ---------------------------------------------------------------------------


class TestCorporateActionPolicies:
    @pytest.mark.parametrize(
        ("instrument_id", "expected"),
        [
            ("600000.SH", True),
            ("000001.SZ", True),
            ("300750.SZ", True),
            ("900901.SH", False),  # Shanghai B-share
            ("200002.SZ", False),  # Shenzhen B-share
            ("830799.BJ", False),  # BSE
            ("00700.HK", False),   # HKEX
            ("AAPL.US", False),    # US
        ],
    )
    def test_a_share_canonical_coverage_excludes_b_shares_and_non_a_shares(
        self, instrument_id, expected
    ):
        assert is_a_share_canonical_instrument(instrument_id) is expected

    def test_xdxr_announcement_triage_and_report_periods(self):
        assert classify_xdxr_announcement_triage("2024年年度权益分派实施公告") == "xdxr_relevant"
        assert classify_xdxr_announcement_triage("关于股份回购注销的公告") == "non_xdxr"
        assert (
            classify_xdxr_announcement_triage("分红方案与回购注销提示性公告")
            == "needs_llm_review"
        )
        assert (
            classify_xdxr_announcement_triage("其他公告", has_xdxr_event=True)
            == "xdxr_relevant"
        )
        assert corporate_action_report_periods(
            date(2024, 1, 1), date(2024, 8, 1)
        ) == DataManager._corporate_action_report_periods(
            date(2024, 1, 1), date(2024, 8, 1)
        )
        assert build_ex_dividend_report_periods([date(2024, 5, 10)]) == [
            "20231231",
            "20240331",
        ]

    def test_asymmetric_override_and_reference_price_basis_helpers(self):
        assert is_asymmetric_review_approval(
            {"approval_classification": "approved_asymmetric"}
        )
        assert is_asymmetric_review_approval(
            {
                "approval_classification": "approved_cninfo_operator",
                "resolution_policy": "cninfo_operator_attested_passthrough_v1",
            }
        )
        assert is_asymmetric_review_approval(
            {"resolution_policy": "custom_asymmetric_rule_v2"}
        )
        assert not is_asymmetric_review_approval(
            {"approval_classification": "standard", "resolution_policy": "exact"}
        )
        assert is_reference_price_factor_basis(
            {"factor_basis": "official_reference_price"}
        )
        assert not is_reference_price_factor_basis({"factor_basis": "dividend"})
        assert select_authoritative_source_order("SSE")[0] == "cninfo"
        assert select_authoritative_source_order("HKEX")[0] == "hkex"

        row = build_tdx_raw_event_row(
            "600000.SH",
            {"date": "2024-06-14", "fenhong": 5.0, "songzhuangu": 0.0},
        )
        assert row == DataManager._build_tdx_raw_event_row(
            "600000.SH",
            {"date": "2024-06-14", "fenhong": 5.0, "songzhuangu": 0.0},
        )


# ---------------------------------------------------------------------------
# 3. Official reference-price factors & shareholder-return mode (13e0d6bb/13e1d833)
# ---------------------------------------------------------------------------


class TestOfficialReferencePriceAndShareholderReturnParity:
    @pytest.mark.asyncio
    async def test_sqlite_roundtrip_and_shareholder_return_mode(self, tmp_path):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'golden_ref_price.db'}"
        )
        try:
            async with engine.begin() as conn:
                await conn.run_sync(
                    lambda sc: Base.metadata.create_all(
                        sc,
                        tables=[
                            AdjustmentFactorDB.__table__,
                            AdjustmentFactorCanonicalDB.__table__,
                            AdjustmentFactorObservationDB.__table__,
                            DataChangeLogDB.__table__,
                        ],
                    )
                )
                await conn.execute(
                    AdjustmentFactorObservationDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "000001.SZ",
                            "ex_date": datetime(2024, 5, 10),
                            "source": "cninfo",
                            "source_profile": "cninfo_event_derived_v1",
                            "normalization_version": "event_ratio_v1",
                            "provider_factor": 1.25,
                            "provider_cumulative_factor": 1.25,
                            "normalized_factor": 1.25,
                            "pre_close": 10.0,
                            "quality_status": "complete",
                            "raw_payload_json": json.dumps(
                                {"factor_basis": "official_reference_price"}
                            ),
                            "payload_hash": "hash-ref-1",
                            "is_current": True,
                        }
                    ],
                )
                await conn.execute(
                    AdjustmentFactorCanonicalDB.__table__.insert(),
                    [
                        {
                            "series_version": "a_share_cninfo_primary_v1",
                            "instrument_id": "000001.SZ",
                            "ex_date": datetime(2024, 5, 10),
                            "factor": 1.25,
                            "cumulative_factor": 1.25,
                            "selected_source": "cninfo",
                            "source_profile": "cninfo_event_derived_v1",
                            "quality_status": "complete",
                        },
                        {
                            "series_version": "a_share_cninfo_primary_v1",
                            "instrument_id": "000001.SZ",
                            "ex_date": datetime(2024, 5, 13),
                            "factor": 1.10,
                            "cumulative_factor": 1.375,
                            "selected_source": "cninfo",
                            "source_profile": "cninfo_event_derived_v1",
                            "quality_status": "complete",
                        },
                    ],
                )
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            ops = DatabaseOperations(auto_initialize=False)
            ops.get_async_session = sessions

            rows = [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2024, 5, 10),
                    "factor": 1.25,
                    "cumulative_factor": 1.25,
                    "pre_close": 10.0,
                    "source": "cninfo",
                    "factor_basis": "official_reference_price",
                },
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2024, 5, 13),
                    "factor": 1.10,
                    "cumulative_factor": 1.375,
                    "pre_close": 8.0,
                    "source": "cninfo",
                    "factor_basis": "dividend",
                },
                {
                    "instrument_id": "00700.HK",
                    "ex_date": datetime(2024, 5, 15),
                    "factor": 1.02,
                    "cumulative_factor": 1.02,
                    "pre_close": 350.0,
                    "source": "yfinance",
                    "factor_basis": "dividend",
                },
            ]
            saved = await ops.save_adjustment_factors(rows)
            assert saved == 3

            data_cfg = {
                "data_dir": str(tmp_path),
                "adjustment_factor_governance": {
                    "read_dataset": "legacy",
                    "canonical_series_version": "a_share_cninfo_primary_v1",
                },
            }
            dm = _make_bare_dm(ops, data_config=data_cfg)
            read_svc = CorporateActionReadService(db_ops=ops, data_config=data_cfg)

            dm_bundle = await dm.get_cached_adjustment_factor_bundle("000001.SZ")
            svc_bundle = await read_svc.get_cached_adjustment_factor_bundle("000001.SZ")
            assert svc_bundle == dm_bundle
            assert len(svc_bundle["factors"]) == 2

            # Verify canonical official_reference_price annotation + shareholder-return mode
            canonical_factors = await ops.get_canonical_adjustment_factors(
                "000001.SZ", "a_share_cninfo_primary_v1"
            )
            assert canonical_factors[0]["factor_basis"] == "official_reference_price"
            assert canonical_factors[1]["factor_basis"] == "standard"

            quotes = [
                {"time": "2024-05-09", "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 1000},
                {"time": "2024-05-10", "open": 8.0, "high": 8.0, "low": 8.0, "close": 8.0, "volume": 1000},
                {"time": "2024-05-13", "open": 7.2, "high": 7.2, "low": 7.2, "close": 7.2, "volume": 1000},
            ]
            svc_read_factors = await read_svc.get_canonical_adjustment_factors(
                "000001.SZ", "a_share_cninfo_primary_v1"
            )
            assert svc_read_factors == canonical_factors
            dm_hfq = AdjustmentEngine.backward_adjust(
                quotes, canonical_factors, exclude_reference_price_adjustments=True
            )
            svc_hfq = AdjustmentEngine.backward_adjust(
                quotes, svc_read_factors, exclude_reference_price_adjustments=True
            )
            for left, right in zip(dm_hfq, svc_hfq):
                assert left["close"] == pytest.approx(right["close"], abs=1e-12)
                assert left["factor"] == pytest.approx(right["factor"], abs=1e-12)
            assert svc_hfq[1]["factor"] == pytest.approx(1.0, abs=1e-12)
            assert svc_hfq[2]["factor"] == pytest.approx(1.10, abs=1e-12)

            # HKEX composite routing parity under canonical mode
            hk_cfg = {
                "data_dir": str(tmp_path),
                "adjustment_factor_governance": {
                    "read_dataset": "canonical",
                    "canonical_series_version": "a_share_cninfo_primary_v1",
                },
            }
            dm_hk = _make_bare_dm(ops, data_config=hk_cfg)
            svc_hk = CorporateActionReadService(db_ops=ops, data_config=hk_cfg)
            dm_hk_bundle = await dm_hk.get_cached_adjustment_factor_bundle("00700.HK")
            svc_hk_bundle = await svc_hk.get_cached_adjustment_factor_bundle("00700.HK")
            assert svc_hk_bundle == dm_hk_bundle
            assert svc_hk_bundle["actual_dataset"] == "baostock_sina_composite"
            assert svc_hk_bundle["factors"][0]["factor"] == pytest.approx(1.02, abs=1e-12)
        finally:
            await engine.dispose()


# ---------------------------------------------------------------------------
# 4. Read service parity, canonical continuity segments, bounded cache & sync
# ---------------------------------------------------------------------------


class TestReadServiceAndFactorServiceParity:
    @pytest.mark.asyncio
    async def test_canonical_bundle_parity_and_bounded_cache(self, tmp_path):
        class _FakeDbOps:
            def __init__(self):
                self.calls = 0

            async def get_adjustment_factors(self, instrument_id):
                self.calls += 1
                return [
                    {
                        "instrument_id": instrument_id,
                        "ex_date": "2024-06-14",
                        "factor": 1.1,
                        "cumulative_factor": 1.1,
                    }
                ]

            async def get_adjustment_factor_series_status_light(self, series_version):
                return {"promotion_eligible": True, "series_version": series_version}

            async def get_adjustment_factor_instrument_status(
                self, instrument_id, series_version
            ):
                return {"coverage_status": "complete_with_events"}

            async def get_canonical_adjustment_factors(
                self, instrument_id, series_version
            ):
                self.calls += 1
                return [
                    {
                        "instrument_id": instrument_id,
                        "ex_date": "2024-06-14",
                        "factor": 1.05,
                        "cumulative_factor": 1.05,
                    }
                ]

            async def get_adjustment_factor_decisions(
                self, *, series_version, instrument_id
            ):
                return [
                    {
                        "instrument_id": instrument_id,
                        "segment_id": "seg-1",
                        "start_date": "2020-01-01",
                        "end_date": "2024-12-31",
                        "reset_at_start": False,
                    }
                ]

        data_cfg = {
            "data_dir": str(tmp_path),
            "adjustment_factor_governance": {
                "read_dataset": "canonical",
                "canonical_series_version": "a_share_cninfo_primary_v1",
            },
        }
        dm_db = _FakeDbOps()
        svc_db = _FakeDbOps()
        shared_cache: Dict[str, Any] = {}

        dm = _make_bare_dm(dm_db, data_config=data_cfg)
        svc = CorporateActionReadService(
            db_ops=svc_db,
            data_config=data_cfg,
            factor_cache=shared_cache,
            max_entries=2,
            ttl_seconds=3600.0,
        )

        b_dm = await dm.get_cached_adjustment_factor_bundle("600000.SH")
        b_svc = await svc.get_cached_adjustment_factor_bundle("600000.SH")
        assert b_svc == b_dm
        assert b_svc["series_version"] == "a_share_cninfo_primary_v1"
        assert b_svc["factors"][0]["continuity_segments"][0]["segment_id"] == "seg-1"

        # Cache hit keeps call count stable
        await svc.get_cached_adjustment_factor_bundle("600000.SH")
        assert svc_db.calls == 1

        # Bounded max_entries=2 evicts oldest insertion
        await svc.get_cached_adjustment_factor_bundle("600001.SH")
        await svc.get_cached_adjustment_factor_bundle("600002.SH")
        assert len(shared_cache) == 2
        assert not any(k.endswith(":600000.SH") for k in shared_cache)

        # Single-instrument invalidation
        svc.invalidate_factor_cache("600001.SH")
        assert len(shared_cache) == 1
        assert any(k.endswith(":600002.SH") for k in shared_cache)

        # Full invalidation
        svc.invalidate_factor_cache()
        assert shared_cache == {}

        # Invalid runtime manifest raises FactorActivationUnavailableError
        runtime_dir = tmp_path / "runtime"
        runtime_dir.mkdir(parents=True, exist_ok=True)
        (runtime_dir / "a_share_adjustment_factor_activation.json").write_text(
            "{broken-json", encoding="utf-8"
        )
        bad_svc = CorporateActionReadService(db_ops=svc_db, data_config=data_cfg)
        with pytest.raises(FactorActivationUnavailableError):
            bad_svc.resolve_adjustment_factor_series_version(None)
        assert bad_svc.resolve_adjustment_factor_series_version("custom_v2") == "custom_v2"

    @pytest.mark.asyncio
    async def test_pending_summary_batch_sync_and_predecessor_readiness_parity(
        self, tmp_path
    ):
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'golden_pending.db'}"
        )
        try:
            async with engine.begin() as conn:
                await conn.run_sync(
                    lambda sc: Base.metadata.create_all(
                        sc, tables=[AdjustmentFactorTdxDB.__table__]
                    )
                )
                await conn.execute(
                    AdjustmentFactorTdxDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "600000.SH",
                            "ex_date": datetime(2024, 6, 14),
                            "factor": 1.0,
                            "cumulative_factor": 1.0,
                            "pre_close": 0.0,
                            "fenhong": 5.0,
                            "songzhuangu": 0.0,
                            "peigu": 0.0,
                            "peigujia": 0.0,
                            "validation_result": "pending_factor_missing_pre_close",
                            "conflict_reason": "missing_pre_close",
                            "source": "tdx_xdxr",
                        }
                    ],
                )
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            ops = DatabaseOperations(auto_initialize=False)
            ops.get_async_session = sessions

            dm = _make_bare_dm(ops, data_config={"data_dir": str(tmp_path)})
            svc = AdjustmentFactorService(
                db_ops=ops,
                data_config={"data_dir": str(tmp_path)},
                config=_FakeConfig(),
            )
            dm_summary = await dm.get_tdx_xdxr_pending_factor_summary(
                start_date=date(2024, 1, 1),
                end_date=date(2024, 12, 31),
                instrument_ids=["600000.SH"],
            )
            svc_summary = await svc.get_tdx_xdxr_pending_factor_summary(
                start_date=date(2024, 1, 1),
                end_date=date(2024, 12, 31),
                instrument_ids=["600000.SH"],
            )
            assert svc_summary == dm_summary
            assert svc_summary["totals"]["pending_factors"] == 1
        finally:
            await engine.dispose()

        # Target date builder & discovery normalization parity
        stocks = [
            {
                "instrument_id": "600000.SH",
                "symbol": "600000",
                "start_date": date(2024, 6, 13),
                "end_date": date(2024, 6, 14),
            },
            {
                "instrument_id": "600001.SH",
                "symbol": "600001",
                "start_date": date(2024, 6, 13),
                "end_date": date(2024, 6, 14),
            },
        ]
        target_dates = build_factor_target_dates(stocks)
        assert target_dates == DataManager._build_factor_target_dates(stocks)
        raw_discovery = {"600000": {date(2024, 6, 14)}}
        assert normalize_ex_dividend_discovery(
            raw_discovery, target_dates=target_dates
        ) == DataManager._normalize_ex_dividend_discovery(
            raw_discovery, target_dates=target_dates
        )

        # batch_sync_adjustment_factors parity (HKEX skip_filter auto-switch & A-share filter)
        class _FakeSourceFactory:
            async def get_adjustment_factors(
                self, exchange, instrument_id, symbol, start_dt, end_dt
            ):
                return [
                    {
                        "instrument_id": instrument_id,
                        "ex_date": datetime(2024, 6, 14),
                        "factor": 1.05,
                        "cumulative_factor": 1.05,
                        "source": "yfinance" if exchange == "HKEX" else "akshare",
                    }
                ]

        class _FakePersistOps:
            def __init__(self):
                self.saved: List[Dict[str, Any]] = []

            async def save_adjustment_factors(self, rows):
                self.saved.extend(rows)
                return len(rows)

            async def get_operational_watermark(self, name):
                return {
                    "successful_through": date(2024, 6, 30),
                    "metadata": {"factor_stats": {}, "failure_reasons": []},
                }

        dm_ops = _FakePersistOps()
        svc_ops = _FakePersistOps()

        async def _fake_discovery(_dates):
            return raw_discovery

        dm_sync = _make_bare_dm(
            dm_ops, config=_FakeConfig(), source_factory=_FakeSourceFactory()
        )
        dm_sync._query_ex_dividend_symbols = _fake_discovery

        async def _dm_persist(exchange, factors, **_kw):
            return {"saved": await dm_ops.save_adjustment_factors(factors)}

        dm_sync._persist_adjustment_factor_batch = _dm_persist

        svc_sync = AdjustmentFactorService(
            db_ops=svc_ops,
            config=_FakeConfig(),
            source_factory=_FakeSourceFactory(),
            ex_dividend_query_runner=_fake_discovery,
            persist_batch_runner=lambda ex, f: _svc_persist(svc_ops, f),
        )

        async def _svc_persist(ops_obj, factors):
            return {"saved": await ops_obj.save_adjustment_factors(factors)}

        dm_res = await dm_sync._batch_sync_adjustment_factors("SSE", stocks)
        svc_res = await svc_sync.batch_sync_adjustment_factors("SSE", stocks)
        assert svc_res == dm_res
        assert svc_res["synced"] == 1
        assert svc_res["skipped"] == 1

        # canonical_predecessor_readiness parity
        dm_ready = await dm_sync._canonical_predecessor_readiness(date(2024, 6, 14))
        svc_ready = await svc_sync.canonical_predecessor_readiness(date(2024, 6, 14))
        assert svc_ready == dm_ready
        assert svc_ready["eligible"] is True

    @pytest.mark.asyncio
    async def test_cninfo_primary_rebuild_dry_run_parity(self, tmp_path):
        db_path = tmp_path / "golden_cninfo_rebuild.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        try:
            async with engine.begin() as conn:
                await conn.run_sync(
                    lambda sc: Base.metadata.create_all(
                        sc,
                        tables=[
                            InstrumentDB.__table__,
                            DailyQuoteDB.__table__,
                            AdjustmentFactorDB.__table__,
                            AdjustmentFactorTdxDB.__table__,
                            TradingCalendarDB.__table__,
                        ],
                    )
                )
                for ddl in (
                    """
                    CREATE TABLE corporate_action_observations (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        instrument_id TEXT,
                        source TEXT,
                        source_profile TEXT,
                        source_event_key TEXT,
                        action_type TEXT,
                        fiscal_period TEXT,
                        announcement_date TEXT,
                        record_date TEXT,
                        ex_date TEXT,
                        pay_date TEXT,
                        share_arrival_date TEXT,
                        cash_dividend_per_share REAL,
                        bonus_shares_per_share REAL,
                        capitalization_shares_per_share REAL,
                        rights_shares_per_share REAL,
                        rights_price REAL,
                        event_status TEXT,
                        quality_status TEXT,
                        is_current INTEGER
                    )
                    """,
                    """
                    CREATE TABLE corporate_action_resolution_reviews (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        source_event_key TEXT,
                        decision TEXT,
                        effective_date TEXT,
                        review_payload_json TEXT
                    )
                    """,
                    """
                    CREATE TABLE corporate_action_resolution_states (
                        source_event_key TEXT PRIMARY KEY,
                        resolution_state TEXT
                    )
                    """,
                    """
                    CREATE TABLE corporate_action_resolved_terms (
                        source_event_key TEXT,
                        review_id INTEGER,
                        is_active INTEGER,
                        evidence_json TEXT
                    )
                    """,
                    """
                    CREATE TABLE corporate_action_instrument_status (
                        instrument_id TEXT,
                        source TEXT,
                        source_profile TEXT,
                        coverage_status TEXT,
                        event_count INTEGER,
                        missing_ex_date_count INTEGER,
                        requested_start_date TEXT,
                        requested_end_date TEXT,
                        error_message TEXT,
                        last_attempt_at TEXT
                    )
                    """,
                ):
                    await conn.execute(text(ddl))
                await conn.execute(
                    InstrumentDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "600000.SH",
                            "symbol": "600000",
                            "name": "浦发银行",
                            "exchange": "SSE",
                            "type": "stock",
                            "currency": "CNY",
                            "listed_date": datetime(1999, 11, 10),
                            "status": "active",
                            "is_active": True,
                            "trading_status": 1,
                        }
                    ],
                )
                await conn.execute(
                    DailyQuoteDB.__table__.insert(),
                    [
                        {
                            "time": datetime(2024, 6, 13),
                            "instrument_id": "600000.SH",
                            "open": 10.0,
                            "high": 10.0,
                            "low": 10.0,
                            "close": 10.0,
                            "volume": 1000,
                            "amount": 10000.0,
                            "tradestatus": 1,
                            "factor": 1.0,
                        },
                        {
                            "time": datetime(2024, 6, 14),
                            "instrument_id": "600000.SH",
                            "open": 9.0,
                            "high": 9.0,
                            "low": 9.0,
                            "close": 9.0,
                            "volume": 1000,
                            "amount": 9000.0,
                            "tradestatus": 1,
                            "factor": 1.0,
                        },
                    ],
                )
                await conn.execute(
                    AdjustmentFactorDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "600000.SH",
                            "ex_date": datetime(2024, 6, 14),
                            "factor": 10.0 / 9.0,
                            "cumulative_factor": 10.0 / 9.0,
                            "pre_close": 10.0,
                            "source": "baostock",
                        }
                    ],
                )
                await conn.execute(
                    AdjustmentFactorTdxDB.__table__.insert(),
                    [
                        {
                            "instrument_id": "600000.SH",
                            "ex_date": datetime(2024, 6, 14),
                            "factor": 10.0 / 9.0,
                            "cumulative_factor": 10.0 / 9.0,
                            "pre_close": 10.0,
                            "fenhong": 10.0,
                            "songzhuangu": 0.0,
                            "peigu": 0.0,
                            "peigujia": 0.0,
                            "validation_result": "match",
                            "source": "tdx_xdxr",
                        }
                    ],
                )
                await conn.execute(
                    TradingCalendarDB.__table__.insert(),
                    [
                        {"exchange": "SSE", "date": datetime(2024, 6, 13), "is_trading_day": True, "source": "exchange_official"},
                        {"exchange": "SSE", "date": datetime(2024, 6, 14), "is_trading_day": True, "source": "exchange_official"},
                    ],
                )
                await conn.execute(
                    text(
                        """
                        INSERT INTO corporate_action_observations (
                            instrument_id, source, source_profile, source_event_key,
                            action_type, fiscal_period, announcement_date, record_date,
                            ex_date, pay_date, share_arrival_date,
                            cash_dividend_per_share, bonus_shares_per_share,
                            capitalization_shares_per_share, rights_shares_per_share,
                            rights_price, event_status, quality_status, is_current
                        ) VALUES (
                            '600000.SH', 'cninfo', 'cninfo_dividend', 'cninfo:600000:2024',
                            'dividend', '20231231', '2024-06-05', '2024-06-13',
                            '2024-06-14', '2024-06-14', NULL,
                            1.0, 0.0, 0.0, 0.0, 0.0, 'implemented', 'complete', 1
                        )
                        """
                    )
                )

            sessions = async_sessionmaker(engine, expire_on_commit=False)
            ops = DatabaseOperations(auto_initialize=False)
            ops.get_async_session = sessions

            async def _no_dates(_keys):
                return {}

            async def _no_terms(_keys):
                return {}

            async def _quote_evidence(keys, **_kw):
                return [
                    {
                        "instrument_id": inst_id,
                        "source_date": dt,
                        "effective_date": dt,
                        "pre_close": 10.0,
                        "close": 10.0,
                    }
                    for inst_id, dt in keys
                ]

            ops.get_resolved_corporate_action_effective_dates = _no_dates
            ops.get_corporate_action_resolved_terms = _no_terms
            ops.get_quote_evidence_for_event_dates = _quote_evidence
            ops.get_instrument_master_lineage_metadata = lambda _ids: {}

            dm = _make_bare_dm(ops, data_config={"data_dir": str(tmp_path)})
            kwargs = {
                "start_date": date(2024, 6, 1),
                "end_date": date(2024, 6, 30),
                "exchanges": ["SSE"],
                "instrument_ids": ["600000.SH"],
                "dry_run": True,
                "build_canonical": True,
                "source_selection_mode": "deferred",
            }
            dm_out = await dm.rebuild_cninfo_primary_adjustment_factors(**kwargs)
            svc_out = await rebuild_cninfo_primary_adjustment_factors(ops, **kwargs)
            assert svc_out == dm_out
            assert svc_out["status"] == "dry_run"
            assert svc_out["cninfo_path"]["derived_events"] == 1
        finally:
            await engine.dispose()


# ---------------------------------------------------------------------------
# 5. Architecture invariants: zero heavy imports, zero reverse imports, size
# ---------------------------------------------------------------------------


class TestCorporateActionsArchitectureInvariants:
    def test_import_corporate_actions_loads_zero_heavy_modules(self):
        forbidden = [
            "requests",
            "baostock",
            "pytdx",
            "akshare",
            "yfinance",
            "fastapi",
            "pandas",
            "sqlalchemy",
            "data_manager",
        ]
        script = (
            "import json, sys, corporate_actions; "
            f"loaded = [m for m in {forbidden!r} if m in sys.modules]; "
            "print(json.dumps(loaded))"
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=True,
        )
        loaded = json.loads(proc.stdout.strip())
        assert loaded == [], f"Heavy modules loaded on import corporate_actions: {loaded}"

    def test_zero_reverse_imports_bare_excepts_and_line_limits(self):
        forbidden_roots = (
            "data_manager",
            "api",
            "scheduler",
            "main",
            "utils.task_manager",
            "scripts",
            "tests",
            "openspec",
        )
        py_files = sorted(CA_DIR.glob("*.py"))
        assert py_files, "corporate_actions package must contain modules"

        violations: List[str] = []
        for path in py_files:
            source = path.read_text(encoding="utf-8")
            line_count = len(source.splitlines())
            assert line_count <= 1350, (
                f"{path.name} has {line_count} lines (ceiling 1350)"
            )
            tree = ast.parse(source, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.ExceptHandler) and node.type is None:
                    violations.append(f"{path.name}:{node.lineno}: bare except:")
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        for target in forbidden_roots:
                            if alias.name == target or alias.name.startswith(f"{target}."):
                                violations.append(
                                    f"{path.name}:{node.lineno}: forbidden import {alias.name}"
                                )
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    for target in forbidden_roots:
                        if node.module == target or node.module.startswith(f"{target}."):
                            violations.append(
                                f"{path.name}:{node.lineno}: forbidden import from {node.module}"
                            )
        assert not violations, "\n".join(violations)


# ---------------------------------------------------------------------------
# 6. Stage 2A Round-1 audit regressions (A1 / A2 / A3)
# ---------------------------------------------------------------------------


class TestStage2AAuditRegressions:
    def test_direct_read_service_governance_call_caches_activation_without_thrashing(
        self, tmp_path
    ):
        from unittest.mock import Mock

        dm = _make_bare_dm(
            None,
            data_config={
                "data_dir": str(tmp_path),
                "adjustment_factor_governance": {
                    "read_dataset": "legacy",
                    "canonical_series_version": "a_share_cninfo_primary_v1",
                },
            },
        )
        dm.invalidate_factor_cache = Mock()
        dm._factor_cache["legacy:a_share_cninfo_primary_v1:0:600000.SH"] = (
            999999.0,
            {"factors": []},
        )

        # First direct read-service call loads activation, invalidates once, and syncs back to dm.
        dm.corporate_action_read_service.effective_adjustment_factor_governance()
        assert dm.invalidate_factor_cache.call_count == 1
        assert dm._factor_activation_signature == (False, None, None)

        # Seed cache and call directly again without going through dm._effective_adjustment_factor_governance.
        dm._factor_cache["legacy:a_share_cninfo_primary_v1:0:600000.SH"] = (
            999999.0,
            {"factors": []},
        )
        dm.corporate_action_read_service.effective_adjustment_factor_governance()
        assert dm.invalidate_factor_cache.call_count == 1
        assert "legacy:a_share_cninfo_primary_v1:0:600000.SH" in dm._factor_cache

        # Resetting activation signature (as refresh_runtime_config does) forces reload on next call.
        dm._factor_activation_signature = None
        dm.corporate_action_read_service.effective_adjustment_factor_governance()
        assert dm.invalidate_factor_cache.call_count == 2

    @pytest.mark.asyncio
    async def test_unbound_data_manager_backfill_tdx_xdxr_history_accepts_simple_namespace(
        self,
    ):
        from unittest.mock import AsyncMock

        symbols = [{"instrument_id": "600001.SH", "symbol": "600001"}]
        manager = SimpleNamespace(
            db_ops=SimpleNamespace(
                get_repair_universe_instruments=AsyncMock(return_value=symbols),
                upsert_corporate_action_instrument_status=AsyncMock(),
            ),
            filter_repair_universe=AsyncMock(return_value=(symbols, {})),
            _date_from_any=lambda x: x,
        )
        client = SimpleNamespace(
            prepare_exchange=AsyncMock(return_value=None),
            get_xdxr_events=AsyncMock(return_value=[]),
        )

        result = await DataManager.backfill_tdx_xdxr_history(
            manager,
            exchanges=["SSE"],
            xdxr_client=client,
            derive_factors=False,
        )
        assert result["totals"]["processed_instruments"] == 1
        client.get_xdxr_events.assert_awaited_once_with("600001.SH")

    @pytest.mark.asyncio
    async def test_govern_resolutions_invokes_instance_monkeypatched_candidate_analyzer(
        self,
    ):
        from unittest.mock import AsyncMock

        class _Cfg:
            def get_llm_config(self):
                return SimpleNamespace()

        db_ops = SimpleNamespace(
            execute_read_query=AsyncMock(return_value=[]),
            upsert_corporate_action_resolution_states=AsyncMock(
                return_value={"inserted": 0, "changed": 0, "unchanged": 0, "failed": 0}
            ),
        )
        dm = _make_bare_dm(db_ops, config=_Cfg())
        inventory_item = {
            "instrument_id": "600000.SH",
            "exchange": "SSE",
            "source_event_key": "evt:1",
            "is_terminal": False,
            "next_action": "semantic_resolution",
            "resolution_state": "needs_resolution",
            "candidate_count": 1,
            "factor_blocking": False,
        }
        dm._load_cninfo_resolution_governance_inventory = AsyncMock(
            return_value=[inventory_item]
        )
        dm.analyze_cninfo_corporate_action_candidates = AsyncMock(
            return_value={
                "status": "success",
                "counts": {"events": 1},
                "errors": [],
                "targets": {"batch_events": 1},
            }
        )

        result = await dm.govern_cninfo_corporate_action_resolutions(
            start_date="2024-01-01",
            end_date="2024-01-31",
            exchanges=["SSE"],
            scopes=["inventory", "resolution"],
            dry_run=True,
        )
        dm.analyze_cninfo_corporate_action_candidates.assert_awaited_once()
        assert (
            dm.analyze_cninfo_corporate_action_candidates.await_args.kwargs[
                "source_event_keys"
            ]
            == ["evt:1"]
        )
        assert result["stages"]["resolution"]["status"] == "success"
