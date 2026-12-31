"""Offline parity tests for review, asymmetric override, and promotion services.

Covers OpenSpec ``extract-corporate-actions-domain-and-state-flow`` Task 2.2:
- ``CanonicalPromotionService`` (promote, rollback, freshness, lock, cache
  invalidation, storage maintenance, targeted merge, state machine guards)
- ``CorporateActionReviewService`` (single review, batch review, terminal
  disposition, asymmetric manual override, TDX operator approval, passthrough
  batch, TDX match batch, hook compatibility, state machine audit trail)
- AST zero-reverse-dependency and line-budget checks across all four new modules
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from corporate_actions.asymmetric_batch_review import (
    _review_cninfo_asymmetric_passthrough_batch,
    _review_cninfo_tdx_asymmetric_match_batch,
    review_cninfo_asymmetric_passthrough_batch,
    review_cninfo_tdx_asymmetric_match_batch,
)
from corporate_actions.models import CorporateActionStage
from corporate_actions.promotion_service import CanonicalPromotionService
from corporate_actions.read_service import CorporateActionReadService
from corporate_actions.review_service import CorporateActionReviewService
from corporate_actions.state_machine import (
    CorporateActionStateMachine,
    IllegalStageTransitionError,
)
from data_manager import DataManager
from data_sources.a_share_factor_activation import (
    CANONICAL_DATASET,
    COMPOSITE_DATASET,
    load_factor_activation,
    resolve_factor_activation_path,
)
from data_sources.cninfo_corporate_action_documents import CorporateActionPageText
from data_sources.cninfo_corporate_action_llm import LEGACY_SCHEMA_VERSION
from database.models import (
    AdjustmentFactorTdxDB,
    Base,
    CorporateActionDocumentArtifactDB,
    CorporateActionDocumentPageDB,
    CorporateActionEffectiveDateEvidenceDB,
    CorporateActionLlmAnalysisDB,
    CorporateActionObservationDB,
    TradingCalendarDB,
)
from database.operations import DatabaseOperations

REPO_ROOT = Path(__file__).resolve().parents[3]
TARGET_MODULES = (
    REPO_ROOT / "corporate_actions" / "promotion_service.py",
    REPO_ROOT / "corporate_actions" / "review_service.py",
    REPO_ROOT / "corporate_actions" / "asymmetric_review.py",
    REPO_ROOT / "corporate_actions" / "asymmetric_batch_review.py",
)
FORBIDDEN_PREFIXES = (
    "data_manager",
    "api",
    "scheduler",
    "main",
    "utils.task_manager",
    "scripts",
    "tests",
    "openspec",
)


def _make_bare_dm(
    db_ops: Any,
    *,
    data_config: Dict[str, Any] | None = None,
) -> DataManager:
    dm = object.__new__(DataManager)
    dm.db_ops = db_ops
    dm.data_config = dict(data_config or {})
    dm.config = None
    dm.source_factory = None
    dm._factor_cache = {}
    dm._FACTOR_CACHE_TTL = 3600.0
    dm._factor_activation_signature = None
    dm._factor_activation = None
    dm._factor_activation_error = None
    dm._canonical_mutation_lock = asyncio.Lock()
    return dm


def _make_clock():
    ticks = [0]

    def _next() -> str:
        ticks[0] += 1
        return f"2026-12-30T00:00:{ticks[0]:02d}+00:00"

    return _next


def _page(text: str = "本次权益分派向全体股东每10股派2.36元，除权除息日为2026年6月12日。"):
    return CorporateActionPageText(
        page_number=3,
        text=text,
        text_hash=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        announcement_id="ann-1",
    )


def _llm_result(page: CorporateActionPageText, **overrides: Any) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "schema_version": LEGACY_SCHEMA_VERSION,
        "instrument_id": "000001.SZ",
        "source_event_key": "event-1",
        "event_match": True,
        "analysis_status": "resolved_candidate",
        "event_type": "dividend",
        "event_stage": "implemented",
        "effective_date": "2026-06-12",
        "effective_date_type": "ex_dividend_date",
        "date_basis": "official_announcement_explicit_statement",
        "economic_terms": {
            "cash_dividend": {"value": 2.36, "unit": "per_10_shares", "currency": "CNY"},
            "bonus_shares": None,
            "capitalization_shares": None,
            "rights_shares": None,
            "rights_price": None,
        },
        "evidence": [{
            "announcement_id": "ann-1",
            "section_id": "ann-1:p3",
            "page_number": 3,
            "text_hash": page.text_hash,
            "exact_quote": page.text,
            "supports_fields": ["effective_date", "cash_dividend"],
        }],
        "alternative_dates": [],
        "conflicts": [],
        "confidence": 0.99,
        "reason": "正文明确披露",
    }
    result.update(overrides)
    return result


def _asymmetric_analysis_result() -> Dict[str, Any]:
    return {
        "schema_version": LEGACY_SCHEMA_VERSION,
        "instrument_id": "600108.SH",
        "source_event_key": "event-1",
        "event_match": True,
        "event_type": "share_reform",
        "event_stage": "implemented",
        "effective_date": "2006-06-14",
        "effective_date_type": "resumption_date",
        "date_basis": "复牌日",
        "economic_terms": {
            "cash_dividend": None,
            "bonus_shares": {
                "value": 0.0,
                "unit": "per_share",
                "currency": None,
            },
            "capitalization_shares": {
                "value": 1.5,
                "unit": "per_10_shares",
                "currency": None,
            },
            "rights_shares": None,
            "rights_price": None,
        },
        "economic_primitives": [{
            "fact_type": "capitalization_ratio",
            "value": 1.5,
            "unit": "per_10_shares",
            "beneficiary_scope": "circulating_shareholders",
        }],
        "evidence": [{
            "evidence_id": "ev-1",
            "announcement_id": "announcement-1",
            "page_number": 1,
            "text_hash": "hash-1",
            "exact_quote": (
                "股权分置改革方案实施公告，流通股股东复牌日为"
                "2006年6月14日，每10股转增1.5股。"
            ),
        }],
        "confidence": 0.98,
        "reason": "股权分置改革对价实施",
    }


def _tdx_match_observation() -> Dict[str, Any]:
    return {
        "instrument_id": "000423.SZ",
        "source_event_key": "event-1",
        "source_event_category": "股改分红",
        "action_type": "capitalization",
        "record_date": "2007-05-31",
        "ex_date": None,
        "cash_dividend_per_share": 0.0,
        "bonus_shares_per_share": 0.0,
        "capitalization_shares_per_share": 0.4,
        "rights_shares_per_share": 0.0,
        "rights_price": 0.0,
    }


def _tdx_event(**overrides: Any) -> Dict[str, Any]:
    event: Dict[str, Any] = {
        "id": 1,
        "instrument_id": "000423.SZ",
        "ex_date": "2007-06-01",
        "factor": 1.4,
        "validation_result": "valid",
        "fenhong": 0.0,
        "songzhuangu": 4.0,
        "peigu": 0.0,
        "peigujia": 0.0,
    }
    event.update(overrides)
    return event


async def _create_sqlite_db_ops(tmp_path: Path, name: str):
    db_path = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    db_ops = DatabaseOperations(auto_initialize=False)
    db_ops.get_async_session = session_factory
    return engine, session_factory, db_ops


# ---------------------------------------------------------------------------
# Architecture & line-budget checks
# ---------------------------------------------------------------------------


def test_new_modules_respect_line_budget_and_import_boundaries():
    for path in TARGET_MODULES:
        source = path.read_text(encoding="utf-8")
        line_count = len(source.splitlines())
        assert line_count <= 1350, f"{path.name} has {line_count} lines (> 1350)"
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not any(
                        alias.name == p or alias.name.startswith(p + ".")
                        for p in FORBIDDEN_PREFIXES
                    ), f"Forbidden import {alias.name} in {path.name}:{node.lineno}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not any(
                    node.module == p or node.module.startswith(p + ".")
                    for p in FORBIDDEN_PREFIXES
                ), f"Forbidden import {node.module} in {path.name}:{node.lineno}"
            elif isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"Bare except in {path.name}:{node.lineno}"


def test_asymmetric_batch_aliases_match_public_functions():
    assert _review_cninfo_asymmetric_passthrough_batch is review_cninfo_asymmetric_passthrough_batch
    assert _review_cninfo_tdx_asymmetric_match_batch is review_cninfo_tdx_asymmetric_match_batch


# ---------------------------------------------------------------------------
# CanonicalPromotionService parity & state-machine checks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_canonical_promotion_parity_and_state_machine_audit(tmp_path):
    dm_dir = tmp_path / "dm"
    svc_dir = tmp_path / "svc"
    dm_dir.mkdir()
    svc_dir.mkdir()

    def _make_db():
        db = Mock()
        db.inspect_canonical_adjustment_factor_candidate = AsyncMock(return_value={
            "eligible": True,
            "errors": [],
            "report": {"end_date": date.today().isoformat()},
            "canonical_row_count": 10,
            "instrument_status_count": 2,
        })
        db.get_previous_trading_day = AsyncMock(return_value=date.today())
        db.promote_canonical_adjustment_factor_series = AsyncMock(
            return_value={"canonical_rows": 10, "instrument_statuses": 2}
        )
        return db

    dm_cfg = {"data_dir": str(dm_dir), "adjustment_factor_governance": {"read_dataset": "legacy"}}
    svc_cfg = {"data_dir": str(svc_dir), "adjustment_factor_governance": {"read_dataset": "legacy"}}

    dm = _make_bare_dm(_make_db(), data_config=dm_cfg)
    dm.invalidate_factor_cache = Mock()

    sm = CorporateActionStateMachine(clock=_make_clock())
    read_service = CorporateActionReadService(
        db_ops=None,
        data_config=svc_cfg,
        state_machine=sm,
    )
    read_service._factor_cache["legacy:a_share_event_product_v1:0:000001.SZ"] = (0.0, {"factors": []})
    svc = CanonicalPromotionService(
        db_ops=_make_db(),
        read_service=read_service,
        state_machine=sm,
        data_config=svc_cfg,
    )

    # Dry-run parity
    dm_dry = await dm.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=True,
        confirm=False,
    )
    svc_dry = await svc.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=True,
        confirm=False,
    )
    assert svc_dry["status"] == dm_dry["status"] == "dry_run"
    assert svc_dry["preflight"] == dm_dry["preflight"]
    assert not sm.history

    # Unconfirmed parity keeps blocked return contract (does not raise)
    dm_unconf = await dm.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=False,
        confirm=False,
    )
    svc_unconf = await svc.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=False,
        confirm=False,
    )
    assert svc_unconf["status"] == dm_unconf["status"] == "blocked"
    assert svc_unconf["errors"] == dm_unconf["errors"] == ["promotion requires confirm=true"]

    # Confirmed promotion parity + cache invalidation + activation + state audit
    dm_ok = await dm.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=False,
        confirm=True,
    )
    svc_ok = await svc.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__unit",
        target_series_version="v1",
        dry_run=False,
        confirm=True,
    )
    assert svc_ok["status"] == dm_ok["status"] == "success"
    assert svc_ok["promotion"] == dm_ok["promotion"]
    assert svc_ok["activation"]["read_dataset"] == dm_ok["activation"]["read_dataset"] == CANONICAL_DATASET
    assert svc_ok["activation"]["canonical_series_version"] == "v1"
    assert read_service.factor_cache == {}
    assert read_service._factor_activation_signature is None
    assert load_factor_activation(resolve_factor_activation_path(svc_dir)).canonical_series_version == "v1"

    assert len(sm.history) == 1
    record = sm.history[0]
    assert record.from_stage == CorporateActionStage.REVIEW
    assert record.to_stage == CorporateActionStage.CANONICAL_PROMOTION
    assert record.candidate_key == "v1__staging__unit"
    assert record.approved is True
    assert record.promoted is True

    # Rollback parity
    dm_rb = await dm.promote_a_share_canonical_adjustment_factor_candidate(
        target_series_version="v1",
        action="rollback",
        dry_run=False,
        confirm=True,
    )
    svc_rb = await svc.promote_a_share_canonical_adjustment_factor_candidate(
        target_series_version="v1",
        action="rollback",
        dry_run=False,
        confirm=True,
    )
    assert svc_rb["status"] == dm_rb["status"] == "success"
    assert svc_rb["activation"]["read_dataset"] == COMPOSITE_DATASET


@pytest.mark.asyncio
async def test_canonical_promotion_blocks_ineligible_and_rejects_illegal_stage(tmp_path):
    cfg = {"data_dir": str(tmp_path), "adjustment_factor_governance": {"read_dataset": "legacy"}}
    db = Mock()
    db.inspect_canonical_adjustment_factor_candidate = AsyncMock(return_value={
        "eligible": False,
        "errors": ["quality gate failed"],
        "report": {"end_date": "2020-01-01"},
    })
    db.get_previous_trading_day = AsyncMock(return_value=date.today())
    db.promote_canonical_adjustment_factor_series = AsyncMock()
    sm = CorporateActionStateMachine(clock=_make_clock())
    svc = CanonicalPromotionService(db_ops=db, state_machine=sm, data_config=cfg)

    # Ineligible candidate preserves blocked dict contract
    blocked = await svc.promote_a_share_canonical_adjustment_factor_candidate(
        staging_series_version="v1__staging__bad",
        target_series_version="v1",
        dry_run=False,
        confirm=True,
    )
    assert blocked["status"] == "blocked"
    assert "quality gate failed" in blocked["errors"]
    assert not sm.history
    db.promote_canonical_adjustment_factor_series.assert_not_awaited()

    # Illegal stage skip raises IllegalStageTransitionError
    with pytest.raises(IllegalStageTransitionError):
        await svc.promote_a_share_canonical_adjustment_factor_candidate(
            staging_series_version="v1__staging__skip",
            target_series_version="v1",
            dry_run=False,
            confirm=True,
            from_stage=CorporateActionStage.OBSERVATION,
        )

    # Explicit approved=False raises IllegalStageTransitionError
    with pytest.raises(IllegalStageTransitionError):
        await svc.promote_a_share_canonical_adjustment_factor_candidate(
            staging_series_version="v1__staging__unapproved",
            target_series_version="v1",
            dry_run=False,
            confirm=True,
            approved=False,
        )


@pytest.mark.asyncio
async def test_canonical_promotion_lock_serializes_concurrent_ops(tmp_path):
    cfg = {"data_dir": str(tmp_path), "adjustment_factor_governance": {"read_dataset": "canonical", "canonical_series_version": "v1"}}
    events: List[str] = []

    async def _slow_merge(**kwargs):
        events.append(f"merge_start:{kwargs['staging_series_version']}")
        await asyncio.sleep(0.05)
        events.append(f"merge_end:{kwargs['staging_series_version']}")
        return {"merged": 1}

    db = Mock()
    db.merge_canonical_adjustment_factor_subset = AsyncMock(side_effect=_slow_merge)
    lock = asyncio.Lock()
    svc = CanonicalPromotionService(
        db_ops=db,
        canonical_mutation_lock=lock,
        data_config=cfg,
    )

    await asyncio.gather(
        svc.merge_promoted_canonical_target(
            active_canonical_version="v1",
            staging_version="s1",
            canonical_scope_ids=["000001.SZ"],
        ),
        svc._merge_promoted_canonical_target(
            active_canonical_version="v1",
            staging_version="s2",
            canonical_scope_ids=["000002.SZ"],
        ),
    )
    assert events in (
        ["merge_start:s1", "merge_end:s1", "merge_start:s2", "merge_end:s2"],
        ["merge_start:s2", "merge_end:s2", "merge_start:s1", "merge_end:s1"],
    )


@pytest.mark.asyncio
async def test_canonical_storage_maintenance_and_merge_parity(tmp_path):
    cfg = {
        "data_dir": str(tmp_path),
        "adjustment_factor_governance": {
            "read_dataset": "canonical",
            "canonical_series_version": "v1",
        },
    }

    def _make_db():
        db = Mock()
        db.list_adjustment_factor_series_versions = AsyncMock(
            return_value=["v1", "v1__staging__2", "v1__benchmark__1"]
        )
        db.migrate_adjustment_factor_series_decisions = AsyncMock(return_value={"migrated": 3})
        db.refresh_adjustment_factor_series_summaries = AsyncMock(return_value={"refreshed": 3})
        db.maintain_adjustment_factor_operational_storage = AsyncMock(return_value={"deleted": 1})
        db.merge_canonical_adjustment_factor_subset = AsyncMock(return_value={"merged": 2})
        return db

    dm = _make_bare_dm(_make_db(), data_config=cfg)
    dm.invalidate_factor_cache = Mock()
    invalidated = []
    svc_read = CorporateActionReadService(data_config=cfg)
    svc = CanonicalPromotionService(
        db_ops=_make_db(),
        read_service=svc_read,
        cache_invalidator=lambda: invalidated.append(True),
        data_config=cfg,
    )

    for op in ("migrate_decisions", "refresh_summaries", "retention"):
        dm_res = await dm.maintain_a_share_canonical_adjustment_factor_storage(
            operation=op, dry_run=False, confirm=True
        )
        svc_res = await svc.maintain_a_share_canonical_adjustment_factor_storage(
            operation=op, dry_run=False, confirm=True
        )
        assert svc_res == dm_res
    # 2 maintenance operations invalidate cache (+1 initial activation load on dm)
    assert len(invalidated) == 2
    assert dm.invalidate_factor_cache.call_count == 3

    with pytest.raises(ValueError, match="operation must be"):
        await svc.maintain_a_share_canonical_adjustment_factor_storage(operation="invalid")

    # Merge drift guard parity
    drift_cfg = {"data_dir": str(tmp_path), "adjustment_factor_governance": {"read_dataset": "canonical", "canonical_series_version": "v2"}}
    dm_drift = _make_bare_dm(_make_db(), data_config=drift_cfg)
    svc_drift = CanonicalPromotionService(db_ops=_make_db(), data_config=drift_cfg)
    with pytest.raises(RuntimeError, match="targeted merge aborted"):
        await dm_drift._merge_promoted_canonical_target(
            active_canonical_version="v1", staging_version="s1", canonical_scope_ids=["000001.SZ"]
        )
    with pytest.raises(RuntimeError, match="targeted merge aborted"):
        await svc_drift.merge_promoted_canonical_target(
            active_canonical_version="v1", staging_version="s1", canonical_scope_ids=["000001.SZ"]
        )


# ---------------------------------------------------------------------------
# CorporateActionReviewService parity tests (real SQLite tmp_path + mocks)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_single_review_parity_on_sqlite_tmp_path(tmp_path):
    engine, session_factory, db_ops = await _create_sqlite_db_ops(tmp_path, "review.db")
    page = _page()
    try:
        async with session_factory() as session:
            session.add(CorporateActionObservationDB(
                instrument_id="000001.SZ",
                source="cninfo",
                source_profile="cninfo_dividend",
                source_event_key="event-1",
                action_type="dividend",
                cash_dividend_per_share=0.236,
                currency="CNY",
                row_hash="obs-hash-1",
                is_current=True,
                raw_payload_json="{}",
            ))
            session.add(CorporateActionEffectiveDateEvidenceDB(
                instrument_id="000001.SZ",
                source_event_key="event-1",
                observation_source="cninfo",
                source_profile="cninfo_dividend",
                evidence_source="cninfo_announcement_metadata",
                evidence_key="ann-1",
                resolution_status="candidate",
                announcement_id="ann-1",
                announcement_title="2025年年度权益分派实施公告",
                raw_payload_json="{}",
                row_hash="ev-hash-1",
            ))
            artifact = CorporateActionDocumentArtifactDB(
                announcement_id="ann-1",
                source="cninfo",
                source_url="https://example.invalid/ann-1.pdf",
                content_hash="content-hash-1",
                content_length=128,
                archive_path="archive/ann-1.pdf",
                parser_version="v1",
                download_status="downloaded",
                extraction_status="extracted",
            )
            session.add(artifact)
            await session.flush()
            session.add(CorporateActionDocumentPageDB(
                artifact_id=artifact.id,
                page_number=3,
                text=page.text,
                text_hash=page.text_hash,
                extraction_method="native_text",
                quality_status="usable",
                character_count=len(page.text),
                parser_version="v1",
            ))
            analysis = CorporateActionLlmAnalysisDB(
                analysis_key="analysis-key-1",
                instrument_id="000001.SZ",
                source_event_key="event-1",
                analysis_status="resolved_candidate",
                validation_status="validated_candidate",
                profile="cninfo_dividend",
                model="fake",
                schema_version=LEGACY_SCHEMA_VERSION,
                prompt_version="p1",
                parser_version="v1",
                input_hash="in-hash-1",
                response_hash="resp-hash-1",
                artifact_ids_json=json.dumps([artifact.id]),
                gate_results_json=json.dumps({
                    "economic_terms_in_evidence": True,
                    "event_type_compatible": True,
                    "effective_date_type_compatible": True,
                    "analysis_status_compatible": True,
                    "context_complete": True,
                }),
                result_json=json.dumps(_llm_result(page), ensure_ascii=False),
            )
            session.add(analysis)
            await session.commit()
            analysis_id = analysis.id

        dm = _make_bare_dm(db_ops)
        sm = CorporateActionStateMachine(clock=_make_clock())
        svc = CorporateActionReviewService(
            db_ops=db_ops,
            state_machine=sm,
            assert_current_identity=dm._assert_current_cninfo_corporate_action_identity,
        )
        payload = {
            "instrument_id": "000001.SZ",
            "source_event_key": "event-1",
            "analysis_id": analysis_id,
            "evidence_key": "ann-1",
            "decision": "resolved",
            "effective_date": "2026-06-12",
            "date_basis": "official_announcement_explicit_statement",
            "reviewer": "unit-reviewer",
        }
        svc_res = await svc.review_cninfo_corporate_action_resolution(payload)
        dm_res = await dm.review_cninfo_corporate_action_resolution(payload)

        assert svc_res["status"] == dm_res["status"] == "success"
        assert svc_res["raw_observation_modified"] is False
        assert svc_res["production_factor_modified"] is False
        assert svc_res["review"]["review_id"] == dm_res["review"]["review_id"]
        assert sm.history[-1].from_stage == CorporateActionStage.RESOLUTION
        assert sm.history[-1].to_stage == CorporateActionStage.REVIEW
        assert sm.history[-1].approved is True
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_batch_review_isolation_and_hook_override():
    db = Mock()
    seen: List[str] = []

    async def _fake_single(req: Dict[str, Any]) -> Dict[str, Any]:
        seen.append(req["source_event_key"])
        if req["source_event_key"] == "bad":
            raise ValueError("boom")
        return {"review": {"review_id": 1}, "evidence_write": {"inserted": 1}}

    svc = CorporateActionReviewService(
        db_ops=db,
        hooks={"review_cninfo_corporate_action_resolution": _fake_single},
    )
    res = await svc.review_cninfo_corporate_action_resolutions_batch({
        "reviewer": "batch-op",
        "items": [
            {"source_event_key": "ok"},
            {"source_event_key": "bad"},
            "not-a-dict",
        ],
    })
    assert res["status"] == "partial"
    assert res["total"] == 3
    assert res["succeeded"] == 1
    assert res["failed"] == 2
    assert seen == ["ok", "bad"]

    with pytest.raises(ValueError, match="non-empty"):
        await svc.review_cninfo_corporate_action_resolutions_batch({"items": []})
    with pytest.raises(ValueError, match="at most 100"):
        await svc.review_cninfo_corporate_action_resolutions_batch({"items": [{}] * 101})


@pytest.mark.asyncio
async def test_terminal_disposition_parity_and_drift_guard():
    def _make_db():
        db = Mock()
        db.get_corporate_action_observations = AsyncMock(return_value={
            "items": [{
                "instrument_id": "000001.SZ",
                "source_event_key": "event-t1",
                "is_current": True,
                "row_hash": "hash-ok",
            }]
        })
        db.save_corporate_action_resolution_review = AsyncMock(
            return_value={"review_id": 42, "status": "inserted"}
        )
        db.upsert_corporate_action_resolution_states = AsyncMock(
            return_value={"inserted": 1, "failed": 0}
        )
        return db

    payload = {
        "instrument_id": "000001.SZ",
        "source_event_key": "event-t1",
        "reviewer": "ops",
        "terminal_reason": "non_effective",
        "expected_row_hash": "hash-ok",
        "notes": "confirmed cancelled",
        "operator_attestation": {"basis": "official_filing"},
    }
    inv_result = [{"source_event_key": "event-t1", "resolution_state": "non_effective"}]

    dm = _make_bare_dm(_make_db())
    dm._assert_current_cninfo_corporate_action_identity = AsyncMock()
    dm._load_cninfo_resolution_governance_inventory = AsyncMock(return_value=inv_result)

    sm = CorporateActionStateMachine(clock=_make_clock())
    svc = CorporateActionReviewService(
        db_ops=_make_db(),
        state_machine=sm,
        assert_current_identity=AsyncMock(),
        load_governance_inventory=AsyncMock(return_value=inv_result),
    )

    dm_res = await dm.review_cninfo_corporate_action_terminal_disposition(payload)
    svc_res = await svc.review_cninfo_corporate_action_terminal_disposition(payload)
    assert svc_res == dm_res
    assert sm.history[-1].from_stage == CorporateActionStage.RESOLUTION
    assert sm.history[-1].to_stage == CorporateActionStage.REVIEW
    assert sm.history[-1].approved is False

    # Row hash drift raises RuntimeError
    with pytest.raises(RuntimeError, match="row hash drifted"):
        await svc.review_cninfo_corporate_action_terminal_disposition({
            **payload,
            "expected_row_hash": "stale-hash",
        })


@pytest.mark.asyncio
async def test_asymmetric_manual_override_and_tdx_operator_approval_parity():
    def _make_manual_db():
        db = Mock()
        db.get_corporate_action_observations = AsyncMock(return_value={
            "items": [{
                "instrument_id": "600108.SH",
                "source_event_key": "event-m1",
                "source_profile": "cninfo_dividend",
                "cash_dividend_per_share": 0.0,
                "bonus_shares_per_share": 0.0,
                "capitalization_shares_per_share": 0.15,
                "rights_shares_per_share": 0.0,
                "rights_price": 0.0,
                "currency": "CNY",
            }]
        })
        db.get_corporate_action_llm_analyses = AsyncMock(return_value={"items": []})
        db.get_corporate_action_effective_date_evidence = AsyncMock(return_value={
            "items": [{
                "announcement_id": "ann-m1",
                "announcement_title": "股权分置改革方案实施公告",
                "announcement_time": "2006-06-13",
                "evidence_url": "https://example.invalid/ann-m1",
            }]
        })
        db.get_corporate_action_resolution_reviews = AsyncMock(return_value={"items": []})
        db.save_corporate_action_review_bundle = AsyncMock(return_value={
            "review": {"review_id": 10, "status": "inserted"},
            "terms_write": None,
            "evidence_write": {"inserted": 1, "failed": 0},
        })
        db.upsert_corporate_action_resolution_states = AsyncMock(
            return_value={"inserted": 1, "failed": 0}
        )
        return db

    manual_payload = {
        "instrument_id": "600108.SH",
        "source_event_key": "event-m1",
        "reviewer": "ops",
        "effective_date": "2006-06-14",
        "date_basis": "share_change_record_date",
        "announcement_id": "ann-m1",
        "factor_effect": "normal",
        "beneficiary_scope": "tradable_shareholders_only",
        "total_share_capital_terms": {"capitalization_shares_per_share": 0.15},
        "notes": "verified",
    }
    inv = [{"source_event_key": "event-m1", "resolution_state": "resolved"}]
    dm = _make_bare_dm(_make_manual_db())
    dm._assert_current_cninfo_corporate_action_identity = AsyncMock()
    dm._load_cninfo_resolution_governance_inventory = AsyncMock(return_value=inv)

    sm = CorporateActionStateMachine(clock=_make_clock())
    svc = CorporateActionReviewService(
        db_ops=_make_manual_db(),
        state_machine=sm,
        hooks={
            "assert_current_cninfo_corporate_action_identity": AsyncMock(),
            "load_cninfo_resolution_governance_inventory": AsyncMock(return_value=inv),
        },
    )

    dm_res = await dm.review_cninfo_asymmetric_manual_override(manual_payload)
    svc_res = await svc.review_cninfo_asymmetric_manual_override(manual_payload)
    assert svc_res == dm_res
    assert dm.db_ops.save_corporate_action_review_bundle.await_args.kwargs == (
        svc.db_ops.save_corporate_action_review_bundle.await_args.kwargs
    )
    assert sm.history[-1].from_stage == CorporateActionStage.RESOLUTION
    assert sm.history[-1].to_stage == CorporateActionStage.REVIEW

    # TDX operator approval dry-run parity
    def _make_tdx_op_db():
        db = Mock()
        db.get_corporate_action_observations = AsyncMock(return_value={
            "items": [{
                **_tdx_match_observation(),
                "source_profile": "cninfo_dividend",
            }]
        })
        db.execute_read_query = AsyncMock(side_effect=[
            [{"raw_payload_json": json.dumps({"分红类型": "股改分红"})}],
            [_tdx_event()],
        ])
        db.get_trading_calendar_records = AsyncMock(return_value=[
            {"date": "2007-05-31", "is_trading_day": True},
            {"date": "2007-06-01", "is_trading_day": True},
        ])
        db.get_corporate_action_resolution_reviews = AsyncMock(return_value={"items": []})
        return db

    op_payload = {
        "instrument_id": "000423.SZ",
        "source_event_key": "event-1",
        "tdx_record_id": 1,
        "expected_tdx_ex_date": "2007-06-01",
        "source_event_category": "股改分红",
        "reviewer": "ops",
        "notes": "dry run check",
        "dry_run": True,
    }
    dm_op = _make_bare_dm(_make_tdx_op_db())
    dm_op._assert_current_cninfo_corporate_action_identity = AsyncMock()
    svc_op = CorporateActionReviewService(
        db_ops=_make_tdx_op_db(),
        state_machine=sm,
        assert_current_identity=AsyncMock(),
    )
    assert await svc_op.review_cninfo_tdx_asymmetric_operator_approval(op_payload) == (
        await dm_op.review_cninfo_tdx_asymmetric_operator_approval(op_payload)
    )


@pytest.mark.asyncio
async def test_asymmetric_batch_passthrough_and_tdx_match_parity(tmp_path):
    engine, session_factory, db_ops = await _create_sqlite_db_ops(tmp_path, "asym_batch.db")
    try:
        async with session_factory() as session:
            session.add(CorporateActionObservationDB(
                instrument_id="600108.SH",
                source="cninfo",
                source_profile="cninfo_dividend",
                source_event_key="event-1",
                action_type="capitalization",
                cash_dividend_per_share=0.0,
                bonus_shares_per_share=0.0,
                capitalization_shares_per_share=0.15,
                rights_shares_per_share=0.0,
                rights_price=0.0,
                currency="CNY",
                description="10转增1.5股（股改对价）",
                row_hash="obs-a1",
                is_current=True,
                raw_payload_json="{}",
            ))
            session.add(CorporateActionLlmAnalysisDB(
                analysis_key="analysis-key-a1",
                instrument_id="600108.SH",
                source_event_key="event-1",
                analysis_status="manual_required",
                validation_status="manual_required",
                profile="cninfo_dividend",
                model="fake",
                schema_version=LEGACY_SCHEMA_VERSION,
                prompt_version="p1",
                parser_version="v1",
                input_hash="in-a1",
                response_hash="resp-a1",
                artifact_ids_json="[]",
                gate_results_json="{}",
                result_json=json.dumps(_asymmetric_analysis_result(), ensure_ascii=False),
            ))
            session.add(CorporateActionEffectiveDateEvidenceDB(
                instrument_id="600108.SH",
                source_event_key="event-1",
                observation_source="cninfo",
                source_profile="cninfo_dividend",
                evidence_source="cninfo_announcement_metadata",
                evidence_key="candidate-1",
                resolution_status="candidate",
                announcement_id="announcement-1",
                announcement_title="股权分置改革方案实施公告",
                announcement_time=datetime(2006, 6, 13),
                evidence_url="https://example.invalid/announcement-1",
                raw_payload_json="{}",
                row_hash="ev-a1",
            ))
            session.add(CorporateActionObservationDB(
                instrument_id="000423.SZ",
                source="cninfo",
                source_profile="cninfo_dividend",
                source_event_key="event-tdx-1",
                action_type="capitalization",
                announcement_date=datetime(2007, 5, 30),
                record_date=datetime(2007, 5, 31),
                cash_dividend_per_share=0.0,
                bonus_shares_per_share=0.0,
                capitalization_shares_per_share=0.4,
                rights_shares_per_share=0.0,
                rights_price=0.0,
                currency="CNY",
                description="10转增4股",
                row_hash="obs-t1",
                is_current=True,
                raw_payload_json=json.dumps({"分红类型": "股改分红"}, ensure_ascii=False),
            ))
            session.add(CorporateActionLlmAnalysisDB(
                analysis_key="analysis-key-t1",
                instrument_id="000423.SZ",
                source_event_key="event-tdx-1",
                analysis_status="manual_required",
                validation_status="manual_required",
                profile="cninfo_dividend",
                model="fake",
                schema_version=LEGACY_SCHEMA_VERSION,
                prompt_version="p1",
                parser_version="v1",
                input_hash="in-t1",
                response_hash="resp-t1",
                artifact_ids_json="[]",
                gate_results_json="{}",
                result_json="{}",
            ))
            session.add(AdjustmentFactorTdxDB(
                instrument_id="000423.SZ",
                ex_date=datetime(2007, 6, 1),
                factor=1.4,
                cumulative_factor=1.4,
                pre_close=10.0,
                fenhong=0.0,
                songzhuangu=4.0,
                peigu=0.0,
                peigujia=0.0,
                validation_result="valid",
                source="tdx_xdxr",
            ))
            for d in (date(2007, 5, 31), date(2007, 6, 1)):
                session.add(TradingCalendarDB(
                    exchange="SZSE",
                    date=d,
                    is_trading_day=True,
                ))
            await session.commit()

        dm = _make_bare_dm(db_ops)
        sm = CorporateActionStateMachine(clock=_make_clock())
        svc = CorporateActionReviewService(db_ops=db_ops, state_machine=sm)

        # Passthrough dry-run parity
        dm_pt = await dm._review_cninfo_asymmetric_passthrough_batch(
            items=[{"source_event_key": "event-1"}],
            dry_run=True,
            exclude_reviewed_events=True,
            ingestion_run_id="run-pt",
            sample_limit=10,
        )
        svc_pt = await svc._review_cninfo_asymmetric_passthrough_batch(
            items=[{"source_event_key": "event-1"}],
            dry_run=True,
            exclude_reviewed_events=True,
            ingestion_run_id="run-pt",
            sample_limit=10,
        )
        assert svc_pt == dm_pt
        assert svc_pt["eligible"] == 1

        # TDX match batch write + state machine transition
        dm_tdx_dry = await dm._review_cninfo_tdx_asymmetric_match_batch(
            items=[{"source_event_key": "event-tdx-1"}],
            start_date=date(2007, 1, 1),
            end_date=date(2007, 12, 31),
            exchanges=["SZSE"],
            dry_run=True,
            exclude_reviewed_events=True,
            ingestion_run_id="run-tdx",
            sample_limit=10,
        )
        svc_tdx_dry = await svc.review_cninfo_tdx_asymmetric_match_batch(
            items=[{"source_event_key": "event-tdx-1"}],
            start_date=date(2007, 1, 1),
            end_date=date(2007, 12, 31),
            exchanges=["SZSE"],
            dry_run=True,
            exclude_reviewed_events=True,
            ingestion_run_id="run-tdx",
            sample_limit=10,
        )
        assert svc_tdx_dry == dm_tdx_dry
        assert svc_tdx_dry["eligible"] == 1

        svc_tdx_write = await svc._review_cninfo_tdx_asymmetric_match_batch(
            items=[{"source_event_key": "event-tdx-1"}],
            start_date=date(2007, 1, 1),
            end_date=date(2007, 12, 31),
            exchanges=["SZSE"],
            dry_run=False,
            exclude_reviewed_events=True,
            ingestion_run_id="run-tdx-write",
            sample_limit=10,
        )
        assert svc_tdx_write["promoted"] == 1
        assert sm.history[-1].from_stage == CorporateActionStage.RESOLUTION
        assert sm.history[-1].to_stage == CorporateActionStage.REVIEW
        assert sm.history[-1].candidate_key == "event-tdx-1"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_review_service_missing_hook_raises_clear_error():
    svc = CorporateActionReviewService(db_ops=Mock())
    with pytest.raises(RuntimeError, match="assert_current_cninfo_corporate_action_identity"):
        await svc.review_cninfo_corporate_action_resolution({
            "instrument_id": "000001.SZ",
            "source_event_key": "event-1",
            "analysis_id": 1,
            "decision": "rejected",
            "reviewer": "ops",
        })
