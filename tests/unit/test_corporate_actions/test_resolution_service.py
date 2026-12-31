"""Offline tests for ``corporate_actions`` resolution orchestration & governance.

Covers OpenSpec ``extract-corporate-actions-domain-and-state-flow`` Task 3.2
(Resolution track) using only mock dual-pool LLM gateways and temporary SQLite
databases under ``tmp_path`` (redirected to ``data/QuoteBak`` by
``scripts/quote_dev_env.sh``).
"""

from __future__ import annotations

import ast
import hashlib
import json
from copy import deepcopy
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from corporate_actions.models import CorporateActionStage
from corporate_actions.resolution_candidate_helpers import (
    compute_effective_route_rpm_limits,
    effective_llm_requests_per_minute,
    min_member_llm_requests_per_minute,
)
from corporate_actions.resolution_service import CorporateActionResolutionService
from corporate_actions.state_machine import (
    CorporateActionStateMachine,
    IllegalStageTransitionError,
)
from data_sources.cninfo_corporate_action_documents import CorporateActionPageText
from data_sources.cninfo_corporate_action_llm import (
    FACT_SCHEMA_VERSION,
    PARSER_VERSION,
    SCHEMA_VERSION,
    SEMANTIC_VERIFICATION_SCHEMA_VERSION,
    _semantic_verification_payload,
    validate_analysis,
)
from database.models import (
    Base,
    CorporateActionDocumentArtifactDB,
    CorporateActionDocumentPageDB,
    CorporateActionEffectiveDateEvidenceDB,
    CorporateActionLlmAnalysisDB,
    CorporateActionObservationDB,
    CorporateActionResolutionReviewDB,
    CorporateActionResolutionStateDB,
    InstrumentDB,
)
from database.operations import DatabaseOperations


def _make_page(
    text_content: str = "本次权益分派向全体股东每10股派2.36元，除权除息日为2026年6月12日。",
    *,
    announcement_id: str = "ann-1",
    page_number: int = 3,
) -> CorporateActionPageText:
    return CorporateActionPageText(
        page_number=page_number,
        text=text_content,
        text_hash=hashlib.sha256(text_content.encode()).hexdigest(),
        announcement_id=announcement_id,
    )


def _make_v3_result(
    page: CorporateActionPageText,
    *,
    instrument_id: str = "000001.SZ",
    source_event_key: str = "event-1",
    include_verification: bool = True,
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "event_match": True,
        "analysis_status": "resolved_candidate",
        "event_type": "dividend",
        "event_stage": "implemented",
        "effective_date": "2026-06-12",
        "effective_date_type": "ex_dividend_date",
        "date_basis": "official_announcement_explicit_statement",
        "economic_terms": {
            "cash_dividend": {
                "value": 2.36,
                "unit": "per_10_shares",
                "currency": "CNY",
            },
            "bonus_shares": None,
            "capitalization_shares": None,
            "rights_shares": None,
            "rights_price": None,
        },
        "evidence": [{
            "evidence_id": "ev-1",
            "announcement_id": page.announcement_id,
            "section_id": f"{page.announcement_id}:p{page.page_number}",
            "page_number": page.page_number,
            "text_hash": page.text_hash,
            "exact_quote": page.text,
            "supports_fields": ["effective_date", "cash_dividend"],
        }],
        "date_facts": [{
            "fact_id": "date-ex",
            "date": "2026-06-12",
            "date_type": "ex_dividend_date",
            "date_basis": "除权除息日",
            "evidence_ids": ["ev-1"],
            "semantic_evidence": [{
                "evidence_id": "ev-1",
                "role_text": "除权除息日",
                "date_text": "2026年6月12日",
            }],
        }],
        "economic_primitives": [{
            "fact_id": "cash-ratio",
            "fact_type": "cash_ratio",
            "value": 2.36,
            "unit": "CNY_per_10_shares",
            "beneficiary_scope": "all_shareholders",
            "evidence_ids": ["ev-1"],
            "semantic_evidence": [{
                "evidence_id": "ev-1",
                "subject_text": "全体股东",
                "relation_text": "派",
                "value_text": "2.36",
                "unit_text": "元",
                "basis_text": "每10股",
            }],
        }],
        "alternative_dates": [],
        "conflicts": [],
        "confidence": 0.99,
        "reason": "正文明确披露",
    }
    if include_verification:
        payload = _semantic_verification_payload(result)
        decisions = [
            {
                "assertion_id": item["assertion_id"],
                "assertion_kind": item["assertion_kind"],
                "assertion_hash": item["assertion_hash"],
                "semantic_supported": True,
                "type_or_role_supported": True,
                "scope_supported": True,
                "reason": "official quote supports the assertion",
            }
            for item in payload["assertions"]
        ]
        result["semantic_event_verification"] = {
            "schema_version": SEMANTIC_VERIFICATION_SCHEMA_VERSION,
            "instrument_id": instrument_id,
            "source_event_key": source_event_key,
            "event_claim_hash": payload["event_claim_hash"],
            "event_match_supported": True,
            "event_type_supported": True,
            "event_stage_supported": True,
            "unresolved_language": False,
        }
        result["semantic_verifications"] = decisions
        result["semantic_verifier_conflicts"] = []
    return result


def _eligible_analysis_dict(
    page: CorporateActionPageText,
    *,
    analysis_id: int = 42,
    instrument_id: str = "000001.SZ",
    source_event_key: str = "event-1",
) -> Dict[str, Any]:
    raw = _make_v3_result(
        page, instrument_id=instrument_id, source_event_key=source_event_key
    )
    status, gates, normalized = validate_analysis(
        raw,
        instrument_id=instrument_id,
        source_event_key=source_event_key,
        pages=[page],
        allowed_start=date(2026, 1, 1),
        allowed_end=date(2026, 12, 31),
        source_profile="cninfo_dividend",
        action_type="dividend",
    )
    normalized["_semantic_verifier"] = {"status": "success"}
    normalized["_semantic_verification_complete"] = True
    normalized["_input_context"] = {"context_complete": True}
    return {
        "analysis_id": analysis_id,
        "instrument_id": instrument_id,
        "source_event_key": source_event_key,
        "validation_status": status,
        "schema_version": SCHEMA_VERSION,
        "parser_version": PARSER_VERSION,
        "result": normalized,
        "gate_results": gates,
    }


class _FakeLlmConfig:
    def __init__(
        self,
        *,
        enabled: bool = True,
        primary_enabled: bool = True,
        verifier_enabled: bool = True,
        primary_rpm: int = 60,
        verifier_rpm: int = 20,
        verifier_member_rpm: int = 10,
    ) -> None:
        self.enabled = enabled
        self._enabled_map = {
            "semantic_extraction": primary_enabled,
            "corporate_action_semantic_verification": verifier_enabled,
        }
        self._rpm_map = {
            "semantic_extraction": primary_rpm,
            "corporate_action_semantic_verification": verifier_rpm,
        }
        self._member_rpm = verifier_member_rpm

    def is_logical_profile_enabled(self, profile: str) -> bool:
        return self._enabled_map.get(profile, True)

    def route_fingerprint(self, profile: str) -> str:
        return f"fp:{profile}"

    def effective_route_limits(self, profile: str) -> Dict[str, int]:
        return {"requests_per_minute": self._rpm_map.get(profile, 0)}

    def describe_logical_profile(self, profile: str) -> Any:
        return SimpleNamespace(
            provider_resource_limits={
                "pool-a": {"requests_per_minute": self._member_rpm}
            }
        )

    def concrete_profiles_for(self, profile: str) -> List[Any]:
        return [SimpleNamespace(requests_per_minute=self._member_rpm + 5)]


class _FakeConfig:
    def __init__(self, llm_config: _FakeLlmConfig | None = None) -> None:
        self._llm_config = llm_config or _FakeLlmConfig()

    def get_llm_config(self) -> _FakeLlmConfig:
        return self._llm_config


class _DualPoolMockLlmClient:
    """Offline mock routing extraction and verification pools separately."""

    def __init__(self, page: CorporateActionPageText) -> None:
        self.page = page
        self.calls: List[str] = []

    async def complete(self, request: Any) -> Any:
        self.calls.append(request.profile)
        payload = json.loads(request.messages[-1].content)
        if request.profile == "corporate_action_semantic_verification":
            decisions = [
                {
                    "assertion_id": item["assertion_id"],
                    "assertion_kind": item["assertion_kind"],
                    "assertion_hash": item["assertion_hash"],
                    "semantic_supported": True,
                    "type_or_role_supported": True,
                    "scope_supported": True,
                    "reason": "verified",
                }
                for item in payload.get("assertions") or []
            ]
            data = {
                "schema_version": SEMANTIC_VERIFICATION_SCHEMA_VERSION,
                "instrument_id": payload["instrument_id"],
                "source_event_key": payload["source_event_key"],
                "event_claim_hash": payload["event_claim_hash"],
                "event_match_supported": True,
                "event_type_supported": True,
                "event_stage_supported": True,
                "unresolved_language": False,
                "decisions": decisions,
                "conflicts": [],
            }
            source_label = "pool-verifier"
        else:
            data = _make_v3_result(
                self.page,
                instrument_id=payload["instrument_id"],
                source_event_key=payload["source_event_key"],
                include_verification=False,
            )
            source_label = "pool-primary"
        return SimpleNamespace(
            data=data,
            response_hash=hashlib.sha256(
                json.dumps(data, sort_keys=True, ensure_ascii=False).encode()
            ).hexdigest(),
            request_id=f"req-{len(self.calls)}",
            model=f"mock-{request.profile}",
            latency_ms=12,
            attempt_count=1,
            usage=SimpleNamespace(input_tokens=100, output_tokens=50, total_tokens=150),
            warnings=(),
            source_label=source_label,
            llm_source=source_label,
            selected_profile=f"{request.profile}:slot1",
            route_fingerprint=f"fp:{request.profile}",
            failover_count=0,
            attempts=(),
        )


async def _create_temp_db(tmp_path: Path) -> DatabaseOperations:
    db_path = tmp_path / "ca_resolution_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    target_tables = [
        InstrumentDB.__table__,
        CorporateActionObservationDB.__table__,
        CorporateActionEffectiveDateEvidenceDB.__table__,
        CorporateActionDocumentArtifactDB.__table__,
        CorporateActionDocumentPageDB.__table__,
        CorporateActionLlmAnalysisDB.__table__,
        CorporateActionResolutionReviewDB.__table__,
        CorporateActionResolutionStateDB.__table__,
    ]
    async with engine.begin() as conn:
        await conn.execute(text("PRAGMA synchronous=OFF"))
        await conn.execute(text("PRAGMA journal_mode=MEMORY"))
        await conn.run_sync(
            lambda sync_conn: Base.metadata.create_all(
                sync_conn, tables=target_tables
            )
        )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    db_ops = DatabaseOperations(auto_initialize=False)
    db_ops.async_engine = engine
    db_ops.async_session_factory = sessions
    db_ops.get_async_session = sessions
    return db_ops


async def _seed_candidate_event(
    db_ops: DatabaseOperations,
    page: CorporateActionPageText,
    *,
    instrument_id: str = "000001.SZ",
    source_event_key: str = "event-1",
    announcement_id: str = "ann-1",
    announcement_title: str = "2025年年度权益分派实施公告",
    fiscal_period: str = "20251231",
) -> None:
    async with db_ops.async_session_factory() as session:
        await session.merge(
            InstrumentDB(
                instrument_id=instrument_id,
                symbol=instrument_id.split(".")[0],
                name=f"Test {instrument_id}",
                exchange="SZSE" if instrument_id.endswith(".SZ") else "SSE",
                type="stock",
                currency="CNY",
                status="active",
            )
        )
        session.add(
            CorporateActionObservationDB(
                instrument_id=instrument_id,
                source="cninfo",
                source_profile="cninfo_dividend",
                source_event_key=source_event_key,
                action_type="dividend",
                fiscal_period=fiscal_period,
                announcement_date=datetime(2026, 6, 5),
                record_date=datetime(2026, 6, 11),
                ex_date=None,
                cash_dividend_per_share=0.236,
                event_status="implemented",
                quality_status="observed",
                is_current=True,
                raw_payload_json="{}",
                row_hash=hashlib.sha256(f"obs-{source_event_key}".encode()).hexdigest(),
            )
        )
        session.add(
            CorporateActionEffectiveDateEvidenceDB(
                evidence_key=f"ev-{source_event_key}",
                instrument_id=instrument_id,
                observation_source="cninfo",
                source_profile="cninfo_dividend",
                source_event_key=source_event_key,
                evidence_source="cninfo_announcement_metadata",
                announcement_id=announcement_id,
                announcement_title=announcement_title,
                announcement_time=datetime(2026, 6, 5),
                evidence_url=f"https://example.cninfo.com.cn/{announcement_id}.pdf",
                resolution_status="candidate",
                raw_payload_json=json.dumps({
                    "event_class": "ordinary_dividend",
                    "title_classification": {
                        "relevance": "relevant",
                        "announcement_role": "implementation",
                        "is_implementation": True,
                    },
                    "deterministic_match": {"status": "accepted"},
                    "llm_lineage": [{"profile": "title_cls"}],
                }),
                row_hash=hashlib.sha256(f"ev-{source_event_key}".encode()).hexdigest(),
            )
        )
        artifact = CorporateActionDocumentArtifactDB(
            announcement_id=announcement_id,
            source="cninfo",
            source_url=f"https://example.cninfo.com.cn/{announcement_id}.pdf",
            announcement_title=announcement_title,
            announcement_time=datetime(2026, 6, 5),
            content_hash=hashlib.sha256(f"art-{announcement_id}".encode()).hexdigest(),
            content_type="application/pdf",
            content_length=1234,
            archive_path=f"filings/{announcement_id}.pdf",
            download_status="downloaded",
            extraction_status="extracted",
            parser_version=PARSER_VERSION,
        )
        session.add(artifact)
        await session.flush()
        session.add(
            CorporateActionDocumentPageDB(
                artifact_id=artifact.id,
                page_number=page.page_number,
                text=page.text,
                text_hash=page.text_hash,
                character_count=len(page.text),
                extraction_method="native_text",
                quality_status="usable",
                parser_version=PARSER_VERSION,
            )
        )
        await session.commit()


def test_effective_rpm_helpers():
    llm_cfg = _FakeLlmConfig(primary_rpm=60, verifier_rpm=20, verifier_member_rpm=10)
    assert (
        effective_llm_requests_per_minute(
            llm_cfg, profile_name="semantic_extraction", business_override=30
        )
        == 30
    )
    assert (
        min_member_llm_requests_per_minute(
            llm_cfg, profile_name="corporate_action_semantic_verification"
        )
        == 10
    )
    primary_rpm, verifier_business_rpm, eff_verifier = (
        compute_effective_route_rpm_limits(
            llm_cfg,
            profile="semantic_extraction",
            verifier_profile="corporate_action_semantic_verification",
            business_rpm=25,
        )
    )
    assert primary_rpm == 25
    assert verifier_business_rpm == 10
    assert eff_verifier == 10


def test_select_cninfo_document_context_repair_pages_prioritizes_omissions():
    p1 = _make_page("page one", announcement_id="ann-1", page_number=1)
    p2 = _make_page("page two", announcement_id="ann-1", page_number=2)
    p3 = _make_page("page three", announcement_id="ann-1", page_number=3)
    selected, lineage = (
        CorporateActionResolutionService._select_cninfo_document_context_repair_pages(
            [p1, p2, p3],
            source_context={
                "source_analysis_id": 7,
                "source_input_hash": "hash-7",
                "omitted_sections": ["ann-1:p3"],
                "truncated_sections": ["ann-1:p2"],
            },
            max_pages=2,
        )
    )
    assert [p.page_number for p in selected] == [2, 3]
    assert lineage["attempted"] is True
    assert lineage["archive_pages_omitted"] == 1
    assert lineage["archive_context_complete"] is False


@pytest.mark.asyncio
async def test_assert_current_identity_checks_observation_and_announcement(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        service = CorporateActionResolutionService(db_ops=db_ops, config=_FakeConfig())
        await service._assert_current_cninfo_corporate_action_identity(
            instrument_id="000001.SZ",
            source_event_key="event-1",
            announcement_ids=["ann-1"],
        )
        with pytest.raises(ValueError, match="stale or superseded"):
            await service._assert_current_cninfo_corporate_action_identity(
                instrument_id="000001.SZ",
                source_event_key="missing-event",
            )
        with pytest.raises(ValueError, match="announcement identity is stale"):
            await service._assert_current_cninfo_corporate_action_identity(
                instrument_id="000001.SZ",
                source_event_key="event-1",
                announcement_ids=["ann-missing"],
            )
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_maybe_auto_promote_records_resolution_to_review_transition(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        review_calls: List[Dict[str, Any]] = []

        async def fake_review(payload: Dict[str, Any]) -> Dict[str, Any]:
            review_calls.append(payload)
            return {"review": {"review_id": 99, "decision": "resolved"}}

        sm = CorporateActionStateMachine()
        service = CorporateActionResolutionService(
            db_ops=db_ops,
            config=_FakeConfig(),
            state_machine=sm,
            review_resolution_runner=fake_review,
        )
        analysis = _eligible_analysis_dict(page)

        disabled = await service._maybe_auto_promote_cninfo_analysis(
            analysis=analysis, pages=[page], enabled=False, dry_run=False
        )
        assert disabled["status"] == "skipped"
        assert disabled["reason"] == "auto_promotion_disabled"
        assert sm.history == ()

        dry = await service._maybe_auto_promote_cninfo_analysis(
            analysis=analysis, pages=[page], enabled=True, dry_run=True
        )
        assert dry["status"] == "eligible_dry_run"
        assert sm.history == ()

        promoted = await service._maybe_auto_promote_cninfo_analysis(
            analysis=analysis, pages=[page], enabled=True, dry_run=False
        )
        assert promoted["status"] == "promoted"
        assert promoted["promoted"] is True
        assert len(review_calls) == 1
        assert len(sm.history) == 1
        assert sm.history[0].from_stage == CorporateActionStage.RESOLUTION
        assert sm.history[0].to_stage == CorporateActionStage.REVIEW
        assert sm.history[0].approved is True
        assert sm.history[0].candidate_key == "event-1"
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_revalidate_and_persist_resumable_analysis(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        service = CorporateActionResolutionService(db_ops=db_ops, config=_FakeConfig())
        event = {
            "instrument_id": "000001.SZ",
            "source_event_key": "event-1",
            "source_profile": "cninfo_dividend",
            "action_type": "dividend",
            "candidates": [{"announcement_title": "2025年年度权益分派实施公告"}],
        }
        missing_verifier = {
            "validation_status": "manual_required",
            "parser_version": "old",
            "result": {},
        }
        assert (
            service._revalidate_resumable_cninfo_analysis(
                analysis=missing_verifier,
                event=event,
                pages=[page],
                allowed_start=date(2026, 1, 1),
                allowed_end=date(2026, 12, 31),
            )
            is None
        )

        candidate = _eligible_analysis_dict(page)
        candidate["validation_status"] = "manual_required"
        candidate["parser_version"] = "old_parser"
        candidate["input_hash"] = "input-hash-1"
        revalidated = service._revalidate_resumable_cninfo_analysis(
            analysis=candidate,
            event=event,
            pages=[page],
            allowed_start=date(2026, 1, 1),
            allowed_end=date(2026, 12, 31),
        )
        assert revalidated is not None
        assert revalidated["_resume_revalidated"] is True
        assert revalidated["validation_status"] == "validated_candidate"

        updated, persisted = await service._persist_revalidated_cninfo_analysis(
            analysis=revalidated,
            artifact_ids=[1],
            run_id="run-revalidate",
            fallback_profile="semantic_extraction",
        )
        assert persisted is True
        assert updated["analysis_id"] > 0
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_analyze_candidates_disabled_gates_and_bse_skip(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        service = CorporateActionResolutionService(
            db_ops=db_ops,
            config=_FakeConfig(_FakeLlmConfig(enabled=True, verifier_enabled=False)),
        )
        bse = await service.analyze_cninfo_corporate_action_candidates(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["BSE"],
        )
        assert bse["skip_reason"] == "cninfo_bse_not_supported"

        disabled = await service.analyze_cninfo_corporate_action_candidates(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["SZSE"],
            dry_run=True,
        )
        assert disabled["status"] == "partial"
        assert disabled["parameters"]["disabled_reason"] == "verifier_profile_disabled"
        assert disabled["counts"]["llm_disabled"] == 1
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_analyze_candidates_sync_and_async_with_dual_pool_mock(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        review_calls: List[Dict[str, Any]] = []

        async def fake_review(payload: Dict[str, Any]) -> Dict[str, Any]:
            review_calls.append(payload)
            return {"review": {"review_id": 101, "decision": "resolved"}}

        mock_llm = _DualPoolMockLlmClient(page)
        sm = CorporateActionStateMachine()
        service = CorporateActionResolutionService(
            db_ops=db_ops,
            config=_FakeConfig(),
            data_config={"data_dir": str(tmp_path)},
            state_machine=sm,
            llm_client_provider=lambda: mock_llm,
            review_resolution_runner=fake_review,
        )

        # Sync mode with real DB write + auto-promotion
        sync_result = await service.analyze_cninfo_corporate_action_candidates(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["SZSE"],
            dry_run=False,
            download_documents=False,
            auto_promote_validated=True,
            pipeline={"mode": "serial", "llm_requests_per_minute": 30},
        )
        assert sync_result["status"] == "success"
        assert sync_result["counts"]["analyzed"] == 1
        assert sync_result["counts"]["validated_candidates"] == 1
        assert sync_result["counts"]["persisted_analyses"] == 1
        assert sync_result["auto_promotion"]["promoted"] == 1
        assert (
            sync_result["parameters"]["pipeline"]["effective_llm_requests_per_minute"]
            == 30
        )
        assert (
            sync_result["parameters"]["pipeline"][
                "effective_verifier_llm_requests_per_minute"
            ]
            == 10
        )
        assert mock_llm.calls == [
            "semantic_extraction",
            "corporate_action_semantic_verification",
        ]
        assert [
            (r.from_stage, r.to_stage) for r in sm.history
        ] == [
            (CorporateActionStage.OBSERVATION, CorporateActionStage.RESOLUTION),
            (CorporateActionStage.RESOLUTION, CorporateActionStage.REVIEW),
        ]

        # Async pipeline mode (resume=True skips second LLM call)
        sm.clear_history()
        mock_llm.calls.clear()
        async_result = await service.analyze_cninfo_corporate_action_candidates(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["SZSE"],
            dry_run=False,
            resume=True,
            download_documents=False,
            auto_promote_validated=True,
            pipeline={"mode": "async", "llm_concurrency": 1},
        )
        assert async_result["pipeline_runtime"]["mode"] == "async"
        assert async_result["counts"]["resumed"] == 1
        assert async_result["counts"]["analyzed"] == 0
        assert async_result["auto_promotion"]["promoted"] == 1
        assert mock_llm.calls == []
        assert [
            (r.from_stage, r.to_stage) for r in sm.history
        ] == [
            (CorporateActionStage.OBSERVATION, CorporateActionStage.RESOLUTION),
            (CorporateActionStage.RESOLUTION, CorporateActionStage.REVIEW),
        ]
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_inventory_and_governance_orchestration(tmp_path: Path):
    db_ops = await _create_temp_db(tmp_path)
    try:
        page = _make_page()
        await _seed_candidate_event(db_ops, page)
        mock_llm = _DualPoolMockLlmClient(page)
        asymmetric_called: List[int] = []
        tdx_called: List[int] = []
        factor_called: List[Dict[str, Any]] = []

        async def fake_asymmetric(**kwargs: Any) -> Dict[str, Any]:
            asymmetric_called.append(len(kwargs["items"]))
            return {"status": "success", "promoted": 0, "updated": 0, "unchanged": 0}

        async def fake_tdx_asymmetric(**kwargs: Any) -> Dict[str, Any]:
            tdx_called.append(len(kwargs["items"]))
            return {"status": "success", "promoted": 0, "updated": 0, "unchanged": 0}

        async def fake_factor_rebuilder(**kwargs: Any) -> Dict[str, Any]:
            factor_called.append(kwargs)
            return {"status": "success"}

        async def fake_review(payload: Dict[str, Any]) -> Dict[str, Any]:
            return {"review": {"review_id": 202, "decision": "resolved"}}

        service = CorporateActionResolutionService(
            db_ops=db_ops,
            config=_FakeConfig(),
            data_config={"data_dir": str(tmp_path)},
            llm_client_provider=lambda: mock_llm,
            review_resolution_runner=fake_review,
            asymmetric_passthrough_batch_runner=fake_asymmetric,
            tdx_asymmetric_match_batch_runner=fake_tdx_asymmetric,
            factor_rebuilder=fake_factor_rebuilder,
        )

        inventory = await service.load_cninfo_resolution_governance_inventory(
            start_date=date(2026, 1, 1),
            end_date=date(2026, 12, 31),
            exchanges=["SZSE"],
        )
        assert len(inventory) == 1
        assert inventory[0]["source_event_key"] == "event-1"
        assert inventory[0]["candidate_count"] == 1

        gov = await service.govern_cninfo_corporate_action_resolutions(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["SZSE"],
            scopes=[
                "inventory",
                "resolution",
                "asymmetric_review",
                "tdx_asymmetric_review",
                "factors",
            ],
            dry_run=False,
            download_documents=False,
            auto_promote_validated=True,
            pipeline={"mode": "serial"},
        )
        assert gov["inventory"]["total_events"] == 1
        assert asymmetric_called == [1]
        assert tdx_called == [1]
        assert len(factor_called) == 1
        assert gov["stages"]["resolution"]["auto_promotion"]["promoted"] == 1
        assert gov["state_write"]["inserted"] >= 1
        assert gov["factor_rebuild"] == {"status": "success"}

        # Missing discovery runner raises explicit error when discovery targets exist
        await _seed_candidate_event(
            db_ops,
            page,
            instrument_id="000002.SZ",
            source_event_key="event-no-cand",
            announcement_id="ann-2",
        )
        async with db_ops.async_session_factory() as session:
            await session.execute(
                text(
                    "DELETE FROM corporate_action_effective_date_evidence "
                    "WHERE source_event_key = 'event-no-cand'"
                )
            )
            await session.commit()
        with pytest.raises(ValueError, match="discovery_runner is required"):
            await service.govern_cninfo_corporate_action_resolutions(
                start_date="2026-01-01",
                end_date="2026-12-31",
                exchanges=["SZSE"],
                source_event_keys=["event-no-cand"],
                scopes=["discovery"],
                dry_run=True,
            )
    finally:
        await db_ops.async_engine.dispose()


@pytest.mark.asyncio
async def test_reset_governance_guards_and_partial_research_error():
    db_ops = SimpleNamespace(
        reset_cninfo_corporate_action_resolution_data=AsyncMock(
            return_value={
                "selected_events": 2,
                "protected_resolved_events": 1,
                "reset_events": 1,
                "reset_instrument_ids": ["000001.SZ"],
                "reset_source_event_keys": ["event-1"],
                "protected_instrument_ids": ["000002.SZ"],
                "protected_announcement_ids": ["ann-2"],
                "deleted": {"states": 1},
            }
        )
    )
    service = CorporateActionResolutionService(db_ops=db_ops, config=_FakeConfig())
    with pytest.raises(ValueError, match="SSE/SZSE only"):
        await service.reset_cninfo_corporate_action_resolution_governance(
            start_date="2026-01-01",
            end_date="2026-12-31",
            exchanges=["BSE"],
        )
    with pytest.raises(ValueError, match="confirm_reset=true"):
        await service.reset_cninfo_corporate_action_resolution_governance(
            start_date="2026-01-01",
            end_date="2026-12-31",
            dry_run=False,
            confirm_reset=False,
        )

    dry = await service.reset_cninfo_corporate_action_resolution_governance(
        start_date="2026-01-01",
        end_date="2026-12-31",
        dry_run=True,
    )
    assert dry["status"] == "dry_run"
    assert dry["events"]["reset"] == 1
    assert dry["errors"]  # missing research_storage_provider captured

    storage = SimpleNamespace(
        reset_corporate_action_announcement_governance=lambda **kwargs: {
            "scan_states": 1,
            "announcement_audit_contexts": 0,
            "announcement_audits": 0,
        }
    )
    service_with_storage = CorporateActionResolutionService(
        db_ops=db_ops,
        config=_FakeConfig(),
        research_storage_provider=lambda: storage,
    )
    ok = await service_with_storage.reset_cninfo_corporate_action_resolution_governance(
        start_date="2026-01-01",
        end_date="2026-12-31",
        dry_run=False,
        confirm_reset=True,
    )
    assert ok["status"] == "success"
    assert ok["deleted"]["scan_states"] == 1
    assert ok["errors"] == []


def test_resolution_modules_have_no_forbidden_imports():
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
    root = Path(__file__).resolve().parents[3] / "corporate_actions"
    checked = [
        root / "resolution_candidate_helpers.py",
        root / "resolution_candidate_runner.py",
        root / "resolution_governance.py",
        root / "resolution_inventory.py",
        root / "resolution_service.py",
    ]
    for path in checked:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert alias.name not in forbidden and top not in forbidden, (
                        f"Forbidden import {alias.name} in {path}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                assert node.module not in forbidden and top not in forbidden, (
                    f"Forbidden import {node.module} in {path}"
                )
