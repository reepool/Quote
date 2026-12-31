"""Unit tests for CorporateActionQuoteRepository and its 5 sub-repositories."""

from __future__ import annotations

import ast
import json
from datetime import date, datetime
from pathlib import Path

import pytest

from database.connection import DatabaseManager, db_workload_context
from database.models import (
    AdjustmentFactorCanonicalDB,
    AdjustmentFactorDecisionDB,
    AdjustmentFactorInstrumentStatusDB,
    AdjustmentFactorObservationDB,
    AdjustmentFactorSeriesStatusDB,
    DailyQuoteDB,
    InstrumentDB,
)
from database.repositories.canonical_factor_promotion_repository import (
    CanonicalFactorPromotionRepository,
)
from database.repositories.canonical_factor_repository import CanonicalFactorRepository
from database.repositories.corporate_action_evidence_repository import (
    CorporateActionEvidenceRepository,
)
from database.repositories.corporate_action_quote_repository import (
    CorporateActionQuoteRepository,
)
from database.repositories.corporate_action_review_repository import (
    CorporateActionReviewRepository,
)
from database.repositories.factor_observation_repository import (
    FactorObservationRepository,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
REPOS_DIR = REPO_ROOT / "database" / "repositories"
REPO_FILES = {
    "corporate_action_quote_repository.py": 1250,
    "factor_observation_repository.py": 1350,
    "corporate_action_evidence_repository.py": 1350,
    "corporate_action_review_repository.py": 1350,
    "canonical_factor_repository.py": 1350,
    "canonical_factor_promotion_repository.py": 1350,
}
FORBIDDEN_IMPORT_PREFIXES = (
    "data_manager",
    "api",
    "scheduler",
    "main",
    "utils.task_manager",
    "scripts",
    "tests",
    "openspec",
    "database.operations",
)


async def _make_repo(tmp_path: Path, name: str = "corp_action_repo.db"):
    manager = DatabaseManager(str(tmp_path / name))
    manager.initialize()
    manager.create_tables()
    repo = CorporateActionQuoteRepository(db=manager)
    with manager.get_session() as session:
        for inst_id, symbol, inst_name, exchange in (
            ("000001.SZ", "000001", "Ping An Bank", "SZSE"),
            ("000002.SZ", "000002", "Vanke A", "SZSE"),
            ("000610.SZ", "000610", "Xi'an Tourism", "SZSE"),
        ):
            session.add(
                InstrumentDB(
                    instrument_id=inst_id,
                    symbol=symbol,
                    name=inst_name,
                    exchange=exchange,
                    type="stock",
                    currency="CNY",
                    source="unit",
                )
            )
        session.add(
            DailyQuoteDB(
                instrument_id="000001.SZ",
                time=datetime(2025, 6, 10),
                open=10.0,
                high=10.5,
                low=9.9,
                close=10.2,
                pre_close=10.0,
                volume=1000,
                amount=10200.0,
                source="unit",
            )
        )
        session.add(
            DailyQuoteDB(
                instrument_id="000001.SZ",
                time=datetime(2025, 6, 11),
                open=10.1,
                high=10.3,
                low=9.8,
                close=10.0,
                pre_close=9.7,
                volume=1200,
                amount=12000.0,
                source="unit",
            )
        )
        session.commit()
    return manager, repo


def _decision(instrument_id: str = "000001.SZ", *, confidence: str = "high") -> dict:
    return {
        "instrument_id": instrument_id,
        "segment_id": f"{instrument_id}:1",
        "start_date": "2020-01-01",
        "end_date": "2026-12-31",
        "selected_source": "cninfo",
        "confidence": confidence,
        "reason": "independent_consensus",
    }


def _staged_report(
    series_version: str,
    instrument_ids: list[str],
    *,
    row_count: int,
    full_market: bool = True,
) -> dict:
    gates = {
        "no_cninfo_pending_factor_events": True,
        "no_historical_factor_gaps": True,
        "no_unverified_tdx_fallback": True,
        "no_blocked_selection_segments": True,
        "candidate_write_success": True,
    }
    if full_market:
        gates["full_market_scope"] = True
    return {
        "series_version": series_version,
        "status": "validated_staging" if full_market else "validated_incremental_staging",
        "promotion_eligible": True,
        "candidate_promotion_eligible": full_market,
        "incremental_merge_eligible": not full_market,
        "blocking_quality_gates": gates,
        "blocked_segment_count": 0,
        "instrument_count": len(instrument_ids),
        "row_count": row_count,
        "coverage_ratio": 1.0,
        "conflict_count": 0,
        "validation_errors": [],
        "overall_completeness": {
            "status": "complete",
            "instrument_count": len(instrument_ids),
            "complete_instrument_count": len(instrument_ids),
            "incomplete_instrument_count": 0,
        },
        "source_coverage": {"cninfo": len(instrument_ids)},
        "decisions": [_decision(iid) for iid in instrument_ids],
    }


def test_repository_files_line_limits_and_ast_import_hygiene():
    # Package-level lazy loading is checked in test_quote_core_repositories.
    from database.repositories import CorporateActionQuoteRepository as exported_repo

    from database.repositories.common import QuoteRepositoryBase

    assert exported_repo is CorporateActionQuoteRepository
    assert issubclass(exported_repo, QuoteRepositoryBase)

    for filename, max_lines in REPO_FILES.items():
        path = REPOS_DIR / filename
        assert path.exists(), f"Missing {path}"
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert len(lines) <= max_lines, f"{filename} has {len(lines)} lines > {max_lines}"

        tree = ast.parse(text, filename=filename)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for prefix in FORBIDDEN_IMPORT_PREFIXES:
                        assert alias.name != prefix and not alias.name.startswith(
                            f"{prefix}."
                        ), f"{filename} imports forbidden module {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                for prefix in FORBIDDEN_IMPORT_PREFIXES:
                    assert mod != prefix and not mod.startswith(
                        f"{prefix}."
                    ), f"{filename} imports from forbidden module {mod}"
            elif isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"{filename}:{node.lineno} has bare except:"
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert "/tmp" not in node.value and "/var/tmp" not in node.value, (
                    f"{filename}:{node.lineno} references temp path {node.value!r}"
                )


def test_facade_wires_all_five_sub_repositories():
    repo = CorporateActionQuoteRepository()
    assert isinstance(repo.factor_observation_repo, FactorObservationRepository)
    assert isinstance(
        repo.corporate_action_evidence_repo, CorporateActionEvidenceRepository
    )
    assert isinstance(
        repo.corporate_action_review_repo, CorporateActionReviewRepository
    )
    assert isinstance(repo.canonical_factor_repo, CanonicalFactorRepository)
    assert isinstance(
        repo.canonical_factor_promotion_repo, CanonicalFactorPromotionRepository
    )
    assert repo.corporate_action_review_repo._evidence_repo is (
        repo.corporate_action_evidence_repo
    )
    assert repo.canonical_factor_promotion_repo._canonical_repo is (
        repo.canonical_factor_repo
    )
    assert repo.canonical_factor_repo._promotion_repo is (
        repo.canonical_factor_promotion_repo
    )


@pytest.mark.asyncio
async def test_dual_async_pool_workload_isolation(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "pool_isolation.db")
    try:
        async with db_workload_context("api"):
            api_session = repo.get_async_session()
            sub_api_session = repo.canonical_factor_repo.get_async_session()
            assert api_session.bind is manager.api_async_engine
            assert sub_api_session.bind is manager.api_async_engine
            await api_session.close()
            await sub_api_session.close()

        async with db_workload_context("task"):
            task_session = repo.get_async_session()
            sub_task_session = repo.factor_observation_repo.get_async_session()
            assert task_session.bind is manager.task_async_engine
            assert sub_task_session.bind is manager.task_async_engine
            await task_session.close()
            await sub_task_session.close()

        explicit_api = repo.get_async_session(workload="api")
        explicit_task = repo.get_async_session(workload="task")
        assert explicit_api.bind is manager.api_async_engine
        assert explicit_task.bind is manager.task_async_engine
        await explicit_api.close()
        await explicit_task.close()
    finally:
        await manager.close_async()


@pytest.mark.asyncio
async def test_direct_legacy_retry_xdxr_and_tdx_methods(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "direct_methods.db")
    try:
        # Daily factor retry queue
        replaced = await repo.replace_corporate_action_daily_factor_retry_instruments(
            ["000002.SZ", "000001.SZ", "000001.SZ"],
            scope_instrument_ids=["000001.SZ", "000002.SZ"],
        )
        assert replaced["pending"] == 2
        retry_ids = await repo.get_corporate_action_daily_factor_retry_instrument_ids()
        assert sorted(retry_ids) == ["000001.SZ", "000002.SZ"]

        # Legacy adjustment factors
        saved = await repo.save_adjustment_factors(
            [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2025, 6, 11),
                    "factor": 1.05,
                    "cumulative_factor": 1.05,
                    "dividend": 0.5,
                    "source": "unit",
                }
            ]
        )
        assert saved == 1
        factors = await repo.get_adjustment_factors("000001.SZ")
        assert len(factors) == 1
        assert factors[0]["factor"] == pytest.approx(1.05)
        latest = await repo.get_latest_cumulative_factor("000001.SZ")
        assert latest == pytest.approx(1.05)

        # XDXR pre-close overrides
        overrides = await repo.get_xdxr_pre_close_overrides(
            "000001.SZ",
            [datetime(2025, 6, 11)],
        )
        assert date(2025, 6, 11) in overrides

        # TDX audit factors
        tdx_saved = await repo.save_tdx_audit_factors(
            [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2025, 6, 11),
                    "factor": 1.05,
                    "cumulative_factor": 1.05,
                    "source": "tdx",
                }
            ]
        )
        assert tdx_saved == 1
        tdx_page = await repo.get_tdx_audit_factors(
            instrument_id="000001.SZ",
            start_date=datetime(2025, 1, 1),
            end_date=datetime(2025, 12, 31),
        )
        assert tdx_page["total"] == 1
    finally:
        await manager.close_async()


@pytest.mark.asyncio
async def test_factor_observation_repository_roundtrip(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "observations.db")
    try:
        obs_stats = await repo.save_adjustment_factor_observations(
            [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2025, 6, 11),
                    "source": "cninfo",
                    "source_profile": "cninfo_event_derived_v1",
                    "provider_factor": 1.05,
                    "provider_cumulative_factor": 1.05,
                    "normalized_factor": 1.05,
                    "normalization_version": "official_event_formula_v1",
                    "quality_status": "valid",
                }
            ]
        )
        assert obs_stats["inserted"] == 1
        obs_page = await repo.get_adjustment_factor_observations(
            instrument_id="000001.SZ", source="cninfo"
        )
        assert obs_page["total"] == 1
        listed = await repo.list_adjustment_factor_observations(
            sources=["cninfo"],
            instrument_ids=["000001.SZ"],
            start_date=date(2025, 1, 1),
            end_date=date(2025, 12, 31),
        )
        assert len(listed) == 1

        ca_stats = await repo.save_corporate_action_observations(
            [
                {
                    "instrument_id": "000001.SZ",
                    "source": "cninfo",
                    "source_profile": "cninfo_official_v1",
                    "source_event_key": "evt-001",
                    "action_type": "dividend",
                    "ex_date": datetime(2025, 6, 11),
                    "cash_dividend_per_10": 5.0,
                }
            ]
        )
        assert ca_stats["inserted"] == 1
        ca_page = await repo.get_corporate_action_observations(
            instrument_id="000001.SZ",
            source="cninfo",
        )
        assert ca_page["total"] == 1
        assert ca_page["items"][0]["source_event_key"] == "evt-001"

        await repo.upsert_corporate_action_instrument_status(
            {
                "instrument_id": "000001.SZ",
                "source": "cninfo",
                "source_profile": "cninfo_official_v1",
                "requested_start_date": datetime(2025, 1, 1),
                "requested_end_date": datetime(2025, 12, 31),
                "coverage_status": "complete_with_events",
                "event_count": 1,
            }
        )
        status_page = await repo.get_corporate_action_instrument_status_page(
            source_profile="cninfo_official_v1",
            instrument_id="000001.SZ",
            limit=10,
        )
        assert status_page["total"] == 1

        quote_evidence = await repo.get_quote_evidence_for_event_dates(
            [("000001.SZ", date(2025, 6, 11))]
        )
        assert quote_evidence
    finally:
        await manager.close_async()


@pytest.mark.asyncio
async def test_evidence_and_review_repositories_cross_wiring(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "evidence_review.db")
    try:
        # Seed one observation
        await repo.save_corporate_action_observations(
            [
                {
                    "instrument_id": "000001.SZ",
                    "source": "cninfo",
                    "source_profile": "cninfo_official_v1",
                    "source_event_key": "evt-ev-1",
                    "event_type": "dividend",
                    "announcement_date": datetime(2025, 5, 20),
                    "ex_date": None,
                    "cash_dividend_per_10": 3.0,
                }
            ]
        )

        # Document bundle + LLM analysis + resolution state
        doc_res = await repo.save_corporate_action_document_bundle(
            artifact={
                "announcement_id": "ann-001",
                "source": "cninfo",
                "source_url": "https://example.invalid/ann-001.pdf",
                "archive_path": "archive/ann-001.pdf",
                "announcement_title": "2024 Annual Dividend Implementation",
                "content_hash": "a" * 64,
                "parser_version": "pdf_v1",
            },
            pages=[
                {
                    "page_number": 1,
                    "text": "Ex-date 2025-06-11.",
                    "text_hash": "b" * 64,
                }
            ],
        )
        assert doc_res["artifact_id"]
        bundle = await repo.get_corporate_action_document_bundle(
            announcement_id="ann-001",
            content_hash="a" * 64,
        )
        assert bundle["total"] == 1

        llm_res = await repo.save_corporate_action_llm_analysis(
            {
                "analysis_key": "llm-ev-1",
                "instrument_id": "000001.SZ",
                "source_event_key": "evt-ev-1",
                "input_hash": "c" * 64,
                "analysis_status": "resolved",
                "validation_status": "passed",
                "schema_version": "s1",
                "prompt_version": "p1",
                "parser_version": "pdf_v1",
            }
        )
        assert llm_res["analysis_id"]

        ev_stats = await repo.save_corporate_action_effective_date_evidence(
            [
                {
                    "instrument_id": "000001.SZ",
                    "source_event_key": "evt-ev-1",
                    "evidence_source": "cninfo_announcement",
                    "evidence_key": "evk-001",
                    "source_profile": "cninfo_official_v1",
                    "resolution_status": "resolved",
                    "effective_date": datetime(2025, 6, 11),
                    "date_basis": "ex_dividend_date",
                    "announcement_id": "ann-001",
                    "confidence": 0.95,
                }
            ]
        )
        assert ev_stats["inserted"] == 1
        ev_page = await repo.get_corporate_action_effective_date_evidence(
            instrument_id="000001.SZ",
            source_event_key="evt-ev-1",
        )
        assert ev_page["total"] == 1

        resolved = await repo.get_resolved_corporate_action_effective_dates(
            ["evt-ev-1"]
        )
        assert "evt-ev-1" in resolved

        # Review + resolved terms
        review_res = await repo.save_corporate_action_resolution_review(
            {
                "review_key": "rev-ev-1",
                "instrument_id": "000001.SZ",
                "source_event_key": "evt-ev-1",
                "analysis_id": llm_res["analysis_id"],
                "evidence_key": "evk-001",
                "decision": "resolved",
                "effective_date": datetime(2025, 6, 11),
                "date_basis": "ex_dividend_date",
                "reviewer": "unit",
            }
        )
        assert review_res["review_id"]
        reviews_page = await repo.get_corporate_action_resolution_reviews(
            source_event_key="evt-ev-1",
        )
        assert reviews_page["total"] == 1

        terms_res = await repo.save_corporate_action_resolved_terms(
            {
                "instrument_id": "000001.SZ",
                "source_event_key": "evt-ev-1",
                "analysis_id": llm_res["analysis_id"],
                "review_id": review_res["review_id"],
                "cash_dividend_per_share": 0.3,
                "currency": "CNY",
                "resolved_fields": ["cash_dividend_per_share"],
            }
        )
        assert terms_res["status"] in {"inserted", "updated"}
        terms = await repo.get_corporate_action_resolved_terms(["evt-ev-1"])
        assert "evt-ev-1" in terms
        terms_page = await repo.get_corporate_action_resolved_terms_page(
            instrument_id="000001.SZ",
            limit=10,
        )
        assert terms_page["total"] == 1

        # Cross-repo reset exercises review_repo -> evidence_repo
        dry_reset = await repo.reset_cninfo_corporate_action_resolution_data(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 12, 31),
            exchanges=["SZSE"],
            instrument_ids=["000001.SZ"],
            dry_run=True,
        )
        assert isinstance(dry_reset, dict)
    finally:
        await manager.close_async()


@pytest.mark.asyncio
async def test_canonical_official_reference_price_annotation(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "ref_price.db")
    try:
        with manager.get_session() as session:
            session.add_all(
                [
                    AdjustmentFactorCanonicalDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2021, 5, 31),
                        series_version="stable-v1",
                        factor=1.001325,
                        cumulative_factor=2.422950,
                        selected_source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        quality_status="governed_special",
                        evidence_count=3,
                    ),
                    AdjustmentFactorCanonicalDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2022, 12, 20),
                        series_version="stable-v1",
                        factor=1.10,
                        cumulative_factor=2.665245,
                        selected_source="tdx",
                        source_profile="tdx_event_derived_v1",
                        quality_status="reviewed_source_override",
                        evidence_count=1,
                    ),
                    AdjustmentFactorCanonicalDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2026, 12, 28),
                        series_version="stable-v1",
                        factor=1.251923,
                        cumulative_factor=3.033346,
                        selected_source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        quality_status="high",
                        evidence_count=3,
                    ),
                    AdjustmentFactorCanonicalDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2026, 12, 28),
                        series_version="stable-v1__staging__old",
                        factor=2.46,
                        cumulative_factor=5.960456,
                        selected_source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        quality_status="low",
                        evidence_count=1,
                    ),
                    AdjustmentFactorObservationDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2021, 5, 31),
                        source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        provider_factor=1.001325,
                        provider_cumulative_factor=2.422950,
                        normalized_factor=1.001325,
                        normalization_version="official_event_formula_v1",
                        quality_status="valid",
                        raw_payload_json=json.dumps(
                            {"factor_basis": "official_event_formula"}
                        ),
                    ),
                    AdjustmentFactorObservationDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2022, 12, 20),
                        source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        provider_factor=1.10,
                        provider_cumulative_factor=2.665245,
                        normalized_factor=1.10,
                        normalization_version="official_event_formula_v1",
                        quality_status="valid",
                        raw_payload_json=json.dumps(
                            {"factor_basis": "official_reference_price"}
                        ),
                    ),
                    AdjustmentFactorObservationDB(
                        instrument_id="000610.SZ",
                        ex_date=datetime(2026, 12, 28),
                        source="cninfo",
                        source_profile="cninfo_event_derived_v1",
                        provider_factor=1.251923,
                        provider_cumulative_factor=3.033346,
                        normalized_factor=1.251923,
                        normalization_version="official_event_formula_v1",
                        quality_status="valid",
                        raw_payload_json=json.dumps(
                            {"factor_basis": "official_reference_price", "pre_close": 6.51}
                        ),
                    ),
                ]
            )
            session.commit()

        rows = await repo.get_canonical_adjustment_factors("000610.SZ", "stable-v1")
        assert len(rows) == 3
        assert rows[0]["factor_basis"] == "standard"
        assert rows[0]["factor_basis_note"] is None
        assert rows[1]["source"] == "tdx"
        assert rows[1]["factor_basis"] == "standard"
        assert rows[1]["factor_basis_note"] is None
        assert rows[2]["factor_basis"] == "official_reference_price"
        assert "原股东" in rows[2]["factor_basis_note"]

        page = await repo.get_canonical_adjustment_factor_page(
            series_version="stable-v1",
            instrument_id="000610.SZ",
            limit=10,
        )
        assert page["total"] == 3
        assert page["items"][2]["factor_basis"] == "official_reference_price"

        stale_rows = await repo.get_canonical_adjustment_factors(
            "000610.SZ", "stable-v1__staging__old"
        )
        assert len(stale_rows) == 1
        assert stale_rows[0]["factor_basis"] == "standard"
        assert stale_rows[0]["factor_basis_note"] is None
    finally:
        await manager.close_async()


@pytest.mark.asyncio
async def test_canonical_promotion_subset_merge_and_decision_migration(tmp_path: Path):
    manager, repo = await _make_repo(tmp_path, "promotion_merge.db")
    try:
        target = "prod-v1"
        full_stage = "prod-v1__staging__full"
        sub_stage = "prod-v1__staging__sub"

        # Seed full staging candidate covering 000001.SZ and 000002.SZ
        await repo.replace_canonical_adjustment_factors(
            [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2025, 6, 11),
                    "factor": 1.05,
                    "cumulative_factor": 1.05,
                    "selected_source": "cninfo",
                    "source_profile": "cninfo_event_derived_v1",
                    "quality_status": "high",
                    "evidence_count": 1,
                },
                {
                    "instrument_id": "000002.SZ",
                    "ex_date": datetime(2025, 6, 12),
                    "factor": 1.02,
                    "cumulative_factor": 1.02,
                    "selected_source": "cninfo",
                    "source_profile": "cninfo_event_derived_v1",
                    "quality_status": "high",
                    "evidence_count": 1,
                },
            ],
            series_version=full_stage,
        )
        await repo.replace_adjustment_factor_instrument_statuses(
            [
                {
                    "instrument_id": "000001.SZ",
                    "source": "cninfo",
                    "coverage_status": "complete_with_events",
                    "event_count": 1,
                    "start_date": datetime(2020, 1, 1),
                    "end_date": datetime(2026, 12, 31),
                },
                {
                    "instrument_id": "000002.SZ",
                    "source": "cninfo",
                    "coverage_status": "complete_with_events",
                    "event_count": 1,
                    "start_date": datetime(2020, 1, 1),
                    "end_date": datetime(2026, 12, 31),
                },
            ],
            series_version=full_stage,
        )
        await repo.upsert_adjustment_factor_series_status(
            full_stage,
            _staged_report(full_stage, ["000001.SZ", "000002.SZ"], row_count=2),
        )

        # Full promotion & targeted subset merge using real canonical helpers
        inspection = await repo.inspect_canonical_adjustment_factor_candidate(
            staging_series_version=full_stage,
            target_series_version=target,
            require_full_market=True,
        )
        assert inspection["eligible"], inspection["errors"]

        promoted = await repo.promote_canonical_adjustment_factor_series(
            staging_series_version=full_stage,
            target_series_version=target,
        )
        assert promoted["canonical_rows"] == 2
        assert promoted["instrument_statuses"] == 2

        # Seed targeted subset staging update for 000001.SZ only
        await repo.replace_canonical_adjustment_factors(
            [
                {
                    "instrument_id": "000001.SZ",
                    "ex_date": datetime(2025, 6, 11),
                    "factor": 1.06,
                    "cumulative_factor": 1.06,
                    "selected_source": "cninfo",
                    "source_profile": "cninfo_event_derived_v1",
                    "quality_status": "high",
                    "evidence_count": 2,
                }
            ],
            series_version=sub_stage,
        )
        await repo.replace_adjustment_factor_instrument_statuses(
            [
                {
                    "instrument_id": "000001.SZ",
                    "source": "cninfo",
                    "coverage_status": "complete_with_events",
                    "event_count": 1,
                    "start_date": datetime(2020, 1, 1),
                    "end_date": datetime(2026, 12, 31),
                }
            ],
            series_version=sub_stage,
        )
        await repo.upsert_adjustment_factor_series_status(
            sub_stage,
            _staged_report(
                sub_stage,
                ["000001.SZ"],
                row_count=1,
                full_market=False,
            ),
        )

        merged = await repo.merge_canonical_adjustment_factor_subset(
            staging_series_version=sub_stage,
            target_series_version=target,
            expected_instrument_ids=["000001.SZ"],
        )
        assert merged["canonical_rows"] == 1
        assert merged["instrument_statuses"] == 1
        assert merged["target_row_count"] == 2
        assert merged["target_instrument_count"] == 2

        # Confirm 000001.SZ updated while 000002.SZ preserved intact
        rows_001 = await repo.get_canonical_adjustment_factors("000001.SZ", target)
        rows_002 = await repo.get_canonical_adjustment_factors("000002.SZ", target)
        assert [r["factor"] for r in rows_001] == [pytest.approx(1.06)]
        assert [r["factor"] for r in rows_002] == [pytest.approx(1.02)]

        # Exercise canonical_repo -> promotion_repo cross-call via migrate_adjustment_factor_series_decisions
        with manager.get_session() as session:
            session.add(
                AdjustmentFactorSeriesStatusDB(
                    series_version="legacy-v1",
                    status="promoted",
                    promotion_eligible=True,
                    report_json=json.dumps(
                        {
                            "status": "promoted",
                            "promotion_eligible": True,
                            "decisions": [_decision("000001.SZ")],
                        }
                    ),
                )
            )
            session.commit()

        migrated = await repo.migrate_adjustment_factor_series_decisions(
            series_versions=["legacy-v1"],
            dry_run=False,
            confirm=True,
        )
        assert migrated["status"] == "success"
        assert migrated["migrated_decisions"] == 1
        assert migrated["refreshed_summaries"] == 1
    finally:
        await manager.close_async()
