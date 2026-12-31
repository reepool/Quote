"""Offline equivalence and AST boundary tests for the 5 Stage 2C-W1-R3 narrow research repositories."""

from __future__ import annotations

import ast
import copy
from pathlib import Path

import pytest

from research.announcements.models import (
    AnnouncementQuery,
    AnnouncementRecord,
    AnnouncementScanResult,
    AnnouncementScope,
    ProviderCursor,
)
from research.official_shenwan_mapping import OfficialShenwanCodeMapping
from research.providers.base import (
    AnalystForecastSnapshot,
    CompanyProfileSnapshot,
    IndustryClassificationHistorySnapshot,
    IndustryIndexAnalysisSnapshot,
    IndustrySnapshot,
    IndustrySourceFileSnapshot,
    IndustryTaxonomySnapshot,
    OfficialIndustryClassificationSnapshot,
    ResearchReportSnapshot,
    RiskSnapshot,
    SentimentEventSnapshot,
    ShareholderSnapshot,
    TechnicalIndicatorLatestSnapshot,
)
from research.repositories.industry_mapping_repository import IndustryMappingRepository
from research.repositories.industry_repository import IndustryRepository
from research.repositories.ingestion_watermark_repository import IngestionWatermarkRepository
from research.repositories.research_core_repository import ResearchCoreRepository
from research.repositories.shareholder_repository import ShareholderRepository
from research.storage import IngestionRunRecord, ResearchStorageManager
from utils.config_manager import config_manager

REPO_ROOT = Path(__file__).resolve().parents[3]
REPO_FILES = [
    REPO_ROOT / "research" / "repositories" / "industry_repository.py",
    REPO_ROOT / "research" / "repositories" / "industry_mapping_repository.py",
    REPO_ROOT / "research" / "repositories" / "shareholder_repository.py",
    REPO_ROOT / "research" / "repositories" / "ingestion_watermark_repository.py",
    REPO_ROOT / "research" / "repositories" / "research_core_repository.py",
]
FORBIDDEN_IMPORT_PREFIXES = (
    "data_manager",
    "api",
    "scheduler",
    "main",
    "utils.task_manager",
    "scripts",
    "tests",
    "openspec",
)


@pytest.fixture(scope="module")
def storage(tmp_path_factory: pytest.TempPathFactory) -> ResearchStorageManager:
    tmp_path = tmp_path_factory.mktemp("repo_equiv")
    cfg = copy.deepcopy(config_manager.get_research_config())
    cfg.storage.db_path = str(tmp_path / "research.db")
    cfg.storage.financials_db_path = str(tmp_path / "financials.db")
    cfg.storage.valuation_db_path = str(tmp_path / "valuation.db")
    if hasattr(cfg.storage, "interests_db_path"):
        cfg.storage.interests_db_path = str(tmp_path / "interests.db")
    mgr = ResearchStorageManager(cfg)
    mgr.initialize()
    return mgr


def test_repository_ast_and_architecture_constraints() -> None:
    """Enforce <=1350 lines, zero forbidden imports, zero circular storage import, zero bare except, zero /tmp."""
    for path in REPO_FILES:
        assert path.exists(), f"missing repository file: {path}"
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert len(lines) <= 1350, f"{path.name} has {len(lines)} lines (>1350)"
        for lineno, line in enumerate(lines, 1):
            assert len(line) <= 127, f"{path.name}:{lineno} length {len(line)} > 127"

        tree = ast.parse(text, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for prefix in FORBIDDEN_IMPORT_PREFIXES:
                    assert node.module != prefix and not node.module.startswith(
                        prefix + "."
                    ), f"{path.name}:{node.lineno} forbidden import {node.module}"
                if node.module == "research.storage":
                    assert node.col_offset > 0, (
                        f"{path.name}:{node.lineno} top-level circular import research.storage"
                    )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for prefix in FORBIDDEN_IMPORT_PREFIXES:
                        assert alias.name != prefix and not alias.name.startswith(
                            prefix + "."
                        ), f"{path.name}:{node.lineno} forbidden import {alias.name}"
                    if alias.name == "research.storage":
                        assert node.col_offset > 0, (
                            f"{path.name}:{node.lineno} top-level circular import research.storage"
                        )
            elif isinstance(node, ast.ExceptHandler) and node.type is None:
                pytest.fail(f"{path.name}:{node.lineno} bare except found")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert "/tmp" not in node.value, (
                    f"{path.name}:{node.lineno} references /tmp"
                )


def test_industry_repository_equivalence(storage: ResearchStorageManager) -> None:
    repo = IndustryRepository(storage)
    assert isinstance(repo.mapping, IndustryMappingRepository)
    assert repo.mapping.storage is storage

    tax = IndustryTaxonomySnapshot(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        industry_code="801010",
        industry_name="农林牧渔",
        industry_level=1,
        parent_code=None,
        source_classification="SW",
        sw_index_code="801010.SI",
        source="shenwan",
        source_mode="official",
    )
    t_stats = repo.upsert_industry_taxonomy(tax, return_stats=True)
    assert t_stats is not None and t_stats["inserted"] == 1
    assert repo.upsert_industry_taxonomy(tax, return_stats=True)["unchanged"] == 1

    tax_list = repo.list_industry_taxonomy(taxonomy_system="shenwan", taxonomy_version="2021")
    assert len(tax_list) == 1 and tax_list[0].industry_code == "801010"
    assert repo.count_industry_taxonomy_records(taxonomy_system="shenwan", taxonomy_version="2021") == 1
    assert len(repo.list_industry_taxonomy_records(taxonomy_system="shenwan", taxonomy_version="2021")) == 1

    mem = IndustrySnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        industry_code="801010",
        industry_name="农林牧渔",
        industry_level=1,
        effective_date="2024-01-01",
        sw_l1_code="801010",
        sw_l1_name="农林牧渔",
        source="shenwan",
        source_mode="official",
    )
    m_stats = repo.upsert_industry_membership(mem, return_stats=True)
    assert m_stats is not None and m_stats["inserted"] == 1
    assert repo.upsert_industry_membership(mem, return_stats=True)["unchanged"] == 1

    assert repo.get_industry_membership("600000.SH") == storage.get_industry_membership("600000.SH")
    assert repo.summarize_industry_memberships(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.summarize_industry_memberships(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert repo.count_industry_memberships_by_exchange(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.count_industry_memberships_by_exchange(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert repo.list_industry_membership_instrument_ids(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == ["600000.SH"]
    assert repo.resolve_industry_taxonomy_l1_name(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        industry_code="801010",
    ) == "农林牧渔"

    src_id = repo.upsert_industry_source_file(
        IndustrySourceFileSnapshot(
            source="shenwan",
            source_mode="official",
            artifact_kind="sw_class",
            url="https://example.invalid/sw.xls",
            parser_version="v1",
            status="downloaded",
            row_count=10,
        )
    )
    assert src_id > 0
    latest_sf = repo.get_latest_industry_source_file(
        source="shenwan",
        source_mode="official",
        artifact_kind="sw_class",
    )
    assert latest_sf is not None and latest_sf["id"] == src_id
    assert len(
        repo.get_latest_industry_source_files(
            source="shenwan",
            source_mode="official",
            artifact_kinds=["sw_class"],
        )
    ) >= 1

    repo.replace_industry_classification_history(
        [
            IndustryClassificationHistorySnapshot(
                instrument_id="600000.SH",
                symbol="600000",
                exchange="SH",
                taxonomy_system="shenwan",
                taxonomy_version="2021",
                official_industry_code="801010",
                official_start_date="2023-01-01",
                source_file_id=src_id,
                row_hash="hist-hash-1",
                source="shenwan",
                source_mode="official",
            )
        ],
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert repo.summarize_industry_classification_history(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.summarize_industry_classification_history(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert len(repo.list_latest_industry_classification_history(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )) == 1
    assert repo.list_industry_memberships_as_of(
        "2024-06-01",
        taxonomy_system="shenwan",
    ) == storage.list_industry_memberships_as_of(
        "2024-06-01",
        taxonomy_system="shenwan",
    )
    assert repo.delete_industry_memberships(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        instrument_ids=["600000.SH"],
    ) == 1
    assert repo.get_industry_membership("600000.SH") is None


def test_industry_mapping_repository_equivalence(storage: ResearchStorageManager) -> None:
    repo = IndustryMappingRepository(storage)

    official = OfficialIndustryClassificationSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        official_industry_code="110101",
        official_start_date="2022-01-01",
        mapped_industry_code="801010",
        mapped_industry_name="农林牧渔",
        mapped_industry_level=1,
        mapping_status="mapped",
        mapping_confidence=1.0,
        source="shenwan_official",
        source_mode="official",
    )
    repo.upsert_official_industry_classification(official)
    assert repo.get_official_industry_classification("600000.SH") == (
        storage.get_official_industry_classification("600000.SH")
    )
    assert repo.summarize_official_industry_classifications(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.summarize_official_industry_classifications(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )

    mapping = OfficialShenwanCodeMapping(
        official_industry_code="110101",
        best_taxonomy_industry_code="801010",
        taxonomy_industry_code="801010",
        overlap_count=10,
        official_symbol_count=10,
        taxonomy_symbol_count=10,
        precision=1.0,
        recall=1.0,
        confidence=1.0,
        mapping_source="official",
    )
    repo.replace_official_industry_code_mappings(
        [mapping],
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        source="shenwan",
        source_mode="official",
    )
    assert repo.count_official_industry_code_mappings(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == 1
    got_map = repo.get_official_industry_code_mapping(
        "110101",
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert got_map is not None and got_map["mapped_industry_code"] == "801010"
    assert repo.summarize_official_industry_code_mappings(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.summarize_official_industry_code_mappings(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert repo.get_latest_official_industry_code_mapping_cache_info(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.get_latest_official_industry_code_mapping_cache_info(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )

    repo.replace_industry_component_sets(
        {"801010": {"600000"}},
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        source="shenwan",
        source_mode="official",
    )
    assert repo.count_industry_component_sets(taxonomy_system="shenwan", taxonomy_version="2021") == 1
    assert repo.get_industry_component_sets(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.get_industry_component_sets(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert len(repo.list_industry_component_set_records(taxonomy_system="shenwan", taxonomy_version="2021")) == 1
    assert repo.get_latest_industry_component_set_cache_info(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.get_latest_industry_component_set_cache_info(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )

    idx_snap = IndustryIndexAnalysisSnapshot(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
        sw_index_code="801010.SI",
        sw_index_name="农林牧渔",
        trade_date="2024-12-20",
        close_index=2500.5,
        pe=18.2,
        pb=2.1,
        source="shenwan",
        source_mode="official",
    )
    repo.upsert_industry_index_analysis(idx_snap)
    assert repo.count_industry_index_analysis_daily(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == 1
    assert repo.get_latest_industry_index_analysis(
        sw_index_code="801010.SI",
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.get_latest_industry_index_analysis(
        sw_index_code="801010.SI",
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )
    assert repo.summarize_industry_index_analysis_daily(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    ) == storage.summarize_industry_index_analysis_daily(
        taxonomy_system="shenwan",
        taxonomy_version="2021",
    )


def test_shareholder_repository_equivalence(storage: ResearchStorageManager) -> None:
    repo = ShareholderRepository(storage)
    snap = ShareholderSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        coverage_status="complete",
        holder_count=12345,
        holder_count_report_date="2024-09-30",
        top_holders_report_date="2024-09-30",
        top_holders_count=10,
        top_holders_total_ratio=65.4,
        control_owner_name="上海国资委",
        control_owner_ratio=29.5,
        source="eastmoney",
        source_mode="public",
        snapshot_json={"holders": [{"name": "Holder A", "ratio": 29.5}]},
    )
    stats = repo.upsert_shareholder_snapshot(snap, return_stats=True)
    assert stats is not None and stats["inserted"] == 1
    assert repo.upsert_shareholder_snapshot(snap, return_stats=True)["unchanged"] == 1
    assert repo.get_shareholder_snapshot("600000.SH") == storage.get_shareholder_snapshot("600000.SH")
    assert repo.get_shareholder_snapshots(["600000.SH"]) == storage.get_shareholder_snapshots(["600000.SH"])
    assert repo.summarize_shareholder_snapshots() == storage.summarize_shareholder_snapshots()
    assert repo.summarize_shareholder_snapshots_by_exchanges(["SH"]) == (
        storage.summarize_shareholder_snapshots_by_exchanges(["SH"])
    )
    assert repo.count_shareholder_snapshots_by_exchange() == {"SH": 1}

    written = repo.upsert_shareholder_control_changes(
        [
            {
                "instrument_id": "600000.SH",
                "symbol": "600000",
                "exchange": "SH",
                "change_date": "2024-06-15",
                "actual_controller_name": "上海国资委",
                "direct_controller_name": "上海国资委",
                "control_type": "actual_controller",
                "source": "cninfo",
                "source_mode": "public",
            }
        ]
    )
    assert written == 1
    assert repo.list_shareholder_control_changes("600000.SH") == storage.list_shareholder_control_changes("600000.SH")
    assert repo.get_shareholder_profile_projection(
        "600000.SH",
        knowledge_cutoff="2025-12-31",
    ) == storage.get_shareholder_profile_projection(
        "600000.SH",
        knowledge_cutoff="2025-12-31",
    )

    repo.upsert_shareholder_change_manifest(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        content_hash="c-hash",
        top_holders_hash="t-hash",
        holder_count_hash="h-hash",
        ownership_hash="o-hash",
        latest_report_date="2024-09-30",
        coverage_scope=["holders"],
        status="pending_recheck",
        pending_recheck_until="2099-01-01T00:00:00+08:00",
        reasons=["new_report"],
        metadata={"k": "v"},
    )
    assert repo.get_shareholder_change_manifest("600000.SH") == storage.get_shareholder_change_manifest("600000.SH")
    assert repo.get_shareholder_change_manifests(["600000.SH"]) == (
        storage.get_shareholder_change_manifests(["600000.SH"])
    )
    assert len(repo.list_pending_shareholder_rechecks()) == 1


def test_ingestion_watermark_repository_equivalence(storage: ResearchStorageManager) -> None:
    repo = IngestionWatermarkRepository(storage)
    assert repo._is_financial_domain("financial_facts") is True
    assert repo._is_financial_domain("industry") is False
    assert repo._is_valuation_domain("valuation_history") is True
    assert repo._is_valuation_domain("industry") is False

    run_id = repo.start_ingestion_run(domain="industry", job_name="sync_ind", market="CN", source="sw")
    assert run_id > 0
    rec = repo.finish_ingestion_run(run_id, status="success", rows_written=12, metadata={"ok": True})
    assert isinstance(rec, IngestionRunRecord)
    assert rec.run_id == run_id and rec.status == "success"
    latest = repo.get_latest_successful_ingestion_run(domain="industry", job_name="sync_ind", market="CN")
    assert latest == storage.get_latest_successful_ingestion_run(domain="industry", job_name="sync_ind", market="CN")

    fin_run_id = repo.start_ingestion_run(domain="financial_facts", job_name="sync_fin", market="CN")
    repo.finish_ingestion_run(fin_run_id, status="success", rows_written=5)
    assert repo.get_latest_successful_ingestion_run(domain="financial_facts", job_name="sync_fin") is not None

    stale_id = repo.start_ingestion_run(domain="industry", job_name="sync_stale")
    recovered = repo.finalize_stale_ingestion_runs(
        domain="industry",
        job_names=["sync_stale"],
        stale_before="2099-01-01T00:00:00+08:00",
    )
    assert any(r["run_id"] == stale_id for r in recovered)

    raw_id = repo.store_raw_payload(
        domain="industry",
        instrument_id="600000.SH",
        source="sw",
        source_mode="official",
        payload={"a": 1},
        payload_hash="hash-1",
        ingestion_run_id=run_id,
    )
    assert raw_id > 0

    scope = AnnouncementScope(exchange="SH", market="CN", instrument_id="600000.SH", symbol="600000")
    query = AnnouncementQuery(purpose_key="corporate_action", scope=scope, source="cninfo")
    record = AnnouncementRecord(
        source="cninfo",
        source_announcement_id="ann-1",
        announcement_key="cninfo:ann-1",
        title="2024年年度报告",
        published_at="2025-03-20T00:00:00+08:00",
        exchange="SH",
        market="CN",
        symbols=["600000"],
    )
    scan_result = AnnouncementScanResult(
        source="cninfo",
        query=query,
        status="ok",
        records=[record],
        pages_scanned=1,
        requests_made=1,
        announcements_seen=1,
        max_published_at="2025-03-20T00:00:00+08:00",
        provider_cursor=ProviderCursor(kind="time", value="2025-03-20"),
        is_complete=True,
    )
    repo.upsert_announcement_scan_state(scan_result=scan_result)
    state = repo.get_announcement_scan_state(
        purpose_key="corporate_action",
        source="cninfo",
        scope_key=scope.scope_key,
    )
    assert state == storage.get_announcement_scan_state(
        purpose_key="corporate_action",
        source="cninfo",
        scope_key=scope.scope_key,
    )
    repo.store_announcement_audit(
        purpose_key="corporate_action",
        record=record,
        instrument_id="600000.SH",
        symbol="600000",
        ingestion_run_id=run_id,
        scope_key=scope.scope_key,
    )
    assert len(repo.list_announcement_audit(purpose_key="corporate_action", source="cninfo")) == 1

    with storage.financial_database_scope():
        repo.upsert_financial_disclosure_event_state(
            instrument_id="600000.SH",
            report_period="2024-12-31",
            announcement_id="ann-1",
            symbol="600000",
            exchange="SH",
            status="pending",
            classification="annual_report",
            title="2024年年度报告",
            announcement_time="2025-03-20T00:00:00+08:00",
        )
        assert len(repo.list_financial_disclosure_event_states()) == 1
        assert repo.delete_financial_disclosure_event_state(
            instrument_id="600000.SH",
            report_period="2024-12-31",
            announcement_id="ann-1",
        ) == 1


def test_research_core_repository_equivalence(storage: ResearchStorageManager) -> None:
    repo = ResearchCoreRepository(storage)
    profile = CompanyProfileSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        company_name="浦发银行",
        short_name="浦发银行",
        exchange="SH",
        legal_name="Should Be Filtered Without Authority",
        legal_name_authority="untrusted_provider_label",
        market="CN",
        source="eastmoney",
        source_mode="public",
    )
    repo.upsert_company_profile(profile)
    got_profile = repo.get_company_profile("600000.SH")
    assert got_profile == storage.get_company_profile("600000.SH")
    assert got_profile["profile"]["legal_name"] is None
    assert repo.get_reconciliation_profile_inputs("600000.SH") == (
        storage.get_reconciliation_profile_inputs("600000.SH")
    )

    af = AnalystForecastSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        as_of_date="2024-12-20",
        rating_summary="买入",
        report_count=5,
        institution_count=4,
        eps_fy1=1.8,
        source="eastmoney",
        source_mode="public",
    )
    repo.upsert_analyst_forecast(af)
    assert repo.get_latest_analyst_forecast("600000.SH") == storage.get_latest_analyst_forecast("600000.SH")
    assert repo.summarize_analyst_forecasts() == storage.summarize_analyst_forecasts()
    assert repo.count_analyst_forecasts_by_exchange() == {"SH": 1}

    rr = ResearchReportSnapshot(
        report_id="rep-1",
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        publish_date="2024-12-19",
        report_title="浦发银行深度研究",
        institution_name="XX证券",
        rating="买入",
        source="eastmoney",
        source_mode="public",
    )
    repo.upsert_research_report(rr)
    assert repo.list_research_reports("600000.SH") == storage.list_research_reports("600000.SH")
    assert repo.summarize_research_reports() == storage.summarize_research_reports()
    assert repo.count_research_reports_by_exchange() == {"SH": 1}

    se = SentimentEventSnapshot(
        event_id="evt-1",
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        event_date="2024-12-18",
        event_type="news",
        title="中性事件",
        sentiment_score=0.1,
        source="eastmoney",
        source_mode="public",
    )
    repo.upsert_sentiment_event(se)
    assert repo.list_sentiment_events("600000.SH") == storage.list_sentiment_events("600000.SH")
    assert repo.summarize_sentiment_events() == storage.summarize_sentiment_events()
    assert repo.count_sentiment_events_by_exchange() == {"SH": 1}
    assert repo.get_sentiment_event_count("600000.SH") == 1

    rs = RiskSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        as_of_date="2024-12-20",
        volatility_20d=0.2,
        risk_score=35.0,
        risk_level="low",
        source="local",
        source_mode="derived",
    )
    assert repo.upsert_risk_snapshot(rs, return_stats=True)["inserted"] == 1
    assert repo.get_latest_risk_snapshot("600000.SH") == storage.get_latest_risk_snapshot("600000.SH")

    ti = TechnicalIndicatorLatestSnapshot(
        instrument_id="600000.SH",
        symbol="600000",
        exchange="SH",
        period="1d",
        as_of_date="2024-12-20",
        adjustment="qfq",
        applied_adjustment="qfq",
        signal="bullish",
        trend_score=0.75,
        close_price=10.5,
        source="local",
        source_mode="derived",
    )
    assert repo.upsert_technical_indicator_latest(ti, return_stats=True)["inserted"] == 1
    assert repo.get_latest_technical_indicator_snapshot("600000.SH") == (
        storage.get_latest_technical_indicator_snapshot("600000.SH")
    )
    assert repo.summarize_technical_indicator_latest() == storage.summarize_technical_indicator_latest()
    assert repo.count_technical_indicator_latest_by_exchange() == {"SH": 1}
