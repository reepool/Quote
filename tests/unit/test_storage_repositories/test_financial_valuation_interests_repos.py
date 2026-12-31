"""Equivalence and architecture-constraint tests for Financial, Valuation, and Interests repos."""

from __future__ import annotations

import ast
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Generator

import pytest

from research.financial_source_field_mapping import FinancialSourceFieldMapping
from research.providers.base import (
    FinancialFactsSnapshot,
    FinancialIndicatorSnapshot,
    FinancialNumericFactSnapshot,
    FinancialSourceFileManifest,
    FinancialStatementBundle,
    FinancialStatementRawSnapshot,
    FinancialSummarySnapshot,
    ValuationHistorySnapshot,
    ValuationInputSnapshot,
)
from research.repositories.financial_read_repository import (
    FinancialReadRepository,
    FinancialStatementStorageRepository,
    _FINANCIAL_MAPPING_REGISTRY_CACHE,
)
from research.repositories.financial_tier_repository import FinancialTierRepository
from research.repositories.financial_write_repository import FinancialWriteRepository
from research.repositories.interests_repository import InterestsRepository
from research.repositories.valuation_payload_codec import (
    VALUATION_HISTORY_DETAILS_COMPACT_VERSION,
    compact_valuation_history_details_payload,
    expand_valuation_history_details_payload,
    valuation_history_details_json,
)
from research.repositories.valuation_repository import ValuationRepository
from research.storage import ResearchStorageManager
from utils.config_manager import ResearchConfig

REPO_ROOT = Path(__file__).resolve().parents[3]
PROD_FILES = {
    "research/repositories/financial_write_repository.py": 1350,
    "research/repositories/financial_read_repository.py": 1350,
    "research/repositories/financial_tier_repository.py": 1350,
    "research/repositories/valuation_repository.py": 1250,
    "research/repositories/valuation_payload_codec.py": 1350,
    "research/repositories/interests_repository.py": 500,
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
    "research.storage",
)


def _make_storage(base_dir: Path, *, separate: bool = True) -> ResearchStorageManager:
    cfg = ResearchConfig()
    cfg.storage.db_path = str(base_dir / "research.db")
    if separate:
        cfg.storage.financials_db_path = str(base_dir / "financials.db")
        cfg.storage.valuation_db_path = str(base_dir / "valuation.db")
        cfg.storage.interests_db_path = str(base_dir / "interests.db")
    else:
        cfg.storage.financials_db_path = str(base_dir / "research.db")
        cfg.storage.valuation_db_path = str(base_dir / "research.db")
        cfg.storage.interests_db_path = str(base_dir / "research.db")
    cfg.storage.attach_quotes_db = False
    cfg.modules.setdefault("change_watermark", {"enabled": True})
    storage = ResearchStorageManager(cfg)
    storage.initialize()
    return storage


def _strip_volatile(obj: Any) -> Any:
    volatile = {"created_at", "updated_at", "data_as_of", "latest_updated_at", "latest_data_as_of", "compared_at"}
    if isinstance(obj, dict):
        return {k: _strip_volatile(v) for k, v in obj.items() if k not in volatile}
    if isinstance(obj, list):
        return [_strip_volatile(item) for item in obj]
    return obj


def _make_sample_financial_objects():
    summary = FinancialSummarySnapshot(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SH",
        report_date="2025-12-31",
        pub_date="2026-04-01",
        fiscal_year=2025,
        fiscal_quarter=4,
        roe=0.30,
        gross_margin=0.91,
        net_margin=0.52,
        current_ratio=4.2,
        quick_ratio=3.5,
        liability_to_asset=0.18,
        yoy_asset=0.10,
        yoy_equity=0.12,
        yoy_net_profit=0.15,
        cfo_to_revenue=0.50,
        cfo_to_net_profit=0.95,
        asset_turnover=0.60,
        eps=68.5,
        source="ths",
        source_mode="direct",
        summary_json={"note": "annual", "k": 1},
    )
    raw = FinancialStatementRawSnapshot(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SH",
        statement_type="income_statement",
        report_period="2025-12-31",
        publish_date="2026-04-01",
        fiscal_year=2025,
        fiscal_quarter=4,
        source="cninfo",
        source_mode="direct",
        statement_json={"revenue": 1000.0, "nested": {"a": 1}},
    )
    facts_ok = FinancialFactsSnapshot(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SH",
        report_period="2025-12-31",
        report_type="annual",
        statement_family="core",
        data_available_date="2026-04-01",
        source_file_id="sf-001",
        filing_id="filing-001",
        publish_date="2026-04-01",
        fiscal_year=2025,
        fiscal_quarter=4,
        revenue=1000.0,
        gross_profit=900.0,
        operating_profit=700.0,
        pre_tax_profit=700.0,
        net_income=520.0,
        operating_cf=500.0,
        total_cf=200.0,
        total_assets=2000.0,
        total_liabilities=400.0,
        equity=1500.0,
        equity_total=1600.0,
        minority_equity=100.0,
        current_assets=1200.0,
        current_liabilities=300.0,
        inventory=200.0,
        receivables=100.0,
        fixed_assets=500.0,
        intangible_assets=50.0,
        shares_outstanding=1256197800.0,
        source="cninfo",
        source_mode="direct",
        facts_json={"src": "annual"},
        lineage_json={"mapping_version": "v6", "core_fact_warnings": []},
    )
    indicators = FinancialIndicatorSnapshot(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SH",
        report_period="2025-12-31",
        publish_date="2026-04-01",
        fiscal_year=2025,
        fiscal_quarter=4,
        gross_margin=0.90,
        operating_margin=0.70,
        net_margin=0.52,
        roe=0.32,
        roa=0.26,
        current_ratio=4.0,
        quick_ratio=3.33,
        asset_liability_ratio=0.20,
        revenue_per_share=10.0,
        operating_cf_to_revenue=0.50,
        operating_cf_to_net_income=0.96,
        book_value_per_share=15.0,
        source="cninfo",
        source_mode="derived",
        indicators_json={"computed": True},
    )
    bundle = FinancialStatementBundle(
        instrument_id="600519.SH",
        symbol="600519",
        exchange="SH",
        report_period="2025-12-31",
        publish_date="2026-04-01",
        fiscal_year=2025,
        fiscal_quarter=4,
        source="cninfo",
        source_mode="direct",
        raw_statements=[raw],
        facts=facts_ok,
        indicators=indicators,
    )
    manifest = FinancialSourceFileManifest(
        source="cninfo",
        exchange="SH",
        report_period="2025-12-31",
        parser_version="p1",
        source_mode="direct",
        instrument_id="600519.SH",
        symbol="600519",
        report_type="annual",
        filing_id="filing-001",
        source_url="https://example.invalid/r.pdf",
        content_hash="abc123",
        content_length=1024,
        published_at="2026-04-01T00:00:00",
        downloaded_at="2026-04-02T00:00:00",
        status="parsed",
        parser_diagnostics={"ok": True},
        metadata_json={"pages": 100},
    )
    mapping = FinancialSourceFieldMapping(
        canonical_fact="revenue",
        statement_family="income_statement",
        profile="nonbank",
        sina_field="营业收入",
        ths_metric="operating_income",
        relationship="exact_equivalent",
        source_unit="CNY",
        canonical_unit="CNY",
        value_type="period_reported_value",
        approved_for_core=True,
        mapping_version="v_test",
        semantic="operating_revenue",
    )
    numeric_facts = [
        FinancialNumericFactSnapshot(
            source_file_id="sf-001",
            instrument_id="600519.SH",
            symbol="600519",
            exchange="SH",
            report_period="2025-12-31",
            report_type="annual",
            statement_family="income_statement",
            fact_name="营业收入",
            canonical_fact_name="revenue",
            fact_value=1000.0,
            unit="CNY",
            context_id="ctx-1",
            source="cninfo",
            parser_version="p1",
            dimensions_json={"dim": "consolidated"},
            raw_fact_json={
                "local_core_mapping": {
                    "approved_for_core": True,
                    "mapping_version": "v_test",
                    "profiles": ["nonbank"],
                }
            },
        ),
        FinancialNumericFactSnapshot(
            source_file_id="sf-001",
            instrument_id="600519.SH",
            symbol="600519",
            exchange="SH",
            report_period="2025-12-31",
            report_type="annual",
            statement_family="balance_sheet",
            fact_name="所有者权益合计",
            canonical_fact_name="equity_total",
            fact_value=1600.0,
            unit="CNY",
            context_id="ctx-2",
            source="cninfo",
            parser_version="p1",
            raw_fact_json={},
        ),
        FinancialNumericFactSnapshot(
            source_file_id="sf-001",
            instrument_id="600519.SH",
            symbol="600519",
            exchange="SH",
            report_period="2025-12-31",
            report_type="annual",
            statement_family="balance_sheet",
            fact_name="少数股东权益",
            canonical_fact_name="minority_equity",
            fact_value=100.0,
            unit="CNY",
            context_id="ctx-3",
            source="cninfo",
            parser_version="p1",
            raw_fact_json={},
        ),
    ]
    return summary, bundle, manifest, mapping, numeric_facts


def _make_sample_valuation_details() -> dict[str, Any]:
    return {
        "valuation_scope": "total",
        "report_period": "2025-12-31",
        "latest_financial_report_period": "2025-12-31",
        "latest_financial_available_date": "2026-04-01",
        "shares_outstanding": 1256197800.0,
        "revenue": 1000.0,
        "net_income": 520.0,
        "equity": 1500.0,
        "valuation_input": {
            "source": "ths",
            "source_mode": "direct",
            "input_kind": "market_cap",
            "as_of_date": "2026-04-10",
            "data_as_of": "2026-04-10",
            "unit": "CNY",
            "market_cap": 20000.0,
        },
        "metrics": {
            "pe_ttm": {
                "value": 38.46,
                "numerator": 20000.0,
                "denominator": 520.0,
                "denominator_fact": "net_income",
                "report_periods": ["2025-12-31"],
                "availability_dates": ["2026-04-01"],
                "calc_method": "ttm",
                "status": "available",
            },
            "pb_mrq": {
                "value": 13.33,
                "numerator": 20000.0,
                "denominator": 1500.0,
                "denominator_fact": "equity",
                "report_periods": ["2025-12-31"],
                "availability_dates": ["2026-04-01"],
                "calc_method": "mrq",
                "status": "available",
            },
        },
    }


def test_architecture_constraints_ast():
    for rel_path, max_lines in PROD_FILES.items():
        path = REPO_ROOT / rel_path
        assert path.exists(), f"missing {rel_path}"
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert len(lines) <= max_lines, f"{rel_path} has {len(lines)} lines > {max_lines}"
        assert "/tmp" not in text, f"{rel_path} references /tmp"
        assert "journal_mode=WAL" not in text, f"{rel_path} executes WAL pragma"
        tree = ast.parse(text, filename=rel_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"{rel_path} has bare except at line {node.lineno}"
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in FORBIDDEN_IMPORT_PREFIXES:
                        assert alias.name != forbidden and not alias.name.startswith(f"{forbidden}."), (
                            f"{rel_path} imports forbidden module {alias.name}"
                        )
            elif isinstance(node, ast.ImportFrom) and node.module:
                for forbidden in FORBIDDEN_IMPORT_PREFIXES:
                    assert node.module != forbidden and not node.module.startswith(f"{forbidden}."), (
                        f"{rel_path} imports from forbidden module {node.module}"
                    )


def test_financial_repositories_equivalence_and_isolation(tmp_path: Path, caplog):
    _FINANCIAL_MAPPING_REGISTRY_CACHE.clear()
    ref_storage = _make_storage(tmp_path / "ref", separate=True)
    new_storage = _make_storage(tmp_path / "new", separate=True)
    writer = FinancialWriteRepository(new_storage)
    reader = FinancialReadRepository(new_storage)
    tier_repo = FinancialTierRepository(new_storage)
    facade = FinancialStatementStorageRepository(new_storage)

    summary, bundle, manifest, mapping, numeric_facts = _make_sample_financial_objects()
    audit = {
        "audit_id": "aud-1",
        "mapping_version": "v_test",
        "profile": "nonbank",
        "instrument_id": "600519.SH",
        "report_period": "2025-12-31",
        "status": "passed",
        "summary": {"matched": 1},
    }
    comp_records = [
        {
            "instrument_id": "600519.SH",
            "report_period": "2025-12-31",
            "canonical_fact": "revenue",
            "record_kind": "diff",
            "official_source": "cninfo",
            "official_value": 1000.0,
            "fallback_source": "akshare",
            "fallback_value": 1000.0,
            "relative_diff": 0.0,
            "detail_json": {"ok": True},
        }
    ]

    # Reference writes via ResearchStorageManager
    with ref_storage.financial_database_scope():
        ref_storage.upsert_financial_summary(summary)
        ref_storage.upsert_financial_statement_bundle(bundle)
        ref_sf_id = ref_storage.upsert_financial_source_file_manifest(manifest)
        ref_storage.upsert_financial_source_field_mappings([mapping])
        ref_aud_id = ref_storage.upsert_financial_mapping_audit_result(audit)
        ref_storage.upsert_financial_numeric_facts(numeric_facts, tier="hot")
        ref_replace = ref_storage.replace_financial_numeric_facts_for_source_file(
            "sf-001", numeric_facts[:2], tier="hot", parser_version="p1"
        )
        ref_storage.upsert_financial_numeric_facts(numeric_facts[2:], tier="hot")
        ref_stats_unchanged = ref_storage.upsert_financial_facts(bundle.facts, return_stats=True)
    ref_storage.clear_financial_source_fact_comparison_results()
    ref_inserted = ref_storage.insert_financial_source_fact_comparison_records(comp_records, run_id=1)

    # New repository writes WITHOUT manual scope wrapping
    writer.upsert_financial_summary(summary)
    writer.upsert_financial_statement_bundle(bundle)
    new_sf_id = writer.upsert_financial_source_file_manifest(manifest)
    writer.upsert_financial_source_field_mappings([mapping])
    new_aud_id = writer.upsert_financial_mapping_audit_result(audit)
    writer.upsert_financial_numeric_facts(numeric_facts, tier="hot")
    new_replace = writer.replace_financial_numeric_facts_for_source_file(
        "sf-001", numeric_facts[:2], tier="hot", parser_version="p1"
    )
    writer.upsert_financial_numeric_facts(numeric_facts[2:], tier="hot")
    new_stats_unchanged = writer.upsert_financial_facts(bundle.facts, return_stats=True)
    writer.clear_financial_source_fact_comparison_results()
    new_inserted = writer.insert_financial_source_fact_comparison_records(comp_records, run_id=1)

    assert new_sf_id == ref_sf_id
    assert new_aud_id == ref_aud_id
    assert new_replace == ref_replace == {"deleted": 1, "inserted": 2}
    assert new_stats_unchanged == ref_stats_unchanged
    assert new_inserted == ref_inserted == 1

    # Balance identity warning
    bad_facts = FinancialFactsSnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        report_period="2024-12-31", total_assets=1000.0,
        total_liabilities=200.0, equity_total=500.0,
    )
    with caplog.at_level("WARNING"):
        writer._warn_balance_identity_mismatch(bad_facts)
    assert "balance identity mismatch" in caplog.text

    # Compare reads
    with ref_storage.financial_database_scope():
        ref_summary = ref_storage.get_financial_summary("600519.SH")
        ref_bundle = ref_storage.get_financial_statement_bundle("600519.SH")
        ref_bundles = ref_storage.get_financial_statement_bundles("600519.SH")
        ref_manifests = ref_storage.get_financial_source_file_manifests(
            instrument_id="600519.SH", report_types=("annual",), statuses=("parsed",),
            published_before="2026-04-05",
        )
        ref_mappings = ref_storage.get_financial_source_field_mappings(
            profile="nonbank", approved_for_core=True, mapping_version="v_test"
        )
        ref_audits = ref_storage.get_financial_mapping_audit_results(
            profile="nonbank", mapping_version="v_test"
        )
        ref_numeric = ref_storage.get_financial_numeric_facts("600519.SH", include_history=True)
        ref_has_src = ref_storage._has_financial_numeric_fact_source(
            "600519.SH", report_period="2025-12-31", checked_canonical_facts=["revenue"],
            is_official=lambda m: m.get("source") == "cninfo",
        )
        ref_narrow = ref_storage.get_financial_core_fact_readiness_rows(
            "600519.SH", report_period="2025-12-31", canonical_facts=["revenue"]
        )
        ref_local = ref_storage.get_financial_local_core_facts(
            "600519.SH", profile="nonbank", mapping_version="v_test", include_history=True
        )
        ref_core = ref_storage.get_financial_core_facts("600519.SH", include_history=True)
        ref_cov = ref_storage.summarize_financial_period_coverage(
            expected_periods=["2025-12-31"], instrument_ids=["600519.SH"]
        )
        ref_gaps = ref_storage.detect_financial_coverage_gaps(
            expected_periods=["2025-12-31"], instrument_ids=["600519.SH"],
            required_core_facts=["revenue", "net_income"],
        )
        ref_ready = ref_storage.validate_financial_statement_readiness(
            expected_periods=["2025-12-31"], instrument_ids=["600519.SH"],
            required_core_facts=["revenue", "net_income"],
        )
        ref_tier_cov = ref_storage.summarize_financial_tier_coverage(instrument_ids=["600519.SH"])
        ref_derived = ref_storage.derive_financial_core_facts_from_numeric_facts(
            "600519.SH", "2025-12-31",
            alias_mapping={"revenue": ["营业收入"], "equity": ["所有者权益"]},
        )

    assert _strip_volatile(reader.get_financial_summary("600519.SH")) == _strip_volatile(ref_summary)
    assert _strip_volatile(reader.get_financial_statement_bundle("600519.SH")) == _strip_volatile(ref_bundle)
    assert _strip_volatile(reader.get_financial_statement_bundles("600519.SH")) == _strip_volatile(ref_bundles)
    assert _strip_volatile(reader.get_financial_source_file_manifests(
        instrument_id="600519.SH", report_types=("annual",), statuses=("parsed",),
        published_before="2026-04-05",
    )) == _strip_volatile(ref_manifests)
    assert _strip_volatile(reader.get_financial_source_field_mappings(
        profile="nonbank", approved_for_core=True, mapping_version="v_test"
    )) == _strip_volatile(ref_mappings)
    assert _strip_volatile(reader.get_financial_mapping_audit_results(
        profile="nonbank", mapping_version="v_test"
    )) == _strip_volatile(ref_audits)
    assert _strip_volatile(reader.get_financial_numeric_facts("600519.SH", include_history=True)) == _strip_volatile(ref_numeric)
    assert reader._has_financial_numeric_fact_source(
        "600519.SH", report_period="2025-12-31", checked_canonical_facts=["revenue"],
        is_official=lambda m: m.get("source") == "cninfo",
    ) == ref_has_src is True
    assert _strip_volatile(reader.get_financial_core_fact_readiness_rows(
        "600519.SH", report_period="2025-12-31", canonical_facts=["revenue"]
    )) == _strip_volatile(ref_narrow)
    assert _strip_volatile(reader.get_financial_local_core_facts(
        "600519.SH", profile="nonbank", mapping_version="v_test", include_history=True
    )) == _strip_volatile(ref_local)
    assert _strip_volatile(reader.get_financial_core_facts("600519.SH", include_history=True)) == _strip_volatile(ref_core)
    assert reader.summarize_financial_period_coverage(
        expected_periods=["2025-12-31"], instrument_ids=["600519.SH"]
    ) == ref_cov
    assert reader.detect_financial_coverage_gaps(
        expected_periods=["2025-12-31"], instrument_ids=["600519.SH"],
        required_core_facts=["revenue", "net_income"],
    ) == ref_gaps
    assert reader.validate_financial_statement_readiness(
        expected_periods=["2025-12-31"], instrument_ids=["600519.SH"],
        required_core_facts=["revenue", "net_income"],
    ) == ref_ready
    assert tier_repo.summarize_financial_tier_coverage(instrument_ids=["600519.SH"]) == ref_tier_cov
    new_derived = reader.derive_financial_core_facts_from_numeric_facts(
        "600519.SH", "2025-12-31",
        alias_mapping={"revenue": ["营业收入"], "equity": ["所有者权益"]},
    )
    assert new_derived == ref_derived

    # Tier maintenance parity (add older period and move to history)
    old_facts = FinancialFactsSnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        report_period="2024-12-31", source="cninfo", revenue=900.0,
    )
    with ref_storage.financial_database_scope():
        ref_storage.upsert_financial_facts(old_facts)
        ref_maint = ref_storage.maintain_financial_hot_cold_tiers(
            instrument_id="600519.SH", hot_quarter_window=1
        )
    writer.upsert_financial_facts(old_facts)
    new_maint = reader.maintain_financial_hot_cold_tiers(
        instrument_id="600519.SH", hot_quarter_window=1
    )
    assert new_maint == ref_maint
    assert new_maint["moved_rows"]["core_facts"] == 1

    # Narrow readiness mode parity
    new_storage.financial_readiness_narrow_rows = True
    narrow_local = reader.get_financial_local_core_facts(
        "600519.SH", report_period="2025-12-31",
        requested_canonical_facts=["revenue"], profile="nonbank",
        mapping_version="v_test", include_history=True,
    )
    assert narrow_local["ready"] is True
    assert narrow_local["facts"]["revenue"]["fact_value"] == 1000.0

    # Facade forwards cleanly
    assert _strip_volatile(facade.get_core_facts("600519.SH", include_history=True)) == _strip_volatile(ref_storage.get_financial_core_facts("600519.SH", include_history=True))
    assert facade.has_official_merge_source(
        "600519.SH", report_period="2025-12-31", checked_canonical_facts=["revenue"],
        is_official=lambda m: m.get("source") == "cninfo",
    ) is True

    # Empty registry results are never cached
    assert reader.get_financial_source_field_mappings(mapping_version="nonexistent") == []
    assert all(k[3] != "nonexistent" for k in _FINANCIAL_MAPPING_REGISTRY_CACHE)

    # DB isolation: research.db must not contain financial_summaries rows/table
    with sqlite3.connect(new_storage.db_path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "financial_summaries" not in tables

    # Lightweight host compatibility
    events: list[str] = []

    class LightHost:
        def __init__(self, db_path: str):
            self.db_path = db_path
            self.change_watermark_config = {}

        @contextmanager
        def financial_database_scope(self) -> Generator[None, None, None]:
            events.append("scope")
            yield

        @contextmanager
        def coordinated_writes(self, coordinator: Any) -> Generator[None, None, None]:
            events.append("coord")
            yield

        @contextmanager
        def get_connection(self) -> Generator[sqlite3.Connection, None, None]:
            conn = sqlite3.connect(self.db_path)
            conn.row_factory = sqlite3.Row
            try:
                yield conn
            finally:
                conn.close()

    host = LightHost(new_storage.financials_db_path)
    lw = FinancialWriteRepository(host)
    with host.coordinated_writes(object()):
        lw.upsert_financial_summary(summary)
    assert "coord" in events and "scope" in events


def test_valuation_repository_and_codec_equivalence(tmp_path: Path):
    ref_storage = _make_storage(tmp_path / "ref", separate=True)
    new_storage = _make_storage(tmp_path / "new", separate=True)
    repo = ValuationRepository(new_storage)

    details = _make_sample_valuation_details()
    ref_compact = ResearchStorageManager.compact_valuation_history_details_payload(details)
    new_compact = compact_valuation_history_details_payload(details)
    assert new_compact == ref_compact
    assert new_compact["v"] == VALUATION_HISTORY_DETAILS_COMPACT_VERSION
    assert expand_valuation_history_details_payload(new_compact) == ResearchStorageManager.expand_valuation_history_details_payload(ref_compact)
    assert valuation_history_details_json(details) == ResearchStorageManager._valuation_history_details_json(details)

    snap1 = ValuationHistorySnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        as_of_date="2026-04-09", close_price=1500.0, market_cap=19000.0,
        pe_ratio=36.0, pb_ratio=12.5, ps_ratio=19.0, pe_ttm=36.0, pb_mrq=12.5,
        calc_method="builtin", calc_version="v1", parameter_hash="h1", details_json=details,
    )
    snap2 = ValuationHistorySnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        as_of_date="2026-04-10", close_price=1580.0, market_cap=20000.0,
        pe_ratio=38.46, pb_ratio=13.33, ps_ratio=20.0, pe_ttm=38.46, pb_mrq=13.33,
        calc_method="builtin", calc_version="v1", parameter_hash="h1", details_json=details,
    )
    snap2_alt = ValuationHistorySnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        as_of_date="2026-04-10", close_price=1580.0, market_cap=20000.0,
        pe_ratio=39.0, pb_ratio=13.33, ps_ratio=20.0, pe_ttm=39.0, pb_mrq=13.33,
        calc_method="builtin", calc_version="v1", parameter_hash="h2", details_json=details,
    )
    snap_peer = ValuationHistorySnapshot(
        instrument_id="000858.SZ", symbol="000858", exchange="SZ",
        as_of_date="2026-04-10", close_price=150.0, market_cap=5800.0,
        pe_ratio=18.5, pb_ratio=4.5, ps_ratio=6.8, pe_ttm=18.5, pb_mrq=4.5,
        calc_method="builtin", calc_version="v1", parameter_hash="h1", details_json=details,
    )
    val_input = ValuationInputSnapshot(
        instrument_id="600519.SH", symbol="600519", exchange="SH",
        as_of_date="2026-04-10", market_cap=20000.0, shares_outstanding=1256197800.0,
        source="ths", source_mode="direct", input_kind="cap_shares", unit="share",
        data_as_of="2026-04-10", diagnostics_json={"ok": True},
    )

    # Seed industry_taxonomy + industry_memberships in primary research.db for cross-DB peer test
    for storage in (ref_storage, new_storage):
        with sqlite3.connect(storage.db_path) as conn:
            conn.execute(
                """
                INSERT INTO industry_taxonomy (
                    taxonomy_system, taxonomy_version, industry_code, industry_name,
                    industry_level, source, source_mode, created_at, updated_at
                ) VALUES ('sw', '2021', '801125', '白酒', 2, 'sw', 'direct', '2026-04-01', '2026-04-01')
                """
            )
            for inst_id, sym, exch in (("600519.SH", "600519", "SH"), ("000858.SZ", "000858", "SZ")):
                conn.execute(
                    """
                    INSERT INTO industry_memberships (
                        instrument_id, symbol, exchange, taxonomy_system, taxonomy_version,
                        industry_code, industry_name, industry_level,
                        sw_l1_code, sw_l2_code, sw_l3_code, mapping_status,
                        source, source_mode, data_as_of, membership_json, created_at, updated_at
                    ) VALUES (?, ?, ?, 'sw', '2021', '801125', '白酒', 2, '801120', '801125', '851251',
                              'authoritative', 'sw', 'direct', '2026-04-01', '{}', '2026-04-01', '2026-04-01')
                    """,
                    (inst_id, sym, exch),
                )
            conn.commit()

    ref_s1 = ref_storage.upsert_valuation_history(snap1, return_stats=True)
    ref_s1_again = ref_storage.upsert_valuation_history(snap1, return_stats=True)
    ref_storage.upsert_valuation_history_many([snap2, snap2_alt, snap_peer])
    ref_in = ref_storage.upsert_valuation_input(val_input, return_stats=True)

    new_s1 = repo.upsert_valuation_history(snap1, return_stats=True)
    new_s1_again = repo.upsert_valuation_history(snap1, return_stats=True)
    repo.upsert_valuation_history_many([snap2, snap2_alt, snap_peer])
    new_in = repo.upsert_valuation_input(val_input, return_stats=True)

    assert new_s1 == ref_s1
    assert new_s1_again == ref_s1_again
    assert new_in == ref_in

    with pytest.raises(ValueError, match="share unit"):
        repo.upsert_valuation_input(
            ValuationInputSnapshot(
                instrument_id="600519.SH", symbol="600519", exchange="SH",
                as_of_date="2026-04-10", shares_outstanding=100.0, unit="yuan",
            )
        )

    assert repo.get_existing_valuation_history_dates(
        "600519.SH", start_date="2026-04-01", end_date="2026-04-30",
        calc_method="builtin", calc_version="v1", parameter_hash="h1",
        parameter_hashes=["h1", "h2"],
    ) == ref_storage.get_existing_valuation_history_dates(
        "600519.SH", start_date="2026-04-01", end_date="2026-04-30",
        calc_method="builtin", calc_version="v1", parameter_hash="h1",
        parameter_hashes=["h1", "h2"],
    )
    assert _strip_volatile(
        repo.get_valuation_history_rows(
            "600519.SH", calc_method="builtin", calc_version="v1",
            parameter_hash="h1", parameter_hashes=["h1", "h2"],
        )
    ) == _strip_volatile(
        ref_storage.get_valuation_history_rows(
            "600519.SH", calc_method="builtin", calc_version="v1",
            parameter_hash="h1", parameter_hashes=["h1", "h2"],
        )
    )
    assert _strip_volatile(
        repo.get_latest_valuation_history_row("600519.SH", parameter_hash="h1")
    ) == _strip_volatile(
        ref_storage.get_latest_valuation_history_row("600519.SH", parameter_hash="h1")
    )
    assert _strip_volatile(
        repo.get_valuation_inputs("600519.SH")
    ) == _strip_volatile(ref_storage.get_valuation_inputs("600519.SH"))
    assert _strip_volatile(
        repo.get_latest_valuation_input("600519.SH", as_of_date="2026-04-10")
    ) == _strip_volatile(
        ref_storage.get_latest_valuation_input("600519.SH", as_of_date="2026-04-10")
    )
    assert _strip_volatile(
        repo.summarize_valuation_history(calc_method="builtin", calc_version="v1", parameter_hash="h1")
    ) == _strip_volatile(
        ref_storage.summarize_valuation_history(calc_method="builtin", calc_version="v1", parameter_hash="h1")
    )
    assert repo.count_valuation_history_by_exchange(
        calc_method="builtin", calc_version="v1", parameter_hash="h1"
    ) == ref_storage.count_valuation_history_by_exchange(
        calc_method="builtin", calc_version="v1", parameter_hash="h1"
    )
    assert _strip_volatile(
        repo.summarize_valuation_input_coverage(instrument_ids=["600519.SH"])
    ) == _strip_volatile(
        ref_storage.summarize_valuation_input_coverage(instrument_ids=["600519.SH"])
    )
    assert repo.summarize_valuation_input_coverage(instrument_ids=[])["instrument_count"] == 0
    assert repo.summarize_valuation_metric_coverage(
        metric_fields=["pe_ttm", "pb_mrq"], instrument_ids=["600519.SH", "000858.SZ"],
        calc_method="builtin", calc_version="v1", parameter_hash="h1",
    ) == ref_storage.summarize_valuation_metric_coverage(
        metric_fields=["pe_ttm", "pb_mrq"], instrument_ids=["600519.SH", "000858.SZ"],
        calc_method="builtin", calc_version="v1", parameter_hash="h1",
    )
    assert _strip_volatile(
        repo.get_latest_peer_valuation_rows(
            "801125", exclude_instrument_id="600519.SH", taxonomy_version="2021",
            include_details=True, parameter_hash="h1", parameter_hashes=["h1", "h2"],
        )
    ) == _strip_volatile(
        ref_storage.get_latest_peer_valuation_rows(
            "801125", exclude_instrument_id="600519.SH", taxonomy_version="2021",
            include_details=True, parameter_hash="h1", parameter_hashes=["h1", "h2"],
        )
    )

    with sqlite3.connect(new_storage.db_path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "valuation_history" not in tables


def test_interests_repository_equivalence_and_isolation(tmp_path: Path):
    ref_storage = _make_storage(tmp_path / "ref", separate=True)
    new_storage = _make_storage(tmp_path / "new", separate=True)
    repo = InterestsRepository(new_storage)

    series = {
        "series_id": "CN_10Y",
        "name": "China 10Y CGB Yield",
        "rate_type": "government_bond",
        "tenor": "10Y",
        "currency": "CNY",
        "unit": "percent_annual",
        "frequency": "daily",
        "source_profile": "chinabond",
        "source": "akshare",
        "source_mode": "direct",
        "data_as_of": "2026-04-10T18:00:00",
    }
    observations = [
        {"observation_date": "2026-04-08", "value": 1.80, "source": "akshare", "source_mode": "direct", "data_as_of": "2026-04-08T18:00:00"},
        {"observation_date": "2026-04-09", "value": 1.82, "source": "akshare", "source_mode": "direct", "data_as_of": "2026-04-09T18:00:00"},
        {"observation_date": "2026-04-10", "value": 1.79, "source": "akshare", "source_mode": "direct"},
    ]

    with ref_storage.interests_database_scope():
        ref_storage.upsert_risk_free_rate_series(series)
        ref_cnt = ref_storage.upsert_risk_free_rate_observations("CN_10Y", observations)
        ref_list = ref_storage.list_risk_free_rate_series()
        ref_obs = ref_storage.get_risk_free_rate_observations("CN_10Y", start_date="2026-04-08", end_date="2026-04-10")
        ref_page = ref_storage.get_risk_free_rate_page("CN_10Y", order="desc", limit=2, offset=0)

    repo.upsert_risk_free_rate_series(series)
    new_cnt = repo.upsert_risk_free_rate_observations("CN_10Y", observations)
    new_list = repo.list_risk_free_rate_series()
    new_obs = repo.get_risk_free_rate_observations("CN_10Y", start_date="2026-04-08", end_date="2026-04-10")
    new_page = repo.get_risk_free_rate_page("CN_10Y", order="desc", limit=2, offset=0)

    assert new_cnt == ref_cnt == 3
    assert _strip_volatile(new_list) == _strip_volatile(ref_list)
    assert _strip_volatile(new_obs) == _strip_volatile(ref_obs)
    assert _strip_volatile(new_page) == _strip_volatile(ref_page)
    assert new_page["truncated"] is True and new_page["next_offset"] == 2

    with pytest.raises(ValueError):
        repo.get_risk_free_rate_page("CN_10Y", order="invalid")
    with pytest.raises(ValueError):
        repo.get_risk_free_rate_page("CN_10Y", start_date="2026-04-10", end_date="2026-04-01")

    with sqlite3.connect(new_storage.db_path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "risk_free_rate_series" not in tables
