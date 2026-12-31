"""Offline unit, hygiene, and hook-override tests for Stage 2B Wave 1 ReadServices."""

from __future__ import annotations

import ast
import sqlite3
import subprocess
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pandas as pd
import pytest

from research.company_and_analytics_read_service import CompanyAndAnalyticsReadService
from research.empty_support import EMPTY_PLACEHOLDER_SOURCE
from research.financial_read_service import FinancialReadService
from research.industry_read_service import IndustryReadService
from utils.date_utils import get_shanghai_time

REPO_ROOT = Path(__file__).resolve().parents[3]
SERVICE_FILES = [
    REPO_ROOT / "research" / "industry_read_service.py",
    REPO_ROOT / "research" / "financial_read_service.py",
    REPO_ROOT / "research" / "company_and_analytics_read_service.py",
]
FORBIDDEN_ROOTS = {"data_manager", "api", "scheduler", "main", "scripts", "tests", "openspec"}


def _make_research_config(**overrides: Any) -> SimpleNamespace:
    modules = {
        "industry": {
            "enabled": True,
            "optional_empty_exchanges": ["HKEX"],
            "standard": {
                "enabled": True,
                "taxonomy_system": "sw",
                "taxonomy_version": "sw_2021",
                "classification_primary_enabled": False,
                "official_mapping": {
                    "cache_max_age_days": 7,
                    "minimum_mapping_rows": 1,
                    "minimum_mapped_rows": 1,
                    "readiness_backlog_limit": 5,
                    "readiness_override_review_limit": 5,
                    "backlog_review": {
                        "minimum_current_classification_count": 1,
                        "minimum_overlap_count": 2,
                        "minimum_precision": 0.5,
                        "minimum_recall": 0.5,
                        "minimum_top_candidate_overlap_gap": 1,
                    },
                    "manual_overrides": {
                        "110100": {
                            "taxonomy_industry_code": "801010",
                            "confidence": "high",
                            "reason": "verified",
                        },
                        "110200": {
                            "taxonomy_industry_code": "801020",
                            "confidence": "medium",
                            "reason": "pending",
                        },
                    },
                },
            },
        },
        "shareholders": {
            "enabled": True,
            "delivery_mode": "paid_high_availability",
            "snapshot_api_requires_mode": "paid_high_availability",
            "allowed_scope": ["holder_count"],
            "optional_empty_exchanges": ["HKEX"],
        },
        "financial_summary": {"enabled": True, "optional_empty_exchanges": ["HKEX"]},
        "financial_statements": {
            "enabled": True,
            "optional_empty_exchanges": ["HKEX"],
            "history": {"baseline_report_period": "2024Q1", "rolling_min_quarters": 2},
            "storage": {"hot_anchor_policy": {"include_ttm_anchor_period": False}},
            "readiness": {"required_core_facts": ["revenue"]},
            "service_layers": {
                "local_core": {"enabled": False},
                "industry_pack": {"enabled": False},
                "remote_extension": {"enabled": False},
            },
        },
        "valuation": {
            "enabled": True,
            "optional_empty_exchanges": ["HKEX"],
            "relative": {
                "require_authoritative": True,
                "benchmark_level": 2,
                "benchmark_field": "sw_l2_code",
                "metric_variants": ["pe_ttm"],
            },
        },
        "company_profile": {"enabled": True, "optional_empty_exchanges": ["HKEX"]},
        "analyst_forecasts": {"enabled": True, "optional_empty_exchanges": ["HKEX"]},
        "research_reports": {"enabled": True, "optional_empty_exchanges": ["HKEX"]},
        "sentiment_events": {"enabled": True, "optional_empty_exchanges": ["HKEX"]},
        "risk": {"enabled": True},
        "beta": {
            "enabled": True,
            "windows": [5, 10],
            "stock_adjustment": "qfq",
            "benchmark_adjustment": "none",
            "benchmarks": {
                "market_broad": [{"instrument_id": "000300.SH", "name": "CSI 300"}]
            },
            "board_benchmark_rules": [
                {
                    "name": "chinext",
                    "exchanges": ["SZ"],
                    "symbol_prefixes": ["300"],
                    "benchmark_instrument_id": "399006.SZ",
                    "benchmark_name": "ChiNext",
                }
            ],
        },
        "technical": {
            "enabled": True,
            "default_adjustment": "qfq",
            "summary": {"lookback_bars": 60},
            "latest_cache": {"enabled": True, "period": "1d", "adjustment": "qfq"},
        },
    }
    for key, value in overrides.items():
        modules[key] = value
    return SimpleNamespace(
        enabled=True,
        markets=["SH", "HKEX"],
        modules=modules,
        sources={"swsresearch": {"index_analysis": {"enabled": True}}},
    )


class _AsyncDbOps:
    def __init__(self, *, instruments: Optional[Dict[str, Dict[str, Any]]] = None) -> None:
        self.instruments = instruments or {}
        self.by_exchange: Dict[str, List[Dict[str, Any]]] = {}
        self.quotes_by_id: Dict[str, pd.DataFrame] = {}

    async def get_instrument_info(self, *, instrument_id: str) -> Optional[Dict[str, Any]]:
        return self.instruments.get(instrument_id)

    async def get_instrument_by_id(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        return self.instruments.get(instrument_id)

    async def get_instruments_by_exchange(self, exchange: str) -> List[Dict[str, Any]]:
        return list(self.by_exchange.get(exchange, []))

    async def get_daily_data(
        self,
        *,
        instrument_id: str,
        start_date: Any = None,
        end_date: Any = None,
        limit: int = 100,
        return_format: str = "pandas",
    ) -> pd.DataFrame:
        return self.quotes_by_id.get(instrument_id, pd.DataFrame()).copy()


def _sample_quotes(days: int = 35, slope: float = 1.0) -> pd.DataFrame:
    dates = pd.date_range("2025-01-01", periods=days, freq="B")
    close = [10.0 + slope * (0.2 * i + (0.3 if i % 3 == 0 else -0.1)) for i in range(days)]
    return pd.DataFrame(
        {
            "time": dates,
            "open": [c - 0.1 for c in close],
            "high": [c + 0.2 for c in close],
            "low": [c - 0.2 for c in close],
            "close": close,
            "volume": [10000 + i * 100 for i in range(days)],
        }
    )


def test_read_services_hygiene_and_line_budget() -> None:
    for path in SERVICE_FILES:
        src = path.read_text(encoding="utf-8")
        lines = src.splitlines()
        assert len(lines) <= 1350, f"{path.name} exceeded 1350 lines: {len(lines)}"
        tree = ast.parse(src, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in FORBIDDEN_ROOTS
                    assert alias.name != "utils.task_manager"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in FORBIDDEN_ROOTS
                assert not node.module.startswith("utils.task_manager")
            elif isinstance(node, ast.ExceptHandler):
                assert node.type is not None, f"bare except in {path.name}:{node.lineno}"


def test_clean_subprocess_import_does_not_load_data_manager() -> None:
    code = (
        "import sys;"
        "import research.industry_read_service, research.financial_read_service,"
        "research.company_and_analytics_read_service;"
        "bad = [m for m in ('data_manager','api','scheduler','main','utils.task_manager','scripts','tests','openspec') if m in sys.modules];"
        "assert not bad, f'unexpected modules imported: {bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_contract_methods_present() -> None:
    expected = {
        IndustryReadService: [
            "_require_research_industry_standard_config",
            "_industry_index_analysis_field_units",
            "get_research_industry_standard_coverage_gaps",
            "get_research_industry",
            "get_research_industry_as_of",
            "get_research_risk_free_rate",
            "list_research_risk_free_rate_series",
            "list_research_industry_taxonomy",
            "list_research_industry_component_sets",
            "list_research_industry_index_analysis",
            "get_research_industry_index_analysis_latest",
            "get_research_industry_index_analysis_latest_by_taxonomy",
            "_get_research_industry_index_benchmark_for_membership",
            "list_research_official_industry_code_mappings",
            "get_research_official_industry_code_mapping",
            "list_research_unmapped_official_industry_code_backlog",
            "list_research_official_mapping_override_candidates",
            "get_research_official_mapping_override_review",
            "get_research_industry_standard_readiness",
            "_official_mapping_backlog_review_config",
            "_configured_official_mapping_overrides",
            "_classify_official_override_review_status",
            "_enrich_unmapped_backlog_item",
            "_build_manual_override_suggestion",
        ],
        FinancialReadService: [
            "_require_research_shareholders_config",
            "get_research_shareholder_readiness",
            "get_research_financial_statements_readiness",
            "get_research_valuation_readiness",
            "get_research_metadata_readiness",
            "get_research_technical_cache_readiness",
            "get_research_financial_summary",
            "get_research_shareholders",
            "get_research_financial_statements",
            "get_research_financial_statements_history",
            "get_research_industry_memberships_as_of",
            "_financial_statement_service_layer_config",
            "_get_research_financial_statement_service_layers",
            "_run_financial_storage_call",
            "_resolve_research_financial_statement_profile",
            "_financial_statement_service_layers_have_data",
            "_build_financial_statements_service_layer_response",
            "_flatten_financial_service_layer_facts",
            "_latest_remote_extension_report_period",
            "_fiscal_year_from_report_period",
            "_fiscal_quarter_from_report_period",
        ],
        CompanyAndAnalyticsReadService: [
            "_load_research_storage_state",
            "_is_research_target_instrument",
            "_list_research_target_instrument_ids_by_exchange",
            "_count_research_target_instruments_by_exchange",
            "_get_research_instrument_info",
            "_module_allows_optional_empty_exchange",
            "_empty_placeholder_timestamps",
            "_build_empty_company_profile_response",
            "_build_empty_industry_response",
            "_build_empty_financial_summary_response",
            "_build_empty_shareholder_response",
            "_build_empty_financial_statements_response",
            "_build_empty_analyst_coverage_response",
            "_build_empty_reports_response",
            "_build_empty_sentiment_events_response",
            "_build_empty_company_overview_response",
            "get_research_company_profile",
            "get_research_company_business_profile",
            "get_research_company_business_profile_history",
            "get_research_company_commodity_exposures",
            "get_research_business_profile_review_queue",
            "get_research_analyst_coverage",
            "get_research_reports",
            "get_research_sentiment_events",
            "get_research_risk",
            "get_research_beta",
            "_resolve_research_beta_benchmarks",
            "_dedupe_research_beta_benchmarks",
            "_resolve_research_beta_board_benchmark",
            "_resolve_research_beta_industry_benchmark",
            "_lookup_research_beta_industry_index_code_by_name",
            "_get_research_beta_benchmark_quotes",
            "_research_beta_result_to_dict",
            "_attach_research_beta_window_stability_flags",
            "get_research_company_overview",
            "get_research_technical_summary",
            "get_research_technical_indicators",
            "_apply_research_adjustment",
            "_normalize_research_adjustment",
        ],
    }
    for cls, names in expected.items():
        missing = [name for name in names if not hasattr(cls, name)]
        assert not missing, f"{cls.__name__} missing methods: {missing}"


@pytest.mark.asyncio
async def test_industry_read_service_queries_and_override_review() -> None:
    cfg = _make_research_config()
    hk_inst = {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "STOCK"}
    db_ops = _AsyncDbOps(instruments={"00700.HK": hk_inst})
    db_ops.by_exchange["SH"] = [
        {"instrument_id": "600000.SH", "type": "STOCK"},
        {"instrument_id": "000300.SH", "type": "INDEX"},
    ]
    storage = MagicMock()
    storage.get_industry_membership.return_value = None
    storage.get_industry_membership_as_of.return_value = {"industry_code": "801010", "as_of": "2024-06-30"}
    storage.list_risk_free_rate_series.return_value = [{"series_id": "cn_10y"}]
    storage.get_risk_free_rate_observations.return_value = []
    storage.get_risk_free_rate_page.return_value = {"items": [], "total": 0}
    storage.list_industry_taxonomy_records.side_effect = [
        [{"industry_code": "801010", "sw_index_code": "801010.SI"}],
        [{"industry_code": "801010", "sw_index_code": None}],
    ]
    storage.count_industry_component_sets.return_value = 0
    storage.list_industry_component_set_records.return_value = []
    storage.list_industry_component_set_records_from_memberships.return_value = ([{"industry_code": "801010"}], 1)
    storage.list_industry_membership_instrument_ids.return_value = []
    storage.list_unmapped_official_industry_code_backlog.return_value = [
        {
            "official_industry_code": "110300",
            "current_classification_count": 3,
            "mapping": {
                "candidate_rankings": [
                    {"taxonomy_industry_code": "801030", "overlap_count": 5, "precision": 0.9, "recall": 0.8},
                    {"taxonomy_industry_code": "801040", "overlap_count": 2, "precision": 0.4, "recall": 0.3},
                ]
            },
        }
    ]
    storage.summarize_unmapped_official_industry_code_backlog.return_value = {
        "official_code_total": 1,
        "current_classification_total": 3,
    }
    storage.get_official_industry_code_mappings.return_value = [
        {
            "official_industry_code": "110100",
            "mapped_industry_code": "801010",
            "mapping": {"mapping_source": "manual_override", "override_reason": "verified"},
        },
        {
            "official_industry_code": "110400",
            "mapped_industry_code": "801090",
            "mapping": {"mapping_source": "manual_override", "override_reason": "legacy"},
        },
    ]
    storage.summarize_official_industry_code_mappings.return_value = {"mapped": 2, "unmapped": 1}
    storage.get_latest_official_industry_code_mapping_cache_info.return_value = {
        "built_at": get_shanghai_time().isoformat(),
        "source": "sw",
        "source_mode": "official",
    }
    storage.summarize_official_industry_classifications.return_value = {"total": 1, "counts": {}}
    storage.summarize_industry_memberships.return_value = {"total": 1, "counts": {"authoritative": 1}}
    storage.count_industry_memberships_by_exchange.return_value = {"SH": 1}
    storage.summarize_industry_index_analysis_daily.return_value = {"total": 10, "distinct_index_codes": 2}
    storage.get_latest_industry_index_analysis.return_value = {"sw_index_code": "801010.SI"}

    svc = IndustryReadService(db_ops, research_storage_provider=lambda: storage, research_config=cfg)

    empty_ind = await svc.get_research_industry("00700.HK")
    assert empty_ind is not None and empty_ind["mapping_status"] == "optional_empty_exchange"
    assert empty_ind["membership"]["status"] == "empty"

    pit = await svc.get_research_industry_as_of("600000.SH", "2024-06-30", taxonomy_system="sw")
    assert pit == {"industry_code": "801010", "as_of": "2024-06-30"}

    rfr = await svc.get_research_risk_free_rate("cn_10y")
    assert rfr["series"] == {"series_id": "cn_10y"} and rfr["total"] == 0
    assert await svc.get_research_risk_free_rate("cn_10y", limit=10) == {"items": [], "total": 0}

    comp = await svc.list_research_industry_component_sets(sw_index_code="801010.SI")
    assert comp["resolved_industry_code"] == "801010" and comp["total"] == 1

    latest_by_tax = await svc.get_research_industry_index_analysis_latest_by_taxonomy("801010")
    assert latest_by_tax is not None
    assert latest_by_tax["missing_reason"] == "taxonomy_node_has_no_sw_index_code"

    bench = await svc._get_research_industry_index_benchmark_for_membership(
        storage, {"sw_l2_index_code": "801010.SI", "taxonomy_system": "sw"}, "sw_l2_code"
    )
    assert bench is not None and bench["index_analysis"] == {"sw_index_code": "801010.SI"}

    gaps = await svc.get_research_industry_standard_coverage_gaps(missing_limit_per_exchange=5)
    assert gaps["target_instrument_count"] == 1 and gaps["missing_authoritative_membership_count"] == 1
    assert gaps["optional_empty_exchanges"] == ["HKEX"]

    review = await svc.get_research_official_mapping_override_review()
    statuses = {row["official_industry_code"]: row["review_status"] for row in review["items"]}
    assert statuses == {
        "110100": "configured_and_applied",
        "110200": "configured_not_applied",
        "110300": "ready_candidate_pending_config",
        "110400": "applied_not_configured",
    }
    assert "110300" in review["pending_manual_overrides"]

    readiness = await svc.get_research_industry_standard_readiness()
    assert readiness["industry_standard_ready"] is True
    assert readiness["override_review"]["requires_attention"] is True

    # Hook override check
    sentinel = {"hooked": True}
    hooked_svc = IndustryReadService(
        db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={"build_empty_industry_response": lambda inst, include_snapshot=True: sentinel},
    )
    assert await hooked_svc.get_research_industry("00700.HK") is sentinel


@pytest.mark.asyncio
async def test_financial_read_service_queries_scopes_and_readiness() -> None:
    cfg = _make_research_config()
    hk_inst = {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "STOCK"}
    db_ops = _AsyncDbOps(instruments={"00700.HK": hk_inst})
    db_ops.by_exchange["SH"] = [{"instrument_id": "600000.SH", "type": "STOCK"}]

    scope_events: List[str] = []

    class _Scope:
        def __enter__(self) -> None:
            scope_events.append("enter")

        def __exit__(self, *args: Any) -> None:
            scope_events.append("exit")

    class _Storage:
        valuation_db_path = "val.db"

        def financial_database_scope(self) -> _Scope:
            return _Scope()

        def get_financial_summary(self, instrument_id: str, include_snapshot: bool = True) -> None:
            return None

        def get_shareholder_snapshot(self, instrument_id: str, include_snapshot: bool = True) -> None:
            return None

        def get_financial_statement_bundle(self, instrument_id: str, **kwargs: Any) -> Optional[Dict[str, Any]]:
            if instrument_id == "600000.SH":
                return {"instrument_id": instrument_id, "symbol": "600000", "exchange": "SH", "report_period": "2024Q1", "facts": {"revenue": 100}}
            return None

        def get_financial_statement_bundles(self, instrument_id: str, **kwargs: Any) -> List[Dict[str, Any]]:
            return [{"instrument_id": instrument_id, "symbol": "600000", "exchange": "SH", "report_period": "2024Q1", "facts": {"revenue": 100}}]

        def list_industry_memberships_as_of(self, as_of_date: str, **kwargs: Any) -> Dict[str, Any]:
            return {"as_of_date": as_of_date, "items": []}

        def summarize_shareholder_snapshots(self) -> Dict[str, Any]:
            return {"total": 1, "scope_counts": {"holder_count": 1}}

        def count_shareholder_snapshots_by_exchange(self) -> Dict[str, int]:
            return {"SH": 1}

        def get_shareholder_snapshots(self, ids: List[str]) -> Dict[str, Dict[str, Any]]:
            return {
                "600000.SH": {
                    "exchange": "SH",
                    "snapshot": {"holder_count": {"value": 100, "report_date": "2024-06-30"}},
                    "holder_count": 100,
                }
            }

        def validate_financial_statement_readiness(self, **kwargs: Any) -> Dict[str, Any]:
            return {"ready_for_rollout": True, "blockers": []}

        def summarize_valuation_history(self, **kwargs: Any) -> Dict[str, Any]:
            return {"total": 0}

        def count_valuation_history_by_exchange(self, **kwargs: Any) -> Dict[str, int]:
            return {"SH": 0}

        def summarize_valuation_metric_coverage(self, **kwargs: Any) -> Dict[str, Any]:
            return {"pe_ttm": 0}

        def summarize_valuation_input_coverage(self) -> Dict[str, Any]:
            return {"usable_input_count": 0}

        def summarize_analyst_forecasts(self) -> Dict[str, Any]:
            return {"instrument_total": 1, "row_total": 1}

        def count_analyst_forecasts_by_exchange(self) -> Dict[str, int]:
            return {"SH": 1}

        def summarize_research_reports(self) -> Dict[str, Any]:
            return {"instrument_total": 0, "row_total": 0}

        def count_research_reports_by_exchange(self) -> Dict[str, int]:
            return {"SH": 0}

        def summarize_sentiment_events(self) -> Dict[str, Any]:
            return {"instrument_total": 1, "row_total": 2}

        def count_sentiment_events_by_exchange(self) -> Dict[str, int]:
            return {"SH": 1}

        def summarize_technical_indicator_latest(self, **kwargs: Any) -> Dict[str, Any]:
            return {"instrument_total": 1, "row_total": 1}

        def count_technical_indicator_latest_by_exchange(self, **kwargs: Any) -> Dict[str, int]:
            return {"SH": 1}

    storage = _Storage()
    async def _industry_ready() -> Dict[str, Any]:
        return {"relative_valuation": {"ready": True, "blockers": []}}

    svc = FinancialReadService(
        db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={"get_research_industry_standard_readiness": _industry_ready},
    )

    assert (await svc.get_research_financial_summary("00700.HK"))["source"] == EMPTY_PLACEHOLDER_SOURCE
    assert (await svc.get_research_shareholders("00700.HK"))["coverage_status"] == "optional_empty_exchange"
    assert scope_events == ["enter", "exit"]

    bundle = await svc.get_research_financial_statements("600000.SH", view="summary")
    assert bundle is not None and bundle["report_period"] == "2024Q1"
    with pytest.raises(ValueError, match="view must be summary or full"):
        await svc.get_research_financial_statements("600000.SH", view="invalid")

    history = await svc.get_research_financial_statements_history("600000.SH", rolling_quarters=99)
    assert history is not None and history["rolling_quarters"] == 40 and history["period_count"] == 1
    with pytest.raises(ValueError, match="Only period_window=latest"):
        await svc.get_research_financial_statements_history("600000.SH", period_window="ytd")

    assert await svc.get_research_industry_memberships_as_of("2024-06-30") == {
        "as_of_date": "2024-06-30",
        "items": [],
    }
    assert svc._fiscal_year_from_report_period("2024Q3") == 2024
    assert svc._fiscal_quarter_from_report_period("2024-09-30") == 3
    assert svc._latest_remote_extension_report_period({"remote_extension": {"facts": [{"report_period": "2024Q1"}, {"report_period": "2024Q3"}]}}) == "2024Q3"
    assert svc._flatten_financial_service_layer_facts(
        {"local_core": {"facts": {"revenue": {"fact_value": 10}}}, "remote_extension": {"facts": [{"canonical_fact_name": "revenue", "fact_value": 99}, {"canonical_fact_name": "ebit", "fact_value": 5}]}}
    ) == {"revenue": 10, "ebit": 5}

    sh_ready = await svc.get_research_shareholder_readiness()
    assert sh_ready["ready_for_paid_high_availability_rollout"] is True
    fin_ready = await svc.get_research_financial_statements_readiness()
    assert fin_ready["ready_for_rollout"] is True
    val_ready = await svc.get_research_valuation_readiness()
    assert val_ready["financial_statements"]["status"] == "skipped"
    assert val_ready["relative_valuation"]["industry_standard_ready"] is True
    meta_ready = await svc.get_research_metadata_readiness()
    assert meta_ready["ready_domain_count"] == 2 and meta_ready["ready_for_rollout"] is False
    tech_ready = await svc.get_research_technical_cache_readiness()
    assert tech_ready["ready_for_rollout"] is True

    # Shareholder API mode gate
    gated_cfg = _make_research_config(
        shareholders={"enabled": True, "delivery_mode": "free_best_effort", "snapshot_api_requires_mode": "paid_high_availability"}
    )
    gated_svc = FinancialReadService(db_ops, research_storage_provider=lambda: storage, research_config=gated_cfg)
    with pytest.raises(RuntimeError, match="requires paid_high_availability"):
        await gated_svc.get_research_shareholders("00700.HK")


@pytest.mark.asyncio
async def test_company_and_analytics_read_service_offline() -> None:
    cfg = _make_research_config()
    sh_inst = {"instrument_id": "600000.SH", "symbol": "600000", "exchange": "SH", "type": "STOCK", "name": "PFBank"}
    sz_gem = {"instrument_id": "300001.SZ", "symbol": "300001", "exchange": "SZ", "type": "STOCK"}
    hk_inst = {"instrument_id": "00700.HK", "symbol": "00700", "exchange": "HKEX", "type": "STOCK", "name": "Tencent"}
    db_ops = _AsyncDbOps(instruments={"600000.SH": sh_inst, "300001.SZ": sz_gem, "00700.HK": hk_inst})
    db_ops.quotes_by_id["600000.SH"] = _sample_quotes(30, slope=1.2)
    db_ops.quotes_by_id["000300.SH"] = _sample_quotes(30, slope=1.0)
    db_ops.quotes_by_id["399006.SZ"] = _sample_quotes(30, slope=1.5)

    # In-memory sqlite for _lookup_research_beta_industry_index_code_by_name
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE industry_index_analysis_daily (sw_index_code TEXT, sw_index_name TEXT)")
    conn.execute("INSERT INTO industry_index_analysis_daily VALUES ('801780.SI', '银行Ⅱ')")

    class _ConnCtx:
        def __enter__(self) -> sqlite3.Connection:
            return conn

        def __exit__(self, *args: Any) -> None:
            return None

    storage = MagicMock()
    storage.get_company_profile.side_effect = lambda iid, **kw: {"instrument_id": iid} if iid == "600000.SH" else None
    storage.get_financial_summary.return_value = None
    storage.get_shareholder_profile_projection.return_value = {"holder_count": 42}
    storage.get_analyst_forecast.return_value = None
    storage.get_latest_analyst_forecast.return_value = None
    storage.list_research_reports.return_value = []
    storage.list_sentiment_events.return_value = []
    storage.get_latest_risk_snapshot.return_value = None
    storage.get_company_overview.return_value = None
    storage.get_industry_membership.side_effect = lambda iid, **kw: (
        {
            "mapping_status": "authoritative",
            "sw_l2_name": "银行Ⅱ",
            "sw_l2_index_code": None,
            "taxonomy_system": "sw",
            "taxonomy_version": "sw_2021",
        }
        if iid == "600000.SH"
        else None
    )
    storage.get_connection.side_effect = lambda: _ConnCtx()
    storage._apply_pragmas.return_value = None

    async def _mock_membership(s: Any, iid: str, *, valuation_date: str, historical_request: bool) -> Dict[str, Any]:
        return {"valuation_date": valuation_date, "historical": historical_request}

    async def _mock_context(s: Any, iid: str, **kwargs: Any) -> Dict[str, Any]:
        return {
            "status": "ok",
            "instrument_id": iid,
            "exceptions": [
                {"field_family": "commodity_exposure_facts"},
                {"field_family": "other"},
            ],
        }

    svc = CompanyAndAnalyticsReadService(
        db_ops,
        research_storage_provider=lambda: storage,
        research_config=cfg,
        hooks={
            "get_dcf_industry_membership": _mock_membership,
            "resolve_business_profile_context": _mock_context,
        },
    )

    profile = await svc.get_research_company_profile("600000.SH", as_of_date="2025-01-15")
    assert profile is not None and profile["shareholder_context"] == {"holder_count": 42}
    storage.get_shareholder_profile_projection.assert_called_once_with(
        "600000.SH", knowledge_cutoff="2025-01-15"
    )

    bp = await svc.get_research_company_business_profile("600000.SH", as_of_date="2025-01-15")
    assert bp["source_assets"] == {"annual_report_asset": None}

    comm = await svc.get_research_company_commodity_exposures("600000.SH")
    assert len(comm["exceptions"]) == 1

    hist = await svc.get_research_company_business_profile_history("600000.SH")
    assert hist["status"] == "empty" and "/annual-profile" in hist["replacement_endpoint"]
    queue = await svc.get_research_business_profile_review_queue()
    assert queue["status"] == "empty" and queue["row_count"] == 0

    assert (await svc.get_research_analyst_coverage("00700.HK"))["status"] == "empty"
    assert (await svc.get_research_reports("00700.HK"))["data_points"] == 0
    assert (await svc.get_research_sentiment_events("00700.HK"))["data_points"] == 0
    assert await svc.get_research_risk("600000.SH") is None

    overview = await svc.get_research_company_overview(
        "00700.HK", include_profile_snapshot=True, include_industry_snapshot=True, include_financial_snapshot=True
    )
    assert overview is not None and "company_profile" in overview and "industry" in overview and "financial_summary" in overview

    # Beta benchmark resolution + sqlite fallback + stability flag
    board = await svc._resolve_research_beta_benchmarks(sz_gem, benchmark_family="board", benchmark_instrument_id=None)
    assert board[0]["benchmark_instrument_id"] == "399006.SZ"
    ind_bench = await svc._resolve_research_beta_industry_benchmark(sh_inst)
    assert ind_bench["benchmark_instrument_id"] == "801780.SI"
    beta_resp = await svc.get_research_beta("600000.SH", benchmark_family="market_default", window_days=5)
    assert beta_resp is not None and beta_resp["data_points"] == 1
    with pytest.raises(ValueError, match="window_days must be at least 2"):
        await svc.get_research_beta("600000.SH", window_days=1)
    with pytest.raises(ValueError, match="benchmark_instrument_id is required"):
        await svc._resolve_research_beta_benchmarks(sh_inst, benchmark_family="custom", benchmark_instrument_id=None)

    items = [
        {"status": "success", "beta": 0.5, "benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH", "diagnostics": {}},
        {"status": "success", "beta": 1.1, "benchmark_family": "market_default", "benchmark_instrument_id": "000300.SH", "diagnostics": {}},
    ]
    svc._attach_research_beta_window_stability_flags(items)
    assert "unstable_across_windows" in items[0]["interpretation_flags"]

    # Optional storage returning None when provider raises RuntimeError
    def _uninit() -> Any:
        raise RuntimeError("not ready")

    uninit_svc = CompanyAndAnalyticsReadService(db_ops, research_storage_provider=_uninit, research_config=cfg)
    assert uninit_svc._optional_research_storage() is None

    # Technical summary & indicators + normalization
    assert svc._normalize_research_adjustment("forward") == "qfq"
    assert svc._normalize_research_adjustment("backward") == "hfq"
    assert svc._normalize_research_adjustment("none") == "none"
    with pytest.raises(ValueError, match="adjust must be one of"):
        svc._normalize_research_adjustment("bad")
    summary = await svc.get_research_technical_summary("600000.SH", adjust="none")
    assert summary is not None and summary["quote_summary"]["applied_adjustment"] == "none"
    series = await svc.get_research_technical_indicators("600000.SH", adjust="none", limit=10)
    assert series is not None and series["data_points"] == 10
