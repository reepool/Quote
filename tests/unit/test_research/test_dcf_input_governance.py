import pytest
from data_manager import DataManager
from research.dcf_input_governance import (
    derive_cash_and_debt,
    derive_capital_expenditure,
    enrich_instrument_with_industry,
    estimate_a_share_filing_deadline,
    resolve_financial_availability,
    select_financial_bundle_as_of,
)


def _financial_bundle(report_period, capex, **extra):
    return {
        "instrument_id": "601088.SH",
        "report_period": report_period,
        "facts": {
            "cash_flow_sheet": {
                "pay_fixed_assets_etc_cash": capex,
            }
        },
        **extra,
    }


def test_a_share_filing_deadline_estimates_are_conservative():
    assert estimate_a_share_filing_deadline("2025-03-31") == "2025-04-30"
    assert estimate_a_share_filing_deadline("2025-06-30") == "2025-08-31"
    assert estimate_a_share_filing_deadline("2025-09-30") == "2025-10-31"
    assert estimate_a_share_filing_deadline("2025-12-31") == "2026-04-30"


def test_financial_bundle_selection_uses_actual_date_before_estimate_and_cutoff():
    bundles = [
        _financial_bundle("2025-12-31", 100.0),
        _financial_bundle(
            "2025-09-30",
            70.0,
            publish_date="2025-10-20",
        ),
    ]

    before_annual_deadline = select_financial_bundle_as_of(
        bundles,
        valuation_date="2026-04-20",
        exchange="SSE",
    )
    after_annual_deadline = select_financial_bundle_as_of(
        bundles,
        valuation_date="2026-05-01",
        exchange="SSE",
    )

    assert before_annual_deadline["report_period"] == "2025-09-30"
    assert before_annual_deadline["data_available_date_estimated"] is False
    assert after_annual_deadline["report_period"] == "2025-12-31"
    assert after_annual_deadline["data_available_date"] == "2026-04-30"
    assert after_annual_deadline["data_available_date_estimated"] is True
    assert resolve_financial_availability(
        after_annual_deadline,
        exchange="SSE",
    )["estimated"] is True


def test_capex_derivation_supports_annual_and_ttm_bridge():
    bundles = [
        _financial_bundle("2026-06-30", 70.0),
        _financial_bundle("2025-12-31", 120.0),
        _financial_bundle("2025-06-30", 50.0),
    ]

    annual = derive_capital_expenditure(
        bundles,
        selected_report_period="2025-12-31",
    )
    ttm = derive_capital_expenditure(
        bundles,
        selected_report_period="2026-06-30",
    )

    assert annual["value"] == 120.0
    assert annual["method"] == "annual_reported_cash_outflow"
    assert ttm["value"] == 140.0
    assert ttm["method"] == "ttm_cumulative_cash_flow_bridge"
    assert ttm["lineage_hash"]


def test_capex_ttm_bridge_fails_closed_when_comparable_period_is_missing():
    result = derive_capital_expenditure(
        [
            _financial_bundle("2026-06-30", 70.0),
            _financial_bundle("2025-12-31", 120.0),
        ],
        selected_report_period="2026-06-30",
    )

    assert result["status"] == "unavailable"
    assert result["value"] is None
    assert result["missing_reason"] == "ttm_capex_bridge_incomplete"


def test_cash_and_debt_excludes_total_liabilities_alias():
    context = derive_cash_and_debt(
        {
            "facts": {
                "balance_sheet": {
                    "total_cash": "118585000000",
                    "short_term_loans": "86700000000",
                    "year_non_current_debt": "8174000000",
                    "long_term_loan": "29673000000",
                    "lease_debt": "996000000",
                    "total_debt": "227396000000",
                }
            }
        }
    )

    assert context["cash_and_equivalents"] == 118_585_000_000.0
    assert context["total_debt"] == 124_547_000_000.0
    assert context["lease_liabilities"] == 996_000_000.0
    assert context["total_debt"] != 227_396_000_000.0
    assert "balance_sheet.total_debt" in context["excluded_fields"]


def test_authoritative_shenwan_membership_enriches_dcf_instrument():
    enriched = enrich_instrument_with_industry(
        {"instrument_id": "601088.SH", "exchange": "SSE"},
        {
            "taxonomy_system": "sw",
            "taxonomy_version": "2021",
            "industry_code": "410101",
            "industry_name": "动力煤",
            "industry_level": 3,
            "mapping_status": "authoritative",
            "sw_l1_code": "410000",
            "sw_l1_name": "煤炭",
            "sw_l2_code": "410100",
            "sw_l2_name": "煤炭开采",
            "sw_l3_code": "410101",
            "sw_l3_name": "动力煤",
        },
    )

    assert enriched["sw_l1_name"] == "煤炭"
    assert enriched["sw_l3_name"] == "动力煤"
    assert enriched["dcf_industry_mapping_status"] == "authoritative"


@pytest.mark.asyncio
async def test_data_manager_enriches_point_in_time_shares_and_local_risk_free_rate(
    monkeypatch,
):
    async def sync_to_thread(function, /, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr("data_manager.asyncio.to_thread", sync_to_thread)

    class Storage:
        def get_latest_valuation_input(self, instrument_id, **kwargs):
            assert instrument_id == "601088.SH"
            assert kwargs["as_of_date"] == "2026-07-14"
            return {
                "shares_outstanding": 19_889_620_000.0,
                "as_of_date": "2026-06-30",
                "data_as_of": "2026-07-01",
                "source": "local_valuation_input",
                "source_mode": "local",
                "input_kind": "shares_outstanding",
                "unit": "shares",
            }

        def list_risk_free_rate_series(self):
            return [
                {
                    "series_id": "china_treasury_10y",
                    "unit": "percent_annual",
                    "currency": "CNY",
                    "tenor": "10Y",
                    "source_profile": "china_bond_10y",
                    "source": "akshare",
                    "updated_at": "2026-07-15T00:00:00",
                }
            ]

        def get_risk_free_rate_observations(self, series_id, **kwargs):
            assert series_id == "china_treasury_10y"
            assert kwargs["end_date"] == "2026-07-14"
            assert kwargs["start_date"] == "2026-06-13"
            return [
                {
                    "observation_date": "2026-07-14",
                    "value": 1.7402,
                    "source": "akshare",
                    "source_mode": "direct",
                }
            ]

    manager = object.__new__(DataManager)
    bundle = await manager._enrich_dcf_bundle_with_local_shares(
        Storage(),
        "601088.SH",
        {"latest_facts": {}},
        valuation_date="2026-07-14",
    )
    rate = await manager._get_dcf_risk_free_rate_context(
        Storage(),
        valuation_date="2026-07-14",
        exchange="SSE",
        currency="CNY",
    )

    assert bundle["shares_outstanding"] == 19_889_620_000.0
    assert bundle["lineage"]["shares_outstanding"]["lineage_hash"]
    assert rate["value"] == 0.017402
    assert rate["database"] == "interests.db"
    assert rate["as_of_date"] == "2026-07-14"
    assert rate["lineage_hash"]


@pytest.mark.asyncio
async def test_special_commodity_dcf_context_is_company_and_valuation_date_bound(
    monkeypatch,
):
    async def sync_to_thread(function, /, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr("data_manager.asyncio.to_thread", sync_to_thread)

    class Storage:
        def get_series(self, series_id):
            assert series_id == "CMD.CN.CHEMICAL.SODA_ASH.SPOT.100PPI.DAILY"
            return {
                "series_id": series_id,
                "commodity_id": "CN.CHEMICAL.SODA_ASH.SPOT",
                "currency": "CNY",
                "unit": "CNY/ton",
                "active": True,
            }

        def read_observations(
            self,
            *,
            series_id,
            end_date=None,
            start_date=None,
            available_at_lte=None,
        ):
            assert series_id == "CMD.CN.CHEMICAL.SODA_ASH.SPOT.100PPI.DAILY"
            assert end_date == "2025-12-31"
            assert start_date == "2023-01-01"
            assert available_at_lte == "2025-12-31T23:59:59.999999+08:00"
            return [
                {
                    "series_id": series_id,
                    "observation_date": "2025-06-30",
                    "value": 1000.0,
                    "currency": "CNY",
                    "unit": "CNY/ton",
                    "source_profile": "100ppi",
                    "available_at": "2025-07-01T10:00:00+08:00",
                    "availability_quality": "local_first_seen_timestamp",
                },
                {
                    "series_id": series_id,
                    "observation_date": "2025-12-31",
                    "value": 1200.0,
                    "currency": "CNY",
                    "unit": "CNY/ton",
                    "source_profile": "100ppi",
                    "available_at": "2025-12-31T10:00:00+08:00",
                    "availability_quality": "local_first_seen_timestamp",
                },
                {
                    "series_id": series_id,
                    "observation_date": "2026-01-02",
                    "value": 3000.0,
                    "currency": "CNY",
                    "unit": "CNY/ton",
                    "source_profile": "100ppi",
                },
            ]

    manager = object.__new__(DataManager)
    manager.research_config = type(
        "Config",
        (),
        {
            "modules": {
                "commodity_market_data": {
                    "special_commodity_market_data": {"enabled": True}
                }
            }
        },
    )()
    manager._require_special_commodity_storage = lambda: Storage()
    context = await manager._get_dcf_special_commodity_context(
        valuation_date="2025-12-31",
        target_currency="CNY",
        business_profile_context={
            "instrument_id": "600001.SH",
            "executable_exposure_mappings": [
                {
                    "mapping_id": "business-profile:exposure-soda-ash-cost",
                    "source": "approved_company_business_profile",
                    "market_data_family": "special_commodity",
                    "exposure_role": "revenue",
                    "direction": "positive",
                    "revenue_series_id": (
                        "CMD.CN.CHEMICAL.SODA_ASH.SPOT.100PPI.DAILY"
                    ),
                    "cost_series_ids": [],
                }
            ],
        },
    )

    assert context["status"] == "ready"
    assert context["mapping_scope_id"] == "600001.SH"
    assert context["selected_mapping"]["exposure_role"] == "revenue"
    assert context["latest_observation"]["observation_date"] == "2025-12-31"
    assert context["commodity_price_assumption"] == 1200.0
    assert context["diagnostic"]["observation_count"] == 2
    assert context["diagnostic"]["percentile"] == 1.0
    assert context["diagnostic"]["availability_quality"] == (
        "local_first_seen_timestamp"
    )
    assert context["lineage_hash"]


@pytest.mark.asyncio
async def test_special_commodity_dcf_context_blocks_without_governed_availability(
    monkeypatch,
):
    async def sync_to_thread(function, /, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr("data_manager.asyncio.to_thread", sync_to_thread)

    class Storage:
        def get_series(self, series_id):
            return {
                "series_id": series_id,
                "currency": "CNY",
                "unit": "CNY/ton",
                "active": True,
            }

        def read_observations(self, **kwargs):
            assert kwargs["available_at_lte"].startswith("2025-12-31T23:59:59")
            return []

    manager = object.__new__(DataManager)
    manager.research_config = type(
        "Config",
        (),
        {
            "modules": {
                "commodity_market_data": {
                    "special_commodity_market_data": {"enabled": True}
                }
            }
        },
    )()
    manager._require_special_commodity_storage = lambda: Storage()

    context = await manager._get_dcf_special_commodity_context(
        valuation_date="2025-12-31",
        target_currency="CNY",
        business_profile_context={
            "instrument_id": "600001.SH",
            "executable_exposure_mappings": [
                {
                    "source": "approved_company_business_profile",
                    "market_data_family": "special_commodity",
                    "exposure_role": "revenue",
                    "direction": "positive",
                    "revenue_series_id": "CMD.TEST.PIT",
                    "cost_series_ids": [],
                }
            ],
        },
    )

    assert context["status"] == "blocked"
    assert "temporal_availability_missing:CMD.TEST.PIT" in context["blockers"]
    assert context["commodity_price_assumption"] is None


@pytest.mark.asyncio
async def test_special_commodity_dcf_context_ignores_global_series_without_approval():
    manager = object.__new__(DataManager)
    manager.research_config = type(
        "Config",
        (),
        {
            "modules": {
                "commodity_market_data": {
                    "special_commodity_market_data": {"enabled": True}
                }
            }
        },
    )()

    context = await manager._get_dcf_special_commodity_context(
        valuation_date="2025-12-31",
        target_currency="CNY",
        business_profile_context={"executable_exposure_mappings": []},
    )

    assert context is None


@pytest.mark.asyncio
async def test_special_commodity_cost_leg_requires_approved_spread(monkeypatch):
    async def sync_to_thread(function, /, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr("data_manager.asyncio.to_thread", sync_to_thread)

    class Storage:
        def get_series(self, series_id):
            return {"series_id": series_id, "active": True}

        def read_observations(self, **kwargs):
            return [
                {
                    "series_id": kwargs["series_id"],
                    "observation_date": "2025-12-31",
                    "value": 1200.0,
                    "currency": "CNY",
                    "source_profile": "100ppi",
                }
            ]

    manager = object.__new__(DataManager)
    manager.research_config = type(
        "Config",
        (),
        {
            "modules": {
                "commodity_market_data": {
                    "special_commodity_market_data": {"enabled": True}
                }
            }
        },
    )()
    manager._require_special_commodity_storage = lambda: Storage()

    context = await manager._get_dcf_special_commodity_context(
        valuation_date="2025-12-31",
        target_currency="CNY",
        business_profile_context={
            "instrument_id": "600001.SH",
            "executable_exposure_mappings": [
                {
                    "source": "approved_company_business_profile",
                    "market_data_family": "special_commodity",
                    "exposure_role": "feedstock_cost",
                    "direction": "negative",
                    "revenue_series_id": None,
                    "cost_series_ids": [
                        "CMD.CN.CHEMICAL.SODA_ASH.SPOT.100PPI.DAILY"
                    ],
                    "spread_ids": [],
                }
            ],
        },
    )

    assert context["status"] == "blocked"
    assert context["commodity_price_assumption"] is None
    assert context["cycle_index_level"] is None
    assert "cost_only_special_commodity_requires_approved_spread" in context[
        "blockers"
    ]


def test_ttm_financial_flows_bridge_and_fail_closed():
    from research.dcf_input_governance import derive_ttm_financial_flows

    def _bundle(period, rev, op, ni, ocf, da=None):
        cf = {"operating_cf": ocf}
        if da is not None:
            cf["depreciation_etc"] = da
        return {
            "report_period": period,
            "revenue": rev,
            "operating_profit": op,
            "net_income": ni,
            "operating_cf": ocf,
            "facts": {"cash_flow_sheet": cf},
        }

    bundles = [
        _bundle("2026-09-30", 900.0, 300.0, 240.0, 280.0, da=None),
        _bundle("2025-12-31", 1000.0, 320.0, 250.0, 310.0, da=50.0),
        _bundle("2025-09-30", 750.0, 240.0, 190.0, 230.0, da=None),
    ]
    ttm = derive_ttm_financial_flows(bundles, selected_report_period="2026-09-30")
    assert ttm["status"] == "success"
    assert ttm["values"]["revenue"] == pytest.approx(1150.0)
    assert ttm["values"]["operating_profit"] == pytest.approx(380.0)
    assert ttm["values"]["net_income"] == pytest.approx(300.0)
    assert ttm["values"]["operating_cf"] == pytest.approx(360.0)
    # Q3 omits indirect CF D&A -> falls back to latest prior annual D&A with lineage
    assert ttm["values"]["depreciation_and_amortization"] == pytest.approx(50.0)
    assert ttm["fields"]["depreciation_and_amortization"]["method"] == "fallback_latest_prior_annual_da"

    incomplete = derive_ttm_financial_flows(
        [_bundle("2026-09-30", 900.0, 300.0, 240.0, 280.0)],
        selected_report_period="2026-09-30",
    )
    assert incomplete["status"] == "unavailable"
    assert "revenue" in incomplete["incomplete_fields"]
    assert "ttm_bridge_incomplete:revenue" in incomplete["warnings"]


def test_tier0_da_nwc_minority_interest_and_dividend_payout_derivation():
    from research.dcf_input_governance import (
        derive_cash_and_debt,
        derive_depreciation_and_amortization,
        derive_dividend_payout_ratio,
        derive_tier0_financial_fields,
        derive_working_capital_change,
    )

    bundles = [
        {
            "report_period": "2025-12-31",
            "facts": {
                "cash_flow_sheet": {
                    "depreciation_etc": 100.0,
                    "amortization_intangible_assets": 20.0,
                    "amortization_long_term_deferred_expenses": 5.0,
                },
                "balance_sheet": {
                    "accounts_receivable": 150.0,
                    "inventory": 100.0,
                    "accounts_payable": 80.0,
                    "taxes_dues": 20.0,
                    "minority_equity": 300.0,
                    "investment_property": 50.0,
                    "total_cash": 500.0,
                    "short_term_loans": 200.0,
                },
                "profit_sheet": {
                    "research_and_development_expenses": 60.0,
                    "financial_interest_expenses": 12.0,
                    "income_tax_expense": 45.0,
                    "profit_total": 300.0,
                    "index_deduct_holder_net_profit": 250.0,
                },
            },
        },
        {
            "report_period": "2024-12-31",
            "facts": {
                "balance_sheet": {
                    "accounts_receivable": 120.0,
                    "inventory": 90.0,
                    "accounts_payable": 70.0,
                    "taxes_dues": 20.0,
                }
            },
        },
    ]

    da = derive_depreciation_and_amortization(bundles, selected_report_period="2025-12-31")
    assert da["status"] == "success"
    assert da["value"] == pytest.approx(125.0)

    nwc = derive_working_capital_change(bundles, selected_report_period="2025-12-31")
    assert nwc["status"] == "success"
    # 2025 NWC = (150+100)-(80+20) = 150; 2024 NWC = (120+90)-(70+20) = 120; delta = 30
    assert nwc["value"] == pytest.approx(30.0)

    bs = derive_cash_and_debt(bundles[0])
    assert bs["minority_interest"] == pytest.approx(300.0)
    assert bs["investment_property"] == pytest.approx(50.0)

    tier0 = derive_tier0_financial_fields(bundles[0])
    assert tier0["values"]["research_and_development"] == pytest.approx(60.0)
    assert tier0["values"]["interest_expense"] == pytest.approx(12.0)
    assert tier0["values"]["income_tax_expense"] == pytest.approx(45.0)
    assert tier0["values"]["pre_tax_profit"] == pytest.approx(300.0)
    assert tier0["values"]["deducted_net_income_parent"] == pytest.approx(250.0)

    payout = derive_dividend_payout_ratio(
        [
            {
                "canonical_event_id": "ca_1",
                "action_type": "dividend",
                "announcement_date": "2026-04-20",
                "effective_date": "2026-05-10",
                "cash_dividend_per_share": 1.0,
            },
            {
                "canonical_event_id": "ca_future",
                "action_type": "dividend",
                "announcement_date": "2026-08-01",
                "effective_date": "2026-08-20",
                "cash_dividend_per_share": 5.0,
            },
        ],
        valuation_date="2026-06-01",
        net_income=200.0,
        shares_outstanding=100.0,
    )
    assert payout["status"] == "success"
    assert payout["value"] == pytest.approx(0.5)
    assert payout["event_count"] == 1


def test_dynamic_wacc_and_simple_growth_engine_retired():
    import research
    import research.valuation_service as valuation_service
    from research.professional_dcf import ProfessionalDcfEngine

    assert not hasattr(research, "SimpleGrowthDcfEngine")
    assert not hasattr(valuation_service, "SimpleGrowthDcfEngine")

    engine = ProfessionalDcfEngine()
    bundle = engine.build_input_bundle(
        instrument={"instrument_id": "600519.SH", "symbol": "600519", "exchange": "SSE"},
        financial_bundle={
            "report_period": "2025-12-31",
            "data_available_date": "2026-04-30",
            "revenue": 1000.0,
            "operating_profit": 500.0,
            "capital_expenditure": 50.0,
            "depreciation_and_amortization": 40.0,
            "change_in_working_capital": 10.0,
            "cash_and_equivalents": 200.0,
            "total_debt": 250.0,
            "minority_interest": 30.0,
            "shares_outstanding": 10.0,
            "income_tax_expense": 75.0,
            "pre_tax_profit": 500.0,
            "interest_expense": 12.5,
        },
        latest_close=75.0,
        valuation_date="2026-05-01",
        overrides={},
    )
    wacc = engine._build_wacc(bundle, {})
    assert wacc["capital_structure_source"] == "market_cap_and_local_debt"
    assert wacc["market_cap"] == pytest.approx(750.0)
    assert wacc["debt_weight"] == pytest.approx(250.0 / 1000.0)
    assert wacc["effective_tax_rate"] == pytest.approx(0.15)
    assert wacc["cost_of_debt"] == pytest.approx(0.05)

    bridge = engine._net_debt_bridge(bundle.financial_facts)
    assert bridge["minority_interest"] == pytest.approx(30.0)
    assert bridge["net_debt"] == pytest.approx(250.0 + 30.0 - 200.0)


@pytest.mark.asyncio
async def test_dcf_readiness_parity_and_broker_pit_cutoff(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from research.dcf_context_assembler import DcfContextAssembler
    from research.dcf_orchestration_service import DcfOrchestrationService

    async def sync_to_thread(fn, /, *args, **kwargs):
        return fn(*args, **kwargs)

    # Broker PIT cutoff test
    class BrokerStorage:
        def get_financial_numeric_facts(self, instrument_id, **kwargs):
            return [
                {
                    "report_period": "2025-12-31",
                    "data_available_date": "2026-03-31",
                    "fact_value": 1000.0,
                    "raw_fact": {"source_profile": "broker_risk_control_report"},
                    "dimensions": {},
                    "updated_at": "2026-03-31T00:00:00",
                },
                {
                    "report_period": "2024-12-31",
                    "data_available_date": "2025-03-31",
                    "fact_value": 800.0,
                    "raw_fact": {"source_profile": "broker_risk_control_report"},
                    "dimensions": {},
                    "updated_at": "2025-03-31T00:00:00",
                },
            ]

    assembler = DcfContextAssembler(hooks={"to_thread": sync_to_thread})
    pit_bundle = assembler._enrich_dcf_bundle_with_broker_risk_control_facts(
        BrokerStorage(),
        "600030.SH",
        {"latest_facts": {}},
        valuation_date="2025-06-01",
    )
    assert pit_bundle["net_capital"] == pytest.approx(800.0)

    # Readiness parity test
    bundles = [
        {
            "instrument_id": "601088.SH",
            "report_period": "2025-12-31",
            "data_available_date": "2026-04-01",
            "revenue": 1000.0,
            "operating_profit": 300.0,
            "net_income": 200.0,
            "equity": 1500.0,
            "facts": {
                "cash_flow_sheet": {"pay_fixed_assets_etc_cash": 100.0},
                "balance_sheet": {"total_cash": 300.0, "short_term_loans": 50.0},
            },
            "latest_facts": {},
        }
    ]
    storage = SimpleNamespace(
        get_financial_statement_bundles=lambda *a, **kw: bundles,
        get_financial_statement_bundle=lambda *a, **kw: bundles[0],
        get_latest_valuation_input=lambda *a, **kw: {"shares_outstanding": 100.0},
        get_industry_membership=lambda *a, **kw: {"sw_l1_name": "食品饮料", "mapping_status": "authoritative"},
    )
    svc = DcfOrchestrationService(
        db_ops=SimpleNamespace(
            get_instrument_by_id=AsyncMock(return_value={"instrument_id": "601088.SH", "symbol": "601088", "exchange": "SSE"}),
        ),
        research_storage_provider=lambda: storage,
        research_config=SimpleNamespace(modules={"valuation": {"enabled": True, "dcf": {"professional": {"enabled": True}}}}),
        hooks={"to_thread": sync_to_thread},
    )
    gaps = await svc.get_research_dcf_input_gaps("601088.SH", model_profile="nonfinancial_fcff.v1", valuation_date="2026-05-01")
    readiness = await svc.get_research_dcf_readiness("601088.SH", valuation_date="2026-05-01")
    assert gaps["ready"] is True
    assert gaps["missing_fields"] == []
    assert readiness["ready"] is True


@pytest.mark.asyncio
async def test_round1_fixes_net_income_parent_ttm_pit_history_and_overwrite():
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from research.dcf_input_governance import derive_ttm_financial_flows
    from research.dcf_orchestration_service import DcfOrchestrationService

    # A-2: net_income_parent TTM bridge (including profit_sheet.parent_holder_net_profit fallback)
    def _q_bundle(period, avail, rev, ni, ni_parent=None, capex=10.0, nwc_ar=50.0, da=None):
        ps = {"revenue": rev, "net_income": ni}
        if ni_parent is not None:
            ps["parent_holder_net_profit"] = ni_parent
        cf = {"operating_cf": ni, "pay_fixed_assets_etc_cash": capex}
        if da is not None:
            cf["depreciation_etc"] = da
        return {
            "report_period": period,
            "data_available_date": avail,
            "revenue": rev,
            "operating_profit": ni,
            "net_income": ni,
            "operating_cf": ni,
            "facts": {
                "profit_sheet": ps,
                "cash_flow_sheet": cf,
                "balance_sheet": {"accounts_receivable": nwc_ar, "total_cash": 100.0, "short_term_loans": 20.0},
            },
            "latest_facts": {
                "capital_expenditure": 999.0,  # stale value must be overwritten (A-4)
                "depreciation_and_amortization": 888.0,
                "change_in_working_capital": 777.0,
            },
        }

    # Include a future filing (2026-12-31, available 2027-04-30) that MUST be filtered out at valuation_date=2026-11-01 (A-3)
    bundles = [
        _q_bundle("2026-12-31", "2027-04-30", 9999.0, 9999.0, ni_parent=9999.0, capex=999.0, nwc_ar=9999.0, da=999.0),
        _q_bundle("2026-09-30", "2026-10-30", 900.0, 300.0, ni_parent=270.0, capex=90.0, nwc_ar=80.0),
        _q_bundle("2025-12-31", "2026-04-20", 1000.0, 320.0, ni_parent=280.0, capex=100.0, nwc_ar=60.0, da=50.0),
        _q_bundle("2025-09-30", "2025-10-30", 750.0, 240.0, ni_parent=210.0, capex=70.0, nwc_ar=55.0),
    ]

    # Direct TTM check including absence of net_income_parent (must not falsely mark incomplete)
    no_parent_ttm = derive_ttm_financial_flows(
        [
            {"report_period": "2026-09-30", "revenue": 900.0, "operating_profit": 300.0, "net_income": 250.0, "operating_cf": 260.0},
            {"report_period": "2025-12-31", "revenue": 1000.0, "operating_profit": 320.0, "net_income": 270.0, "operating_cf": 290.0},
            {"report_period": "2025-09-30", "revenue": 750.0, "operating_profit": 240.0, "net_income": 200.0, "operating_cf": 210.0},
        ],
        selected_report_period="2026-09-30",
    )
    assert "net_income_parent" not in no_parent_ttm["incomplete_fields"]

    async def sync_to_thread(fn, /, *args, **kwargs):
        return fn(*args, **kwargs)

    storage = SimpleNamespace(
        get_financial_statement_bundles=lambda *a, **kw: bundles,
        get_latest_valuation_input=lambda *a, **kw: {"shares_outstanding": 100.0},
        get_industry_membership=lambda *a, **kw: {"sw_l1_name": "银行", "mapping_status": "authoritative"},
    )
    svc = DcfOrchestrationService(
        db_ops=SimpleNamespace(
            get_instrument_by_id=AsyncMock(return_value={"instrument_id": "600036.SH", "symbol": "600036", "exchange": "SSE"}),
        ),
        research_storage_provider=lambda: storage,
        research_config=SimpleNamespace(modules={"valuation": {"enabled": True, "dcf": {"professional": {"enabled": True}}}}),
        hooks={"to_thread": sync_to_thread},
    )
    _, prepared_bundle, _, _ = await svc._prepare_dcf_context(
        storage,
        {"instrument_id": "600036.SH", "symbol": "600036", "exchange": "SSE"},
        "600036.SH",
        target_valuation_date="2026-11-01",
        historical_request=True,
    )

    assert prepared_bundle["report_period"] == "2026-09-30"
    # TTM net_income_parent = 270 + 280 - 210 = 340
    assert prepared_bundle["net_income_parent"] == pytest.approx(340.0)
    assert prepared_bundle["latest_facts"]["net_income_parent"] == pytest.approx(340.0)
    # TTM capex = 90 + 100 - 70 = 120 (overwrites stale 999.0)
    assert prepared_bundle["latest_facts"]["capital_expenditure"] == pytest.approx(120.0)
    # D&A uses 2025-12-31 = 50.0, NOT future 2026-12-31 = 999.0, and overwrites stale 888.0
    assert prepared_bundle["latest_facts"]["depreciation_and_amortization"] == pytest.approx(50.0)
    # ΔNWC YoY = 80 - 55 = 25.0 (overwrites stale 777.0)
    assert prepared_bundle["latest_facts"]["change_in_working_capital"] == pytest.approx(25.0)
    assert prepared_bundle["ttm_financial_flows_context"]["fields"]["depreciation_and_amortization"]["source_periods"]["annual"] == "2025-12-31"
