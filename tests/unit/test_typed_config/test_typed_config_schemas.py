"""Offline unit tests for typed Pydantic v2 config schemas, env compat, and ConfigManager."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from config.schemas import (
    AppSettings,
    ConfigValidationError,
    ExchangeRulesSettings,
    LEGACY_ENV_ALIASES,
    PRODUCTION_DB_DOMAINS,
    RetiredJobNotice,
    SchedulerSettings,
    build_app_settings,
    reset_deprecation_warnings,
    resolve_env_value,
    validate_config_directory,
)
from data_sources.cninfo_non_xdxr_announcements import (
    EXPECTED_DECISION_COUNT,
    EXPECTED_MANIFEST_HASH,
    decision_manifest_hash,
)
from utils.config_manager import ConfigurationError, UnifiedConfigManager

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = REPO_ROOT / "config"


@pytest.mark.unit
def test_validate_live_config_directory_zero_errors():
    settings = validate_config_directory(CONFIG_DIR, env={})
    assert isinstance(settings, AppSettings)

    # All 7 production SQLite DB domains explicitly resolved
    domain_paths = settings.database.all_domain_paths()
    assert tuple(domain_paths.keys()) == PRODUCTION_DB_DOMAINS
    for domain, path in domain_paths.items():
        assert path.endswith(f"{domain}.db"), (domain, path)

    # Exchange rules explicitly expose typed lists
    rules = settings.exchange_rules
    assert isinstance(rules, ExchangeRulesSettings)
    assert rules.a_share_exchanges == ["SSE", "SZSE", "BSE"]
    assert rules.default_exchanges == ["SSE", "SZSE", "BSE"]
    assert rules.cninfo_canonical_exchanges == ["SSE", "SZSE", "BSE"]
    assert rules.hkex_exchanges == ["HKEX"]
    assert rules.us_exchanges == ["NASDAQ", "NYSE"]

    # Scheduler jobs loaded with derived lifecycle_state
    assert len(settings.scheduler.jobs) > 0
    for job in settings.scheduler.jobs.values():
        assert job.lifecycle_state in {"active", "manual_only", "retired"}

    # All 5 existing policy JSONs + 2 new declarative JSONs loaded
    assert settings.policies.canonical_factor_source_overrides is not None
    assert settings.policies.a_share_code_lineage is not None
    assert settings.policies.backtest_data_resources is not None
    assert settings.policies.backtest_data_rollout is not None
    assert settings.policies.listed_broker_dealer_scope is not None
    assert settings.policies.market_benchmarks is not None
    assert settings.policies.corporate_action_rules is not None

    # Futures and FX are independent canonical domains (no mirror in research.modules)
    assert "commodity_market_data" not in settings.research.modules
    assert "fx_market_data" not in settings.research.modules
    assert settings.futures.storage.database == "data/futures.db"
    assert settings.fx.storage.database == "data/fx.db"


@pytest.mark.unit
def test_corporate_action_rules_manifest_hash_exact_match():
    rules_path = CONFIG_DIR / "corporate_action_rules.json"
    raw = json.loads(rules_path.read_text(encoding="utf-8"))
    settings = validate_config_directory(CONFIG_DIR, env={})
    policy = settings.policies.corporate_action_rules
    assert policy is not None
    assert len(policy.frozen_decisions) == EXPECTED_DECISION_COUNT
    assert policy.manifest_hash() == EXPECTED_MANIFEST_HASH
    assert decision_manifest_hash(raw["frozen_decisions"]) == EXPECTED_MANIFEST_HASH

    # Tampering must fail fast with actionable error
    tampered = json.loads(json.dumps(raw))
    tampered["frozen_decisions"][0]["expected_title"] = "tampered title"
    with pytest.raises(ConfigValidationError, match="corporate_action_rules.json"):
        build_app_settings(
            {},
            policy_payloads={"corporate_action_rules.json": tampered},
            env={},
        )


@pytest.mark.unit
def test_market_benchmarks_registry_contents():
    settings = validate_config_directory(CONFIG_DIR, env={})
    benchmarks = settings.policies.market_benchmarks
    assert benchmarks is not None
    assert benchmarks.default_risk_benchmark == "000300.SH"
    for code in ("000300.SH", "000905.SH", "000016.SH", "000001.SH", "399001.SZ", "399006.SZ", "000688.SH", "HSI.HK"):
        assert code in benchmarks.benchmarks
    assert benchmarks.benchmarks["000300.SH"].baostock_constituent_query == "query_hs300_stocks"


@pytest.mark.unit
def test_invalid_config_fails_fast_with_exact_field_path():
    with pytest.raises(ConfigValidationError) as exc_info:
        build_app_settings(
            {
                "api_config": {"port": 99999, "workers": 0, "report_send_timeout_seconds": -5},
                "monitor_config": {"alert_thresholds": {"max_failure_rate": 1.5}},
                "logging_config": {"level": "TRACE"},
                "data_config": {"batch_size": "not_an_int"},
            },
            env={},
        )
    msg = str(exc_info.value)
    assert "api_config.port" in msg
    assert "api_config.workers" in msg
    assert "api_config.report_send_timeout_seconds" in msg
    assert "monitor_config.alert_thresholds.max_failure_rate" in msg
    assert "logging_config.level" in msg
    assert "data_config.batch_size" in msg


@pytest.mark.unit
def test_invalid_env_override_fails_fast():
    with pytest.raises(ConfigValidationError) as exc_info:
        build_app_settings(
            {},
            env={"QUOTE_API_PORT": "not_a_number"},
        )
    assert "api_config.port" in str(exc_info.value)
    assert "QUOTE_API_PORT" in str(exc_info.value)


@pytest.mark.unit
def test_missing_required_policy_field_fails_fast():
    with pytest.raises(ConfigValidationError) as exc_info:
        build_app_settings(
            {},
            policy_payloads={
                "listed_broker_dealer_scope.json": {
                    "schema_version": "listed_broker_dealer_scope.v1",
                    # missing data_as_of and source_policy
                    "entries": [],
                }
            },
            env={},
        )
    msg = str(exc_info.value)
    assert "policies.listed_broker_dealer_scope.json.data_as_of" in msg
    assert "policies.listed_broker_dealer_scope.json.source_policy" in msg


@pytest.mark.unit
def test_env_precedence_and_one_time_legacy_deprecation_warning(caplog):
    reset_deprecation_warnings()
    assert len(LEGACY_ENV_ALIASES) >= 28

    # 1. Legacy alias resolves and emits exactly ONE warning per process
    legacy_env = {"API_PORT": "9001", "DATABASE_PATH": "data/custom_quotes.db"}
    with caplog.at_level(logging.WARNING, logger="Config.Env"):
        settings_a = build_app_settings(
            {"api_config": {"port": 8000}},
            env=legacy_env,
        )
        settings_b = build_app_settings(
            {"api_config": {"port": 8000}},
            env=legacy_env,
        )

    assert settings_a.api.port == 9001
    assert settings_b.api.port == 9001
    assert settings_a.database.quotes_db_path == "data/custom_quotes.db"
    assert settings_a.database.db_path == "data/custom_quotes.db"

    port_warnings = [rec for rec in caplog.records if "API_PORT" in rec.message]
    db_warnings = [rec for rec in caplog.records if "DATABASE_PATH" in rec.message]
    assert len(port_warnings) == 1
    assert "QUOTE_API_PORT" in port_warnings[0].message
    assert len(db_warnings) == 1
    assert "QUOTE_DATABASE_QUOTES_DB_PATH" in db_warnings[0].message

    # 2. Canonical QUOTE_* strictly beats legacy alias
    val, matched = resolve_env_value(
        "QUOTE_API_PORT",
        env={"QUOTE_API_PORT": "9100", "API_PORT": "9001"},
        warn_on_legacy=True,
    )
    assert val == "9100"
    assert matched == "QUOTE_API_PORT"


@pytest.mark.unit
def test_scheduler_lifecycle_state_and_retired_jobs():
    scheduler = SchedulerSettings.model_validate({
        "jobs": {
            "active_job": {"enabled": True, "manual_only": False},
            "manual_job": {"enabled": True, "manual_only": True},
            "disabled_job": {"enabled": False, "manual_only": False},
            "explicit_retired": {"enabled": True, "lifecycle_state": "retired"},
        },
        "retired_jobs": {
            "legacy_entry": RetiredJobNotice(
                replacement="company_profile_common_core",
                message="is disconnected; use company_profile_common_core",
            ).model_dump(),
        },
    })
    assert scheduler.resolve_job_lifecycle("active_job") == "active"
    assert scheduler.resolve_job_lifecycle("manual_job") == "manual_only"
    assert scheduler.resolve_job_lifecycle("disabled_job") == "active"
    assert scheduler.resolve_job_lifecycle("explicit_retired") == "retired"
    assert scheduler.resolve_job_lifecycle("legacy_entry") == "retired"
    notice = scheduler.get_retired_notice("legacy_entry")
    assert notice is not None
    assert notice.replacement == "company_profile_common_core"


@pytest.mark.unit
def test_config_manager_typed_api_and_backward_compatibility(tmp_path):
    manager = UnifiedConfigManager(str(CONFIG_DIR))
    settings = manager.validate_settings(strict=True)
    assert settings is manager.get_settings()

    # No duplicate mirror bridges left on UnifiedConfigManager
    assert not hasattr(manager, "_apply_independent_futures_config")
    assert not hasattr(manager, "_apply_independent_fx_config")
    assert "commodity_market_data" not in manager.get_nested("research_config.modules", {})
    assert "fx_market_data" not in manager.get_nested("research_config.modules", {})

    # New typed helpers
    assert manager.get_database_path("quotes") == "data/quotes.db"
    assert manager.get_database_path("futures") == "data/futures.db"
    assert manager.get_database_path("fx") == "data/fx.db"
    with pytest.raises(KeyError, match="Unknown database domain"):
        manager.get_database_path("nonexistent_domain")

    rules = manager.get_exchange_rules()
    assert isinstance(rules, ExchangeRulesSettings)
    assert "SSE" in rules.a_share_exchanges
    assert "SSE" in rules.exchange_mapping

    # Historical API compatibility preserved
    assert manager.get("api_config") is not None
    assert manager.get_nested("api_config.port") == 8000
    assert manager.get_research_config().modules["commodity_market_data"]["storage"]["database"] == "data/futures.db"
    assert manager.get_research_config().modules["fx_market_data"]["storage"]["database"] == "data/fx.db"
    assert manager.get_llm_config().enabled is True

    # Mutation invalidates cached typed settings
    manager.set_nested("api_config.port", 8888)
    assert manager.get_settings().api.port == 8888

    # Duplicate llm owner rejected cleanly with ConfigurationError
    (tmp_path / "01_a.json").write_text(json.dumps({"llm": {"enabled": False}}), encoding="utf-8")
    (tmp_path / "02_b.json").write_text(json.dumps({"llm": {"enabled": True}}), encoding="utf-8")
    with pytest.raises(ConfigurationError, match="multiple owners"):
        UnifiedConfigManager(str(tmp_path))
