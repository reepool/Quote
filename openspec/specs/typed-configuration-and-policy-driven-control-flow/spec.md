# typed-configuration-and-policy-driven-control-flow Specification

## Purpose
TBD - created by archiving change introduce-typed-config-and-remove-hardcoded-special-cases. Update Purpose after archive.
## Requirements
### Requirement: All configuration files SHALL be validated fail-fast at startup through typed domain Pydantic schemas
The configuration subsystem MUST define typed Pydantic schemas covering all 14 primary JSON files (`config/00_sys.json` through `config/13_llm.json`) and the 5 policy/catalog JSON files, validate them fail-fast during startup, eliminate duplicate `futures_config`/`fx_config` mirror bridges, and replace untyped `.get_nested(` / `config.get(` lookups across production domains with typed settings objects. Environment overrides MUST follow the canonical `QUOTE_<DOMAIN>_<KEY>` convention while preserving backwards-compatible aliases (emitting structured deprecation warnings) for the 28 pre-existing environment variables; all secrets MUST be injected exclusively via environment/dotenv variables.

#### Scenario: Invalid configuration fails fast with actionable field path before starting services
- **WHEN** a configuration JSON or `QUOTE_*` environment override contains an invalid type, out-of-range threshold, or missing required field
- **THEN** startup fails immediately during `AppRuntime` bootstrap with a clear structured validation error identifying the exact schema path, before opening data sources or scheduling jobs

#### Scenario: Legacy environment variables remain compatible with deprecation warning
- **WHEN** the system boots with legacy environment variables (such as existing Telegram/LLM/company-profile task token variables) without setting the new `QUOTE_*` equivalent
- **THEN** the typed config loader resolves the exact expected runtime value and logs a one-time structured deprecation notice pointing to the canonical `QUOTE_<DOMAIN>_<KEY>` name

### Requirement: Production code SHALL eliminate hardcoded DB paths, default exchange lists, and stock-code literals
Executable production modules MUST obtain all SQLite database paths from typed `DatabaseSettings` (eliminating 30+ hardcoded `data/*.db` strings), obtain exchange sets and market rules from typed `ExchangeRulesSettings` (eliminating 72 hardcoded exchange list literals), and move all 18 production stock-code literals (benchmark index mappings, connectivity probe symbols, and single-stock exceptions such as in `cninfo_non_xdxr_announcements.py`) into controlled configuration/policy tables. Static architecture fitness checks MUST enforce zero executable production stock-code special-case literals outside test/doc/config fixtures.

#### Scenario: Changing a probe symbol or database path requires only configuration changes
- **WHEN** a temporary test environment overrides database paths or data-source probe symbols via typed config / `QUOTE_*` environment variables
- **THEN** all affected storage managers and providers honor the overridden settings with zero fallback to hardcoded `data/*.db` or literal stock codes

### Requirement: Framework control-flow skeletons SHALL contain zero business-specific special cases
Core framework skeletons (`main.py`, `api/app.py`, `api/middleware.py`, `scheduler/scheduler.py`) MUST be domain-agnostic:
1. `main.py` MUST replace `company_profile_only=True` with declarative `RuntimeCapabilities`;
2. `api/app.py` and `api/middleware.py` MUST replace `"annual-report" in path` and `path.endswith("/business-profile")` string matching with explicit route-level `RouteErrorProfile` and declarative dependency metadata while preserving identical `annual_report_error.v1` and trusted-identity behavior;
3. `scheduler/scheduler.py` MUST replace hardcoded imports of `is_retired_operator_entry` with a first-class typed `JobConfig.lifecycle_state` (`active`, `manual_only`, `retired`) handled uniformly by the scheduler engine.

#### Scenario: Framework skeleton AST audit detects zero business-name control-flow branches
- **WHEN** the architecture fitness suite scans `main.py`, `api/app.py`, `api/middleware.py`, and `scheduler/scheduler.py`
- **THEN** zero occurrences of `company_profile_only`, `"annual-report" in path`, or hardcoded business-module retirement imports exist, while annual-report error envelopes (`annual_report_error.v1`), trusted-identity checks, and retired-job refusal notices behave 100% identically

