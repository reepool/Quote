## 1. Typed Configuration Schemas & Fail-Fast Startup Validation (`ARCH-18`)

- [x] 1.1 Inventory all keys across the 14 primary JSON configs (`00_sys.json`～`13_llm.json`), 5 policy/catalog JSONs, and 28 existing environment variables; create modular Pydantic v2 schemas under `config/schemas/` (each ≤800 lines) unified into `AppSettings`.
- [x] 1.2 Implement `config/schemas/env_compat.py` enforcing canonical `QUOTE_<DOMAIN>_<KEY>` overrides with backwards-compatible aliases and one-time deprecation warnings for all 28 legacy env vars, ensuring secrets remain strictly env-injected.
- [x] 1.3 Wire fail-fast `AppSettings` validation into `AppRuntime` bootstrap and add a `python main.py config-check` CLI command; eliminate duplicate `futures_config`/`fx_config` mirror bridges and verify all 19 live `config/*.json` files validate cleanly with zero errors.

## 2. Eliminate Production Hardcoding (`ARCH-18`)

- [x] 2.1 Replace all 30+ hardcoded `data/*.db` paths in production code with typed `DatabaseSettings` fields and add an AST fitness check banning new hardcoded `data/*.db` literals.
- [x] 2.2 Consolidate all 72 hardcoded exchange default lists into typed `ExchangeRulesSettings` and move all 18 production stock-code literals (benchmark mappings, provider probe symbols, and single-stock exceptions including `data_sources/cninfo_non_xdxr_announcements.py`) into declarative config/policy JSON files.
- [x] 2.3 Systematically migrate production `.get_nested(` (86 sites) and `config.get(` (460 sites) calls to typed `AppSettings` attributes and verify timeouts, retries, batch sizes, and thresholds are all configurable.

## 3. Eliminate Framework Control-Flow Special Cases (`ARCH-19`)

- [x] 3.1 Replace `company_profile_only=True` in `main.py` (`L78`, `L1273`) with declarative `RuntimeCapabilities` from `runtime/bootstrap.py`.
- [x] 3.2 Introduce declarative route metadata (`QuoteAPIRoute` / `RouteErrorProfile` & declarative auth/rate-limit profiles) in `api/app.py` and `api/middleware.py`, removing `"annual-report" in path` and `endswith("/business-profile")` string matching while keeping `annual_report_error.v1` and trusted-identity behavior 100% identical.
- [x] 3.3 Elevate `lifecycle_state` (`active` / `manual_only` / `retired`) and retired-job migration notices into typed `SchedulerSettings`, removing the hardcoded import of `is_retired_operator_entry` in `scheduler/scheduler.py:112-116`.
- [x] 3.4 Add static AST fitness gates asserting zero production stock-code special-case literals and zero business-name control-flow branches in `main.py`, `api/app.py`, `api/middleware.py`, and `scheduler/scheduler.py`.

## 4. Verification, Production Cutover & Archive

- [x] 4.1 Run `python main.py config-check`, `make check-arch`, `make test-golden`, and config/API/middleware/scheduler/data-source regression suites offline under `scripts/quote_dev_env.sh`.
- [ ] 4.2 Execute production cutover SOP (§6.2): validate live config copy with `config-check`, perform quiet-window restart, and observe one natural daily scheduling cycle plus annual-report API error-handling verification. *(Offline verification completed via `python main.py config-check --json` + 206 Round-1 & 76 Round-2 tests; live production quiet-window restart & 24h observation deferred to operator cutover window.)*
- [x] 4.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-18`, `ARCH-19` -> `archived`), validate with `openspec validate introduce-typed-config-and-remove-hardcoded-special-cases --strict`, and archive the change.
