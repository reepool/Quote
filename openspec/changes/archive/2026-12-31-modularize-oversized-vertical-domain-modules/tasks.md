## 1. Company-Profile Post-Retirement Modularization & Phase 2 Guardrails (`ARCH-17`)

- [x] 1.1 Record baseline AST imports and run golden Phase 1 company-profile verification (`5,275/5,275` read index sample check, `run_company_profile_annual_batch(dry_run=True)`, and `test_company_profile*.py`) confirming zero mutations and zero LLM calls.
- [x] 1.2 Split `research/company_profile/work_infra.py` (3,170L) into focused storage, stage-queue, and shared-asset-registration modules (each ≤1,500L) and `reads.py` (2,679L) into read-index, query-projection, and plan/export modules.
- [x] 1.3 Split `workpaper_review.py` (2,724L), `workpaper.py` (2,268L), `batch_service.py` (2,263L), and `operations.py` (1,743L) into cohesive submodules ≤1,500L each while preserving zero legacy `business_profile_*` reachability.
- [x] 1.4 Add Phase 2 architecture guardrails to `tests/architecture/test_architecture_fitness.py` prohibiting company-profile business backflow into `data_manager.py`, `scheduler/tasks.py`, or `api/routes.py`.

## 2. Modularize Special Commodity, Futures & Official Futures (`ARCH-16`)

- [x] 2.1 Decompose `research/special_commodity_market_data.py` (10,969L) into `research/special_commodity/` submodules (`models`, `policies`, `repository`, `series_catalog`, `policy_discovery`, `price_sync`, `calendar_governance`, `read_service`, `service`, each ≤1,500L) with thin compatibility re-exports at the original path.
- [x] 2.2 Decompose `research/futures_market_data.py` (10,098L) and `research/providers/official_futures.py` (4,499L) into `research/futures/` and `research/providers/official_futures/` packages reusing `SqliteStoreHelper` and passing all futures unit/governance/calendar tests.

## 3. Modularize Announcement Assets, Professional DCF, FX & `source_factory.py` (`ARCH-16`)

- [x] 3.1 Split `research/announcement_assets/repository.py` (5,329L / 118 methods) by table family and lifecycle responsibility into narrow repository modules (≤1,500L each) with a thin compatibility facade.
- [x] 3.2 Decompose `research/professional_dcf.py` (4,142L) into `research/dcf/` (`models`, `assumptions`, `valuation_engine`, `sensitivity`, `projection`) verifying 0 numeric drift across all `test_professional_dcf*.py` suites.
- [x] 3.3 Decompose `research/fx_market_data.py` (4,011L) into `research/fx/` submodules and slim `data_sources/source_factory.py` (2,652L) by extracting `source_registry.py`, `source_router.py`, and `source_circuit_breaker.py` (each ≤1,500L).

## 4. Tighten Fitness Baselines, Production Cutover & Archive

- [x] 4.1 Remove all decomposed files from the oversized-file allowlist in `tests/architecture/ratchet_baseline.json` and verify `make check-arch`, `make test-golden`, and all affected domain test suites pass 100% offline under `scripts/quote_dev_env.sh`.
- [ ] 4.2 Execute production cutover SOP (§6.2): verify no-write resolution for all jobs, quiet-window restart, and one natural scheduling cycle observation across futures, FX, special commodities, announcement assets, DCF, and company-profile reads. *(Offline no-write resolution verified for all 89/89 scheduler jobs with 0 missing handlers and Phase 1 company-profile read-only check passed; live quiet-window restart and 1-day observation pending production ops window.)*
- [x] 4.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-16`, `ARCH-17` -> `archived`), validate with `openspec validate modularize-oversized-vertical-domain-modules --strict`, and archive the change.
