## 1. Inventory Remaining `DataManager` Responsibilities (`ARCH-10`)

- [x] 1.1 Confirm Stage 2A is archived and zero other active changes hold the single-writer lock on `data_manager.py`.
- [x] 1.2 Generate an exact method inventory of remaining `data_manager.py` methods (research reads vs per-domain orchestration) and map each method to its target domain service and Stage 4B compatibility sunset entry.

## 2. Direct Research Read Routing (`ARCH-10`)

- [x] 2.1 Migrate all remaining `get_research_*` and read-only proxy implementations out of `data_manager.py` into `research/query_service.py` and modular domain `ReadService` classes (each ≤1,500 lines), wiring them into `ApiRuntime`.
- [x] 2.2 Rewire read-only API handlers and internal research callers to invoke the domain `ReadService` / `ResearchQueryService` directly, verifying 100% response and PIT cutoff equivalence offline.

## 3. Extract Remaining Domain Orchestration Services (`ARCH-10`)

- [x] 3.1 Extract financial disclosure/reconciliation/repair, shareholder, industry, and broker risk-control orchestration loops into narrow domain services receiving explicit repository/provider dependencies (zero global `data_manager` imports).
- [x] 3.2 Extract valuation, professional DCF orchestration (including `_dcf_run_cache` and decoupled `_resolve_business_profile_context`), and announcement-asset assembly into dedicated narrow services, verifying zero numeric drift on all `test_professional_dcf*.py` suites.
- [x] 3.3 Extract futures, FX, and special-commodity orchestration loops into lightweight companion orchestration services (strictly without adding lines to the >4,000-line vertical files scheduled for Stage 3A).

## 4. Converge `DataManager` to Thin Facade & Lock Ratchet (`ARCH-10`)

- [x] 4.1 Delete all migrated business implementations from `data_manager.py`, leaving only documented ≤15-line thin forwarding shells and a compatibility sunset inventory targeting Stage 4B.
- [x] 4.2 Lower `data_manager.py` in `tests/architecture/ratchet_baseline.json` (confirming ≥80% net business line reduction from `b9365521`'s 38,776 lines) and add a thin-facade fitness check blocking new business loops in `data_manager.py`.

## 5. Verification, Production Cutover & Archive

- [x] 5.1 Run `make check-arch`, `make test-golden`, and cross-domain read/write regression suites offline under `scripts/quote_dev_env.sh`.
- [ ] 5.2 Execute production cutover SOP (§6.2): verify no-write resolution for 100% active/manual jobs, quiet-window restart, and one full natural daily scheduling cycle observation. *(Offline no-write resolution verified for all 89/89 scheduler jobs with 0 missing handlers; live quiet-window restart and 1-day observation pending production ops window.)*
- [x] 5.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-10` -> `archived`), validate with `openspec validate decompose-data-manager-into-domain-services --strict`, and archive the change.
