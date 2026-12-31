## 1. Golden Baseline & Domain Package Skeleton (`ARCH-11`)

- [x] 1.1 Confirm Stage 1B is archived and zero other active changes hold the single-writer lock on `data_manager.py`.
- [x] 1.2 Freeze an offline golden parity test suite under `tests/unit/` covering `a-share-announcement-xdxr-triage`, official reference-price adjustment factors & shareholder-return backtest mode (`13e0d6bb`/`13e1d833`), `hkex-adjustment-factors`, and asymmetric review overrides using temporary SQLite DBs under `data/QuoteBak`.
- [x] 1.3 Create the `corporate_actions/` package skeleton (`models.py`, `state_machine.py`, `policies.py`) encoding the explicit five-stage transition table (`Observation -> Resolution -> Review -> Canonical Promotion -> Factor Rebuild/Read`) with zero imports of global `data_manager`.

## 2. Extract Factor Rebuild/Read, Review & Canonical Promotion (`ARCH-11`, `ARCH-10`)

- [x] 2.1 Extract adjustment-factor rebuild, cache invalidation, official reference-price/shareholder-return mode calculation, and read projections into `corporate_actions/factor_service.py` and `corporate_actions/read_service.py`, verifying zero numeric drift against golden fixtures.
- [x] 2.2 Extract manual review, batch review, asymmetric override, and canonical selection/promotion logic into `corporate_actions/review_service.py` and `corporate_actions/promotion_service.py`, enforcing `state_machine.py` transition checks.

## 3. Decompose `cninfo_corporate_action_llm.py` & Extract Resolution / Observation (`ARCH-11`)

- [x] 3.1 Decompose `data_sources/cninfo_corporate_action_llm.py` (3,699 lines) into focused modules (<1,500 lines each) separating prompt/schema contracts, `utils/llm/` dual-pool gateway invocation, structured parsing/validation, and resolution orchestration, preserving dual-pool routing and manual/budget guardrails.
- [x] 3.2 Extract `corporate_actions/resolution_service.py` and `corporate_actions/observation_service.py`, ensuring `data_sources/cninfo_*.py` modules perform only upstream protocol fetching and document/announcement parsing with zero canonical write ownership.

## 4. Shrink `DataManager` by ~48.9% & Rewire Callers (`ARCH-10`)

- [x] 4.1 Delete the migrated ~18,896 lines of corporate-action and adjustment-factor implementation from `data_manager.py`, leaving only documented ≤15-line forwarding wrappers, and lower the `data_manager.py` line ratchet in `tests/architecture/ratchet_baseline.json`.
- [x] 4.2 Rewire API corporate-action review/query endpoints and scheduler corporate-action tasks to call `corporate_actions/` services directly while keeping existing job IDs, schedules, and API contracts unchanged.

## 5. Verification, Production Cutover & Archive

- [x] 5.1 Run `make check-arch`, `make test-golden`, and the full corporate-action / CNInfo / TDX / HKEX / backtest factor test suites offline under `scripts/quote_dev_env.sh`, confirming zero numeric drift and all new/split files within line ceilings.
- [ ] 5.2 Execute production cutover SOP (§6.2): no-write job resolution check for all 15+ corporate-action jobs, quiet-window restart, and post-cutover observation through both daily CNInfo sync and weekly TDX refresh. *(Offline no-write resolution verified for all 16/16 corporate-action jobs with 0 missing handlers; live quiet-window restart and post-cutover observation pending production ops window.)*
- [x] 5.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-11` -> `archived`, `ARCH-10` Stage 2A milestone recorded), validate with `openspec validate extract-corporate-actions-domain-and-state-flow --strict`, and archive the change.
