# Stage 4B Sunset Audit & Dynamic SQL Whitelist Summary

> **Scope**: `ARCH-22` (Dynamic SQL identifier whitelist gate) and `ARCH-24` Tasks 4.1–4.2 (compatibility facade AST caller audit and `scripts/dev_validation/` obsolete script cleanup).
>
> **Note on baseline count**: At task start, `scripts/dev_validation/` contained **51 files** total (49 Python scripts + `__init__.py` + `README.md`), rather than 52. All 51 files are accounted for below.

---

## 1. Dynamic SQL Identifier Whitelist Gate (`ARCH-22`)

Added `test_gate_dynamic_sql_identifiers_whitelisted` to `tests/architecture/test_architecture_fitness.py`.

### Scan Results (All Production Roots)

- **Direct dynamic SQL calls scanned**: 172 across 43 files (`171` f-strings, `1` `.format()`, `0` `%`-format) in `.execute(...)`, `.executemany(...)`, `.text(...)`, and `text(...)`.
- **Raw external/request variable injections** (`request.`, `params.`, `query_params`, `user_input`): **0**.
- **Automatically permitted safe patterns**:
  - Value placeholder builders (e.g., `IN ({placeholders})`) outside identifier clauses.
  - Explicit identifier quoting helper calls (`_quote_ident(...)`, e.g., `research/repositories/empty_table_pruner.py`).
  - Module-level uppercase constant identifiers (e.g., `LEGACY_STATE_TABLE`, `LEGACY_AUDIT_TABLE`, `RESEARCH_LEGACY_VIEW_NAME`).
- **Audited pre-existing internal identifier sites** (frozen in `_DYNAMIC_SQL_AUDITED_SITES`, **16 files**):
  - `database/connection.py` (`index_name`, `table_name`) — internal schema migration loops over `additive_columns` and quote-escaped `sqlite` index metadata.
  - `research/announcement_assets/schema_store.py` (`table`) — DDL helpers over `OBSOLETE_TABLES` / `OBSOLETE_COLUMNS`.
  - `research/backtest_data/corporate_action_projection.py` (`table`) — internal `_fetch_optional` guarded by `sqlite_master` existence check and static callers.
  - `research/backtest_data/probes.py` (`table`) — read-only probe validating `table.replace('_', '').isalnum()` and `sqlite_master`.
  - `research/backtest_data/quote_store.py` (`table`) — closed 4-table literal tuple.
  - `research/change_watermarks.py` (`table_name`) — validates `table_name.replace('_', '').isalnum()`.
  - `research/financial_available_date_backfill.py` (`table_name`) — intersected `CORE_FACT_TABLES` constant and `sqlite_master`.
  - `research/industry_standard_operations.py` (`table`) — closed `INDUSTRY_STANDARD_TABLES` constant.
  - `research/migrations/announcement_legacy_cleanup.py` (`table_name`) — closed `(LEGACY_STATE_TABLE, LEGACY_AUDIT_TABLE)` tuple.
  - `research/repositories/financial_tier_repository.py` (`source_table`, `table_name`, `target_table`) — validated via `_assert_financial_table_name()`.
  - `research/repositories/financial_write_repository.py` (`table_name`, `.format():_INDICATOR_UPSERT_SQL_TEMPLATE.format(table_name=table_name)`) — tier-mapped or validated via `_assert_financial_table_name()`.
  - `research/repositories/industry_repository.py` (`table`) — closed local list of industry table literals.
  - `research/repositories/research_core_repository.py` (`table_name`) — validated against explicit `allowed_tables` sets.
  - `research/repositories/schemas/common.py` (`table_name`) — internal DDL migration helpers called with literal table names.
  - `research/repositories/schemas/research_schema.py` (`table_name`) — closed `_BITEMPORAL_TABLES` constant.
  - `research/storage.py` (`self.quotes_db_alias`, `table_name`) — closed domain table-name sets and internal `quotes_db_alias`.

Any new unguarded dynamic SQL identifier interpolation (including inside already-audited files), unaudited `.format()`/`%`-format SQL, or raw external variable injection fails the gate immediately.

---

## 2. Compatibility Facade AST Caller Audit (`ARCH-24` Task 4.1)

Counts represent distinct `.py` files containing an AST `import` or `from ... import` targeting the module (excluding the target file itself).

| File | Lines | Production Callers | Test Callers | Status / Sunset Disposition |
|---|---:|---:|---:|---|
| `data_manager.py` | 4,042 | 15 | 48 | **Retain thin facade** — active wiring across API, runtime, scheduler, task manager, and research scripts. Keep locked by `ARCH-10` thin-facade gate until post-observation caller migration. |
| `research/storage.py` | 1,681 | 24 | 50 | **Retain thin facade** — heavily imported across research sync/query services and tests. |
| `database/operations.py` | 797 | 5 | 30 | **Retain thin facade** — still imported by `data_manager.py`, `corporate_actions/`, `data_sources/source_factory.py`, `database/__init__.py`, and 30 test modules. |
| `scheduler/tasks.py` | 299 | 3 | 42 | **Retain thin facade** — entry point for `main.py`, `scheduler/monitor.py`, and `scheduler/scheduler.py`. |
| `api/routes.py` | 125 | 1 | 23 | **Retain thin router assembly** — mounted by `api/app.py` and exercised by 23 API test suites. |
| `api/models.py` | 74 | 0 | 9 | **Candidate for post-observation deprecation** — zero production callers; retained for now due to 9 active test imports (`test_api/*`, `test_company_profile_retirement_gate.py`). |
| `utils/task_manager/handlers.py` | 35 | 1 | 7 | **Retain composite facade** — imported by `utils/task_manager/task_manager.py` and 7 tests. |
| `research/professional_dcf.py` | 22 | 2 | 1 | **Retain re-export shim** — imported by `research/dcf_orchestration_service.py` and `research/valuation_service.py`. |
| `research/fx_market_data.py` | 94 | 3 | 4 | **Retain re-export shim** — imported by `data_manager.py`, `research/dcf_context_assembler.py`, and `research/fx_and_commodity_orchestration_service.py`. |
| `research/futures_market_data.py` | 191 | 11 | 5 | **Retain re-export shim** — active imports across `data_manager.py`, `research/futures_orchestration_service.py`, and futures providers. |
| `research/special_commodity_market_data.py` | 307 | 2 | 4 | **Retain re-export shim** — imported by `data_manager.py` and `research/fx_and_commodity_orchestration_service.py`. |
| `research/providers/official_futures.py` | 100 | 5 | 3 | **Retain re-export shim** — imported by `research/futures/*` and `scheduler/adapters/market_data_futures.py`. |

**Summary**:
- **11 of 12** facades/shims still have active production callers (1 to 24 each) and must remain thin compatibility facades until their callers are migrated post-observation.
- **1 of 12** (`api/models.py`) has **0 production callers** and is the first candidate for deprecation once its 9 test imports switch to domain schema modules.
- No production code was removed in this pass.

---

## 3. `scripts/dev_validation/` Audit & Cleanup (`ARCH-24` Task 4.2)

Every file in `scripts/dev_validation/` was scanned for references across `docs/`, `tests/`, `Makefile`, `scripts/` (including `scripts/dev_validation/README.md`), `openspec/` (active and archived), root files, `.github/`, `config/`, and all production `.py` files using both Python regex scanning and `git grep -w`.

### Classification Summary

- **Total files audited**: 51
- **`retained_operator`**: 36 (active reference in docs, tests, scripts/`README.md`, or production doc/CLI note)
- **`retained_archive_ref`**: 2 (referenced only in `openspec/changes/archive/`; preserved for audit trail)
- **`meta`**: 2 (`__init__.py`, `README.md`; preserved)
- **`obsolete_deleted`**: **11** (strictly zero references anywhere across the repository; deleted in this task, removing **1,235 lines** of unreferenced one-off scratch/probe scripts)

### Complete 51-File Table

| Filename | Lines | Classification | Reference Count | Reference Breakdown | Action |
|---|---:|---|---:|---|---|
| `__init__.py` | 3 | `meta` | 0 | package marker | retain |
| `README.md` | 32 | `meta` | 0 | directory index | retain |
| `apply_cninfo_blocker_operator_decisions.py` | 691 | `retained_operator` | 2 | `tests:1, scripts:1` | retain |
| `apply_cninfo_final_archive_gap_decisions.py` | 347 | `retained_operator` | 2 | `tests:1, scripts:1` | retain |
| `apply_cninfo_final_eight_operator_decisions.py` | 794 | `retained_operator` | 2 | `tests:1, scripts:1` | retain |
| `apply_cninfo_manual_asymmetric_overrides.py` | 220 | `retained_operator` | 1 | `scripts:1` (`README.md`) | retain |
| `apply_cninfo_non_xdxr_announcement_decisions.py` | 414 | `retained_operator` | 1 | `tests:1` | retain |
| `apply_cninfo_prelisting_archive_decisions.py` | 979 | `retained_operator` | 3 | `tests:1, scripts:2` | retain |
| `apply_cninfo_tdx_asymmetric_operator_approvals.py` | 272 | `retained_operator` | 1 | `scripts:1` (`README.md`) | retain |
| `audit_a_share_xdxr_reconciliation.py` | 133 | `obsolete_deleted` | 0 | none | **deleted** |
| `audit_financial_numeric_fact_coverage.py` | 76 | `retained_operator` | 8 | `prod:1, docs:2, tests:1, scripts:1, openspec_archive:3` | retain |
| `audit_hkex_lifecycle_official_coverage.py` | 79 | `obsolete_deleted` | 0 | none | **deleted** |
| `audit_sina_ths_financial_mapping.py` | 77 | `retained_operator` | 2 | `tests:1, scripts:1` | retain |
| `backfill_broker_risk_control_reports.py` | 145 | `retained_operator` | 5 | `docs:4, tests:1` | retain |
| `backfill_futures_official_calendar.py` | 416 | `retained_operator` | 2 | `docs:2` | retain |
| `benchmark_llm_orchestration.py` | 295 | `retained_archive_ref` | 1 | `openspec_archive:1` | retain |
| `benchmark_llm_orchestration_live.py` | 547 | `retained_operator` | 1 | `tests:1` | retain |
| `benchmark_pdf_native_parallelism.py` | 62 | `obsolete_deleted` | 0 | none | **deleted** |
| `check_announcement_legacy_residue.py` | 275 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `compare_official_financial_source_profiles_live.py` | 804 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `discover_futures_official_coverage.py` | 179 | `obsolete_deleted` | 0 | none | **deleted** |
| `evaluate_pdf_native_promotion.py` | 40 | `obsolete_deleted` | 0 | none | **deleted** |
| `evaluate_pdf_page_recovery.py` | 75 | `retained_operator` | 1 | `tests:1` | retain |
| `export_cninfo_resolution_blockers.py` | 906 | `retained_operator` | 1 | `scripts:1` (`README.md`) | retain |
| `export_financial_mapping_review.py` | 485 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `import_financial_mapping_review.py` | 273 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `live_audit_sina_ths_local_core.py` | 132 | `retained_operator` | 5 | `docs:2, tests:1, openspec_archive:2` | retain |
| `prepare_sina_ths_local_core_import_manifest.py` | 148 | `retained_operator` | 5 | `docs:2, tests:1, scripts:1, openspec_archive:1` | retain |
| `probe_backtest_data_resources.py` | 57 | `obsolete_deleted` | 0 | none | **deleted** |
| `probe_baostock_index_constituent_history.py` | 117 | `obsolete_deleted` | 0 | none | **deleted** |
| `probe_cninfo_headed_chrome_access.py` | 130 | `retained_operator` | 2 | `tests:1, openspec_archive:1` | retain |
| `probe_futures_proxy_patch_access.py` | 348 | `retained_operator` | 1 | `docs:1` | retain |
| `probe_gfex_rate_limit_threshold.py` | 204 | `retained_operator` | 1 | `docs:1` | retain |
| `probe_official_announcements.py` | 932 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `probe_official_financial_filings.py` | 1,206 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `probe_sse_official_period_availability.py` | 512 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `reconcile_cninfo_asymmetric_tdx_matches.py` | 54 | `retained_operator` | 1 | `scripts:1` (`README.md`) | retain |
| `reproduce_akshare_proxy_patch_shareholder_block.py` | 162 | `obsolete_deleted` | 0 | none | **deleted** |
| `run_financial_disclosure_targeted_smoke.py` | 106 | `retained_operator` | 1 | `docs:1` | retain |
| `validate_cninfo_top10_shareholders_live.py` | 306 | `retained_archive_ref` | 1 | `openspec_archive:1` | retain |
| `validate_common_llm_gateway_live.py` | 154 | `retained_operator` | 4 | `docs:2, openspec_archive:2` | retain |
| `validate_dce_official_browser_probe.py` | 73 | `obsolete_deleted` | 0 | none | **deleted** |
| `validate_futures_market_data_smoke.py` | 343 | `retained_operator` | 3 | `docs:2, tests:1` | retain |
| `validate_hkex_lifecycle_write_on_copy.py` | 399 | `retained_operator` | 1 | `docs:1` | retain |
| `validate_index_constituent_history_tempdb.py` | 247 | `obsolete_deleted` | 0 | none | **deleted** |
| `validate_shareholder_incremental_scan.py` | 86 | `obsolete_deleted` | 0 | none | **deleted** |
| `validate_sina_ths_local_core_dryrun.py` | 173 | `retained_operator` | 4 | `prod:1, docs:2, tests:1` | retain |
| `validate_sse_official_financial_json_batches_live.py` | 150 | `retained_operator` | 3 | `docs:2, scripts:1` | retain |
| `validate_sse_official_financial_json_live.py` | 125 | `retained_operator` | 2 | `docs:1, tests:1` | retain |
| `validate_swsresearch_index_analysis_live.py` | 159 | `retained_operator` | 1 | `docs:1` | retain |
| `validate_swsresearch_shenwan_classification_live.py` | 223 | `retained_operator` | 1 | `docs:1` | retain |

---

## 4. Deleted Obsolete Scripts (11 Files, 1,235 Lines)

1. `scripts/dev_validation/audit_a_share_xdxr_reconciliation.py` (133L)
2. `scripts/dev_validation/audit_hkex_lifecycle_official_coverage.py` (79L)
3. `scripts/dev_validation/benchmark_pdf_native_parallelism.py` (62L)
4. `scripts/dev_validation/discover_futures_official_coverage.py` (179L)
5. `scripts/dev_validation/evaluate_pdf_native_promotion.py` (40L)
6. `scripts/dev_validation/probe_backtest_data_resources.py` (57L)
7. `scripts/dev_validation/probe_baostock_index_constituent_history.py` (117L)
8. `scripts/dev_validation/reproduce_akshare_proxy_patch_shareholder_block.py` (162L)
9. `scripts/dev_validation/validate_dce_official_browser_probe.py` (73L)
10. `scripts/dev_validation/validate_index_constituent_history_tempdb.py` (247L)
11. `scripts/dev_validation/validate_shareholder_incremental_scan.py` (86L)

> Reference counts in the table above use `git grep -l -w <module_stem>` (excluding the script itself). `prepare_sina_ths_local_core_import_manifest.py` matched 3 additional archived files under the broader untracked-inclusive scan (8 total vs. 5 tracked); all 11 deleted files had strictly zero hits under both scans.
