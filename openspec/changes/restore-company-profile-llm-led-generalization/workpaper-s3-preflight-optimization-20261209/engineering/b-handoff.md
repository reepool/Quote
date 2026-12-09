# 6.HK B-Role Implementation Handoff

- **Card**: `6.HK` (`6.HK1` + `6.HK2`)
- **Date**: 2026-12-09
- **Boundaries Respected**:
  - `0` network calls, `0` live LLM calls, `0` edits to `config/13_llm.json`
  - `0` writes to `/home/python/Quote/data/research/company_profile_research_v1_20261123` (verified 649 files unchanged)
  - `0` edits to pre-existing dirty files (`research/company_profile/core_skeleton.py`, `research/company_profile/core_evidence_selection.py`, etc.)
  - `0` Git commits / pushes (left clean for A audit and isolated commit)

---

## 1. Changed & Created Files

### Modified Production Files (6 files, 0 ruff errors on edited lines)
1. `research/company_profile/workpaper_metric_format.py`
   - Added `EXACT_DECIMAL_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"`, `LOCAL_PRESERVATION_POLICIES`, and registered `v5` in `METRIC_FORMAT_POLICIES`.
   - Added deterministic zero-inference `_exact_decimal_v5_normalize` (Case A: declared compatible unit with omitted `value`; Case B: omitted both `value` and `unit` on exact single decimal + unambiguous trailing monetary/`%`/`％` unit), falling back to `v4` `_preserve_local_metric` on non-exact/directional/accounting-parens/compound-semicolon/explicit-`uncertainty_reason` metrics.
   - `None` and `v1..v4` behavior 100% unchanged.
2. `research/company_profile/workpaper.py`
   - Extended `WorkpaperMetric.decimal_value` to run `check_local_metric_units` identically for `v5` (`LOCAL_PRESERVATION_POLICIES`), strip full-width `％`/`%` and same-scale decorated monetary suffixes cleanly without relaxing any source/unit check.
   - Extended `_wrapped_table_cells` to recognize standard A-share restated comparative multi-year summary tables (e.g., `六、主要会计数据和财务指标` with 1–3 line row labels carrying `（元）`/`（万元）`/`（千元）`/`（亿元）` under comparative year headers, `>= 3` columns pairing 1-to-1 via strict group-wrap or decimal-wrap into `-?\d{1,3}(?:,\d{3})+\.\d{2}`).
   - Extended `WorkpaperGenerationMetadata.local_metric_format_policy` and `WorkpaperQualityReview.local_metric_format_policy` to allow `v5`.
   - Propagated `v5` `程序格式规范化（v5）：` notes from `elements`, `supply_chain`, and `company_features` into `CompanyProfileWorkpaper.standardization_notes`.
3. `research/company_profile/workpaper_llm.py`
   - Added `EXACT_DECIMAL_METRIC_INSTRUCTIONS` (explicit `value`+`unit`, no appending table-header unit to bare cell `raw_value`, one metric per object, `value=null` only with explicit `uncertainty_reason`, and regional/sales-mode slices marked `subject_scope="unclear"` with concise `uncertainty_reason`).
   - Appended ONLY when `metric_format_policy == EXACT_DECIMAL_METRIC_FORMAT_POLICY` (`v1..v4` prompts byte-identical).
   - Added optional `metric_format_policy` parameter to `workpaper_processing_identity` and propagated `local_metric_format_policy` for `LOCAL_PRESERVATION_POLICIES`.
4. `research/company_profile/workpaper_review.py`
   - Appended `EXACT_DECIMAL_METRIC_INSTRUCTIONS` on `repair_profile_workpaper` ONLY when `identity.get(METRIC_FORMAT_FLAG) == EXACT_DECIMAL_METRIC_FORMAT_POLICY`, and persisted `local_metric_format_policy` for `LOCAL_PRESERVATION_POLICIES`.
5. `research/company_profile/task_entry.py`
   - Added optional `workpaper_metric_format_policy` (`v4` | `v5`) to `CompanyProfileTaskPlan` (v2-only; omitted from serialized dict when `None` so all legacy plan hashes remain identical; defaults to `v4` in `execute_configured_task` when omitted).
   - Added `supported_task_metric_format_policies()` and recorded `workpaper_metric_format_policy` in `execution_plan.processing_policy` when explicitly set.
6. `research/company_profile/http_tasks.py`
   - Exposed `workpaper_metric_format_policy` in window status when explicitly configured on the template.

### Created Tests & Deliverables (0 ruff errors)
- `tests/unit/test_research/test_company_profile_6hk_metric_v5.py` (21 unit tests, incl. restated multi-year summary table positive & negative guards)
- `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/offline-replay-summary.json`
- `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/pdf-parse-benchmark.json`
- `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/engineering/hosted_batch_runner.py`
- `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/engineering/runner-readiness-proof.json`
- `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/engineering/b-handoff.md`

---

## 2. Verification Results

### Unit & Regression Tests (`pytest`)
- New v5 suite + source cells (`test_company_profile_6hk_metric_v5.py` + `test_company_profile_workpaper_source_cells.py`): **178 passed, 0 failed** (21/21 in `6hk_metric_v5` + 157/157 in `workpaper_source_cells`).
- Full `6h*` series (`6hf`, `6hg`, `6hh`, `6hi`, `6hk`): **60 passed, 0 failed**.
- Broad regression suite (`workpaper.py`, `workpaper_review.py`, `workpaper_delivery.py`, `workpaper_source_cells.py`, `6hk_metric_v5.py`, `6gk_metric_preservation.py`, `6gk_dual_pool_plan.py`, `6gl_ordinal_metric_preservation.py`, `grouped_metric_format.py`, `nullable_percentage_points.py`, `output_budget_and_format.py`, `v19_focused_review.py`, `http_tasks.py`): **466 passed, 4 failed** — all 4 failures are pre-existing unrelated assertions in `test_company_profile_workpaper.py:543` (`endswith("independent-assertions.v21")` vs pre-existing `WORKPAPER_PROMPT_VERSION = "...subject-relationships.v22"`).
- Lint (`ruff check`): **0 errors** on `hosted_batch_runner.py`, `test_company_profile_6hk_metric_v5.py`, and **0 errors** on all edited lines across the 6 modified production files.

### Offline Replay of 5 Archived S2 Receipts (`v4` vs `v5`, 0 LLM calls, `source_text_exact_match=True` on all 5)
| Company | v4 kept facts (numeric / quarantined) | v4 non-null values | v5 kept facts (numeric / quarantined) | v5 non-null values | Delta |
| --- | ---: | ---: | ---: | ---: | --- |
| `000425.SZ` | 20 (0 / 11) | 0 / 0 (0.0%) | 25 (5 / 6) | 22 / 22 (100.0%) | +5 numeric facts (`sm-01`, `sm-02`, `op-04`, `op-05a`, `cc-02`), +22 values (remaining 6 facts strictly held for compound `;` or non-literal strings) |
| `920069.BJ` | 27 (8 / 0) | 0 / 47 (0.0%) | 27 (8 / 0) | 47 / 47 (100.0%) | +47 computable values (`0% -> 100%`) |
| `000400.SZ` | 52 (12 / 0) | 0 / 31 (0.0%) | 52 (12 / 0) | 31 / 31 (100.0%) | +31 computable values (`0% -> 100%`) |
| `002939.SZ` | 31 (12 / 1) | 0 / 65 (0.0%) | 31 (12 / 1) | 65 / 65 (100.0%) | +65 computable values (`0% -> 100%`) |
| `002243.SZ` | 34 (11 / 1) | 0 / 52 (0.0%) | 35 (12 / 0) | 52 / 56 (92.9%) | +1 numeric fact, quarantine `1 -> 0`, +52 computable values |
| **Total (5)** | **164 (43 / 13)** | **0 / 195 (0.0%)** | **170 (49 / 7)** | **217 / 221 (98.2%)** | **+6 numeric facts, -6 quarantined, +217 computable values (+98.2 pp)** |

### Local PDF Parallel Extraction Benchmark (`pdfium_native`, 20 S2 PDFs / 4,277 pages, 16 cores / 32 GB RAM, 0 errors)
| `workers` | Wall (s) | Pages/s | Speedup | Scaling Eff. | Est. Total Peak RSS (MB) | LoadAvg (after) | Proj. S3 (100 PDFs) | Proj. 5,400 PDFs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 87.149 | 49.08 | 1.00x | 100.0% | 637.4 | 3.51 | 435.7 s | 392.2 min |
| 2 | 48.776 | 87.69 | 1.79x | 89.3% | 801.5 | 3.61 | 243.9 s | 219.5 min |
| **4 (Rec.)** | **28.311** | **151.07** | **3.08x** | **77.0%** | **1,101.0** | **5.59** | **141.6 s** | **127.4 min** |
| 8 | 22.604 | 189.21 | 3.86x | 48.2% | 1,683.8 | 11.25 | 113.0 s | 101.7 min |

- **Recommendation**: `pdf_workers=4` is the optimal default for S3 (`~2.4 min` for 100 PDFs, 77% scaling efficiency, ~1.1 GB RSS, low contention with concurrent hosted API workers) and full-market batch pre-parsing (`~2.1 hours` for 5,400 PDFs).

### `hosted_batch_runner.py` Readiness Proof (`runner-readiness-proof.json`, 0 LLM / 0 network calls)
- `preparse --pdf-workers 4` CLI on 2 real PDFs (405 pages): succeeded in `8.371s` (`48.38 pages/s`).
- `seal` + `inspect` on 12-company `v5` cohort: `12/12` plans verified with `workpaper_metric_format_policy=v5`, `secrets_copied=False`, `network_attempts=[]`.
- 12-mock concurrent `dispatch` (`--max-in-flight 10 --launch-stagger-seconds 0.05`): `completed_count=12`, `failed_count=0`, `peak_in_flight=10`, `min_launch_gap_seconds=0.3083s (>= 0.05s)`, `status_write_count=11` (throttled), `all_query_export_fresh_equal=True`, `stop_reason=None`.

---

## 3. QuoteBak Cleanup Confirmation

- Removed all temporary 6.HK working directories under `/home/python/Quote/data/QuoteBak/`:
  - `company-profile-6hk-pdf-bench/` (16 KB freed; trial `.json.gz` outputs already purged during each trial)
  - `company-profile-6hk-replay/` (20 KB freed)
  - `company-profile-6hk-runner-proof/` (24 KB freed; temporary mock seal & host dirs cleaned in `finally` block)
- Verified `ls /home/python/Quote/data/QuoteBak/company-profile-6hk-*` returns empty (0 leftover 6.HK temp directories).
