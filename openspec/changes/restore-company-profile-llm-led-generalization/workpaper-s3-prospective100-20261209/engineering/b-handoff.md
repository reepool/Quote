# `6.HL1` B-Role Handoff Report — S3 Fixed-100 Strictly Unseen Prospective Preparation

- **Card**: `6.HL1` (under `6.HL` — S3 Fixed-100 Strictly Unseen Prospective Acceptance)
- **Date**: 2026-12-09
- **Delivery Root**: `openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-prospective100-20261209/`
- **Execution Boundaries**: **0 network calls**, **0 live LLM calls**, **0 PDF semantic text reads** (metadata, byte SHA256, and native PDF cache generation only), **0 edits** to `research/company_profile/`, `utils/`, `config/13_llm.json`, `data/research/company_profile_research_v1_20261123` (649 files intact), or any pre-existing dirty files, **0 Git commit/push**.

---

## 1. Strictly Unseen Fixed-100 Cohort & Source Qualification (`source/`)

Generated via `source/prepare_s3_sources.py` (with `sys.addaudithook` blocking socket calls and SQLite `mode=ro; PRAGMA query_only=ON`):

| Metric | Result | Target / Hard Minimum |
| --- | --- | --- |
| Primary companies | **100** | 100 |
| Ordered reserves | **24** (6 per stratum) | ≥24 (≥6 per stratum) |
| Strata (`primary` / `reserves`) | `manufacturing`: **30 / 6**, `services`: **30 / 6**, `financial`: **20 / 6**, `multiple_businesses`: **20 / 6** | 30 / 30 / 20 / 20 (+ ≥6 each) |
| Exchanges (`primary`) | **SH: 44, SZ: 42, BJ: 14** | Hard min SH≥30, SZ≥30, BJ≥10 (target 44/42/14) |
| SW L1 industries (`primary`) | **30** distinct SW L1 industries | Hard min ≥15 (target ≥22) |
| Financial subtypes (`primary`) | **6 banks** (`601939.SH`, `601658.SH`, `601998.SH`, `601077.SH`, `600908.SH`, `603323.SH`) + **8 securities** + **6 diversified financial** + **0 pure insurance** | 6 banks + 8 securities + 6 diversified financial |
| Pure A-share insurer audit | **6 audited** (`601318.SH`, `601319.SH`, `601336.SH`, `601601.SH`, `601628.SH`, `000627.SZ`) → **0 unseen with 2025 report** | Explicit audit in `qualification.json` |
| Historical unseen overlap | **0 / 100 primary**, **0 / 24 reserves** across `openspec/` (excluding self), `data/research/`, `data/checkpoints/` (content + filenames), `b-qualification.json`, all 11 `research.db` profile tables, and `quotes.db.instrument_master_metadata` aliases | 0 overlap |
| Source PDF byte SHA256 verified | **100 / 100 primary** + **24 / 24 reserves** (`sha256_file == effective_annual_reports.content_hash`) | 100% match |

- **Wave 1 Gate Ordering (`cohort["order"][:8]`)**:
  - `000528.SZ` (`manufacturing`, SZ), `920139.BJ` (`manufacturing`, BJ), `600845.SH` (`services`, SH), `920571.BJ` (`services`, BJ), `601939.SH` (`financial/bank`, SH), `601901.SH` (`financial/securities`, SH), `600710.SH` (`multiple_businesses`, SH), `000032.SZ` (`multiple_businesses`, SZ).
  - Covers all 4 strata (`2 mfg, 2 svc, 2 fin [1 bank + 1 securities], 2 mb`) and all 3 exchanges (`4 SH, 2 SZ, 2 BJ`), with the remaining 92 companies interleaved round-robin across strata for balanced 20/40/60/80/100 checkpoints.
- **`multiple_businesses` Planning Tag**: All 20 primary + 6 reserves carry `group_status = "planning_only_A_source_confirmation_pending"` for A's original-PDF confirmation during `6.HL2` reference freeze.
- **Artifacts**:
  - `source/prepare_s3_sources.py`
  - `source/qualification.json` (`sha256: 58abcbe05953c38da312836943882575fcb7d6b3604422ab67994192b2f8da91`)
  - `source/cohort.json` (`sha256: 4cceb9e1e12fa8c0f8e901cce22c76b1df448caadad57bff4fd9b9a4f29da6c0`)

---

## 2. Parallel Local PDF Pre-Parsing (`--pdf-workers 4 --engine-profile pdfium_native`)

Executed via `hosted_batch_runner.py preparse --pdf-workers 4 --engine-profile pdfium_native`:

- **Parsed**: **100 / 100** primary PDFs extracted with **0 exceptions** and **100 / 100** `.json.gz` cache files SHA256-verified against `source/cache-index.json`.
- **Pages & Throughput**: **23,059 total pages** (min 134 / median 218.5 / max 445), **`139.17s` wall**, **`165.69 pages/s`** (per-PDF min `1.918s` / median `3.939s` / P95 `10.127s` / max `47.0s`).
- **Peak RSS Note**: `hosted_batch_runner.py preparse` completed all 100 PDFs and atomically wrote `source/cache-index.json`, then blocked on the 64 KB stdout pipe of the monitor subprocess while printing the 77 KB JSON summary; therefore exact live peak RSS was not printed by the aborted monitor wrapper (reference host envelope from `6.HK2` `pdf-parse-benchmark.json` at `pdf_workers=4`: ~`1,100.99 MB` aggregate peak RSS on this 16-core / 32 GB host).
- **Document Status Flag for A (`6.HL2` Review)**:
  - **99 / 100**: `document_status = "parsed"`
  - **1 / 100**: `601658.SH` (邮储银行, `financial/bank`, 383 pages, `47.0s`) returned `document_status = "ocr_required"`. Because `601658.SH` is one of the 6 explicitly required unseen banks in the `6.HL` task card, it was kept intact without unauthorized replacement and is flagged here for A's `6.HL2` source review.
- **Persistent Cache Directory Retained for A**:
  - Path: `/home/python/Quote/data/QuoteBak/company-profile-6hl-native-cache/`
  - Contents: **100 `.json.gz` files**, **`18.01 MB` (`19M` on disk)**
  - **Retention / Cleanup Note**: Intentionally retained for A's immediate `6.HL2` reference freeze and `hosted_batch_runner.py seal`; A should clean up at `6.HL5` closeout.
- **Index Artifact**:
  - `source/cache-index.json` (`sha256: 61e7ab935f869d1ed1ad90f86baa859ecee7e82fd6d4bf8cb02099463d84fb84`)

---

## 3. Planned `v5` Execution Plans (`plans/`)

Generated via `engineering/prepare_s3_plans.py` (0 network calls, 0 live calls):

- **Count**: **100 / 100** unapproved `planned` templates (`plans/<instrument_id>.planned.json`) + `plans/index.json` (`sha256: 5fbe172770e6d619e5eef30317f9793a4af94bbe6a6b7734fb197ff2cb7239c8`).
- **Authorization & Policy Binding**:
  - `authorization_status = "planned"`, `approval_reference = ""` (typed `CompanyProfileTaskPlan`) / `None` (index), `authorized_plans_created = 0`.
  - `workpaper_metric_format_policy = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"` + all 9 `hosted_batch_runner.REQUIRED_POLICIES` + `COMPANY_BUDGET` (`18000s / 15M / 35 / 8 / 2700s`).
  - Route fingerprints bound to `config/13_llm.json`:
    - `semantic_extraction`: `071b70ff9d66daad2bc596512eb5cc12d4903d6b1880540d9533a743652f71d9`
    - `workpaper_review`: `be576e9c85a9e5451cd787ce53d2961c01db33ba928e815b87b35390e6b4a69f`
- **Validation**: **100 / 100** passed `CompanyProfileTaskPlan.model_validate_json`, `_validate_route_snapshot`, AND full 100-company `hosted_batch_runner.seal()` + `hosted_batch_runner.inspect()` (0 errors, 0 secrets copied, 0 supplier calls).

---

## 4. Offline S3 Delivery Consistency Proof (`engineering/s3-consistency-proof.json`)

Executed via `engineering/verify_s3_consistency.py` (`proof_sha256: d0ff31f001f3161d13ede2217ed8e911ea6a2744cb1a27b6fed312fb23e0a546`, `0` LLM calls, `0` network attempts):

1. **Full 100-Company Seal & Inspect (`proof_1_full_100_seal_and_inspect`)**: `passed` — 100/100 `v5` plans & 100/100 native caches verified, `secrets_copied=False`, `supplier_calls=0`.
2. **Stop/Resume Dispatch (`proof_2_stop_resume_dispatch`)**: `passed`
   - **Scenario A (`first-gate` → `rest`)**: Stage A completed first 2 companies (`launches_count=2`, `state="awaiting_rest_after_gate"`); Stage B on the same runtime root completed remaining 2 (`launches_count=2`, `first_two_not_redispatched=True`, `total_unique_admissions=4`, `group_clock_preserved=True`, `final_completed_count=4`, `4/4 query_export_fresh_equal=True`).
   - **Scenario B (`STOP_DISPATCH` mid-queue halt → remove → `mode="all"` resume)**: Halted cleanly with `stop_reason="explicit_stop_dispatch"` after draining 2 in-flight workers (`undispatched_total` = remaining 2); after removing `STOP_DISPATCH`, `mode="all"` launched only the 2 undispatched companies (`already_completed_not_redispatched=True`, `total_unique_admissions=4`, `final_completed_count=4`, `final_stop_reason=None`, `4/4 query_export_fresh_equal=True`).
3. **Same-Version Idempotent Update (`proof_3_same_version_idempotent_update`)**: `passed`
   - Persisted the exact same `CompanyProfileRuntimeRecordV3` twice through authoritative `CompanyProfileResearchWriter` (`company_profile_research_writer.v1`) + `commit_research_profile_write` for `(000528.SZ, 767e6598974ed..., 6hl-idem-000528.SZ-767e6598974e)`.
   - Verified `zero_duplicate_files=True` (1 file, identical SHA256), `reading_count=1`, `fact_count=2`, `metric_count=1`, and byte-identical SHA256s across `query()`, `research_profile()`, `export()`, `annual_profiles.json`, and fresh `CompanyProfileReadService` (`query_export_fresh_equal=True` on both writes).

---

## 5. Static Checks & QuoteBak Cleanup

- **`ruff check`**: `All checks passed!` (`0` errors) on:
  - `source/prepare_s3_sources.py`
  - `engineering/prepare_s3_plans.py`
  - `engineering/verify_s3_consistency.py`
- **`QuoteBak` Cleanup**: Removed `/home/python/Quote/data/QuoteBak/company-profile-6hl-proof/` and all temporary `company-profile-6hl-proof-seal100-*` directories. Only `/home/python/Quote/data/QuoteBak/company-profile-6hl-native-cache/` (100 `.json.gz` files, `19M`) remains for A's `6.HL2` reference freeze and `seal` (cleanup due at `6.HL5` closeout).
- **Protected Assets Untouched**: `data/research/company_profile_research_v1_20261123` verified at **649 files**; `research/company_profile/`, `utils/`, `config/13_llm.json`, and pre-existing dirty files untouched; no Git commit/push performed.
