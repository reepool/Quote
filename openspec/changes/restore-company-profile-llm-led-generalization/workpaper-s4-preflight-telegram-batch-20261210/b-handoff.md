# 6.HM B-Role Engineering Handoff

- **Card**: `6.HM` (S4 Full-Market Pre-Flight Closeout, Structured Progress Logging, and Telegram `/run` Batch Integration)
- **Date**: 2026-12-10
- **Network / Live LLM Calls**: **0** (100% offline verification)
- **Git Commit / Push**: **None** (left clean for A-role independent audit and isolated Git commit)

---

## 1. Deliverables & Changed Files

### `6.HM1` — Pure Zero-Text Scanned PDF Detection
- **Modified**: `research/business_profile_pdf_artifacts.py`
  - Added `"document_zero_native_text"` to `PARSER_DIAGNOSTIC_STAGES["page_text"]` and `DEFAULT_ZERO_TEXT_DISCOVERY_PAGES = 40`.
  - In `BusinessProfilePdfArtifactExtractor.extract_bytes(...)`: when `page_count > 0`, `native_text_page_count == 0`, `ocr_page_count == 0`, and no `glyph_decoding_pages` / `extraction_error_pages` are present, marks bounded discovery pages (`sorted(target_pages)` if provided, else front `min(page_count, 40)` pages) as `ocr_required=True` **before** computing `page_artifact_hash` (preserving full per-page hash consistency), appends `BusinessProfileParserDiagnostic(stage="page_text", outcome="document_zero_native_text", page_numbers=discovery_pages, retryable=True)`, records `diagnostics["document_zero_native_text"] = True` (`False` on normal PDFs), and sets `status = "ocr_required"` and `recovery_state = "document_ocr_required"`.
  - Normal PDFs (`native_text_page_count > 0`, including PDFs with blank/image divider pages), glyph-decoding failures, and OCR-recovered pages remain 100% unchanged.
- **Real Local `300773.SZ` (拉卡拉 2025 Annual Report) Verification** (0 network, read-only):
  - `asset_id`: `asset_e818ba48154ea35814737d8a5e4f70b8`
  - `page_count`: `209`, `native_text_page_count`: `0`, `empty_text_page_count`: `209`
  - `status`: `"ocr_required"`
  - `recovery_state`: `"document_ocr_required"`
  - `diagnostics["document_zero_native_text"]`: `True`
  - `ocr_required_pages`: `40` pages (`[1..40]`), with `document_zero_native_text` (`retryable=True`) and `ocr_required` diagnostics.

### `6.HM2` — Bank Parent-vs-Consolidated & Finance-Lease Sales-Mode Prompt Clarity
- **Modified**: `research/company_profile/workpaper_llm.py`
  - Strictly inside `EXACT_DECIMAL_METRIC_INSTRUCTIONS` (appended only under `v5`, leaving `v1..v4` 100% untouched):
    - Added `融资租赁销售/分期付款销售` to the regional/sales-mode statistical slice examples (`subject_scope="unclear"`).
    - Added explicit reporting-basis clarification distinguishing consolidated (`"合并"/"本集团"`) vs. parent-only (`"母公司"`) scope so narrative wording like `"本行"`/`"本公司"` does not mislabel consolidated bank metrics as `issuer`, and explicitly parent-only branch/headcount/statement figures are not labeled `consolidated_group`.

### `6.HM3` — Authoritative Batch Service + Progress Logging + Telegram `/run` Thin Adapter
- **Created**: `research/company_profile/batch_service.py`
  - Single authoritative full-market/subset batch application owner (`run_company_profile_annual_batch`):
    - Aligns default `output_root` with `api/company_profile_routes.py` (`QUOTE_COMPANY_PROFILE_RESEARCH_ROOT` or `DEFAULT_OUTPUT_ROOT`) and defaults `checkpoint_root` to `data/checkpoints/company_profile_annual_batch`.
    - Read-only candidate discovery against `data/research.db` + `data/quotes.db` (active non-ST/non-delisting A-shares with full production local-valid PDF on disk; supports `fiscal_year`, `exchanges`, `instrument_ids`, `limit`, `skip_existing`, `dry_run`, string `key=value` coercion).
    - Idempotent `skip_existing` via `CompanyProfileReadService` validating existing `CompanyProfileRuntimeRecordV3` matching `document_version`.
    - Bounded local `pdfium_native` pre-parsing (`pdf_workers`, clamped `1..8`) with zero-text detection (`6.HM1`) and optional bounded `pdfium_paddleocr_cpu` fallback (degrading cleanly to `ocr_required_skipped` without wasting LLM tokens or penalizing the circuit breaker).
    - Bounded company concurrency (`concurrency`, default `16`, clamped `1..20`) + launch stagger (`launch_stagger_seconds=5.0`), constructing validated v2 `CompanyProfileTaskPlan` (`v5`, `v11`/`v19`, `semantic_boundary.v2`, `owner-binding v2`, `18000s/15M/35/8/2700s`, `variant != "original"` → `annual_report_correction`) and delegating directly to `task_entry.execute_configured_task`.
    - Atomic `batch_progress.json` writes, structured `INFO` per-company & periodic summary logs, `worker_context.yield_checkpoint(...)` integration for `/status` & `/stop`, compact Markdown `format_batch_progress_message`, periodic Telegram `progress_callback` pushes (every 30 min / 50 companies, start, circuit-break, stop/complete), consecutive-failure circuit breaker (`max_consecutive_failures=10`), and graceful `asyncio.CancelledError` handling + resume.
- **Modified (clean tail-only insertions, 0 overlap with pre-existing dirty lines)**:
  - `config/05_scheduler.json`: appended `company_profile_annual_batch_sync` after `risk_snapshot_rebuild` (`run_on_main_loop: false`, `max_instances: 1`, `max_runtime_seconds: 864000`, `report: true`, `pre_run_notify: true`).
    - **Important scheduler-contract note for A**: Configured as `"enabled": true, "manual_only": true` with **NO `trigger`** (identical to `company_profile_common_core`, `shareholder_shadow_sync`, `financial_l1_full_import`, and `special_commodity_observation_backfill`). In Quote's scheduler (`scheduler/job_config.py:87`, `scheduler/scheduler.py:126`, `utils/task_manager/handlers.py:1444,3575`), `manual_only: true` with no `trigger` makes automatic scheduling impossible while allowing Telegram `/run company_profile_annual_batch_sync` to execute; setting `"enabled": false` causes `handlers.py:1444` to immediately reject `/run` with `❌ 任务已禁用`.
  - `scheduler/tasks.py`: appended thin `ScheduledTasks.company_profile_annual_batch_sync` method at the clean tail of `ScheduledTasks`, forwarding to `run_company_profile_annual_batch`, marshalling Telegram progress notifications via `worker_context.run_on_main_loop`, and sending final report via `_send_task_report`.
  - `utils/task_manager/handlers.py`, `utils/task_manager/task_manager.py`, `docs/telegram_task_manager.md`: documented `/run company_profile_annual_batch_sync` (`dry_run=true`, `limit=50`, `concurrency=16`, `/status`, `/stop`).
- **Created**: `tests/unit/test_research/test_company_profile_6hm_s4_batch.py` (13 offline unit tests covering `6.HM1`, `6.HM2`, `6.HM3`).

---

## 2. Verification & Static Checks

- **Pytest (main + regression suites — 60 passed, 0 failed)**:
  - Command: `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python -m pytest -q tests/unit/test_research/test_company_profile_6hm_s4_batch.py tests/unit/test_research/test_company_profile_6hk_metric_v5.py tests/unit/test_research/test_business_profile_pdf_artifacts.py tests/unit/test_research/test_business_profile_pdf_benchmark.py`
  - Result: **`60 passed, 0 failed`** in `75.56s` (`13` new `6.HM` tests + `47` regression tests across `v5` metric format and PDF artifacts/benchmarks, including real `300773.SZ` and `600036.SH` local PDFs).
- **Targeted scheduler/operations checks (2 passed, 0 failed)**:
  - Command: `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python -m pytest -v tests/unit/test_scheduler/test_job_config.py tests/unit/test_research/test_company_profile_operations.py -k "manual_only or scheduler_config or company_profile_common_core"`
  - Result: **`2 passed, 0 failed`** in `2.11s`.
- **Ruff Check**:
  - `research/company_profile/batch_service.py` & `tests/unit/test_research/test_company_profile_6hm_s4_batch.py`: **`All checks passed!` (0 errors)**.
  - All edited lines in `research/business_profile_pdf_artifacts.py`, `research/company_profile/workpaper_llm.py`, `scheduler/tasks.py`, `utils/task_manager/handlers.py`, `utils/task_manager/task_manager.py`: **0 ruff errors**.

---

## 3. Protection Boundaries & Cleanup Confirmation

- `data/QuoteBak/company-profile-6hm-*`: **0 remaining directories** (clean).
- `data/research/company_profile_research_v1_20261123`: **`649` files intact** (untouched).
- `config/13_llm.json`: **0 diff** (untouched).
- `research/company_profile/core_skeleton.py`, `research/company_profile/core_evidence_selection.py`, and pre-existing dirty lines in `config/05_scheduler.json` (line 1619) & `scheduler/tasks.py` (lines 4405–4670): **untouched / zero overlap**.
