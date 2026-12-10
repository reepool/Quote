# 公司画像 S4 全市场落地前置收口与 Telegram 批量入口任务卡（`6.HM`）

- **日期**：2026-12-10
- **授权依据**：2026-12-10 用户明确指令“继续推进 6.HM。后续我会在 telegram 触发全市场。”，接续已正式通过的 `6.HJ`（PASS S2）与 `6.HL`（PASS S3，`96db0830`）。
- **交付根目录**：`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s4-preflight-telegram-batch-20261210/`
- **统一临时目录**：强制遵循 `TMPDIR/TMP/TEMP/SQLITE_TMPDIR=/home/python/Quote/data/QuoteBak`（经 `scripts/quote_dev_env.sh` 执行），严禁写入 `/tmp`。
- **保护边界**：
  - 严格 **0 联网、0 真实 LLM 调用**（B 角全部离线验证；不修改 `config/13_llm.json`、不修改 `data/research/company_profile_research_v1_20261123` 原有 139 家 / 649 文件、不修改 `research/company_profile/core_skeleton.py` 等既有 dirty 文件）；
  - 对存在既有未提交改动的 `config/05_scheduler.json` 与 `scheduler/tasks.py`，仅在文件尾部做完全不重叠的最窄追加（不触碰任何既有 dirty 行，便于 A 角孤立暂存提交）。
- **关于 S2/S3 120 家已审研究稿入库的如实说明**：经核查，S2（`6.HJ`）与 S3（`6.HL`）归档包保存的是投影导出 `export/annual_profiles.json`，原始 `QuoteBak` 下的 `bp-work-*.json`（`CompanyProfileRuntimeRecordV3`）已按 §2.4 清理。按诚实性原则严禁从导出投影伪造 `CompanyProfileRuntimeRecordV3`；原有 139 家 / 649 文件保持逐字节不动，待用户在 Telegram 触发 `/run company_profile_annual_batch_sync` 时，权威批量服务将自动跳过已有 139 家同版本记录，并以升级后的 `6.HM`（`v5` + 银行/销售切片口径 + 零文本 PDF OCR 识别）管线直接经权威 `CompanyProfileResearchWriter` 全量写入主研究目录。

---

## 1. 交付项与权威代码边界（B 角连续实施）

### `6.HM1`：纯零文本扫描 PDF 识别与有限 OCR 触发（`research/business_profile_pdf_artifacts.py`）
- **根因**：S3 预检 `300773.SZ`（拉卡拉）暴露：当整份 PDF 全部页面无原生文本（`page_count > 0` 且 `native_text_page_count == 0`）时，因 `heading_match_count == 0` 且 `target_pages == []`，逐页 `field_relevant` 全为 `False`，导致 `ocr_required_pages == []`，最终误标 `status="parsed"`、`recovery_state="native_ready"`。
- **最小充分修复**：
  - 当 `page_count > 0` 且 `native_text_page_count == 0`（或原生有文本页为 0）时：
    - 写入诊断 `BusinessProfileParserDiagnostic(stage="page_text", outcome="document_zero_native_text", page_numbers=..., retryable=True)`；
    - 在 `diagnostics` 中记录 `"document_zero_native_text": True`；
    - 将有界发现页（若传入 `target_pages` 则取 `target_pages`，否则取前 `min(page_count, 40)` 页作为目录/概要/财务摘要有界发现范围）标记 `ocr_required=True`，使文档级 `status="ocr_required"`、`recovery_state="document_ocr_required"`；
    - 对正常含原生文本的 PDF（包括含少量插图/分隔页的年报，如 `601658.SH` 371/383 页有文本）行为 **100% 保持不变**。
- **验证**：离线单测覆盖零文本 PDF 检出、有界页标记、正常 PDF 无回归，并对本地真实 `300773.SZ` PDF 做 0 联网解析校验（确认返回 `status=="ocr_required"`、`recovery_state=="document_ocr_required"`、`document_zero_native_text==True`）。

### `6.HM2`：银行“本行/本集团”主体口径与融资租赁销售切片提示微调（`research/company_profile/workpaper_llm.py`）
- 仅在 `EXACT_DECIMAL_METRIC_INSTRUCTIONS`（仅 `v5` 启用，`v1..v4` 零改动）内做 2 句窄增强：
  1. 销售模式切片示例补充 `融资租赁销售/分期付款销售`（统一标 `subject_scope="unclear"`）；
  2. 明确母公司与合并口径区分：不得仅因银行/公司正文口语写“本行/本公司”就把合并报表（“合并/本集团”）的资产、存贷款、资本充足率等数据标为 `issuer`；反之，也不得把明确标注“母公司”口径的网点、在职员工或单体报表数据标为 `consolidated_group`。
- **验证**：单测确认仅在 `v5` 提示词中生效，`v1..v4` 载荷与哈希零变化。

### `6.HM3`：权威全市场批量应用服务 + 结构化进度日志 + Telegram `/run` 薄膜接入
- **唯一权威批量服务**：新增 `research/company_profile/batch_service.py`（遵守 `AGENTS.md` §10.2）：
  - **输出目录对齐实时 API**：默认使用 `os.environ.get("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT") or DEFAULT_OUTPUT_ROOT`（支持显式 `output_root` 参数覆盖）；
  - **候选发现与过滤**：只读查询 `data/research.db` + `data/quotes.db` 中活跃非 ST/非退市、具备有效 `fiscal_year`（默认 `2025`）生产完整年报 PDF 的标的；支持 `exchanges`（如 `SH,SZ,BJ`）、`instrument_ids`（显式逗号分隔白名单）、`limit`（0 表示全市场）、`skip_existing`（默认 `True`，自动跳过 `output_root` 中已存在同 `document_version` 有效记录的公司，天然幂等与断点续跑）；
  - **解耦 PDF 预解析 + 有界并发执行**：
    - 支持每批/分块并行本地 `pdfium_native` 预解析（`pdf_workers=4`），遇 `document_zero_native_text` 且本地 OCR 可用时走有界 OCR 回退，否则明确记录 `ocr_required_skipped` 不白耗 LLM；
    - 公司级并发 `concurrency`（默认 `16`，上限 `20`，与 `config/13_llm.json` `workpaper_review` 池 `total_concurrency=20` 匹配，不改 `13_llm.json`）+ `launch_stagger_seconds=5.0`；
    - 单公司复用权威 `task_entry.execute_configured_task`（固定 `v5` + `v11`/`v19` + `semantic_boundary.v2` + `owner-binding v2` + `18000s/15M/35/8/2700s` 包络，使用共享 `LlmConfig` 与权威 `CompanyProfileResearchWriter`，严禁复制业务循环）；
    - 支持 `dry_run=True`（仅盘点候选数、跳过数、待处理数及预计时长，0 LLM 调用）；
  - **结构化进度日志、检查点与优雅取消**：
    - 每次公司完成原子更新 `batch_progress.json`（位于 `checkpoint_root` 下）；
    - 持续调用 `utils.worker_context.yield_checkpoint(...)` 上报 `phase`、`completed`、`total`、`succeeded`、`failed`、`skipped`、`in_flight`、`rate_cph`、`eta_hours`，天然支持 Telegram `/status` 实时查看与 `/stop company_profile_annual_batch_sync` 安全停止；
    - 通过 `logging` 输出清晰进度日志（单公司完成日志 + 每 `log_every=10` 家或每 `900s` 汇总日志：阶段、完成比、速率、已耗时、ETA、累计物理请求/保守 token/recoveries、最近失败摘要）；
    - 支持可选异步 `progress_callback(text)`，每 `progress_interval_seconds`（默认 `1800s` = 30 分钟）或每 `progress_every_companies`（默认 `50` 家）向 Telegram 推送一条精简进度消息，并在启动、异常熔断（连续失败或失败率超阈值保护）及完成/停止时即时推送。
- **Telegram / Scheduler 薄膜接入**：
  - `config/05_scheduler.json`（仅在尾部 `risk_snapshot_rebuild` 后追加，不动既有 dirty 行）：注册 `company_profile_annual_batch_sync`（`enabled: false` 仅手工 `/run` 触发，绝不自动定时跑批；`run_on_main_loop: false`；`max_instances: 1`；`max_runtime_seconds: 864000`）；
  - `scheduler/tasks.py`（仅在文件尾部类内最末尾追加 ~35 行薄转发方法，不动既有 dirty 行）：`async def company_profile_annual_batch_sync(...)`，转发到 `research.company_profile.batch_service.run_company_profile_annual_batch(...)`，接入 Telegram 进度回调与结果通知；
  - `utils/task_manager/handlers.py`、`utils/task_manager/task_manager.py`、`docs/telegram_task_manager.md`：在 `/start`、`/help` 与文档中列出 `/run company_profile_annual_batch_sync`（含 `dry_run=true`、`limit=N`、`concurrency=16`、`/stop`、`/status` 示例）。

---

## 2. 验收与清理要求

1. 新增测试 `tests/unit/test_research/test_company_profile_6hm_s4_batch.py`，全离线覆盖 `6.HM1`、`6.HM2`、`6.HM3`（含模拟并发、错峰、skip_existing、进度日志、Telegram 回调、`/stop` 取消与断点续跑、dry_run、scheduler 注册、真实 `300773.SZ` 零文本 PDF 检测），并回归 `test_company_profile_6hk_metric_v5.py` 及受影响的 PDF 产物测试，全部 0 失败；
2. 全部新增/修改 Python 文件 `ruff check` 0 错误（对既有大文件 `scheduler/tasks.py`、`utils/task_manager/*` 保证本人改动行 0 新增错误）；
3. 清理全部 `QuoteBak/company-profile-6hm-*` 临时目录，确认主研究目录 `649/649` 与 `config/13_llm.json` 未变动，提交 `workpaper-s4-preflight-telegram-batch-20261210/b-handoff.md` 交由 A 角独立审核与孤立 Git 推送。
