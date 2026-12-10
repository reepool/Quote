# 6.HM 交付结果：S4 全市场前置收口与 Telegram 批量任务集成（PASS 6.HM）

- **日期**：2026-12-10
- **任务卡**：[company-profile-s4-preflight-telegram-batch-6hm-card.md](../company-profile-s4-preflight-telegram-batch-6hm-card.md)
- **B 角交接**：[b-handoff.md](./b-handoff.md)
- **执行模式**：纯离线开发与本地验证（**0 次真实网络/LLM 付费调用**，不自动触发全市场运行，待用户通过 Telegram 主动触发）

---

## 1. 交付范围与实现结果

### 1.1 `6.HM1` 纯零原生文本扫描版 PDF 精准识别（`research/business_profile_pdf_artifacts.py`）
- 根因定位：此前 `ocr_required` 要求 `field_relevant and low_text`；当整份年报 PDF 0 页包含原生文本（如 `300773.SZ` 2025 年报 0/209 页）时，标题匹配和目标页均为空，导致 `ocr_required_pages=[]`、误标 `status="parsed"`、`recovery_state="native_ready"`。
- 最小修复：
  - 新增 `DEFAULT_ZERO_TEXT_DISCOVERY_PAGES = 40` 与 `PARSER_DIAGNOSTIC_STAGES["page_text"]` 中的 `"document_zero_native_text"`。
  - 当 `page_count > 0`、`native_text_page_count == 0`、`ocr_page_count == 0` 且无字形/提取异常页时，将有界探索页（指定 `target_pages` 或前 `min(page_count, 40)` 页）标记 `ocr_required=True`（在计算 `page_artifact_hash` 之前设置以保证哈希一致），记录可重试诊断 `document_zero_native_text`，设置 `diagnostics["document_zero_native_text"] = True`、`status = "ocr_required"`、`recovery_state = "document_ocr_required"`。
  - 正常文本型 PDF（`native_text_page_count > 0`）行为 100% 不变。
- 真实 `300773.SZ` 2025 年报本地实测：`page_count=209`、`native_text_page_count=0`、`empty_text_page_count=209`、`document_zero_native_text=true`、`status="ocr_required"`、`recovery_state="document_ocr_required"`、`ocr_required_pages=[1..40]`（40 页）。

### 1.2 `6.HM2` `v5` 提示银行口径与销售模式微调（`research/company_profile/workpaper_llm.py`）
- 仅修改 `EXACT_DECIMAL_METRIC_INSTRUCTIONS`（严格仅在显式 `workpaper_metric_format_policy=v5` 时追加，对 `v1..v4` 0 影响）：
  - 在区域/销售模式统计切片（`subject_scope="unclear"`）示例中补充 `融资租赁销售/分期付款销售`；
  - 明确要求严格按报告口径区分合并与母公司范围：叙述中出现“本行/本公司”不改变合并（“合并/本集团”）资产、存贷款、资本充足率指标的合并口径；明确标注“母公司”的网点、人数或单体报表数字不得标为 `consolidated_group`。

### 1.3 `6.HM3` 全市场批量应用服务与 Telegram 入口集成
- **单一权威应用服务**（新建 `research/company_profile/batch_service.py`）：
  - 只读发现 `data/research.db` + `data/quotes.db` 中有效非 ST / 非退市 A 股 2025 全文年报候选，自动处理 `variant != "original"` → `annual_report_correction`；
  - 对齐 `.env` / `api/company_profile_routes.py` 权威研究根目录（`QUOTE_COMPANY_PROFILE_RESEARCH_ROOT` 优先，默认 `DEFAULT_OUTPUT_ROOT`），幂等跳过同 `document_version` 已有有效 V3 记录；
  - 本地有界 `pdfium_native` 预解析（默认 `pdf_workers=4`）+ 零文本 PDF 自动识别与有界 `pdfium_paddleocr_cpu` 尝试（不可用或仍无文本则记 `ocr_required_skipped`，不浪费 LLM token、不触发熔断）；
  - 有界公司级并发（默认 `concurrency=16`，钳位 `1..20`，错峰启动 `launch_stagger_seconds=5.0`），单家直接委托单一权威 owner `task_entry.execute_configured_task`（v2 计划 + `v5`/`v11`/`v19`/`semantic_boundary.v2`/`owner-binding v2` + `18000s/15M/35/8/2700s`），不复制抽取/复核/写入循环；
  - 完整进度观测与韧性：结构化 `INFO` 日志（启动/单家完成/每 10 家或 15 分钟汇总/熔断/停止/结束）、原子落盘 `batch_progress.json`、`worker_context.yield_checkpoint(...)`（支持 `/status` 与 `/stop`）、每 30 分钟或每 50 家 Telegram 进度推送、连续失败熔断（默认 10 次）、`dry_run=true` 零 LLM 预检。
- **薄接入层（零业务逻辑复制、零触碰既有 dirty 行）**：
  - `config/05_scheduler.json`：尾部注册 `company_profile_annual_batch_sync`（`"enabled": true, "manual_only": true`，无 `trigger`，绝不自动定时调度，允许 Telegram `/run` 在独立 worker 线程执行 `run_on_main_loop: false`、`max_instances: 1`、`max_runtime_seconds: 864000`）；
  - `scheduler/tasks.py`：尾部新增薄转发方法 `ScheduledTasks.company_profile_annual_batch_sync`，通过 `worker_context.run_on_main_loop` 将进度通知派回主循环并统一发送终报；
  - `utils/task_manager/handlers.py`、`utils/task_manager/task_manager.py`、`docs/telegram_task_manager.md`：补充 `/run company_profile_annual_batch_sync`、参数示例与 `/stop` 帮助说明。

---

## 2. A 角独立审核发现与修复（`6.HM4`）

| 分类 | 发现项 | 修复措施 |
|---|---|---|
| A（性能/规模阻塞） | `find_existing_document_versions` 原先调用 `CompanyProfileReadService._validated_snapshot()`，在仅 344 份现有文件上就因全量 Pydantic 校验 + `model_copy(deep=True)` 耗时 >65s；在全市场 5,300+ 文件续跑时会耗时 10+ 分钟并占用数 GB 内存。 | 改为在 `asyncio.to_thread` 中执行轻量 JSON 结构校验（严格核验 `schema_version=v3`、`storage_namespace`、非空 `work_id`/`report`/`workpaper.elements` [兼容 dict/list] 及 `execution`），实测扫描现网 344 份文件降至 **0.89s**、全市场 `dry_run` 总耗时 **8.90s**，精确识别 **139 家** 已有公司。 |
| A（磁盘/句柄泄漏） | `_execute_single_company_default` 每次单家运行后未关闭本地 `ResearchStorageManager` 且永久保留临时 `comp_dir`，5,300 家全市场将累积约 15–40 GB 临时 SQLite/checkpoint 垃圾（违背 §2.4）。 | 在 `finally` 中安全关闭 `storage.close()`；单家成功落盘到权威 `output_root` 并读取账本统计后自动清理 `comp_dir`（失败单家保留 `comp_dir` 供排障）。 |
| B（接线核查） | 确认 `scheduler/scheduler.py` 已在派发前 `.pop("max_runtime_seconds")` 与 `.pop("run_on_main_loop")`；确认 `scheduler/dependencies.py` 的 `is_successful_task_result` 将 `success`/`partial`/`dry_run` 判为成功、`circuit_broken`/`failed` 判为失败，与 `batch_service.py` 返回状态完全一致。 | 无需额外改动，已通过真实 `UnifiedConfigManager` + `JobConfigManager` + `TaskManagerHandlers` 实测验证。 |

---

## 3. 独立验证记录

1. **静态检查（Ruff）**：
   - `ruff check research/company_profile/batch_service.py tests/unit/test_research/test_company_profile_6hm_s4_batch.py` → **`All checks passed!`**（0 错误）；所有修改文件的编辑行 0 错误。
2. **全量单测与回归（Pytest）**：
   - `pytest -q tests/unit/test_research/test_company_profile_6hm_s4_batch.py tests/unit/test_research/test_company_profile_6hk_metric_v5.py tests/unit/test_research/test_business_profile_pdf_artifacts.py tests/unit/test_research/test_business_profile_pdf_benchmark.py tests/unit/test_scheduler/test_job_config.py` → **`64 passed, 0 failed`**。
3. **现网真实数据库 + 研究库离线 `dry_run=true` 预检（0 LLM 调用）**：
   - `JobConfigManager` 加载 `company_profile_annual_batch_sync` 成功：`enabled=True`、`manual_only=True`、`next_run_time=None`；
   - `TaskManagerHandlers._parse_run_runtime_parameters(["dry_run=true", "limit=50", "concurrency=16", "exchanges=SH,SZ"])` → `{"dry_run": True, "limit": 50, "concurrency": 16, "exchanges": ["SH", "SZ"]}`；
   - `run_company_profile_annual_batch(dry_run=True)` 总耗时 **`8.901s`**，结果：
     - 权威输出目录：`/home/python/Quote/data/research/company_profile_research_v1_20261123`（与 `.env` 及 API 一致）
     - 2025 年有效非 ST/非退市全文年报候选：**`5,277`** 家
     - 跳过已有同版本有效 V3：**`139`** 家
     - 实际待处理：**`5,138`** 家
     - 保守预计耗时：`229.4h`（按并发 16 稳态经验约 6–7 天）
4. **边界与清理核查**：
   - `data/QuoteBak/company-profile-6hm-*` 残留：`0` 个；
   - `data/research/company_profile_research_v1_20261123` 文件数：`649`（完好未触碰）；
   - `config/13_llm.json` SHA256：`6d615109...`（完好未触碰）；
   - `config/05_scheduler.json`、`scheduler/tasks.py` 及共享文档既有 dirty 行完全隔离未触碰。

---

## 4. Telegram 使用指南（用户按需手动触发）

上线新代码后，先在 Telegram 重启系统使配置与任务代码生效（`/restart_system confirm`），随后按需执行：

1. **零 LLM 预检（确认候选数与已有跳过数）**：
   `/run company_profile_annual_batch_sync dry_run=true`
2. **小批试跑（可选，例如先跑 50 家检验并发 16 稳态）**：
   `/run company_profile_annual_batch_sync limit=50 concurrency=16`
3. **全市场批量执行（默认 `concurrency=16`、`pdf_workers=4`、`skip_existing=true`，自动跳过已有公司）**：
   `/run company_profile_annual_batch_sync`
4. **运行中跟踪与安全停止/续跑**：
   - 实时查看进度：`/status`（同时每 30 分钟或每 50 家自动推送 Telegram 进度卡，并在 `data/checkpoints/company_profile_annual_batch/batch_progress.json` 原子落盘）
   - 安全停止：`/stop company_profile_annual_batch_sync`（重跑 `/run company_profile_annual_batch_sync` 自动跳过已完成公司续接）
