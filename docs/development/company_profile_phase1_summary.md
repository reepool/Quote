# Quote 项目公司画像第一阶段（Phase 1）结项总结

> 文档日期：2026-12-28
> 状态：Phase 1 全市场 2025 年报自动化公司画像交付完成（`5,275 / 5,275 = 100.00%`）
> 权威语料库：`/home/python/Quote/data/research/company_profile_research_v1_20261123`
> 只读索引：`data/research/company_profile_research_v1_20261123/company_profile_read_index.sqlite3`（SQLite WAL 衍生索引）

---

## 1. 第一阶段里程碑成果

Phase 1 的核心目标——“通过真实 LLM 章节精读、源核与修订，大规模自动化生产全 A 股 2025 年报公司画像、产品暴露与供应链定位，并提供高可用只读研究服务”——已全部达成：

| 维度 | 最终实测结果 | 说明 |
|---|---|---|
| **2025 年报全市场有效覆盖** | **5,275 / 5,275（100.00%，0 缺漏）** | 覆盖全部有效 2025 A 股年报（精确 `source_sha256` 匹配 + `review_status=completed`） |
| **研究库总已审公司数** | **5,278 家** | 含历史保留样本与全市场 2025 语料 |
| **持久化 V3 产物文件** | **12,070 份 JSON**（约 4.44 GB） | `company_profile_common_core_runtime.v3`；不覆盖原稿，完整保留证据与版本链 |
| **主画像事实与指标规模** | **206,560 条主事实 / 234,453 项指标** | `v5` 可计算指标非空率 **98.26%**；每条事实绑定原页与精确引文 |
| **独立质量基线（S2/S3 盲测）** | S2: `19/20` 首遍可用、准确率 `99.89%`<br>S3: `93/100` 首遍 / `97/100` 补救后可用、核心召回 `97.67%→100%`、准确率 `99.82%→99.86%` | 均由 A 角独立对照原始 PDF 逐条核查；已知底线错误外放 `0` 条 |
| **只读 API 与索引性能** | 目录/单股/批量读 **毫秒级 O(1)** | 衍生 SQLite WAL 索引写入即同步（write-through），批量启动 `skip_existing` 由全量扫描降为 ~200ms |

---

## 2. 权威生产架构与模块职责

Phase 1 严格遵循 `docs/development/project_development_governance.md` 的单一执行链和唯一写入 owner 约束：

| 层次 | 权威模块 | 职责 |
|---|---|---|
| **全市场批量应用服务** | `research/company_profile/batch_service.py` | 唯一全市场批量编排 owner：只读候选发现（`research.db` + `quotes.db`）、索引级幂等跳过、本地有界 PDF 预解析（`pdfium_native` + GPU 优先扫描 OCR）、公司级并发控制与 5s 错峰、原子 `batch_progress.json`、断点续跑、单家成功自动清理临时 checkpoint、每 30 分钟/50 家 Telegram 进度汇报与熔断。 |
| **单公司任务执行入口** | `research/company_profile/task_entry.py`、`runtime.py`、`operations.py` | 唯一写入 owner（`CompanyProfileResearchWriter`），落盘 V3 JSON 并同步触发 read-index upsert。 |
| **PDF 文本与扫描 OCR 解析** | `research/business_profile_pdf_artifacts.py` | 本地 `pdfium_native` 进程池提取 + 纯零/近零原生文本扫描版自动探测（`page_count>=10`、`empty_ratio>=0.90`、`native_pages<=3`）→ GPU 优先 `pdfium_paddleocr_gpu`（自动退回 CPU）补全目录与核心经营章节。 |
| **章节精读、清洗与 LLM 工作底稿** | `research/company_profile/workpaper_sections.py`、`workpaper_llm.py` | 目录结构识别、排版空格膨胀过滤（`_is_layout_whitespace_bloated`）、多列纯数值财务表行过滤（`_numeric_table_row`）、超长目录索引叶子裁剪（`_selection_section_rows`）、显式 `v5` 指标保真与 `semantic_boundary.v2`。 |
| **独立源核与单分片自愈** | `research/company_profile/workpaper_review.py` | 初核 → 合并修订 → 终核闭环；显式 `owner-binding v2` 避免新增 ID 冲突；当 `limit_metrics` / `limit_subject_scope` 漏填嵌套限用载荷时触发 1 次单分片自动重试（`:retry-1`）。 |
| **高速只读与 HTTP 接口** | `research/company_profile/reads.py`、`api/company_profile_routes.py` | 衍生索引 `company_profile_read_index.sqlite3`（WAL 模式，损坏可从 JSON 无损重建）；支持 `GET /api/v1/research/company/annual-profiles`（支持 `instrument_id`/`exchange`/`review_status`/`fiscal_year`/`latest_only`/`limit`/`offset` 过滤分页）、单股 `GET /{instrument_id}/annual-profile`、批量 `POST /annual-profiles/query`（1–100 股）及规划/受控任务接口。 |
| **运维触发入口** | `scheduler/tasks.py`、`utils/task_manager/*`、`config/05_scheduler.json` | Telegram 手工触发 `/run company_profile_annual_batch_sync`（`manual_only=true`，无定时 trigger，绝不自动调度），支持 `dry_run=true`、`limit=N`、`concurrency=16`、`instrument_ids=...`、`fiscal_year=2025` 及 `/status`、`/stop`。 |

---

## 3. 全市场落地阶段的关键工程收口（S4 实战突破）

在 S3（100 家盲测）通过后进入 5,275 家全市场实跑，针对超长年报、扫描版年报和边缘格式完成了四项通用性工程收口，未添加任何逐公司硬编码规则：

1. **GPU 优先扫描版 PDF OCR 闭环**（`batch_service.py`、`business_profile_pdf_artifacts.py`）：
   - 识别纯零原生文本（如 `300773.SZ`）及近零原生文本（仅 1–3 页含目录文本、其余 90%+ 为扫描图，如 `000420.SZ`），跳过已有原生页并调用 `pdfium_paddleocr_gpu`（双段 2×20=40 页，单份约 2 分钟完成）。
2. **衍生 SQLite WAL 只读索引**（`reads.py`、`runtime.py`、`api/company_profile_routes.py`）：
   - 消除万级 JSON 目录冷启动线性扫描瓶颈；写入即同步索引，支持单股/批量 O(1) 定位及目录按交易所、审核状态、财年分页查询，JSON 文件继续保持唯一事实源（source of truth）。
3. **长年报排版噪声与超宽目录裁剪**（`workpaper_sections.py`、`workpaper_llm.py`）：
   - 拦截单行空格占比过高的排版膨胀页（保留正常表格排版）、过滤纯数字财务附注多列行、裁剪超长目录叶子节点，解决 6 家超大型/银行/券商年报（`000059.SZ`、`001391.SZ`、`600749.SH`、`601555.SH`、`603877.SH`、`601878.SH`）超载失败，补跑 6/6 通过。
4. **源核单分片载荷自愈重试**（`workpaper_review.py`）：
   - 对模型在 `limit_metrics` / `limit_subject_scope` 遗漏必填嵌套明细导致的校验失败，仅重跑该单分片一次（`:retry-1` + 显式 schema 提示），无需重抽整份底稿，解决最后 2 家复核尾部异常（`300973.SZ`、`605338.SH`），最终 3/3 闭环达成 **100.00%** 覆盖。

---

## 4. OpenSpec 归档与未完成变更全景（截至 2026-12-28）

本次结项已将全部 **82 项**任务清单归零（`todo=0`）的 OpenSpec change 归档至 `openspec/changes/archive/2026-12-28-*/`，并将公司画像相关 **7 个新增主规范** 与 **3 个既有主规范修订** 同步进 `openspec/specs/`：

- **公司画像已归档（7 项）**：
  - `restore-company-profile-llm-led-generalization`（Phase 1 唯一 LLM 主导实施主线）
  - `index-company-profile-research-reads`（衍生 SQLite 只读索引与目录分页过滤）
  - `align-company-profile-bounded-acceptance-baseline`
  - `define-company-profile-staged-acceptance`
  - `deliver-company-profile-m4-v59-unseen-small-batch`
  - `prepare-company-profile-s1-s2-bounded-acceptance`
  - `validate-shareholder-exposure-supply-chain`
- **其他子系统已归档（75 项）**：覆盖公共 LLM 双池网关、行情源接入与缺口治理、复权因子与公司行为、财务数据 L1/L2、特殊商品与期货、外汇、申万行业分类、研究数据库与 API 基线等已全部完成的功能变更。

### 仍处于进行中/待实施的 OpenSpec Change（共 19 项）

以下 19 项仍保留在 `openspec/changes/` 下，按业务域与进度分类说明：

#### A. 接近收口——主体代码已完成，仅剩生产观测/回放/运维验收（6 项）
1. **`align-cninfo-llm-businesses-with-dual-pool`**（`14/15`）：主体双池接入已完成，仅余 1 项可选的 CNInfo 真实公告标题 holdout 对比评估。
2. **`backfill-financial-fact-lineage`**（`10/12`）：财务事实血缘回填已实施，余连续两个周日自然调度验收后清理备份表及最终 `openspec validate` 审核。
3. **`unify-cninfo-access-modes`**（`22/24`）：CNInfo 访问模式统一已落地，余生产观察后决定是否开启结构化源开关及可选的公告扫描离主循环拆分。
4. **`prioritize-a-share-official-stock-master-sources`**（`35/38`）：A 股官方主数据优先路由基本完工，余终态官方证据审计后放开 lifecycle 写权限、切换生产默认官方优先及规范归档。
5. **`backfill-core-index-constituent-history`**（`17/20`）：核心指数历史成分回填工具就绪，余分批配额安全执行生产回填、生产数据一致性验收及台账更新。
6. **`isolate-long-tasks-from-api-event-loop`**（`17/21`）：长任务 worker 事件循环隔离已上线，余生产重启中断安全复核、真实对账运行期 API p95 / GIL 争用实测及是否升级进程隔离的决策记录。

#### B. 进行中——已完成部分切片，仍有开发与验证待续（3 项）
7. **`accelerate-financial-readiness-queries`**（`13/19`）：财务就绪查询加速已做前期优化，余备份库建索引压测、生产授权窗口建索引与周日对账时长 ≤2.5h 验收。
8. **`add-quote-api-data-capability-improvements`**（`18/25`）：量化平台 13 项 API 能力改进核心代码已落地，余只读体检脚本、文档口径补齐、`003_add_lot_tick_size.sql` 幂等复核、端到端与 OpenAPI 回归校验。
9. **`consolidate-project-documentation`**（`12/19`）：项目文档总整理已推进过半（本次 Phase 1 结项已完成公司画像域清理与 82 项归档），余主数据/公司行为/LLM/备份文档族收口、`implementation_plan.md` 处置矩阵及 `framework_refactoring_program.md` W1 状态更新。

#### C. 规划就绪——尚未启动实施的专项与框架重构（10 项）
- **数据能力与性能专项（2 项）**：
  10. **`cut-financial-reconciliation-read-amplification`**（`0/29`）：治理 `financial_disclosure_reconciliation_sync` 读放大与 5 小时超时问题。
  11. **`define-equity-trading-calendar-status`**（`0/7`）：明确股票/港股交易日历三态语义（明确休市 vs 日历缺项 vs 读取失败），防止休市日行情误入库。
- **架构收敛与模块化重构（`framework_refactoring_program.md` 规划，8 项）**：
  12. **`unify-instrument-master-and-identity-boundaries`**（`0/16`）：统一证券主数据与跨市场代码后缀边界。
  13. **`unify-quote-maintenance-command-paths`**（`0/23`）：收敛日线行情维护与缺口检测/修复命令链。
  14. **`decompose-research-storage-repositories`**（`0/23`）：按数据域拆分 `ResearchStorageManager` 巨型仓储。
  15. **`extract-corporate-action-application-services`**（`0/20`）：抽离公司行为观测、裁决与复权因子重建应用服务。
  16. **`extract-research-application-services`**（`0/22`）：将研究查询/同步编排从 `DataManager` 抽离。
  17. **`split-api-domain-route-adapters`**（`0/14`）：将 4,800 行 `api/routes.py` 按领域拆分路由适配器。
  18. **`split-scheduler-domain-task-adapters`**（`0/25`）：将 `ScheduledTasks` 领域任务适配器按域拆分。
  19. **`retire-obsolete-entry-points-and-tools`**（`0/18`）：退场遗留兼容入口、一次性迁移与根级探测脚本。

---

## 5. 第二阶段（Phase 2）规划预览

Phase 1 解决的是全市场基线建库（0 → 5,275 家）。后续进入 **Phase 2（年度年报滚动增量更新）** 时，建议新建独立 OpenSpec change，核心设计方向如下：

1. **新旧年报结构化对比与分级更新策略**：
   - 每年新年度报告入库后，先对比上年已审画像与新年报核心经营章节（管理层讨论与分析、主营业务构成、分部收入/产品变动、重大资产重组/并购剥离信号）：
   - **轻度变化（预计多数公司）**：主营业务结构未变，仅做数据/份额/产能/新产品线的增量更新与差异复核，显著降低 token 与时延开销；
   - **重大变化（少数公司）**：触发新增主业、主业变更、借壳/重大资产重组等信号时，自动升级为完整重抽 + 全量源核。
2. **版本演进与历史可追溯性**：
   - 保持历年画像按财年隔离存储与时点语义（避免用下一年年报覆盖历史研究视图），支持跨年度主业变迁追踪。
3. **行业语义增强（后置能力）**：
   - 在通用增量更新稳定后，按 `docs/development/company_profile_industry_research_method.md` 逐步增强分行业产品暴露与产业链图谱。
