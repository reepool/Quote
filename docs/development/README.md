# Quote 开发入口

本文件只提供当前开发入口和权威文档导航，不记录版本宣传、历史规模或已经完成的阶段性需求。

## 1. 开发前必读

按以下顺序读取：

1. `AGENTS.md`：仓库级强制规则；
2. `docs/development/project_development_governance.md`：架构、复用、单一执行链和生产稳定性总纲；
3. 当前功能对应的 OpenSpec spec/change；
4. 当前域的 current 文档或 runbook；
5. 涉及架构或框架重构时读取 `docs/development/system_architecture_refactoring_requirements.md`（唯一权威重构需求纲领；原历史旧纲领已清理，详见 Git 历史）。

历史 requirements、调查和回执只能作为背景，不能覆盖当前目标合同和开发总纲；代码现状不能反过来改变业务目标。

公司画像开发与审核按固定顺序读取：[Phase 1 结项总结](company_profile_phase1_summary.md) → [产品总需求](company_profile_product_and_industry_semantic_requirements.md) → [验收计划v2及进度](company_profile_acceptance_program.md) → [交付路径与任务卡](company_profile_delivery_plan.md) → [A/B流程v3.1](ab_role_development_workflow.md)。Phase 1（全市场 2025 年报 5,275/5,275 自动化覆盖及只读索引）已于 2026-12-28 结项并归档，相关规范已合入 `openspec/specs/`；后续 Phase 2 年度增量更新开启时须新建独立 OpenSpec change。

## 2. 当前架构原则

Quote 是本地优先的模块化单体，使用多个按数据域隔离的 SQLite 数据库。

```text
CLI / API / Scheduler / Telegram / Operator Script
                         |
                         v
             Application Command / Query
                         |
               Domain / Read Service
                         |
              Repository / Provider Port
```

允许多个外部入口，但同一业务动作只能有一个权威实现和一个写入 owner。

以下门面文件受 CI 行数棘轮保护，不得继续新增大段业务逻辑：

- `scheduler/tasks.py`、`api/routes.py`、`database/operations.py`：已完成拆分，现为薄兼容门面；
- `data_manager.py`、`research/storage.py`：仍作为薄兼容门面保留，仅允许必要转发与缺陷修复。

架构重构需求、阶段路线图、依赖和完成状态见 `system_architecture_refactoring_requirements.md`。

## 3. 主要目录

| 目录 / 文件 | 当前职责 |
|---|---|
| `runtime/` | 组合根 `bootstrap.py`（`AppRuntime` 运行模式、生命周期与双进程拓扑防护） |
| `api/` | FastAPI 应用、按域拆分的 `routers/`、`schemas/`、鉴权/错误契约与中间件 |
| `quote_maintenance/` | 行情维护、主数据同步、缺口检测与回补权威服务 |
| `corporate_actions/` | 显式 5 阶段公司行为状态机、复权因子治理与晋升服务 |
| `data_sources/` | 懒激活行情、主数据、公司行为与交易日历上游 provider |
| `database/` | `quotes.db` 异步 SQLAlchemy 模型、`repositories/` 与薄门面 `operations.py` |
| `research/` | 读服务、财务、估值、行业、股东、公告、画像、期货、外汇、商品、`repositories/` 与 `providers/` |
| `scheduler/` | APScheduler、按域拆分的 `adapters/`、`report_projector.py`、依赖 DAG 与任务报告 |
| `utils/` | 共享原语（`InstrumentKey`、日历、SQLite/缓存、LLM 网关、原生监管、worker 上下文与 Telegram 处理模块） |
| `scripts/` | 明确的 operator、回填、迁移和开发验证入口 |
| `config/` | 分文件生产配置及 Pydantic v2 `schemas/` |
| `requirements/`、`pyproject.toml` | 分层依赖清单（`core`/`dev`/`ocr`/`browser`）与项目工具配置 |
| `tests/` | 单元、契约和受控集成测试 |
| `openspec/` | 当前规范、change 和归档 |
| `docs/` | current 文档、runbook 和开发治理（运维拓扑、worker 隔离矩阵与退场审计见 `docs/operations/`） |

生产模块不得 import `scripts/`、`tests/` 或 OpenSpec evidence。

## 4. Python 环境

项目当前使用 Python 3.10+。本机 Quote 环境通常位于：

```bash
/home/python/miniconda3/envs/Quote/bin/python
```

运行命令时优先显式使用该解释器，不永久修改用户 shell 配置。

### 统一开发临时目录

整个项目统一使用 `/home/python/Quote/data/QuoteBak`，强制要求见 `AGENTS.md` §4.2。
每个新开发终端执行：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
```

独立 Shell、AI 工具调用或自动化开发命令使用：

```bash
bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/<test_file>.py
```

入口统一设置 `TMPDIR`、`TMP`、`TEMP`、`SQLITE_TMPDIR`，以及 pytest、pip、npm、Ruff、
mypy、Matplotlib、Node 的临时／缓存位置；开发进程禁止生成 Python 字节码文件，
Makefile 自动使用此入口。
开发入口还通过 `QUOTE_DEV_LOG_DIR` 将应用开发日志放到 `QuoteBak/logs`；
生产服务未设置该开发变量时，继续使用原日志配置。
直接运行 pytest 时，测试配置也会将 `tempfile` 和测试缓存落到该目录。
一次性脚本、备份和显式输出使用其下的任务子目录，不能再写死 `/tmp`。
该目录当前是 NFS 挂载；启动时须确保挂载可写。环境变量由新启动进程继承，已运行进程
需要在合适时机重新启动才会生效。系统和编辑器自身的临时文件由各自进程环境决定。
正式来源、交付及必要审核证据继续保存在既定持久目录；临时产物不提交 Git。

OpenSpec CLI 位于：

```bash
/home/python/.nvm/versions/node/v24.7.0/bin/openspec
```

## 5. 开发流程

### 5.1 小型修复

极小改动（如单文件几行 typo、单个配置项微调、1–2 步内可完成的明确小修）可按 `ab_role_development_workflow.md` §0 豁免直接走以下闭环；其余常规修复默认仍按 §5.3 采用 A/B 分工：

1. 记录 `git status --short --branch` 基线；
2. 找到当前业务入口和最小调用链；
3. 修复错误并运行相关测试；
4. 检查没有新增第二条执行路径；
5. 更新 current 文档；
6. Review、提交并推送本人改动。

### 5.2 复杂功能或框架改造

1. 使用 OpenSpec proposal 明确业务验收和非目标；
2. 绑定现有 spec 或框架纲要 requirement/workstream；
3. 声明生产不变量、兼容和回滚条件；
4. 按纵向切片实施，不先建设通用平台；
5. 每个切片形成可运行的输入到输出路径；
6. 删除被替代的旧实现或登记限期兼容；
7. 完成后归档 change 并更新文档索引。

框架改造不得在同一 change 中同时重排多个无关业务域。

### 5.3 A/B 分工（默认开发模式）

Quote 开发类任务默认采用 A/B 协作模式（主会话 A 负责规划、冻结合同、发卡、末端独立审核并负总责，子代理或独立执行者 B 负责具体实施、自检和回归），唯一流程说明见 `ab_role_development_workflow.md`（v3.1）。B 的模型由用户指定，同会话首次派发前未指定时由 A 主动询问并沿用；纯只读问答/分析不走 A/B，极小改动允许豁免。A0 冻结目标、样本、合同、预算和停止条件；B 在一个连续窗口内完成卡内实现、P0/P1 修复、直接回归和正式复验；A 在卡末独立核对 `git diff`、业务语义与验证回执。B 不得自行扩批、改分母、改阈值或扩大模型权限。既有已冻结或在途交付按原合同审核，不自动改变历史成绩或生产授权。

## 6. 测试与验证

优先运行与改动直接相关的测试：

```bash
/home/python/miniconda3/envs/Quote/bin/python -m pytest <target>
```

验证顺序：

1. 当前业务验收；
2. 核心金融和时间语义；
3. 当前 bug 回归；
4. 现实兼容边界；
5. 受影响的共享接口。

普通单元测试不得依赖实时网络。重构写入路径使用 fixture 或临时数据库，不在生产数据库上试验。

## 7. 文档规则

`docs/README.md` 是唯一总索引。新增或修改文档必须标明其类型：

- current：当前架构、接口、配置；
- runbook：当前可执行运维步骤；
- requirements：尚未完成或持续有效的需求；
- historical：已经完成的调查、回执或迁移记录。

同一功能只保留一份 current 文档和必要 runbook。历史内容在有效规则进入 current 文档或 OpenSpec spec 后删除，不建立长期 legacy 文档目录。

## 8. 关键文档

- `project_development_governance.md`：长期开发总纲；
- `system_architecture_refactoring_requirements.md`：系统架构重构唯一权威需求总纲与动态进度台账（原历史旧纲领已清理，详见 Git 历史）；
- `company_profile_product_and_industry_semantic_requirements.md`：全 A 股核心骨架、主体默认政策、基础商品暴露和持续任务路线的唯一权威总需求；
- `../../openspec/changes/archive/2026-09-17-deliver-a-share-core-profiles-and-commodity-exposure/`：已归档的全 A 股通用骨架与基础商品暴露实施；生产仍未授权；2026-09-17 首次观察未过 4.1 门槛；
- `../../openspec/changes/archive/2026-09-17-interpret-owned-page-company-total-and-bank-income-mix/`：已验收并归档的 `owned_page_facts=v4`；重新核原文后 recall 7/7、accuracy 7/7，4.1 数字门槛此次算过；独立 Review 已通过；不是生产授权；
- `../../openspec/changes/archive/2026-09-24-read-as-of-shenwan-l1-for-profile-strata/`：已归档的 as-of 申万一级名称读取。正式历史行只有股票代码、行业代码、计入日期和更新时间；一级名称沿同版本活动 taxonomy 父链解析；顶层 `sw_l1_name` 优先；不读嵌套 L1 名称；断链为 `other`；不回退 cutoff 后的当前 membership。2026-09-17 `service_available_count=0` 只是修复前历史基线，修复后尚未重新探查正式 registry；不是生产授权；
- `../../openspec/changes/archive/2026-09-25-expand-company-profile-m4-first-expansion/`、`../../openspec/specs/company-profile-m4-first-expansion/spec.md`：首次扩大已于 2026-09-25 执行、关闭并归档。固定样本为 600004.SH / service 与 600006.SH / manufacturing。原始观察 recall 0/9、accuracy unassessed、mode completed，正式 closure v2 已写入。`expansion_gates_met=false`，`scale_quality_claim_allowed=false`，生产仍为 `not_authorized`；
- `../../openspec/changes/archive/2026-09-26-repair-common-core-first-expansion-owned-page-gaps/`、`../../openspec/specs/common-core-owned-page-gap-repair/spec.md`：owned-page repair 已于 2026-09-26 归档。`owned_page_facts=v8` 仍是 owned-page 组件版本。该次历史观察为 recall 8/9、accuracy 8/8、critical numeric errors 0、`expansion_gates_met=false`。不授权下一轮扩大、规模质量或生产；
- `../../openspec/changes/archive/2026-09-26-connect-explicit-material-input-role-to-common-core/`、`../../openspec/specs/explicit-material-input-role/spec.md`、`../../openspec/specs/company-profile-common-core-owned-page-facts/spec.md`：显式原材料投入角色已于 2026-09-26 归档。当前完整 identity 为 `owned_page_facts=v8` + `material_input_facts=v1`。固定两家公司、该 identity 的局部验收为 recall 9/9、accuracy 9/9、critical numeric errors 0、`expansion_gates_met=true`。这不等于全市场或规模化质量；`scale_quality_claim_allowed=false`，生产仍为 `not_authorized`。该 9/9 不覆盖、也不伪造 v8 的 8/9 历史观察；
- `company_profile_industry_research_method.md`：行业增强研究方法，不是全市场基础画像前置门；
- `company_profile_industry_requirements_template.md`：独立行业 requirements 模板；
- `company_profile_industry_sample_manifest.template.json`、`company_profile_industry_gold_annotation.template.json`：`research_contract_only` 的样本与 gold 标注模板；
- `company_profile_industry_benchmark_acceptance_template.md`：行业 benchmark 验收模板；
- `company_profile_manufacturing_materials_research_index.md`：已通过阶段 3 研究验收的制造/材料行业研究包入口，仍未授权生产；
- `company_profile_manufacturing_materials_requirements.md`：制造/材料行业需求合同；
- `company_profile_manufacturing_materials_llm_contract.md`：按章节任务拆分的 LLM `extract/repair/verify` 合同；
- `company_profile_manufacturing_materials_gold_annotations.v1.json`、`company_profile_manufacturing_materials_benchmark_acceptance.md`：制造/材料 Gold 与验收基线；
- `company_profile_manufacturing_materials_review_log.md`：制造/材料外部审核和用户裁决的 append-only 日志；
- `company_profile_common_semantic_model.md`：阶段 4 历史实现及可复用模型参考，后续依照当前总需求；
- `open_issues_backlog.md`：当前数据能力问题；
- `research_data_engine_execution.md`：研究引擎实施主线；
- `../architecture.md`：按当前代码和配置维护的系统架构概览；
- `../README.md`：完整文档索引。
