# Quote 文档索引

本文件是当前文档的唯一总索引。当前架构、运行手册、开发约束和历史需求必须分开维护；未列入本索引的开发文档不自动具有当前规范效力。

## 开发总纲

- `docs/development/project_development_governance.md`：长期开发、架构边界、复用、单一执行链和生产稳定性约束
- `docs/development/ab_role_development_workflow.md`：current（v3.1）；Quote 开发类任务默认 A/B 协作模式、B 模型指定、豁免边界、自主修复、独立业务审核和交接流程
- `docs/development/system_architecture_refactoring_requirements.md`：current / 唯一权威重构需求纲领（`ARCH-01`～`ARCH-28`、五阶段路线图、生产不变量与动态治理台账；原历史旧纲领已清理，详见 Git 历史）
- `docs/development/README.md`：当前开发入口和文档使用规则
- `AGENTS.md`：所有 AI 和开发任务必须遵守的仓库级规则

## 当前系统

- `docs/architecture.md`：按当前代码和配置维护的系统架构概览
- `docs/api/restful_api.md`：RESTful API 参考
- `docs/configuration/config_file.md`：分文件配置参考
- `docs/database_guide.md`：SQLite 存储布局与调优
- `docs/financial_data_system.md`：财务数据系统
- `docs/features/scheduler_system.md`：调度任务和生产时间表
- `docs/worker_task_isolation_usage.md`：长任务执行隔离使用说明（worker 运行、`/stop`、心跳与放量协议）
- `docs/telegram_task_manager.md`：Telegram 运维入口

## 行情与主数据

- `docs/features/quote_maintenance.md`：日线行情维护、历史回补、单标的下载和缺口处理
- `docs/features/trading_calendar_management.md`：交易日历
- `docs/development/instrument_master_sync.md`：证券主数据同步与治理
- `docs/development/stock_adjustment_factor_framework.md`：复权因子当前框架（current）
- `docs/development/a_share_canonical_factor_operations.md`：A 股主复权因子运维说明（runbook）

## 研究数据域

- [`docs/development/research_support_engine_v2_requirements.md`](development/research_support_engine_v2_requirements.md)：**权威（current）**；投研支撑引擎 v2 架构、可插拔模块协议（`research/engine/`）、四阶段路线图与 Tier 0/1/2 数据补齐总纲
- `docs/development/research_data_engine_execution.md`：研究数据引擎实施主线与 2027-01-01 基线摘要（历史章节供溯源）
- [公司画像第一阶段结项总结](development/company_profile_phase1_summary.md)：Phase 1 全市场 2025 年报自动化画像成果（5,275/5,275 = 100.00%）、权威模块、SQLite 只读索引、已归档/未完成 OpenSpec 清单与 Phase 2 方向
- [公司画像跨年度滚动更新需求说明书（Phase 2）](development/company_profile_annual_update_requirements.md)：requirements（v2，已拍板 `all_active_st` 全量 ST/`*ST` 覆盖、质量红线优先、默认生成跨期变更账本及 FY2024→2025 双年盲测）；含双层资产关联模型、6 模式分级更新策略、4 级信息有效/失效甄别与 5 大场景细化规范
- [公司画像首读与独立复核命令](development/company_profile_task_usage.md)：只读 API、显式执行计划与单公司首读/复核/补读命令
- [公司画像 HTTP 研究任务与只读 API](research/company_profile_http_tasks.md)：只读索引 API、目录过滤分页及受控研究任务窗口说明
- [公司画像产品总需求](development/company_profile_product_and_industry_semantic_requirements.md)：唯一产品目标；全 A 股公司画像、产品暴露、供应链定位；真实 LLM 语义与程序硬约束分工
- [验收计划v2](development/company_profile_acceptance_program.md)：数量、质量/成本门槛、容错/补救及 S1–S4 完整验收记录（历史冻结成绩保持不变）
- [交付路径与任务卡](development/company_profile_delivery_plan.md)：Phase 1 各阶段开发与交付记录及清理约束
- [公司画像规范适用说明](../openspec/README.md)：主 spec（`openspec/specs/`）与已归档历史 change 的适用边界
- `docs/development/company_profile_industry_research_method.md`：通用链通过后的行业增强，不能阻塞基础交付。
- `docs/development/company_profile_common_semantic_model.md`：历史实现和可复用模型参考，现行语义以产品总需求为准。
- `docs/development/shared_pdf_processing.md`：共享 PDF 解析、选择性 OCR、CPU/GPU canary 与回滚
- `docs/development/common_llm_gateway_architecture.md`：公共 LLM 网关架构与接口（current）
- `docs/development/common_llm_gateway_usage.md`：公共 LLM 网关双池配置与使用说明（runbook）
- `docs/development/fx_market_data_requirements.md`：外汇数据域
- `docs/development/commodity_futures_market_data_requirements.md`：商品期货数据域
- `docs/development/special_commodity_market_data_requirements.md`：特殊商品数据域
- `docs/development/professional_dcf_requirements.md`：专业 DCF 需求与 Phase 1/2 演进口径（配合 `research_support_engine_v2_requirements.md`）

## 运维与问题

- `docs/DATABASE_BACKUP_IMPLEMENTATION.md`：数据库备份 runbook
- `docs/operations/deployment_topology_runbook.md`：单进程 `full` 与双进程（只读 `api` + 独立 `scheduler`）部署拓扑、PID/锁管理与升级回滚手册
- `docs/operations/worker_isolation_write_conflict_matrix.md`：30 项自动调度任务 × 7 SQLite 库写冲突矩阵与 worker 放量/回退手册
- `docs/operations/stage4b_sunset_audit.md`：Stage 4B 兼容门面 AST 调用审计与 `scripts/dev_validation/` 退场清理清单
- `docs/troubleshooting/faq.md`：故障排查
- `docs/development/open_issues_backlog.md`：尚未解决的数据能力和源端问题
- `docs/CHANGELOG.md`：版本变更记录
- [2026-11-09 后端数据反馈回复](后端数据问题与改造需求_20261109_回复.md)：B-01～B-12 核实结论、修复结果、调用迁移和验收边界（代码完成，尚未部署）

## 文档生命周期

- current 文档描述当前代码和稳定边界；
- runbook 必须包含当前可执行命令；
- 未完成 requirements 由对应 OpenSpec change 管理；
- 已完成的需求稿、调查、回执和迁移记录在有效内容合并后删除；
- W1 文档整理（`consolidate-project-documentation`）已于 2026-12-28 归档，后续按 `docs/development/project_development_governance.md` §8 持续维护。
