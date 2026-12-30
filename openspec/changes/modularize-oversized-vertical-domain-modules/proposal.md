## Why

即使完成五大传统核心巨石的拆解，仓库垂直业务域中仍有两类超重单文件严重妨碍代码可读性与后续扩展：① 6 个保留型垂直域单文件已超过 4,000 行（`research/special_commodity_market_data.py` 10,969 行、`research/futures_market_data.py` 10,098 行、`research/announcement_assets/repository.py` 5,329 行 / 118 方法、`research/providers/official_futures.py` 4,499 行、`research/professional_dcf.py` 4,142 行、`research/fx_market_data.py` 4,011 行），外加次级热点 `data_sources/source_factory.py`（2,652 行）；② 公司画像域虽已在 2026-12-29 归档 `ARCH-17` 双代退场并净减 ~9.8 万行，但现存保留文件中仍有 6 个超 1,500 行（`work_infra.py` 3,170 行、`workpaper_review.py` 2,724 行、`reads.py` 2,679 行、`workpaper.py` 2,268 行、`batch_service.py` 2,263 行、`operations.py` 1,743 行），而公司画像 Phase 2 年度滚动更新需求（`docs/development/company_profile_annual_update_requirements.md`）若直接在此上叠加极易引起二次膨胀。本变更（Stage 3A，实现 `ARCH-16` 与 `ARCH-17` 余项收口）按 §3.2 标准域子包骨架对这些超重保留文件完成高内聚拆解，并固化公司画像 Phase 2 架构防回弹护栏。

## What Changes

- **拆分 6 个超 4,000 行垂直域单文件与瘦身 `source_factory.py`**（`ARCH-16`）：
  - 将 `research/special_commodity_market_data.py`（10,969 行）拆为 `research/special_commodity/` 域子包（`models.py`、`policies.py`、`repository.py`、`providers/`、`policy_discovery.py`、`calendar_governance.py`、`read_service.py`、`service.py`），通过包级 `__init__.py` 保持既有外部符号向后兼容；
  - 将 `research/futures_market_data.py`（10,098 行）与 `research/providers/official_futures.py`（4,499 行）拆为 `research/futures/` 与 `research/providers/official_futures/` 清晰模块（按交易所协议/日历治理/主数据/仓储/只读服务分离），复用 `SqliteStoreHelper`；
  - 将 `research/announcement_assets/repository.py`（5,329 行 / 118 方法）按表族与生命周期职责（资产元数据、请求队列、下载与解析状态、只读就绪投影）拆为窄仓储模块；
  - 将 `research/professional_dcf.py`（4,142 行）按假设构建、现金流/WACC 核心引擎、敏感性/情景分析与结果投影拆为 `research/dcf/` 子包（严守零数值漂移）；
  - 将 `research/fx_market_data.py`（4,011 行）拆为 `research/fx/` 子包；
  - 瘦身 `data_sources/source_factory.py`（2,652 行），将路由策略、断路器/诊断状态与懒激活注册表拆分清晰，收敛至合规体量。
- **公司画像保留超标文件轻量化与 Phase 2 架构护栏**（`ARCH-17` 余项收口）：
  - 将 `research/company_profile/work_infra.py`（3,170 行）拆分为存储仓储、工作队列与共享资产注册 3 个窄模块；
  - 将 `research/company_profile/reads.py`（2,679 行）拆分为只读索引层、查询投影层与计划/导出层；
  - 按单一职责拆窄 `workpaper_review.py`（2,724 行）、`workpaper.py`（2,268 行）、`batch_service.py`（2,263 行）与 `operations.py`（1,743 行），使全部活跃模块收敛至 ≤1,500 行硬线以下；
  - 固化 Phase 2 架构防膨胀护栏（AST 门禁）：Phase 2 新能力（1:1 快照 + 1:N 逻辑视图、6 模式路由、跨期对账器、差异 API）严禁回流至 `data_manager.py`/`scheduler/tasks.py`/`api/routes.py`，必须落入 `research/company_profile/` 独立子模块与 `api/company_profile_routes.py`；100% 保护已交付 5,275 家 Phase 1 V3 JSON、`company_profile_read_index.sqlite3` 与官方年报 PDF。

## Capabilities

### New Capabilities

- `vertical-domain-package-modularization`: 定义 6 个超 4,000 行保留型垂直域单文件与 `source_factory.py` 按 §3.2 域子包骨架模块化拆分、包级兼容导出与单文件 ≤1,500 行硬线契约。
- `company-profile-post-retirement-modularization`: 承接已归档 `company-profile-dual-generation-retirement`（`ARCH-17` 双代退场），定义 6 个超 1,500 行保留模块的轻量化拆分、Phase 1 5,275 家资产不可变保护与 Phase 2 架构防膨胀护栏。

### Modified Capabilities

<!-- 既有 `special-commodity-market-data`、`futures-market-data`、`official-futures-source-priority`、`professional-dcf-engine`、`fx-market-data`、`company-profile-llm-led-delivery`、`company-profile-indexed-research-reads` 业务与数值语义 100% 不变。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-16`** 与 **`ARCH-17`** 剩余范围（`ARCH-17` 闭环），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 3A。
- **前置依赖**：`split-research-and-quote-storage-repositories`（Stage 2C，复用 `SqliteStoreHelper` 与窄仓储边界）。
- **单巨石写锁影响**：不触碰五大传统核心巨石（零写锁冲突）。
- **受影响文件**：`research/special_commodity_market_data.py`、`research/futures_market_data.py`、`research/providers/official_futures.py`、`research/announcement_assets/repository.py`、`research/professional_dcf.py`、`research/fx_market_data.py`、`data_sources/source_factory.py`、`research/company_profile/{work_infra,workpaper_review,reads,workpaper,batch_service,operations}.py`、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：零 SQLite 表结构/数据变更；DCF/期货/外汇/特殊商品计算与只读查询 100% 等价；Phase 1 5,275 家 V3 JSON、`company_profile_read_index.sqlite3` 与官方 PDF 零改动；不启用定时付费 LLM 调用。
- **非目标**：不实施公司画像 Phase 2 业务功能本身（Phase 2 由独立业务 OpenSpec change 实施）；不改造 14 份 JSON 强类型配置（归属 Stage 3B）；不引入原生运行时监管器（归属 Stage 3C）。
