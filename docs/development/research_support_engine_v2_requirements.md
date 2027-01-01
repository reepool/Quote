# Quote 投研支撑引擎 v2 权威需求、架构与数据补齐总纲

> **状态**：权威总纲（Active / Frozen for Phase 1–3）  
> **生效日期**：2027-01-01  
> **对应 OpenSpec Change**：`openspec/changes/establish-research-engine-v2-phase1/`（Phase 1）、`openspec/changes/establish-research-engine-v2-phase2/`（Phase 2）、`openspec/changes/establish-research-engine-v2-phase3/`（Phase 3）  
> **治理依据**：[`docs/development/project_development_governance.md`](project_development_governance.md)、[`AGENTS.md`](../../AGENTS.md)

---

## 1. 已拍板关键裁决

1. **跨市场节奏**：Phase 1–3 聚焦做深做透 **A 股**投研底座（保留多币种/多市场接口抽象与基准隔离防错落）；**Phase 4** 再按需补齐港股/美股完整财务与基准体系。
2. **数据获取策略**：纯**官方免费源 + 本地已归档年报 PDF** 为主（仅保留既有 `akshare_proxy_patch` 作为备选兜底），不依赖新增商业财务 API。
3. **活公式 XLSX 依赖**：已批准在 **Phase 2** 引入 `openpyxl` 构建投行级活公式 `.xlsx` 估值底稿。
4. **旧资产清理授权**：授权废除玩具级 `SimpleGrowthDcfEngine`，专业 DCF 统一收口至 `ProfessionalDcfEngine`（后续在 Phase 2 演进为模块化 `research/dcf/v2/`）。`research/company_profile/legacy_context_fallback.py` 暂保留仅供已退役 `/business-profile` HTTP 兼容路由使用，DCF 已切离并接入 Phase 1 年报公司画像只读索引。

---

## 2. 总体架构与可插拔模块协议

Quote 投研支撑引擎 v2 遵循仓库五层架构红线，在 Layer 3 建立轻量级、强类型（Pydantic v2）的可插拔研究模块框架 `research/engine/`，零重型外部编排依赖、零向薄门面回流业务逻辑。

### 2.1 四层能力分工

- **L1 统一 PIT 数据视图与知识适配器层**：
  - `research/dcf_input_governance.py`（累计季报 YTD → TTM 桥接、真实 D&A / ΔNWC / 少数股东权益 / 研发 / 利息 / 所得税 / 投资性房地产提取、公司行为 PIT 现金分红率派生）；
  - `research/knowledge/company_profile_adapter.py`（`kb.company_profile_annual.v1`，只读对接 Phase 1 5,275 家 2025 年报画像 SQLite 索引 + V3 JSON，严格 `effective_knowledge_date <= valuation_date`）。
- **L2 原子计算原语层**：`beta.multi_benchmark.v2`（多市场防错落路由、历史 PIT 申万行业 Beta、Blume/Vasicek 调整、下行 Beta、精确 Student-t 双尾 p 值、Hamada 无杠杆/重杠杆 Beta）、`financial_quality.v1`（PIT 盈利质量、3/5 因子 DuPont、ROIC、CCC、偿债能力、Beneish M-Score、Altman Z-Score 与结构化红旗诊断）。
- **L3 专业领域估值引擎层**：`valuation.dcf.v1`（专业多模型 DCF v1 向后兼容入口）、`valuation.dcf.v2`（`research/dcf/v2/` 投行级多阶段 DCF：2/3 阶段淡出、`mid_year`/`end_of_year` 折现、ROIC 再投资一致性校验、Gordon + Exit Multiple 双终值交叉验证、全部 12 行业模板实算化、Reverse DCF、固定种子 NumPy 蒙特卡洛、`openpyxl` 活公式 `.xlsx` 底稿）、`valuation.relative.v1`（相对估值、历史分位与 `EV/EBITDA` / `EV/EBIT` / `PCF` / `P/FCF` / 股息率 / `PEG` 扩展倍数）。
- **L1 监管指标 PDF 抽取扩展**：`research/financial_regulatory_extractor.py`（纯本地解析银行/保险年报 PDF 监管指标并写入 `financial_numeric_facts`，严格按 `data_available_date <= valuation_date` 注入 DCF 上下文）。
- **L4 决策与编排层（Phase 3 已交付）**：条件概率与贝叶斯推理引擎（`research/probability/`）、仓位管理与组合风控引擎（`research/portfolio/`）、声明式工作流编排器（`research/engine/pipeline.py` DAG）与宏观景气 / ST 涨跌停数据视图（`research/market_regime.py`）。

### 2.2 模块协议与开放 API

| 端点 | 方法 | 鉴权 | 说明 |
|---|---|---|---|
| `/api/v1/research/engine/modules` | `GET` | 只读 | 列出已注册模块、`module_id`、版本、分类（`data_view` / `primitive` / `valuation_model` / `decision_logic`）与启用状态 |
| `/api/v1/research/engine/modules/{module_id}/schema` | `GET` | 只读 | 返回指定模块的 input / config / output JSON Schema |
| `/api/v1/research/engine/modules/{module_id}/run` | `POST` | `require_scopes("write")` | 按统一契约执行单个模块，返回 `ModuleExecutionResult`（含 `input_hash`、`parameter_hash`、`data_available_cutoff`、`lineage`）；未知 `module_id` 返回 404 + `quote_api_error.v1` |
| `/api/v1/research/engine/pipelines/run` | `POST` | `require_scopes("write")` | 声明式执行多模块 DAG 工作流，支持 dot-path `input_bindings`、`fail_fast`/best-effort、最严 `data_available_cutoff` 传播与确定性 `pipeline_hash` |
| `/api/v1/research/dcf/run` | `POST` | `require_scopes("write")` | 结构化执行投行级多阶段 DCF v2（`valuation.dcf.v2`），支持双终值、Reverse DCF、蒙特卡洛与可选活公式 `.xlsx` 底稿 |

**Phase 3 内置注册的 10 个生产模块**：
- `beta.multi_benchmark.v2`（`primitive`）
- `financial_quality.v1`（`primitive`）
- `kb.company_profile_annual.v1`（`data_view`）
- `market_regime.macro_st_limit.v1`（`data_view`）
- `portfolio.position_sizing.v1`（`decision_logic`）
- `prob.bayesian_update.v1`（`decision_logic`）
- `prob.conditional_event.v1`（`decision_logic`）
- `valuation.dcf.v1`（`valuation_model`）
- `valuation.dcf.v2`（`valuation_model`）
- `valuation.relative.v1`（`valuation_model`）

---

## 3. 四阶段演进路线图

| 阶段 | 核心目标 | 关键交付与验收门槛 |
|---|---|---|
| **Phase 1（已完成）** | 底座止血、模块协议确立、Tier 0 本地数据释放 | `research/engine/` 注册表与 API；`kb.company_profile_annual.v1` 接入 DCF；全流量 TTM 桥接；D&A/ΔNWC/少数股东权益/分红率/研发/利息/税率提取；动态 WACC；readiness 同源；券商 PIT 过滤；废除 `SimpleGrowthDcfEngine`；Beta v2 统计与路由升级 |
| **Phase 2（已完成核心能力）** | 投行级 DCF v2 重构与财务质量诊断 | `research/dcf/v2/` 多阶段预测 + Exit Multiple/Gordon 双终值 + ROIC 校验 + Reverse DCF + 固定种子蒙特卡洛；12 个行业模板全部实算化；`openpyxl` 活公式 XLSX 底稿；`POST /api/v1/research/dcf/run`；本地银行/保险年报 PDF 监管指标抽取（`financial_regulatory_extractor.py`）；`financial_quality.v1` 与 `EV/EBITDA / EV/EBIT / PCF / P/FCF / 股息率 / PEG` 扩展倍数 |
| **Phase 3（已交付核心能力）** | 高阶决策引擎与工作流 DAG | 宏观景气序列（严格 `published_at <= as_of_date`）与 ST/涨跌停历史区间（复用 `BacktestQuoteStore` + 板块规则回退）；`research/probability/`（条件概率/Wilson CI/去重叠样本/贝叶斯更新）；`research/portfolio/`（Fractional Kelly/Volatility Target/Risk Parity/Black-Litterman/风控约束）；声明式 Research Pipeline DAG 与 `POST /api/v1/research/engine/pipelines/run` |
| **Phase 4** | 跨市场与外部预期生态扩展 | `HKD_CNY`、HKMA `HKD 10Y`、FRED `USD 10Y`、港股/美股财报（SEC EDGAR XBRL）；追加式 Vintage 一致预期；个人投研笔记与研报知识库插件 |

---

## 4. 数据分层与获取规划（官方免费源 + 本地 PDF 优先）

- **Tier 0（本地已存，Phase 1 直接释放）**：
  - `financials.db`：`financial_facts` 全科目明细（`depreciation_etc`、`amortization_intangible_assets`、`amortization_long_term_deferred_expenses`、营运资本科目、`minority_equity`、`research_and_development_expenses`、`financial_interest_expenses` / `interest_expenses`、`income_tax_expense`、`profit_total`、`investment_property`、`index_deduct_holder_net_profit`）；注意 A 股 Q1/Q3 通常不披露间接法 D&A，需回退至最近已披露年报 D&A 并标注血统；
  - `quotes.db`：`canonical_corporate_action_current` 联表 `canonical_corporate_action_revisions` 现金分红记录（按 `announcement_date <= valuation_date` PIT 聚合派生 `dividend_payout_ratio`）；
  - `company_profile_read_index.sqlite3` + `company_profile_common_core.v1/*.json`：5,275 家 2025 年报 LLM 验证公司画像。
- **Tier 1（A 股投行级投研刚需，Phase 1 运维/Phase 2–3 补齐）**：
  - 北证 50（`899050.BJ`）日线行情与中证 1000 历史成分；
  - 中债完整期限曲线（1Y/3Y/5Y/10Y/30Y）与信用利差曲线（ChinaBond / CFETS）；
  - 公司画像 → 商品/期货暴露映射与核心行业价差定义（零外购，基于本地资产）；
  - 42 家上市银行（CET1/NPL/拨备/NIM）与 5 家上市险企（EV/NBV/偿付能力）年报 PDF 监管指标抽取；
  - 券商分部收入 + 全市场日成交额（本地聚合）+ 两融余额（交易所官方日频）；
  - 历史 ST 区间与涨跌停价、国家统计局/央行宏观景气序列（强制记录发布日 `published_at`）。
- **Tier 2（Phase 4 按需扩展）**：HKEX/US 完整利率/汇率/基准/财报（HKMA、FRED、SEC EDGAR）、追加式 Vintage 一致预期与个人投研笔记库。

---

## 5. 相关文档

- [`docs/development/professional_dcf_requirements.md`](professional_dcf_requirements.md)：专业 DCF 需求与 Phase 1/2 演进口径
- [`docs/development/research_data_engine_execution.md`](research_data_engine_execution.md)：研究数据引擎实施现状与基线
- [`docs/development/company_profile_phase1_summary.md`](company_profile_phase1_summary.md)：Phase 1 年报公司画像结项基线
- [`docs/README.md`](../README.md)：文档总索引
