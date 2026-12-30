# OpenSpec 当前适用范围

其他领域继续按各自 `openspec/specs/` 与 `openspec/changes/` 中仍活跃的 change 执行。本节明确公司画像 Phase 1 结项后的规范基线，避免历史样本合同被误作下一轮执行授权。

## 公司画像 Phase 1 基线（2026-12-28 结项归档）

公司画像固定阅读顺序：[Phase 1 结项总结](../docs/development/company_profile_phase1_summary.md) → [产品总需求](../docs/development/company_profile_product_and_industry_semantic_requirements.md) → [验收计划v2](../docs/development/company_profile_acceptance_program.md) → [交付路径与任务卡](../docs/development/company_profile_delivery_plan.md) → [A/B流程v3.1](../docs/development/ab_role_development_workflow.md)。

- Phase 1 全市场 2025 年报自动化公司画像（`5,275 / 5,275 = 100.00%`）及衍生只读索引已全部完成。
- 原实施 change `restore-company-profile-llm-led-generalization`、`index-company-profile-research-reads` 及其余 5 项历史公司画像 change 已于 2026-12-28 归档至 `openspec/changes/archive/2026-12-28-*/`，核心规范已同步合并至 `openspec/specs/`：
  - `company-profile-llm-led-delivery/spec.md`
  - `company-profile-focused-source-review/spec.md`
  - `company-profile-indexed-research-reads/spec.md`
  - `company-profile-bounded-acceptance/spec.md`
  - `company-profile-a-share-delivery/spec.md`
  - `company-profile-bounded-semantic-workflow/spec.md`
  - `common-llm-gateway/spec.md`
- 后续进入 Phase 2（跨年度增量更新/主业变更识别）或行业语义增强时，应基于上述主规范新建独立 OpenSpec change。

## 历史规则边界（不追改）

以下旧归档规则仅适用于各自历史冻结身份/来源/合同，不再作为新的处理政策：

- `deliver-company-profile-m4-*`、`repair-company-profile-*`、`company-profile-m4-first-expansion`、`common-core-owned-page-gap-repair`：历史样本观察、修复和验收。
- `company-profile-common-core-owned-page-facts` 中的无 LLM 核心完成、旧 bounded workflow 仅缺字段 fallback、早期固定章节/逐字正文规则：仅旧版本行为；可靠结构化数字解析与硬约束继续有效。
- Stage4/Stage5 固定样本、scope/reconcile/aggregate/restricted-promotion 及制造 shadow/OOS 系列：仅历史研究切片，不是日常全市场人工审批制度。

主 spec 中来源绑定、金融时间语义、原数值保真、主体局部优先、幂等及单 owner 等硬约束长期有效；历史冻结成绩、补救轨迹、归档合同和必要证据不追溯改写。新批量或付费 LLM 调用仍须遵守任务卡/运行配置约束，所有临时开发产物遵守 `AGENTS.md` §4.2（`TMPDIR=/home/python/Quote/data/QuoteBak`）。
