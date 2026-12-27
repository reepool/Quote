# 股东画像 / 商品暴露 / 供应链地位 · 修正后复核

> 日期：2026-08-28（二次审核）  
> 对照：初审 `docs/development/shareholder_exposure_supply_chain_code_review_20260828.md`  
> 团队提交：`fe8a958`（OpenSpec）+ `037f2f9`（实现）  
> 范围：只读复核当前 `master` 代码，不改生产逻辑

---

## 1. 给评审人的结论

**未来写入路径上的 8 条高优先级，大部分已经按建议改对了。** 股东 completeness 开始看字段而不是标签；十大不再 first-wins；采购/消耗不会互相 supersede；期货 DCF 不再把行业默认当成公司批准暴露。

**还不能说“审完可以收工”。** 原因有三：

1. **供应链对手方解析只做了一半。** 唯一证券简称不再写成 `approved` 别名，但 `instruments.name`（生产里就是证券简称）仍被当作 `legal_name`。唯一简称仍然会按 `exact_legal_name` 自动解析。同时还拿掉了 `company_profiles.company_name`，全称匹配可能反而变弱。
2. **库里已有脏数据没有修。** OpenSpec 第 5 节的 audit/apply 命令没有落地。旧的推断实控、first-wins 十大、简称自动解析、互相覆盖的暴露，会继续被 API / DCF 读到。
3. **这次修正自己带进了一个会炸的 bug，以及几条验收没对准的回归测试。**

对照他们自己的 `openspec/changes/correct-shareholder-exposure-supply-chain-semantics/tasks.md`：第 1、3、4 节写了一部分，第 2、5、6 节基本没动；`tasks.md` 全部仍是未勾选。

| 模块 | 未来写入 | 已落库历史 | 还不能签字的原因 |
|---|---|---|---|
| 股东 | 主路径已对齐 | 未 repair | 增量不校验返回身份；`max_candidates>0` 会 `NameError` |
| 商品暴露 / DCF | 主路径已对齐 | 未 replay | DCF 组包仍 `include_candidates=True`，`profile_version` 会被候选污染 |
| 供应链 | 集中度/份额/跨年 as-of 已对齐 | 未 supersede | 唯一简称仍当法定名；抽取层匿名词表没扩 |

---

## 2. 初审条目对照

### 2.1 高优先级

| ID | 状态 | 现在怎么走 | 还剩什么 |
|---|---|---|---|
| **S-H1** | 已修 | `actual_shareholder_coverage_scope()` 看户数+日期、十大完整性、实控姓名/控制方式。weaker-guard、merge、readiness blocker 都用实际 scope。 | Provider 仍可用“有比例无姓名”打 claimed ownership；merge 会改回实际标签。不要再让完整性只读 `coverage_scope`。 |
| **S-H2** | 已修 | efinance / AkShare 的 `_extract_top_holders_info` 不再写 `control_owner_*`。 | 历史快照里已经写进去的推断实控，没有清。 |
| **S-H3** | 已修 | 按 scope 选：更新报告期 → `source_authority`（cninfo > akshare > efinance）→ 完整度。`scope_sources` / `scope_periods` 会重写。 | 顶层 `source` / `source_mode` / `coverage_status` / `raw_payload` 仍留第一次写入的源。API 可能显示 efinance，实际十大已经是巨潮。 |
| **E-H4** | 已修 | predecessor 加上 `source_activity_action` 和 `consumer_id`。 | 已互相覆盖的旧 publication 没有 replay。 |
| **E-H5** | 已修 | `hedges` 停在 `fact_only` / `hedge_publication_rule_unsupported`。能源产品 `product_kind == "energy_input"` 走 `energy_cost`。 | 套保仍不发布，这是明确产品选择，不是漏修。 |
| **C-H6** | **未完成（仍高）** | 去掉了 unique `short_name` 的 approved 别名。 | 见第 3 节。`legal_name = instruments.name`，`official_identifier = ticker`。 |
| **C-H7** | 基本已修 | 关系 as-of 身份不再含 `evidence_id`；`ROW_NUMBER` 按 `report_period DESC` 留最新。合同 / `source_row_key` 用来区分同行多笔。 | 不写 `valid_to` / `supersedes_relationship_id`。`freshness_days=550` 对 PERSISTENT 类不生效。LLM 关系目前通常没有 `source_row_key`，所以跨年能塌缩；一旦把带 `evidence_id` 的表格 `source_row_key` 接进来，会再次全部 current。 |
| **E-H8** | 基本已修 | resolver 的 `executable_exposure_mappings` 只含公司批准映射。DCF 在传入该列表时过滤 `source=approved_company_business_profile` 和已知 role；空列表直接 `unavailable`，不再掉进行业默认。成本腿分位取反。同等 materiality 多条则不做周期调整。 | `_merge_mappings` / 冲突检测的 key 仍把空 role 当成 `"revenue"`。`_cycle_adjusted_margin` 在 context 缺 `economic_role` 时默认 `"revenue"`。 |

### 2.2 中优先级

| ID | 状态 | 说明 |
|---|---|---|
| **S-M1** | 已修 | 十大必须同一报告期、名字不重复；混日期不算实际 `top10_holders`。 |
| **C-M2** | 已修 | `_validate_anonymous_direction`：`前五大客户` 不能配 inbound，`前五大供应商` 不能配 outbound。 |
| **C-M3** | 已修 | 具名 / 匿名份额都走 `_normalize_disclosed_share`，`30` + `%` → `0.30`，无单位的 `30` fail-closed。 |
| **E-M4** | 基本已修 | 按 `transmission_strength` 选，不再扫 diagnostics 第一项；并列最高强度直接放弃。 |
| **E-M5** | 已修（发布路径） | `_publication_promotion_gates` 从 fact / evidence provenance 算 `candidate_current` 和 `semantic_proof`。文档 family 异常路由里仍有写死 `True`，不在 publication 主路径。 |
| **C-M6** | 部分 | `temporal_coverage` 已含 relationships。`select_current_business_profile_activities` 只去重同一申报，不按报告期淘汰旧活动。关系 freshness 未进入 as-of SQL。 |
| **C-M7** | **未修** | `data_manager.py` DCF 组包仍 `include_candidates=True`。`lineage_hash` 只哈希 approved，但 `profile_version` 哈希整包，候选会进估值 lineage。 |
| **C-M8** | **未修** | `_ANONYMOUS_COUNTERPARTY` 仍无“前五大客户 / 前五大供应商 / 关联方”。模型不标 `anonymous` 时，这些标签仍会落成未解析具名边。生产侧校验只在已经 `anonymous=true` 时生效。 |
| **S-M9** | 已修 | 北交所 920 别名冲突时 `index.pop`，不再先到者赢。 |
| **E-M10** | 已修 | 只在 `published` / `unchanged` 时 resolve publication 异常。`fact_only` 不再被当成成功清缺口。 |

### 2.3 低优先级 / 潜伏

| ID | 状态 | 说明 |
|---|---|---|
| **S-L1** | **修坏了** | 见第 3 节 `_limit_candidates`。生产 `max_candidates=0`，日常不踩。 |
| **E-L2** | 基本已修 | `component_lineage` 已含 `consumer_id` 和 `source_activity_action`，`exposure_id` 随之分开。假设别名仍映射同一字段，同义冲突时后写覆盖。 |
| **C-L3** | 已修 | 人工批准 `disclosed_name_only` 必须带 `confirm_disclosed_name_only`。 |
| **E-L4** | 未动 | `business_profile_exposure_components.py` 仍 `system_promote_record`，绕过 11-gate。 |
| **S-L5** | 部分 | readiness 已按标的交集计 `complete_required_scope_instrument_count`，blocker 也改用交集。增量仍无 `force_merge`。影子/周六复核不再把 `degraded` 当 success；**每日增量报告仍把 `degraded` 当 success**。 |

---

## 3. 这次修正引入或暴露的问题

按“会不会写错 / 会不会让估值或覆盖率撒谎”排，不按文件顺序。

### R1. 唯一证券简称仍会被当成法定名称（C-H6 未闭环）

**位置：** `research/business_profile_semantic_runtime.py` `build_business_profile_counterparty_resolver`

当前实现：

- 只读 `instruments.name` 作为 `legal_name`
- `aliases = []`
- `official_identifier = instrument_id`（ticker）
- 不再加载 `company_profiles.company_name`

`data_manager` 里空公司总览把 `instrument.name` 同时填进 `company_name` 和 `short_name`。A 股主数据的 `name` 就是证券简称。

**后果：**

- “中国神华”这类唯一简称仍然 `exact_legal_name` 自动 resolve，需求要求简称必须人工审核。
- 年报里常见的全称（“中国神华能源股份有限公司”）反而可能不再命中，因为全称源被拿掉了。
- 这比“只删 approved 别名”更危险：别名路径没了，简称路径换了个名字还在。

回归测试 `test_production_counterparty_resolver_uses_only_unique_governed_aliases` **仍锁定旧行为**（`aliases == {"唯一示例"}`，且简称能 resolve）。`037f2f9` 没改这个测试。说明这条验收要么没跑，要么没按 spec 反转预期。

**建议：** 法定名只用 `company_profiles.company_name`（或等价全称字段）。`instruments.name` / `short_name` 最多进待审核别名。把上述测试改成：唯一简称 unresolved；全称才 resolved。

---

### R2. `_limit_candidates` 在 `max_candidates > 0` 时会 `NameError`

**位置：** `research/shareholder_incremental_sync.py:502-517`

`@staticmethod` 里写了 `self._time_sort_key(...)`。`self` 在这里不存在。

生产配置 `incremental.max_candidates = 0`，函数开头直接返回，所以现在不炸。任务 1.5 明确要求“bounded 时最新优先”。谁把配置改成正数，增量扫描会在截断候选时直接异常。

**建议：** 改成 `@classmethod`，或写成 `ShareholderIncrementalSyncService._time_sort_key(...)`，并补 `max_candidates=1` 的测试：缺 scope 优先，其次最新公告。

---

### R3. DCF 组包仍把候选打进 `profile_version`（C-M7）

**位置：** `data_manager.py:10234`，`research/business_profile_governance.py:1787, 1951-1961`

```python
include_candidates=True
```

`lineage_hash` 只收 approved facts / executable mappings，这点是对的。`profile_version` 哈希整个 payload，里面有 `candidate_facts` / `candidate_exposures`。DCF 把 `profile_version` 和 `lineage_hash` 一起写进 bundle lineage。

**后果：** 候选关系增减会改估值输入指纹，即使公式不读这些数字。和 spec“候选不得进入 executable input hash”不一致。

**建议：** DCF / 批准画像组包 `include_candidates=False`。诊断接口再显式打开。

---

### R4. 增量同步没有做全量那条身份校验

**位置：** `research/shareholder_incremental_sync.py:597-604`（对比 `shareholder_sync.py:332`）

全量 / force-merge 会丢弃 `instrument_id/symbol/exchange` 对不上请求标的的 snapshot。增量只看 `instrument_id in remaining_ids`，然后直接 merge。

Provider 仍然用请求里的 `instrument_id` 盖章，不读返回证券代码。叠加北交所 920 别名时，增量比周六全量更容易把错公司写进去。

**建议：** 增量复用 `_snapshot_matches_instrument`。Provider 侧仍应核对返回代码（任务 1.4，这次没做）。

---

### R5. 抽取层匿名词表没扩，集中度方向校验够不着主路径（C-M8）

**位置：** `research/business_profile_semantic_extraction.py:72-85, 2686-2689`

生产已能在 `anonymous=true` 且标签为“前五大客户”时拒掉错误方向。抽取层只有“客户A / 某供应商 / 主要客户”这类词。年报更常见的是“前五大客户”“关联方”。

模型若不标 `anonymous`，这些行仍走具名关系 → `disclosed_name_only` / `catalog_proposal`，而不是匿名集中度事实。

**建议：** 把“前五大客户 / 前五大供应商 / 关联方 / 前五名客户”加进 `_ANONYMOUS_COUNTERPARTY`，或按标签强制 `anonymous`。

---

### R6. 合并结果的“身份证”仍是第一次写入的源

**位置：** `research/shareholder_sync.py:845-861`

scope 内容已经按权威源重选，但 `ShareholderSnapshot.source`、`source_mode`、`coverage_status`、`raw_payload` 仍复制 `existing`。

**后果：** 运维按顶层 source 统计会低估巨潮覆盖；以后按 `raw_payload` 做本地 repair 会修错源。

**建议：** 顶层 source 用十大（或 ownership）的入选源；`raw_payload` 按 scope 分桶保存，或至少记录 `scope_sources` 为权威。

---

### R7. 内容 hash 仍不规范化日期

**位置：** `research/shareholder_incremental_sync.py:992-1032`

merge 的 `_scope_period` 会把 `20260331` 收成 `2026-03-31`。hash 只用 `_clean_text`。同一期两种写法会被增量当成内容变更，反复写。

东方财富单标的异常仍会中断整交易所批次（`efinance_shareholders.py` 循环无 per-instrument `try`）。任务 1.4 这两项都还在。

---

### R8. 历史脏数据没有 repair 入口

OpenSpec 把这当成必须项，不是可选清理。`037f2f9` 没有 audit/apply 命令。

现在库里仍可能存在：

- 第一大股东冒充实控
- 聚合源先到、官方十大进不去的旧快照
- 唯一简称自动批准的关系
- 跨年同时 current 的旧关系（身份键还含 `evidence_id` 的历史行）
- 采购/消耗互相 supersede 后剩下的单腿暴露
- 被标成 `governed_business_profile` 的行业默认 DCF 上下文（这类是即时组装，改代码即生效；快照/关系/暴露则不会）

只改未来写入，API 和估值会继续读旧行。

---

## 4. 已经守住、不要回退的边界

这些在 `037f2f9` 里是对的，后续不要拆掉。

- 覆盖率和 weaker-guard 看实际字段，不看 claimed `coverage_scope`。
- 十大完整性：沪深必须 10 个不重名、同一日期、rank 1–10。
- 实控线索不能由十大或单独持股比例冒充。
- 合并按报告期和 `source_authority`，巨潮可以换掉聚合源十大。
- 北交所 920 冲突不自动挂靠。
- 增量仍走 `_merge_snapshots` 和实际 scope 完整性。
- 采购 / 消耗 / consumer 暴露身份分开。
- 套保只留 fact；能源消耗可走 `energy_cost`。
- `fact_only` 不再清 publication 异常。
- publication gates 从组件 provenance 计算。
- executable mappings 不再并进行业默认。
- 期货 DCF 在拿到 governed 列表后（含空列表）不再回落到行业序列。
- 成本周期与收入周期方向相反；并列最高强度不做自动周期调整。
- 具名份额 `[0, 1]`；匿名方向与标签冲突 fail-closed。
- 人工批准未解析关系必须显式确认 `disclosed_name_only`。
- readiness blocker 按标的交集，不再按 scope 计数加总。
- 影子同步 / 周六复核不再把 `degraded` 报成 success。

---

## 5. 建议下一轮只做这些

不要平行开工第 2、5 节以外的新框架。按这个顺序：

1. **改对手方 resolver（R1 / C-H6）**  
   全称进 `legal_name`，简称不得 auto-resolve。反转 `test_production_counterparty_resolver_uses_only_unique_governed_aliases`。
2. **DCF `include_candidates=False`（R3 / C-M7）**  
   确认 `profile_version` 不再含候选。
3. **修 `_limit_candidates`（R2）**，增量补上身份校验（R4）。
4. **扩匿名词表（R5 / C-M8）**。
5. **落地 OpenSpec §5 的本地 audit/apply**  
   先 dry-run：推断实控、假 scope、简称解析、跨年 current、碰撞暴露。不要在 repair 里打远程或 LLM。
6. 增量 scheduler 不要把 `degraded` 当 success；hash 日期与 merge 同一套规范化。

验收（补初审里还没锁住的）：

- 唯一证券简称不得 resolve；公司全称可以。
- DCF 组包改候选后，`profile_version` 不变。
- `max_candidates=2` 时增量不崩溃，且保留缺 scope + 最新公告。
- 增量拒绝 symbol/exchange 对不上的 snapshot。
- “前五大客户”未标 anonymous 时，进集中度事实或 fail-closed，不进具名边。
- 复制库上跑 repair dry-run，能列出旧推断实控和旧简称解析的稳定 ID。

---

## 6. 关键文件（复核时实际读过）

| 文件 | 这次看什么 |
|---|---|
| `research/shareholder_snapshot_policy.py` | 实际 scope、十大同日、实控字段 |
| `research/shareholder_sync.py` | 分 scope 合并、权威源、身份校验 |
| `research/shareholder_incremental_sync.py` | merge 复用、`_limit_candidates`、hash、缺身份校验 |
| `research/shareholder_announcement_filters.py` | 920 冲突 pop |
| `research/providers/*shareholders.py` | 不再推断实控；efinance 仍整批可被单标的打断 |
| `data_manager.py` | readiness 交集；期货 DCF 公司源过滤；`include_candidates=True` |
| `research/business_profile_exposure_production.py` | 活动键、能源、套保 fact_only |
| `research/business_profile_governance.py` | executable 与行业默认分开；关系 as-of |
| `research/business_profile_semantic_runtime.py` | resolver、publication gates、fact_only 清异常 |
| `research/business_profile_activity_production.py` | 份额、方向、`disclosed_name_only` |
| `research/business_profile_temporal.py` | 关系身份去掉 `evidence_id` |
| `research/business_profile_review.py` | 批准必须确认 disclosed-name |
| `research/professional_dcf.py` | 成本腿周期取反 |
| `scheduler/tasks.py` | 影子/复核不再把 degraded 当成功 |
| `openspec/changes/correct-shareholder-exposure-supply-chain-semantics/` | 他们自己的完成定义；§5 repair 未做 |

---

## 7. 本稿未做的事

- 没有改生产代码。
- 当前环境 `PATH` 上没有 `pytest`，没有重跑单元测试。从源码可以确定 `test_production_counterparty_resolver_uses_only_unique_governed_aliases` 与现实现冲突。
- 没有抽样生产库里的推断实控或简称解析行。
- 没有实现 OpenSpec 的 repair 命令。
