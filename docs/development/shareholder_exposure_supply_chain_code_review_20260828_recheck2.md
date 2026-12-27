# 股东画像 / 商品暴露 / 供应链地位 · 第三轮复核

> 日期：2026-08-28（三次审核）  
> 对照：二次复核 `docs/development/shareholder_exposure_supply_chain_code_review_20260828_recheck.md`  
> 团队提交：`a3bed64`（补全 OpenSpec）+ `e07291e`（实现）  
> 范围：只读复核当前 `master`，不改生产逻辑

---

## 1. 给评审人的结论

**上一轮点名的写入路径漏洞，这一轮大部分已经按建议改掉了。** `_limit_candidates` 不再炸；增量会做身份校验；内容 hash 与 merge 用同一套日期规范化；东方财富单标的失败不再打断整批；DCF 组包改为 `include_candidates=False`；匿名词表补上了前五大客户/供应商；合并结果带 per-scope provenance；套保/成本腿/公司批准映射这些主路径保持住了。

**还不能把 OpenSpec 勾选当成“可以全库 apply”。** 三个原因：

1. **对手方法定名在生产数据上仍是证券简称。** 代码不再读 `instruments.name`，但 `company_profiles.company_name` 的生产写入方是 pytdx / BaoStock，填进去的是「证券简称 / code_name」，不是公司全称。测试用全称当 `company_name`，所以测试是绿的，生产仍会把「中国神华」当成 `exact_legal_name`。
2. **repair 对股东快照会写，对关系和暴露只 `held`；而且“推断实控”判定过宽。** 没有 `shareholder_control_changes` 行的官方实控，全库 apply 会被清掉。
3. **`tasks.md` 已全部勾选，但 5.4 / 5.5 / 3.1 的生产语义没有真正闭环。** 勾选超前于代码。

| 模块 | 未来写入 | 本地 repair | 还不能签字的原因 |
|---|---|---|---|
| 股东 | 上一轮残留写入项已对齐 | 会重建快照、清无历史支撑的实控 | 无控制权历史的官方实控可能被误清 |
| 商品暴露 / DCF | 主路径已对齐 | 碰撞只标记 held，不 replay | 审计把“采购+消耗并存”当成碰撞 |
| 供应链 | as-of 跨年已按最新报告期收口 | 简称解析几乎查不到；跨年只 held | 生产 `company_name` 仍是简称 |

**建议：可以继续用新代码做未来同步和只读 audit；不要对全市场 `apply=true all_scope=true`。**

---

## 2. 上一轮条目完成情况

### 2.1 二次复核点名的 R 项

| ID | 状态 | 证据 |
|---|---|---|
| **R1 / C-H6** | **代码改了，生产语义未闭环** | resolver 改读 `company_profiles.company_name`，测试已反转。生产 company profile 链是 pytdx → baostock，两者都把简称写入 `company_name`。 |
| **R2 / S-L1** | 已修 | `_limit_candidates` 改为调用类上的 `_time_sort_key`。 |
| **R3 / C-M7** | 已修（DCF / 公共 API） | `data_manager` DCF 组包和画像 API 默认 `include_candidates=False`。`BusinessProfileResolver.resolve` 自身默认仍是 `True`，内部漏传仍会把候选打进 `profile_version`。 |
| **R4** | 已修 | 增量复用 `_snapshot_matches_instrument`。Provider 仍用请求标的盖章，没有核验返回证券代码。 |
| **R5 / C-M8** | 已修 | `_ANONYMOUS_COUNTERPARTY` 含前五大/前五名客户与供应商。`关联方` 按他们的 spec 故意不自动归类。 |
| **R6** | 已修 | 多源时顶层 `source=composite`；`scope_raw_provenance` 按 scope 保留。 |
| **R7** | 已修 | `normalize_shareholder_report_date` 用于 merge、hash、persist。 |
| **R8** | **部分** | 有 `BusinessProfileSemanticRepairService`，默认 audit。股东快照可本地重建；关系/暴露 apply 只 `held`。 |

### 2.2 初审高优先级（累计）

| ID | 状态 |
|---|---|
| S-H1 / S-H2 / S-H3 | 保持已修 |
| E-H4 / E-H5 / E-H8 | 保持已修。空 role 不再默认 `revenue`；缺 `economic_role` 时跳过周期调整。 |
| C-H6 | **生产未闭环**，见第 3 节 T1 |
| C-H7 | 未来 as-of 已对齐：先取最新 `report_period`，再用 `relationship_occurrence_key`（不含 `evidence_id`）区分同行多笔。不写 `valid_to`，靠查询收口。 |

### 2.3 中低项（累计）

| ID | 状态 |
|---|---|
| S-M1 / C-M2 / C-M3 / E-M4 / E-M5 / S-M9 / E-M10 / C-L3 | 保持已修 |
| C-M6 | 关系 freshness 已进 as-of SQL 和 `_is_date_eligible`。活动仍是 POINT_IN_TIME，且 as-of SQL 不再对非关系记录应用 `valid_to`（见 T4）。 |
| C-M7 | DCF / API 已修 |
| C-M8 | 已修（关联方除外，属产品选择） |
| E-L2 | 假设别名先 canonical 再查，同义不同值 fail-closed |
| E-L4 | 遗留 migrator 不再 `system_promote`，只报告需走现行 publication |
| S-L5 | 增量报告 `degraded` 改为 `warning`。增量仍无 force-merge，靠周六复核 |

---

## 3. 这一轮仍在的逻辑错误

### T1. 生产法定名仍是证券简称（C-H6 未真正关掉）

**位置**

- `research/business_profile_semantic_runtime.py:616-636`
- `research/providers/pytdx_company_profile.py:234-243`（`name` / `证券简称` / `证券名称` / `code_name`）
- `research/providers/baostock_company_profile.py:87-98`（`code_name` 或 `instrument.name`）
- `config/10_research.json` company_profile 链：pytdx → baostock

Resolver 现在要求 `company_profiles.company_name` 才建实体，这比直接用 `instruments.name` 好。但这两个生产 provider 写入的 `company_name` 就是交易简称。

`test_production_counterparty_resolver_resolves_full_name_not_security_short_name` 把 `company_name` 做成「上海浦东发展银行股份有限公司」、`short_name` 做成「浦发银行」，所以测试通过。生产库对不上这个 fixture。

**后果：** 年报写「中国神华」仍会 `exact_legal_name` 自动解析并具备晋级条件。年报写全称反而可能 unresolved。

**建议：** 在 `company_profiles` 里单独存并只使用真正全称（或官方注册名）。在现有 pytdx/BaoStock 简称字段上，唯一简称必须保持 unresolved。补一条用生产字段语义的测试：`company_name == short_name == "中国神华"` 时不得 resolve。

---

### T2. repair 会误清没有控制权历史的官方实控

**位置：** `research/business_profile_semantic_repair.py:125-134, 176-184`

判定：`control_owner_name` 不在 `shareholder_control_changes` 里，就叫 `shareholder_inferred_controller`。apply 会删掉 ownership 字段。

控制权历史是后来才落库的（`96383c0`）。大量官方巨潮实控可能只有 snapshot、没有 change 行。全库 apply 会把这些名字清掉，覆盖率看起来更“诚实”，画像却丢了真实验证过的实控。

运行手册第 8.2 节把这写成预期行为。对“第一大股东冒充”是对的，对“官方实控但历史表为空”过宽。

**建议：** 仅当 ownership 来自 efinance/akshare，或能证明该名字等于当时第一大股东且无巨潮实控表支撑时，才清。有 `cninfo` provenance 的姓名不要仅因缺少 change 行就删。全库 apply 先停。

---

### T3. 简称解析审计看错了字段，历史脏关系基本扫不到

**位置：** `research/business_profile_semantic_repair.py:139-147`

```python
metadata.get("resolution_basis") == "exact_legal_name"
```

生产行把依据写在：

- 列 `resolution_basis`
- `metadata.entity_resolution.basis`

`metadata.resolution_basis` 通常不存在。旧的唯一简称路径还是 `approved_exact_alias`，即使键写对了也会漏。

apply 对这类 issue 也只 `held`，不会改 `disclosed_name_only`。任务 5.4 说会修，代码没有修。

**建议：** 同时看列和 `entity_resolution.basis`，覆盖 `exact_legal_name` 与 `approved_exact_alias`。有全称证据再绑实体，否则降为 `disclosed_name_only` / held。

---

### T4. as-of SQL 不再对活动 / 角色应用 `valid_to`

**位置：** `research/business_profile_governance.py:1570-1588`

`valid_to` 半开区间只挂在 `PERSISTENT_RELATIONSHIP` 上。`activities`、`value_chain_roles` 仍有 `valid_to` 字段，但 `get_approved_as_of` 不再过滤。

Resolver 里的 `_is_date_eligible` 仍看 `valid_to`。真正选行的是 SQL。活动被显式闭区间后，过期活动仍会作为 current 返回。

当前活动多半 `valid_to is NULL`，所以还没踩中。这是这次改关系 freshness 带出来的回归。

**建议：** 凡是声明了 `validity_end_field` 的类型，as-of 都执行 `[valid_from, valid_to)`。

---

### T5. 暴露碰撞审计把正确状态判错

**位置：** `research/business_profile_semantic_repair.py:313-322`

按 `(scope, commodity, role)` 分组，只要出现两个不同 `source_activity_action` 就报 `exposure_action_collision`。

E-H4 的修复目标正是：同一商品的 `purchases` 和 `consumes` 可以并存。审计把修好的状态标成问题，apply 再 `held`。任务 5.5 要 replay 的是旧的互相 supersede，不是并存本身。

**建议：** 只在“同一 identity / 旧 predecessor 键下只剩一条、但 facts 显示两腿”时才报碰撞。并存的采购+消耗不要 held。

---

### T6. 其它残余（不挡未来写入，但不要当成已验收）

- **身份核验仍是请求字段自比。** Provider 用本地 `instrument_id/symbol/exchange` 盖章，`_snapshot_matches_instrument` 比的是同一组字段。上游返回代码对不上时仍可能写错标的。
- **`official_identifier` 仍是 ticker。** 有人按证券代码当统一社会信用代码去 resolve，会命中。
- **`merge_shareholder_ownership_clues`** 仍直接给 `coverage_scope` 打 ownership 标签，不走实际 scope / composite provenance。后续巨潮实控补丁可能把 repair 重建的 provenance 打乱。
- **Resolver 默认 `include_candidates=True`。** DCF 和 HTTP 已显式 False；内部漏传仍会污染 `profile_version`。
- **company profile 名没有 cutoff。** 用的是当前 `company_name`，不是截止日当时的全称。
- **任务 6.2 的复制库抽样** 从仓库里看不到执行记录。勾选了，但没有可复核的 before/after。

---

## 4. 已经守住、不要回退

- 覆盖率、weaker-guard、readiness 看实际字段。
- 十大按报告期和 `cninfo > akshare > efinance` 选；顶层 source 在多源时为 `composite`。
- 聚合源不写推断实控。
- 北交所 920 冲突不自动挂靠。
- 增量截断：缺 scope 优先，其次最新公告；`max_candidates > 0` 不再 `NameError`。
- 日期规范化对 merge / hash / persist 一致。
- 东方财富单标的异常隔离。
- 采购 / 消耗 / consumer 身份分开；套保 fact_only；能源可走 `energy_cost`。
- `fact_only` 不清 publication 异常。
- executable mappings 不含行业默认；DCF 空列表不回落行业。
- 成本/收入周期方向相反；缺 role 或并列最高强度则不做自动周期调整。
- 假设同义冲突 fail-closed。
- 关系 as-of：最新报告期 + occurrence key，不再按 `evidence_id` 切片。
- 人工批准未解析关系必须确认 `disclosed_name_only`。
- 画像 / DCF 公共读取默认不含候选。
- 公司 profile 的股东投影走本地 snapshot + control history，不打远程。
- repair 默认 audit；apply 必须带 `instrument_ids` 或显式 `all_scope`。
- 遗留暴露拆分不再直接 system promote。

---

## 5. 建议下一轮只做这些

1. **先不要全库 apply。** 只读 audit 可以跑，用来看 issue 分布。
2. **堵住简称自动解析（T1）。** 法定名来源改成真正全称；生产字段语义补测试。
3. **收紧推断实控规则（T2），并修正简称审计字段（T3）。** 之后才能对股东快照做小范围 apply。
4. **补回活动/角色的 `valid_to` 过滤（T4）。**
5. **改暴露碰撞定义（T5）**，不要 held 正常的采购+消耗。
6. 关系/暴露的真正 replay 仍交给现有 publication / review owner，不要在 repair 里另写一套批准循环。

验收：

- `company_name == short_name == "中国神华"` 不得 resolve；全称可以。
- 有 `cninfo` provenance、无 control_changes 的官方实控，audit 不得标 inferred，apply 不得清除。
- 旧 `approved_exact_alias` 简称关系能被 audit 扫到。
- 带 `valid_to` 的过期活动，as-of 不得返回。
- 同一商品采购+消耗同时 approved，audit 不报 collision。

---

## 6. 本稿未做的事

- 没有改生产代码。
- 当前环境没有 `pytest`，没有重跑测试套件。从源码可以确定简称测试用的是全称 fixture，不是生产 provider 字段。
- 没有在生产库上跑 repair audit，因此 T2 的误伤规模未知。
- 没有执行 OpenSpec 6.2 的复制库抽样。
