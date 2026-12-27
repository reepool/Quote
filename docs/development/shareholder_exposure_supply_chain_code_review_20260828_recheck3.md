# 股东画像 / 商品暴露 / 供应链地位 · 第四轮复核

> 日期：2026-08-28（四次审核）  
> 对照：第三轮 `docs/development/shareholder_exposure_supply_chain_code_review_20260828_recheck2.md`  
> 团队提交：`f277390`（收紧 OpenSpec）+ `7f4803f`（实现）  
> 范围：只读复核当前 `master`，不改生产逻辑

---

## 1. 给评审人的结论

**上一轮点名的五条逻辑洞（T1–T5），这一轮在代码合同上已经按建议改对了。** 简称不再当法定名；推断实控改为看 provenance；简称审计改看列和嵌套 basis；as-of 对活动/角色也执行 `valid_to`；暴露碰撞不再把采购+消耗并存当错误。

**这一轮没有再发现会把错误实控、错误暴露腿或行业默认可执行映射写进主路径的新高优先级漏洞。**

还不能把 OpenSpec 勾选理解成“全库 apply 已验收”，原因换成了运营完备性，不是同一类写错数据的 bug：

1. **受治理全称目前没有生产写入方。** Resolver 会 fail-closed，所有具名对手方先走 `disclosed_name_only`。这是对的，但「全称可以自动 resolve」在生产里还做不到。
2. **repair 对股东推断实控和机器批准的简称关系可以小范围 apply；关系和暴露的 replay、复制库抽样仍没有。** `tasks.md` 5.3 / 5.4 / 4.4 / 4.6 勾选超前。
3. **还有几条低优先级残余**，见第 3 节。它们现在不会改 DCF 公式，但内部漏传或旧补丁路径仍可能把口径打乱。

| 模块 | 未来写入 | 本地 repair | 现在能不能签字 |
|---|---|---|---|
| 股东 | 已对齐 | 只清“聚合源 + 等于第一大股东”的推断实控；官方无历史行会保留 | 可以继续日常同步；小范围 apply 可以，全库仍先 audit |
| 商品暴露 / DCF | 已对齐 | 只报告旧 predecessor 跨 action 覆盖，apply 仍 held | 可以继续日常发布 |
| 供应链 | 简称不再自动解析；空实体集不再中止文档 | 机器批准的简称关系可通过 review owner 隔离为 held | 可以继续生产；全称自动解析要等真正的全称源 |

---

## 2. 第三轮条目对照

| 上轮 ID | 状态 | 现在怎么走 |
|---|---|---|
| **T1 / C-H6** | **合同已修，生产全称源未接上** | `legal_name` 只接受 `profile_json` 里带 `official_company_registration` / `official_legal_name` / `exchange_registered_issuer` 的值。pytdx / BaoStock 的展示名进 `company_name` / `short_name`，storage 会剥掉无权威的 `legal_name`。空实体集不再抛错。测试已覆盖「无权威全称不落库」和「唯一简称 unresolved」。 |
| **T2** | 已修 | 官方源（cninfo / 交易所）即使没有 control_changes 也保留。只有聚合源且名字等于十大第一名才标 `shareholder_inferred_controller` 并允许清除。来源不明标 `shareholder_controller_provenance_ambiguous`，apply 不写。 |
| **T3** | 已修 | basis 看列、`entity_resolution.basis`、`metadata.resolution_basis`，并覆盖 `approved_exact_alias`。apply 走 `system_hold_approved_record`，不覆盖人工决定。 |
| **T4** | 已修 | `get_approved_as_of` 对所有声明了 `validity_end_field` 的类型执行半开区间。有过期活动/角色/关系的测试。 |
| **T5** | 已修 | 碰撞改为：已批准行的 `supersedes_exposure_id` 指向另一条、且 `source_activity_action` 不同。并存的采购+消耗不会进这个集合。 |
| **T6 残余** | 部分还在 | 见第 3 节。 |

上一轮之前已经修好、这次没有回退的边界（十大权威合并、DCF 不含候选、成本腿方向、套保 fact_only、北交所 920、日期规范化等）仍然成立。

---

## 3. 这一轮还在的问题

按会不会写错生产结果排，不再把“还没有全称数据源”当成和 T1 同类的逻辑 bug。

### U1. 受治理全称没有生产写入方（运营缺口，不是解析器漏洞）

当前 company profile 链仍是 pytdx → baostock。两者都不填 `legal_name_authority`。Resolver 因此得到空实体集，具名客户/供应商全部 `disclosed_name_only`。

这比“用简称冒充全称”安全。代价是：年报写「上海浦东发展银行股份有限公司」也不会自动绑到 `600000.SH`，直到有官方全称源按合同写入。

**建议：** 单独加一个只写全称+权威的本地/官方源，不要改 pytdx/BaoStock 的展示名语义。在那之前保持 fail-closed。

---

### U2. `BusinessProfileResolver.resolve` 默认仍是 `include_candidates=True`

DCF 和 HTTP 画像 API 已显式传 `False`。内部或脚本漏传时，`profile_version` 仍会被候选污染。这是脚踏，不是当前 DCF 主路径。

**建议：** 把 resolver 默认改成 `False`，诊断调用再打开。

---

### U3. `merge_shareholder_ownership_clues` 仍绕过实际 scope / composite provenance

巨潮实控补丁仍直接给 `coverage_scope` 打 ownership 标签，不重建 `scope_raw_provenance` payload。日常 CNInfo 补丁之后，repair 看到的 ownership 源可能只有 `scope_sources` 字符串。官方源仍会被 T2 规则保留，所以不会误清；provenance 完整性和后续 audit 会变差。

**建议：** 补丁写入走同一套 `actual_shareholder_coverage_scope` + per-scope provenance。

---

### U4. 后来解析成功时，旧的 disclosed-name 行不会被显式 supersede

新行因 `relationship_id` 含 `evidence_id` / `entity_id` 而另写。as-of 按最新报告期 + occurrence key 只留一条，所以 current 读取是对的。库里会同时存在 approved 的旧 disclosed 行和新 resolved 行；repair 也不会去闭旧行。

任务 2.4 写的是 successor 要 supersede。代码只在晋级成功后关掉 catalog exception。

**建议：** 同 occurrence、后解析成功时写 `supersedes_relationship_id` 或闭 `valid_to`。不是当前读取错误，是历史并发 approved 偏多。

---

### U5. 简称审计依赖 `company_profiles.short_name`

机器批准的简称关系，若 `entity_id` 在 `company_profiles` 里没有行，或 `short_name` 为空，audit 扫不到。历史用 `instruments.name` 解析、后来没写 profile 的行会漏。

**建议：** 同时对比 quotes `instruments.name` / profile `company_name` / `short_name`。

---

### U6. OpenSpec 勾选仍然超前

- 4.4 暴露 replay：apply 对碰撞仍只 `held`，没有走现行 publication 重放。
- 4.6 声称的并存/真碰撞临时库测试，repair 测试文件里没有。
- 5.3 / 5.4 复制库抽样和“可以生产 apply”的证据，仓库里看不到。

运行手册已写明：官方实控无历史行要保留；全库 apply 必须先复制库。这个文档约束是对的，勾选不能代替抽样。

---

## 4. 已经守住、不要回退

- 展示名 ≠ 法定名；无权威全称不得进 resolver。
- 空实体集不中止年报生产，具名关系保留为 `disclosed_name_only`。
- `identity_status` / `resolution_status` 在生产写入时同时写成 canonical 值；冲突或未知时批准 fail-closed。
- 人工批准 disclosed-name 仍要 `confirm_disclosed_name_only`。
- 推断实控必须是聚合源 + 等于第一大股东；官方源不因缺 change 行被删。
- 简称误绑定：只隔离无人工决定的机器批准行，保留证据和 audit。
- as-of：知识区间 + `[valid_from, valid_to)` + 关系 freshness + 最新报告期 cohort。
- 采购/消耗身份分开；套保 fact_only；DCF 只收公司批准映射。
- repair 默认 audit；apply 必须带标的或显式 `all_scope`；无网络、无 LLM。

---

## 5. 建议

日常股东同步、画像读取、暴露发布可以继续用当前代码。

repair：

- 可以只读 audit。
- 可以对**已证明**的 `shareholder_inferred_controller` 和机器批准简称关系做小范围 apply。
- **不要**在看到复制库 before/after 之前跑 `apply=true all_scope=true`。

下一轮如果还要收口，只做运营项，不要再改主路径语义：

1. 接一个真正的全称+权威写入方（U1）。
2. resolver 默认 `include_candidates=False`（U2）。
3. 实控补丁走同一套 provenance（U3）。
4. 补暴露碰撞/并存测试，并在复制库跑一遍 audit。

---

## 6. 本稿未做的事

- 没有改生产代码。
- 当前环境没有 `pytest`，没有重跑测试套件。结论来自 `7f4803f` 与相关测试的源码对照。
- 没有在生产库或复制库上跑 repair audit，因此 U5 的漏检规模未知。
