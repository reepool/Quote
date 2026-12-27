# 股东画像、商品暴露、供应链地位代码审核

> 日期：2026-08-28  
> 对象：股东画像 / 公司业务画像开发团队  
> 范围：已落地生产代码与单元测试（只读审核，本稿不包含修复）  
> 对照代码：`research/shareholder_*.py`、`research/providers/*shareholders.py`、`research/business_profile_exposure_*.py`、`research/business_profile_activity_production.py`、`research/business_profile_semantic_runtime.py`、`research/business_profile_governance.py`、`research/professional_dcf.py`、`data_manager.py`

---

## 1. 给评审人的结论

三条链路都没有把**未批准候选 publication**直接写进可执行暴露映射。估值公式也不读供应链关系金额或集中度数字。

真正会写错本地画像、或改到 DCF 数字的，是下面五类：

1. 股东 required scope 只看标签，不看实控字段；东方财富 / AkShare 会把第一大股东写成实控人。
2. 多源合并 first-wins：先到的十大股东列表盖不住，后到的巨潮官方十大换不进去。
3. 同商品的采购与消耗会互相 `supersede`，成本腿被静默删掉。
4. 行业默认期货映射会被标成 `governed_business_profile`，并按收入高峰去砍周期利润率。
5. 唯一证券简称被预置成已批准别名；跨年客户/供应商因身份键含 `evidence_id` 而全部保持 current。

| 模块 | 主路径 | 对 DCF / 画像的影响 | 最危险的失败模式 |
|---|---|---|---|
| 股东画像 | 巨潮优先 → 快照 + hash 增量 | 不进 DCF；进股东 API / 覆盖率 | required_scope 被标完整，实控为空或被第一大股东冒充 |
| 商品暴露 | 已批准活动 → fact → 映射 → publication | approved 暴露 + 未匹配行业默认可进期货 DCF | 采购/消耗互相覆盖；行业序列按收入高峰砍利润率 |
| 供应链地位 | 具名关系 + 匿名集中度 + 派生价值链角色 | 关系不改公式；候选会进 DCF 上下文 hash | 简称自动解析；跨年关系全部 current；客户/供应商方向可写反 |

优先级统计：高 8、中 10、低/潜伏 5。

---

## 2. 怎么读这份清单

- **高**：会写进生产快照、approved 画像或 DCF 数字，建议本迭代修。
- **中**：口径不一致或治理缺口，建议排期；不修会在边界样本上出错。
- **低 / 潜伏**：当前生产配置或调用路径还没踩中，改配置或接新调用方时会爆。
- 置信度写在每条里。未写的默认高：已对照源码和现有测试。

股东域是本团队主责。商品暴露、供应链地位与公司画像、DCF 共用治理层，一并列出便于接口对齐。

---

## 3. 高优先级

### S-H1. ownership 覆盖被前十大连带打勾

**模块：** 股东  
**位置：**

- `research/providers/efinance_shareholders.py:223-226`
- `research/providers/akshare_shareholders.py:391-394`
- `research/providers/cninfo_shareholders.py:621-624`
- `config/10_research.json` → `modules.shareholders.allowed_scope`

三个 provider 都是：有实控字段就标 `reference_only_ownership_clues`；否则只要有前十大，也标同一 scope。生产 `allowed_scope` 含户数、前十大、实控线索。覆盖率检查只看标签，不看 `control_owner_name`。

**后果：** 巨潮只有十大、没有“实际控制人名称”时，增量任务仍视为 required scope 已齐，不再补抓。API 上实控人为空，覆盖率却显示完整。相关测试还把“空实控 + 有十大 = 完整 ownership scope”锁成了预期行为。

**建议：** ownership scope 只在实控姓名或控股比例非空时打勾。完整性检查改为标签 ∩ 字段，不要只做 subset。

---

### S-H2. 东方财富 / AkShare 把第一大股东写成实控人

**模块：** 股东  
**位置：**

- `research/providers/efinance_shareholders.py:316-322`
- `research/providers/akshare_shareholders.py:519-525`

`_extract_top_holders_info` 取 `holders[0]` 作为 `control_owner_name` / `control_owner_ratio`。第一大股东不等于实际控制人（国资多层、一致行动人、信托持股都常见）。

**后果：** 主路径是巨潮，日常不一定踩。巨潮失败落到 fallback 时，股东画像会把第一大股东当成实控线索写进 snapshot。合并只允许巨潮覆盖已有实控名，聚合源一旦先写进去就会留下。

**建议：** 聚合源不要写 `control_owner_*`。没有巨潮实控表时，只保留十大，ownership 标缺失，不要推断。

---

### S-H3. 多源合并：先到的十大股东永不更新

**模块：** 股东  
**位置：** `research/shareholder_sync.py:736-776`（十大 first-wins 在 748-750；户数同源锁定在 739-746）

```python
merged_top_holders = existing_top_holders or incoming_top_holders
```

只要先到的源列表非空，后到的官方十大、更新报告期全部丢弃。户数只允许同一 `source:mode` 覆盖。`coverage_scope` 却做并集，标签比真实数据更“完整”。

`force_merge_candidates` 含 `cninfo:direct`，本意是补官方数据。若聚合源已经先写入十大，巨潮这次 force merge 也换不掉列表，只能改实控字段。

**建议：** 十大按报告期择优，巨潮优先于聚合源。同日冲突时用官方源覆盖，不要 `or` first-wins。户数允许更新报告期的跨源覆盖，并记录 `scope_sources`。

---

### E-H4. 同商品采购与消耗会互相 supersede

**模块：** 商品暴露  
**位置：**

- `research/business_profile_exposure_production.py:31-36, 609-624`
- `research/business_profile_semantic_runtime.py:6257-6278`

`purchases` 与 `consumes` 都映射到 `feedstock_cost` / `negative`。收入侧会丢掉与销售重复的生产事实；成本侧没有对等去重。`_find_predecessor` 只按 instrument + scope + commodity + role 找未关闭的 approved 暴露。

**后果：** 同一产品既采购又消耗时，后发布的那条会 `supersedes` 先发布的。`get_approved_as_of` 只剩一条，成本腿被静默删掉，而不是并存或合并。

**建议：** predecessor 键加上活动 / fact 类型，或发布前按 `purchases` / `consumes` 去重。不要让两条成本活动共用同一暴露身份。

---

### E-H5. hedges 可升格为 fact，但不能发布；energy_cost 从未从活动导出

**模块：** 商品暴露  
**位置：**

- `research/business_profile_exposure_production.py:31-36, 74-75, 369-371`
- `research/business_profile_semantic_runtime.py:4469-4476`

活动允许 `hedges`，runtime 也会据此造 `exposure_facts` 并走 promotion。`_ACTION_ROLES` 没有 hedges，`publish_basic` 直接抛 `ambiguous_or_unsupported_exposure_direction`。套保停在 fact，进不了 publication。

`purchases` / `consumes` 一律 `feedstock_cost`。电力、柴油这类能源消耗即使目录里有 `energy_cost` 映射，活动路径也永远按原料成本去解析。

**建议：** 明确套保是“只留 fact、不发布”，还是补方向规则。能源消耗按目录 role 解析，不要写死原料成本。

---

### C-H6. 唯一证券简称被写成已批准别名

**模块：** 供应链  
**位置：** `research/business_profile_semantic_runtime.py:616-668`

`build_business_profile_counterparty_resolver` 把 `instruments.name` 当作 `legal_name`，再把唯一的 `short_name` / 旧简称写成 `review_status=approved` 别名。`official_identifier` 填的是 ticker，不是统一社会信用代码。

**后果：** “中国神华”这类唯一简称可以按 `approved_exact_alias` / `exact_legal_name` 自动解析并晋升。同名简称才会停住。这不是模糊匹配，是用交易简称冒充法定身份。需求要求简称必须人工审核。

**建议：** 法定名称只用公司全称 / 统一社会信用代码。唯一简称最多作为待审核别名，不得预置 `approved`。不要把 ticker 当作 official identifier。

---

### C-H7. 跨年客户 / 供应商全部保持 current

**模块：** 供应链  
**位置：**

- `research/business_profile_temporal.py:113-129`
- `research/business_profile_activity_production.py:307-347`
- `research/business_profile_governance.py:2016-2021`

关系的 as-of 身份键包含 `evidence_id`。每年年报是新分区，`valid_to` 为空，也不写 `supersedes_relationship_id`。`get_approved_as_of` 会同时返回 2023/2024/2025 对同一客户的 `sells_to`。

对手方后来解析成功时，`relationship_id` 因 `counterparty_entity_id` 变化而新建，旧的未解析行也不会被 supersede，候选和已批准可以并存。

**建议：** 关系身份不要带 `evidence_id`。上年闭 `valid_to`，或写 `supersedes_relationship_id`。解析成功后关掉未解析前任。

---

### E-H8. 行业默认期货被标成 governed，并按收入高峰砍利润率

**模块：** 商品暴露 / DCF  
**位置：**

- `research/business_profile_governance.py:2378-2394, 2330-2347`
- `data_manager.py:9228-9236, 11181-11208`
- `research/professional_dcf.py:2990-2996`

Resolver 把未匹配的行业期货映射并进 `executable_exposure_mappings`。期货 DCF 只要这份列表非空，就标 `mapping_scope=governed_business_profile` 并直接使用。特殊商品路径会过滤 `source=approved_company_business_profile`，期货路径不会。

周期调整把高分位当成利润率高峰去砍。先选到成本序列时，原料涨价高峰会被当成公司利润率高峰。空的 `exposure_role` 还会被默认成 `revenue`。

**后果：** 公司还没有批准暴露、或只有未链接暴露时，行业默认序列仍可能改周期 DCF 利润率，并且打上“受治理公司画像”标签。

**建议：** 期货 DCF 只收 `source=approved_company_business_profile`。成本序列不得按收入高峰砍利润率。空 role 应 fail-closed，不要默认 `revenue`。

---

## 4. 中优先级

| ID | 模块 | 问题 | 位置 | 建议 |
|---|---|---|---|---|
| S-M1 | 股东 | weaker-guard 用十大日期的 **max**。9 条旧记录 + 1 条新日期会被当成更新，覆盖更干净的上一期。 | `shareholder_snapshot_policy.py:72-84` | 用众数日期或要求全部十大同一报告期；混日期 incoming 视为弱。 |
| C-M2 | 供应链 | 匿名集中度 `fact_type` 只看 `relationship_type`。`前五大客户` + `buys_from` 会写成 `supplier_concentration_share`。 | `activity_production.py:236-268` | 标签与方向冲突时 fail-closed。 |
| C-M3 | 供应链 | 具名关系的 `disclosed_share` 不做 `[0, 1]` 校验。`30`（意指 30%）可以入库；匿名路径反而 fail-closed。 | `activity_production.py:338-340` | 具名份额复用匿名路径的有限分数校验。 |
| E-M4 | 暴露 / DCF | 期货周期按 diagnostics 第一项选序列；`inventory` / `hedge` / `spread` 也会被当成收入腿。 | `governance.py:2330-2347` · `data_manager.py:11192-11217` | 按 role 选序列；未知 role 不进收入腿。 |
| E-M5 | 暴露 | publication gates 写死 `semantic_proof=True`、`candidate_current=True`。组件已批准时合理，但 publication 自己不再做语义复核。 | `semantic_runtime.py:6365-6366` | 至少校验组件仍是 cutoff 下的 current approved。 |
| C-M6 | 供应链 | `readiness.temporal_coverage` 不含 relationships；活动是 POINT_IN_TIME 且无 freshness，旧活动会一直派生角色。 | `governance.py:2016-2021` · `temporal.py:92-103, 113-129` | coverage 补上 relationships；角色派生跟随最新报告期。 |
| C-M7 | 供应链 / DCF | resolver 与 DCF 组包默认 `include_candidates=True`。候选关系进 bundle hash，公式不读数字。 | `governance.py:1787` · `data_manager.py:10192-10198` | DCF 组包改 `include_candidates=False`。HTTP API 默认已经是 False。 |
| C-M8 | 供应链 | 抽取层匿名词表没有“前五大客户 / 关联方”。模型不标 `anonymous` 时会落成未解析具名边，而不是集中度事实。 | `semantic_extraction.py:72-85` | 把这些标签放进 `_ANONYMOUS_COUNTERPARTY`。 |
| S-M9 | 股东 | 北交所 920 别名用后三位。`430489` / `830489` / `870489` 都会映射到 `920489`；`index.setdefault` 先到者赢。 | `shareholder_announcement_filters.py:91-110, 166-173` | 一对一映射，或按 `symbol+exchange` 建索引；冲突时不自动挂靠。 |
| E-M10 | 暴露 | `fact_only`（商品身份或行情未就绪）也会清掉 publication 异常，缺口被当成成功。 | `semantic_runtime.py:4539-4547` | 只在 `published` / `unchanged` 时 resolve 异常。 |

---

## 5. 低优先级 / 潜伏

| ID | 问题 | 为何现在没爆 | 建议 |
|---|---|---|---|
| S-L1 | `max_candidates > 0` 时按公告时间**升序**截断，最新公告反而被丢掉。 | 生产 `incremental.max_candidates = 0`。 | 改成最新优先，并补测试。 |
| E-L2 | `exposure_id` 不含 `consumer_id`；`pass_through` / `hedge_*` 别名写入同一字段，后写覆盖先写。 | runtime `publish_basic` 不传 `required_assumption_types`。 | 身份键加上 consumer；别名不要映射到同一字段。 |
| C-L3 | 人工 approve 不检查 `counterparty_entity_id`。未解析对手方一旦人手放行，就会进画像。 | 自动 promotion 会被 `catalog_proposal` 打成 machine_rework。 | 人工批准未解析关系时强制确认或保持 candidate。 |
| E-L4 | Legacy migrator 用 `system_promote_record`，绕过 publication classifier。 | 需要已批准行上预先写好 `legacy_decomposition_proof`。 | 迁移走同一套 11-gate，不要复制 lag/materiality。 |
| S-L5 | 日增同步没有 force-merge / same-source recovery；错误的 fallback 实控会坐到周六全量复核。覆盖率按 scope **计数**，不是按标的交集。 | 生产主路径仍是巨潮优先；周六 reconciliation 是兜底。 | 增量补 force-merge，或接受周六才纠正。readiness 改成交集。 |

股东域还有几条完整性问题，不单独占高优先级，但修 S-H1/H3 时建议一并看：

- 日期排序键在 provider 里是原始字符串；增量 content hash 也不规范化日期。`20260331` 与 `2026-03-31` 可能被当成变更。
- 东方财富单标的异常会中断整交易所批次。
- `optional_empty_exchanges`（北交所）和 scheduler 把 `degraded` 当 success，覆盖率容易看起来健康。
- 快照是 latest-only，`data_as_of` 是入库墙钟，不是报告期。当前 DCF 不读股东快照；若以后按历史时点用，会有未来函数。
- 请求用本地 `instrument_id`，不校验返回证券代码。叠加北交所 920 别名时，可能把错公司数据写到先匹配的标的上。

---

## 6. 已经守住的边界

这些不要在修 bug 时拆掉。

**股东**

- 本地已完整时，残缺或更旧的 incoming 会被 weaker-guard 拒绝。
- 同一批公告的 pending recheck 锚定 `first_pending_at`，不会被每日扫描滚延。
- 增量写入看规范化 content hash，不是原始 JSON。
- 公告扫描 cursor 是 fail-closed：未完成扫描不推进水位。
- 巨潮实控名非空时，合并明确以巨潮为准。
- API 只读本地，并受 `delivery_mode` 门控。

**商品暴露**

- fact 必须来自 `review_status=approved` 的活动。
- 映射必须唯一且目录未过期，否则只停在 `fact_only`。
- LLM 源写不进 assumption。
- cutoff 之前的 fact / candidate publication 进不了 resolver，测试已锁住。
- 未知单位不会被默认为销量。
- 候选 publication 进不了 `executable_exposure_mappings`。
- 特殊商品 DCF 只收公司 approved 源，成本-only 会 block。
- 写入路径不能直接插入 `approved`。

**供应链**

- `GovernedCounterpartyResolver` 本身不做模糊匹配。
- 歧义走 quick_review，且不落库。
- 未解析具名关系自动 promotion 被 `catalog_proposal` 挡住。
- processor 角色必须有同公司、同期、同分部的投入产出 lineage。
- 匿名且 `anonymous=true` 时不创建可解析边。
- HTTP 业务画像 API 默认 `include_candidates=False`。
- 供应链数字不改收入、利润率或 WACC。

漏洞在生产 resolver 把唯一简称预置成 approved 别名，不在匹配算法本身。

---

## 7. 建议修复顺序

按“先停写错数据，再修估值，再修口径”排：

1. **拆开 ownership scope**（S-H1）：没有实控字段就不要打 `reference_only_ownership_clues`。
2. **合并按报告期择优**（S-H3）：十大不要 first-wins；巨潮可以覆盖聚合源。
3. **停用第一大股东当实控**（S-H2）：与 1、2 同一批改 provider / merge。
4. **成本暴露按活动去重**（E-H4）：`purchases` / `consumes` 不要共用 predecessor 键。
5. **期货 DCF 只用公司 approved 映射**（E-H8）：并禁止成本序列按收入高峰砍利润率。
6. **简称不得自动批准**（C-H6）。
7. **跨年关系要闭区间**（C-H7）。
8. **集中度标签与方向对齐**（C-M2、C-M8）；具名份额做 0–1 校验（C-M3）。
9. DCF 组包 `include_candidates=False`（C-M7）；`fact_only` 不要清异常（E-M10）。

验收时至少覆盖：

- 只有十大、没有实控姓名的巨潮快照，不得算 required scope 完整。
- 聚合源先写入十大后，巨潮 force-merge 必须换上官方十大。
- 东方财富 / AkShare 快照不得带推断实控。
- 同一产品采购 + 消耗发布后，两条成本暴露仍可按 as-of 查到，或明确合并为一条并留下两条 fact 血统。
- 仅有行业默认、没有公司 approved 暴露时，期货周期 DCF 不得改利润率，也不得标 `governed_business_profile`。
- 唯一证券简称不得自动 resolve；跨年同一客户只保留当前有效边。

---

## 8. 关键文件

| 文件 | 为什么看它 |
|---|---|
| `research/shareholder_sync.py` | 多源合并、scope、recovery、写入策略 |
| `research/shareholder_incremental_sync.py` | 公告驱动增量、hash、pending |
| `research/shareholder_snapshot_policy.py` | weaker-write |
| `research/shareholder_announcement_filters.py` | 候选过滤、北交所 920 别名 |
| `research/providers/cninfo_shareholders.py` | 官方十大 + 实控表 |
| `research/providers/akshare_shareholders.py` | 高可用备份；第一大股东当实控 |
| `research/providers/efinance_shareholders.py` | 最后兜底；整批可被单标的异常打断 |
| `config/10_research.json` | `allowed_scope`、routing、`max_candidates` |
| `research/business_profile_exposure_production.py` | fact / 映射 / 假设 / 发布 |
| `research/business_profile_exposure_components.py` | 遗留拆分 + 无门控 promote |
| `research/business_profile_governance.py` | as-of、resolver、行业映射合并 |
| `research/business_profile_semantic_runtime.py` | 派生发布、publication gates、对手方 resolver |
| `research/business_profile_activity_production.py` | 关系、集中度、价值链角色 |
| `research/business_profile_temporal.py` | 关系身份键 / 时效类 |
| `data_manager.py` | 股东 API、DCF 组包、期货/特殊商品上下文 |
| `research/professional_dcf.py` | 周期利润率调整 |

相关需求（只作背景，以代码和本清单为准）：

- `docs/development/company_business_profile_and_commodity_exposure_requirements.md`
- `docs/development/llm_assisted_business_profile_and_supply_chain_requirements.md`

---

## 9. 本稿未做的事

- 没有改生产代码，也没有改测试。
- 没有跑全市场股东覆盖率或生产库抽样。
- 没有把“第一大股东当实控”在生产库里点名到具体标的。
- 商品暴露生产文件当时工作区无未提交 diff；股东 / 暴露 / 供应链实现以当时 `master` 为准。

修复时请走现有权威服务，不要在 scheduler / API / 脚本里另写一套合并或 promotion。
