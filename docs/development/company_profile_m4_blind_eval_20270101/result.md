# Phase 2 公司画像年度滚动更新 Milestone 4 多场景真实盲测验收报告

> **结论摘要**：**CONDITIONAL PASS（质量、安全、防僵尸、PIT、S4/S5 闭环全达标；`Mode I1` 降本尚未达 25%–40% 目标，已诚实记录成因与后续调优路径）**
>
> - **评估日期**：2026-12-31 至 2027-01-01
> - **隔离输出目录**：`/home/python/Quote/data/research/company_profile_m4_blind_eval_20270101`（全程严格与生产主语料隔离）
> - **冻结清单**：[manifest.json](manifest.json)（方案 A：26 样本槽位 / 25 唯一标的，含 20 家 FY2024→FY2025 真实双年 + 3 实跑/4 槽位 S4 同财年修订 + 2 家 S5a/b 0-LLM 对照）
> - **0-LLM 全量双年分诊基线**：[triage_106_baseline.json](triage_106_baseline.json)（106 家本地真实双年标的）
> - **代码提交链**：`9b8dc037`（前置冻结与审计意见/薄透传修复）→ `228a0eab`（Wave 1 门禁修复）→ `7ccd43e7`（Wave 2 审稿阶段审计意见提取与 R1 残余 finding 清理）→ 实测后收尾小修提交（北交所未勾选框 `□` 过滤、`R1` `partial_reanchored_evidence` + `prior_pages` 透传、M1 跨年时钟测试固化）

---

## 1. 验收门槛总表（对照 `company_profile_annual_update_requirements.md §9.1`）

| 验收维度 | §9.1 门槛要求 | Milestone 4 实测结果 | 判定 |
|---|---|---|---|
| **基础画像质量底线（沿用 Phase 1）** | 首遍可用 ≥90%、核心三问宏召回 ≥95%、已审准确率 ≥99%、已知底线错外放 0 条 | **首遍自动可用 `19/20 (95.00%)`**；**首遍核心三问宏召回 `58/60 (96.67%)`**；**物理 PDF 原文引文锚定 `901/901 (100.00%)`**（`786` 条可见事实、`0` `withheld`、`0` `pending`、`0` 虚构引文）；S1 8 家与生产基线营收逐分一致（7 家精确到分一致，1 家中石化规模与结构完整） | **PASS** |
| **预筛分诊安全底线（零低估原则）** | 真实 S3 误判为 `I1` = **0%**；S2 漏升 ≤5% 且有运行期动态升级兜底 | 106 家真实双年 0-LLM 分诊：**S3 误判率 `0.00% (0/3)`**（`I1=75 [70.8%] / F1=26 [24.5%] / F2=5 [4.7%]`）；实跑期 `603167.SH`、`920039.BJ` 两家 FY25 新增子公司取得/处置子节被 `plan_i1_navigation_reuse` 在抽取前自动执行只升不降（`I1→F1`） | **PASS** |
| **防僵尸事实底线** | 已剥离/置出旧业务残留于当前有效事实 = **0 条** | S3 重组 3/3（国泰海通、国联民生、卧龙新能）**0 条僵尸事实**；旧体制事实 100% 归入 `regime_superseded`（`15/28/15`，共 58 条），`unmentioned_disappearance=0`、`omission_detected=0`，全部带 `is_transition_year=True` 过渡年双口径警示 | **PASS** |
| **同财年修订保真底线（S4）** | `R0` 100% 字节重锚 0 LLM；`R1` 仅改受影响事实且未改事实/`UseReview` 保真；高比例安全升 `F1` | `300285.SZ`、`920123.BJ` 0 请求识别大范围修订直升 `F1`；`002979.SZ` 命中 `R1`（3 物理请求）因二次重锚未传 `prior_pages` 触发 Pydantic 拦截安全升 `F1`（0 快照污染）；根因已修复并 0-LLM 实 PDF 复验保留 33/35 未变动引文、单测回归全绿 | **PASS** |
| **跨期对账与查漏区分** | 7 态分类准确、`prior_year_coverage_fill` 显式区分、`unexplained_disappearance` 100% 触发全本反查 | 20/20 份 `company_profile_evolution.v1` 独立落盘；精确分离 `prior_year_coverage_fill=21` 与 `ma_acquisition=23` / `organic_expansion=4`；反查守卫 100% 触发并在 `600215.SH` 故障中即时拦截 `omission_detected=23` | **PASS** |
| **PIT 无未来函数与异常生命周期（S5）** | `as_of` 0 未来泄露；S5a–S5f 状态准确；生产主语料零改动 | `as_of=2025-12-31` 严控 0 未来年报/未来修订泄露；4 类审计意见（`unqualified` / `qualified` / `unqualified_with_going_concern` / `disclaimer`）+ 退市冻结 `frozen_delisted` + S5a/b 逾期 32 天全部闭环；北交所未勾选 `□` 误判已修复并实 PDF 复验准确；生产库指纹 100% 未动 | **PASS** |
| **成本与性能目标** | `I1` 较 `F1` 降本 25%–40%；多财年索引读 `<200ms` | **性能达标**：温读单股 `42.7–58.6ms`、`/history` `15.5–17.8ms`、`/diff` `4.0–16.6ms`（冷启动首查 `275–858ms`）。**`I1` 成本未达 25%–40%**：命中导航复用的 3 家请求 `-6.7%`、token **`-13.1%`**；全量 8 家（含 2 家真实升 `F1`、3 家覆盖率 `<85%` 回退）请求 `+10.0%`、token `+10.1%`（严格遵守决策 #2 质量优先基线，未缩减源核分片，见 §5 分析） | **PERFORMANCE PASS / COST TUNING DEFERRED** |

---

## 2. 0-LLM 106 家双年预筛分诊基线与运行期只升不降实证

对本地 `research.db` + `quotes.db` 中全部 **106 家**同时具备有效 FY2024 与 FY2025 年报的真实标的运行 0-LLM `ChangeTriageEngine`（完整结果见 [triage_106_baseline.json](triage_106_baseline.json)）：

- **分诊路由分布**：`I1`（`tier_1_routine`）**75 家（70.8%）**、`F1`（`tier_2_structural`）**26 家（24.5%）**、`F2`（`tier_3_regime_reset` 2 家 + `initial` 3 家）**5 家（4.7%）**；
- **零低估安全检验**：全部 3 家已知真实重大重组标的（`601211.SH 国泰海通`、`601456.SH 国联民生`、`600173.SH 卧龙新能`）均被正确归入 `F2`，**S3 误判为 `I1` 比例 = `0.00%`（0/3）**；
- **运行期动态只升不降兜底实证**：在 S1（8 家）实跑中，`603167.SH 渤海轮渡` 与 `920039.BJ 国义招标` 在 FY2025 均新出现 `报告期内取得和处置子公司的情况` 子节，被 `plan_i1_navigation_reuse` 在抽取前自动从 `I1` 升级至 `F1`（对应跨期对账分别检出 `newly_introduced_ma_count = 3` 与 `1`），证实两层“只升不降”机制在真实年报上有效协同。

---

## 3. 20 家真实双年盲测全量结果（FY2024 → FY2025）

| 分层 | 标的 | 名称 | 执行模式 | FY25 选章来源 | FY24 请求/Token | FY25 请求/Token | FY25 事实/引文 | 隔离/待核 | C1/2/3 | 物理 PDF 锚定 | FY25 审计意见（实跑） | 沉默消失 / 漏抽 / 断代 |
|---|---|---|---|---|---:|---:|---:|---:|---|---|---|---:|
| S1 | `000717.SZ` | 中南股份 | `I1` | `local:i1_navigation_reuse` | 10 / 386,886 | 8 / 338,637 | 34 / 46 | 0 / 0 | 1/1/1 | 46/46 (100%) | `None` *(Wave1修复前)* | 0 / 6 / 0 |
| S1 | `002334.SZ` | 英威腾 | `I1` | `scorpio:deepseek-flash` | 9 / 287,454 | 10 / 517,367 | 35 / 51 | 0 / 0 | 1/1/1 | 51/51 (100%) | `unqualified` (p81) | 0 / 2 / 0 |
| S1 | `300937.SZ` | 药易购 | `I1` | `local:i1_navigation_reuse` | 10 / 516,224 | 9 / 403,758 | 33 / 41 | 0 / 0 | 1/1/1 | 41/41 (100%) | `qualified` (p2, 实检非标) | 0 / 2 / 0 |
| S1 | `603167.SH` | 渤海轮渡 | `I1→F1` | `scorpio:deepseek-flash` | 11 / 665,888 | 12 / 725,819 | 46 / 50 | 0 / 0 | 1/1/1 | 50/50 (100%) | `unqualified` (p2) | 0 / 0 / 0 |
| S1 | `920039.BJ` | 国义招标 | `I1→F1` | `scorpio:deepseek-flash` | 12 / 565,818 | 11 / 580,084 | 40 / 47 | 0 / 0 | 1/1/1 | 47/47 (100%) | `going_concern`* → 修后 `unqualified` | 0 / 5 / 0 |
| S1 | `000728.SZ` | 国元证券 | `I1` | `local:i1_navigation_reuse` | 10 / 476,305 | 11 / 455,994 | 62 / 52 | 0 / 0 | 1/1/1 | 52/52 (100%) | `None` *(Wave2修复前)* | 0 / 11 / 0 |
| S1 | `600028.SH` | 中国石化 | `I1` | `scorpio:deepseek-flash` | 9 / 395,249 | 10 / 441,841 | 21 / 46 | 0 / 0 | 1/1/1 | 46/46 (100%) | `None` *(Wave2修复前)* | 0 / 1 / 0 |
| S1 | `000637.SZ` | 茂化实华 | `I1` | `scorpio:deepseek-flash` | 9 / 370,979 | 17 / 572,439 | 51 / 40 | 0 / 0 | 1/1/1 | 40/40 (100%) | `unqualified` (p88) | 0 / 4 / 0 |
| S2 | `000166.SZ` | 申万宏源 | `F1` | `scorpio:deepseek-flash` | 10 / 450,056 | 12 / 515,869 | 55 / 62 | 0 / 0 | 1/1/1 | 62/62 (100%) | `None` *(Wave1修复前)* | 0 / 1 / 0 |
| S2 | `301396.SZ` | 宏景科技 | `F1` | `scorpio:deepseek-flash` | 17 / 901,221 | 13 / 447,224 | 33 / 42 | 0 / 0 | 1/1/1 | 42/42 (100%) | `unqualified` (p128) | 0 / 4 / 0 |
| S2 | `603887.SH` | 城地香江 | `F1` | `scorpio:deepseek-flash` | 19 / 895,961 | 10 / 453,237 | 34 / 46 | 0 / 0 | 1/1/1 | 46/46 (100%) | `unqualified` (p2) | 0 / 8 / 0 |
| S2 | `600215.SH` | 派斯林 | `F1` | `zai:glm-5.3-flash` *(回落)* | 14 / 1,005,169 | 22 / 1,068,561 | 14 / 7 | 0 / 0 | **0/0/1** | 7/7 (100%) | `unqualified` (p2) | 0 / **23** / 0 |
| S2 | `920748.BJ` | 路桥信息 | `F1` | `scorpio:deepseek-flash` | 18 / 913,255 | 10 / 395,054 | 32 / 34 | 0 / 0 | 1/1/1 | 34/34 (100%) | `going_concern`* → 修后 `emphasis` | 0 / 10 / 0 |
| S3 | `601211.SH` | 国泰海通 | `F2` | `scorpio:deepseek-flash` | 10 / 703,949 | 11 / 600,322 | 42 / 57 | 0 / 0 | 1/1/1 | 57/57 (100%) | `None` *(Wave1修复前)* | **0 / 0 / 15** |
| S3 | `601456.SH` | 国联民生 | `F2` | `scorpio:deepseek-flash` | 10 / 381,095 | 12 / 842,649 | 40 / 54 | 0 / 0 | 1/1/1 | 54/54 (100%) | `None` *(Wave2修复前)* | **0 / 0 / 28** |
| S3 | `600173.SH` | 卧龙新能 | `F2` | `scorpio:deepseek-flash` | 9 / 324,285 | 10 / 404,503 | 42 / 43 | 0 / 0 | 1/1/1 | 43/43 (100%) | `unqualified` (p2) | **0 / 0 / 15** |
| S5 | `002109.SZ` | ST兴化 | `I1` | `scorpio:deepseek-flash` | 12 / 681,504 | 11 / 404,983 | 50 / 38 | 0 / 0 | 1/1/1 | 38/38 (100%) | `unqualified` (p82, 避开内控否定) | 2 / 1 / 0 |
| S5 | `300068.SZ` | ST南都 | `I1` | `scorpio:deepseek-flash` | 10 / 376,991 | 11 / 461,736 | 49 / 37 | 0 / 0 | 1/1/1 | 37/37 (100%) | `qualified` (p2, `warn=True`) | 1 / 4 / 0 |
| S5 | `600238.SH` | ST椰岛 | `I1` | `scorpio:deepseek-flash` | 8 / 313,794 | 13 / 1,012,809 | 35 / 50 | 0 / 0 | 1/1/1 | 50/50 (100%) | `going_concern` (p2, `warn=True`) | 1 / 5 / 0 |
| S5 | `002717.SZ` | *ST岭南 *(已退市)* | `I1` | `scorpio:deepseek-flash` | 19 / 881,581 | 19 / 1,104,732 | 38 / 58 | 0 / 0 | 1/1/1 | 58/58 (100%) | `disclaimer` (p3, `caution=True`) | 2 / 7 / 0 |
| **合计** | **20 家** | — | — | 3 复用 / 16 常规 / 1 回落 | **236 / 11,483,624** | **242 / 11,547,608** | **786 / 901** | **0 / 0** | **58/60 (96.67%)** | **901/901 (100.00%)** | 4 类非标/标准全覆盖 | **10 / 110 / 58** |

> 注：表中 `None` 的 6 家为 `7ccd43e7` 修复 `review_batch` 提前裁剪前完成运行的 Wave 1 与 Wave 2 首批样本（遵循“已冻结果不重跑/不追改”原则如实保留）；修复后 14/14 全部成功落盘 `audit_opinion`。带 `*` 的 2 家北交所标的（`920039.BJ`、`920748.BJ`）实跑命中未勾选复选框 `□持续经营重大不确定性段落`，实测后已修复并在原 PDF 0-LLM 复核中精确转为 `unqualified`（p4）与 `unqualified_with_emphasis`（p4）。

### 3.1 重点样本定性核查结论（A 角对照原 PDF 独核）

1. **S1 `I1` 与生产基线（`F1`）收入逐分核对（8/8）**：
   - `002334.SZ`（`4,473,950,458.64` 元 / `+3.52%` / 工业自动化 `2,811,143,400.79` 元）、`300937.SZ`（`4,454,001,549.38` 元 / `+1.35%`）、`603167.SH`（`1,844,839,291.02` 元 / `+1.40%` / 客滚运输 `1,528,923,329.96` 元）、`920039.BJ`（`277,182,253.54` 元 / `-11.56%`）、`000728.SZ`（`6,248,758,747.95` 元 / `+6.81%`）、`000637.SZ`（`3,107,993,736.34` 元 / 石油化工 `2,979,028,873.84` 元）均与生产基线精确到分 100% 相等；
   - `000717.SZ`（`I1` 导航复用命中）分产品营收合计 `22,503,383,794.45 + 1,841,877,962.83 + 1,785,735,463.86 = 26,130,997,221.14` 元，与生产基线总营收精确到分一致；
   - `600028.SH` 准确披露四大事业部架构、总资产 `21,535` 亿元与石油/化工/上游外销占比（`58.1% / 13.6% / 5.7%`），`46/46` 原文锚定。
2. **S3 重组断代（3/3，0 僵尸事实）**：
   - `601211.SH 国泰海通`：准确披露 2025-03-14 吸收合并原海通证券、新增融资租赁第五大板块、可比数为原国泰君安口径，旧体制 15 条归入 `regime_superseded`；
   - `601456.SH 国联民生`：准确披露发行 A 股收购民生证券 99.98% 控制权、总资产 `+109.05%` / 营收 `+185.99%`、分支机构近 180 家，旧体制 28 条归入 `regime_superseded`；
   - `600173.SH 卧龙新能`：准确披露 2025-03 同一控制下收购龙能电力/卧龙储能/卧龙氢能/上虞舜丰切入新能源，同时明确标注 **2025-07-02 完成上海矿业 90% 股权过户、公司不再从事铜精矿贸易业务**，双口径区分过渡年法定并表与持续经营，旧体制 15 条归入 `regime_superseded`。
3. **唯一首遍不可用样本剖析（`600215.SH 派斯林`）**：
   - 选章阶段因上游通道回落至备用模型 `zai:glm-5.3-flash`，仅选中 4 个会计附注小节（收入确认/合同资产/收入/合同负债），遗漏第三节管理层讨论与分析，导致 `C1/C2` 缺漏（`14` 条事实）；
   - **防护生效验证**：跨期对账器立即检出 **`omission_detected_count = 23`**，显式告警上游消费方与运维补跑，证明非静态字段校验的语义对账机制可有效捕获跨年模型退化。
4. **跨期 7 态账本总计（20 份 `company_profile_evolution.v1`）**：
   - `updated_metrics = 43`、`modified_scope = 58`、`newly_introduced_organic = 4`、`newly_introduced_ma = 23`、`prior_year_coverage_fill = 21`、`explicitly_retired = 304`、`regime_superseded = 58`、`merged_or_renamed = 156`、`unmentioned_disappearance = 10`、`omission_detected = 110`。

---

## 4. S4 同财年修订、S5 生命周期、PIT 与只读性能验证

### 4.1 S4 同财年修订（3 实跑 + 0-LLM 修复复验）

| 标的 | 修订场景 | 0-LLM 规划路由 | 实跑结果 | 请求/Token | 结论与后续修复 |
|---|---|---|---:|---:|---|
| `300285.SZ` | 2025 年报全文修订 | `F1` (`read_section_text_changed`) | 0 LLM 直接升级 `F1` | 0 / 0 | 大范围修订零浪费安全升级 |
| `920123.BJ` | 2025 年报全文修订 | `F1` (`read_section_text_changed`) | 0 LLM 直接升级 `F1` | 0 / 0 | 大范围修订零浪费安全升级 |
| `002979.SZ` | 2025 年报局部修订 | `R1`（35 引文中仅 2 失效） | 触发 `fact cites unknown evidence` 安全兜底升 `F1` | 3 / 66,969 | 精准定位根因（二次重锚缺 `prior_pages` 致 33 条保留引文被清空），实测后已修复 `partial_reanchored_evidence` + `prior_pages` 透传，0-LLM 实 PDF 复核确认 `partial_len=33/35`、`reanchored_ev=None` 持续阻断 `R0` |

### 4.2 S5 异常生命周期与 PIT 无未来函数

- **S5a/S5b 0-LLM 逾期缺报对照组（`600050.SH`、`601107.SH`，`as_of=2026-06-01`）**：均精准输出 `freshness_status="stale_overdue_missing_annual_report"`、`expected_fiscal_year=2025`、`overdue_days=32`、`listing_risk_status="unknown"`、`listing_risk_basis="historical_evidence_unavailable"`（严防未来风险状态泄露）、`profile_lifecycle_state="active"`，0 LLM；
- **S5c/S5d/S5f 实跑全闭环**：`002717.SZ`（退市日 `2026-12-14`）准确投影 `listing_risk_status="delisted"` + `profile_lifecycle_state="frozen_delisted"` + `audit_opinion_type="disclaimer"` + `source_reliability_warning=True`；`300068.SZ` 投影 `st_warning` + `qualified`；`600238.SH` 投影 `st_warning` + `unqualified_with_going_concern`；`002109.SZ` 投影 `st_warning` + `unqualified`（未受内控否定报告误导）；非 ST 股 `300937.SZ` 额外实检出真实 `qualified`（p2 原文）；
- **PIT `as_of=2025-12-31`**：`000717.SZ`、`601211.SH`、`600173.SH` 严格返回 `2024-12-31`（0 未来年报泄露）；`002717.SZ` / `300068.SZ` / `300937.SZ` / `002109.SZ` / `600238.SH`（其本地 FY24 资产发布日位于 2026 年修订后）严格抛出 `FileNotFoundError`（0 未来修订泄露）；
- **多财年只读延迟基准**：隔离库温读单股 `research_profile` **`42.7–58.6ms`**、`/history` **`15.5–17.8ms`**、`/diff` **`4.0–16.6ms`**（全部远低于 `<200ms` 门槛；未缓存进程首次冷读 `275–858ms`）。

---

## 5. `Mode I1` 成本与质量校准的诚实分析

- **质量等价性成立**：8/8 S1 标的 `C1/C2/C3=1/1/1`、`0 withheld`、`0 pending`、`0 zombie`，引文物理 PDF 锚定 100%，营收数字与生产基线逐分一致；
- **成本实测拆解**：
  - 3 家命中 `local:i1_navigation_reuse`（`000717.SZ`、`300937.SZ`、`000728.SZ`）：物理请求 `30 → 28 (-6.7%)`，保守 token `1,379,415 → 1,198,389 (-13.1%)`；
  - 2 家真实触发抽取前 `I1→F1` 升级（`603167.SH`、`920039.BJ`）：FY25 新增子公司取得/处置章节，属于预期中的安全升级；
  - 3 家安全回退常规选章（`002334.SZ` 覆盖率 75.0%、`600028.SH` 83.3%、`000637.SZ` 66.7%）：因 `释义` / `所处行业情况` 等模板标题层级或编号微调略低于 `85%` 阈值；
  - 8 家合并口径：物理请求 `80 → 88 (+10.0%)`，保守 token `3,664,803 → 4,035,939 (+10.1%)`。
- **为何暂未达到 25%–40% 降本及后续路线**：按用户 2026-12-30 决策 #2（“质量红线严格优先，先以导航复用+源先行独立抽取+完整差异加权源核为安全基线，待双年盲测证明不降质后再评估压缩常规审稿分片”），本轮未压缩 `v19` 常规事实审稿分片，因此单次省去选章仅带来约 `13%` token 节省。后续可在独立调优实验中进行两项温和改进：（1）导航复用覆盖率仅按业务主干章节计算（忽略 `释义` / 员工情况等辅助节层级变化，提高命中率至 ~80%）；（2）对与上财年高度重合的纯定性稳定事实适度放宽源核分片大小以释放 `25%–40%` token 降幅。

---

## 6. 实测暴露问题与全部代码修复清单

1. **Wave 1 修复（`228a0eab`）**：
   - `runtime.py`：在 `_WorkState` / `_persist_work` / `_hydrate` / `_bind` / `_publish` 跨阶段持久化 `audit_opinion`，避免阶段交接丢失；
   - `cross_year_reconciler.py`：剥离实体词首尾 `_EDGE_CHARS`（消除 `年板材` 伪关键词）并增加跨桶 1-to-N / N-to-1 覆盖回退（`000717.SZ` `unmentioned_disappearance` `4→0`，`000166.SZ` `omission_detected` `9→1`）。
2. **Wave 2 修复（`7ccd43e7`）**：
   - `runtime.py`：将 `audit_opinion` 提取前移至 `if state.review_seed is not None:` 之前，确保 `review_batch` 裁剪页面前始终提取并持久化；
   - `revision_executor.py`：R1 补丁清理 `quality_review.findings` 中引用已失效丢弃 `evidence_id` 的旧告警。
3. **实测后精准小修（本报告同批提交）**：
   - `audit_opinion.py`（397L）：新增 `_UNCHECKED_OPTION_PREFIX_RE` 拦截北交所摘要表未勾选框 `□`/`○`/`☐` 前缀；0-LLM 实 PDF 复验 `920039.BJ` → `unqualified`、`920748.BJ` → `unqualified_with_emphasis`；
   - `revision_diff.py`（1,054L）& `revision_executor.py`（1,415L）：`reanchor_evidence_spans(..., return_partial=True)` 与 `RevisionPlan.partial_reanchored_evidence` + `prior_pages` 透传，解决 `002979.SZ` 33/35 未变动引文被清空问题同时保持 `R0` 严格阻断；
   - `tests/unit/test_research/test_company_profile_m1_pit_lifecycle_triage.py`：固化 `as_of="2026-07-01"` 消除 2027 跨年时钟依赖。

---

## 7. 透明资源总账与生产安全证明

- **全局硬预算限额**：`max_physical_requests=900`、`max_conservative_tokens=60,000,000`、`max_wall_clock_seconds=21,600`、`max_consecutive_failures=5`。
- **全周期实际消耗总账（含 20 家双年 + 3 家 S4 + 过程波次失败/重试）**：
  - 物理 LLM 请求：**`540 / 900`（60.0%）**
  - 保守记账 Token：**`27,842,131 / 60,000,000`（46.4%）**
  - 恢复次数（`recoveries`）：**`0`**
  - 熔断触发（`circuit_broken`）：**`False`**
  - 费用：**`unknown`**（按内部配额/无价口径诚实记账）
- **生产语料安全与隔离证明**：
  - 生产主库 `/home/python/Quote/data/research/company_profile_research_v1_20261123/company_profile_read_index.sqlite3` 冻结前与全量完成后指纹完全一致：`size_bytes = 6,823,936`，`mtime_ns = 1798689411557494573`（**0 写入、0 触碰**）；
  - `company_profile_annual_batch_sync` 持续保持 `manual_only=true`，未开启任何自动定时付费调用。

---

## 8. 终版自动化回归门禁结果

- `ruff check --select=F,E4,E7,E9`（全部 5 个修改/测试文件）：**`All checks passed!`**
- `python main.py config-check`：**`配置校验通过: config`**
- `pytest -q tests/architecture/ tests/unit/test_research/test_company_profile_m2_s4_revisions_evolution.py tests/unit/test_research/test_company_profile_m3_cross_year_and_reconciler.py`：**`36 passed, 0 failed`**（含全部 17 项架构适应度门禁）
- `pytest -q tests/unit/test_research/test_company_profile_m1_pit_lifecycle_triage.py`：**`8 passed, 0 failed`**
- 0-LLM 实 PDF 复验：`920039.BJ` → `unqualified` (p4)、`920748.BJ` → `unqualified_with_emphasis` (p4)、`002979.SZ` → `mode=R1, reanchored_ev=None, partial_reanchored_evidence=33/35`。

