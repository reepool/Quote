# 公司画像跨年度滚动更新与生命周期治理需求说明书（Phase 2）

> **文档类型**：`requirements`（Phase 2 跨年度年报更新与公司画像生命周期治理权威需求说明书）
> **版本**：`company_profile_annual_update_requirements.v2`（2026-12-30 审核修订版：固化 4 项用户裁决，基于现网数据库实地核查补齐 12 项边界与数据源口径）
> **日期**：2026-12-30
> **前置基线**：
> - Phase 1 全市场 2025 年报自动化公司画像交付结项（非 ST 正常在市 A 股 `5,275 / 5,275 = 100.00%`，语料库 `data/research/company_profile_research_v1_20261123`，12,070 份 V3 JSON，206,560 主事实，234,453 指标，`v5` 非空率 98.26%，S3 盲测准确率 99.86%、核心召回 100%）：见 [company_profile_phase1_summary.md](company_profile_phase1_summary.md)；
> - 现网待补齐与已触发修订基线（2026-12-30 实测）：活跃 `ST`/`*ST` 股共 **196 家**（`*ST` 85 家、`ST` 111 家）已 100% 具备本地有效 2025 年报 PDF，其中 3 家已画像、**193 家待按 `all_active_st` 策略补齐**；另有 **2 家非 ST 股**（`920964.BJ`、`920123.BJ`）已于 2026-12-27 发布 2025 年报更正后全文版及同日伴生更正公告；`research.db` 中已有 **103 家同时具备本地有效 FY2024 与 FY2025 年报的双年标的**；
> - ARCH-17 双代代码收口归档（2026-12-29，`e53feac3`）：收敛至 `research/company_profile/` 28 个权威模块 + `research/document_processing/annual_report_pdf_artifacts.py`；
> - 年报 PDF 版本隔离与有效版优先读取修复（2026-12-30，`aaf1438a`）：`versioned_work_identity_hash`、发布锁与身份校验、`reads.py` 读取 `effective_annual_reports` 优先匹配当前有效 `content_hash`；
> - 唯一产品总需求：[company_profile_product_and_industry_semantic_requirements.md](company_profile_product_and_industry_semantic_requirements.md)；
> - 验收与治理约束：[company_profile_acceptance_program.md](company_profile_acceptance_program.md)、[project_development_governance.md](project_development_governance.md)、[ab_role_development_workflow.md](ab_role_development_workflow.md)。
>
> **权限与边界声明**：本说明书定义 Phase 2 目标需求、数据语义、更新算法与验收边界；**文档批准不等于自动启用定时付费 LLM 调度**，全市场/子集执行继续保持 `manual_only=true` 手工显式授权，后续实施须新建独立 OpenSpec change 分切片推进。

---

## 0. 核心结论速览（三大架构决策）

在进入逐章详细规格前，先对跨年更新最关键的三个架构问题给出明确裁决：

| 关键问题 | 裁决结论 | 核心依据 |
|---|---|---|
| **1. 公司画像与新年报资产是“单一关联”还是“多关联”？** | **双层关联架构**：<br>① **底层物理快照层（V3 Workpaper JSON）严格 1:1 单报告强绑定且不可变**（一份快照仅绑定一个精确 `(instrument_id, fiscal_year, asset_id, document_version=content_hash)`，唯一例外是“仅发布更正公告无全文替代 PDF”时附加 `addendum_sources`）；<br>② **上层公司逻辑视图层采用“有主序的 1:N 多资产关联”**（跨财年纵向链 + 同财年版本替代链 + 同财年更正公告附加关联 + 当期披露新鲜度/风险覆层），并在任意查询口径（`latest` / `fiscal_year` / `as_of`）下确定性裁决唯一主画像。 | 同时满足 **PIT 无未来函数回测**（`as_of` 绝不被下一年年报污染）、**物理引文坐标完整性**（`WorkpaperSpan(page, start, end, quote)` 仅对单一 PDF 成立）、**同财年修订可追溯**与**跨年度主业演进分析**。 |
| **2. 是“完全重新生成”还是“增删改（Patch）”？** | **拒绝一刀切，采用“6 模式分级路由 + 统一跨期语义对账”**：<br>• **同财年修订版（场景 4）**：支持真正的**确定性坐标重锚定（`R0`，0 LLM）**与**受影响切片有据局部增删改（`R1`）**；大范围修订才升级全量重抽。<br>• **跨年度更新（场景 1/2/3）**：严禁对去年文案直接做无源字符串 Patch（防锚定偏见、僵尸事实与引文漂移）。<br>&nbsp;&nbsp;- 场景 1（平稳）走 **基线感知的轻量源先行更新（`I1`）**：导航复用 + 新报独立取证（仅附无数字实体对照清单与上年未闭缺口线索）+ 差异加权聚焦源核；<br>&nbsp;&nbsp;- 场景 2（业务变化）走 **全量结构变化精读（`F1`）**；<br>&nbsp;&nbsp;- 场景 3（重组/卖壳）走 **体制断代洁净重建（`F2`，彻底切断旧壳上下文）**；<br>• **所有跨年与修订完成后**，由独立**跨期语义对账器**产出标准化的 `增 / 删 / 改 / 延续 / 沉默消失待核` 变更账本。 | 跨年度年报的页码、引文、数字和统计口径全部更新，直接 JSON Patch 会导致严重的**确认偏见（Confirmation Bias）**与**僵尸事实残留**；而同财年修订版未改章节正文一字未变，最适合确定性重锚定与局部 Patch。 |
| **3. 如何甄别“哪些信息还有效，哪些信息已失效”？** | **四类时间属性 + 四级甄别漏斗**：<br>① 区分**期间数值**（跨年天然过期）、**事件与计划**（跨年强制重评）、**持续结构事实**（须新报证真）、**限用/缺口元数据**（严格绑定版本哈希）；<br>② **四级漏斗**：`0 LLM 多源变化信号雷达` → `新报物理源先行证真` → `事实级跨期语义对账（7 态生命周期模型）+ 沉默消失全本反查守卫` → `人工限用与历史缺口继承护栏`。 | 彻底区分“**有据退出（真实失效）**”、“**更名归并（口径变化）**”、“**沉默消失（需防漏抽）**”与“**查漏补缺（去年漏抽而非今年新业务）**”，杜绝虚假业务变更信号与漏删僵尸事实。 |

---

## 1. 业务背景、目标与全量场景全景

### 1.1 从 Phase 1 到 Phase 2 的阶段跃迁

Phase 1 已解决全 A 股 2025 年报从 `0 → 5,275` 的自动化建库、高速只读索引与质量门禁问题。截至 2026-12-30，全市场单公司完整流程的实测基线为：**中位数 9 次 LLM 调用、约 33.2 万 total tokens、约 6.5 个选读章节、约 33.5 条主事实**（S3 并发 10 稳态吞吐 ~21.91 家/小时）。

进入新一年度年报披露季（例如 FY2026 年报于 2027 年 1–4 月集中披露，及随后全年的年报更正/修订与退市演进）后，系统面临的核心挑战不再是“首次生成”，而是：
1. **高保真可持续更新**：每年 5,300+ 家存量公司与新上市公司滚动更新，质量不得低于 Phase 1 底线（已审准确率 ≥99%、核心召回 ≥95%、已知底线错误外放 0 条），且不产生跨年“僵尸事实”；
2. **经济性与吞吐优化**：在绝不牺牲核心召回和源证据底线的前提下，对同财年非实质修订实现 **0 LLM 成本**，对常规平稳年报显著降低选章与复核冗余开销；
3. **跨期演进可解释与可计算**：不仅给出“今年公司长什么样”，还必须结构化回答“**相比去年新增了什么、放弃/剥离了什么、哪些指标与权重变了、是否发生了主业断代、哪些是去年漏抽今年补全**”；
4. **严格的金融时间语义（PIT）与风控完备性**：历史研究与回测必须严格按 `as_of` 可得日还原历史画像，杜绝未来函数；同时正面治理 **ST/`*ST` 披星戴帽、非标审计意见、延期/无法按期披露、年报撤回/歧义、退市整理与已退市冻结**，消除幸存者偏差与静默过时陷阱。

### 1.2 全量业务场景分类矩阵

本需求覆盖用户提出的全部 5 类核心场景，并补齐 A 股全市场年度滚动维护中必然遭遇的 2 类完备边界（场景 6）：

| 场景编号 | 场景大类 | 细分子场景 | 现实A股占比/频次估计 | 目标路由模式 |
|---|---|---|---|---|
| **S1** | **业务范围无重大变化** | **S1a**：主营/产品/商业模式高度平稳，主要是数字更新、经营进展刷新与信息微调<br>**S1b**：主营未大变，但上年画像存在未关闭核心/重要 `information_gaps`，借新年报查漏补缺<br>**S1c**：初判为 S1，但抽取或对账中发现隐性新主业或旧板块消失 → **运行期动态升级** | ~65%–75% 存量公司 | `Mode I1`（基线感知常规更新；S1c 动态升级至 `F1`/`F2`） |
| **S2** | **公司出现业务变化** | **S2a**：研发/量产新产品或新服务线<br>**S2b**：开拓新区域市场（如出海）或新下游客户领域<br>**S2c**：购买新资产 / 股权并购（同一或非同一控制下企业合并，含年中部分并表）<br>**S2d**：放弃旧产品 / 退出旧市场 / 停产转型<br>**S2e**：出售旧资产 / 剥离处置子公司（终止经营/不再并表）<br>**S2f**：商业模式或供应链角色调整（如自产转代工、经销转直销）、主副业权重剧烈漂移 | ~15%–25% 存量公司 | `Mode F1`（全量结构变化精读 + 强制定向扩读变更章节 + 跨期结构对账） |
| **S3** | **重大资产重组 / 卖壳** | **S3a**：重大资产置换 / 发行股份购买资产致主业彻底切换<br>**S3b**：借壳上市（反向收购，会计购买方与法律母公司错位）<br>**S3c**：过渡年双口径（年中交割，当年利润表混含旧壳前 N 月 + 新资产后 M 月）<br>**S3d**：跨年度分步实施的重大重组（当年置出/筹划，次年置入完成） | ~1%–3% 存量公司 | `Mode F2`（体制断代洁净重建 Clean-Slate + 新 `BusinessRegime`） |
| **S4** | **年报发布后再次更新** | **S4a-0**：全文替代型修订版 PDF，所读核心章节正文零文本变动（仅改封面/排版/无关附注）<br>**S4a-1**：全文替代型修订版 PDF，所读章节局部变动（受影响事实 ≤30% 且核心架构未重构）<br>**S4a-2**：全文替代型修订版 PDF，大范围修订或核心财务/主营重述<br>**S4b**：仅发布《年报更正公告》/《补充公告》，**无全文替代 PDF**<br>**S4c**：同一财年多次连续修订（`v1 → v2 → v3`）<br>**S4d**：跨年追溯修订往期年报（如 2027 年发布 FY2025/FY2024 修订版）<br>**S4e**：年报被撤回无替代（`withdrawn_without_replacement`）或存在歧义冲突（`ambiguous`） | 每年 ~100–250 例（2025 已有 85 份 `correction`、23 次 `replacement`、21 份 `更正公告`、16 例 `ambiguous`） | `Mode R0`（S4a-0）<br>`Mode R1`（S4a-1 / S4b）<br>`Mode F1`（S4a-2）<br>`Mode L0`（S4e） |
| **S5** | **退市风险、推迟或无法发布年报** | **S5a**：处于法定披露窗口内（次年 1/1–4/30），尚未发布新年报<br>**S5b**：正式公告延期披露、超过 4/30 法定截止日逾期未披露、或公告无法在法定期限内披露（须排除次年新上市无披露义务的 IPO 股）<br>**S5c**：公司处于 `ST`/`*ST` 风险警示状态（含历史存量 ST 及新增披星戴帽），但**正常发布了**年报<br>**S5d**：年报已发布，但审计意见为“无法表示意见 / 否定意见 / 保留意见 / 持续经营重大不确定性”<br>**S5e**：进入退市整理期或已正式终止上市（`delisted`）<br>**S5f**：逾期停牌后补发年报（迟报恢复）或撤销风险警示（摘帽恢复） | 活跃 ST/`*ST` 196 家（196/196 已有 2025 PDF，193 家待补库）、已退市 346 家（其中 10 家有 2025 PDF）；2025 `confirmed_missing` 63 家经核实均为 2026 年新上市 IPO | `Mode L0`（S5a/S5b/S5e 状态治理）<br>`Mode I1/F1/F2` + 风险覆层（S5c/S5d/S5f，含存量 ST 首次建库） |
| **S6** | **证券池自然演进边界（补充完备）** | **S6a**：新上市 A 股（IPO 首次出现有效年报，无上年画像基线）<br>**S6b**：证券代码变更、转板上市、两家上市公司吸收合并（被合并方终止上市、存续方合并范围剧变） | 每年 ~50–150 家 | `Mode F2`（S6a 初始建库）<br>`Mode F1/F2 + L0`（S6b） |

---

## 2. 核心架构决策一：公司画像与年报资产的关联模型

### 2.1 双层关联架构：底层 1:1 不可变快照 + 上层 1:N 有主序多关联

系统必须严格区分**底层物理快照（Annual Report Profile Snapshot）**与**上层公司逻辑画像（Company Logical Profile）**，禁止将两层混为一谈：

```mermaid
erDiagram
    COMPANY_ENTITY ||--o{ FISCAL_YEAR_LINEAGE : "1:N 跨财年多关联"
    COMPANY_ENTITY ||--|| LIFECYCLE_AND_RISK_OVERLAY : "1:1 实时生命周期/风险覆层"
    COMPANY_ENTITY ||--o{ BUSINESS_REGIME : "1:N 经营体制断代链"
    FISCAL_YEAR_LINEAGE ||--|{ PROFILE_SNAPSHOT_V3 : "1:N 同财年版本替代链(v1->v2->v3)"
    FISCAL_YEAR_LINEAGE ||--o{ CORRECTION_NOTICE_ASSET : "0:N 仅更正公告附加关联"
    PROFILE_SNAPSHOT_V3 }o--|| EFFECTIVE_ANNUAL_REPORT_ASSET : "严格 1:1 绑定 content_hash"
    PROFILE_SNAPSHOT_V3 ||--o{ PROFILE_EVOLUTION_RECORD : "源/目标 跨期或同版本对账账本"
    BUSINESS_REGIME ||--o{ PROFILE_SNAPSHOT_V3 : "归属同一体制期"
```

#### 2.1.1 物理快照层（Snapshot Layer）——严格单报告强绑定（1:1）

1. **不可变原则**：每份持久化于 `company_profile_common_core.v1/*.json` 的 `CompanyProfileRuntimeRecordV3` 记录**永久不可变（Append-Only / Immutable）**。新年报或修订版发布后，**绝不原地覆盖或删除旧年报/旧版本的 V3 JSON**。
2. **精确身份键**：每份快照严格绑定一份正式年报资产：
   - `(instrument_id, fiscal_year, report_period, asset_id, document_version = content_hash, published_at, document_type)`；
   - 快照内每一条 `WorkpaperEvidence` 的 `document_version` 与 `WorkpaperSpan(page, start, end, quote)` 必须 100% 指向该绑定 PDF 的真实物理页码与字符偏移。
3. **唯一受控多源例外（场景 S4b：仅更正公告无全文替代 PDF）**：
   - 当公司仅发布 2–5 页的《年报更正公告》而未发布全文修订版 PDF 时，主报告仍保持为原版完整年报 `report`（确保其余未更正事实的原页坐标有效），同时在快照上显式挂载 `addendum_sources: list[AddendumSourceRef]`（绑定更正公告的 `announcement_id`, `attachment_id`, `content_hash`, `published_at`）。
   - 仅被更正公告修改的事实携带 `evidence_source_kind="correction_addendum"` 并指向该更正公告页码/引文，同时保留被更正原事实的引用对照。**严禁用 3 页更正公告替换 200 页原版年报作为主报告！**

#### 2.1.2 公司逻辑视图层（Company Logical Profile Layer）——有主序的多资产关联（1:N）

在 `CompanyProfileReadService`（`research/company_profile/reads.py`）对上层研究与 API 呈现时，一家公司（`instrument_id`）维护四类有序关联：

1. **跨财年多资产关联（Cross-Year Sequence）**：
   - 关联该公司全量已入库财年的有效快照序列：`[FY2025, FY2026, FY2027, ...]`；
   - 当前默认主锚点（Primary Active Anchor）指向**最新已审有效财年**的最新有效版本；
   - 同时通过 `prior_fiscal_year_ref` 指向紧邻上一有效财年快照，通过 `available_fiscal_years` 列出全部可查历史财年索引。
2. **同财年多版本关联（Same-Year Revision Chain）**：
   - 同一 `(instrument_id, fiscal_year)` 下保留所有历史版本的快照（`original v1 -> correction v2 -> correction v3`）；
   - 新版本通过 `same_period_predecessor` 显式链接前序版本的 `work_id`、`document_version`、`asset_decision_id`（来自 `research.db:official_annual_report_decisions`）；
   - 旧版本状态标记为 `superseded_by_revision`，退出默认当前投影，但在按 `as_of` 回溯（处于 `v1.published_at <= as_of < v2.published_at` 期间）或按 `work_id` 审计查询时仍可精确读取。
3. **同财年更正公告附加关联（Correction Notice Association）**：
   - 关联 `research.db:official_announcements` 中归属该 `(instrument_id, fiscal_year)`、被 `classifier.py` 标记为 `correction_notice_without_full_replacement` 的公告，记录每条公告的处置结果（`pending_assessment` / `no_profile_impact` / `applied_via_addendum`）。
4. **当期披露状态与上市风险覆层（Freshness & Listing Risk Overlay）**：
   - 无论公司是否已发布最新财年年报，读取层均只读联合本地权威数据表（按实际生产表覆盖校准）：
     - `research.db:effective_annual_reports`（最新有效年报裁决与 `decision_state`，**只要存在 `local_valid` 即优先于 `official_asset_coverage.incomplete`**，防止 A+H 股等被误判缺报）；
     - `research.db:official_asset_coverage`（覆盖快照参考，须结合 `quotes.db:instruments.listed_date` 剔除次年新上市无上年年报披露义务的 IPO 公司）；
     - `research.db:official_announcements`（年报/修订版/更正公告；若未来扩展接入延期或无法披露临时公告则同步纳入展示）；
     - `quotes.db:instruments` 与 `quotes.db:instrument_master_metadata`（当前权威的 `is_active`、`is_st`、`status`、`listed_date`、`delisted_date`、`name` 变更来源；`security_state_*` 当前为空表，作为未来有数据时的可选增量源）。
   - **关键不变量**：当公司处于缺报/逾期/ST/退市状态时，绝不删除历史画像，而是将历史最近有效画像作为 `profile` 正文返回，并在顶层强制注入 `freshness_and_lifecycle` 状态块明确提示时效与风险！

### 2.2 多查询口径下的确定性主画像裁决规则（PIT 无未来函数）

对于任意读取请求，`CompanyProfileReadService` 必须按以下确定性规则选择唯一主快照（禁止依赖文件 `mtime` 或随机 `work_id` 排序）：

| 查询模式 | 请求参数 | 裁决规则 | 金融时间语义保障 |
|---|---|---|---|
| **默认当前视图** | 无时间/财年参数 | ① 取该公司已落盘的**最大 `fiscal_year`**；<br>② 在该财年内，优先精确匹配 `effective_annual_reports` 当前 `content_hash`（承接 `aaf1438a`）；若同 `document_version` 存在经 `same_period_predecessor_work_id` 精确绑定的 S4b 更正补丁后继，按 `effective_knowledge_date`（取 `max(report.published_at, addendum.published_at)`）显式压过无补丁原版（不得依赖 `work_id` 字典序）；若最新 `effective_annual_reports` 的 `content_hash` 尚未完成画像生成，则返回该财年已审前序版并在 `freshness_and_lifecycle` 标记 `pending_revision_update=true`；<br>③ 同报告内沿既有 `independent_research_release` / `workpaper_review_recovery` / `workpaper_enrichment` 链汇总；<br>④ 叠加最新 `freshness_and_lifecycle` 覆层（若更高财年已过 4/30 法定截止日却无报告，明确标 `stale_missing_current_annual_report`）。 | 始终呈现最新且已核实的事实，同时对“修订待处理”或“新年报逾期缺失”零隐瞒。 |
| **指定财年视图** | `fiscal_year=2025` | 锁定 `fiscal_year == 2025`，在该财年内优先匹配 `effective_annual_reports(fiscal_year=2025)` 的当前有效 `content_hash`（或其最新的更正补丁链）。 | 跨年对比或专项研究可精准定位任意历史财年。 |
| **严格时点视图（PIT）** | `as_of=YYYY-MM-DD` | ① 仅纳入 `effective_knowledge_time <= as_of`（取 `max(report.published_at, addendum.published_at)` 按上海时区日期截断，若 `published_at` 缺失则回退 `first_available_at`，严禁使用文件生成时间 `created_at` 替代披露日！）；<br>② 在满足 `<= as_of` 的记录中，取最大 `fiscal_year`；<br>③ 在该财年内取 `published_at` 最晚的已审版本（若有 `v1` 发于 4/20、`v2` 修订版发于 6/15，则 `as_of=2026-05-01` 必返回 `v1`，`as_of=2026-06-20` 必返回 `v2`）；<br>④ 仅叠加 `published_at <= as_of` 的风险状态与更正公告，**严禁泄露 `> as_of` 的任何未来年报、未来修订、未来重组或未来退市事件**。 | 满足 `AGENTS.md §5` 零未来函数与零幸存者偏差回测要求。 |
| **指定版本/审计视图** | `work_id=...` 或 `document_version=...` | 精确返回指定 `work_id` 或 `document_version` 的原始快照及其同报告补读链，并显式标注其当前是否已被 `superseded_by_revision` 或 `regime_superseded`。 | 100% 支持历史验收复现与合规审计。 |

---

## 3. 核心架构决策二：完全重新生成 vs 增删改——分层分级更新策略

### 3.1 为什么不能“一刀切”？

1. **为什么不能全部“纯从零重新生成”？**
   - 同财年修订版（场景 S4a-0/S4a-1）往往只修改了极少数附注或几处笔误，核心经营章节一字未动；全量重抽不仅白白浪费 ~9 次调用 / ~33 万 token，还会因为 LLM 采样随机性造成原本已审通过的事实无意义措辞漂移甚至引入新错；
   - 跨年独立重抽如果不配合跨期对账，下游无法分辨“某产品消失”是**公司真实剥离退出**、**年报归并更名**，还是 **LLM 漏抽**；也无法分辨“新增一条业务事实”是**公司今年开拓了新业务**，还是**去年漏抽今年补全**；
   - 对 65%–75% 高度平稳的公司，反复全量扫描目录和重审低风险定性叙述存在明显可优化的成本空间。

2. **为什么跨年度绝不能直接做“JSON 原地增删改（In-Place Patch）”？**
   - **证据坐标全面失效**：FY2025 的 35 条事实全部绑定 FY2025 PDF 的 `(page, start, end, quote)`。到了 FY2026 年报，哪怕业务一字未变，页码、段落行距、数值、同比表述全部改变；不重新从 FY2026 原文取证就会破坏证据锚定红线；
   - **严重的锚定偏见与僵尸事实（Confirmation Bias & Zombie Facts）**：把去年完整描述塞给 LLM 让它“改改数字保留其他”，LLM 会强烈倾向于照抄去年结论，漏检年报中隐蔽的业务萎缩、客户/渠道转移或产品停产，导致过时信息像“僵尸”一样跨年存活；
   - **违反源先行原则（Source-First）**：`company_profile_product_and_industry_semantic_requirements.md §10` 明确规定“源先行指依据原始材料而非候选答案来识别业务；不能把旧语义或历史答案直接当作本报告证据”。

### 3.2 六模式分层路由架构（`R0 / R1 / I1 / F1 / F2 / L0`）

```mermaid
flowchart TD
    Start["新资产事件 / 年度批量触发 (instrument_id, target_fy)"] --> CheckLife{"检查上市状态与资产覆盖"}
    CheckLife -- "退市/缺报/逾期/撤回/歧义" --> ModeL0["Mode L0: 无新报生命周期状态更新 (0 LLM)"]
    CheckLife -- "有有效本地 PDF" --> CheckSameYear{"同财年修订版 / 更正公告?"}

    CheckSameYear -- "是: 同财年修订版 PDF" --> PdfDiff["程序级所读章节文本 Diff (0 LLM)"]
    PdfDiff -- "所读章节文本零变更" --> ModeR0["Mode R0: 确定性物理坐标重锚定 (0 LLM)"]
    PdfDiff -- "局部变更 (<=30%事实且架构未重构)" --> ModeR1["Mode R1: 未变重锚定 + 受影响切片局部增删改与局部源核"]
    PdfDiff -- "大范围变更 / 核心重述 / 重锚定失败" --> ModeF1["Mode F1: 全量结构变化精读 + 全量源核"]

    CheckSameYear -- "是: 仅更正公告 (无全文PDF)" --> NoticeScreen["解析公告 + 影响初筛"]
    NoticeScreen -- "不影响画像核心" --> ModeL0
    NoticeScreen -- "影响核心事实/数字" --> ModeR1

    CheckSameYear -- "否: 跨年度新年报" --> CheckBase{"是否存在健康上年基线?"}
    CheckBase -- "无基线(新股IPO) / 上年残缺(core_complete=false)" --> ModeF2["Mode F2: 体制断代/洁净全量重建 (Clean-Slate)"]
    CheckBase -- "有健康上年基线" --> Triage["确定性多源变化信号雷达 (0 LLM)"]

    Triage -- "Tier 3: 重大重组/卖壳/实控人+主业切换" --> ModeF2
    Triage -- "Tier 2: 并购剥离/新旧产品市场/财务结构剧变" --> ModeF1
    Triage -- "Tier 1: 业务范围平稳无重大变化" --> ModeI1["Mode I1: 基线感知常规更新 (导航复用+新报源先行独立抽取+差异加权源核)"]

    ModeI1 -- "运行期发现隐性重组/大变 (动态升级)" --> ModeF1
    ModeR0 --> Reconcile["跨期 / 同版本语义对账器 -> 生成 ChangeLedger"]
    ModeR1 --> Reconcile
    ModeI1 --> Reconcile
    ModeF1 --> Reconcile
    ModeF2 --> Reconcile
    Reconcile --> DisappearGuard{"存在核心业务沉默消失?"}
    DisappearGuard -- "是" --> FullPdfScan["本年全本 PDF 关键词反查 + 必要定向补读/告警"]
    DisappearGuard -- "否" --> Publish["唯一 Writer 原子落盘 V3 JSON + 更新 Read Index"]
    FullPdfScan --> Publish
```

#### 各执行模式精确定义

| 模式代码 | 名称 | 适用场景 | LLM 策略与核心机制 | 相对 Phase 1 成本预期 |
|---|---|---|---|---|
| **`Mode R0`** | **确定性物理坐标重锚定** | S4a-0（同财年修订版，所读章节正文零文本变化，且非 OCR 扫描版） | **0 LLM 调用**。程序将前序已审版本（含同报告补读链收敛后的全部有效事实）全部 `WorkpaperEvidence` 的 `quote` 在修订版 PDF 对应章节中做精确唯一匹配重定位，更新 `physical_pages` 与 `WorkpaperSpan(page, start, end)`，保持原事实/指标/审核结论与 `UseReview` 不变，标记 `generation_mode="revision_reanchored"`。匹配须严格通过 `page_text[start:end] == quote` 校验（允许仅限纯空白符差异的受控坐标重算，零文字/数字变化）；**扫描版 OCR 修订版禁止走 `R0`**；只要任意一条引文无法唯一精确命中或上下文变动，**立即失败退回并升级为 `Mode R1`**。 | **0%（节省 100%）** |
| **`Mode R1`** | **同财年有据局部增删改（Targeted Patch）** | S4a-1（同财年修订版局部修改）、S4b（仅更正公告触及核心内容） | **仅对受影响切片做局部增删改**：<br>① 未受变更段落/表格波及的既有事实（含前序同报告补读收敛后的有效事实）：走确定性坐标重锚定（或仅更正公告时保持原版坐标）；<br>② 受变更段落/表格波及的既有事实 + 新增/修订段落原文（若有同日伴生《更正公告》可作辅助变更定位提示，但以全文 PDF Diff 为硬底线）：送入 LLM 执行定向 `update / add / withdraw`，并仅对改动条目执行**局部源核 + 终核**，产出单一收敛主快照并在 `lineage.absorbed_predecessor_work_ids` 记录前序读链；<br>③ 严禁模型自动解除未受影响的既有 `UseReview` 独立限用。 | **~15%–35%**（约 2–3 次轻量调用） |
| **`Mode I1`** | **基线感知的跨年常规更新** | S1（业务范围无重大变化，且上年基线健康） | **“新报独立成稿 + 基线对照查漏 + 差异聚焦核验”**：<br>① **导航复用 + 新增子节扫描**：将上年验证有效的 `reading_scope.sections` 标题路径映射到新年报目录树；若标题高度同构且总字数在预算内，直接复用章节映射并额外扫描新年报新增子节标题，可省去 1 次选章调用（若目录结构大幅变化则自动退回常规 LLM 选章）；<br>② **源先行独立抽取（严禁照抄旧文）**：抽取仅读取新年报原文。输入中**不提供**上年事实正文、不提供上年数字、不提供上年审核评语；仅提供极简**《上年实体覆盖核对清单》（纯业务板块名、产品/服务名列表）**及**《上年未闭核心缺口提示》**，要求模型完全依据今年原文独立撰写全部事实、最新指标与今年引文，并在今年有披露时补齐上年缺口；<br>③ **差异加权聚焦源核**：初核阶段对全部**新数字/指标、新增事实、变动表述及高风险主体/限定词**强制全量细核；对与上年语义高度一致且引文完整命中的稳定定性事实采用更大分片合并核验（仍逐条验证今年引文真实性，绝不免审）。 | **~55%–70%**（约 5–6 次调用，显著减少选章与分片开销） |
| **`Mode F1`** | **全量结构变化精读** | S2（新产品/新市场/并购/剥离/模式变化）、S4a-2（同财年大改） | **完整 Phase 1 流水线增强版**：全新目录树选章（显式强化“主营业务变化、重大投资与资产出售、合并范围变更、分部附注”子节权重）+ 全量抽取 + 全量聚焦源核 + 启用源审驱动的最多 1 次定向补读（针对新增业务或新并表资产的赚钱方式）。 | **~100%–110%** |
| **`Mode F2`** | **体制断代洁净重建（Clean-Slate）** | S3（重大重组/卖壳）、S6a（新股 IPO）、上年残缺基线（`core_complete=False` 或 `incomplete`） | **彻底零历史上下文污染**：抽取与选章输入中**严禁携带任何上年实体清单、上年缺口或旧壳信息**；在 S3 重组场景下，显式开启**重组过渡年提示策略**（强制区分“报告期法定合并构成”与“重组后持续经营主业”，抓取交割/并表生效日与重述口径），全量抽取 + 全量源核 + 允许补读，并签发新 `BusinessRegime`。 | **~100%–115%** |
| **`Mode L0`** | **无新报生命周期状态更新** | S5a/S5b/S5e（等待期/逾期/无法披露/退市冻结）、S4e（撤回/歧义）、S4b 无影响公告 | **0 LLM 调用**。不生成虚假新年报快照，仅更新公司级 `freshness_and_lifecycle` 状态、记录公告/覆层证据并同步索引与监控清单（Watchlist）。 | **0%** |

### 3.3 运行期动态升级护栏（Mid-Run Escalation — 只升不降）

为防止预筛漏报造成质量回退，系统遵循**“宁可升级保真、绝不降级漏错”**原则：

1. **`R0 → R1 → F1` 自动升级**：
   - `R0` 中任意 1 条原引文无法在修订版 PDF 中精确重定位，或所在段落/表格文本哈希变化 → 自动升级 `R1`；
   - `R1` 测算受变更影响的既有事实占比 `> 30%`，或修订波及“主营业务/合并范围/会计差错重述”核心结构章节 → 自动升级 `F1`。
2. **`I1 → F1 → F2` 自动升级**：
   - `I1` 在目录映射时发现核心经营章节路径失配、或新年报新增了“重大资产重组/非同一控制下企业合并/处置子公司”等高敏子节 → 立即在抽取前升级 `F1`（或 `F2`）；
   - `I1` 抽取完成后，跨期对账器发现：新增核心主业板块 ≥1 个、核心产品线变动率 > 30%、第一大业务板块更替、或核心业务沉默消失且全本 PDF 提示剥离/重组 → 立即升级补充阅读与全量源核（`F1`），防止轻度路径遗漏重大变化！
3. **禁止降级**：一旦信号雷达判定为 `F2`（重组/卖壳）或 `F1`（结构变化），运行期绝不允许降级为 `I1` 或 `R1`。

---

## 4. 核心架构决策三：如何精准甄别“有效信息”与“失效信息”

### 4.1 按时间属性划分的四类画像信息

不同性质的事实在跨年或修订后的天然有效规律完全不同，系统必须在数据语义层显式区分：

| 类别 | 对应画像内容 | 跨年度默认有效性 | 同财年修订默认有效性 |
|---|---|---|---|
| **第一类：期间性数值与度量（Period-Bound Metrics）** | 全部 `WorkpaperMetric`（营业收入、板块金额与占比、成本、毛利、毛利率、产能/产量/销量/库存、前五大客户/供应商占比、同比增减） | **天然过期（Period-Expired）**。FY2025 数字永远仅归属 FY2025，**绝不可直接沿用为 FY2026 当前值**；仅作为上年基线参与同比变动幅度监控与异常值交叉校验。 | 仅当修订版改动了对应表格/附注数值或发生重述时失效；未改动处经原页坐标重锚定后保持有效。 |
| **第二类：一次性事件、阶段性驱动与未来计划（Events & Plans）** | `material_changes`（当年并购、投产、诉讼、定增、搬迁）、`operating_drivers` 中的短期冲击、以及上年标记为 `period_type="expected"` 的在建项目/拟收购/产能规划 | **默认失效待重评（Re-Evaluation Required）**。去年的“拟建/在研/拟收购”，今年可能已：① **落地转正**（转化为现有产品/产能/并表资产）；② **仍在推进**（刷新进度与新预计完工期）；③ **终止取消**（证实失效）；④ **成为历史**（不再属于当年近期变化）。严禁把去年的“预计 2026 年投产”直接照抄进 2026 年报画像！ | 若修订版修正了该事件描述或披露状态则局部更新。 |
| **第三类：持续性经营结构事实（Persistent Structural Facts）** | `business_structure`、`products_services`、`revenue_model`、`operations_and_inputs`、`customers_channels_markets`、`supply_chain`、`company_features` 中的定性主干叙述 | **条件延续（Conditionally Persistent）**。仅当在新年报原文中**重新获取有效物理引文证真**时，方可成为今年的有效事实；若新报明确披露出售/停产/退出则**证实失效**；若新报不再提及则进入**沉默消失反查流程（§4.2.3）**。 | 原文未改动则确定性延续有效；原文改动则定向修订。 |
| **第四类：限用、缺口与实体治理元数据（Restrictions & Gaps）** | `WorkpaperUseReview` 独立限用、`quality_review` 局部 `metric_gaps`/`subject_scope_gaps`、`information_gaps`、公司简称/行业/实控人 | **严格版本绑定（Version-Bound）**。旧年因旧年抽取错误导致的 `UseReview`/`withheld` **不跨年继承**（避免污染今年正确新事实）；但上年未关闭的实质 `information_gaps` 转化为今年选章与对账的**查漏线索**。 | 同财年未改事实沿用时，必须**保守继承**既有 `UseReview` 独立限制，**严禁模型或程序自动解除人工限制**！ |

### 4.2 四级甄别漏斗（从宏观信号到单条事实）

#### 第一级：确定性多源变化信号雷达（Deterministic Multi-Source Change Triage，0 LLM）

在发起任何 LLM 请求前，程序只读扫描 Quote 本地既有权威数据源，输出结构化 `ChangeTriageReport`（包含每个信号的命中证据与阈值依据，完全可审计、可复现）。

> **数据源实况与优雅降级原则（经 2026-12-30 生产库核实）**：
> 1. `research.db:official_announcements` 当前仅覆盖定期报告类别公告（年报/半年报/摘要/修订版/更正公告），**不包含**日常重大资产重组、并购、延期或退市警示等临时公告；因此重组与业务变更识别**绝不能单点依赖临时公告表**，必须以 **新旧年报 PDF 目录/正文结构 Diff + 行业/实控人变更 + 结构化财务突变** 作为核心可靠主信号！
> 2. **财报入库异步滞后降级（Async Lag Degradation）**：年报披露当晚官方 PDF 常早于 `financials.db` 结构化财务入库。当目标财年的财务数据尚未就绪时，分诊器**不得阻塞更新**，也不得将“财务数据缺失”视作“财务无变动”，而是标记该维度 `signal_status="unavailable"`，自动提高 PDF 收入构成表/目录 Diff 的判别权重；若 PDF 结构也无法充分确认平稳，则保守升级 `F1`。

| 信号维度 | Quote 本地权威数据来源（经生产库核实） | 触发 `Tier 2 (F1 结构变化)` 典型条件 | 触发 `Tier 3 (F2 重组断代)` 典型条件 |
|---|---|---|---|
| **1. 证券身份与行业分类** | `quotes.db:instruments`、`instrument_master_metadata`；`research.db:industry_official_classifications`、`industry_classification_history`（12,948 条历史） | • 申万二级或三级行业发生变更；<br>• 证券简称非 ST 类微调（反映业务拓展） | • **申万一级行业发生跨门类变更**；<br>• 非 ST 类证券简称大幅更名且伴随行业/实控人变更 |
| **2. 控制权与治理结构** | `research.db:shareholder_control_changes`（5,570 条，含 `change_date`、`actual_controller_name`、`direct_controller_name`）、`shareholder_change_manifest` | • 控股股东/实控人发生变更（但行业与主业暂未切换） | • **实控人/控股股东变更 + 伴随行业变更、营收剧变或年报重组披露** |
| **3. 结构化财务突变** | `financials.db:financial_pit_panel`（已有 FY2024/2025 全市场年报面板）、`financial_core_facts_hot`（`revenue`、`gross_profit`、`total_assets`、`intangible_assets` 等，商誉/终止经营等补充字段按需读 `facts_json` / `financial_numeric_facts_hot`）、`financial_fact_revisions` | • 营业总收入同比 `\|YoY\| >= 50%`；<br>• 总资产或商誉/无形资产同比增幅 `>= 40%`（并购并表信号）；<br>• 毛利率同比变动 `>= 10` 个百分点；<br>• 出现非零“终止经营净利润”或大幅资产处置损益（注：若为总额法改净额法等会计政策重分类，在抽取/对账阶段标注 `accounting_reclassification`） | • 营业总收入同比 `>= 150%` 或 `<= -60%` 且伴随资产结构翻倍/腰斩；<br>• 财务报表发生同一控制/反向收购大额期初重述 |
| **4. 定期报告资产事件** | `research.db:effective_annual_reports`、`official_annual_report_decisions`、`official_asset_change_events`、`official_asset_coverage`、`official_announcements`（年报/修订版/更正公告） | • 同财年出现 `replacement` / `variant='correction'` 或独立 `correction_notice_without_full_replacement`（路由至 `R0`/`R1`/`F1`）；<br>• 若未来扩展接入临时公告库并捕获资产收购/出售公告则作为增强信号 | • 若未来扩展接入临时公告库并捕获重大资产重组/借壳实施完成公告则直接触发 `F2`（当前由维度 1/2/3/5 联合可靠兜底） |
| **5. 新旧 PDF 目录与正文结构 Diff（核心主信号）** | 本地已解析 `BusinessProfilePdfArtifact`（`pdfium_native` / OCR 缓存） | • 核心经营章节目录树 Jaccard 相似度 `< 0.70`；<br>• 营业收入按产品/行业构成表的行项目集合重合度 `< 0.75`（出现新产品行或旧产品行消失）；<br>• 核心经营章节或“重要事项/合并范围变更”命中“非同一控制下企业合并 / 处置子公司 / 剥离 / 停产 / 新增业务”等高敏短语且非“不适用” | • 营业收入构成表核心行项目重合度 `< 0.35` 或第一大业务类别名称发生根本替换；<br>• 年报重要提示/管理层讨论/重要事项正文明确披露“报告期内完成重大资产重组 / 重大资产置换 / 借壳 / 反向收购 / 主营业务由 A 变更为 B”（且排除“不适用/筹划中未完成”） |
| **6. 上年基线健康度与审计意见** | `company_profile_read_index.sqlite3`、上年合并投影（含同报告补读链）、新年报 PDF 首页/审计报告节 | • 上年存在核心三问未关闭 `information_gaps`（1 项留在 `I1` 补缺，≥2 项核心维度未闭升 `F1`） | • 无上年基线（新股 IPO 或存量 ST 首次建库）；<br>• 上年画像 `core_complete=False` 或 `review_status="incomplete"` → 直接走 `F2` 洁净重建 |

> **关键设计约束**：
> - **“不适用”排误守卫**：年报固定格式模板中常自带标题如“七、重大资产和股权出售 — □适用 ☑不适用”或“五、主营业务构成变化 — 不适用”。程序关键词扫描**必须检测紧随其后的“□适用 ☑不适用 / 不适用 / 无”上下文**，避免把模板占位标题误判为真实业务变更或重组！
> - **阈值版本化可配置**：全部信号阈值集中定义在 `triage_policy_version`（如 `annual_change_triage.v1`）中，不得散落硬编码，不得编写任何针对特定股票代码的规则特判。

#### 第二级：新报物理源先行证真（Source-First Verification）

- **铁律**：任何进入目标财年当前有效画像的事实，**必须**绑定目标财年有效 PDF（或同财年 `addendum_sources`）的真实 `WorkpaperEvidence` 与 `WorkpaperSpan(page, start, end, quote)`，并通过既有程序硬约束校验（引文坐标逐字匹配、数值与原始写法一致、主体/期间/限定词合规）。
- **严禁无源延续**：绝不允许因为“去年画像里有这条业务描述”而跳过新年报取证将其保留为今年事实。

#### 第三级：事实级跨期语义对账器（Cross-Period Reconciliation Engine）与 7 态生命周期模型

新版本快照完成源核后，独立的 **跨期语义对账器** 将 `PriorSnapshot`（**必须采用 `CompanyProfileReadService` 合并投影后的最终有效事实集合**——即包含上年同报告 `workpaper_enrichment` 补读成果、自动剔除已被 `superseded` / `withheld` / `source_only` / `duplicate` 的历史无效记录，严禁只读单个首读 JSON 文件！）与 `CurrentSnapshot` 的全部有效事实进行结构化对齐（先基于要素、对象名、板块名、指标名做程序候选归组，再经单次紧凑的**对账 LLM 调用 + 规则校验**生成结构化映射），对每一条旧事实与新事实赋予互斥的 **7 态生命周期标签**：

```mermaid
stateDiagram-v2
    [*] --> carried_unchanged : 新报原文证真·实质未变
    [*] --> updated_metrics_or_details : 新报原文证真·数字或细节刷新
    [*] --> modified_scope_or_role : 同对象延续·但角色/权重/阶段演变
    [*] --> newly_introduced : 新报首次出现 (细分: 自研拓展 / 并购置入 / 查漏补缺)
    [*] --> explicitly_retired : 新报明示出售/剥离/停产/退出/计划取消
    [*] --> regime_superseded : S3 重大重组/卖壳·旧体制整体断代
    [*] --> unexplained_disappearance : 旧核心事实在新报画像中沉默消失

    unexplained_disappearance --> full_pdf_check : 触发全本PDF反查守卫
    full_pdf_check --> missed_by_extraction : 全本确有提及 -> 触发定向补读或标缺口
    full_pdf_check --> merged_or_renamed : 原文归并入大类或更名 -> 建立跨期映射
    full_pdf_check --> unmentioned_in_new_report : 全本确未再提及 -> 退出当前事实并输出消失告警
```

各状态的精确语义与处置规则如下：

1. **`carried_unchanged`（有效延续·实质未变）**
   - 定义：业务/产品/模式/角色在新报中继续存在且核心含义未变，已重新锚定至新报引文。
   - 处置：进入当前有效画像；继承或关联稳定跨期业务线标识 `logical_entity_key`。
2. **`updated_metrics_or_details`（有效延续·数字或细节刷新）**
   - 定义：同一业务对象延续存在，但报告期数值、营收权重、产能产销、客户集中度、区域分布或项目进度已按新报刷新。
   - 处置：进入当前有效画像；对账记录并列保存 `prior_value`、`current_value`、`yoy_comparable`（是否同口径可比，若存在 `same_control_restated`、部分期间并表或**会计政策/收入确认口径变更如总额法改净额法**，则标 `comparable=false` 及 `accounting_reclassification` 等明确原因，避免误判为真实业务骤降）。
3. **`modified_scope_or_role`（有效但性质演变）**
   - 定义：同一对象继续存在，但经济角色、商业阶段或重要性发生质变——例如：
     - 去年“在研/在建项目（`expected`）” → 今年“已量产并实现销售收入（`duration`）”；
     - 去年“次要试水业务（占比 <5%）” → 今年“跃升为主要收入板块”；
     - 去年“自产自销” → 今年“转为委外加工或纯贸易”。
   - 处置：进入当前有效画像，在变更账本中以高优先级事件标出 `evolution_subtype`（`plan_materialized` / `role_shifted` / `mix_tier_changed`）。
4. **`newly_introduced`（本年新增有效）**
   - **必须进一步细分为三个子类（防止信号污染！）**：
     - **`organic_expansion`（内生新增）**：新报原文明确表明系报告期内新研发产品、新投产产线、新开拓市场/客户；
     - **`ma_acquisition`（并购置入）**：新报原文明确表明系报告期内通过收购/并购/股权划转新纳入合并范围的业务或资产，**必须标注并表起始时点**；
     - **`prior_year_coverage_fill`（查漏补缺·非真实新业务）**：该业务在新报中带有**非零上年同期金额**或原文明确表明其为既有长期业务，仅因上年画像漏选章或漏抽未覆盖！**此子类绝不可被下游量化/事件研究误判为“公司今年新开拓了业务”！**
     - 若新报未明确说明来源且无上年同期数据对照，保守标为 `newly_observed_origin_unclear`（不瞎猜是新业务还是旧业务）。
5. **`explicitly_retired`（已证实失效·有据退出）**
   - 定义：新报原文明确披露该产品/业务线/子公司/资产已出售、剥离、注销、停产、终止经营，或去年的计划/在建项目已正式终止取消。
   - 处置：**正式失效，退出当前有效画像正文**；在变更账本中保留旧事实索引、退出类型（`divested` / `discontinued` / `project_cancelled`）及**新报退出原文引文与生效时点**。
6. **`regime_superseded`（体制断代失效）**
   - 定义：场景 S3 触发重组/卖壳断代，旧壳期的全部结构事实不再延续。
   - 处置：旧壳历年快照永久冻结供历史 PIT 查询，在跨期链上整体标注 `regime_superseded`；新主业从新 `regime_id` 独立起算。
7. **`unexplained_disappearance`（沉默消失·强制触发反漏抽与反误删守卫）**
   - **触发范围**：上年属于核心三问（`business_structure`、`products_services`、`revenue_model`）或主要板块（`scale_and_mix` 中占比较大业务）的有效事实，在今年新画像中未找到对应项，且新报已读章节中也未见退出/剥离声明。
   - **三步核验闭环（严禁盲删、严禁盲抄）**：
     1. **本地全本 PDF 文本反查（0 LLM）**：提取该旧事实的关键业务实体/产品名/子公司名，在新年报**全本已解析页面（包括首读未选章节）**做精确/词干检索；
     2. **语义归因裁决**：
        - **情况 A（全本确有实质披露，但首读漏选章或漏抽）**：标记为 `extraction_omission_detected`，在预算允许范围内自动触发既有 `workpaper_enrichment` 定向补读（最多 1 次合并补读）；若预算耗尽或未授权补读，则显式写入 `information_gaps`（`reason="prior_core_business_present_in_source_but_omitted"`），**防止误把漏抽当退出**；
        - **情况 B（新报已将其合并归类或更名）**：例如上年分列“A 设备、B 设备”，今年合并披露为“智能装备板块”，由对账器确认并归类为 `merged_or_renamed`，记录多对一或一对多映射；
        - **情况 C（新报全本确已不再提及，且无退出声明）**：归类为 **`unmentioned_in_new_report`**——**将其移出今年已证实有效事实（绝不伪造“仍在营”）**，同时**绝不臆断为“已停产/已剥离”**，而是输出至 `cross_period_disappearance_alerts`，明示“上年存在该业务，本年年报全文未再提及（可能已萎缩至披露重要性以下、更名归并或隐性退出）”。

#### 第四级：人工限用、模型审核意见与历史缺口的跨版本继承边界

| 历史对象 | 同财年修订版（`Mode R0 / R1`） | 跨年度新年报（`Mode I1 / F1 / F2`） |
|---|---|---|
| **人工独立限用（`WorkpaperUseReview`）** | • 未受修订影响的事实：**必须保守继承原限制**，重绑定至新快照 `fact_sha256`（标记 `inherited_same_year_use_review`），**严禁模型或程序自动解除人工限制**；<br>• 被修订版原文明确更正的事实：解除自动继承，转为重新源核并提示“原人工限用对应原文已修订，请按需复核”。 | **不自动继承**（旧年人工限用绑定旧年文本/数字错误，不污染新年独立取证的正确事实）；但可在对账诊断中保留历史提示供抽审参考。 |
| **模型局部限用（`metric_gaps` / `subject_scope_gaps`）** | • 未改动事实沿用原限制；<br>• 改动事实按新源核结果重算。 | **不跨年继承**，由新年报独立源核重新判定每条指标与主体范围。 |
| **未关闭的实质缺口（`information_gaps` / `suggested_acquisitions`）** | • 若修订版补充了对应内容并经源核确认，关闭该缺口；否则保留活跃。 | • **旧年缺口历史归档**（绑定旧年报告）；<br>• `Mode I1 / F1` 将上年未闭的核心/重要缺口作为**选章参考线索**（非答案），验证今年是否成功补齐；若今年成功补齐，在对账中记 `gap_filled_in_new_year`；`Mode F2`（重组断代）**不带入**旧壳缺口。 |

---

## 5. 五大核心场景（及完备边界）细化处理规范

### 5.1 场景 1：公司业务范围无重大变化（Routine Annual Refresh）

- **触发条件**：`ChangeTriageReport` 判定为 `Tier 1`（身份/行业/实控人未大变、营收/资产/毛利率无阈值级突变、无重组/重大买卖公告、核心经营章节与收入构成行高度同构）且上年基线健康（`core_complete=True`、`review_status in {completed, completed_with_open_findings}`）。
- **核心处理细节**：
  1. **目录结构复用与新增子节守卫**：
     - 将上年 `reading_scope.sections` 的 `section_path` 标题树与新年报目录树做结构化匹配；
     - 同步扫描新年报目录中**所有今年新出现的子节标题**（例如今年新设“人工智能业务进展”“海外业务拓展”“子公司变动”子节），凡涉及业务/产品/收入/变动的新增子节自动并入选章候选（防“套旧目录漏新事”）；
     - 若匹配覆盖率 `< 85%` 或总字数超上限，自动回退常规 LLM 选章。
  2. **查漏补缺机制（S1b）**：
     - 自动提取上年 `information_gaps` 中 `active=True` 且属于核心三问或重要构成（如“某板块赚钱方式缺失”“收入细分占比未获取”）的问题摘要，送入今年选章参考，引导优先纳入去年遗漏的收入确认政策或分部附注子节。
  3. **数字与信息全量刷新**：
     - 所有财务与经营数字（总营收、各板块收入/成本/毛利率/占比、产能产销存、前五大客户/供应商集中度、研发投入、核心客户变化、最新经营驱动因素与当年 `material_changes`）100% 从新年报原文重新提取与标准化（沿用 `v5` 精确小数保真政策与 `semantic_boundary.v2`）。
     - 公司基础静态信息（公司全称/曾用名、注册地、核心资质、主要子公司规模）随新年报自然刷新。
  4. **去年的 `material_changes` 与计划项清算**：
     - 强制核对去年记录的在建项目/拟扩张计划：若新年报已完工投产则在对应产品/产能要素更新现状；若不再属于今年重大变化则退出今年 `material_changes`。
  5. **差异加权聚焦源核 + 动态升级**：
     - 对所有数字指标、新表述、风险限定词（`不适用`、约/近/超、母公司/集团口径）执行完整严格源核；
     - 若对账阶段触发隐性结构变化（S1c，例如某主业占比骤降 >25 个百分点或核心产品线消失），自动升级执行定向补读与全量复核。
- **禁止事项**：严禁把上年数字或上年引文直接拷入新年画像；严禁因“业务没大变”跳过新年报物理坐标绑定和数字源核。

### 5.2 场景 2：公司出现业务变化（Structural Business Evolution）

- **触发条件**：`ChangeTriageReport` 命中 `Tier 2` 任一条件（开发新产品、开拓新市场、购买新资产/并购、放弃旧产品/旧市场、出售旧资产/剥离、行业二/三级分类变更、收入构成行变动、商誉/资产/营收/毛利率突变或存在相应公告）。
- **核心处理细节**：
  1. **强制定向扩展选章范围（`Mode F1`）**：
     - 不复用上年选章；在目录选章指引中显式要求优先覆盖以下高价值变迁子节（若目录存在）：
       - 管理层讨论与分析：主营业务分析、报告期内核心竞争力及业务变化、投资状况分析、重大资产和股权出售、主要控股参股公司分析、未来发展展望；
       - 财务报告附注：**合并范围的变更（非同一控制/同一控制下企业合并、处置子公司、新设/注销子公司）**、营业收入和营业成本分类明细、分部报告、持有待售资产与终止经营。
  2. **六类业务变化要素的专项语义约束**：
     - **开发新产品 / 新服务（S2a）**：必须区分**“在研/中试/获批但尚未形成规模收入”**与**“已量产销售并贡献收入”**，保留各自 `period` 与阶段限定，严禁把研发规划写成既成主营收入；
     - **开拓新市场 / 出海 / 新渠道（S2b）**：保留境内/境外、地区切片或销售模式（直销/经销/线上/OEM）的原文统计边界，按既有主体政策绝不将地区切片误标为 `business_segment` 或 `consolidated_group` 集团总额；
     - **购买新资产 / 并购并表（S2c）**：必须提取**交易标的、核心业务/产品、交割/并表起始日期**（例如“自 2026 年 8 月 31 日起纳入合并范围”），并在相关收入/规模指标上保留**部分期间并表说明**（防止下游把 4 个月并表收入误当作全年化规模！），同时识别是否发生**同一控制下企业合并导致的期初/上年同期数重述（`comparison_basis="same_control_restated"`）**；
     - **放弃旧产品 / 退出旧市场（S2d）**：精准提取原文中的“停产、退出、停止拓展、业务收缩、战略放弃”表述及退出时点，驱动跨期对账将对应旧事实标为 `explicitly_retired(discontinued)`；
     - **出售旧资产 / 剥离处置子公司（S2e）**：提取处置标的、原属业务线、丧失控制权/出表日及是否构成“终止经营”，明确说明报告期内利润表是否仍包含处置前 N 个月的过渡收入，防止将已剥离业务误判为持续经营主业；
     - **商业模式 / 供应链角色变化与权重漂移（S2f）**：如由“纯产品销售”转向“设备+运维服务”、由“纯自产”转向“贸易/代工”，需在 `revenue_model` 与 `supply_chain` 重新识别赚钱机制，若首读未解释清新业务赚钱方式，自动触发最多 1 次源审驱动补读（`source_gap_follow_up`）。
  3. **结构变迁账本强制输出**：
     - 对每一项变动输出清晰的 `ChangeLedgerItem`（变化类型、涉及业务/产品、生效/并表/出表日期、原权重 vs 新权重、新报证据引文），并运行 `unexplained_disappearance` 全本反查守卫。

### 5.3 场景 3：重大资产重组与卖壳（Major Restructuring / Backdoor / Regime Reset）

- **触发条件**：`ChangeTriageReport` 命中 `Tier 3`（重大资产重组/资产置换/借壳上市/反向收购实施完成公告、申万一级行业跨门类变更、实控人变更叠加主业彻底置换、收入构成行重合度 `< 0.35` 且第一大主业根本更替）。
- **核心处理细节**：
  1. **彻底断代隔离（`Mode F2` Clean-Slate）**：
     - **严禁将旧壳期的任何业务描述、产品清单、供应链标签或历史缺口输入 LLM**；
     - 按全新公司从零执行目录选章、抽取、全量源核与必要补读。
  2. **经营体制对象（`BusinessRegime`）正式建链**：
     - 复用 `research/company_profile/models.py` 既有的 `BusinessRegime` 与 `ComparisonBasis` 领域语义，为重组后主体签发全新 `regime_id`（例如 `regime_{instrument_id}_{effective_year}_{seq}`），记录：
       - `predecessor_regime_id`（旧壳体制 ID）；
       - `regime_transition_type`：`major_asset_restructuring` / `backdoor_listing` / `core_business_replacement` / `absorption_merger`；
       - `effective_date`（资产交割日/合并日，用于业务生效语义）与 `knowledge_time`（重组实施完成公告日/年报披露日，用于 PIT 可得语义，两者绝不互相替代！）；
       - `disposed_legacy_business_summary`（简明记录置出的原主业名称与出表日，源自新年报重组章节，仅用于说明“旧主业已剥离”，不混入当前主营产品列表）。
  3. **过渡年双重口径强制分离（Transition Year Guard — 金融语义最关键护栏！）**：
     - 现实中大量重组在年中（如 7–11 月）完成资产交割：
       - **非同一控制/资产置换型**：FY2026 合并利润表前 9 个月可能仍是旧壳亏损业务，仅后 3 个月并入新注入主业，导致**按报告期合并收入看旧壳业务占比仍高达 70%**，但年末公司实质已 100% 是新主业！
       - **反向收购/借壳型**：法律母公司（壳）与会计购买方（借壳方）错位，合并报表期初与上年对比数按借壳方重述（`comparison_basis="current_period_after_restructuring"` / `"same_control_restated"`）。
     - **强制要求**：
       - 在 `business_structure` 与 `scale_and_mix` 中必须显式区分 **“报告期法定合并口径构成”** 与 **“重组完成后持续经营主业构成（及备考口径，若年报披露）”**；
       - 在快照顶层标记 `regime.is_transition_year=true` 及 `transition_year_warning`，明确告知下游模型/因子/DCF：**本财年利润表构成不可直接按常规稳态权重线性外推，不可与旧壳上年财务指标直接做同口径同比**！
  4. **分步跨年重组处理（S3d）**：
     - 若当年仅公告重组预案/尚待证监会注册（未交割完成），仍按原主业生成当年画像，但必须在 `material_changes` 中记录“重大资产重组推进中（尚未交割生效）”，绝不提前把拟注入资产写成当期已拥有业务（严防“把计划当现实”！）；
     - 若当年已完成旧资产置出但新资产次年才交割，记录“过渡空壳/缩容期”现状，待次年新资产交割并表后再切换新 `regime_id`。
  5. **旧壳画像与商品/供应链标签失效**：
     - 旧壳期全部历史快照保持可读（用于历史 PIT 研究），但标记 `regime_superseded`；旧行业增强包、旧商品暴露与旧供应链角色自动失效，严禁沿用到新主业。

### 5.4 场景 4：年报发布后又更新了年报（Post-Publication Amendments & Corrections）

必须完整覆盖 A 股实际存在的 5 种更正/修订形态，并与上游 `research/announcement_assets`（`effective_annual_reports`、`official_annual_report_decisions`、`classifier.py`）无缝衔接：

#### 5.4.1 S4a：全文替代型修订版 PDF（`修订版`/`更新后`/`更正后`）
- **上游触发信号**：`effective_annual_reports` 中同 `(instrument_id, fiscal_year)` 的 `content_hash` 发生变化（`official_annual_report_decisions.decision_kind = 'replacement'`，`variant = 'correction'`），与已落盘画像的 `document_version` 不一致（现网实测案例：`920964.BJ` 与 `920123.BJ` 已于 2026-12-27 触发该场景）。
- **伴生《更正公告》联动去重与辅助定位（经现网案例核实的关键机制）**：
  - A 股上市公司发布全文修订版时，常在同日同步发布一份 2–5 页的《年度报告更正公告》（如 `920964.BJ` 与 `920123.BJ` 均在 2026-12-27 同时发布《2025年年度报告（更正后）》和《2025年年度报告（更正公告）》）。
  - **去重规则**：凡同 `(instrument_id, fiscal_year)` 存在 `published_at >= notice.published_at`（或同交易日/±1天伴生窗口内）的全文修订版 PDF，该更正公告自动标记为 **`companion_notice_absorbed_by_full_revision`**，绝不触发 S4b 二次补丁处理；
  - **辅助定位**：在执行全文修订版 `Mode R0 / R1` 时，可将伴生《更正公告》正文作为**辅助变更提示（Auxiliary Diff Hint）**辅助解释更正原因，但**必须以新旧全文 PDF 直接章节文本 Diff 为唯一硬底线**（防止公告漏列实际改动的段落或数字）。
- **确定性章节 Diff 引擎（0 LLM 前置分诊）**：
  1. 解析新版 PDF（复用本地 `pdfium_native` + 必要 GPU OCR），调出前序有效画像（含同报告补读链合并后的全部有效事实与已读章节并集）；
  2. 对前序已读章节在新版 PDF 中按标题路径与文本对齐做规范化文本对比（忽略纯页眉/页脚/页码数字差异，保留正文与表格全部文字及数字）：
     - **分支 S4a-0（所读章节文本零实质变更，且非 OCR 扫描版）→ `Mode R0`**：
       - 对全部旧 `WorkpaperEvidence` 在新版 PDF 中执行精确字符定位重锚定，核验每一条 `quote` 在新版对应章节中 100% 逐字存在且表头/周边上下文未变；
       - 全部通过后 **0 LLM 调用**生成绑定新版 `document_version`、`asset_id`、`published_at` 的单一收敛新 V3 快照，记录 `update_mode="revision_reanchored"`、`same_period_predecessor`、`absorbed_predecessor_work_ids`、`revision_diff_scope="outside_reading_scope"`，保守继承原审核状态与既有 `UseReview`；
       - 同步扫描新版中**未读章节**是否出现标题含“重大更正/会计差错更正/重述”的新增章节（以及伴生《更正公告》是否提及核心业务/营收修订），若有则自动升级 `R1` 或 `F1` 检查！
     - **分支 S4a-1（所读章节局部变更：受影响事实 ≤30% 且业务主干未重构）→ `Mode R1`**：
       - 未受变更段落/表格影响的事实：精确重锚定至新版物理坐标；
       - 命中变更段落/表格的事实 + 变更处新旧原文上下文 Diff（+ 可选伴生《更正公告》摘录）：送 LLM 做**定向增/删/改**，并仅对受影响与新增事实运行**局部源核 + 终核**，产出单一收敛主快照；
       - 生成**同财年修订差异清单（`SameYearRevisionDiff`）**，明确列出“修订前值 → 修订后值 / 修改原因”。
     - **分支 S4a-2（大范围修订、主营/分部重述、受影响事实 >30%、扫描版 OCR 修订或坐标重锚定失败）→ `Mode F1`**：
       - 自动升级完整重抽 + 全量源核，并与前序版做同财年版本对账。

#### 5.4.2 S4b：仅发布《年报更正公告》/《补充公告》（无全文替代 PDF）
- **现实痛点**：`research/announcement_assets/classifier.py` 将此类公告标记为 `correction_notice_without_full_replacement`，因此它不会替换 `effective_annual_reports` 的主 PDF；若忽略不处理，可能导致已公开更正的关键营收/占比/产品描述长期停留在错误版本！
- **处理闭环**：
  1. 扫描归属该 `(instrument_id, fiscal_year)` 且 `published_at >= current_snapshot.published_at` 的 `correction_notice_without_full_replacement` 公告附件，**首先排除已被同日/后续全文修订版吸收的 `companion_notice_absorbed_by_full_revision`（防重复处理！）**；
  2. 解析剩余独立更正公告 PDF（通常仅 1–10 页）全部正文，执行轻量**影响初筛**（先做规则筛查：是否仅涉及“董事简历/排版/页码/标点/签字页/环保附注”等非画像域；边界不清时用 1 次低成本小载荷 LLM 判定是否触及八要素/产品暴露/核心指标）；
  3. **无实质影响**：登记 `notice_disposition="no_profile_impact"` 与摘要原因于公司关联记录，不生成新快照；
  4. **触及画像核心内容**：进入 `Mode R1（Correction Addendum）`——以原版完整年报为主源、以该更正公告为 `addendum_sources`（纳入 `versioned_work_identity_hash` 保证独立 `work_id`），仅针对更正公告明确指出的条款/表格，对受影响事实执行精准修改/新增/撤回并经源核，生成新快照（保留原版其他未更正事实的原页证据与既有 `UseReview`），并在事实级显式标注“依据《XXX更正公告》（YYYY-MM-DD）更正”。

#### 5.4.3 S4c：同财年多次连续修订（`v1 → v2 → v3`）
- 每次修订基于**紧邻前序已审有效版本**计算 Diff 并形成单向链式指针（`v1 ← v2 ← v3`）；
- 若在处理之前上游已连续更新了 `v1 → v2 → v3`（跳版到达），批量服务直接以当前 `effective_annual_reports` 的 `v3` 对照最新已审快照 `v1` 计算累积 Diff，并在 `lineage.skipped_intermediate_versions` 记录 `v2` 的资产 ID 以保全审计链。

#### 5.4.4 S4d：跨年追溯修订往期年报（Retroactive Prior-Year Revision）
- **实测存在**：生产库 `official_announcements` 中已真实观察到多起跨年更新往期年报的案例（如 2026 年发布 2024/2023/2022 年报修订版）。
- **处理规则**：
  - 仅更新对应历史财年（如 FY2025）的修订版快照，**绝对不得因此覆盖或降级更高财年（如 FY2026）的默认当前主画像**；
  - 若被追溯修订的是紧邻上一财年（`latest_fy - 1`）且发生核心业务/重大财务重述，系统在 `latest_fy` 的跨期对账记录上标记 `prior_baseline_revised_after_reconciliation=true`，供按需重跑跨期对账（不强制重抽 `latest_fy`）。

#### 5.4.5 S4e：年报撤回无替代与资产歧义冲突
- **`withdrawn_without_replacement`**（原版年报被交易所/公司公告撤回且尚无替代版）：进入 `Mode L0`，不删除历史快照，但在公司当前视图注入 `source_status="withdrawn_without_replacement"` 与显著限用警示，提醒下游该份年报来源已撤回不可信；待新替代版入库后自动恢复更新。
- **`decision_state='ambiguous'`**（如 2025 年报中已出现的 16 例同时间戳多文件哈希冲突）：进入 `Mode L0`，**严格挂起自动更新**，标注 `update_blocked_reason="effective_asset_ambiguous"`，绝不随机挑选一份 PDF 覆写或猜测版本，待上游资产层裁决为 `current` 后放行。

### 5.5 场景 5：退市风险、推迟或无法发布年报（Delisting Risk & Non-Disclosure Governance）

#### 5.5.1 关键基线纠偏：全覆盖所有在市 ST / `*ST` 公司（用户已拍板 `all_active_st`）
- **现状问题**：Phase 1 `batch_service.py` 的 `discover_batch_candidates` 默认硬过滤所有 `is_st=1` 及名称含 `ST`/`退` 的股票。这会带来两个严重盲区：① 存量 ST/`*ST` 公司存在摘帽恢复与困境反转研究价值，且本身已有完整正式年报（2026-12-30 现网实测：全部 **196 家**活跃 ST/`*ST` 股中，**196/196 均已具备本地有效 2025 年报 PDF**，目前仅 3 家已画像、**193 家空白**）；② 正常存量公司次年披星戴帽后会被静默冻结在旧年份，丧失风控预警价值。
- **正式批准策略（`st_inclusion_policy`）**：
  - **`all_active_st`（Phase 2 正式默认策略 — 已获用户批准）**：**所有在市且具备本地有效年报的 A 股公司（包括全部 `ST` 与 `*ST`，不因风险警示标签排除）一律纳入全市场画像覆盖**；
    - 实施前置动作：先修改 `batch_service.py` 候选发现逻辑，将默认过滤策略由硬剔除 ST 改为 `all_active_st`（仅排除正式已退市 `is_active=0`/`delisted_date` 非空及非股票标的；对仍处于交易中的 `ST`/`*ST` 全部纳入并在统计报表与读取视图中与非 ST 正常股分列标明），随后在手工授权下优先补齐现网 **193 家未画像 ST/`*ST` 公司的 2025 年报基线画像**；
    - 对已退市但拥有本地 2025 PDF 的 10 家公司，默认不纳入常规活跃更新，但保留显式 `include_delisted_backfill=true` 选项按需历史补库（防幸存者偏差回测）；
  - **`existing_profiled_st` / `exclude_st`**：仅保留为显式可选参数，用于特定子集回放或兼容历史 Phase 1 统计口径。

#### 5.5.2 六类退市与披露异常子场景的状态机与处置规则

> **两项硬护栏原则**：
> 1. **正交叠加原则**：`freshness_status`（披露新鲜度）、`late_filing`（迟报事实）、`listing_risk_status`（ST/`*ST` 警示）、`profile_lifecycle_state`（活跃/退市整理/退市冻结）与 `audit_opinion_type`（审计意见）为**五个正交独立维度，允许自由叠加、绝不互相覆盖**。例如一家公司可同时为 `late_filing=true` + `listing_risk_status="star_st_delisting_risk"` + `audit_opinion_type="disclaimer"`，全部风险信号必须并列呈现。
> 2. **法定披露义务资格护栏（防新股与 A+H 误报，经 2026-12-30 生产库实测校验）**：
>    - 只有满足 `listed_date <= "{target_fy}-12-31"` 的在市公司才对 `target_fy` 年报负有法定披露义务；次年（`target_fy + 1`）新上市 IPO 公司（如 2025 `confirmed_missing` 全部 63 家均为 2026 年新股）必须标为 `freshness_status="newly_listed_not_applicable"`，**严禁误判为逾期未披露**！
>    - 当 `effective_annual_reports(fiscal_year=target_fy)` 存在 `local_valid` 有效记录时，**绝对优先于 `official_asset_coverage.status='incomplete'`**（防止建设银行、中国银行、中芯国际等 A+H 股被误判缺报）！

| 子场景 | 判定依据（只读联合 `quotes.db` + `research.db` + PDF 原文） | 画像主体策略 | 顶层 `freshness_and_lifecycle` 状态与字段 | 调度与追踪动作 |
|---|---|---|---|---|
| **S5a：法定窗口内待披露** | `listed_date <= Y-12-31`、`is_active=1`、当前日期处于法定窗口内（`Y+1-01-01` 至 `Y+1-04-30`）且 `effective_annual_reports(Y)` 尚无有效年报 | 保留上年有效画像作为当前展示 | `freshness_status="awaiting_statutory_filing"`<br>`expected_fiscal_year=Y`<br>`statutory_deadline="Y+1-04-30"` | 正常等待每日资产发现入库，不告警 |
| **S5b：延期披露 / 逾期未披露 / 无法按期披露** | `listed_date <= Y-12-31`、`is_active=1`、`effective_annual_reports(Y)` 缺失，且：① 已超过法定截止日（`> Y+1-04-30`）；或 ② 捕获到延期/无法按期披露公告（若多年度连续缺报，逐年记录 `missing_fiscal_years`） | **严禁删除上年画像，严禁伪造新年画像！** 继续展示最近有效历年画像，但强提示该画像已过时 | `freshness_status="stale_overdue_missing_annual_report"`（或 `unable_to_disclose_announced`）<br>`missing_fiscal_years=[...]`、`stale_years_count=K`<br>`overdue_days=N`、`is_stale=true`<br>`disclosure_anomaly_notices=[...]` | 加入**逾期追踪队列（Watchlist）**，每日轻量巡检资产库与停牌/退市状态 |
| **S5c：ST / `*ST` 但正常发年报** | `instruments.is_st=1` 或简称含 `ST`/`*ST`，且目标财年有效年报已入库 | 按 `all_active_st` 默认全量纳入建库/更新（特别关注主业萎缩、资金占用、持续经营能力与退市风险章节） | `freshness_status="current"`<br>`listing_risk_status="st_warning"` 或 `"star_st_delisting_risk"` | 正常建库/更新并附带风险标签 |
| **S5d：非标审计意见年报** | **主来源为年报 PDF 原文“第一节 重要提示 / 审计报告”**（确定性模板匹配 + LLM 核对；现网 `financials.db` 无审计意见列，若未来补齐可交叉核验），分类为：`disclaimer` / `adverse` / `qualified` / `unqualified_with_going_concern` / `unqualified_with_emphasis` / `unqualified` | 仍完成画像提取（对风控研究极具价值），但对整份快照附加**源头信用降级标签**与原文页码引证 | `audit_opinion_type="..."`<br>`source_reliability_warning=true`（对 `disclaimer`/`adverse` 强制加挂 `audit_disclaimer_caution`，提示表内财务数据不可盲信） | 纳入高风险抽审提示 |
| **S5e：退市整理期 / 已终止上市** | `instruments.is_active=0`、`status='delisted'`、`delisted_date` 非空、或简称含“退”/处于退市整理期（以 `quotes.db:instruments` + `instrument_master_metadata` 为当前权威源） | **永久冻结全部历史画像（Freeze）**，保留供防幸存者偏差的历史研究与 `as_of` 回测；**停止未来财年更新调度** | `profile_lifecycle_state="frozen_delisted"`（或 `"delisting_period"`）<br>`delisted_date="YYYY-MM-DD"`<br>`delisting_reason=...` | 退出后续年度自动候选池；目录 API 支持 `include_delisted=false/true`（默认向后兼容历史已存在记录并标明状态） |
| **S5f：逾期补发 / 摘帽恢复** | 曾处于 S5b 后于 5 月及以后补发了有效年报入库 `effective_annual_reports`；或 `is_st` 由 `1 → 0` | 立即按 `Tier 1/2/3` 执行更新；更新后 `freshness_status` 恢复 `current`，但**永久保留** `late_filing=true`、`filed_after_deadline_days=N` 事实记录（不抹去曾逾期的历史！） | `freshness_status="current"`<br>`late_filing=true`<br>`listing_risk_status="normal"`（摘帽后保留历史风险变更轨） | 移出逾期 Watchlist，恢复常规维护 |

### 5.6 场景 6：新股 IPO 与公司合并/代码变更（完备边界）

- **S6a 新上市 A 股**：无历史基线，直接走 **`Mode F2`（初始建库）**，标记 `update_mode="initial_build"`，与存量公司共享同一批量编排入口 `company_profile_annual_batch_sync`。
- **S6b 吸收合并与跨板转板**：
  - 被吸收合并退市公司：走 `S5e` 退市冻结，并记录 `merged_into_instrument_id`；
  - 存续吸收合并方：通过资产/营收突变与合并公告自动命中 `Tier 2` 或 `Tier 3`，走 `Mode F1 / F2` 完整重建并标明并表时点；
  - 同法律主体代码变更/转板（如北交所/科创板/主板转板，依赖 `instrument_master` 映射）：通过 `predecessor_instrument_id` 显式链接历史画像，不丢失跨年演进记录。

---

## 6. 数据契约、持久化存储与只读索引演进规范

遵循 `docs/development/project_development_governance.md` 与 `openspec/specs/company-profile-indexed-research-reads/spec.md`：**不新建第二套事实数据库，不修改或覆盖 Phase 1 既有 12,070 份 V3 JSON，所有扩展向后 100% 兼容**。

### 6.1 不可变快照扩展字段（向后兼容 V3 Schema）

在 `CompanyProfileRuntimeRecordV3` / `CompanyProfileWorkpaper`（或通过严格版本化的可选字段扩展，旧 JSON 缺省均为 `None` 且保持原哈希不变）中新增以下可选结构块：

1. **`lineage`（跨年与同财年血统指针）**：
   ```json
   {
     "prior_fiscal_year_work_id": "bp-work-...",
     "prior_fiscal_year": 2025,
     "prior_fiscal_year_document_version": "<sha256>",
     "same_period_predecessor_work_id": null,
     "same_period_predecessor_document_version": null,
     "absorbed_predecessor_work_ids": [],
     "asset_decision_id": "dec_...",
     "skipped_intermediate_versions": []
   }
   ```
2. **`update_metadata`（分诊与更新模式审计）**：
   ```json
   {
     "triage_policy_version": "annual_change_triage.v1",
     "change_tier": "tier_1_routine | tier_2_structural | tier_3_regime_reset | tier_4_revision | initial",
     "planned_update_mode": "I1 | F1 | F2 | R0 | R1",
     "actual_update_mode": "I1 | F1 | F2 | R0 | R1",
     "escalated_from": null,
     "escalation_reason": null,
     "triage_signals": [
       {"dimension": "revenue_yoy", "observed": "+12.4%", "triggered_tier": "tier_1_routine"}
     ],
     "late_filing": false,
     "filed_after_deadline_days": 0
   }
   ```
3. **`regime`（经营体制与重组过渡期标记）**：
   ```json
   {
     "regime_id": "regime_600xxx.SH_2026_01",
     "predecessor_regime_id": "regime_600xxx.SH_2025_00",
     "regime_transition_type": "none | major_asset_restructuring | backdoor_listing | core_business_replacement | absorption_merger",
     "effective_date": "2026-09-30",
     "is_transition_year": true,
     "transition_year_warning": "报告期内9月完成重大资产置换，合并利润表含前9个月置出旧主业收入，不可直接按稳态权重外推。",
     "comparison_basis": "current_period_after_restructuring"
   }
   ```
4. **`audit_opinion`（审计意见与源头可靠性标签）**：
   - `opinion_type`: `unqualified` / `unqualified_with_emphasis` / `unqualified_with_going_concern` / `qualified` / `adverse` / `disclaimer` / `unknown`
   - `source_reliability_warning`: `bool`
   - `evidence_page` / `excerpt` / `source`: 以年报 PDF 原文“重要提示/审计报告”页码与摘录为权威主源。
5. **`addendum_sources`（仅 S4b 仅更正公告情形）**：
   - 列表项包含：`announcement_id`、`source_announcement_id`、`attachment_id`、`content_hash`、`title`、`published_at`、`affected_fact_ids`；
   - **唯一身份隔离（承接 `aaf1438a`）**：当 `addendum_sources` 非空时，`versioned_work_identity_hash` 必须纳入规范化的 `addendum_hashes_digest`，确保 S4b 更正补丁快照获得独立 `work_id`，绝不与无补丁原版 V3 JSON 文件名冲突或发生覆盖。

### 6.2 独立不可变的跨期/同版本对账记录（`ProfileEvolutionRecord`）

**关键解耦设计**：跨期变更账本（`ChangeLedger`）**不硬塞进单报告 V3 JSON 主体导致重算对账需改写原报告**，而是作为独立不可变伴生 JSON 持久化于同研究根下的独立命名空间（如 `company_profile_evolution.v1/<evolution_id>.json`），由唯一 `CompanyProfileResearchWriter` 原子写入并同步至只读索引：

- **身份与绑定**：
  - `schema_version`: `"company_profile_evolution.v1"`
  - `evolution_kind`: `"cross_year"`（跨财年对比）或 `"same_year_revision"`（同财年修订对比）
  - `instrument_id`
  - `from_work_id`、`from_fiscal_year`、`from_document_version`、`from_workpaper_sha256`
  - `to_work_id`、`to_fiscal_year`、`to_document_version`、`to_workpaper_sha256`
  - `reconciliation_policy_version`、`model_attribution`（对账模型与 usage）
- **摘要计数（`summary`）**：
  - `carried_unchanged_count`、`updated_metrics_count`、`modified_scope_count`、`newly_introduced_organic_count`、`newly_introduced_ma_count`、`prior_year_coverage_fill_count`、`explicitly_retired_count`、`regime_superseded_count`、`merged_or_renamed_count`、`unmentioned_disappearance_count`、`omission_detected_count`
- **事实级变更明细（`items`）**：
  - 每项包含：`element`、`lifecycle_state`（7 态之一）、`subtype`、`logical_entity_key`、`from_fact_ids`、`to_fact_ids`、`change_summary`、`effective_date`、`comparable`、`evidence_refs`（新报证实延续/新增/退出的引文 ID）、`full_pdf_check_result`（针对沉默消失项的全本反查命中页码与摘录）。
- **核心优势**：
  1. 历史单报告快照保持 100% 不可变，不受后续对账规则升级或跨年追溯修订影响；
  2. 如果某往期年报发生 S4d 跨年追溯修订，可仅针对受影响年度对重算一份新的 `ProfileEvolutionRecord`，零重抽当期年报！

### 6.3 衍生 SQLite 只读索引升级（`company_profile_read_index.sqlite3`）

继续坚持 **“JSON 是唯一事实源，SQLite 索引为可无损重建的衍生只读加速层”**（`openspec/specs/company-profile-indexed-research-reads/spec.md`）：

1. **`record_files` 表向后兼容新增列**（`READ_INDEX_SCHEMA_VERSION` 递增后自动触发原子重建，不改动任何 JSON）：
   - `published_at TEXT`（核心：支撑 `as_of` PIT 查询毫秒级过滤！）
   - `effective_knowledge_date TEXT`（`YYYY-MM-DD`，取主报与更正补丁最晚披露日）
   - `update_mode TEXT`（`initial` / `I1` / `F1` / `F2` / `R0` / `R1`）
   - `change_tier TEXT`
   - `regime_id TEXT`
   - `is_transition_year INTEGER NOT NULL DEFAULT 0`
   - `audit_opinion_type TEXT`
   - `same_period_predecessor_work_id TEXT`
   - `prior_fiscal_year_work_id TEXT`
2. **新增衍生表 `evolution_files`**：索引 `company_profile_evolution.v1/*.json` 元数据（`instrument_id`, `evolution_kind`, `from_fiscal_year`, `to_fiscal_year`, `from_work_id`, `to_work_id`, 变更计数摘要），支撑 O(1) 定位跨期/修订 Diff。
3. **新增索引**：
   - `idx_record_files_pit ON record_files(instrument_id, effective_knowledge_date, fiscal_year)`（加速 PIT `as_of` 查询）；
   - `idx_evolution_pair ON evolution_files(instrument_id, evolution_kind, from_fiscal_year, to_fiscal_year)`。
4. **公司级生命周期与新鲜度覆层**：由 `CompanyProfileReadService` 在查询时只读联合 `research.db`（`effective_annual_reports`, `official_asset_coverage`, `official_announcements`）与 `quotes.db`（`instruments`, `instrument_master_metadata`）实时计算（可做有界短 TTL 或按快照版本号缓存），**避免在只读索引中复制第二份主数据状态源**。
5. **多年语料规模下的按需裁剪加载（Scale-Proof Read Bounds）**：随着历年滚动推进（未来 3–5 年单库将达 50,000+ 份 JSON / 20+ GB），`CompanyProfileReadService` 的单股与批量读取必须通过 `record_files` 索引**先按目标 `fiscal_year` 或 `effective_knowledge_date <= as_of` 精确锁定目标财年的文件子集**，仅对该财年相关 JSON 做 Pydantic 严格校验，严禁加载该公司全部历史年份 JSON，确保单股读 `< 200ms` 且内存有界。

---

## 7. 读取服务、HTTP API 与下游消费契约

### 7.1 向后兼容保证

现有三条生产只读 API 在**不传任何新增可选参数时**，保持 100% 既有响应契约与字段结构不破坏：
- `GET /api/v1/research/company/annual-profiles`
- `GET /api/v1/research/company/{instrument_id}/annual-profile`
- `POST /api/v1/research/company/annual-profiles/query`

### 7.2 现有端点可选参数与返回块扩展

1. **单股详情 `GET /api/v1/research/company/{instrument_id}/annual-profile`**：
   - 新增可选查询参数：
     - `fiscal_year: int | None = None`（指定财年）
     - `as_of: date | None = None`（严格 PIT 截止日 `YYYY-MM-DD`，不可与未来数据混用）
     - `work_id: str | None = None`（精确读取指定版本快照）
     - `include_evolution: bool = False`（是否内联返回相对上一有效版的跨期变化摘要）
   - 返回体新增顶层兼容块：
     - `freshness_and_lifecycle`：含 `freshness_status`、`expected_fiscal_year`、`latest_available_fiscal_year`、`is_stale`、`overdue_days`、`listing_risk_status`、`profile_lifecycle_state`、`delisted_date`、`audit_opinion_type`、`source_reliability_warning`、`pending_revision_update`、`associated_correction_notices`、`disclosure_anomaly_notices`；
     - `available_fiscal_years`: `[2025, 2026]`；
     - `regime` 与 `update_metadata`（若快照存在）。

2. **目录与筛选 `GET /api/v1/research/company/annual-profiles`**：
   - 保留既有参数（`instrument_id`, `exchange`, `review_status`, `fiscal_year`, `latest_only`, `limit`, `offset`）；
   - 新增可选过滤参数：
     - `as_of: date | None = None`
     - `change_tier: str | None = None`（如筛选所有发生重大重组 `tier_3_regime_reset` 或结构变化 `tier_2_structural` 的公司）
     - `freshness_status: str | None = None`（如筛选所有逾期缺报公司 `stale_overdue_missing_annual_report`）
     - `listing_risk_status: str | None = None`（如 `st_warning` / `star_st_delisting_risk` / `delisted`）
     - `audit_opinion_type: str | None = None`
     - `include_delisted: bool = True`（默认保留历史已入库记录防止静默丢失，研究端可显式传 `false` 仅看活跃股）。

3. **批量查询 `POST /api/v1/research/company/annual-profiles/query`**：
   - 请求体新增可选字段：`fiscal_year`、`as_of`、`include_evolution`，保证单股详情与批量查询使用**完全一致的投影与 PIT 裁决逻辑**；
   - 对未找到画像的公司，在 `missing` 中进一步区分具体原因（例如 `annual_report_profile_not_found` vs `no_profile_published_as_of_date` vs `overdue_missing_annual_report`）。

### 7.3 新增跨期演进与差异查询端点（只读，0 LLM）

1. **`GET /api/v1/research/company/{instrument_id}/annual-profile/history`**
   - 返回该公司全生命周期的：
     - 历年财年列表、每财年版本替代链（`v1 -> v2` 及 `asset_decision_id`、`superseded_by_revision` 标记）；
     - 全部 `BusinessRegime` 断代区间（`regime_id`, `effective_date`, `transition_type`, 覆盖财年）；
     - 历年更正公告关联记录与上市/ST/退市风险事件摘要；
     - 支持可选 `as_of` 参数（只暴露 `<= as_of` 的历史记录）。
2. **`GET /api/v1/research/company/{instrument_id}/annual-profile/diff`**
   - 查询参数：`from_fiscal_year` + `to_fiscal_year`（或 `from_work_id` + `to_work_id`，省略时默认对比“最新有效版 vs 紧邻前序有效版”）；
   - 返回对应的 `ProfileEvolutionRecord`（含 7 态计数摘要、结构化增/删/改/延续/沉默消失明细、`prior_year_coverage_fill` 标注、新旧可比性标记与原文引文锚点）。

### 7.4 下游消费安全约束（量化研究 / 因子 / DCF）

- **回测/历史研究强制传 `as_of`**：禁止用不带 `as_of` 的默认接口回测历史日期；
- **重组过渡年与非标审计警示不得忽略**：下游聚合/筛选消费方须检查 `regime.is_transition_year`、`audit_opinion.source_reliability_warning` 与 `freshness_and_lifecycle.is_stale`，避免将重组过渡年残缺并表收入或“无法表示意见”的财务指标直接纳入常规因子计算；
- **新增业务事件因子必须排除 `prior_year_coverage_fill`**：跨期事件选股只消费 `organic_expansion` / `ma_acquisition` / `explicitly_retired` / `regime_transition_type`，不得把查漏补缺当真实业务扩张。

---

## 8. 全市场年度滚动编排、运维与预算治理

### 8.1 单一执行链与唯一写入 Owner

严格遵守 `docs/development/project_development_governance.md`：
- **全市场/子集编排唯一 Owner**：`research/company_profile/batch_service.py`（复用既有 `company_profile_annual_batch_sync` 任务，**继续保持 `manual_only=true`，不新增任何自动定时付费触发器**），逐公司委托至 `task_entry.execute_configured_task`，不复制第二条业务循环；
- **单公司执行与写入唯一 Owner**：单股 CLI/HTTP 继续沿用既有 `company_profile_common_core` 入口（`research/company_profile/task_entry.py` → `operations.py` → `runtime.py` 的 `CompanyProfileResearchWriter`），落盘不可变 JSON 并同步写穿 `company_profile_read_index.sqlite3`；
- **禁止**在 `data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py` 中新增大段领域逻辑；所有临时运行目录、缓存与校验产物强制遵循 `TMPDIR=/home/python/Quote/data/QuoteBak`。

### 8.2 批量任务参数扩展（向后兼容）

`/run company_profile_annual_batch_sync` 在保持现有参数（`fiscal_year`, `dry_run`, `limit`, `concurrency`, `instrument_ids`, `exchanges`, `pdf_workers`, `ocr_fallback`）兼容的基础上，新增：

- `update_strategy=auto|incremental_only|full_only|revisions_only|triage_only|reconcile_only`（默认 `auto` 按分诊路由执行；`triage_only` 为纯本地 0 LLM 全市场分诊报告模式）；
- `change_tiers=tier_1,tier_2,tier_3,tier_4,initial`（支持按变化等级分波执行，例如先只跑修订版或先跑重组股）；
- `st_inclusion_policy=all_active_st|existing_profiled_st|exclude_st`（**正式默认 `all_active_st`**，全量覆盖所有在市且有本地有效年报的 ST/`*ST` 股票）；
- `include_delisted_backfill=false|true`（默认 `false`；设为 `true` 时可显式对拥有本地有效年报的已退市标的做历史补库，用于防幸存者偏差回测）；
- `include_correction_notices=true|false`（是否同步扫描处理 S4b 独立更正公告，自动排除伴生全文修订版的已吸收公告）；
- `include_prior_year_revisions=true|false`（是否同步处理 S4d 往期追溯修订版）。

### 8.3 推荐年度披露季分波运维 SOP

1. **Wave 0（0 LLM 分诊预演）**：运行 `/run company_profile_annual_batch_sync fiscal_year=2026 update_strategy=triage_only dry_run=true`，输出全市场预估分布报表：
   - 已有有效 PDF 数 / 幂等跳过数 / `R0` 零成本重锚定数 / `R1` 局部修订数 / `I1` 常规更新数 / `F1` 结构变化数 / `F2` 重组与新股数 / 缺报逾期与退市数 / 预估 token 与时长上限；
2. **Wave 1（修订版与零成本收口）**：优先执行 `R0`（0 LLM）与 `R1`，低成本快速同步修订版；
3. **Wave 2（多场景灰度抽审）**：抽样覆盖 S1/S2/S3/S4/S5 典型样本执行并独立核源，达标后再放量；
4. **Wave 3（分波全市场滚动）**：在披露高峰期（3–4 月）按周/按需手工触发增量批跑（自动跳过已按最新 `content_hash` 完审的公司，仅处理新入库或新修订公司）；
5. **Wave 4（5 月初法定截止日清点）**：5 月 1 日后执行一次 `Mode L0` 全市场覆盖对账，正式标记全部逾期未披露/无法披露公司进入 Watchlist，冻结已退市公司，对非标审计意见生成风险清单。

### 8.4 幂等性、顺序依赖、失败解耦、预算与熔断约束

- **精确幂等键**：覆盖 `(instrument_id, fiscal_year, document_version, addendum_hashes_digest, processing_identity_hash, update_mode)`；对账记录幂等键覆盖 `(from_work_id, from_workpaper_sha256, to_work_id, to_workpaper_sha256, reconciliation_policy_version)`。同一版本重复运行 0 重复调用、0 重复写入；
- **同公司多财年串行依赖（Sequencing Guard）**：当批量任务同时覆盖同一家公司的多个财年（如回补 `FY2024 → FY2025 → FY2026`）时，不同公司间允许并发，但**同一家公司内部必须按 `fiscal_year` 升序严格串行**，确保上一财年完审落盘后再启动下一财年的分诊、更新与跨期对账；
- **快照与跨期对账解耦容错（Decoupled Persistence）**：新财年/修订版 V3 快照完成源核并原子发布后，**绝不因随后的跨期对账调用失败或超时而回滚或删除已发布快照**；对账失败独立记录为 `reconciliation_status="failed_pending_retry"`，读取 API 立即提供新版画像并明示对账待补跑，后续通过 `update_strategy=reconcile_only` 零重抽补齐对账账本；
- **分模式精细预算**：
  - `Mode R0` / `Mode L0`：物理 LLM 请求硬上限 `0`；
  - `Mode R1`：单公司物理请求上限 `10`、token 上限 `3,000,000`；
  - `Mode I1`：单公司物理请求上限 `20`、token 上限 `8,000,000`（若动态升级至 `F1` 自动切入 `F1` 预算）；
  - `Mode F1` / `Mode F2`：沿用 Phase 1 经实战验证的 `COMPANY_BUDGET`（35 物理请求 / 1,500 万保守 token / 8 恢复 / 18,000s）；
  - 跨期对账器：单次对账物理请求上限 `3`（含恢复）、token 上限 `1,500,000`；
- **熔断与隔离**：沿用连续失败熔断（默认 10 家）、单家成功立即清理临时 checkpoint、原子 `batch_progress.json`、`/status` 与 `/stop` 断点续跑；单家失败或对账异常绝不污染已落盘快照与其他公司。

---

## 9. 分阶段验收标准与 OpenSpec 实施路线

### 9.1 不可放宽的验收门槛

Phase 2 不仅须保持 Phase 1 全部质量红线，还须新增跨期更新专项验收门槛：

| 验收维度 | 指标要求 | 验证方法 |
|---|---|---|
| **基础画像质量底线（沿用 Phase 1）** | 首遍自动可用率 ≥90%、补救后 ≥95%；核心三问宏召回 ≥95%；已审准确率 ≥99%；已知底线错误外放 **0 条** | 独立对照目标年报原 PDF 逐条核查（A 角独核，不得以模型自评替代） |
| **预筛分诊安全底线（零低估原则）** | 真实 S3（重组/卖壳）被错判为 `Tier 1 (I1)` 的比例 = **0%**；真实重大并购/剥离（S2）漏升至 `F1` 的比例 ≤ 5%（且须经运行期动态升级兜底拦截） | 离线历史真实重组/并购/平稳样本集回放评测（0 LLM） |
| **防僵尸事实底线** | 已明确出售/剥离/停产/重组置出的旧业务残留在当前有效事实中的数量 = **0 条** | 对 S2 剥离股与 S3 重组股逐条对照旧年画像与新年报原 PDF |
| **同财年修订保真底线（S4）** | `R0` 确定性重锚定引文坐标 100% 字节级命中新版 PDF、0 LLM 调用；`R1` 仅修改受影响事实、未改事实 100% 保真且既有 `UseReview` 零丢失；S4b 仅更正公告准确覆写且保留主报告其余事实 | 基于真实历史修订版 PDF 与更正公告样本验证 |
| **跨期对账与查漏区分准确率** | 7 态生命周期分类准确率 ≥95%；`prior_year_coverage_fill`（查漏补缺）误报为真实新业务扩展率 ≤ 5%；`unexplained_disappearance` 反查守卫 100% 触发全本检索 | 固定多场景双年评测集人工对照核验 |
| **PIT 无未来函数与异常生命周期（S5）** | `as_of` 回测 0 未来年报/未来修订/未来退市泄露；S5a–S5f 全部子场景状态投影 100% 准确；Phase 1 既有 5,275 家 / 12,070 份 V3 JSON 100% 零改动兼容可读 | 自动化单元与集成回归测试 + 现网只读语料全量冒烟 |
| **成本与性能目标** | `Mode R0` 节省 100% LLM 成本；`Mode I1` 在不降质前提下相比 `Mode F1` 实测降低 ≥25%–40% token/调用开销；多财年索引单股与 `as_of` 读保持 `< 200ms` | 同样本组 `I1` vs `F1` 对照实测（须真实 LLM 盲测，不得以离线回放宣称降本无损） |

### 9.2 推荐的 OpenSpec 实施切片（纵向交付，遵循 `business-first-goal`）

后续启动开发时，建议新建独立 OpenSpec change（例如 `add-company-profile-annual-update-lifecycle`），严格按“先补齐 ST/`*ST` 存量覆盖 → 再只读可观测与防误用 → 再低成本同财年修订 → 再跨年更新与对账 → 最后盲测验收与全市场接入”的 6 个纵向切片交付：

1. **Milestone 0（前置高优：ST / `*ST` 全量纳入与存量 193 家补齐）**：
   - 将 `batch_service.py` 候选发现默认策略切换为 **`all_active_st`**（不再剔除在市 `ST`/`*ST`，仅排除正式已退市与非股票标的；在统计报表与只读目录中显式区分 ST 与非 ST，保留 `exclude_st` 兼容参数）；
   - 在获得手工触发授权后，优先补齐现网 **193 家未画像活跃 ST/`*ST` 公司的 FY2025 基线画像**（达成全部在市且有本地有效 2025 年报的 A 股 100% 覆盖：`5,275 + 196 = 5,471` 家）。
2. **Milestone 1（只读底座与 0 LLM 分诊闭环）**：
   - 升级 `company_profile_read_index.sqlite3`（新增 `published_at` / `effective_knowledge_date` 等列与按财年/时点裁剪加载）与 `CompanyProfileReadService`；
   - 实现 `fiscal_year`、`as_of`（严格 PIT）、`freshness_and_lifecycle`（S5a–S5f 全部五维正交状态、法定披露义务护栏防 IPO/A+H 误报、ST/退市/逾期/撤回/歧义覆层）与 `/history` 端点；
   - 实现 0 LLM 多源变化信号雷达（`ChangeTriageEngine`，含财报异步滞后降级与“不适用”排误守卫）与 `batch_service` 的 `triage_only` 能力。
3. **Milestone 2（场景 S4 同财年修订与更正公告闭环）**：
   - 实现 PDF 章节级文本 Diff、伴生《更正公告》去重与辅助定位、确定性物理坐标重锚定（`Mode R0`，含同报告补读链收敛与扫描版禁入守卫）、有据局部增删改（`Mode R1`）、`UseReview` 保守继承与 S4b 独立更正公告补丁机制；
   - 在生产库已有 **2025 修订版（含 12 月 27 日新到的 `920964.BJ`、`920123.BJ`）与 21 份更正公告** 真实样本上完成端到端验收。
4. **Milestone 3（场景 S1/S2/S3 跨年分级更新与跨期对账闭环）**：
   - 实现 `Mode I1`（导航复用+新增子节扫描+无数字实体清单+差异加权源核）、`Mode F1`（变迁章节强化选章+会计重分类识别）、`Mode F2`（体制断代 Clean-Slate + 过渡年双口径 + `BusinessRegime`）、审计意见 PDF 原文提取与运行期动态升级；
   - 实现独立解耦的 `ProfileEvolutionRecord` 跨期语义对账器（默认随跨年/修订自动生成）、7 态模型、`unexplained_disappearance` 全本反查守卫、`reconcile_only` 补跑模式与 `/diff` 端点。
5. **Milestone 4（多场景固定盲测集 A/B 验收）**：
   - 利用本地已有的 **103 家 FY2024 → FY2025 双年真实标的（含 8 家活跃 ST）+ 85 份 2025 修订版 + 21 份更正公告**，冻结覆盖 S1/S2/S3/S4/S5 的固定真实评测集（20–30 家）；
   - 实测验证 `I1` vs `F1` 质量等价性（严格优先保住 99%/95%/0 僵尸红线）与成本收益、零低估分诊与跨期对账准确率，按 `ab_role_development_workflow.md`（v3）经 A 角独立核源通过。
6. **Milestone 5（全市场运维接入、文档同步与归档）**：
   - 接通 Telegram `/run company_profile_annual_batch_sync` 扩展参数、同公司多财年串行编排与分波进度报告，完善运维手册与 API 文档，完成回归与 OpenSpec 归档。

---

## 10. 已确认的核心业务决策记录（Approved Decisions — 2026-12-30）

以下 4 项关键口径已获用户于 2026-12-30 正式拍板，作为后续创建 Phase 2 OpenSpec change 与实施开发的强制约束：

| 决策项 | 拍板结论 | 落地约束 |
|---|---|---|
| **1. ST / `*ST` 公司纳入策略** | **`all_active_st`（全量纳入）** | 所有在市且存在有效年报的 A 股公司（含全部 ST 与 `*ST`，考虑摘帽与反转研究价值）一律纳入画像覆盖；**作为 Milestone 0 优先修改候选发现逻辑并补齐现网 193 家未画像 ST/`*ST` 公司的 2025 年报画像**。 |
| **2. `Mode I1` 质量与成本取舍** | **质量红线严格优先** | 以 Phase 1 质量红线（已审准确率 ≥99%、核心召回 ≥95%、0 底线错与 0 僵尸事实）为不可放宽底线；先以“导航复用 + 源先行独立抽取（仅附无数字实体清单）+ 差异加权源核”作为默认安全基线，仅在 Milestone 4 双年 A/B 盲测证明不降质后，方可评估进一步压缩常规审稿分片。 |
| **3. 跨期对账账本（`ProfileEvolutionRecord`）** | **默认自动生成** | 对所有跨年更新与同财年修订默认自动生成独立不可变的 `ProfileEvolutionRecord` 变更账本；与 V3 主快照解耦持久化，失败不影响主快照可用性并支持 `reconcile_only` 零重抽补跑。 |
| **4. Milestone 4 真实盲测样本窗口** | **使用本地 FY2024 → FY2025 真实双年语料提前验收** | 直接利用生产库已有的 **103 家 FY2024→FY2025 真实双年公司 + 85 份 2025 修订版 + 21 份更正公告** 完成全流程真实盲测验收，确保在 FY2026 年报披露季到来前即完成上线就绪。 |
