# 6.HJ：S2 固定 20 家未见同版完整自动验收任务卡（A/B v3）

> 日期：2026-12-09
> 角色与流程：A 角（当前主代理）负责方案、合同冻结、独立原文参考与末端独立审核；B 角（独立 subagent）负责卡内连续实施、离线就绪验证与收尾清理。遵循 `docs/development/ab_role_development_workflow.md`（v3）。
> 统一授权登记：用户于 2026-12-09 明确授权 A 接手公司画像一阶段大规模自动化交付，统一授权例行的名单/代码/预算冻结、A 下发任务卡及 B 召唤实施（阶段性成果向用户汇报）；生产权限仍为 `not_authorized`，旧成绩与主研究库（139 家 / 649 文件）保持不变。

## 1. 目标与验收

- **业务目标**：将截至 `6.HI` 全部最新已验证策略与修复一次封板，在**全新 20 家严格未见上市公司**（2025 正式全本年报）上执行一次同版完整自动流程（S2 盲测验收），检验工程零断点与完整自动语义质量。
- **完整策略组合**（沿原 `company_profile_common_core` `run` 与 `company_profile_task_plan.v2` 显式配置）：
  - `section_guide_version`: `company_profile_section_guide.2026-12-06.focused-review.v11`
  - `workpaper_review_policy`: `company_profile_workpaper_review.v19.focused-source-review`
  - `workpaper_semantic_boundary_policy`: `company_profile_semantic_boundary.v2`
  - `review_owner_binding_policy`: `unique_existing_fact_id_and_review_local_additions.v2`
  - `focused_review_shard_size`: `10`
  - `subject_scope_limits`: `true`
  - `source_gap_follow_up`: `true`
  - `high_output_compact_mode`: `true`
- **固定样本分层与资格**（20 家，与全部历史已用/已尝试/已冻结参考样本严格去重，含 6.GZ/6.HC/6.HE/6.HG 及更早全部目录/检查点/研究根）：
  - 主分层互斥：制造 6、非金融服务 6、金融 4（2 银行 + 2 证券，经用户 2026-12-09 明确前瞻允许无未见保险，不阻塞 S2）、综合/多板块 4（须经 A 原文确认多板块属性）；每类另备 ≥ 3 家有序候补。
  - 交易所：SH ≥ 6、SZ ≥ 6、BJ ≥ 2；申万一级行业 ≥ 8。
  - 源要求：`research.db` 中 `fiscal_year=2025`、`document_family='annual_report'`、`visibility_state='production'`、`is_full_report=1`、`availability='local_valid'`，且本地 PDF 字节 SHA256 与登记 `content_hash` 严格一致。
- **正式验收门槛**（按验收计划 §5.1 完整自动流程计分）：
  - 首发自动可用公司：≥ 18/20；补救后 ≥ 19/20；
  - 首发核心召回宏平均：≥ 95%（20×3 = 60 项核心参考，各适用视图 ≥ 90%）；
  - 首发已审唯一对象准确率：≥ 99%（严格分母，未确证不默认正确，A 局部保护不回算）；
  - 已知底线错误外放：0；
  - 补充抽审：每家目标 20 个唯一补充对象（不足全查），按冻结种子抽取；
  - **模型残差阶段裁决条款**（2026-12-09 用户确认）：若工程 0 故障、已知底线错 = 0 且残余问题均已准确标限用/缺项，但准确率因 1% 左右模型残差落在 98.5%–99% 边缘，不降口径宣布通过，保留完整实测数据与 A 一起向用户做阶段裁决。
  - 供应链与普通补充继续为可选加分项，不因缺失拒整份基础画像。

## 2. 入口与边界

- **唯一业务 owner**：`company_profile_common_core` → `research/company_profile/operations.py` → `task_entry.py` / `runtime.py` / `workpaper_llm.py` / `workpaper_review.py` → 原 `ResearchWriter` / `CompanyProfileReadService`；LLM 统一经 `utils/llm` 公共网关与现有 `config/13_llm.json` 双池（`semantic_extraction` + `workpaper_review`）。
- **禁止事项**：
  - 不新增平行编排器、平行 writer 或逐公司硬规则；
  - 不修改主研究目录 `/home/python/Quote/data/research/company_profile_research_v1_20261123`（139 家 / 649 文件）或 `config/13_llm.json`；
  - 不修改或提交任何既有未提交改动（dirty files）；
  - 不向 `/tmp` 或仓库根目录写临时开发产物，全部运行/缓存/测试产物放 `/home/python/Quote/data/QuoteBak/company-profile-6hj-*`；
  - B 不得读取或将 A 的独立 60 项参考送入模型，也不得擅自启动真实付费 LLM 调用（真实发送由 A 审核冻结后统一在获准联网环境执行）。

## 3. 开发前置（先清后做）

- B 启动前先盘点 `/home/python/Quote/data/QuoteBak/` 下可明确确认归属且已结束的本人/历史无依赖临时副本，记录可清理项与保留依据；未知归属或共享缓存/正式源绝不盲删。
- 所有脚本和 Python 测试必须通过 `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python ...` 执行。

## 4. A/B 分阶段推进节奏

1. **6.HJ1（A 冻结，已完成）**：登记 2026-12-09 用户统一授权与 S2 前瞻口径，下发本卡。
2. **6.HJ2（B 离线选样、native 缓存与工程就绪，0 真实模型调用）**：
   - 纯元数据筛选并严格去重，输出固定 20 家候选 + 候补名单（`workpaper-s2-prospective20-20261209/source/cohort.json` 与 `qualification.json`），校验全部 PDF 字节 SHA256；
   - 离线复用/生成全部 20 家的 native PDF 解析缓存（记录各公司解析耗时、页数、是否需 OCR 与缓存哈希，作为 S3/S4 本地解析开销基线，写入 `source/cache-index.json`）；
   - 生成 20 份 `company_profile_task_plan.v2` 计划文件（全部启用最新策略组合 `v11` + `v19` + `semantic_boundary.v2` + `owner-binding v2` + `source_gap_follow_up=true` + `high_output_compact_mode=true`）；
   - 适配/复用托管并发执行脚本（支持公司级并发 4、单公司隔离目录、先验 2 股 gate 或任 2 股工程失败即止损、完整回执/账本/终态持久化）；
   - **必须完成三项零模型工程验证**：
     1. 真实资产登记 → 封存 leaf → 原 `TaskService` → guard/回执/账本 → 最低 transport 捕获（证明无 `report_id` 误绑、无 policy 漏传，且真实请求载荷包含 `semantic_boundary.v2` 与 `owner-binding v2`）；
     2. 完整受控 `run` 非空全链路（首读 → 分片+宏审 → 含新增条目 ID 碰撞的修订 → 自身终核 → 一次核心补读 `enrich` → 原 writer → `query/export/fresh/annual` 四读一致）；
     3. 若发现任何工程消费/接线 P0/P1 阻塞，在唯一 owner 内最小修复并通过直接回归。
   - 输出统一交接报告 `workpaper-s2-prospective20-20261209/engineering/b-readiness-report.md` 及代码封存清单，等待 A 审核。
3. **6.HJ3（A 独立原文冻结 60 核心参考 + 审核 B 交付）**：
   - A 独立审核 B 的 20 家未见资格（核对无历史泄漏、多板块原文确认）、native 缓存及离线工程验证；
   - A 独立阅读这 20 份年报 PDF 关键章节，冻结 20×3 = 60 项基础核心参考（C1 主营、C2 产品/服务及板块、C3 变现机制）、重要金额/风险与抽样种子至 `reference-freeze.json`（不送模型）。
4. **6.HJ4（A 封存并获准联网执行 20 家同版盲测）**：
   - 冻结最终源码/配置/计划 seal；从获准联网环境（`BypassSandbox: true`）做 DNS/TLS/路由预检；
   - 按并发 4 执行固定 20 家同版盲测（先发首波 2 股核验工程链正常完整后再连续放行余 18 股，组时钟累计不重置，冻结期间不热修代码）；
   - 止损规则：任 2 家因工程/消费/无稿导致完整自动核心不可能达到 95%（理论上限 ≤ 54/60 = 90%）时立即停止未派发，正常在途按原限收尾。
5. **6.HJ5（A 独立原文审核、裁决、清理与隔离 Git 收口）**：
   - A 逐家对照原 PDF 核验全部核心支持对象、底线风险及每家抽样补充对象（不足 20 全查），输出准确统计（自动层、首读诊断层、安全研究投影分列）；
   - 归档一套权威原件证据索引，清理本次 `QuoteBak` 临时运行库/重复副本，核对既有 dirty 与主 139/649 保护，隔离提交本次增量并向用户汇报阶段性成果与下一阶段建议。

## 5. 运行约束与资源预算（用户 2026-12-09 统一授权由 A 冻结）

- **单公司硬上限**：绝对墙钟 18,000 秒、保守账本 15,000,000 tokens、35 物理请求（含最多 8 恢复，每逻辑请求最多 1 次恢复）、逻辑时限 2,700 秒；费用记 `unknown`（多 provider/分支暂不折算人民币）。
- **整组硬上限（20 家）**：绝对墙钟 108,000 秒、保守账本 300,000,000 tokens、700 物理请求、160 恢复、公司级最大并发 4（对应各 provider 20 并发框架下的安全首档，后续 S3 前再探更高并发平衡点）。
- **后继付费额度**：0（本卡只包含固定 20 家一次同版首发；未通过不追加第 21 家或第二组）。
