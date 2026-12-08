# 6.HJ2 B 角离线准备与工程就绪交接报告

> 日期：2026-12-09
> 任务卡：`6.HJ2`（S2 固定 20 家未见同版盲测的离线准备、native 缓存预处理与端到端工程就绪验证）
> 流程：`docs/development/ab_role_development_workflow.md`（v3）
> 交付根目录：`/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s2-prospective20-20261209/`

## 1. 结论与状态

- **结果**：**6.HJ2 全部 4 项离线交付与 3 项零模型工程就绪验证已全部通过，等待 A 审核（6.HJ3 原文核验与 60 核心参考冻结）**。
- **真实模型调用 / 联网 / 生产写入**：**0 次真实 LLM 请求、0 次网络访问、0 份 `authorized` 计划、0 处生产库或主研究目录改动**。
- **原业务代码修复**：**无（0 处修改）**。现有唯一业务 owner（`research/company_profile/`）在完整最新策略组合（`v11` + `v19` + `semantic_boundary.v2` + `owner-binding v2` + `source_gap_follow_up=true` + `high_output_compact_mode=true`）下离线闭环一次通过，未发现 P0/P1 阻塞。

## 2. 交付 1：全新 20 家严格未见样本与分层统计

- 证据文件：
  - `source/prepare_s2_sources.py`（SHA256: `dba51906070c3f2be17ca968908c32764137202dbb6b7dfb0b0d0123b2d0e1f0`）
  - `source/qualification.json`（SHA256: `e7de4d7ebd410ebe4143c5c4bdde01b8e58b85c5f7098bb17ca15b9cbff4b20a`）
  - `source/cohort.json`（SHA256: `88d8fd36bd000b5edd4588a25923c22346983d4cf9cb7c30ad13efbdc0dcdeb9`）
- **严格去重口径**：扫描 `openspec/`、`data/research/`、`data/checkpoints/`、`b-qualification.json`、`research.db` 全部 11 张画像/工单/审阅/语义/发布表（排除全市场公告发现表 `business_profile_announcement_frontier`）及 `quotes.db.instrument_master_metadata` 全部别名；全部 20 家主样本 + 17 家有序候补均满足**历史命中数 = 0**，且未读取任何 PDF 正文语义。
- **保险前瞻核验**：6 家历史保险标的（`601318.SH`、`601319.SH`、`601336.SH`、`601601.SH`、`601628.SH` 及退市 `000627.SZ`）均为历史已用或无有效 2025 正式全本年报（未见有效 2025 保险 = 0），按 2026-12-09 用户前瞻允许采用 **2 银行 + 2 证券**。
- **分层统计（20 家主样本）**：
  - 主分层互斥：`manufacturing` 6、`services` 6、`financial` 4（2 银行 + 2 证券）、`multiple_businesses` 4；
  - 交易所：`SH` 9（≥6）、`SZ` 9（≥6）、`BJ` 2（≥2）；
  - 申万一级行业：**16 个不同申万一级行业**（≥8：交通运输、传媒、公用事业、医药生物、商贸零售、基础化工、房地产、机械设备、汽车、环保、电力设备、电子、社会服务、计算机、银行、非银金融）；
  - PDF 完整性：20/20 本地 PDF 存在且实际字节 SHA256 == `research.db` 登记 `content_hash`，`report_id == asset_id`。

### 2.1 20 家主样本清单与 Native 解析耗时表

| # | 代码 | 名称 | 交易所 | 主分层 | 申万一/二级 | `asset_id` (`report_id`) | 页数 | 解析耗时 | 低文本 / 需OCR页 |
|---:|---|---|---|---|---|---|---:|---:|---:|
| 1 | `000425.SZ` | 徐工机械 | SZ | manufacturing | 机械设备/工程机械 | `asset_3a3b08c0ecf423d73a51d1fe21778f42` | 261 | 4.825s | 0 / 0 |
| 2 | `600171.SH` | 上海贝岭 | SH | manufacturing | 电子/半导体 | `asset_12b8bab472cfbd5c3ac3b9c0fafc3881` | 193 | 2.751s | 0 / 0 |
| 3 | `000400.SZ` | 许继电气 | SZ | manufacturing | 电力设备/电网设备 | `asset_efe9e66b22a854b2920e598ab5a7db45` | 200 | 3.217s | 1 / 0 |
| 4 | `600141.SH` | 兴发集团 | SH | manufacturing | 基础化工/农化制品 | `asset_0b6a38db341e1105aa525a6d3bd6f6b1` | 217 | 3.637s | 0 / 0 |
| 5 | `000550.SZ` | 江铃汽车 | SZ | manufacturing | 汽车/商用车 | `asset_2edcc5ef9f73a0cab61ee7b9835f96e1` | 169 | 4.349s | 2 / 0 |
| 6 | `920069.BJ` | 普昂医疗 | BJ | manufacturing | 医药生物/医疗器械 | `asset_c229bf3aca1d1f132ee8ecab8f5c1214` | 167 | 2.803s | 0 / 0 |
| 7 | `600269.SH` | 赣粤高速 | SH | services | 交通运输/铁路公路 | `asset_6886480306456e18460f5db62d770296` | 179 | 2.990s | 0 / 0 |
| 8 | `000417.SZ` | 合百集团 | SZ | services | 商贸零售/一般零售 | `asset_4990129b6e698b55168b03b540eedd7f` | 215 | 3.120s | 0 / 0 |
| 9 | `600271.SH` | 航天信息 | SH | services | 计算机/IT服务Ⅱ | `asset_46f912585360658eef27af717a850a9d` | 227 | 3.047s | 0 / 0 |
| 10 | `000544.SZ` | 中原环保 | SZ | services | 环保/环境治理 | `asset_2c19d3a12d29bd66e31f579c6730b02a` | 212 | 3.650s | 0 / 0 |
| 11 | `600229.SH` | 城市传媒 | SH | services | 传媒/出版 | `asset_7d2987d7af4b6a6438b847b9b217f30e` | 214 | 3.409s | 0 / 0 |
| 12 | `920122.BJ` | 中纺标 | BJ | services | 社会服务/专业服务 | `asset_576fe83a6966f1189eab3d82006cf482` | 156 | 3.242s | 1 / 0 |
| 13 | `601128.SH` | 常熟银行 | SH | financial (bank) | 银行/农商行Ⅱ | `asset_c5d22ff9a8c1e5e83ebcf366b679c194` | 168 | 5.210s | 10 / 0 |
| 14 | `002948.SZ` | 青岛银行 | SZ | financial (bank) | 银行/城商行Ⅱ | `asset_cceda702f50b756232eb51654494c854` | 310 | 4.953s | 2 / 0 |
| 15 | `601066.SH` | 中信建投 | SH | financial (securities) | 非银金融/证券Ⅱ | `asset_80b8873a8ea0b29131c4d8f8c2fa5610` | 308 | 9.680s | 1 / 0 |
| 16 | `002939.SZ` | 长城证券 | SZ | financial (securities) | 非银金融/证券Ⅱ | `asset_e028eababead4dc0586359ee5e092e75` | 233 | 5.269s | 0 / 0 |
| 17 | `600635.SH` | 大众公用 | SH | multiple_businesses | 公用事业/燃气Ⅱ | `asset_d2f93334c5964336f57d93c6b118eef2` | 211 | 3.285s | 0 / 0 |
| 18 | `002314.SZ` | 南山控股 | SZ | multiple_businesses | 房地产/房地产开发 | `asset_01ed61667e3714894e032f9f62abd43f` | 202 | 6.337s | 0 / 0 |
| 19 | `002243.SZ` | 力合科创 | SZ | multiple_businesses | 社会服务/专业服务 | `asset_57edde8bbf170c6add005b5b5d86fe5f` | 224 | 6.008s | 0 / 0 |
| 20 | `603071.SH` | 物产环能 | SH | multiple_businesses | 公用事业/电力 | `asset_d2c7cdedacdd8444d99a670fb95c3452` | 211 | 3.319s | 0 / 0 |

### 2.2 有序候补清单（每类 ≥ 4 家，全部严格未见且 PDF SHA256 已验）

- `manufacturing`（4）：`600161.SH` 天坛生物、`000521.SZ` 长虹美菱、`600210.SH` 紫江企业、`920062.BJ` 科润智控
- `services`（4）：`920351.BJ` 华光源海、`000721.SZ` 西安饮食、`600323.SH` 瀚蓝环境、`000839.SZ` 国安股份
- `financial`（4）：`601963.SH` 重庆银行（银行）、`002958.SZ` 青农商行（银行）、`601136.SH` 首创证券（证券）、`601878.SH` 浙商证券（证券）
- `multiple_businesses`（5）：`600157.SH` 永泰能源（**已预生成 native 缓存**：208 页 / 3.299s / 0 OCR）、`000158.SZ` 常山北明（**已预生成 native 缓存**：216 页 / 3.746s / 0 OCR）、`600648.SH` 外高桥、`000883.SZ` 湖北能源、`000532.SZ` 华金资本

## 3. 交付 2：Native 缓存预处理与耗时基线

- 证据文件：`source/prepare_s2_native_cache.py`、`source/cache-index.json`（SHA256: `34fef7f206ffc9bc62b787241579bb01e5af8d13ed9ca63d255d1992dbd2702f`）
- 缓存存储路径：`/home/python/Quote/data/QuoteBak/company-profile-6hj-native/`（共 22 份 `.json.gz`，占 4.0 MB，0 处写入官方 `derived/` 目录）。
- **20 家主样本汇总解析基准（`pdfium_native`, `ocr_mode=none`）**：
  - 总页数：**4,277 页**（均值 213.8 页，最小 156 页，最大 310 页）；
  - 串行总耗时：**85.101 秒**（均值 **4.255s/家**，中位数 3.523s，最小 2.751s，最大 9.680s，吞吐 **50.26 页/秒**）；
  - OCR/诊断：`ocr_required_pages = 0`（22/22 全部零需 OCR 页），`parser_diagnostics = 0`，6 家存在少量封面/空白低文本页（1–10 页，属正常版面）。
  - S3/S4 吞吐参考：单家 PDF 本地解析仅需 ~4.3 秒，相比单家全链路 LLM 调用（分钟级）占比极低，不会成为并发 4 乃至更高并发的瓶颈。

## 4. 交付 3：20 份最新完整策略 v2 计划与并发 4 托管执行器

- 证据文件：
  - `engineering/prepare_s2_plans.py`（SHA256: `d78713dabacd002b8f2d7fa9efdef9a62b679c8d2b4fe9ed959c94b9a659edd0`）
  - `engineering/plans/<instrument_id>.planned.json`（20 份，全部 `authorization_status="planned"`, `approval_reference=""`）
  - `engineering/plans-index.json`（SHA256: `f17dc39e41690e5240d230dd9ab2c8658018a55b7dda0768fc6b4e970a38f453`）
  - `engineering/hosted_s2_runner.py`（SHA256: `7d66f512374bec797cf4cbcae45bab742544d50928f84af08484606cef1efdee`）
- 实时读取 `config/13_llm.json`（SHA256: `6d615109faa2ec6a0226e2062100d0dbdfa1b43b68128b2527160d1a3684e7d8`）：
  - `semantic_extraction` route_fingerprint：`071b70ff9d66daad2bc596512eb5cc12d4903d6b1880540d9533a743652f71d9`
  - `workpaper_review` route_fingerprint：`be576e9c85a9e5451cd787ce53d2961c01db33ba928e815b87b35390e6b4a69f`
- 全部 20 份计划显式配置：`schema_version=company_profile_task_plan.v2`、`action=run`、`knowledge_cutoff=2026-12-09`、`section_guide_version=company_profile_section_guide.2026-12-06.focused-review.v11`、`workpaper_review_policy=company_profile_workpaper_review.v19.focused-source-review`、`workpaper_semantic_boundary_policy=company_profile_semantic_boundary.v2`、`review_owner_binding_policy=unique_existing_fact_id_and_review_local_additions.v2`、`focused_review_shard_size=10`、`subject_scope_limits=true`、`source_gap_follow_up=true`、`high_output_compact_mode=true` 及卡内单公司硬预算。
- `hosted_s2_runner.py` 提供 `seal`、`inspect`、`start`（`--mode first-two|rest|all`、`--max-in-flight 4`、组预算 108,000s / 300M tokens / 700 物理 / 160 恢复、任 2 家非完整终态即停止派发并保留在途收尾、原子持久化 `status.json`），直接复用未修改的 `hosted_execution.py` 与唯一业务 owner `execute_configured_task`。

## 5. 交付 4：三项零模型工程就绪验证与静态检查

- 验证脚本与持久化证据：`engineering/verify_readiness.py` → `engineering/readiness-proof.json`（SHA256: `1ba0c5936e0876085dc0b5a4546aca968e87bd1505c433efac291d1869a893f9`）
- 执行命令与结果（均在 `quote_dev_env.sh` 下运行，socket audit hook 强制离线）：

| 验证项 | 命令 | 结果 | 关键实证 |
|---|---|---|---|
| 选样与严格去重 | `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python .../source/prepare_s2_sources.py` | **通过** | 20/20 主样本 + 17/17 候补历史命中 = 0，20/20 PDF SHA256 一致，network_attempts=[] |
| Native 缓存预处理 | `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python .../source/prepare_s2_native_cache.py` | **通过** | 22/22 `parsed`，0 OCR，20 家 4277 页耗时 85.101s，network_attempts=[] |
| 20 份 v2 计划生成 | `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python .../engineering/prepare_s2_plans.py` | **通过** | 20/20 typed round-trip + route snapshot 校验通过，0 authorized |
| 三项零模型就绪证明 | `bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python .../engineering/verify_readiness.py` | **全部通过**（278.243s） | 见下分项 |
| 静态与语法检查 | `ruff check --select F,E --ignore E501 .../workpaper-s2-prospective20-20261209/` + `python -m py_compile` | **通过（0 错误）** | 全部 5 个新 Python 文件 F/E 关键错误为 0 |

### 5.1 三项零模型证明摘要

1. **Proof 1（真实资产登记 → 封存 leaf → 原 TaskService → guard/回执/账本 → 最低 transport 捕获）**：
   - `seal` + `inspect` 验证全部 20 家计划、route fingerprint、native 缓存及 `asset_id` 绑定；
   - 对真实北交样本 `920069.BJ`（普昂医疗）与金融样本 `601128.SH`（常熟银行）：
     - 未授权 `planned` 文件在构建 `LlmClient` 前即被拒绝；
     - 实际捕获的 `select_profile_sections` 与 `extract_profile_workpaper` wire 请求均准确满足 `report_id == asset_id`、`section_guide_version = v11`、`workpaper_semantic_boundary_policy = company_profile_semantic_boundary.v2`、`SEMANTIC_BOUNDARY_INSTRUCTIONS` 生效、`semantic_boundary_wire_schema` 生效（`extract` schema 含 `never external industry-wide totals`），且绑定至 `execute_published_task` 的 `processing_identity` 精确携带 `workpaper_review_owner_binding_policy = unique_existing_fact_id_and_review_local_additions.v2` 与 `workpaper_source_follow_up = true`；
     - `send_guard` 通过、`_TaskReceiptTransport` 落盘 `001.json` / `002.json`、账本 `budget.json` 记录 `physical_requests=2`，0 实际外网/供应商请求。
2. **Proof 2（完整非空受控 `run` 端到端闭环 + 宏审新增条目 ID 碰撞）**：
   - 使用与 20 家未见样本无关的合成 PDF 走完原 `TaskService` 全部 12 次阶段调用：`['select', 'extract', 'shard', 'macro', 'repair', 'final'] * 2`（单 client、单 budget）；
   - 首读草稿预置 `review-add:M:macro-01`，宏审故意返回同目标 `finding_id="macro-01"` 的 `material_omission`；`owner-binding v2` 正确分配新编号 `review-add:M:macro-01:local-6dd24684822d9496`，完整保留原 `review-add:M:macro-01`，并通过修订与自身终核；
   - `source_gap_follow_up` 触发 1 次核心补读 `enrich`（子读取 `workpaper_source_follow_up=False` 不递归），原 `ResearchWriter` 落盘，原 `CompanyProfileReadService` 的 `query == export`、`annual_profiles.json == research_profile == fresh_reader` 四读完全一致，5 条有效事实（含原碰撞事实、`:local-` 新增事实及补读变现事实）及可选补充缺口完整可见。
3. **Proof 3（托管并发 4 与止损边界验证）**：
   - Scenario A：`first-two` 先跑前 2 家进入 `awaiting_rest_after_first_two` → `rest` 复用同一 `group-start.json` 组时钟（不重置）以实测 `peak_in_flight=4` 跑完余 18 家达 20/20 完成（含 `completed_with_open_findings` 正确记为完整终态）；
   - Scenario B：`max_in_flight=4` 并发下出现第 2 家非完整终态时，立即触发 `stop_reason = two_incomplete_chains_core_upper_bound_below_95`，停止派发剩余 16 家未启动公司，已发 2 家在途正常收尾，原子持久化 `status.json` 与 `group-terminal.json`；
   - Scenario C：`first-two` 若含失败，`--mode rest` 被硬拒绝。

## 6. 保护基线、清理记录与待 A 审核事项

- **绝对保护基线核对**：
  - `/home/python/Quote/data/research/company_profile_research_v1_20261123`：仍为 **649 文件 / 139 家**，未触碰；
  - `/home/python/Quote/config/13_llm.json`：SHA256 `6d615109faa2ec6a0226e2062100d0dbdfa1b43b68128b2527160d1a3684e7d8`，未触碰；
  - 既有未提交改动（dirty files）：全部原样保留，未修改、未还原、未执行 `git commit` 或 `git push`。
- **开发产物先清后做与收尾清理**：
  - 任务开始前盘点 `/home/python/Quote/data/QuoteBak/`：无既有 `company-profile-6*` 目录；历史未知归属目录全部原样保留未盲删；
  - 本轮测试产生的全部临时目录 `/home/python/Quote/data/QuoteBak/company-profile-6hj-b-*`（4 个 `ctrl-*` 与 1 个 `plan-logs`，共释放 40 KB）及 mock host 目录已全部清理；
  - **唯一保留的 QuoteBak 产物**：`/home/python/Quote/data/QuoteBak/company-profile-6hj-native/`（22 份新生成 native `.json.gz`，共 4.0 MB），供 6.HJ3/6.HJ4 封存复用，待 6.HJ5 结项后清理。
- **下一步（交由 A 执行 6.HJ3）**：
  1. 独立复核 20 家未见资格及 `multiple_businesses` 4 家（`600635.SH`、`002314.SZ`、`002243.SZ`、`603071.SH`）的多板块原文属性（如需替换已备好 `600157.SH`、`000158.SZ` 含现成 native 缓存及另 3 家候补）；
  2. 独立阅读 20 份年报冻结 60 项核心参考至 `reference-freeze.json`；
  3. 审核通过后进入 6.HJ4：通过 `hosted_s2_runner.py seal` → `inspect` → 写入 `approval.json` → 获准联网环境 `start --mode first-two --max-in-flight 4` 验收前 2 家后再 `start --mode rest --max-in-flight 4`。
