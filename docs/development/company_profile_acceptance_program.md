# 公司画像分阶段验收计划

2027-01-01 **[Phase 2 年度滚动更新 Milestone 4 多场景真实盲测验收完成（CONDITIONAL PASS：质量/防僵尸/PIT/S4/S5 全达标，I1 降本调优后置）](company_profile_m4_blind_eval_20270101/result.md)**：在隔离目录 `/home/python/Quote/data/research/company_profile_m4_blind_eval_20270101`（生产主语料及 `company_profile_read_index.sqlite3` 6,823,936 字节指纹 100% 未触碰、`company_profile_annual_batch_sync` 持续 `manual_only=true`）基于冻结清单（方案 A：26 槽位 / 25 唯一标的，含 20 家 FY2024→FY2025 真实双年 + S4 修订 + S5a/b 对照）与 106 家双年 0-LLM 分诊基线（`I1=75 / F1=26 / F2=5`，真实 S3 重组误判率 **`0.00%`**）完成全流程真实盲测。20/20 双年实跑结果：首遍自动可用 **`19/20 (95.00% ≥ 90%)`**、核心三问宏召回 **`58/60 (96.67% ≥ 95%)`**、物理 PDF 原文引文锚定 **`901/901 (100.00%)`**（786 事实、`0 withheld`、`0 pending`、`0 僵尸事实`）；S3 三家重组股（`601211.SH`、`601456.SH`、`600173.SH`）旧体制事实 100% 归入 `regime_superseded`（58 条）且 `unmentioned_disappearance=0 / omission_detected=0`；S1 八家与生产基线营收逐分一致（其中 `603167.SH`、`920039.BJ` 触发抽取前真实 `I1→F1` 升级，3 家命中 `local:i1_navigation_reuse` token `-13.1%`，全量 8 家因严格执行决策 #2 质量优先基线未缩减源核分片，token `+10.1%`，25%–40% 降本调优延至后续独立实验）；唯一首遍不可用样本 `600215.SH`（通道回落 `zai:glm-5.3-flash`）被跨期对账器以 `omission_detected=23` 即时拦截；S5 覆盖全部 4 类审计意见与退市冻结及 S5a/b 逾期 32 天 0-LLM 投影；PIT `as_of=2025-12-31` 0 未来泄露，温读单股 `42.7–58.6ms`、`/history` `15.5–17.8ms`、`/diff` `4.0–16.6ms`。全周期累计消耗 **`540/900` 物理请求（60.0%）、`27,842,131/60,000,000` 保守 token（46.4%）、`0` 恢复、费用 `unknown`**。实测发现并完成 Wave 1/2 及实测后两项精准收口（北交所审计意见未勾选框 `□` 过滤、`Mode R1` `partial_reanchored_evidence` + `prior_pages` 透传），全量架构门禁与 M1/M2/M3 回归全绿；后续进入 Milestone 5（Telegram 批跑扩展参数、同公司多财年串行编排、运维手册与文档同步）。

2026-12-28 **[Phase 1 全市场 2025 年报自动化公司画像（S4）100% 交付收口与归档](company_profile_phase1_summary.md)**：经 Telegram `/run company_profile_annual_batch_sync` 全市场分波与四项通用工程收口——（1）GPU 优先扫描版 PDF OCR 探测与补全（`pdfium_paddleocr_gpu` 覆盖纯零及近零原生文本扫描年报，如 `300773.SZ`、`000420.SZ`）；（2）衍生 SQLite WAL 只读索引 `company_profile_read_index.sqlite3`（`reads.py` 写入即同步、目录过滤/分页与 O(1) 单股/批量读，启动 `skip_existing` 降至 ~200ms）；（3）超长年报排版空格膨胀拦截、多列纯数值财务表行过滤与超长目录叶子裁剪（`workpaper_sections.py`/`workpaper_llm.py`，6/6 补跑通过）；（4）源核单分片 `limit_metrics`/`limit_subject_scope` 缺载荷自动 1 次重试（`workpaper_review.py`，3/3 补跑通过）——最终达成 2025 有效 A 股年报 **`5,275 / 5,275`（`100.00%`，`0` 缺漏）** 精确 `source_sha256` 匹配与 `review_status=completed` 覆盖。主语料库 `/home/python/Quote/data/research/company_profile_research_v1_20261123` 共沉淀 **5,278 家**已审公司、**12,070 份** V3 JSON、**206,560 条**主事实与 **234,453 项**指标（`v5` 可计算非空率 **98.26%**）。原实施 change `restore-company-profile-llm-led-generalization`、`index-company-profile-research-reads` 及其余 5 项公司画像 change 已同步规范进 `openspec/specs/` 并归档至 `openspec/changes/archive/2026-12-28-*/`；下方所有历史 S1–S3 与各轮冻结成绩、补救记录与旧链接保持原貌不追溯修改（历史 `openspec/changes/restore-company-profile-llm-led-generalization/...` 路径现位于 `openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/...`）。后续 Phase 2（跨年度年报滚动增量更新）将另立独立 OpenSpec change。

2026-12-10 **[6.HM S4 全市场前置收口与 Telegram 批量任务集成完成（PASS 6.HM，0 联网调用）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s4-preflight-telegram-batch-20261210/result.md)**：完成 S4 前置三项工程收口——（1）`research/business_profile_pdf_artifacts.py` 精准识别纯零原生文本扫描版 PDF（实测 `300773.SZ` 0/209 页返回 `status="ocr_required"`、`recovery_state="document_ocr_required"`、`document_zero_native_text=True`、有界探索页 `1..40`，正常文本 PDF 100% 不变）；（2）`research/company_profile/workpaper_llm.py` 仅在显式 `v5` 提示补充银行合并/母公司口径与融资租赁/分期付款销售切片约束（`v1..v4` 零影响）；（3）新建单一权威全市场批量应用服务 `research/company_profile/batch_service.py`（只读发现、轻量结构化幂等跳过、本地有界 `pdfium_native` `workers=4` + 可选 `pdfium_paddleocr_cpu` 预解析、公司级并发默认 `16` [钳位 `1..20`] + 5s 错峰、直接委托 `task_entry.execute_configured_task`、单家成功后自动清理临时 `comp_dir` 防 15–40GB 堆积、原子 `batch_progress.json`、`INFO` 结构化日志、每 30 分钟/50 家 Telegram 进度推送、连续失败熔断、`/status` 与 `/stop` 断点续跑）并在 `config/05_scheduler.json`（`enabled=true, manual_only=true`，无 `trigger`，绝不自动调度）、`scheduler/tasks.py`、`utils/task_manager/*`、`docs/telegram_task_manager.md` 完成薄接入。Ruff 0 错、`64 passed`（含 13 项 6.HM 单测与 PDF/v5/job_config 回归）；现网真实 DB + 研究库离线 `dry_run=true` 仅 `8.90s`（0 LLM 调用），实测识别 2025 有效候选 **5,277 家**、幂等跳过已有 **139 家**、待处理 **5,138 家**，输出目录对齐 `/home/python/Quote/data/research/company_profile_research_v1_20261123`；主 139/649、`13_llm.json`、旧成绩与既有 dirty 未触碰，`QuoteBak` 0 残留；待用户在 Telegram 重启服务后手动按需触发 `/run company_profile_annual_batch_sync`。

2026-12-10 **[6.HL S3 固定 100 家全新未见新股同版本自动化验收正式通过（PASS S3）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s3-prospective100-20261209/result.md)**：完成固定 100 家严格未见 2025 年报（制造 30 / 服务 30 / 金融 20 [6 银 + 8 券 + 6 多元金融，0 未见纯保险明示] / 综合多业务 20；沪 44 / 深 42 / 北 14；30 个申万一级行业；0 重叠；运行前以预冻候补 `000415.SZ` 替换 0/209 原生文本的 `300773.SZ`）同版 `540b63a5`（`v5` 指标保真、`v11`/`v19`、`semantic_boundary.v2`、`owner-binding v2`）盲测验收。本地 `pdfium_native` `workers=4` 预解析 23,102 页仅 139.2 秒（165.69 页/秒）；Wave 1 门禁 8/8（并发 8）零恢复通过后以并发 10 续跑余 92 家（期间外部调度器 `hosted_batch_runner.py` 1 行 `annual_report_correction` 守卫误判触发中断并单独修正，300/300 业务文件零漂移、9 次中断 40 请求/247 万保守 token 原件留存并计入总账），合并活跃墙钟 5.10 小时（续跑 32 家稳态 **21.91 家/小时**，单公司 P50 25.3 分 / P90 38.6 分），**100/100 `query_export_fresh_equal=True`、0 recoveries、`v5` 可计算非 null 覆盖 4,928/5,034（97.89%）**；离线及实跑均验证停止/续跑不重发与同版本重复写入 0 重复。A 角 4 路并行对照原 PDF 独立核查 4,395 条唯一事实（2,618 核心全查 + 1,777 冻结种子补充抽审）：**首遍完全自动可用 93/100（93.0% ≥90%，四层制造 93.3%/服务 93.3%/金融 85.0%/综合 100.0% 均 ≥80%）、首遍核心宏观召回 293/300（97.67% ≥95%，四层及三视图均 ≥95%）、首遍已审准确率 4,387/4,395（99.82% ≥99%）**；按 §6.1 对 4 家（≤10 上限）执行同版 1 次有界自动重试（0 手写答案）后 **4/4 独立核验通过，补救后可用 97/100（≥95%）、核心 300/300（100%）、准确率 4,376/4,382（99.86%），其余 3 家（`000528.SZ`/`601077.SH`/`600908.SH`）共 6 条主体/口径底线错全部通过 `UseReview` 屏蔽限用，已知底线错误外放 0 条**。总账（含 9 次中断与 4 家补救）1,355 物理请求、51,416,022 保守 token（实报 47,240,184）、0 recoveries、费用 `unknown`。445 份原始证据唯一归档（8.98 MB）并清理 `QuoteBak` 释放 837.12 MB，主 139/649、`13_llm.json`、旧成绩与既有 dirty 未触碰；生产继续保持 `not_authorized`，待用户拍板 S4 全市场授权、主库研究发布及 S4 前置轻量收口（纯零文本 PDF 识别与银行口径提示微调）。

2026-12-09 **[6.HK S3 前置定向优化与并发寻优验证通过（PASS 6.HK）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/result.md)**：针对 `6.HJ`（S2）暴露的三项工程问题完成显式 `v5` 指标保真与提示规范化（`EXACT_DECIMAL_METRIC_FORMAT_POLICY`，100% 兼容 `v1..v4`）、6 列比较期财务摘要表跨行折行识别、本地 `pdfium_native` `workers=1/2/4/8` 压测（推荐 `workers=4`：28.31s / 151.07 页/秒 / 3.08x，100 份约 2.4 分钟）及可复用 S3 托管批量执行器 `hosted_batch_runner.py`（并发 1–12、5s 错峰启动、12-mock 并发 10 通过）。178 项源核/单测与 60 项 `6h*` 回归全通过；5 家 S2 归档回执离线回放非 null 率 0.0%→98.19%。A 角在隔离目录对 4 家诊断样本（`000425.SZ`/`000400.SZ`/`920069.BJ`/`002939.SZ`）完成 `v5` 联网复验：**4/4 成功、0 失败、0 recoveries、4/4 `query=fresh`，可计算非 null 指标由 0/121（0.0%）跃升至 248/248（100.0%），`000425.SZ` 86/86 完整落盘、`000400.SZ` 地区指标误标归零、0 基准错**（53 物理请求、1,907,610 保守 token、2,652.9s、费用 `unknown`）。S2 历史成绩、主 139/649、`13_llm.json` 及生产 `not_authorized` 均保持不动；下一步进入 **`6.HL`（S3 100 家全新未见新股验收，首波 8 家并发 8 gate → 余 92 家并发 8–10）**。

2026-12-09 **[6.HJ S2 固定 20 家未见同版完整自动验收正式通过（PASS S2）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-prospective20-20261209/result.md)**：原开发团队已停手，由新 A/B 团队在用户统一授权下（例行冻结/发卡/B 实施由 A 推进、阶段成果汇报，生产保持 `not_authorized`，旧成绩及主 139/649 保持不改）完成固定 20 家全新未见 2025 年报同版前瞻盲测（`seal_sha256=4b5916d2...`，制造 6 / 服务 6 / 金融 4 [2 银 + 2 券] / 多业务 4，沪 9 / 深 9 / 北 2，16 行业，0 重叠）。工程运行 **20/20 `success=True`、0 失败、0 recoveries、20/20 `query_export_fresh_equal=True`**，并发 4 累计 10,167.09 秒（2.82 小时，7.08 家/小时），247 物理请求（35.3% 预算）、9,174,291 保守 token（3.06% 预算，provider 实报 9,059,154 含 3,010,752 reasoning / 243,840 cached）、费用 `unknown`；本地 `pdfium_native` 20 份 4,277 页解析仅 85.10 秒（4.25 秒/家，0 OCR，<1% 总耗时）。A 角独立对照原 PDF 全核 904/904 可见事实与 979 指标：**首遍完全自动可用 19/20（95.0%，0 补救即超 ≥18 首遍与 ≥19 补救后门槛）、核心宏观召回 59/60（98.33%，≥95%）、主口径审核准确率 903/904（99.89%，核心 501/502=99.80%，补充全核 402/402=100%，冻结种子抽样 365/365=100%，最严保守口径 899/904=99.45%，指标级 975/979=99.59%，均 ≥99%）、基准错误放行 0 条**。唯一不可用样本 `000425.SZ` 因 `raw_value` 拼接表头单位“元”触发字面严格隔离致 22 数值事实全被隔离（0 事实错，C2 判缺）；唯一结构错为 `000400.SZ sm-4` 地区指标 `subject_scope=consolidated_group`（已限用且 `value=NULL`）；另有 244/979（24.9%）可见指标为 `value=NULL` 原文保留。371 项原件证据已唯一归档（8.29 MB）并清 `QuoteBak` 临时运行物。S2 正式达标，**下一阶段**：先执行 S3 前置优化卡（修 `raw_value` 单位拼接误隔离、提升 `value` 可计算覆盖、强制地区切片指标 `unclear`、并将公司级并发由 4 调优至 8–12 与本地 PDF 有限进程池解耦），再启动 **S3（100 家全新未见新股）** 验收；生产仍为 `not_authorized`。

2026-12-08 [6.HI四份限定真实验证结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-semantic-policy-four-validation-20261208/result.md)：4旧问题均被新模型实际处理、12/12正确含义保留，两补读21条/32raw指标取得实质收入解释，符合本卡有限实效判据；非新99/95或未见S2。原链3完整、保隆1因新增omission ID撞旧不同事实而incomplete，原失败/8calls保留；终态后仅显式owner-binding V2冷修及8直接兼容case，0新模型/补窗。23物理/0恢复/613050已报及保守账/1483.455业务秒、费用unknown，4稿15读次187当前内容隔离交；主139649/旧分不动。99新原件＋316父档引用一套可恢复，约39.3MB本人制品已清，不自动再跑四股/20/100、主API或生产。

2026-12-08 [6.HH共性语义修正与实际研究API交付完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-semantic-boundary-api-delivery-20261208/result.md)：新显式semantic_boundary.v2将公司/外部行业、所选/全文边界及互补补读接原全部阶段，实际schema同步、旧默认载荷/哈希保持；15定向case分别通过，0新模型，未宣称语义成绩提高。HG20安全稿48读次/854当前内容经原writer追加，主139家649文件、原119投影/601字节不变；实际LAN20详情/批量全200且完整等于安全稿、目录139，无重启/共享配置/自动生产。缺项/局部UseReview及HG355/359、31/33旧分保持，不以发布当正式验收通过；无需再跑本组，后继真实语义验证须新有限合同。

2026-12-08 [6.HG十一份限定研究补交完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-original-eleven-research-delivery-20261208/result.md)：中储真实选章/江苏原稿接续及原9新run全部完整，十二host正常终止，0未派/停因；旧HE安全9复用，20份854当前对象、48读次已隔离交JSON/人读/API加载准备，原query/export/fresh/annual一致，主119601不写。A实审本11的428/450当前对象，去重359束355完整支持、2未确证/2行业统计主体标签错误＝98.89%；原完整参考31/33，江苏/天健C3部分仍有基本赚钱描述，缺项可交、不追尾窗。第一创业两条全报告否定限用、保隆两行业统计及9指标限用，原自动原分保持；不以A保护改判自动99%或旧S2。新126物理/4恢复、4363328已报＋242154未知预留＝4605482账、8848.141业务秒、费用unknown，旧3物理/135405单列排除。345新增原件＋301父档继承一套hash可恢复，供应链/普通补充可缺；原95/99/18/19、HE99.70%失败、shared13不改，不自动新20/100/主API或生产。

2026-12-08 [6.HE已执行并评估，固定20未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-conditional-cohort-execution-20261208/result.md)：9完整/江苏1待核/中储1无稿/9按原条款未派，全部host正常终止。两必要链失败使最好54/60低95%而停派，实际完整核心27/60；非LLM在已读内容上仅45%正确。A独核405当前对象404支持，去重333/334＝99.70%（制造98/99、服务193/193、金融仅上海42/42、多板块未评），历史错不混摊。开发科技1年末子公司语义错误仅在隔离研究副本用既有UseReview保护，原错计分；两技术因是唯一补零ID误拒及正确初读quote因复核重建异文误拒，高阶江苏0调用。113物理/4072481有效及保守账/1恢复/8704.850业务秒、费用unknown。9完整与1待核稿隔离交付，不写主119601；HF仅前瞻离线消费修复，不解封HE/追改HC或新未见S2，不自动100/共享配置或生产。

2026-12-08 [6.HD真实入口零模型确认与条件交付准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-real-leaf-confirmation-20261208/result.md)：皇马/泰凯英真实登记→封存leaf→原TaskService→原guard/回执/账本→最低transport各捕获一次，资产report_id与源hash正确，模型HTTP/响应/可读画像均0。原harness将pending checkpoint误算画像且主线程观察漏worker，两次原false摘要保留；A用封存原reader及实际request/ledger独核通过，前瞻修正测试判定、不重跑。原HC失败/277901未知预留保持，本测试预留另列非实测用量。原薄派发新增同名单先2、实际完整三读/预算及A当前稿源核绑定放行后再18，组clock累计、旧ordinary兼容；新付费仍待具体批准，不称新未见S2/通过95或99、不自动100/主119601加载或生产。供应链及普通补充仍可缺。

2026-12-08 [6.HC实际首发已止损未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/execution-result.md)：批准后首2在本地ReportIdentity检查误拒，公告号被当预期report_id而原业务登记asset ID，18未派/0画像。约57.148秒内按scope封发送停组，非LLM/供应商超时；supplier HTTP0、原2budgetfailed277901未知预留保持，不称已付模型token或清零新授权。固定20/60不缩、完整核心0/60/最好54/60不足95%；无断言准确率不可评，18未派不当模型错。A入口组合预检缺口归本卡执行适配，工作区只做前瞻ID及无稿失败摘要修复，3直接case/12旧边界/独审/strict通过，旧冻结/失败不热改。368必要原件一套后清本人根，主119601/shared13/GZ/HB不变；本卡结束不自动续18/新20/100或生产，具体下一验证须有实际改进和有限新授权，不再只改卡名试跑。

2026-12-08 [6.HC重新规划固定20准备完成、真实0/20](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/result.md)：用户同意原17确未派＋按预冻后备保隆/思源/精创新3一次同版全流程验收交付，6/6/4/4、沪8深9北3、13行业；20PDF/native有效、17参考复用＋A新3PDF独读，20/60及95参考源页已冻，不送模型。旧GZ/HB失败/原次数及未知费用不重释，金融2银行2证券无保险须明确限定；首发18/20、最终19/20、95/99/底线/抽审与有限退出不降。原普通run12mock实际host及11+1有限派发边界/302封存动态依赖/20planned证明工程就绪，非语义成绩。首发提案每股18k秒15M35物理含8恢复每逻辑1/2700逻辑，组180600秒300M700物理160恢复最多2在途，有价10/200元、无价总unknown，具体批准前不发送；后继新增付费额度0，不自动下一20/21st/100/主119601加载或生产。

2026-12-07 [6.HB两真实后段已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/execution-result.md)：京新1final/新坐标余5，12原成功阶段0重发、两host正常退出，6物理/238247已报及保守账/0恢复/1050.48业务秒，费用unknown。25唯一采纳修订全独核、3拒绝及主体/指标/来源限制保持，两基础三问各3/3有据；未全审原104对象，不称总体99%或GZ原首发/S2通过。单轮及合并API投影各自query/export/fresh相等，336原件一套；旧27物理/1261526含380298未知不冲销，累计33物理/1499773账。本卡结束清本人运行/封存副本，主119601/shared13及原95/99/18/19不变；原17未派仅可另提一次有限研究计划，不自动新20/100/主库发布/生产。

2026-12-07 [6.HB保存后段与有限托管工程已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/result.md)：原无quality_review接续会重发成功分片，已在原owner显式新saved-wire策略校验原wire/源/hash/账本并复用京新8/新坐标4阶段；只余1/5逻辑，不重抽。26专项/50兼容及实际host两稿受控三读通过，首host相对config cwd故障有据修正保失败；300文件/双计划封存离线装载，真实0调用，非语义达标或原GZ改判。拟一次两股5M/12物理/6恢复/18000绝对组秒、每逻辑最多1恢复/2700秒，个股3300/14100及有价各10元/无价unknown，具体新批准仍待；旧27物理/1261526及380298未知不冲销，主119601/shared13/95/99/18/19保持，不自动17未派/新20/100或生产。

2026-12-07 [6.HA零模型进程验证结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-execution-lifecycle-validation-20261207/result.md)：两短例及1875.000秒原非TTY主例通过，未复现GZ143；本线程另有4475秒正常反例，不能认定固定30分钟上限。原工具确记1803.371秒/143，但历史发送者和有效终止策略仍未知，已核画像/网关路径无1800秒主动TERM。执行工具/托管侧补原取消/回收/timeout记录，A负责长任务入口设计；可选现金流消费损失与源生毛利率歧义分别归画像/源解释，不误交网关语义修补。0新供应商调用，不改原GZ失败、95/99/18/19、主119601或共享13；一次31分钟正常不等于18k/整组托管已证，不自动付费恢复、新20/100或生产。

2026-12-07 [6.GZ一次真实验收止损结束，未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/result.md)：固定20仅3启动，航天1完整/京新终核及新坐标分片2因发送进程SIGTERM143中断/17未派；两必要链不完整使核心最优上限54/60=90%不足95%，按原卡停止，不续窗/换样。实际完整自动核心3/60=5%；唯一完整股全核40事实56指标、35经济束34支持/0已证经济错/1未确证=97.14%单股诊断，3毛利率变动口径独立限用，不以排除未知报100%或推20准确率。27物理/0恢复、881228已报+380298未知预留=1261526账本，费用unknown；停止时点仅1790.170—1881.846秒观测区间。原始任务/缺失返回不造补，三稿/缺失读取一致，主119601/shared13/旧分保持。本次已明确失败，不追400补充或再跑20；先解决长任务托管生存证明，再另裁后段/未派接续，不自动100/主库发布/生产。

2026-12-07 [6.GZ前瞻准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-v19-prospective20-card.md)只冻结下一固定20的资格/来源/60核心与原入口资源，不是新通过成绩。保原95%/99%/18/19和全部历史失败，初选中青旅已用/博彦未知已按候补排除；源准备未派的深圳能源/天健按既有GU未启动先例由A核资格，不伪称人类新澄清。金融仅2银行2证券，无未见保险，原含保险范围未满足，须具体前瞻批准明确限制；当前真实调用0、正式已运行0/20，不启动100/全市场或生产。

2026-12-07 [6.GY六原稿v19真实源核完成、有限实效通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v19-source-review-validation-20261207/result.md)：用户批准后冻结独占app/源/预算，各一次六完整链；四明确错4/4有据处理、四未确证4/4收窄、24/24正确核心含义保留，达到原3/4、3/4、23/24门槛。51候选45真final采纳逐项独核、6拒绝及1直接隔离另判，枚举过限/引文上下文损失不冒称经济纠错。实际56物理/11恢复/1917038已报告及保守账/4470.947业务秒、费用unknown；有效源核均Grok high，11 Sol503，缓存/推理与新旧记账政策分列，不声称节费。仅已见六稿审核策略实效，不是全稿99%或未见验收；GX旧失败/98.05%/主119601与共享13保持，不自动新20/100/生产。

2026-12-06 [6.GX六份执行与评估完成、实效未过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-effect-and-stage-decision-20261206/result.md)：用户明确批准后原六稿各一次源核，六链合法完成；四明确错误2/4有据处理、四未确证0/4收窄，未达预冻3/4和3/4，24/24对照核心含义保留且两处原参考局部不完美明示。19候选18真实终核采纳并独审有据，1拒绝不算新内容；不据此称总体99%或改旧98.05%。24物理/2632631保守账/6恢复/约35分54秒、费用unknown；503恢复和operator合法状态误判的原暂停均保留，只续四未用名额、原clock/budget/app保持。主119/601不写，六实际三读一致；结束本审核指令验证方向，不再换样/第三审/自动新20/100或生产。

2026-12-06 [6.GW研究API交付全部收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-api-and-model-limits-20261206/result.md)：20安全稿46读次原writer追加，研究119/601，原99/555保持。用户重启后actual20详情/批量完整相等，芒果原3补读恢复；四未确证限用、原17完整/3待核和其他限制保持。601文件全部匹配批准哈希，0新模型/费用或重复写入，原98.0488%及旧失败不改。旧重载前差异/权限失败保留，后继回执a-live-api-after-restart.json通过；本卡交付完成不等于正式自动95/99/18/19通过，不自动新20/100/生产。模型能力边界仍按产品§3.2.6及本计划§4.4。

2026-12-06 [6.GV研究交付收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/result.md)：锦华/铁龙两后段完成、7新增修订独审有据；原13新处理10完整/3待核，合并前五安全稿共20可读，非同版20未见通过。13当前591记录全查，完整10家410唯一对象402支持/4错/4未确证，保守98.0488%距99%0.9512个百分点；三待核143对象140支持/3未确证分列不升自动。完整自动核心诊断29/39，白云重要非航机制缺口等仍明示；可选供应链/次要补充不拒整份。v10恢复遗漏及晚停缺陷本卡有据修正后，只用同一HTTP窗口未用5名额、原时钟/预算不变，5/5完成；原三失败/旧GU分不改。75物理/4108077账/5恢复/约3小时41分、费用unknown；原UseReview局部限4条确定结论和1指标，query/export/fresh/批量及20详情相等。主99/555及LAN保持，无新20/100/生产；清理/保护及隔离Git见结果。

2026-12-05 [6.GU按预设止损完成评估，正式未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution-result.md)：固定20实际7启动/5完整/2失败/13未派，失败及未派仍占分母，完整自动核心15/60=25%；即使余13全成功，上限54/60=90%仍不足95%。五完整链当前229记录独立核原文并经济去重后196对象，194支持/1错/1不确定，保守源确认98.9796%低于99%；194/195=99.4872%只作排除不确定后的诊断，不替正式分母。核心/风险全核、实际补充75全查；余15家公司完整自动层未评，不称全20准确率。原自动正式可用3/20，局部独立保护后研究可用4/20、非自动补救达标；两失败稿仍限用。原48物理/2305757账/0恢复/unknown和错误保留，主99/555保持。组后已离线修唯一ID归owner的通用消费断点，41相关验证及永久fixture11复验成立，0新模型；不回算成绩，不自动新组/13家续跑/100或生产。

2026-12-05 [6.GU固定20完整准备完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/result.md)：20正式源/未见资格、20独立参考60三问及全部native缓存已冻，GS未派15与5新同源合组6/6/4/4、沪10深8北2，金融2银行2证券。原HTTP实际20计划/空库/GET200及受控完整链、2700逻辑/约900审核物理、三读一致成立；0新真实模型/运行，质量未评。95%/99%/18首发/19最终及原分层/补救/底线不降，GT引用风险单列，不再追旧两股细项。源码/config及私有运行seal已备，新20整组外呼授权及获准同进程环境预检仍待，不自动100/生产；旧99/555/GS/GT/dirty保持，必要证据一套与本人清理见结果。

2026-12-05 [6.GT评估与研究交付结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-two-report-20261204/result.md)：两GS失败样本均完整JSON，0截断；初始完整链1/2，银行经通用单位/null修复零重抽恢复并在原期限/累计预算内源审，研究交付2/2、核心6/6。自动层严格引用支持100/102=98.04%未达99%观察目标，原文语义均可证但2处自身引用欠完整；A局部源参考不回算自动达标。当前研究111可见/100唯一对象有源支持，bank85个null指标不计可计算。15真实物理/752335保守账/0恢复/unknown；53不同相关+A5检查、读/导出/fresh/原HTTP一致，主99/555及GS旧分保持。实际未触发4+4/重选、未命中官方备用/未探明各源最大cap均明示；不因小样本限用阻断研究使用，也不当正式新20或生产通过。下一固定新20须其前瞻冻结/有限授权，旧两份不再循环付费追细项。

2026-12-04 [6.GS固定20已运行并明确未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed20-live-source-follow-up-20261203/result.md)：全部20独立参考/60核心、正式源/cache、源码/两池先冻；5启动/3画像/2抽取length无稿，15止损未启且不剔分母，固定核心9/60=15%、可用3/20。确认两无稿时最优核心上限已90%<95%，足以结束本批；当前3股去重117对象在声明限用下有源支持，仅限已审，不把null当确定值或推全20准确率。26物理/978643保守账/1恢复/3126.144串行秒/unknown。0调用共因修复让新身份经最小JSON对象触发既有有界恢复，本地指标保真和旧身份不改；14直接+A2 v24挑战及读/导出/fresh/原API一致通过，新真实恢复效果未测。旧失败/主99/555及S3/生产保持，不追加本批或靠换样制造通过。

2026-12-03 [6.GR工程/候选规划完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-http-run-and-fixed-acceptance-20261203/result.md)：两不同报告真实HTTP/原owner替换传输4直接＋3兼容通过，普通v2 run可共用公司预算做一次源审问题补读，实际模型数仍0。固定20正式PDF/hash及所查业务未见资格已核，6/6/4/4、沪10深8北2，金融2银行2证券，不冒称保险覆盖；独立核心参考0/20与解析/最终执行冻结尚待。新前瞻合同明确一次模型问题补读纳入完整自动层、原95%/99%/18/19及raw数字全审不降，null/未审不计正确；历史分及主555不改，未开始正式20/100或启生产。

2026-12-03 [6.GQ本例闭环已跑通](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-draft-review-follow-up-20261203/result.md)：原owner0调用入待核51/67，源审提出3问题后一次原enrich完成2resolved/1partial；当前63可见内容/125原文指标、三问均有实质解释，原查询/导出/fresh/隔离API200一致。0发送策略错配先修、原失败保留并扣首次绝对截止；实际8逻辑/11物理/3恢复、804740账＝394310已知＋410430未知预留、后段1846.320秒、费用unknown，原GPusage不重充。A核13新增/9首批修订，不推全63/125准确率；value全null，不能宣称可计算覆盖/99%或新正式组通过。主99/555/旧分保持，无追加本卡窗口、新20/100/生产。

2026-12-03 [6.GP评估结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-gap-follow-up-20261203/result.md)：84整合验证证明显式新模式首稿/一次补读/共同预算及内容绑定缺项表达；G唯一真实入口319.893秒、2物理、94645已报告tokens、0恢复、unknown费用，完整响应因合法省略默认facts被消费端拒绝，0源审/补读，不计真实新闭环或正式通过。同卡最小修复和41回归成立，原响应本地恢复待核51/67、C1/C2充分/C3部分，仅诊断而不算自动核心或99%。原失败、主99/555及95%/99%不改；本卡不追加，后续只复用保存响应接源审，不自动新20/100/生产。

2026-12-03 6.GO评估已结束、正式质量未过：[结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-reading-and-review-20261203/result.md)。两新H/G可见三问4/6充分、2部分；完整自动H成立/G修订不完整，按原规则仅2/6充分，M仅旧稿源审接续单列。三个Grok初核396/563/772秒均获正文，不作为整链或99%证明。G修订3次不完整流后6物理小档耗尽，后备源0实际发送；原同进程锁与0发送接线失败保留，程序start9/marker前拒1同逻辑阶段分列。总11物理/899961账＝492444报告＋407517未知预留/unknown费用，主99/5550写；H65内容71指标、G52/62以独立限用研究包交付，缺项可读。旧分/95%/99%及新20/100/生产权限不改，不继续凑审计或借余额。

2026-12-03 [6.GO](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-core-reading-and-review-card.md)接续用户对新版审核模型和核心质量收口的实施授权：只H/G各一次v9首读+源审、M原待核稿一次源审，最多5阶段/500万账/30物理/15恢复/18000组墙钟，阶段6000秒/100万/6物理/3恢复、逻辑2700，有价组25元/无价unknown。先保存材料有据修正和直接验证、再冻结真实运行，0旧额度迁移、不回算旧分或自动正式20/100/生产，原95%/99%及供应链可选保持。

2026-12-02 6.GN已全部收口：用户重启后新窗口GET/原任务status-result/目录/详情/批量/缺项计划均200；目录99、完整读取投影及555文件/配置/策略/账本与前置一致，旧v1窗口余0、0在途。见[结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-live-research-status-20261202/result.md)及实际回执（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-live-research-status-20261202/after.json，仓库未收录）。沿用16同版用例，本次0模型/新任务/费用；部署完成不改变正式质量未通过结论，不把支持v8当新额度或新准确率。

2026-12-02 [6.GN](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-live-research-status-card.md)仅收口普通研究服务的窗口可见性和代码加载，真实处理/模型/付费/新任务预算0；已安装旧策略及99/555保护，新GET与实际读取核验不算95%/99%或规模验收。GM已结束，不借其额度接续。

2026-12-02 6.GM普通入口有限观察到数结束：[结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/result.md)。6HTTP任务5完成/电影复核失败，3稿可读、2条模型源审链；原9条件可见6充分/3部分，失败链不晋升后自动4/9，正式未过已明确，不用引文81/81匹配冒称语义99%。37直接用例通过、旧身份/来源底线保持；19物理/1589434保守账＝562176已知＋1027258未知预留/6恢复/3443.912串行墙钟，原限内unknown费用。读取/导出/新实例与实际HTTP全等，原555哈希保持、0主写/重启；必要证据一套后清/Git同卡收口，不重跑本卡或自动新20/100/全市场。

2026-12-02 6.GM已获用户整卡授权：普通入口策略接线及GL主体/引用/gap漏核原因对应修复，先保存材料/正确对照、后3报告9三问独立参考下的一次HTTP观察。最多3首读＋3复核，每HTTP任务3000秒/100万保守账本/6物理含3恢复（每逻辑3）；股两阶段6000业务秒/200万/12物理，组6任务/18000业务秒/600万/36物理、串行，有价每阶段5元/股10元/组30、无价unknown。阶段独立账及整组墙钟如实列，0追加窗/后继/第四家/生产，旧GL失败及正式95%/99%/18/19不改；[任务卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-unified-research-entry-card.md)规定语义/工程验收和清理，未用旧窗口。

2026-12-02 6.GL按授权到数收口，[最终结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/result.md)：首组6启动4完整，完成链已审114/116=98.28%、核心10/18；一次三类有据共性修复及四股后继，H/T/M完成、G总10物理到限不完整，三完成链87/90=96.67%、固定四股8/12。原source/hash与首次分不改，不拼版本制造通过；累计40物理/2228618保守账（1527010已知usage＋701608未知预留）/4恢复/两次2457.916业务秒，unknown费用，原绝对限内。双池真实接线及局部实效成立，正式质量仍未通过，不开启20/100/全市场；旧99/555和六API保持，六稿与具体限用/原因已交，必要证据一套后清/Git同卡完成。

2026-12-01 用户批准[6.GL六份双池开发实效](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-dual-pool-real-effect-card.md)：复用GJ同hash六报告/18条件，全新普通v2处理及独占代码/配置快照，旧13/18与GF85%/99.48%不回算。每家6000秒/100万账本/10物理含3恢复（每逻辑1），组12600秒/600万/60物理并发4；有价每家10元/组60，无价unknown。一次必要保存阶段后继仍扣原限，不追加公司/窗口/20/100/生产；真实运行/独审/API安全交付和清理同卡完成，不替代正式95%/99%及18/19。

2026-12-01 6.GK3—5实现/离线验收已收口，见[结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-alignment-20261201/implementation/result.md)：35格式+25路由/集成新用例通过（0真实公司数），原电影3候选/4合法同伴挽回、3null及错误引用仍拒；新v2两池/各成员payload/floor/时限和原两阶段/三读成立。旧owner4版本断言基线复现归C、宽CLI未完成不计通过；旧99/555及原GI三投影保持。本卡0新模型/主写/生产，真实多源实效尚未评，不改变旧质量分或95%/99%，不恢复GJ预算；下一真实观察须先冻结隔离配置/许可成员/公开范围和有限总额。

2026-12-01 6.GK仅完成[双池/局部格式保真评估及规范](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-alignment-20261201/assessment.md)，非新质量测试或旧失败回算。受控反例确认v3能修同值千分组、但百分号装饰/部分限定写法仍会拖整条fact；真实GJ电影回执有相同问题。新逻辑route计划须冻结所有许可候选成员/实际输出floor、角色/思考/预算/截止；逐成功模型归属，Flash源审不虚标高阶。新格式挽回须typed/原文/独立源审及自身final，不能把保留率当准确率。代码实施及真实多源验证未做，未来按新卡另定样本/授权/资源，旧99/555及95%/99%、旧分/窗口和生产边界不变。

2026-12-01 [6.GJ常规自动收口评估结束、未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-core-closeout-20261201/result.md)：首次6完整/18基础问13满足5部分，已审173末段实际实例169完整支持（实例诊断非正式唯一对象准确率）。主A将OCT轻资产细节保补充，未以缺字段拒稿。R1通用源层级v9/机制优先v6三owner修复经12直接+12兼容，电影源/主干实效、S出租final和T租金有改善；共享utils/llm/client.py并行变化触发原冻结保护，H/G/T/M未完成核修、不采纳未final候选。本卡44记账尝试/40有效HTTP、1698974已知usage+478280未知预留=2177254保守账本、0恢复/费用unknown，累计原限内，0主写/新公司/生产。旧GF14/20/85%/99.48%不变；本卡执行和有限修复收尾不等于95%/99%或100家放行，后续先解决执行隔离/版本归属，不追加本卡窗口。

2026-12-01 用户授权[6.GJ常规自动主干质量收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automatic-core-closeout-card.md)。固定六份已见问题报告/18基础条件、2026-11-25原源，同版普通first_read→review_batch不带GI定向问题，A判据已先冻；真实质量尚未测。每公司本卡累计6000秒/100万保守账本/10物理含3恢复（每逻辑1）、高阶1200物理/2450逻辑及Flash600；组12600秒/600万/60物理、并发4，有价每家10元/组60元、无价unknown。只允许卡内一次必要共性修复及受影响保存阶段后继，不重置额度或重抽整组；不新增公司、正式组或生产。旧GF14/20/85%/99.48%与其他失败保持，六家诊断不替代95%/99%及正式18/19门槛；先清后做/必要证据一套后清/隔离Git同卡完成。

2026-12-01 6.GI最后部署核验完成：用户重启后actual三详情/批量200且完整等于交付JSON、3目标gap resolved/active=false、目录99，见a-http-result（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/a-http-result.json，仓库未收录）。0模型/新任务/重复发布，6.GI4项全部完成；原GF14/20、85%、99.48%及旧正式失败不因在线交付改分，不自动扩量。

2026-12-01 [6.GI定向精读已取得目标内容](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/result.md)：3家公司/4独立子问题均有原文支持，A全查36最终事实/22指标，重复不再展示14，安全增量展示22内容/9指标实例；国海2处真实修订各自终核通过。11物理/298732账本/0恢复/555.225业务秒unknown，原552/504及44原件保护，0额外窗/热修。精确3gap关闭和父内容保持经原reader/query/export/fresh成立，actual仍旧服务父稿，重启后核对尚未完成。此为已见按问题enrich实效，不修改GF14/20/85%/99.48%、旧失败、95%/99%或正式扩量权限。

2026-12-01 6.GH部署尾项已关闭：用户重启后actual四详情/批量200且完整等于安全JSON、目录99、缺项可读，见[a-http-result](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-http-result.json)。0新模型/任务提交，不改变三赚钱目标未改善、GF14/20/85%/99.48%及v24/v18真实实效未测；交付核验完成与语义达标分开，后续不得借本次重启追加真实窗口。

2026-12-01 [6.GH四家实效已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/result.md)：四唯一入口、3完整核修/国海1越界修订未终核，19物理/703978账本/0恢复/1071.154业务秒unknown。三赚钱角色目标均未改善；隧道新首读责任边界正确，但原错未重现不算复核检出，国海原两监管比率仍错且因另一格式先隔离。首读91/103、全部末段97/99（含不完整链）与完成三链81/81分列，末段三问8/12，均为已见校准不改GF/S2。封原98实物后只做对应离线P1/P2：深层标题供选、阶段职责/修订单组、保真写法消费及显式缺项API。新v24/v18语义实效未测，不追加模型或正式组，不因提示更短宣称质量达标。

2026-11-30 [6.GG离线改进与约束减负完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-constraint-simplification-20261130/result.md)，不是新验收：18组通用要求分6硬/8语义/4指导，字段/if不混为必填条件。新v23/v17正文四阶段指令减49.1%、Schema保持，两保存响应局部消费/未知坏hash等负例及原TaskService接续成立，原99股544文件保持。工程回放不证明模型召回/准确率提升，不回算GF14/20、85%或99.48%。0新真实运行，后续只检验实际策略变化，不重复原样正式组或增加信息齐全门槛。

2026-11-30 [6.GF正式20已评估完成、结论不通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/execution-result.md)：20一次入口，18完整/2合同不完整；完整链386/388＝99.48%达99%，自动可用14/20（距首18/终19差4/5）、正式核心51/60＝85%（距95差6条件）。末段全部可见428/430＝99.53%、内容核心57/60只作范围说明，两失败链按预冻记0，不用A保护回算。首读411/431＝95.36%诊断；纯补充157/153总体全查，不凑400。97物理/3703834账本/1 Schema恢复/4905.108业务秒/unknown费用，在已批限内，0热修/额外窗/换样。原writer20安全稿交99股API，478内容538指标、原79/504及运行404实物不改；真实HTTP/局部三读通过。到数结束、不再确认组/21/100/生产；已明确三类根因及后续最小修复方向，清理和Git同卡收口。

2026-11-30用户已批准[6.GE固定20一次正式验收，6.GF执行接续](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-v3-prospective-acceptance-card.md)。名单/公开源/既有DeepSeek与Scorpio-Grok high、原95%/99%/18/19和一次有限资源/停止均沿已批卡，先全20独立参考及代码/预算freeze再发，四类并行读源、首波四类完整后余16。旧GA/S2及原79研究504保护，不再逐股请批、不追加窗/第21/第二组/100/生产；真实实际/独审和清理在同卡交付，不以批准或文档勾选当正式成绩。

2026-11-30 [6.GE正式验收包准备完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/result.md)：固定20/四类各5，沪深各9北2，金融3银行2证券无未见保险；20正式PDFhash/Nov25有效源/206实际seen身份无交集已核。原首次完整自动95%/99%/18/19与一次预算/退出不改，5新adapter接点通过、GD36同hash复用，执行提案authorized:false、0模型/新业务写入。全20独立源参考尚待新整组批准后先冻，不能称已完成源审/真实验收；旧GA/S2失败不重判、原79/504保持，到数明确裁决、无第21家/第二组，全部达标才准备100且另授权。清理/Review/隔离Git同卡收口。

2026-11-29 [6.GD实现与一次已见实效验证完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-20261129/result.md)：新独立wire及36直接/兼容验证通过，一次宁沪原enrich真实返回8叙述/10数字事实，A全核18事实/13指标有源，12修订自己的终核通过、2主体unclear保留；API追加精确增量、actual详情/批量全等，原79/503保持。5物理/143720账本/0恢复/660.978秒、费用unknown，无超时/热修/追加窗。真实证明新结构实际被用且目标说明保留，坏数字隔离来自受控负例，未作未见或单变量因果声明。旧GA99.32%/93.33%/17不改，不自动新20/100/生产；缺精确建造金额/供应链不拒基础说明，清理/Git同卡收口。

2026-11-29 [6.GC三家实效验证结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-gap-effect-20261129/result.md)：光大/东财目录定向enrich补出两项实质角色，26事实/50原指标A全查，模型两项指标限用保留；原writer追加两精确记录，原501及宁沪旧稿不改，actual API两详情/批量200、完整投影等原reader预演。宁沪v2真实核修仍数字/限定拒绝，定性主干目标未改善，不追加调用或替旧稿。11物理/383315账本/0恢复/unknown费用、约665.467组秒；评估完成≠三目标全过，不回算GA99.32%/93.33%/17、不启新20/100/生产。末端Review/清理与Git同卡收口；旧首次失败、局部不确定及剩余信息缺项保留。

2026-11-29 [6.GB离线工程完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-qualitative-core-policy-20261129/result.md)：显式v2定性主干/源拒绝反馈已接原四阶段，24新+7旧31用例通过，旧wire/Schema/默认及79研究501文件保持。程序不删数字/改业务/放宽源检查，受控原修订/终核/落盘可消费，坏数/单位/证据及无final仍拒；真实效果未测、0新模型/外传，不能宣称93.33%已提高或开启新20/100。GA最后API重载核验已通过、卡完成，正式失败保持。

2026-11-29用户再次重启后，6.GA剩余部署核验通过：actual目录79家、20完整API投影含新增逐finding缺项与保存JSON相等，0模型/新任务，见[a-post-reload-verification](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/a-post-reload-verification.json)。GA卡全部收口而正式not_passed不改。继续[6.GB零调用主干策略修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-qualitative-core-policy-card.md)：针对4股单数字源拒绝连带丢描述及主业漏项，新增显式模型定性主干/数字不确定性策略，程序不猜改正文/放宽硬检查，先保存源和受控原链验证，真实效果未测不冒称95%/99%或新扩量。

2026-11-29 [6.GA评估完成，正式未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/result.md)：固定20全执行，完整自动稿437/440＝99.32%达到99%，但核心56/60＝93.33%低95%、三基础问完整17/20低首18/终19；3残留问题经A只在研究稿局部隔离，不回算自动。首读428/436/55核心仅诊断，实际补充220/219均全查，不凑400。98物理/3325098账本/0恢复/4066.187组秒/unknown费用，原401运行封存、旧分/原59保护。安全研究79股1966/2957、实际API安全内容/主要缺项可读；5股新增逐finding结构化gap仍需服务重载，未冒称完整HTTP相等。停止扩20/100，先针对有源候选消费/主要经营漏项改进，禁止换股稀释失败。

2026-11-29新[6.GA完整自动20前瞻卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-complete-auto-prospective20-card.md)已由用户实施授权：当前版本两已实现策略、原两阶段完整自动层，固定20/60基础问，首发≥18、最终≥19、95%/99%及原分层底线/资源不降；首读诊断/A保护另列，旧FY/FZ不混分母。名单资格已排除实际旧run/旧checkpoint而非只看主DB，金融2银行/2证券/1含多类子业务金控不冒称未见独立保险集团。每股6000秒/100万/10物理含3恢复、组30600秒/2000万/200物理、并发4，已批既有模型/公开材料，0自动额外窗口或100/生产；准确实测进度见本卡，不用文档勾选作公司成绩。

2026-11-29用户重启应用后，6.FZ运行服务收尾已通过（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-automatic-delivery-check-20261129/a-post-restart-verification.json，仓库未收录）：actual8000目录59股/1528内容/2371指标，两股详情及批量逐内容等于保存JSON，东航贸易角色与精确新work_id已可见；原459研究文件保持，0模型/新任务。6.FZ4完成，原权限失败与未完成回执保历史，不回算语义质量或宣称新20/S3通过。下一为已备完整自动流程新20方案的名单/源参考/版本及有限运行合同冻结；本次重启不自动授权新组发送。

2026-11-29 [6.FZ四份已见材料真实观察完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-delivery-check-20261129/result.md)：首读70/72支持、11/12核心；自动审后74/74对象、136/136指标、12/12核心支持、4/4基础成立。东航真实新增贸易角色，珀莱雅产品动作及东航期间新错经正常模型闭环纠正；若干旧风险未再输出/未供源，不算全部修复。18物理/705442账本/0恢复/854.790组秒/费用unknown，不冒称未见或回算FY。原59研究交付保持并选两有用后继；实际API接续P1按原reader最小修正、独立测试/清理收尾，不追加模型。下一仅准备完整自动流程新20方案，S3/生产未启。

2026-11-29用户已批准前瞻将**首次完整自动流程交付**作为质量验收对象，详§5.1。首读独立报告诊断，最终自动稿与A人工保护稿分列；99%/95%、已知错误零外放、原可用率/分层/补救/资源条件保持，旧6.FY及更早结论不回算。本轮仅[6.FZ四份已见材料一次策略验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automatic-delivery-check-card.md)及前瞻方案准备，不能用四家开发结果宣称未见/S3通过或直接开启新20/100。

2026-11-28 [6.FY固定20家评估完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prospective20-closeout-20261128/result.md)：首读/自动审后基础均19/20、核心59/60＝98.33%；首读已审394/400＝98.5%低于99%，因此正式未通过，不启动S3。自动审后417/417对象、631/631可见指标有源支持，只属本组已审范围，不回算首读或宣称全市场100%。实际补充总体74/80已分别全查，不把400/417全部对象冒称纯补充样本。90物理/3201213已知usage账本/0恢复/4337.251组秒/费用unknown。原运行封存后仅两类零调用修正：合法千分组消费与显式四阶段源语义对齐；前者保存源回放成立，后者真实模型效果未测，不宣称98.5%已提高。东航货品贸易变现仍缺、API明示；亚泰金融投资细节及供应链属补充，不拒基础画像。研究交付及清理/Git沿本卡收口，不新增公司/付费窗口或降低门槛。

2026-11-28用户已批准[6.FY新版20家前瞻卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-prospective20-closeout-card.md)：取消上一卡额外加设的旧四类零漏检/完全无人工保护前置，正式数值门槛/分层/补救限制不降低。局部可隔离错误、标签不确定、普通补充缺项不一票否决整个研究画像或停其他公司；按完整原文断言/科目与关系评价，不以枚举字符串替代完整范围语义。首读、自动审后、人工保护稿和可计算覆盖分别计，旧失败不重算。固定名单/来源/参考/预算和真实执行以新卡为准，不追加旧四家或第21家；下一100家仅准备不在本卡发送权限。

2026-11-28[6.FX四类自动流程观察已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-uncertainty-20261128/result.md)：模型自主subject限用/联合metric限用真实生效，op-01范围修订及公司/银行收入等11项新增/改动经A原PDF支持，4家基础业务仍成立；10物理411019账本、0恢复、882.212组秒、unknown费用。sm-12租赁metric1本轮仍无新finding，自动无A观察继续依赖旧保护，故预冻四类gate未过，新20未启动、不换样/追加窗。研究四安全后继可用，39现1102/1699、其他35完整保持；这不是新的自动准确率或旧S2回算，不因局部有效宣称95%/99%达标、S3或生产。原入口别名与新计划flag必要修复/直接验证及清理同卡完成。

2026-11-28[6.FW主体口径分级消费](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-subject-consumption-card.md)按已授权零调用开发执行：有据原文与不确定标准化主体分开，API明示主体缺口及使用限制；指标按自身依据，整事实错误仍隔离，后续模型改稿不能解除原限制。B原owner实现及最终69项定向回归通过，A旧39完整兼容核对通过。此为研究交付消费修正及独立源判，不重算6.FU/FV模型目标或6.FN/S2自动准确率，不改95%/99%、S3及生产边界；当前发布实物与清理见本卡结果。

2026-11-27[6.FV单股v15验证已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v15-subject-observation-20261127/result.md)：用户确认后3物理/107381供应商total账本/0恢复/723.105秒unknown费用，全200/stop无超时；完整25facts/24metric及索引真正使用，3正控未变，但op-01/sm-12仍无新finding，目标0/2未达标。本次不支持索引/优先级解决两项的假设，按卡结束该同股策略，不自动v16/再发或扩20。新增有源营收变动解释经真final和A独核交研究，另1原metric保守限用不当错数；原两安全限制继续，主39=1097/1687、其他38完整不变。旧6.FN/S2失败及95%/99%、S3未启/生产边界保持，新增解释不替代失败结论。

2026-11-27[6.FU真实观察结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-classification-scope-closeout-20261127/result.md)：用户确认后三股各一次原current-draft闭环，v14新核实际解决4旧目标中2项（中诚地区/物产客户分类），山东op-01/sm-12仍漏，另cm-01范围/引用有据修订；10物理272622供应商total/账本、1恢复、767.607组秒、费用unknown，全部stop无网络超时。A独核3真final/6正控，原writer3安全后继入main39股1096/1683，其他36完整不变；山东两旧限制保留，不用A解除限制改写自动分。原v14run封存后，针对“已核ID齐但主体仍漏”做一次v15主体索引与核查优先级零调用优化，101有效相关用例并集及A9直接通过，新语义效果未评。本卡明确2/4改善、未全部达标，旧6.FN/S2失败及95%/99%/S3未启与生产边界保持，不追加同窗或自动新正式组。

当前持续优化依据（2026-11-27用户确认）：每轮必读§4.2—§4.3和§5—§6，按“固定标准→量化差距→原因→针对性优化→直接验证→有界复验→结论”推进。评估完成、质量达标和规模运行分别裁决；新合同补充对象数量采用§4.2的抽审目标/不足全查政策，95%/99%及18/20、19/20不变。历史冻结合同及失败不追改，本次规范固化不启动任何真实测试、付费窗口或生产。

2026-11-27[6.FS当前39股质量核查完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-quality-closure-20261127/result.md)：评分前固定178对象/181指标，A162精确独判复用+16新读源，当前样本全部有源支持；覆盖可读对象16.27%、指标10.79%，总体准确率仍未充分评估。对应原作者169支持/1错/6未评/2缺失，模型审后178对应内容支持；当前选中谱系的已见抽样，不是新代码全自动/未见成绩。11股25现行人工安全限制保留，14整条隔离及11局部20指标不外放；0新模型/新安全决定/应用修复，39仍1094/1677、actual API/原reader/export/fresh一致。研究使用可继续，旧6.FN失败/S2结束/S3未启及95%/99%和生产边界不变，不再为本卡追字段或启动正式组。

2026-11-26 [6.FN当前版本一次性验收](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-version-acceptance-20261125/result.md)已执行结束，正式不通过：20入口、首读基础17/20（需18）、源核后18/20（需19）、基础核心54/60=90%（需95%）。自动稿已明确判定391个唯一对象383支持=97.954%，另7未评，不以排除未评宣称全稿99%；实际补充331/400不足。旧分/旧错误未进入本轮分母。84物理/2822082供应商usage账本/0恢复/4355.237业务秒/费用unknown，18源核完成、2同文档资产ID别名在模型前被误拒；原报告/源码冻结及21股/417旧文件保护。A对8对象新增6整条仅源参考和2指标限制，独立研究交付18股400条/533指标，不回算自动通过。组后只做零调用格式/元数据共性修正与保存响应验证，不重抽/补跑本组或自动开启S3/100家、生产。原18/19、95/99和400门槛不因本轮失败下调，后续只在实际研究需求驱动下补读和维护。

2026-11-25 6.FM准确率审计（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-http-research-use-20261125/accuracy-audit.md，仓库未收录）已由A独立复算：6.EY原v12流程最终稿512/523=97.8967495%，已去重66项，400补充样本和53实际修订不重复加分母；未发现跨轮旧错累计。该分数仅属原冻结批次，不是当前版本准确率，不能作为新版永远不能达标的依据。原20当前650项中的旧11错项已有3整条隔离、8局部限用，15已确认错指标位置不外放；后继独核覆盖含局部范围，当前总体应标“未充分评估”，不能推成100%。正式99%门槛不降，新版评测须独立冻结当前版本/总体/抽样和审核单位，历史成绩、当前有据交付、新版未见能力分列；不得因删除错误或遗漏未核项制造通过。本卡真实两公司/三任务只证明研究使用路径，详company-profile-real-http-research-card.md。

2026-11-25 [6.FL研究任务HTTP工程闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-http-task-delivery-20261125/result.md)：有限服务端策略、提交ID/进度/结果、原首读→显式复核→按股补读及失败保稿/防重发成立；6新增直接用例及A独立HTTP原依赖验证通过。0新真实模型/付费，不产生新质量分或正式阶段成绩；当前20股650/1059、365旧文件、原97.8967%和99%/扩量/生产边界保持。完整回归及基线差异如实单列，不以全部测试全绿冒称语义准确。

2026-11-25 [6.FK合并交付完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-review-release-20261125/result.md)：原20根现650可读/1059指标，三已审稿及本卡3安全后继同卡发布；A两次独核20完整profile（17其余保持）、API/导出/新实例相等及310旧文件，实际只读router7次200/正常关闭。v13源先行分别核正文/metric及空白零义，8直接用例/3原入口证明后同三稿真实7物理/0恢复/188244供应商total与账本/493.822组秒/unknown费用；已知风险4/8指标+1整事实检出（前轮3/8+0），仍漏华阳4位置，9组正控保可用，2实际修订有源。范围澄清/措辞建议不算新错误，旧F12独立隔离不解禁；原97.8967%/99%/S2及规模生产不改，不追加校准/公司。子上下文2次进程前审批拒绝由主任务完整既有授权上下文获准同动作，0请求不记模型失败。必要一套后清重复probe/本人DB/脚本及隔离Git同卡，研究使用优先。

2026-11-25用户明确批准[6.FK合并交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-unified-review-release-card.md)：先汇入三份已审后继到现20统一root并验证实际API/缺项/补读计划，B2并行一次通用源复核提示改进；仅同三份已有公开年报一次新当前稿review/必要一次修订/final，既有DeepSeek/Grok high及获准联网。每股6000秒/1000000保守账本/6物理含3恢复每逻辑1、高阶1200/2450，组12600秒/3000000/18并发3，有价每股10元/无价unknown；不借旧额、重抽、追加轮次/公司/生产。A独立冻结风险与正控，实际新检出/继承/漏检及当前研究用途分列，旧97.8967%和正式门槛不改；B1/B2连续实施与必要一套后清/Git同卡。

2026-11-25 [6.FJ真实终核完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-restored-amounts-final-20261125/result.md)：学大原6候选同批final全部接受，新恢复仅R4教育收入3,119,716,159.11元/96.67%/同比15.66%及R5成本2,095,400,319.12元/毛利率32.83%，变动列仍保原文和不确定说明。A按发送前原PDF期望逐hash核6项，原30对象的内容/交付状态/审核依据、原5回执及304文件均保持；新隔离后继31可读（29已核/2限用）、1隔离，F12限制及其余缺项不解除。1物理/0恢复/22551供应商total与账本、单请求103.542秒、费用unknown，无选章/抽取/初核/新修订；三读一致。直接工程用例有效并集30通过，早期夹具/接线失败另保，不重算旧97.8967%或开放规模/生产；必要一套后清本人产物与隔离Git沿同卡收尾。

2026-11-25用户继续上一明确核验建议，当前[6.FJ学大两恢复项终核卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-restored-amounts-final-card.md)：原6候选同批一次final（2恢复目标+4旧项一致），复用原初核/修订/原v7源，默认完成不重发；只新增有据恢复接续的正常owner能力与直接验证，不造子集响应。新任务1逻辑/2物理含1恢复、3000秒/600000账本、高阶1200物理/2450逻辑，有价10元/无价unknown；既有公开学大材料/Grok通道、获准联网，原窗口不借额。A冻结4ac28ff0/304文件/49旧脏，B准备后冻并一窗实核交后继；实际2项结果/原4内容/资源与旧分分列，原20/三稿/API保持，必要一套后清/Git收口，不扩量/生产。

2026-11-25 [6.FI工程就绪](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-wrapped-source-amounts-20261125/result.md)：原数字源检查已让学大R4收入3,119,716,159.11元与R5成本2,095,400,319.12元通过本地检查，原quote/raw/offset/旧拒绝不改；新绑定v8还拒已识别前缀及不完整千位组，legacy兼容。175相关回归及A19挑战最终通过，首成本残片误放/初夹具失败保留；受控原链证明无匹配final不采纳。A fresh20与3稿API完整相等、304原文件不变；0新模型/实际终核/采纳，源0007无单位的续表仍不独立复原，不为全版式扩引擎。两候选仍需自己的真实源核，旧97.8967%/正式阈值和生产边界不改，必要一套后清/Git同卡。

2026-11-25用户继续后实施[6.FI断行金额消费修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-wrapped-source-amounts-card.md)：沿原numeric cell/source binding处理有明确单位/布局及唯一同列多列支持的续片，新处理身份标记接受集合变化；以6.FH学大2有据候选及现实负例/受控原入口证明source-ready。0新模型/外传，不改原raw/拒绝或20与三稿API；没有候选自己的真实final不采纳，不把本地修复算新99%。A冻结2a8a3083/304文件/49旧脏及前轮3根已清，B连续最小实现/回归、A独核原PDF/关键反例及清理/Git收口，不扩成PDF或校验平台。

2026-11-24 [6.FH三稿真实源核结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-draft-source-probe-20261124/result.md)：原TaskService三份后继交88可读/169指标；A核9实际意见、学大4采纳（3修正+1约330中心/教师/基地/学生网络信息），华阳5指标自动限用，其中2为本次额外保护。偏选已知风险8指标只检出3，另5与明确零整事实仍漏检且靠继承A保护，不能评全稿99%。学大主要教育收入/成本候选有原文但本地跨行金额匹配拒绝，未送终核；这才是下一通用消费阻塞，非必须补齐小项。5物理/0恢复/158954已知total及账本、418.605秒同原窗接续/unknown费用；首21.763秒0发送因operator类型比较失败不改判，A同窗裁决和原deadline/预算保持。原20/6471050/277文件与旧分保护，不扩100/生产，不重跑三家或整批。

2026-11-24用户在6.FG结果后明确授权三份保存稿真实源复核，执行为6.FH：华阳600348(c1ce)、江苏金租600901(9938)、学大000526(88e3)，原v7源/当前稿/原planned hash绑定，预算和停止沿[6.FG卡授权执行段](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automation-readiness-card.md)。A冻结c33bf2f4/277文件/49脏，B原review_batch在独立probe根各一次真实闭环；不重选章/抽取或将A/旧审核意见送模型。新检出/漏检/继承保护与修订原文独核分列，旧20/API/人工限制不改；已见三稿不是新20或正式99%，不扩100/生产。开工旧4根已清，末端必要一套后清/Git同卡完成，无逐字段审批。

2026-11-24 [6.FG实际自动化核查](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automation-readiness-20261124/result.md)：现20股647可读/1050指标保持；7整事实、另6事实中的12指标位置仍仅依赖A限制，17独立决定不直接等于模型漏检数。647均有精确保存源核回执，541有本组有限独核正向源支持，其余106不由未匹配推断错误；新current-draft政策实际使用仍0。A独核17原owner对照/fresh20及277旧文件保护成立；本轮未见新消费P1/P2，无应用源码修改。HTTP代表性退出问题由受限环境本地IPC解释，获准IPC单股200/5.797308秒正常退出，不追改6.FF原到限或推算生产。继续现有研究使用、保人工限制；不据此扩100或宣称新99%。已备华阳/江苏金租/学大三份精确绑定计划，8父record仅本地隔离、planned/0调用，新有限调用另待具体授权，旧分/窗口不变；不是新20/未见或补齐所有缺项任务。

2026-11-24用户已同意并授权[6.FG自动化/人工保护整卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automation-readiness-card.md)：沿现20股647/1050、277旧文件及原owner，区分模型核验、人工正向独核与安全限制依赖，临时投影反事实不发布坏内容、跨hash未知不评分。仅实际共性阻塞最小修复，HTTP退出并行有限定位；A独审/B连续实施，模型/外传预算0，旧97.8967%及95%/99%/S2不改，不自动新20/100/生产。卡末给实际人工依赖、研究适用和扩量裁决，必要新前瞻先有明确合同/预算及具体授权；先核6.FF本人根已清，必要一套后清本轮产物/Git收口。

2026-11-24 [6.FF当前20股读取交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-research-delivery-20261124/result.md)形成同root647可读/1050指标及124active/123历史缺项记录；两股profile等6.FE，余18等原V1，原227文件保持。原导出90秒/HTTP40秒未完成的P2已在reads.py用调用内严格记录复用修正，12新/5既有不同回归通过；冻结后B20读取2.720秒/导出6.369秒、A独立2.333秒，完整20哈希相等，原路由离线HTTP20批量/两详情/两planned计划的响应内容与绑定通过，无执行/模型构造；ASGI关闭50秒到限不计整进程通过。HTTP分段收尾与首次失败保留，不称生产部署或新的语义准确率；0新模型/供应商消耗，旧97.8967%/95%与99%/规模生产边界保持，末端清理及普通Git同卡。

2026-11-24用户继续后推进[6.FF二十股当前研究统一交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-current-research-delivery-card.md)：仅将6.FE两份已核原writer追加至现20股root，旧文件及所有限制保护；原API/read/export返回20最新，两股等6.FE/余18等原快照，数量预期647/1050以实际核验为准。0新模型/联网/样本/事实生成，不重算正式质量或开放S3/生产。A规划独核/B连续实施，先核6.FE临时根已清，必要一套后清本轮临时物，current使用页与新命名导出交真实读取能力，不追加尾项。

2026-11-24 [6.FE实际两股增量](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-enrichment-20261124/result.md)已由原enrich完成：兴证五类业务收入有源补入，8个API新增含1条限用/28可消费指标；海直交结算与收入成本口径，6个API新增/19指标，跨行通航运输金额的唯一修订被拒、未终核不采纳。共7物理/0恢复/143802供应商total、293.958业务秒、费用unknown；A原PDF核23原稿对象、实际14新增/47可用指标分列，原206保护文件/旧内容与限制不改。额外受控CLI600秒到限和只读ASGI中止均不计通过；真实writer、新实例API与导出一致可证本卡结果，不声称全套全绿。两股有研究改善、剩余缺项保留，97.8967%/正式阈值及S3/生产不改；本卡收口，不追加尾项阅读。

2026-11-24用户同意并授权[6.FE两股收入问题真实闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-research-enrichment-card.md)：兴业601377/海直000099各一次原enrich，A独审/B连续实施；每家6000秒/100万保守账本/10物理含3恢复、整组12600秒/200万/20物理并发2，既有DeepSeek处理/Grok high源核，仅公开材料且获准联网环境。原20股633/1003及104文件保持，交两股实际新增/剩余缺项/API前后/资源，不把121缺项当必补或已见补读当99%/S2/100/生产通过；必要证据一套后清本人临时物，结果沿同卡单入口。

2026-11-24 [6.FD稳定研究版工程](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-stable-review-closure-20261124/result.md)已交新当前稿重核/原限制继承和窄数值形状null保真，普通TaskService/writer/API/export及保存失败接续的最终72去重直接用例通过；4个HEAD既有v7/v8断言失败单列、初fixture失败保留。A独立核5旧修订typed/原源可备终核（7null/6原普通值），实际仍0真实终核/0采纳，原20股633/1003及104现/102旧资料不改。无新供应商请求或业务联网，B2一次OpenSpec遥测DNS失败未含供应商/年报载荷；工程改善不改97.8967%或证明新模型质量/人工为零，不扩100/生产。有限Review及清理/Git沿同卡收口，后续按研究问题另定有界真实验证，不重开旧窗口。

2026-11-24用户已授权6.FD稳定研究版共性收口：仅新当前稿重核保已有修订/隔离、局部数值表达与正文分离两类通用行为，沿原owner直接验证和保存真实响应本地回放；0新模型/联网/扩样/旧窗口续跑。现20股633/1003、104业务文件及旧102保护，兴业证券/中信海直两问题仍planned；工程完成和真实语义效果分列，旧97.8967%/正式95%与99%/S2及生产边界不改，卡内清理/Git和阶段裁决一并收口。

2026-11-23 [6.FB四类真实观察](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-local-limits-20261123/result.md)已结束：4/4原保存稿源复核执行完成，11物理/0恢复/329759已知total、746.515业务秒、费用unknown；无重选/抽取/热修。模型6条组件限用覆盖12原指标位置，5实际终核修订经A原PDF核，另5候选本地拒绝未终核；旧A11位置仅命中7、华夏4仍靠原保护，新重核3项漏检由A新增source_only。20股研究版633可读/1003指标、其他16不变，原102及旧46writer/7代码保护。结论为机制有效且可研究使用，不是全自动/人工节省已证实，不改97.8967%/正式阈值或自动100/生产；本四股不续跑、不追可选缺项，末端清理/Git沿本卡。

2026-11-23用户已明确“同意你的建议，授权实施”：接续6.FB3/4，仅潍柴000338、王府井600859、华夏600015、中建601668四份保存真实稿的新版源复核/必要一次合并修订及终核，沿既定卡每股6000秒/1000000账本/6物理含3恢复、组12600秒/4000000账本/24物理及获准联网环境。工程de3168dc冻结，不重选章/抽取，不送旧人工答案；A独核新意见/实际遗漏与旧人工限制依赖，研究版可用和自动收益分列。原97.8967%/正式阈值/旧失败与100及生产边界不改；运行结果尚未产生，清理/保护沿原卡，不重复逐字段请批。

2026-11-23 [6.FB工程与研究V1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-local-limits-20261123/result.md)已交原正常源复核的局部指标限用：明确正文支持/原fact hash/指标索引绑定后保正文和安全指标，模型依据与独立UseReview分开、限制取保守并集；新whole缺陷不被旧已核掩盖。普通runtime/writer/API/export及已completed稿显式新policy重核的原日常入口均受控验证，123不同相关用例最新全通过，初17中2失败及严格类型夹具恢复不足分列；A实际核20原API/102保护及四份原wire/PDF hash。V1保原20股628/993和缺项，0新真实模型/供应商usage，四类真实源核及人工节省对照仍待明确预算批准，不能冒称新质量/全自动或改旧97.8967%；不扩100/生产。本人清理/隔离Git同卡收尾，未批真实任务保未完成。
2026-11-23用户已授权[6.FB正常源复核局部限用/研究版V1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-review-local-limits-card.md)合并实施：原quality_review明确支持正文/指定指标不可靠后自动limited、指标缺口可查，旧独立限制和20股628/993基线保护。最多四类已有报告只验证改变的复核阶段，具体新外传/累计预算已一次询问、明确批准前0发送；不重抽20/追细项，不用受控测试或人工消费决定冒充真实全自动。A独审/B连续实施和清理同卡，原97.8967%/95%与99%及历史失败、100/生产边界不改。
2026-11-23 [6.FA定向补读交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-targeted-gap-closure-20261123/result.md)已形成三股真实后继：华夏10/华阳8/兴证11条可读记录、61个可消费新指标，现20股根628/993；其他17及原三股事实不变。首次3股均Schema失败，原wire同源本地结构化后仅接未用源核，修复版另冻、原失败不改；普通新enrich自动处理同一窄形状的原入口验证通过。A核29新增原文/数值/证据，另隔离华夏两业务收入4个错误group指标而保正文；华阳复核completed、另两家有补充未决，华夏3修订候选未采纳不再追全。10物理/218324已知供应商total及账本/0恢复、费用unknown，原窗/额内、无重抽或新增公司。56不同相关测试最终通过，首发失败/旧97.8967%/95%与99%不改，不是未见或100/生产许可；API/JSON/人读版/新实例及清理/Git沿本卡收尾。

2026-11-23用户已批准[6.FA三股定向补读](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-targeted-gap-closure-card.md)：仅华夏600015、华阳600348、兴证601377各一次原enrich，真实API缺项/当前报告hash定位，新v8供源须新模型读取、原稿/限制/旧97.8967%不改。每股6000秒/1000000账本/10物理含3恢复、高阶1200物理/2450逻辑、Flash600；并发3，整组12600秒/3000000/30物理，无价unknown/有价每股10元。A独审/B连续实施，交实际新增与仍缺项、API/人读版/资源；不是未见成绩、原99%改判或100/生产许可，不重抽20/追加窗。先清后做、必要证据一套后清本人产物，详本卡；本段只登记已批准范围，运行结果尚未产生。

2026-11-22 [6.EZ局部消费与脚注供源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-metric-safe-consumption-20261122/result.md)工程交付通过：新20股研究根599可读记录/932指标，恢复8有源描述及12未受影响原指标，15个错误指标不作确定值、4个粗粒度对象限制不解除，API缺口含名称/位置/原因及精读建议。A独核正文/指标不被改写、1210其余事实投影一致，并核真实PDF三脚注分开/两实表不变、旧v7 source包与实发相等；续审变coarse时回读base的P1已修，72不同相关用例最终通过。新业务模型/usage0，不改6.EY原523/11错/97.8967%或历史S2，不自动100/生产；这是旧内容更安全可用和新转录能力，不是新模型理解/未见语义质量证明。原87/257/138保护，必要一套后本人临时清26108804字节，源/旧失败/账本及并行保留，不追供应链/尾项全满。

2026-11-22 6.EY新版20股前瞻（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-automatic-path-validation-20261122/a-group-verdict.json，仓库未收录）已全部运行：同版59084473原first_read→review_batch，20/20首发非空/源核/基础描述成立、0额外付费后继，固定60基础问支持、宏召回100%。A侧原文实核523唯一对象512有据/11错，准确率97.8967%；冻结补充400为390/400=97.50%，99%不通过，阶段不扩大。原40 writer及原分保留，仅新研究交付12原对象局部隔离/源参考（依赖重复不另计错），重要补充/供应链可缺、API原因/建议获取可见，20份仍可研究使用。53实际采纳修订均核，模型completed不代替独核；金融银行/证券/租赁，无新保险泛化。94物理/0恢复/2426467账本及供应商total、2495.941业务秒、费用unknown；原每股/整组限额内。原S2/6.EU失败不改，无第21家/第二确认组/追加窗或自动100/生产；原保护、最终API一致性和清理同卡收尾，不借余额重跑。

2026-11-22 [6.EX自动首读工程交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-recovery-20261122/result.md)通过：新版正常入口复用既有窄格式恢复，原拒绝/raw/来源/作者/usage保持，inline/deferred→保存计划复核成立；真实保存响应仅2次替换传输交28条、F15/F19仍隔离，实际源包与原002逐字相符。混合批量正常/恢复2份非空稿、损坏1份失败，暂停新实例续跑2→4请求且完成重复不增；37不同用例最终通过、两次状态摘要断言失败与后继分列，0新真实模型/网络/供应商usage。A独立保真和源码Review、138旧文件及6本人hash保护成立，185临时文件10705939字节已清；现20股/旧S2/6.EU失败及95%/99%不改，不把离线工程等同真实质量或100/生产许可。下一前瞻20方案单独限定批准后方可执行。

2026-11-22 [6.EW日常研究交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-daily-research-delivery-20261122/result.md)已收口现20股研究版本：620可读记录/834指标，圆通保存稿原CLI完成初核→一次修订→终核，3物理/0恢复/76047已知供应商total、294.660业务秒、费用unknown。仅F23改成适用性限定，27其他事实不变；A重读正式PDF后只对新hash作限用接受，旧错误仍隔离，非新发现未知错误或全稿99%。API/JSON/人读版/新实例一致、农行既有服务遗漏随API提示、缺项可生成绑定报告的按股补读计划且不执行；既有研究根/95受保护文件和原18完整投影保持。研究使用可交付，正式95%/99%未新评估，6.EU首发17/20及旧S2失败不改，不自动20/100或生产；用法/有限Review/清理见本轮结果。

2026-11-22 [6.EV零调用交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-draft-job-20261122/result.md)完成：圆通旧真实响应经已有严格归一化和原日常job/run恢复，30作者事实经原约束留28、A另隔离1，新增27待核/限用；原19不变，新20股研究根619可读记录/缺项/来源/作者和拒绝状态可查。新模型发送和新增供应商usage均0，真实源核计划仍planned、待限定外传答复；不是20家已审/旧S2或6.EU改判，正式95%/99%未新评估。源包绑定/拒绝回执复核接续及显示限制下恢复hash兼容直接验证，A有限原文检查/Review及清理收尾；不自动扩量/启生产。

2026-11-22当前6.EV仅在新的日常本地恢复文件中消费圆通已保存真实内容：现有严格形状归一化适用不等于旧模型抽取转为accepted，不改6.EU首发17/20、后继19稿或正式失败。先在原owner零新模型/零网络交待核稿、保来源/原作者/原usage及独立限用；真实单稿源复核须另有新有限批准，不能借已结束窗口余额。供源、基础内容、审核、缺项和资源分列，候选/可读数量不冒充正式95%/99%或新阶段通过，详[本轮整卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-saved-draft-job-card.md)。

2026-11-22 [6.EU整卡结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prospective20-20261122/result.md)：固定20家首发全部结束，17非空源核稿/3失败，首发18/20不通过，核心召回最有利上限85%；95%/99%及400补充对象未完成评估，不伪造通过。两处通用调用前阻塞在首发保护后修复，原窗口两个必要后继均交稿，当前统一研究根19家592可读记录/775指标、模型/缺项/限制可读；这不是同版首发19/20或整体准确率。A有限独核8家/26实际采纳修订、另1原文单位限用，API/导出/新实例及原父文件一致。整卡95物理/94逻辑/1恢复、2377610已知供应商total及账本、3664.423业务秒、费用unknown，未续额/样本/生产。阶段结论：停止扩大、限研究使用，旧S2失败不改，不自动新20/100；临时物必要一套后清，详结果和§368。

2026-11-22用户对新20家前瞻验收建议明确“同意你的建议，授权实施”，新[6.EU方案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-prospective20-card.md)从未见资格/源参考冻结起单独记账；验证已交付的两阶段first_read/review_batch流程。旧S2首组/确认组失败及结束不可追改，不把新阶段合并成旧分数或借旧额；本次新范围裁决允许固定20家一次新方案，20到数或止损即结论，不自动加第21家/确认组或100家。正式18/20首发、19/20后继、95%核心宏召回/99%已审准确和独审补充实际400门槛/原分层底线仍适用；补充/供应链缺项不拒整稿。首读技术可读、复核执行、内容正确、缺项和资源分别核，失败/未交付仍占固定分母。A规划独审、B子代理连续运行；预算/限定既有模型外传及清理沿整卡冻结，未见源参考不送模型，末端给是否具备后续另100家准备条件，不自动启生产。

2026-11-21 [6.ET连续交付整卡已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-integrated-delivery-20261121/result.md)：A规划独审、B子代理实施，15家研究release交434记录/667指标；两份真实日常处理与京东方一次精读均完成，15物理/332655供应商total/0恢复/631.198业务墙钟/unknown。六项真实修订另核，银河一行业背景口径歧义局部源参考，29原writer不改；不是新未见S2/正式全稿99%。新验收合同（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-integrated-delivery-20261121/acceptance-contract.md，仓库未收录）分首读技术交付、基础业务、复核执行、已审质量/缺项和资源，补充/供应链缺项不拒整稿。A裁决限范围研究交付、暂不扩正式20/100或生产；旧S2两组失败、95%/99%及后续数量/权限保留，不加第41家或拼旧成绩，不把每阶段分额复制成新余额。

2026-11-21 6.EN只增加[按股票清单的完整研究画像只读API](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-batch-query-20261121/result.md)。保存15稿433可读对象694指标及旧清单5未找到经HTTP/导出核对，20writer不变，41相关测试通过；没有新模型/新公司运行，不把缺失变为未披露或推算准确率。旧S2本方案结束、95%/99%、S3和生产边界不改，未自动部署共享服务。

2026-11-21 6.EM限定两稿真实接续已结束：[结果/限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-review-batch-20261121/result.md)。分众3修订终核接受且有限独核，24可读/61指标；国航1新增虽终核接受但独核发现集团合计错标分部及比较列标签错误，整对象仅源参考，17可读/36指标及原限制保留。6物理/0恢复/157369全部已知total、916.088业务秒/费用unknown。两次保存稿后段成功不回算旧S2/首发/95%与99%、不算新增公司或正式准确率；旧方案结束和S3/生产边界保持，无追加窗口或全池重抽。

2026-11-21 6.EL已完成[批量先交/独立复核工程切片](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-deferred-batch-20261121/result.md)，12不同新用例＋132相关旧回归通过，0真实调用/新公司，15稿18writer及原API只读不变。待核稿、源复核状态与正式公司可用/内容质量分列，不改旧S2失败或95%/99%门槛；受控批量暂停/新实例接续/不重复发送不计真实LLM成功、未见或第三组S2。新付费/外传/批次及生产须另有明确有界授权。

2026-11-20 6.EK已按新限定批准完成[顺丰五候选最终再核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-sf-final-recovery-20261120/result.md)：五项实际接受并有限独核，新增5可读/8指标、当前28/68；原九独核决定保留，其他内容不冒称新全审。1物理/0恢复/17232供应商total及账本、96.205业务秒、费用unknown。原writer独立后继/API保历史且不重复计事实，旧S2失败/95%与99%/S3和生产边界不改；KLN口径补充及可选缺项不追满，不扩公司或续窗。

2026-11-20 6.EJ仅内部执行工程及保存源零调用验证：[行为/证据](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-execution-20261120/result.md)。原TaskService可从保存计划补初核/修订/终核，成功阶段不重发，原错稿不提前公开，后继不重复计普通事实且不解除独立限用。新增16用例/77相关回归在不相交文件通过，2旧长用例未纳入、首140秒探索到限分列；非LLM质量成绩。分众/顺丰/国航原稿hash重建成立，顺丰5候选/PDF/14页已到发送前接点但0真实调用、0新公司writer；下一仅顺丰一次最终再核需明确新有限授权，不复活旧S2或追加五家/第41家/S3/生产，95%与99%不降。

2026-11-20 6.EI仅复核接续计划及离线验证：[API能力/保存材料核对](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-recovery-20261120/result.md)。十五稿426可读对象/684指标保持（含跨轮重复），原19受保护文件hash不改；末端11审核执行完成、3有下一阶段计划、1需历史检查，不是11家正式通过或3家已补救。77直接回归通过/2长用例未纳入最终集，另一次扩大验证到限未完如实分列；0新真实模型/公司写入。计划不授权外传/预算或采纳候选，旧S2结束/95%与99%及S3/生产不改，不续五家/第41家或生产。

2026-11-20 6.EH仅离线供源回归：[十五份原导航与实际正文接点](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-regression-20261120/result.md)。当前v7在本次所选范围未发现同类实质正文丢失，原始/降级片段坐标成立；19相关测试通过，不改生产代码、不重抽或生成新画像。正常布局非逐字/表格语义证明，页码差异不修，已知布局限制保留。旧S2结束/95%与99%及S3/生产不改；下步转有界批量可靠性交付方案，不在章节/字段方向继续扩修，新真实运行另行明确范围与预算。

2026-11-20 6.EG单股修复版补读完成：[当前成果及范围](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-galaxy-v7-20261120/result.md)。中国银河收入总额、主要业务构成与主要会计收入来源得到真实抽取/纠错再核及有限独核；17新增可读/28指标、1仅源参考，不要求细费率齐全。原25条及失败不改，三轮42可读对象含重复，不折算新公司、同版S2可用数或全稿99%；5物理/118005全已知total/423.411秒/费用unknown，旧S2结束及S3/生产边界不变。

2026-11-20 6.EF仅单股补读执行与源包修复：[实际结论](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-galaxy-enrichment-20261120/result.md)。中国银河原16条保留，追加9服务/承销条目但收入机制/公司收入构成仍不足，模型初核completed不作为补齐或S2通过；3物理/52444全已知供应商total/122.326秒/费用unknown。布局空切片根因已离线恢复原文，未复验模型，不改旧首发或既有正式95%/99%，不补五家/第41家/S3或生产。

2026-11-20 6.ED仅已有意见的研究消费：十五份后继快照400可读事实/648指标，分众两项局部限用/隔离、缺项说明随API交付，其他十四稿及原模型状态不变；原254证据/15writer/33份EC材料hash保持。0新模型，不是新增公司、正式补救或S2改判，不启S3/生产；[结果与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-reviewed-snapshot-20261120/result.md)。

2026-11-20 6.EC限定通道验证已2/2结束，[执行与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-channel-check-20261120/result.md)：两份各1物理、0恢复，239.183/347.570秒；36/24事实ID完整，0/2意见，账本92162全为供应商已知total、费用unknown。2意见只读核源、不修订不改旧API，京东方原限制保留、旧254文件及15writer hash不变。串行2次成功只能证明本次可用，旧空返回未复现不等于已定因/长期稳定，原S2失败和本方案结束不改，不追加窗/五家/第41家/S3/生产；后续只宜优先利用已保存内容处理局部限制和分级研究/API验收，新的真实补救及正式方案另裁决。

2026-11-20 6.EC只准备两份已有稿的通道诊断，[当前就绪与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-channel-check-20261120/result.md)：技术发送/有效正文/Schema与范围、基础内容覆盖、已审准确性分别报告；不把通道故障算作已审内容正确，也不因本次准备改旧召回分母/95%/99%。仅京东方/分众保存公开原文和真实内容，不新增S2样本；新限定外传/预算未明确回复前0真实调用。两份即使成功也只是诊断，不回算旧20、补未启动五家、另开第41家或进S3/生产；后续正式补救验收方案须另裁决，研究API现有分级内容照常可读。

2026-11-20 6.EB仅零调用修复复核执行状态消费，[结果与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-failure-recovery-20261120/result.md)：初核failed与终核incomplete的相同空返回均进入显式停止策略，普通缺项/有源不确定不算执行失败；原稿/候选/模型归因和API可见，旧15稿及阶段失败不改。本轮受控整链与保存响应重放仅证明有限重试/止损/持久读取，不证明供应商已恢复、模型语义更准或S2通过，不增加公司/真实调用/生产权限。

2026-11-20 6.EA唯一确认组执行结束，[实物及阶段结论](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-confirmation-result-20261119/result.md)：原20个固定名额实际启动15、5因连续高阶空响应未启动，15非空研究稿402可读对象/650指标；254有限源核、48实际采纳修订全核、6源参考，不推算全稿99%。14有实质基础描述不是正式可用数；即使15家全正确，核心宏召回上限75%仍不足95%，正式400补充/准确率未完成，S2确认未过、本方案结束。原适配器漏计incomplete终核失败，独立停派发父进程/在途原限收尾，无热修或重开；77物理/2687292保守账本含1064815未知usage预留、费用unknown。原writer新研究根/三读与15详情200/5缺失404一致，缺项/模型/分级保留；旧失败不改，不补五家/第41家或进S3/生产。必要一套后清本人临时物及重复导出，源/有效缓存/旧API/attempt和并行保护。

2026-11-19 6.DZ通用收口结束：[能力及确认组准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-general-closure-20261119/result.md)。抽取v21/复核v12引导独立主体断言/遗漏目标，原JSON/源硬约束和writer事件语义不改；131有效回归＋2新增原TaskService全链替换传输最终通过，旧12只读397/603及源坐标/三读不变，不算新真实成绩。唯一新20家确认源资格/候补/分层已备（6/6/4/4、沪10深8北2、已知SW一级12类），仓库内229保守排除无交集，1短标题首发前按预定候补替换不按模型表现挑样。下一6.EA须新明确外传/整卡预算批准，批准后发送前独立源参考/最终代码及联网接线再冻结；当前0模型/入口/可发送授权。旧S2失败/95%与99%/生产不改，必要一套后清本人QuoteBak和重复导出，不追平安单项或细供应链。

2026-11-19 6.DY原六候选限定再核1/1结束：[实际新增及拒绝](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pingan-candidate-recheck-20261119/result.md)。五通过含两原采纳，三新增补寿险新业务价值、保险投资与归母净利；收入构成因合并抵销主体错误仍拒，不新修订/追加窗。原20保留，新隔离根23可读/44指标、2源参考，5实际采纳有限独核、余按内容hash继承；两组三读/API200一致、11类缺项/1建议可见，旧core_complete=false/S2/DW失败不回算。1物理/0恢复/34399已知total、207.657业务秒，费用unknown。准备只修接续展示说明改hash的P2阻塞，60直接通过/strict/编译；归档异常保留后0模型恢复，一套证据后清本人垃圾。供应链后置，不启确认组/S3或生产。

2026-11-19 6.DX零调用数字消费修复：[结果与真实边界](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-number-consumption-20261119/result.md)。原owner识别数字标点后同一行填充空格、明确财务表/多列科目行独立括号负数，保原文/偏移/raw/value，不跨列拼整数或猜单位/主体。DW四个旧拒绝均复现，新本地检查4/4通过；原seed hash匹配初核输入，原final边界接到6候选批次（4恢复+2原采纳），0新模型/0采纳，不冒领旧两个final。259直接/0跳过、3长入口未重跑，73.46秒，448受保护文件及原API20条不变；strict/Review/编译和本人临时库清理。下一DY仅原6候选批次一次真实再核已有具体待批卡，不重抽/新修订/借DW余额或启生产，供应链细项后置，旧S1/S2/DU/DW失败保持。

2026-11-19 6.DW限定真实观察1/1已结束：[中国平安部分画像与缺项](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pingan-source-validation-20261119/result.md)。原入口选章/正文及初核→一次修订→最终核验完成，22原对象有限独核后交20可读/31指标、2源参考，2修订实际采纳；另4数字补充被本地原文检查拒绝未送final，集团收入构成和保险投资机制仍不足，原core_complete=false不改绿。6物理/1恢复，账本376666＝137108已知供应商total＋239558未知预留、费用unknown；1546.113业务秒，初核第一次1001秒对端流异常非1200秒到限，唯一重试成功。query/export/新实例与API一致，源码/配置冻结不热修，必要一套后清本人运行/准备/重复导出；旧S2/DU失败、旧根和生产边界不改。下一先零调用共性修PDF数字内空格/括号负数及错列/主体负例，不付费重抽或把旧两个final套给四候选。

2026-11-19用户call_12f93ef5002a4eaeae7775fefe895984已明确批准6.DW中国平安601318.SH一次修正版全新原TaskService。仅公开2025年报/派生稿给既有官方DeepSeek与Scorpio/Grok high，6000秒/1000000保守账本/10物理含3恢复每逻辑1、高阶1200/逻辑2450及Flash600；无价unknown/有价限10元，不承诺人民币总额。复用993c7447的131离线验证和清理，源/实际接线/同联网DNS/TLS核后冻结并占用1/1，未载旧导航/语义/人工参考，不热修或借6.DU余额；原失败/成绩保留，不启其他公司、确认组/S3/充值/共享配置或生产。实际结果写workpaper-pingan-source-validation-20261119，交内容/缺项/API/有限源核及资源，一套必要证据后清本人垃圾。

2026-11-19 6.DV离线入口修复已交：[行为与验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-section-isolation-20261119/result.md)。新v6排年报页码行后的伪章节标签，边界不可定位的候选明确未读/保其他源，祖先去重不吞可读子节；旧v5/更早编号及严格失败保持。中国平安原导航仅本地校准，严格错误复现，局部隔离后8节13有源页可读；不是新选章/公司画像。131直接通过/0跳过、旧S2/DU及三套研究根412文件hash不变；0新模型/生产，当前5家画像和旧失败/成绩不改。下一仅6.DW中国平安一次新真实观察已合并询问，明确批准前不发送/借旧额，不启动确认组/S3；供应链与次要明细不追补。本人工作根/测试库/日志在必要证据一套后清，正式源/缓存/原件/并行保护。

2026-11-19 6.DU六家已见定向回归结束：[五份真实画像与一失败](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-six-issue-regression-20261119/result.md)。6/6名额已用，五家基础三问有实质说明并有限独核，交161可读对象/272指标、五API与三读一致；中国平安页脚伪章节导致抽取前边界失败，不借旧稿补成功。106对象有限独核，模型18意见/17不同对象修订另核，5独核错误隔离/1源参考；不推算全167或整20家99%。26物理/0恢复/622504均已知供应商total与账本、费用unknown，组监督1355.304秒，人工另计；源码冻结未热修，运行库/本人准备与重复导出清理。原assessment、旧S1/S2失败与原API不改，不授权确认组/S3/生产。下一仅优先原章节owner通用修页脚伪标题与单候选失败隔离，用保存导航离线验证，不全池重抽或追供应链细度。

2026-11-19用户call_43e9ac2a40424942817b01d969940918已明确批准6.DU六家一次同版限定回归。名单/公开材料/原TaskService/官方DeepSeek与既有Grok high及每家6000秒/1000000保守账本/10物理含3恢复每逻辑1、组并发4/12600秒/6000000/60，高阶1200物理/2450逻辑与Flash600均按原询问生效，费用无价unknown/有价每家10元、不承诺人民币总额。原12直接回归与六源准备复用，只核hash/接线/同联网环境后冻结整组执行，不热修/加窗/第七家/确认20家或生产；18基础问题仅本地审核，原S2失败不回算。当前结果继续写workpaper-six-issue-regression-20261119，结束交实物/剩余缺项/实际用量及清理；下方待批记录保原时点。

2026-11-19 6.DU已进入六家定向回归准备：原12审后稿当前源坐标/索引/分级读取与三读397条603指标成立、原hash不变，六家正式源/全文分类/索引就绪。新的具体预算已整卡询问，当前0新模型/0正式入口、待明确批准，不借旧20额度；详当前change/company-profile-six-issue-regression-card.md及workpaper-six-issue-regression-20261119/readiness.json。六家已见开发回归不计S2未见或改首发，供应链可选，原18基础问题仅本地审核；原阶段质量/停止/确认组/S3/生产权限保持。必要证据一套后清本人临时导出/准备副本，正式源/缓存/旧API/attempt及并行保护。

2026-11-19 6.DT离线工程收口：[源恢复与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-recovery-20261119/result.md)。修全文后缀、无编号经营标题、数字伪标题/重复页脚及局部layout/丢标题；中信349字符主营包、申万原导航14页7592字符包可读，原生降级的表格列关系仍未核。JSON恢复仅增强实际语法提示，不自动补值/加额度；旧导航按原编号策略，广州原TaskService候选三读恢复。最终146定向通过/1已证基线时序排除，另1缺项边界通过；原16份raw/API不变，0新模型/业务入口/外传，不新增完整公司或准确率。旧S1/S2未通过及确认组/S3/生产边界保持，下一真实观察须另有冻结与限定授权，不自动全池重抽；本人临时根核齐清理，正式源/缓存/attempt/旧根/并行保护。

2026-11-18 6.DS固定20家一次观察已结束：[实际交付与未通过结论](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-first-result-20261118/result.md)。20/20名额已用、未启动0；16有内容，基础完整候选至多14/20，基础60问最有利上限45/60=75%而非已评分召回，未达18家/95%。9家227对象有限独核（1错隔离/1重复不展示）不推算整组准确率，正式400补充样本与99%未评/未通过，已明确失败不再追全量精核。原writer新研究根交473可读对象672指标，query/export/新实例及ASGI16个200/4个404一致，缺项/来源/模型可见，不改原assessment/review或旧S1。88物理/5恢复，账本2532366=2258552已知供应商total+273814未知预留，费用unknown；监督2962.918秒与准备/人工核查分开。来源标题误拒、局部layout整包失败和JSON恢复无效优先离线共性修正，浙江预检未收口是本轮准备遗漏；不自动重跑本20/确认组/扩S3或生产。权威一套后清本人准备物与重复导出，正式源/缓存/attempt/旧根/并行保护。

2026-11-18用户call_89c674c003064ad9a482245cd4ee39f4已明确批准6.DS新阶段与原固定20份一次限定验证：现有12家审后研究交付作为开发阶段退出依据，旧S1失败/旧资源不改，不补跑12家，S2新观察从0/20起。仅这批采用每家6000秒/1000000保守账本/10物理含3恢复每逻辑1、高阶物理1200/逻辑2450、Flash最多600，并发4、组30600业务秒/20000000/200物理；原95%核心宏召回/99%已审准确率及已知底线零外放不降，供应链可选。原TaskService/现有官方DeepSeek与Scorpio/Grok high，仅公开所选章节及公开派生稿；先核未见/来源、独立冻结主干参考，再同版执行，冻结不热修，同核心根因连续两家停未启动。无追加窗/第21家/充值/共享配置修改或生产，无价unknown、有价部分每家10元，不承诺人民币总额；逐公司实际内容/缺项/首发/资源另交workpaper-s2-first-result-20261118。审批前提案保原时点，不能据此改旧S1为通过。

2026-11-18 6.DR风险消费/资源本地补证完成：[结论及待裁下一阶段](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-risk-resource-closure-20261118/result.md)。六类两例为9真实已发生意见＋3受控方向负例，21原owner消费路径/三读与97既有单元格验证合118通过、41.48秒，受控不冒充模型检测或全部正式负例。原13账本62物理/2032714已逐发送核对，1654882已知total/377832未知预留和费用unknown保留；11单次491.869—749.274秒，浦发两入口1465.407分列，9家超旧120000不据此重抽。原397/603与53限用、旧S1/成绩/资源不改。下一已合并询问“现有12家审后退出开发、转原固定20家未见验证”的前瞻阶段/资源裁决，未批准不放行或发模型；原20来源hash可复用、v61身份不可复用，S2观察仍0/20。本人15.91MB用例及过程物收尾、正式源/回执/研究根/并行保护，0新模型/外传/生产。

2026-11-18 6.DQ独立源审已完成：[范围、局部错误及审后读取](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-sampled-source-audit-20261118/result.md)。236固定补充样本为196支持/40有源限用，另核剩余52发现海泰F13/F14结构化毛利率增减方向错误；与175复用判定合计覆盖当前原399可读对象，344支持/53限用/2错误分列，不当首发或全报告准确率。两错沿原owner隔离，独立研究根company_profile_audited_20261118交397可读记录603指标、原12股API/目录/三读成立；旧399快照/原70与133/模型incomplete/源参考保留。当前保存稿的独立内容审查不再列为未完成，仍余适用实源正反及正式资源/阶段联合合同；S1未通过/S2生产不放行，不自动重跑或扩公司。0新模型/外传，35直接23.66秒与48坏绑定拒绝通过，沙箱等待中断分列；本人临时导出/脚本/中断用例清理，必要实物仅一套。

2026-11-18 6.DP有限验收已结束：[逐公司用途与剩余证据](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-finite-acceptance-20261118/result.md)。当前12家399可读记录/609指标、172独立内容hash绑定/227仅模型核，九家17页风险定向另核3条有据；旧70条件69支持/1上汽细项缺口不改分母、不算全报告召回。十二家分级基础研究交付可继续，海泰incomplete/两银行源参考等限制保留；正式全组质量/适用正反及资源联合证据未齐，S1仍未通过、S2/生产不放行。共同63源码路径hash一致，不能再以版本变化自动重抽；两资源档与浦发后段/旧失败分列，相关累计62物理/2032714账本＝1654882已知usage＋377832未知预留，费用unknown不算达标。本轮0新模型/联网/业务写入，不追细供应链或改历史133；后续仅补未覆盖独立审查和适用风险、另裁前瞻资源/阶段合同，不自动重跑十二家。本人无临时库/脚本/源副本新增或残留，旧源/API根及并行保护。

2026-11-18 6.DN原八家已按批准范围结束：[余四及当前12家研究读取快照](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dn-remaining-result-20261118/result.md)。余四provider2450真实接线通过、20物理/506939usage/0恢复、128可见记录180指标；海泰复核incomplete和其他开放意见不改绿。八家累计40/1061508、257记录387指标，43基础条件支持/1上汽产品细项缺口、32采纳另核；不改原首四620或两资源版。原绝对截止与总预算不重开，旧失败/首发/S1不回算。零调用以原writer归并当前12家399记录609指标、API12 GET/read owner/三读一致；是研究读取可用而非12新首发/全准确/生产接受。清本段11311157文件字节，下一先实际消费/按缺项精读，不再自动全池重抽。

2026-11-18用户call_91b3de3aa24d4b6e9b86bfce5b6c56d3已允许仅未启动四家纠正operator接线并继续。新provider实际构造上限2450，真实adapter至LlmRequest三阶段边界检查2450（旧620反例保留），同一联网环境重新冻结；余上汽/中视/海泰/开创四个原名额启动，继承原绝对截止及已用20物理/554569账本，不追加窗口/预算。业务源码/提示/共享配置、原首四结果不改；资源接线两版分列，不拼整八资源同版或S1，实物在workpaper-dn-remaining-result-20261118。

2026-11-18 6.DN当前执行4/8：[四份新画像/API及限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-eight-long-wait-result-20261118/result.md)，129可见记录207指标，24已运行基础条件及19真实采纳另核，剩余20条件未执行。每家5物理/0恢复，整组20/554569供应商total及账本、费用unknown；前三家review completed，广州completed_with_open_findings，2拒绝原对象未入普通API。发现本人operator构造上限620覆盖2450/1200，已停新派发、在途原样收尾，余四未启；不能记长等待或全八资源合同通过。未热修/重跑，未启动四家仅改接线后新冻结的方案待一次明确确认，不加已批准总预算或名额。清16117680文件字节，旧源/失败/成绩/API及并行保护，生产不启。

2026-11-18 6.DN已获用户call_69ea53a902d94805875806c0f6ddc43b明确批准，仅原未启动八家各一次当前同版新入口。原44独立基础条件与正式源复用，不给模型参考，不把补充项变必填；官方DeepSeek＋既有Grok high，任务局部高阶物理1200/逻辑2450、Flash物理600，每家6000秒/1000000保守账本/10物理含3恢复每逻辑1，最多并发4，整组12600秒/8000000/80。冻结不热修，重复同核心根因两家停未启动、不可隔离核心污染封发送；不重抽前四/续旧额/新增公司/生产，不拼旧首发/S1。真实结果在workpaper-eight-long-wait-result-20261118，结束按实际内容/缺项/API/资源及清理交付。

2026-11-18 6.DM限定后继已完成：[浦发真实纠错闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pudong-long-review-20261118/result.md)。原53候选完成初核/一次合并修订/再核，7项仅业务范围修订均另核PDF，46项未变；3物理/0恢复/152824供应商total及账本、772.295业务秒，初核674.174秒超过旧600但未达新1200。新API研究根51可见记录89指标、44已核7限用2仅源参考（限制保留）、8类缺项及真实模型可见，GET/read owner/两组三读成立。旧失败/费用/首发S1/原API不改，不报全53人工准确率或全十二家通过；未启余八/生产。清本人2373588文件字节，后续以批量为主，不追浦发可选细目。

2026-11-18 6.DM已获用户call_d305b0c1d2084a88bc084c237992fd93明确批准，按原TaskService接续浦发53候选源核，不重抽或启动余八。高阶物理1200/逻辑2450、整体6000秒/1000000保守账本/6物理含3恢复每逻辑1，仅本任务生效；已在获准联网环境核DNS/TLS并冻结，实际结果另记。旧失败/费用、两项源参考及首发/S1不回算，生产不启，下方准备时点记录保留。

2026-11-18 6.DM按用户“等待时间可以再放长些，继续”备浦发保存稿延长等待复核（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-pudong-long-review-20261118/readiness.md，仓库未收录）：53候选/原源/作者及失败前seed hash一致，第一边界仅review、identity逻辑2450；零新模型，不重抽或分包。拟Grok物理1200/逻辑2450、总6000秒/1000000保守账本/6物理含3恢复每逻辑1，旧失败及两项源参考保留，原默认与S1不回算。具体新外传/预算已合并询问、未批准前不发送，不续6.DL或启动余八/生产。已实现的先保存待核稿能力复用，必要快照后清本人准备物、保护源/缓存/旧根与并行。

2026-11-18 6.DL已按首四家条件结束：[四份新画像及有限源核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s1-current-result-20261118/result.md)。执行4/12，林海/黄山/同方完成真实初核→修订→再核、12项采纳另核原文；浦发53条候选已成稿但初核620秒逻辑到限，一次恢复未完成，余八未启动、不借余额。当前26/26已运行基础条件有据，其他44未执行；77对象有限独立支持、2银行范围未收口仅源参考，不报全体准确率或全负例通过。研究版142可见记录222指标及4家API/三读成立；不据此记正式S1通过、扩S2或启生产，旧133/0/12及旧常规结果保留。19物理/1恢复，保守账本818382＝已知供应商usage440550＋未知预留377832，费用unknown；冻结期间源码/配置未改，清本人20357236文件字节，源/缓存/attempt/旧API及并行保护。主要余项是长稿复核包与恢复安排，不是字段补满，不再自动重抽十二家。

2026-11-18 6.DL用户已明确批准call_bb5fcfd1f294440883000e279d077def“批准6.DL及仅本批双模型资源档”。仅本批S1按每家1800秒/500000保守账本/10物理含3恢复每逻辑1、并发4及整组7200秒/6000000/120执行；有价部分每家10元、无价unknown，不承诺人民币总额。新合同基础条件70项已在首个调用前独立冻结，规模与重要明细作为优先/建议补充，不删改历史133或降低90%/98%及底线。先林海/黄山/浦发/同方四类4家，成立后同合同余八；不热修、追加窗/第13家/充值/共享配置或生产。旧900/120000/16及其历史失败保留，不称原常规达标；下方待批准记录仅为授权前状态。本批结束按实际质量/适用正反/资源裁决，不自动放行S2/生产。

2026-11-18 6.DK已完成[十二家当前交付收口与下一同版合同](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-batch-acceptance-20261118/result.md)：12家/13轮、371可见记录/524指标都有基础研究描述；这是复用现有真稿与独立审核的可读性结论，不是新准确率、同版首发或正式可用评分。历史S1未通过/0/12保留，不等于零业务产出。正式剩余仅当前完整同版链、唯一对象质量/适用正反与资源联合证据，不再列五项可选细目为前置。下一6.DL拟原12家一次当前全链，先四类4再同合同余8；拟仅本批采用双模型1800秒/500000/10资源档（并发4、整组7200秒/6000000/120），须新外传/预算及资源政策明确批准才生效。未批准前旧900/120000/16和正式质量门槛不变，真实启动0/12，不自动扩S2/生产。旧133/后继分和unknown费用不回算；必要源/现有API根保护、本人临时物收尾。

2026-11-17 6.DJ已批准的上汽真实精读1/1完成：原enrich入口新增6条目标记录（独立核6，含2与旧内容重叠），关键补回汽车电子/柴油机及主体；原33条不变，API现2轮39条，细清单/用途仍未获取。5物理/91608供应商usage/0恢复/unknown、330.07业务秒，修订1条范围过宽表述并经真实最终再核接受；不是新增首发公司或旧133重评分，S1仍0/12、生产not_authorized。原源/模型/失败及清理见当前change/workpaper-saic-enrichment-result-20261117/result.md。本卡用尽，不继续上汽或扩读华域，下一回整体研究交付和批量验收。

2026-11-17 6.DI新增十二家真实稿API研究读取实物，365事实/524指标沿原writer/read owner逐家一致；原稿/事实/模型及旧分数不改，五项重要补充的未获取说明可见。仅证明读取与范围表达，不是新增模型、同版首发、准确率或S1。30直接20.03秒通过，旧慢失败以基线最短路径分列。下一上汽单次有界补读计划已备，具体预算未批准不发送；生产仍not_authorized，见当前change/workpaper-api-delivery-result-20261117/result.md。

2026-11-17补读适用说明：首读和按指定股票主动发起的后续精读分列，每轮保独立来源/模型/审核和预算；API可以展示累计有源研究内容，不将跨轮结果拼成原同版首发成绩。补读绑定同报告原工作ID/hash，未核、冲突和剩余缺项明确；新增同维度内容不自动计原条件通过。批量首读不以精读补满为前置，正式评分/扩样/生产许可仍单独评价。

2026-11-17用户接续：按产品总需求§3.2.4执行“重要但非必填”。要素缺项明确标“未获取成功/建议获取”，不单独拒绝基础画像或自动追加调用。上汽零部件子类、汽车金融细目、并列营业收入科目，以及广州营业收入科目和金融小项，均作为建议补充；它们不是否定现有主营/产品服务/收入机制及规模描述的理由。下述§4公司分级与§4.1核心条件用于各自冻结的正式评测，不是当前研究画像的逐项交付门槛；今后新冻结合同须将基础问题与重要补充分列，补充项不进入基础完成强制分母。旧133项和所有原成绩保留，不据此次政策回算S1；正式批次质量、资源和生产授权另行评价。

2026-11-17 6.DF完成[当前分级研究交付及有限验收](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-export-result-20261117/result.md)：原owner已导出十二份research_profiles.json，365可见事实/524指标；4待核仍限用，七个禁止/重复项无事实载荷。原133后继123/9/1、微92.48%/宏92.16%，10家仅达90%召回参考，上汽7/10、广州10/12未达；准确率不能从分级计数推算。正式同版首发/适用负例/完整资源及费用证据仍未通过，S1保持0/12、S2/生产未放行，不改本计划阈值/旧首发。本轮0新真实模型，完成原writer十二三读、27项相关验证和清理，不为次要尾项重抽。

2026-11-17 6.DE后继结束：[当前十二份研究使用版](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-three-final-source-review-result-20261117/profiles.md)。原三份修订批次12候选真实最终接受，其中5个程序误拒目标均独立有据，1重复不多计、4项新增独立信息；金融范围组合另仅源参考。当前133核心后继123支持/9部分/1缺失，旧首发及DC原分不改，不据此自动计S1或放行S2/生产；资源新3物理/68237供应商usage/0恢复/unknown，原初核/修订/旧用量另保。当前仍是显式分级研究交付，正式同版首发、适用负例及资源门槛按本文，不为尾项继续加窗。

2026-11-17 6.DC后继源复核已结束：[十二份当前使用版及有限核源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-final-source-review-result-20261117/result.md)。12/12有稿、47真实采纳修订独立45支持/1源参考/1隔离；当前133核心121支持/9部分/3缺失只作后继内容对照，不重算6.CT首发或改变本计划门槛。34新增物理/1097696供应商usage/0恢复/费用unknown，原选章抽取及旧费用另保，未评估负例/未核范围不默认通过；正式S1仍0/12，S2/生产未放行。下一优先复用保存候选解决直接消费误拒，再连续推进正式验收，不追单家公司可选尾项或重抽十二家。

> 类型：requirements；版本：2（LLM主导纠偏）；制定：2026-10-16。
> 本文是后续公司画像验证的数量、质量、补救和进度唯一计划入口，细化产品总需求第27节；职责与交接仍遵循`ab_role_development_workflow.md`。
> 当前[实施交接§258](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#258-直接实施v9章节底稿与两家公司真实交付)：用户已授权本会话直接实施和现有池并发开发；上汽人工参考1/1、上汽及浦发真实结构化底稿2/2已交，原TaskService/writer/query/export三读一致，均pending而非正式可用评分。旧三家窗口、S1/S32原成绩不改；每轮先清后做、交付后清本人过程物。§257及以下旧日期化零调用限制只属其原轮次。

## 1. 目标与完成边界

2026-11-17 6.DB完成同一主体契约与十二份源复核准备（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-final-quality-readiness-20261117/readiness.md，仓库未收录）：四阶段/字段Schema统一，prompt v19/review v10；167相关通过，另64兼容通过及4旧版本断言更新后单独通过。12旧稿/371对象序列化字节与原值/hash不改，201原页源绑定后到首个新review请求主动停止，无新模型/回执/TaskService整链成绩；六风险程序已证与语义待证分开。临时准备脚本6868字节核快照后清、测试finally未量不虚加，旧源/缓存/attempt和既有并行保护。6.DC只拟现有十二稿同版源复核/必要一次修订再核，真实0/12且尚未批准，不重跑选章抽取、不自动计S1/扩S2/生产。

2026-11-17 6.DA完成十二家有限验收裁决（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-graded-delivery-result-20261117/acceptance.md，仓库未收录）：现有显式分级研究阅读可保留，正式S1不通过、S2不放行、生产not_authorized；原CT133核心112/8/13及333对象326支持不改，7家仅达到90%/98%两项数值参考，不称正式可用7家。后段改善不拼同版；直接核8原页新增F14分行业metric误标集团的独立source_only决定，原值/模型/raw不改，其他11家投影未变、12家原writer三读一致。当前327已核/33限用含5待核/5源参考/5隔离/1重复；本轮0新模型/探针/外传/数据库/TaskService语义，清本人5978325字节，旧源/缓存/attempt和既有并行保护。有限验收已结论，不再把供应链尾项或展示开发作前置；最终同版正式质量/适用风险及资源仍须按原门槛，不自动新付费或扩S2。

2026-11-17 6.CZ已交[原查询/导出的事实级研究分级](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-graded-delivery-result-20261117/result.md)：原writer/ReadService对12保存真实稿持久三读一致，371对象中327普通已核、34保真限用（含6待核）、4仅源参考/5隔离/1重复单列；模型源核、独立源核与待核依据可见，原值/raw/实际模型/旧hash不改。180相关55.72秒及末端兼容复验分列，原scope/hash、坏项不外放、近似限用及限用待核计数已证；0新模型/探针/外传/数据库/TaskService语义，不能作新模型质量分或S1。三读回根清17883216字节，脚本/计数副本核齐后清，旧源/缓存/回执/attempt及既有并行保护。研究分级接通不等于正式接受，accepted/core/S1 0/12/生产not_authorized仍保持，下一仅有限正式验收，不再展示层或供应链尾项循环。

2026-11-16 6.CY零调用交十二家当前研究预览（company_profile_research_preview.md，仓库未收录）及发布差距（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-delivery-readiness-result-20261116/release-readiness.md，仓库未收录）：9 CT/2 CV/1 CX，371原对象/533指标中摘录266，5坏项屏蔽/4源参考单列/1重复去重，原模型7 completed/3 open/2 incomplete不是等级。12源与审核hash/266原句引用/6反例/链接、strict/diff通过，0新模型/外传/数据库/pytest；清本人14701字节脚本，旧源/有效缓存/原件/attempt及既有并行保护。runtime workpaper仍固定未正式接受的corefalse，不据此否认有内容，也不直接改true；下一主线原owner的分级研究交付及正式接受边界，再核最终同版质量和完整资源。原CT133核心112/8/13不与后段拼分，正式S1仍0/12/生产not_authorized；本卡不新增付费或另造门槛。

2026-11-16 6.CX获明确批准后广州唯一后段1/1结束：[主要收入结构补回与有限审核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-guangzhou-review-result-20261116/result.md)。初核/一次修订/最终再核真实3物理109319供应商total usage/0恢复/unknown、500.396工作秒，26原对象不变、2纠错2新增成30对象63指标。4模型采纳项独立3支持/1限定，“一次性”不当直接披露，主要收入构成与F30修正有据；多列6个原隔离ID仍incomplete，不算全30准确、完整同版新处理/S1或生产。三读/源坐标/冻结hash与原件保护成立，87直接36.15秒及strict/diff通过；清本人2557874字节及其他finally未量，旧源/缓存/attempt与并行保护。当前不续广州窗口、不追可选细度，回到十二家现有内容整体交付/发布条件收口；正式S1仍0/12/生产not_authorized。

2026-11-16 6.CW零新调用交[广州待核画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-format-consumption-result-20261116/result.md)：保存的真实坏JSON只做有限容器标准化，原TaskService/源检查/writer保28/34对象、隔离6，三读一致，原抽取rejected/作者/hash/usage不改。独立有限核主业/收入及F30，勾选不适用不扩大为无变动；主要收入构成仍限用，未二次审核，不称28准确或新增真实模型成功。53直接20.66秒、入口1项59.80秒、234相关兼容213.37秒通过（重叠不加总），strict/diff通过；已量清本人2190520字节，其他finally清未量，旧源/缓存/回执/attempt与并行保护。S1仍0/12、生产not_authorized；本地卡结束，不借CV余额或自动新增外呼，下一仅候选级有界复核另授权，不重抽十二家或追可选细度。

2026-11-16 6.CV获新整卡批准后3/3限定真实后段已用完：[两份限用画像与广州失败](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-continuation-result-20261116/result.md)。上汽/海泰各修订/最终再核，模型共采纳3项/拒1项/minor未决1项；独立核采纳项仅1普通支持、2需屏蔽或仅原文参考，不因模型accepted或流程状态报全对。上汽主要收入补充与CU恢复信息重复，不造新召回；广州2次有反馈仍原样坏JSON、无稿，不追加窗。新6物理/159361供应商usage/1恢复/unknown、业务墙钟121.601秒/监督170.177秒，旧账分列、三读/源坐标/冻结源码配置不变，开发硬限内不自动计正式S1/生产。复用ea812687有效测试、本轮无新pytest；本人7606657字节清理，正式源/有效缓存/CT-CU原件/attempt及既有并行保护。下一停止可选细项和同样格式付费重发，广州先零调用评估不添删业务值的有限格式标准化，不临时放宽本卡合同。

2026-11-16 6.CV工程接续就绪、真实0/3：原初核→修订/再核、原选章/坏JSON→成稿（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-continuation-result-20261116/readiness.md，仓库未收录）。三份CT原输入仅离线到首个新发送边界，30项接续正反/磁盘篡改/原writer三读、155源/复核接续及74其他画像分别通过（重叠不加总）；显示限定重新绑定幂等，不改旧hash/成绩。0新模型/网络探针/可发送绑定，三家新有界授权已一次询问，批准前不启动真实窗口；不算新增纠错成功或正式S1，生产未启。本人测试根finally清、体积未量不虚计，正式源/缓存/CT/CU原件/attempt及既有并行保护；只待必要真实后段，不再全组重抽或扩修时序基础设施。

2026-11-16 6.CU已交[主要收入构成保留与复核局部消费](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-local-consumption-result-20261116/profiles.md)：0新模型，复用CT原响应经实际网关/原TaskService和writer，上汽36对象/三项意见、海泰27对象/两项意见三读一致；上汽7个有据金额展示对象不再误删，同时原复核指出的F23/F30退出正文。单位展示仅依同主体期间的原值和明确源单位核算，舍入有程序限用说明、原精确指标不改；无合计指标的F19仍隔离。两家均因没有保存的修订响应而受控停止、incomplete，不算真实纠正。广州原坏JSON重放仍失败，但原允许恢复现在带具体格式反馈，不本地补写或增加次数。127源/复核直接、74其他画像直接、88网关/预算/流式、两入口及广州1项分别通过（范围/版本见本轮result.md）；扩展时序套件未全过，两项在HEAD基线复现，不以删断言改称通过。S1/生产及CT原成绩不改；本人已量4280216字节测试运行根finally清，旧源/缓存/回执/attempt及既有并行保护。下一只考虑必要真实修订/再核的新有界授权，不再整批十二家重抽。

2026-11-16 6.CT已按整卡批准完成十二家v18新入口：[十一份新画像与广州失败](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-twelve-explanatory-core-result-20261116/profiles.md)。7家复核completed、2家仍有开放意见，上汽failed、海泰incomplete；浦发三项主要净收入本次已入稿、海泰已成业务稿。原133核心112支持/8部分/13缺失；333输出对象独立核源326支持、7缺陷，派生预览局部禁用或仅源参考，原query/raw不改；185补充目标全核，六类实际风险与未运行负例分开，不造全报告准确/召回。50物理/1238665供应商usage/1恢复/unknown、业务墙钟1372.653秒，开发硬限内但3家超常规120000，S1仍0/12/生产not_authorized。无源码/共享配置修改、无组内热修/追加窗，本人34261553字节清理完成，正式源/有效缓存/旧结果/attempt及既有并行保护。下一仅建议合并零调用修正格式、复核意见局部消费和金额保真三个现实断点，复用保存响应、不再整批付费重抽；新真实接续须另有界授权。下列6.CS等保留原轮次身份。

2026-11-16 6.CS已交[通用主次校准](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-explanatory-core-result-20261116/result.md)：prompt v18/review v8优先完整主要收入构成、尊重自主特色但关注具体解释价值，勾选状态保披露范围；不新增结构/行业规则或付费阶段。183直接46.50秒/3长入口不重复；四份6.CR原raw与正式PDF经过原网关仅替外传输重放，145对象230指标/原处置和三读不变，旧原件hash不改。这是工程兼容、不是新模型选材效果，模拟计量不作真实资源分。0新模型/探针/可发送绑定，S1仍0/12/生产未启；已量清本人4291271字节，失败/pytest临时根退出清理体积未计，原源/缓存/回执/attempt及既有并行保护。下一6.CT十二家同版新回归草案和合并有界授权已询，确认前不发，不再单家补句。下列6.CR及更早结果保原轮次身份。

2026-11-16 6.CR四类当前同版真实观察4/4完成：[四份画像与有限核源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-features-result-20261116/profiles.md)。原TaskService全新五阶段、三读一致；130基础/11可选供应链/4自主特色，共145对象230指标，不作准确率。17模型意见实际纠正/补充13、隔离1、未决3；独立核源另禁用黄山F-MC-02，派生预览144对象，原query/raw不改。特色有源但选材偏明细/荣誉/口号，同方未单列不失败；浦发完整收入表已读但手续费/其他净收入明细仍漏，不冒称收口。20物理/515480实际usage/0恢复/unknown，业务墙钟647.714秒、中位556.53秒，开发限内但3家超过常规120000。无源码/共享配置变更、组内无热修，S1仍0/12/生产not_authorized，正式全组质量未评估。复用181有效工程回归，本轮真实入口/坐标/hash/资源直接核验；必要证据一套后清本人库/准备副本/日志/脚本，源/缓存/旧回执/attempt及既有并行保护。下一只做共性写作取舍与本轮质量收口后再冻结十二家回归，不为单家补句或特色条数另付费；新的模型范围另授权。下列6.CQ等是原轮次时点。

6.CQ按用户最新要求接通“基础下限＋自主特色”：[工程结果与示意](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-company-features-result/result.md)。八要素不变，可选company_features复用同一事实/来源、二次审核/一次修订/最终确认、原owner及query/export/CSV/Markdown；缺特色不失败，坏特色局部隔离，特色不能替缺基础。181直接通过45.84秒、3长入口用例未重复，五阶段实际网关仅替外传输/三读成立；11旧稿形状与hash输入不变。3有源例子是已有真实LLM事实受控重排、非本轮新发现或新增复核。允许小错/不确定限用和必要局部修复，不追全绿，不自动改正式阈值、S1 0/12或生产not_authorized。0新模型/探针/可发送绑定；下一只拟6.CR制造/服务/银行/多板块四份同版真实观察，已合并询新限定授权，批准前不发。本人5167字节脚本快照后清，正式源/缓存/旧结果/尝试及既有并行保护。

2026-11-15 6.CP落实通用信息架构与采集取舍：[工程结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-generic-core-result-20261115/result.md)。八要素schema不扩，主营/产品服务/变现为主干，公司收入/主要构成与经营角色优先，供应链和次要明细不追齐；prompt v16/review v6按独立核心事实和重要性处理。通用伪标题/显式财务零义源约束经本地12份正式PDF与CO保存材料校准，源包11/12→12/12，旧365对象只隔离已知sm-02、其余364不变；非新模型/未见泛化，不改CO真实失败。164首轮及后继14定向/74直接通过（重叠不加总），原入口/网关/三读与旧读兼容已覆盖，局部警示误拒已修。正式质量、S1 0/12与生产not_authorized不变，0新模型/探针/可发送绑定；必要一套后清本人脚本，源/缓存/旧证据/尝试及并行保护。后续应验证通用主干真实效果，不逐公司补尾项；新真实范围另有界授权。

2026-11-15 6.CO经用户明确整组批准，十二家同版全新入口12/12结束，交[十一份新画像与有限审核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-twelve-current-version-result-20261115/result.md)。海泰本地章节边界失败，其余11家真实初核/一次合并修订/再核；正文330事实583指标，含可选供应链365对象596指标。57物理/1519919实际usage账本/1恢复/unknown，业务墙钟2007.124秒；6家超原常规120000，开发硬限内不等于常规资源通过。42意见实际纠正/补充、2隔离；美尔雅sm-02空栏写成“无收入”由独立审核禁用，旧query/模型回执不改。原133核心作111有内容/8部分/13缺失/1不安全对照，不是正式召回；补充唯一对象/疑点、六风险及全组独立源准确未全评估，S1仍0/12、生产not_authorized。整组不热修/载旧语义/追加窗；下一先零调用修读源边界、核心复合事实连带丢失、空栏肯定化三类共性问题，不补满供应链/次要数值或逐公司重抽。本人库/准备副本/日志/operator必要一套后清，源/有效缓存/旧结果/attempt及既有并行保护；清理实数见本组cleanup.json。

2026-11-15 6.CN只读既有12稿交研究预览（company_profile_research_preview.md，仓库未收录）：从502事实/719指标摘录225个公司-fact唯一对象，文字/指标/章页版本与原件一致，7真实稿/5受控读回及最新失败明确分开；不是新增12家或同版成绩。上汽mc-02已知误述不呈现为结论，原件不改；原133核心参考及有效回归复用，不重新造分母/平台。正式全组质量、补充抽审/风险、常规资源和生产仍未评估，S1仍0/12，0新模型/探针/绑定。下一只拟6.CO原12家一次当前同版完整入口及末端内容/质量/资源结论，新的合并有界授权前不发送；不继续单家补句或追供应链。本人脚本一套必要索引/核查后清，源/缓存/旧结果/attempt及并行保护，未重复旧清理量。

2026-11-15用户新批准6.CM后，仅开创1保存候选真实final1/1完成：[32事实/54指标](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-kaichuang-candidate-final-20261115/profiles.md)，review-add:F001获实际接受、原31对象/作者不变，原TaskService三读一致。新1物理23054供应商total usage/0恢复/unknown，153.440业务/26.580准备秒；原89133继承，旧修订schema拒绝和CK0/4不追改。新增13指标/正文有限核原主营分析物理11页，未全32真值核验，不造准确率/召回、同版首发或S1，生产not_authorized不变。源码/共享配置及原件hash相同，复用CL108+6有效回归、无新pytest；权威一套后清本人库/监督日志/operator，正式源/缓存/旧结果/attempt与并行保护。此卡外呼用尽，不追加开创补句或跑浦发/新公司，下一按现有画像核心内容和发布条件整体推进，不为细枝末节再开付费窗口。

2026-11-15 6.CL零调用收口：[浦发正确营收保留与开创待核修订](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-preserve-core-result-20261115/profiles.md)。纯补充遗漏独立关联，不撤正确原事实；另有真错仍隔离。浦发原TaskService读回31条、恢复原RM-02/03，开创原31不变/1原修订13指标到final前明确停，两家三读/原初稿hash/原件不变。108回归23.81秒、6边界3.92秒通过；不称新真实闭环/S1或全62条准确，旧CK0/4及费用unknown保留，生产未启。已知/重复目标和数值/来源门槛不松，供应链与银行次要补充后置；一套必要结果后清本人库/脚本，不重算CK垃圾。下一只拟开创已有1候选限定final，新明确批准前不发送、不重付前段或扩公司。

2026-11-15用户批准6.CK四家入口4/4结束：[真实内容与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-concentrated-source-result-20261115/profiles.md)。海泰/开创/浦发3真实稿、黄山正文前本地边界失败，完整修订闭环0/4；原97事实/148指标不是准确率。13物理/365532实际usage/1初核恢复/unknown，680.710并发秒，未到开发硬限；不借余额。44窄核心按真实内容/隔离对照及有限核源，不造正式S1或全稿准确/召回。组末冻结原结果后零调用修预处理伪标题及复核同目标多意见；黄山31,208字符供源、海泰14意见→12目标→25独立事实限用原writer三读成立，均非新真实闭环。下一先保存响应上收口修订消费，纯补充遗漏不应撤掉正确原收入；不重抽全组或追供应链。S1仍0/12/生产不变，旧失败不改，必要一套后清本人库/副本/脚本，源/缓存/attempt与并行保护。新真实调用须新的明确范围，不由此段授权。

2026-11-15新批准6.CJ上汽1/1已结束：[35事实/64指标及独立限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-compact-core-result-20261115/profiles.md)。真实5阶段/5物理全部stop、0恢复、128669实际usage/unknown，抽取6022输出不再12000截断，业务642.618/准备25.036秒。5候选真实接受（1改4增）、2无据客户范围隔离、30独立事实不变，原owner三读/源坐标与冻结hash核过；非单变量因果/稳定率。10窄核心4支持/6部分，mc-02独立不采用、原query/模型checked不改，未全核35或正式风险分母，不造准确率/召回；账本超常规120000达8669，S1 0/12/生产不改。本轮未改业务代码/共享配置，无新pytest、复用原有效验证，清本人3051730字节，旧源/CI失败/attempt及并行保护。本卡结束不再重抽上汽/补两项非核心细节；下一6.CK仅拟通用选章优先经营综述后，原未启动四家各一次同版受控内容观察，44原源参考不送模型。新的明确合并授权前零调用/绑定，不借余额；具体每家1800秒/500000/10含3恢复、并发4、整组2000000/40/2400秒，未知费用照录、供应链可选，不自动正式S1/扩样/生产。

2026-11-15用户继续后，唯一6.CJ候选为上汽600104一次当前v14全新完整入口，以复杂报告验证紧凑核心JSON，不续6.CI四家或为林海补句。正式PDF/205页/原10核心条件已核，参考不送模型；复用5项6.50秒和原入口证明，不再代码/长测准备。新限定外呼已询问：仅现有官方DeepSeek/Scorpio-Grok high、1800秒/500000/10物理含3恢复（每逻辑1次），输出仍12000，费用unknown/有价10元；批准前0模型/探针/绑定/占用，非新增公司成功/S1。源/既有失败与并行保护，未见本人CI/CJ无依赖残留、开工释放0；本轮未新建运行库，不重报旧清理量。完整范围见章节卡6.CJ；当前主要矛盾是完整交付稳定性，不扩数值校验/平台或追可选细度。

2026-11-15获批6.CI按止损结束：[林海真实限用稿及三家失败](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-remaining-eight-result-20261115/profiles.md)。4入口/1可读/0完整纠正，31事实74指标含可选供应链，后4未启动；12物理/365990实际usage/3恢复/unknown、355.292并发业务秒，准备分列。广州发展/上汽各两次12000输出截断连续同根因，中视stop但JSON未闭合，各恢复正文hash相同；非网络故障。林海初核5意见隔离3条、2遗漏未决，整组cancel使下一修订发送前拒绝；三读一致不代表核心通过。89核心中12有限源支持/33未交付/44未启动，31全事实/补充抽审/六风险与正式质量未评估，S1仍0/12/生产不启。全部退出、冻结源码一致核完后仅零调用提示v14收敛核心输出，12—24事实/约40指标为软目标不作完成门槛，来源/12000/主要业务不松，5直接6.50秒通过；未新真实验证、不改本批v13失败。本人15966705字节清，原源/CG/CH/旧结果/attempt及既有并行保护。当前权限结束，不自动续余4或重开失败公司；下一先证明复杂报告的紧凑核心稳定性，不再扩数值规则/整组盲跑或追林海可选明细，新的有界真实范围另裁。

2026-11-15 6.CH已交[四份保存稿安全读回](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prose-binding-result-20261115/result.md)：原TaskService新绑定/修订/review_seed补正文确定金额/比例/财务零源约束，原171事实保170，仅隔离美尔雅F-RM-02，收入23619.50万元/亏损-8909.26万元保留，其余对象不变、三读一致。94直接17.33秒、四入口121.001秒含一次建库28.341秒；这是controlled最终快照重绑定，新复核明确离线失败，非重抽/新模型成功。新模型/探针/可发送绑定0，原query/raw/PDF hash不变，字面源核不代表完整语义/列归属或170条全准确；原6.CG/S1 0/12/生产不改。本人3449035字节收尾清。下一6.CI仅拟未启动八家同版新处理、复用89源参考不送模型，每家1800秒/500000/10物理含3恢复（每逻辑1次）、并发4/整组4000000/80物理/4800业务秒；新明确授权前零调用，不借旧额度、不重抽四家或追供应链。可控局部错误隔离后交独立内容，核心污染不可隔离或同核心根因连续两家失败才停派，不追改旧止损条件或正式门槛。

2026-11-14 6.CG用户明确允许原12家原预算从联网环境重开，并要求以后联网测试均从联网环境。已落实AGENTS§2.5/同namespace预检和真实执行：[四家公司新稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-networked-result-20261114/profiles.md)。4入口/4可读/4真实复核流程，171事实192数字含可选供应链；20物理/518672实际usage/0恢复/unknown、701.508并发业务秒，15发现带来11采纳/2隔离/1拒绝/1范围未决。美尔雅收入/亏损保住，但医疗空栏造零未被模型/程序撤回，独立发现后按原条件停后8家，原query/raw不改。44核心有限对照41支持/2部分或范围限用/1不安全；余89、补充正式抽审和六类全组未完成，不报正式准确率/召回/同版12通过。三家超正式120000账本，开发与常规成本效率分列，S1仍0/12/生产不启。源/源码/共享配置/旧12稿/CF失败保护，本人20095120字节清理；本外呼结束不借余额，下一先修共性正文数值断言漏检，不重抽四家或追供应链精度。

2026-11-14 6.CF获用户新批准后因本会话执行环境错误止损：[结案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-same-version-result-20261114/result.md)。首4入口在不通网沙箱启动，4物理尝试/0恢复/0模型响应/0新稿、余8未启动；323898仅unknown_reserved保守账本，实际usage/费用unknown，不能归因LLM质量。DNS内失败/外成功、进程无连接；封后继且核身份终止，未重跑或借余量。133核心、补充抽审/六风险及完整同版验收未评估，S1仍0/12、生产不启。源码/配置/12原query/PDF版本未改；本人19239400字节收尾清，原attempt/源/缓存/既有并行保护。本次授权结束，后续须新明确裁决及同联网权限预检，不用模型/语义补丁处理operator错误。

2026-11-14 6.CE零新调用交[12稿核心结论/133源条件](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-readiness-20261114/result.md)：12稿547事实/694数字仅内容量；每家10–13项核心及六类风险的源/版本和现稿文字对应已整理，尚未完成逐对象完整核源、补充抽审与实际负例，不造正式准确率/召回或同版成绩。美尔雅总收入/亏损原F011已抽取，只因方向比率无字面负号被误隔离；原绑定器最小修正/保存真实响应本地源核通过，不回写旧稿或扩大checked集合。浦发完整收入构成仍缺，通用选章指引真实效果待测。下一6.CF只拟原12家当前同版全新开发回归，仍须新明确整组外传/调用批准；拟1800秒/500000/10物理含3恢复/并发4，开发与正式900秒/120000/16及价格unknown分列，不自动计S1或启生产。0新绑定/模型、0新运行根、释放0，原源/结果/尝试标记及既有并行保护。

2026-11-14 6.CD用户明确批准后真实final1/1完成：[39事实/80数字上汽修订后稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-candidate-final-20261114/profiles.md)。六候选全部接受并实际采纳，4条纠正恢复/2新增，原33对象/实际generation/Evidence不变、三读一致；F09仍拒、F03/F04/F07仍隔离，不洗白剩余问题。仅1新Grok high请求/25234实际total usage/0恢复/117.447业务秒，准备33.523秒单列、unknown；旧130666用量和原失败继承不重计。源码/共享配置/原source/seed/raw/pending及wire候选/原文hash冻结相同，有限6修改核源通过，非39条全准确或同版12/12/S1；旧S1仍0/12、生产不启。本人2117125字节清，正式源/缓存/原件/attempt/既有并行保护。本卡权限用完，停止上汽细项补跑，下一转现有12稿核心质量结论与正式同版验收准备，不自动再核/扩样。

2026-11-14 6.CC零新调用修订逐项隔离已交：[六待核候选/一拒绝及原稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-repair-isolation-result-20261114/profiles.md)。policy v3只改源检查失败的局部消费，未知/重复目标仍全拒、数字/单位/证据约束不松；68直接15.55秒通过。上汽原40合法初稿/原review/repair精确seed hash接续，经原TaskService只到final边界离线拒绝；6合法候选到达、F09仍拒，33独立正文/原generation/三读/原hash不变、0采纳。本轮0模型/探针/可发送绑定，不改6.CB原1/1、130666账本、S1或生产。下一6.CD只拟六候选一次Grok high final，900秒/300000/2物理含1恢复，新明确批准前不发送、不重跑前段/追加修订或补F09；原其他缺口继续限用。本人2057290字节已收尾清，正式源/缓存/旧失败/attempt/既有并行保护。

2026-11-14 6.CB已按新明确批准执行1/1并结束：[上汽真实研究稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-current-result-20261114/profiles.md)，33事实/66数字、原writer三读一致，主营/产品/收入来源/公司规模/主要构成有实际内容。4物理/130666供应商total usage/0恢复/645.103业务秒、准备32.517秒、费用unknown，无超时/截断，未到1800/500000/10硬限但不续余量。Grok10意见隔离7原事实；7候选因26页子公司利润数值列黏连、整组源定位失败未到final、0采纳，review仍incomplete。原12家均有跨版本可读稿，不是同版12/12或正式S1；原S1仍0/12、质量及生产权限不变。有限5组核心内容/原source/raw/hash/账本及33独立对象核过，不声称全稿准确率或召回。下一只考虑保存修订逐候选限用的零调用验证，不为非核心利润/供应链重新跑本家或12家，不自动新final。源码/共享配置未改，4被动捕获与权威raw去重；清本人3166036字节，正式源/缓存/原失败/尝试标记及既有并行保护。

2026-11-14 6.CA现有11稿内容初审已交[业务对照/原稿入口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-content-acceptance-20261114/profiles.md)：508事实/614数字仅内容量；55组主要问题53有回答、2限用（美尔雅公司总额/亏损、浦发完整收入构成），另上汽5组无稿。不是复合条件逐子句通过、全稿准确率/召回率或同版11/12；原S1仍0/12。原source/query/hash及实际作者保留，复用已有有限源核，不冒称508事实全查。银行3.7利润表分析紧凑子节本地已核到利息/手续费/其他净收入，人工补充不写回模型稿；通用选章指引最小修正后9短测7.06秒通过，实际模型效果未测。供应链按用户既定可选政策对齐§4适用说明，质量数值门槛/旧冻结条件不改。下一6.CB仅拟唯一无稿上汽一次当前全新原入口、公开章节给既有DeepSeek/Grok、1800秒/500000/10物理含3恢复；新的明确批准前0可发送绑定/调用，不续旧余额、不重跑11家/追供应链/启生产。被动失败正文捕获离线核过，临时868字节已清，旧释放不重计、既有并行保护。

2026-11-14用户明确批准6.BZ后，海泰/浦发已有10候选原文final2/2完成，6/4全部实际采纳进入42/69事实、59/56数字研究稿，原101对象/actual generation及三读不变；海泰主要业务构成补入，浦发原期间/突破近似限定纠正，rm-06仍quarantined。仅新2物理/60058实际usage/0恢复/unknown，并发业务167.769秒、准备49.378/49.259秒，原前段108200/130312用量继承、不重跑。10变化有限独立核源、原raw/source/seed/hash及源码配置同版核过，非111条全准确或全报告完整，见[真实闭环结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-candidate-final-20261114/result.md)。跨授权窗口修订完成不改6.BX原4可读/2模型流程、6.BV8/7/5、S1 0/12或生产权限；固定12家11稿仍为跨版本内容索引。当前权限结束，无追加final/新公司/扩样/生产；本人可测4107465字节收尾清，正式源/缓存/旧失败及既有并行保护。

2026-11-14 6.BY零调用工程收口：海泰6/浦发4个保存真实候选可typed/源核消费，原TaskService按精确旧seed hash及原review/repair接续到final前离线停止，101事实/原generation/三读不变、原raw/拒绝/usage不改，无候选采纳。仅修有明确同列续行依据的金额/比较语句、百分点同义表达、原限定null的程序未归一化说明；错数/错列/未知引用/矛盾qualifier及无final不放行。62直接回归12.41秒通过；真实新模型/账本/探针/可发送绑定0，不改6.BX4可读/2完成、S1 0/12和生产。见[候选及原服务验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-candidate-readiness-20261114/result.md)。下一6.BZ只拟这两家10候选各一次原文final，已另询明确批准：每家1逻辑/2物理含1恢复/900秒/300000，并发2、整组600000/4物理/1200秒，仅既有Scorpio-Grok high；不重跑前段、追加窗/公司/充值/配置/生产，费用unknown/有价各10元，不承诺总人民币费用。批准前零调用；本人可测7085974字节临时物收尾清，正式源/缓存/旧结果/既有并行保护。

2026-11-14 6.BX用户新明确批准四家后，海泰/开创/黄山/浦发各一次当前同版原TaskService完成：可读/初核4/4、模型复核流程完成2/4；其余两家修订消费未完、限用停止。含可选供应链36/53/64/65事实，三读/原raw及源hash/独立对象/源码配置同版核过，唯一采纳修订为开创税收范围；共13意见、5条原事实隔离，未伪造final。16物理/449500实际usage/0恢复/unknown，并发业务墙钟581.050秒、准备分列；无超时/追加窗/第五家。20项窄核心对照18支持/2限用（海泰构成、银行完整变现），不是全稿准确率/S1。详见[四家画像与结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-remaining-pool-result-20261114/result.md)。结合已有七稿，原固定12家中11家有可读研究稿但跨版本，不作同版11/12或正式S1进度；上汽未重跑仍无新稿。S1仍0/12、旧6.BV8/7/5、旧2/4及生产不变。本次授权结束，不补final/重跑/扩样；可测本人临时物11756948字节（含重复progress）已收尾清理，正式源/有效缓存/旧结果/既有并行保护。

2026-11-14 6.BW保存真实响应零调用收口完成：大名城45/同方29/美尔雅33事实由原writer/query/export/新实例一致交付，保留对象逐个不变，原query/raw/binding hash和历史usage不改。单位冲突局部隔离，合法百分点后缀和已有唯一ID错要素可消费；同方减少额仍未源核通过、不采纳候选，美尔雅原3意见可处置但无新修订/final。七份旧稿新绑定回归只移除明确单位冲突，无额外事实丢失；44项直接验证10.67秒通过。详见[限用画像及结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-local-consumption-result-20261114/result.md)。本轮新增模型/账本/探针/可发送binding均0，不是新模型闭环/公司首发；6.BV8/7/5、旧四类2/4、S1 0/12及生产权限不改。可测本人过程物1157190字节收尾清，正式源/缓存/原结果/既有并行保护。下一6.BX只拟海泰/开创/黄山/浦发四家各一次当前同版完整流程，已另询新明确批准；每家1800秒/500000账本/10物理含3恢复（每逻辑1）、并发4，整组2000000/40物理/2400业务秒，不载旧语义、不追供应链细度、不追加窗/第五家/生产；批准前零绑定零调用，不复活旧授权。

2026-11-14用户批准仅纠正接线后同边界新开6.BV，现按卡止损结束：8启动/7可读/5完成模型复核闭环，34物理/1000441实际usage/2恢复/unknown，源码/配置同版、旧6.BU4次0调用失败不改。独立核出大名城F015把原表万元确定改为元且未隔离，阻止第三批、已启动第二批按原硬限收尾，海泰/开创/黄山/浦发4家未启动。40项窄业务参考对照30支持/5限用/5因上汽无稿不可核，余20未启动；不是全稿准确率/正式S1。复核14修订采纳、3事实隔离、2范围意见/1遗漏未决；同方literal修订与美尔雅目标错要素消费失败，上汽正文两次非JSON。详见[画像及独立核查](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed-pool-corrected-result-20261114/result.md)。供应链不追精度；本次授权结束、不热修/补跑/启生产，S1仍0/12、原2/4不变。准备/业务分列，调度监督1444.880秒含准备和暂停核查，不造精确业务墙钟；本人过程物可测27651046字节收尾清，源/缓存/旧结果/并行保护。

2026-11-14用户明确批准6.BU原12家同版限定开发回归，原每家1800秒/500000账本/10物理含3恢复、并发4/整组6000000/120物理/7200墙钟不扩。已先冻结12家60项源参考、六类实源风险及实际源码/模型参数，参考未送模型。但首批大名城/青山/同方/美尔雅4入口因本会话operator错误先传provider=None、后赋错属性，正文实际_report_provider仍空，发送前同错失败；整组按卡结束，余8未启动。实际物理/账本/恢复0，4入口仍占用、不重开/借余额；整组80.844秒含准备，不作LLM耗时。见[首错与零调用诊断](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed-pool-result-20261114/result.md)。正确公开构造参数经本地实际TaskService证明，未execute新公司或发模型，不需要改现有业务代码。没有新增画像或模型质量结果，S1仍0/12、原四类2/4/旧失败及生产权限不改。必要证据后清本人19,183,485可测字节，正式源/有效缓存/既有并行保护；是否新开整组须另裁。

2026-11-13 6.BT零外呼有限源核完成：林海/黄山6.BQ及浦发/同方6.BS各12个检查共48项，40有源支持/5限用/3隔离边界；这是多事实/范围/处置检查，不是准确率分母，不改S1 0/12或四类同版2/4。综合句引用覆盖、银行收入构成深度及抵销措辞限制如实保留，不为供应链精度补跑。原12份正式PDF在地且SHA256与原source binding相符，六类历史风险映射仅待查；当前版本源先行合同0/12、正式计分分母及新真实授权未就绪。见[有限源核/来源就绪](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-and-regression-readiness-20261113/result.md)。下一6.BU仅有界12家开发回归草案，源参考/冻结/运行/末审同卡，不热修拼成绩；拟每家1800秒/500000账本/10物理含3恢复、并发4，整组6000000/120物理/7200业务墙钟，尚未获新外传/调用批准，0绑定/0启动。不追可选细度、不改正式常规标准、旧失败或生产权限；每轮先清后做、一套必要证据后清本人过程物。

2026-11-13新批准6.BS银行/综合保存真实内容接续2/2完成，均真实初核→一次修订→再核→三读，限用交付：浦发78事实/3发现/1新增接受/1拒绝与1次要遗漏；同方49/2发现/1新增接受/1隔离，独立77/48条不变。新6物理/214754实际usage/0恢复/unknown，业务724.483/624.157秒，原抽取rejected与43040/43105账本明确继承、不重抽或读受控稿、不改6.BQ2/4。用户确认粗粒度供应链可接受，产品/物料/数字精细化不作门槛。实物与有限核源见[接续结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-retained-review-result-20261113/result.md)。四类能力有真实内容/纠正证据但非同版全新首发或S1；本卡用尽，下一有限质量验收/正式回归就绪另裁，不追加公司/生产。

2026-11-13新批准6.BQ四类当前同版全流程4/4入口已用，真实可读/初核/连续纠正链2/4：林海59事实/8候选实际采纳，黄山44事实/2采纳/1隔离；浦发/同方各两个指标本地合同错误导致整稿拒绝。本组15物理/372397实际usage/1恢复/unknown，未热修或载旧语义，不进入S1/规模。详见[同版全组结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-type-result-20261113/result.md)。组末6.BR仅一次零调用通用局部隔离、37回归通过，原保存响应保浦发78/同方49条controlled稿、无真实复核，不改本组2/4/旧query/原失败。供应链仍可选、原三家情况已核在workpaper-supply-chain-observation-20261113.md，必要结果后清本人过程物，无新追加窗口/公司/生产授权。

2026-11-13 6.BP完成已有画像的原查询/导出消费，不新增模型或公司：同方38/36、林海47/59、黄山59/39事实/指标经原writer隔离重展现及query/export/新实例一致，底稿内容量/原业务描述、复核/未决/实际模型在独立摘要、CSV和[总览](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-read-overview-20261113/profiles.md)可见。旧accepted_fact_count=0/core_complete=false/生产未授权、所有旧字段值/全文及源文件hash不改；旧稿只补已有可空默认元数据，非新语义/评分。37项169.67秒、定向5项9.63秒通过，零网络消费验证1.037秒，不作模型生成耗时。S1/旧失败/后继授权不变，必要展示只保一套并复用原全文，清本人过程物后交付。

2026-11-13新批准6.BO黄山5候选最终再核1/1完成，5全部实际接受进入59条真实画像，54独立事实原样保留，三读一致。四项毛利率方向与不适用说明实际纠正，范围意见f002仍未决，review completed_with_open_findings/core_complete=false；非全59条真值、非连续首发/S1或生产。仅本次1物理/20585实际usage/0恢复/unknown、85.700业务秒/30.619准备秒，原初核59039/修订13826单列继承，旧拒绝及6.BN失败不改。5项改动有限独立核源、全坐标/旧hash核过；实物见[最终再核交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-recheck-600054-20261113/result.md)。本卡权限已用，当前无自动浦发/扩样/生产授权。

2026-11-13当前6.BO只拟黄山已有5真实候选一次final，不重跑两家公司或成功前段。零调用重建原稿hash与原初核匹配，旧raw hash/源/typed与目标约束通过，只到final发送接口后明确停止；54独立正文不变、f002范围意见未决，旧repair仍rejected/候选未采纳。新的明确外呼已询问，当前0模型/探针/可发送绑定，非6.BN补救成功/S1。拟900秒/300000账本/2物理含1恢复，仅既有Scorpio-Grok high，原TaskService；完整边界见章节底稿卡6.BO与workpaper-recheck-readiness-600054-20261113.json。批准后直接一次执行，不新增前段/公司/窗口或生产。

2026-11-13 6.BN新批准两份真实入口2/2已用，真实限用画像1/2、初核1/2、完整纠正链0/2，不能放行规模或生产。浦发因本地不认“突破”整稿拒绝，黄山初核6意见、5修订因原表%/literal百分点消费者拒绝，54独立事实保留。6物理/156180实际usage/0恢复/unknown，业务分别50.420/607.578秒，两份实际源码同版未改。后继仅零调用局部修正、原响应恢复浦发63条controlled待核稿及黄山5候选可消费证明，不改真实失败或采纳候选。详见[本轮实物与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-continuity-result-20261113.md)。6.BN2保持未完成、授权用尽；必要核源/回归/清理已交，不自动补窗或计S1。

2026-11-13当前下一步6.BN仅拟浦发600000、黄山600054各一次当前同版连续真实流程，检验银行/旅游的可读画像及初核→必要一次修订/再核；不再补林海细节。正式PDF hash与两个启用profile已只读核过，0/2新运行、0新模型/探针/可发送绑定，已请求新的明确批准。每家拟1800业务秒/500000账本/10物理含3恢复（每逻辑1）、并发2，原DeepSeek抽取/修订与Scorpio-Grok high复核；完整来源/外传/资源/清理边界见章节底稿卡6.BN。当前只准备方案，不复活旧额度、不算S1/生产/全市场质量；批准后连续执行，不逐字段等待。

2026-11-13用户另明确批准的6.BM林海6候选最终再核1/1完成，6全部获实际接受，4纠正/2新增进入47条可读画像，41独立事实未改，行业军事用途错误仍隔离；三读一致。仅本次1物理/26876实际usage/0恢复/unknown、101.629业务秒/30.925准备秒，原初核/修订56505+16534用量继承、原schema拒绝不改。已核全部6项改动及来源坐标/旧hash，不声称全47事实准确或全报告召回。属于跨明确授权窗口的真实候选纠正链完成，review completed_with_open_findings，S1仍0/12、生产未授权，旧6.BL/6.BJ失败不追改；见[当前交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-recheck-600099-20261113/result.md)。本卡用尽不自动扩样。

2026-11-13 6.BM只补林海已有6真实候选最终再核的零调用接续已就绪：原响应hash/原稿/源匹配，旧schema拒绝明确重校验、仍保rejected和历史归因/用量；原TaskService只发final及三读/直接反例成立，不重新抽取/初核/修订。实际再核已询问新明确批准，当前0新模型/绑定，仍是原41条限用稿，未宣称候选获接受或增加S1。具体边界见章节底稿卡6.BM及就绪摘要，旧结果/生产不变。

2026-11-13 6.BL新明确批准的林海1/1已结束，真实非空限用画像与初核成立：46初稿候选/7有源初核意见，5条隔离、41独立事实原样保留，query/export/新实例一致。4物理/116794实际usage/0恢复/unknown，准备24.782秒、业务446.176秒。修订6候选因literal增减百分点格式未过，最终再核未发；结束后零调用直修可消费候选仍不采纳，不能称完整纠正/S1。实际内容及来源见[本次结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-current-600099-20261113/result.md)。本卡授权用尽，不扩公司/窗口或生产，旧0/3及S1 0/12不改。

2026-11-13 6.BL仅下一单公司真实验证方案：当前6.BK零网络原入口已成立，优先验证当前版本一次林海600099，而非继续泛化格式或补满字段。拟1800秒/500000账本/10物理含3恢复（每逻辑1）、原DeepSeek与Scorpio-Grok high；已询问新的明确外呼批准，当前新模型/探针/绑定0，无新增可用公司或次数消费。批准前只核源/配置和规划，不追改6.BJ或S1、不启生产，详见当前章节底稿卡6.BL。

2026-11-13 6.BK零网络工程完成：林海6.BJ保存57候选在原TaskService隔离1后56可读并进入受控复核，三读及56原对象一致；6.BI原8项真实初核原样进入同入口，受控修订失败后35正文/8意见保留。只修隔离原因不被范围说明抹掉，不计新真实公司或模型质量。回归47项/两入口分别成立，详见[原入口回放](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-entry-result-20261113/result.md)。原6.BJ 0/3、S1 0/12和生产不变，真实权限仍未新增。

2026-11-13 6.BJ2已执行3/3、画像0/3、复核0/3，8物理/200954实际usage账本/2恢复/unknown。浦发/黄山分别supply_chain/额外要素Schema失败；林海一项“下降27.38%”结构化负值定位未通过，应用整稿拒绝。后继只零调用修局部故障不丢整稿及补充容器隔离，林海保存响应可读56条待核事实，不算新真实通过，原失败不改。详见[本轮实测](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-uncertainty-result-20261113/result.md)。本次新授权已用尽，不续窗/第四家，S1仍0/12、生产不变。

2026-11-13用户明确批准6.BJ2“这三份修正版限定验证”：浦发600000、林海600099、黄山600054公开2025年报各一次新入口，原DeepSeek/Scorpio-Grok high，沿6.BJ每家1800秒/500000账本/10物理含3恢复（每逻辑1）、并发3，不扩公司/共享配置/充值/生产。本轮原语义禁载、准备后冻结执行，结果/精确资源待实际观察，不用此批准改写6.BI或将不确定内容视作确定正确。下方待确认状态是授权前记录。

2026-11-13用户不确定性接续：有源近似/边界、单位不统一和范围不明允许保原文标不确定，不强求统一确定值；无把握的结构化value为空、不能精确加总，不因这类内容本身卡住画像或强求补读。有源不确定与已知错误分开。当前6.BJ1已40项直接验证/原writer读回，6.BJ2拟对原三家各一次验证，权限检查要求新的明确外呼确认，确认前新模型调用/可发送绑定0，旧6.BI不复活，S1/生产不变。

2026-11-12 6.BI结束：同方38事实/36指标逐对象独立核源，原模型稿严格完整支持28/38事实、指标元数据正确31/36，非全市场准确率或召回。另批准三家同版真实入口3/3已执行、完整闭环0/3；浦发数字限定合同失败，林海/黄山复核消费者失败。零调用后继可恢复有用正文并保14项意见，不追改真实失败或计正式可用。实际内容/资源/限制见[质量标尺与三家结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-benchmark-20261112/result.md)。本卡外呼权限已耗尽，后续不得以换身份续跑。S1仍0/12，生产未授权。

2026-11-12用户接续（仅新画像合同）：供应链位置、主要投入和下游客户领域作为可选加分。未获取不作为画像失败或扩读补齐理由；错误不能因可选而视作正确。历史S1/S32/原三视图冻结分数和阈值不追改；新正式评分启动前须按此政策重新冻结，不能直接套下方历史“供应链必过”定义。本轮6.BB三家为开发观察，实际内容与缺项分别核查，不自计正式可用公司。

目标是自动解读全部A股年报，为研究者交付公司画像、产品暴露和供应链定位，回答做什么、主要产品/服务及收入端关联、怎么赚钱、关键投入及上下游角色，并识别缺项/冲突。验收允许有限遗漏和可隔离错误，不要求每家公司所有附注行、经营指标及行业增强齐全。

通过本计划只意味着声明样本和审查范围内的受控研究交付可用，不等于全市场统计质量、DCF、交易或生产授权。生产保持`not_authorized`，`scale_quality_claim_allowed=false`；变更权限另作明确裁决。

累计分析过的公司数、修复后成绩、同一版本未见首发成绩分别报告。历史约70家公司是开发材料，不能折算成下一阶段的20家或100家。

## 2. 固定数量与顺序

| 阶段 | 固定数量 | 选样与用途 | 结束条件 |
| --- | --- | --- | --- |
| S0 历史收口 | 原2家 | 明星电力、亚盛集团；原354/40保留；A裁决后继350成立条件＋4歧义检查＋44负例 | 保留原A有限审核，不折算新LLM路线进度 |
| L0/L1 真实LLM开发 | 历史中4家，含首个1家 | 制造、非金融服务、金融、综合各1家；不接触S2/S3 | 4家均达到公司可用标准，真实语义调用及三视图成立；失败保留，不宣称泛化 |
| S1 已知回归 | 从历史公司中选12家 | 覆盖正文、收入错列/空位/单位、主体/期间、购销方向、关联/租赁、金融披露六类，每类至少2家，可交叉覆盖 | 新LLM快照下12家核心正反例全部通过，各至少一份真实语义交付，直接受影响回归无新增阻塞；旧规则12/12仅作历史 |
| S2 未见验证 | 20家，与所有已用样本去重 | 制造6、非金融服务6、金融4、综合/其他4，归类互斥；金融含银行、保险、证券；沪深各至少6家、北交至少2家、至少8个申万一级行业 | 达到第5节；仅允许一次新20家确认，S2最多40家新公司 |
| S3 受控研究试运行 | 另100家，与S1/S2/历史样本去重 | 制造30、非金融服务30、金融20、综合/其他20；沪深各至少30家、北交至少10家，至少15个申万一级行业 | 达到第5节，A作受控研究使用及适用边界结论 |

L0/L1的4家从历史开发集选择，可与S1重叠，不增加盲测公司数。首次结果与最多一次后继分列；同源修复达标只用于路线接通。

S1的12家复用已有来源和必要最小回归，不要求将全部70家重新人工逐事实验收。每类须绑定真实输入和正反断言；不得用测试函数数代替公司数。

S2/S3在运行前固定名单、候补顺序、代码/处理政策、模型/配置/提示词/预处理版本、官方版本、知识截止日、分层和合同。每家公司仅计一次。名单中的缺资产、超时、未发布和失败保留在公司分母，不换成容易通过的公司。只有首次运行前证实不具入选资格，才按预冻候补替换并留原因。候选不足则记录该阶段未准备好；不能改配额后宣称原范围通过。

S2每组20家使用同一代码快照完成全部首发观察，S3同理；中途不按已见输出调参。安全问题可立即停止和隔离，但中止不能算已完成全部验证。补救后用同一修复版本复核全组，不拼接不同版本的最好成绩。后续执行继续沿现有owner，以单/双公司切片执行，不直接把现有两家公司运行预算扩大成20或100。

## 3. 不可放宽的底线与可容忍项

底线是**已知错误不得作为确定事实对外使用**，不是承诺程序从不产生错误候选。错误候选可以被发现、拒绝或隔离；首次漏放仍计入原始错误及公司状态，不能靠补救抹掉。

以下属于底线问题：公司/子公司/交易对手错置；合并与母公司或本期与上期混淆；关键金额、单位、正负号错读；空格借额；否定、计划、注册许可误作当前经营；重大业务板块或变现机制被错误表述；缺来源却肯定作答；未运行或未检查冒充通过。

关键金额至少包括公司收入总额、主业务收入、主要板块金额及收入占比，另含会改变主要业务判断的交易金额。“小额”不豁免主体、期间、单位和方向正确性。底线问题先隔离有关对象及其依赖答案，必要时隔离整家公司；无关合法事实继续可查。

可以容忍：不影响主要业务判断的小额次要收入、个别非主要具名动作遗漏，来源确实未披露的补充字段，或有证据保留的歧义。不能容忍遗漏整个主要板块、用大量小记录掩盖主营缺失，或用`not_disclosed`掩盖未读、抽取失败、超时。

核验发现的次要错误也须修正或标为待核并退出确定结论；容错针对有限的首发错误和遗漏，不表示已知错误可以永久保留为可信事实。一处可局部处理的次要错误不要求整家公司隔离。

无法可靠补救时，交付说明必须写明公司/字段、来源页与版本、缺失或冲突原因、已经尝试的办法、受影响判断、使用限制及后续恢复条件。不猜数、不推法律全称、不从常识补角色；状态保持缺项、`unclear`或隔离。

## 4. 公司分级与评分口径

| 分级 | 判定 | 可交付内容 |
| --- | --- | --- |
| 可用 | 三维画像实质完整，主要板块、收入机制、主要产品暴露成立；供应链按v9适用说明尽力获取；已审核心召回≥90%，已审对象准确率≥98%；审查范围内无未处理的底线问题 | 有证据的画像；补充缺项和未核验范围仍显示 |
| 限用 | 部分维度/对象缺失、冲突或待核；可靠部分能独立成立，错误及依赖项已屏蔽 | 仅交付成立部分及具体限制；缺维度时`core_complete=false` |
| 隔离 | 入口未交付，或主体/主要业务/核心数字无法可靠区分，无法形成可信核心 | 状态、原因、原始证据及独立合法事实；不提供确定核心结论 |

“可用”不是所有字段已人工核过。等级同时记录首发和补救后两列；不能用手工写答案替代程序交付后标成自动可用。明确正确的源歧义处理若不影响三维核心，不必隔离整家公司。

v9供应链适用说明（对齐用户2026-11-12/13既定要求）：供应链位置、具体投入品/下游关系是可选加分，未获取不单独导致基础画像或新评测失败；已输出的主体、来源与已知错误底线仍须核查。经营角色是否为生产、贸易、代理、运营或服务，若影响主营/变现理解，仍属于业务核心，不能用“供应链可选”掩盖。无适用可选条件的视图记不适用、不伪造正向通过。本说明不追改历史冻结条件/成绩，不降低准确率/召回率数值门槛，不以开发内容初审替代正式公司可用评定。

### 4.1 冻结核心条件

适用范围说明（v9）：下述正式条件和数值门槛用于声明正式公司可用及S1/S2等评测，不作为每份人工底稿/待核JSON前置。§7.109开发阶段由A独立读所选章节建立参考，报告所选范围内实际信息/遗漏及范围外未知，不能把模型输出当分母或将章节内结果冒充全报告评分。

独立读源后冻结每家核心条件，通常10–30项；该数量是控工作量的参考，不是截断重要披露的上限。必须覆盖三维实质回答、全部主要板块、变现机制、主要产品/服务收入端及影响业务理解的经营方式与重要投入；供应链项按上述v9适用说明，不自动把可选上下游细节设成全公司核心。每个适用视图分别列条件和召回，不允许表格多的公司或视图掩盖另一视图缺失。具名对手仅按重要性和披露选择，不默认把所有附注明细设为核心。已披露收入分项≥集团营业收入5%的板块均属主要板块；小于5%但原文明确列为主要业务的也不能省略。分项可比时覆盖累计≥90%的已披露业务收入构成；不可比、不分项或不同主体不强求相加，不编造分母。

主要数字、主体、期间、状态及原文冲突均全查。其他关联交易/出租细行等可列补充范围，不要求全量恢复才算三维可用。合同外实际输出仍在准确性审查范围，不能因未列正向条件而免责。

### 4.2 独立核验与统计

- 每家公司三视图（含三维画像）及其核心支持对象全部核原文；底线高风险对象全部核查。A不得以B的`accurate=true`或相同匹配器复算替代独立语义判断。
- 对2026-11-27本次用户确认之后另行冻结的新评测合同：每家公司以20个唯一实际补充对象为抽审目标，不足20则全查；按冻结种子分层选取，覆盖实际存在的收入/Measurement、Activity及其他对象类型，另外加查全部已发现疑点。20家组以400个、100家组以2000个为抽审目标；预先声明的实际补充总体不足时全查该总体，并单列目标数、总体数、实审数、覆盖率和有限结论，不要求模型增写、拆条、重复计数或增公司凑数。核心条件与高风险对象仍按上条全部核查，未评不能当正确，目标数不是LLM产出条目下限。历史冻结合同的每家至少20、总计至少400/2000及其不足/失败记录保持原义，不用此新政策回算通过。
- 准确率＝核对正确的唯一对象/实际核对的唯一对象，核心、补充、疑点三组分列后去重合计，明确标“已审/抽样准确率”；未核验不得默认准确。发现错误即定向扩查同类输出，但不增样本公司。
- 核心召回＝满足的源合同核心条件/该公司全部核心条件；阶段指标采用逐公司召回率的算术平均，失败/未交付记0；同时报告每家公司、各层和微平均，防止表格多的公司淹没另一家失败。
- 四类主分层及交易所/行业的准确率、召回和可用率均展示。S2四类主分层每类最多1家首发不可用；S3四类主分层各自首发可用率≥80%、核心召回≥90%。不对只有一两家的行业子组机械要求百分比全过，但同类底线错误重复出现须扩查并处理。组内必需阶段指标未评估不算通过；没有交付对象的隔离公司准确率记不可评估，核心召回记0，不伪造准确率。
- 原始首发准确率、数字/语义错误、负例结果及后置修正各自保存。负例必须真实触发并实际评估；不能删除失败条件或用未发布宣称负例通过。

### 4.3 评估完成与达标及失败驱动的优化方针（2026-11-27起生效）

这是用户明确确认、后续公司画像每轮规划/开发/审核必须执行的方针，具体验收数字仍由本计划及本轮已冻结合同确定，不另建评分或审核平台。

1. **先固定标准及结束条件。** 运行前写明目标版本/模型/提示/供源、固定公司与审核对象抽样、来源参考、分母、阈值、资源和停止条件。按既定范围完成独立审核并给出结论即为“评估完成”，结论可以是通过或未达标；已足以证明某必要条件失败时可按原合同止损，明确其余未评，不再笼统以“未充分评估”代替失败结论。质量达标后按计划进入下一阶段，不再临时追加全字段齐全、全市场逐条人审或其他门槛。完整总体统计质量未知只能限制声明范围，不自动撤销已经完成的研究交付/阶段验收。
2. **未达标先量化差距。** 指明哪项标准、适用版本/分母、实际值、距门槛差多少及受影响内容；首读、模型审后、人工裁决后稿和历史成绩分列。没有可比的新测量就标明当前差距未知，不能把旧错误永久摊入新版，也不能以局部安全稿推全自动准确率。
3. **从结果找到原因。** 沿实际入口/原文/请求响应查明供源遗漏、表格转录、结构消费、主体/期间/含义理解、模型复核漏检或执行环境等原因，优先合并最多三类直接阻塞主线的共性问题。原文件数、测试数和新增调用数不作为进展；旧人工限制不直接等于当前代码仍存在的缺陷数量。
4. **实施对应的有效优化。** 实现缺陷在原owner做最小充分代码修复；供源、提示或模型处理策略问题采用有依据的版本化调整，并说明预期改善哪项指标/哪些对象。环境或供应商偶发故障据实归类，按既有有界恢复处理，不为“每轮必须改代码”制造无关重构。模型负责开放语义，程序负责结构与硬约束；不为单家公司加规则追100%，不靠放宽质量阈值、删难样本、少报未核项或手填答案制造达标。
5. **先验证改动，再开展有意义的复验。** 优先复用保存响应和相关正反例，验证本次消费/隔离修复及未受影响内容；旧响应回放不能证明新提示或模型理解已经改善。下一次正式复验前必须说明相对上轮的实际变化、原因依据、预期改进及本次要验证的问题，完成必要直接回归后冻结版本，在原有或另获明确授权的范围/次数/预算内执行。没有新改进、明确未决假设或具体研究需求时，不再派同类正式试跑/换一批公司碰运气；正常技术重试仍遵守原请求的有界恢复合同，不借此获得新窗口。
6. **比较并如实收口。** 在现有任务卡/交接入口记录“标准与实际差距→原因与证据→代码/策略变化→验证结果→差距缩小/未缩小/不可比较→下一动作”，不另建迭代台账。如未改善须解释为什么并调整或结束该方向，不能用新编号掩盖重复根因。达到合同的迭代/预算/样本上限即给失败及适用范围裁决；进一步运行需新的明确规划/授权，不自动无限重试。每轮先清无依赖旧产物，必要证据留一套，末端清本人开发垃圾。

据此，当前39家研究交付及6.FS固定样本核查已经完成；6.FN已有明确未达标结论。后续是否达到新版本自动批量门槛，须由上述有因果依据的优化和前瞻验证回答，不借历史余额续跑，也不以“全体准确率仍未知”为由重复相同抽审。

### 4.4 模型能力边界与残差的裁决（2026-12-06）

在原实际核对唯一对象分母中，分报有源支持、已证错误、未确证及各自比例；保守源确认率仍为支持/全部实审，未确证不自动算正确，也不等于全部答错。排除未确证后的比例只能诊断，不能替代本轮冻结分母、回改历史门槛或宣布通过。已经忠实表达的不确定状态可依据其实际断言核对，不能把它与强行给出的确定结论混为一类。

每轮区分程序缺陷与模型语义误判/源审漏检，列出真实生成及审核模型、思考强度和实际同模型使用；“独立源核阶段”不意味着独立错误概率，不能假定双模型错误率可直接相乘。源审后仍由有限独立原文核查评价效果，不能用模型自信分、投票或两轮一致代替。研究安全投影/人工裁决与原自动成绩继续分列。

优化次数/预算到限或没有有据可检验改进时，结束该验证方向并判当前自动规模化未达标，继续交付成立的研究内容和具体限制；不默认再加审稿、追全字段或更换样本。新的模型/供源/任务简化方案须说明要解决的残差和覆盖代价，先冻结有界验证；若标准确需改变，单独前瞻决策，不能以“模型不可避免犯错”为由静默降低99%或宣布旧批通过。

## 5. 阶段通过标准

以下条件同时满足才通过；不以综合平均分抵销底线或整层失败。

| 指标 | S2：20家 | S3：100家 |
| --- | --- | --- |
| 首发可用公司（未经修复） | ≥18/20 | ≥90/100 |
| 补救后可用公司 | ≥19/20 | ≥95/100 |
| 其余公司 | ≤1家，明确限用/隔离和说明 | ≤5家，明确限用/隔离和说明 |
| 首发核心召回宏平均 | ≥95% | ≥95% |
| 首发已审唯一对象准确率 | ≥99% | ≥99% |
| 补救后复核 | 修复版本仍满足上述召回/准确率及分层底线 | 同左 |
| 已知底线错误外放 | 0；有关事实和依赖答案已修正或屏蔽 | 0；同类受影响公司一并检查 |
| 实际负例 | 原首发通过率如实报告；最终可用/限用公司实际交付的全部适用负例已评估并通过 | 同左；隔离未发布公司记不可评估并占不可用名额，不能计负例通过 |
| 交付一致性 | 实际交付公司查询/导出/磁盘一致，失败完整可查 | 同左，并验证停止/续跑及同版本更新不重复写入 |
| 补救成本 | 需人工补救公司≤2；每家额外活跃补救≤30分钟 | 需人工补救公司≤10；每家额外活跃补救≤30分钟 |

三个视图的首发核心召回宏平均各须≥90%，合并仍须≥95%；全部主要板块已列入源条件。对不存在适用商品/具名对手的公司，正确的有据未披露是状态处理，不伪造正向事实或提高已审事实准确率。核心产品/角色无法判断仍为限用，不算可用。

初次观察不达≥99%准确率或≥95%宏召回，不能靠同源修复后分数把这一组改判首发通过。首发可用18家、补救后19家意味着允许在预算内补救及一家公司仍不可用；不要求所有补充披露100%召回。补救后各层使用同一适用底线核查，不能让新版本把原先可用公司修坏。

30分钟只限制额外人工补救，不混入常规独立审核、机器运行或等待；这些成本单列。S3另报告首次及复核的实际审核工作量，不将0业务token称为零开发/审核成本。成本记录无法还原时记未知，不能宣称通过补救成本指标。

### 5.1 完整自动流程的前瞻验收对象（2026-11-29用户批准）

仅对本次批准之后另行冻结的新合同生效；上述§5表和“首读亦须99%”的历史解释继续约束其冻结合同，不追改6.FY首读98.5%失败。新合同适用本节时须在发送前明确标识，不能运行后选择较好的一层计分。

- **首次完整自动流程**＝原入口一次目录/选章、首读、模型源核、合同内至多一次必要合并修订及终核。全部共享每公司原预算/期限；内部正常修订属于首轮自动流程，不是A手工补救。其首次对外交付的审后稿才是正式首发质量对象，A答案、人工限制/裁决不能进入这层或提升分数。
- **首读**继续可见为pending，单列可用/核心/准确率/错误/缺项及资源，作为诊断，不再额外要求首读99%。未复核/复核失败不能用首读内容冒称已审可用；不得隐藏首读失败以制造完整流程的稳定性。
- 新20首轮完整自动可用≥18/20；允许的额外补救后≥19/20，剩余≤1明确限用/隔离。100对应≥90/100与≥95/100。首次完整自动稿及最终补救稿分别满足核心宏召回≥95%、已审唯一对象准确率≥99%，各适用视图≥90%、原分层要求、已知错误零外放及实际负例/一致性保持。供应链和普通补充缺失不独立拒稿，框架外有源特点允许。
- 独立源参考、采样/不足全查、去重、未评不能当正确、失败占固定公司/核心分母、人工补救≤10%公司且每家≤30分钟及全部资源/停止上限仍沿§4.2—§6。模型正常隔离的错误、未审/不可见对象、原文覆盖和可计算覆盖单列；不能靠删难项、全填null、A保护或模型自评制造99%。
- 此次调整不把旧批次重判通过，也不由少量已见样本自动放行100或全市场。新的正式前瞻组仍须单独冻结名单/来源/版本/审核及有限资源；达标按既定顺序推进，不临时要求中间稿零错误或全字段齐全。

## 6. 补救上限与数量到达后的裁决

1. 单家公司：优先通过既有来源补齐上下文/定向OCR或布局、一次有界LLM复读/验证；共性语义/结构修复后定向复核；额外业务重试最多1次、额外人工活跃补救最多30分钟。共性修复统一回归，不为每家公司建规则分支或手填事实。已到上限仍未解决则限用/隔离，附第3节说明。
2. 一组样本：全部首发观察完成后，最多2个共性修复迭代；每次只验证变动及直接回归，最终快照覆盖全组。先用离线局部检查完成至多两次共性修复，再以最终同版做每家公司至多一次正式后继；不得每改一次就用一次整组正式重跑。其他验证可复用已有原始证据只读核查；无法证明新版本端到端结果则不得宣称通过。需要再次重跑、超预算或无法隔离既有改动时交A裁决，不能自行续跑。
3. S2第一组20家达到数量即出结论。通过则进入下一阶段准备；不通过则集中处理最多3类主要根因，按上述上限修复，通过12家直接回归后，允许一次不同的新20家确认。第一组保留为失败及回归材料，不加入第二组的首发分数。
4. S2第二组仍失败：停止增加公司，S2结论为失败；列明确支持/不支持的披露类型、剩余根因和已知限制。选择收窄可用研究范围或重新规划，必须有新的A/用户范围裁决，不能增加第41家来稀释失败。
5. S3最多100家新公司，到100家即结论。允许上限内补救和同一100家复核；未达到首发门槛或补救后95家可用就不通过，不追加第101家。定位共性缺陷，提交失败说明及收窄范围/新方案，现有可靠研究事实继续可用。
6. 底线错误发现即停止受影响数据消费/标确定结论，扩查同一规则影响的公司；无关公司的隔离验证可继续。不能在未处理底线风险时启动下一阶段。失败不会自动触发整库清理、历史覆盖或生产变更。

S2主路径是20家，失败确认上限再20家；S3固定100家。因此历史12家之外正常需120家新样本，含一次S2确认最多140家。数量不是成功承诺，达到上限仍失败须明确结束该方案。

## 7. 真实LLM运行、预算与成本

新政策下开放语义必须真实调用公共LLM网关；field_id存在、PDF可读、测试使用fake或provider=None均不能算语义完成。语义缓存仅在完全相同的报告hash/输入范围/代码政策/模型/提示词版本且已有合格语义回执时可复用。L0/L1、S1新链及S2/S3首次语义验收必须各有真实调用；正式首次禁止复用语义输出，允许PDF解析缓存。显式开发修复接续按当前卡保兼容复验链，不算同版首发；以日志的request/attempt/model及实际usage核验，usage未知不得填0。

下列为新路线初始研发硬上限（不是实测性能或通用付费授权）；常规执行绑定现有可用模型或池、价格表/币种及费用计算方式。旧21入口均已结束；现行研发资源/真实次数只以§7.34的显式重分配为准。不在本规划指定供应商或新建gateway。常规每家公司一次完整尝试：从入口启动、registry、获取/解析、全报告导航/必要正文阅读、抽取/语义复核、内部重试到最后导出，绝对deadline≤900秒、输入＋输出token合计≤120000、实际物理请求（含失败/切换/verify）≤16次、费用≤人民币10元等值，任何一个到达即停止。预算在发请求前预留，未知usage按预留上限计；失败、模型切换和内部repair不重置预算。

2026-10-17计量裁决：120000约束的是有依据的输入＋输出token；UTF-8 payload字节＋framing是无法可信计量时的保守准入上界，不是实际usage或费用。允许在同一物理发送预算接点绑定与实际部署型号、分词器/计数接口及消息/schema封装相匹配的可核计量依据，保留依据版本、预留与实际usage；仅数正文、套同名模型、经验除数和fake usage均不合格。资料不足继续原保守上界；失败和unknown usage继续占预留，不能为跑通而清零。逐请求预留后允许用供应商返回的有效usage结算；静态全流程字节上界不等于实际token总量，不能仅因其超过120000而禁止§7.1的有界首家观察。常规资源验收仍须核模型/池、价格、容量及权限，不追改原失败。

| 阶段 | 首次完整尝试上限 | 后继完整尝试上限 | 总时长额度（各尝试相加） | 总token/保守账本额度 | 总费用硬上限 |
| --- | --- | --- | --- | --- | --- |
| L0/L1合并 | 4（首家包含在内） | 旧18入口结束；§7.30仅工程修复，新增真实入口0 | 8490.367203秒（累计上限不变，非授权） | 1288088（累计上限，余额不构成授权） | 80元目标；历史费用unknown，成本未评估；本卡新增外呼0 |
| S1新链12家 | 12 | 12 | 21600秒 | 2880000 | 240元 |
| S2每一组20家 | 20 | 20 | 36000秒 | 4800000 | 400元 |
| S3另100家 | 100 | 100 | 180000秒 | 24000000 | 2000元 |

L0首家旧14入口已结束，累计750403账本/48物理请求/4103.5131548429543秒（原历史混合计时＋第14次supervisor408.0487765856087秒），有效usage346135与unknown预留404268分列，费用unknown；第8次0外呼仍计入口。第14次6物理请求均有usage，其中一次响应解析失败后换源，形成5份有效业务回执。G2新增两窗已用，累计及当前授权见§7.28；各次失败及旧计时不重算，已耗入口不退，不将首家余额授权给其他公司。

开发4家后报告实测并复核预算可行性；S2/S3首发运行目标是单公司P90≤600秒、平均费用≤5元，硬上限仍为900秒/10元，超过目标就该项未过。冷/热PDF缓存分别记录，不能从热缓存推导冷启动性能。累计运行时长、实际墙钟、排队等待、人工源核/补救成本分列；无费用依据或成本未知不得宣称成本达标。

超过目标先处理实际共性原因或收窄一次交付范围，不能牺牲主要业务召回、关闭语义调用或用无限重试。确有必要调预算须在下一次观察前由A基于实测明确更新版本和授权，原轮仍按原门槛判定，不追溯改分；涉及新增付费/生产权限必须取得对应授权。绝不把本表总上限直接当成获准花费金额。

### 7.1 B1首家现有池真实开发观察（2026-10-17接续裁决）

用户已重申沿本地config/13_llm.json的负载池选源、不可用时换源。该配置足以定义调用路由，不要求用户再交六份型号/计费/分词资料才允许接入。仅对歌华有线这一家首次尝试，按[执行卡§11](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md)授权现有账号/公共网关的真实开发观察；不新增服务、充值、购买或生产权限。

- 冻结配置hash、逻辑profile、池成员与调度/故障切换政策，逐请求记录实际resource、配置model及响应model（未返回则未知）。无需永久锁单一模型或另造随机路由，现有weighted_fair分配符合池内选路意图。
- 保留900秒入口deadline、16物理请求、120000 token总账；失败、切换、repair、verify均计入。按每个即将发送请求的完整payload字节加封装及最大输出保守预留，得到有效usage才结算释放余量；usage缺失保持预留。只有单次准入成立才发送，不能拆账、用经验除数或假usage绕过上限。
- 未知上下文按有界请求及现有网关错误/切换处理，不声称已证明容量。每个物理请求完整序列化payload≤65536 UTF-8字节、最大输出≤4000 token；不能以缩块为由漏读主要业务。具体超限或未读须保留缺口。
- **费用例外明确限于这一首家观察**：有可信价的来源照常核费；无可信价时费用记unknown，不能填0、虚设价格或宣称≤10元。仅靠请求/token上限不能保证人民币费用上限；本次允许先取得真实业务与usage证据，10元及阶段80元的成本达标均保持未评估，不能宣称在原货币上限内完成。原历史结果不追改。
- 本次只放行首次1次，无额外探路调用；正式入口启动即计该次，不等发送成功才计数，失败也保留。后继及其余公司由A据实测另裁决，不自动扩到4/12/20/100。业务质量与资源成本分列，成本未知不阻塞本次启动，也不自动获得规模验收通过。

### 7.2 B1首次失败与原有后继裁决（2026-10-17）

A审核b1c57236：歌华首次已用1/1、实际物理请求1次，三视图均extraction_failed，无claims，208页未进入正文发现。59707字节payload加256封装及1000最大输出预留60963，ProxyError后usage未知；余59037不足下一次同样请求，发送前终止，没有实际换源。首次unknown预留按原合同保留，费用unknown，不推断远端未收到或未计费。

按[执行卡§12](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#12-b1-r恢复真实出口与换源余量完成唯一后继)条件授权本家原计划中唯一后继0/1：B先持久化必要首次证据并清重复临时产物，核实际进程出口，再用本家实际序列化请求证明一次unknown失败后仍有跨源发送和合成/核验的准入余量，完成直接回归和新快照冻结后自主执行。不增加真实探针或第三次机会，不要求新的208页fake全流程方案。环境/权限仍阻塞则停止，不先浪费后继；不能据此重开等六来源资料的暂停卡。

后继保留单次900秒/120000 token/16物理请求、65536字节完整payload及4000最大输出上限；首次＋后继累计仍为1800秒/240000 token/32请求，首次60963保留在累计账。逐请求预留、有效usage结算、失败/unknown占预留不变。允许只在本次隔离绑定降低同源重试以优先沿原池换源，冻结override，不改生产默认配置。**§7.1费用unknown例外明确仅延续到本家这一次后继**；已知费用仍核原上限，无价来源不能宣称≤10元或阶段≤80元，成本达标保持未评估，无新增购买/充值。

业务门槛不变，B1/A1尚未通过。首发观察进度1/4；该公司首发可用0/1，未交付核心按阶段统计记0/19、公司召回0%，不是逐项语义已评估；准确率/数字错误及6负例不可评估，不以无输出计通过。后继未启动，补救结果未评估；其余3家不在本卡授权，S1/S2/S3不开放。

### 7.3 B1原两次耗尽后的专项裁决（2026-10-17）

A审核167f07ec：原首次1/1和后继1/1均已用尽，业务仍未通过。后继100.132秒、3次物理请求，是三个独立地图请求而非同一次换源；两次HTTP 200有效usage为7015、7035，第三次404无usage保留21183，后继总账35233、费用unknown。关闭客户端又出现Event loop is closed、退出码1。两次合计156.67秒、4物理请求，14050有效usage＋82146未知预留＝96196账本占用；有效token和未知上界不混称实际token。

用户确认404配置已修正，不能改写原失败；A未另行实测新配置。A只读重建208页请求计划，两种情形需37/46次，均超过16；四笔恢复预留可入账不足以证明全链可运行。下一步以[执行卡§13](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#13-b1-c修正全链请求计划与运行收尾条件执行一次专项闭环)为准：先以实际正文证明主路径≤15次并留1次供换源/repair/补源共享，修复客户端事件循环生命周期和部分地图覆盖，完成真实大载荷经LlmClient换源的模拟transport直接回归及新快照冻结。不能仅因404已修正立即重跑。

**A新增条件授权一次第三次完整尝试，专项0/1**，不是重置首次/后继或追认已运行。前置成立后B自主执行；仍为单次900秒/120000 token/16请求/65536字节payload/4000请求最大输出，逐物理预留与usage结算不变。专项取原B1累计1800秒/240000 token/32请求的余量，原96196保留；即便专项用满120000累计为216196，不增加L0/L1总时长/token额度或公司数量。§7.1费用unknown例外仅延续本家专项，已知费用仍核原上限，不能宣称未知费用≤10元/阶段≤80元，不新增购买/充值或生产权限。

原19核心/6负例、公司可用门槛、补充抽审和容错不变。原两次都无三视图，首发及补救交付召回均为0/19，公司可用0/1；准确率/数字错误/负例不可评估，不以地图成功算业务通过。本卡最多两个局部共性修复迭代；全链计划仍不成立则不启动专项，专项失败则停止并提交路线/资源重规划，无自动第四次。其他3家、S1/S2/S3未授权，原失败和绑定均保留。

### 7.4 B1专项失败后的局部业务验证与资源重规划（2026-10-18）

A审核9cca3f5b：接受14次静态请求计划、客户端正常收尾和成功地图覆盖；专项1/1已用且失败。专项363.318675秒、3物理请求，地图有效usage29516，正文首请求超时无usage保留52068，合计81584；下一来源需52072、余38416，发送前拒绝。60000的单请求恢复上界不能证明已消费地图后仍能恢复或完成末端。三次累计519.986252秒、7请求、43566有效usage＋134214未知预留＝177780账本，余62220；全部费用unknown，不把账本混称实际token。

A只读静态重建同一208页、六来源完整payload：三种选页下地图2＋正文10，尚未合成/核验的保守预留为586196、593684、605971；这是无法可信分词时的准入上界，不是实际token/费用，不证明实际120000token必然不足，也不构成直接放大预算的理由。A上一卡只补请求数和单请求一半上界，没有证明已消费＋一次unknown＋剩余正文＋末端的可执行性，本次纠正。原三次按原合同保留失败，禁止第四次同样完整重跑。

当前[B1-D执行卡§14](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#14-b1-d先交付真实正文的可靠部分再裁决整报告资源)先沿原owner形成“正文→条件→主张→局部核验→query/export”的最小切片，逐块保留可靠结果，缺项/未读仍明示。专项成功地图只可按该卡核身份后作为内部导航，不能当本次新调用、正文已读或完整报告合格语义缓存。局部真实输出不能与原失败拼成正式通过，完整骨架/语义标志保持false；整报告原19核心/6负例及18/19、≥98%等门槛不放宽。

**A新增条件授权一次局部真实验证0/1，完整运行授权0次。** 局部静态全计划须包含正文、合成、核验、输出增长和一次unknown跨源恢复，合计预留≤62220，最多900秒/8物理请求，仍守65536字节payload和4000请求输出。直接验证、新快照及局部scope冻结后B自主执行；开始即记为累计第4个真实入口，失败也计用尽，不增加第5次或任何公司。旧177780保留；新旧仍≤1800秒/240000账本/32请求，不借其余公司预算。费用unknown例外仅延续这一局部窗口；有价照原上限，不声称≤10元或阶段≤80元，无购买/充值/生产授权。

本卡须同时提交完整报告各阶段的payload/预留、无故障/一次unknown路径、增长上界、末端留额与最小差额；不等待六份资料、不套usage比例、不无限压缩。局部计划不成立就不发送，两个共性局部迭代或一次局部真实窗口用尽即停。A根据真实业务切片和该资源表统一裁决完整路线/预算，本卡不追认完整B1或放行B2。当前三次均无可审核心交付，阶段交付召回仍0/19（语义逐项未评估）、可用0/4；局部已审事实另列，不将未读写未披露。

### 7.5 B1局部失败后的非空调用链修复与资源定稿（2026-10-18）

A审核920aea41：局部验证1/1已用且失败，不能因退出码0或两笔空profiles一致判定业务成功。本次477.564630秒、2物理请求；gemini超时保留13633未知预留，zai真实换源成功，2262输入＋12327输出＝14589有效usage，请求输出仅2500；合成前重复留恢复额停止，publish又因身份变动清空解释而失败。提交的9项manifest匹配，但检查点仅有两笔复用地图回执，无真实正文response_payload/条件/主张，不能用HTTP成功或usage证明语义内容。事后两处补丁未经过新真实核验，不改变本轮失败。

四次累计997.550882秒、9物理请求，58155有效usage＋147847未知预留＝206002账本；原余802.449118秒、23请求、33998账本，全部费用unknown，余额不是新入口授权。原19核心/6负例无可审交付；阶段交付召回0/19、公司可用0/4，语义逐项、准确率/数字错误/负例仍不可评估。

原局部表合成/核验没有计入非空条件/主张/原生事实，不能作为末端上界。A用相同正文的14模拟条件＋7主张、尚不含原生事实，核验完整payload预留14600，已超表中11774；仅为离线反例，不是实测token或业务结果。原整报告749989—766497同样只是旧构造估计，不能作为严格上界、最低资源需求或放大预算依据。

当前按[B1-E执行卡§15](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#15-b1-e修复非空结果的完整调用链定稿可执行资源方案当前卡)，B连续修复成功结果留存/身份切换、非空末端与一次恢复消耗，并用同一原owner、真实provider/client适配器加模拟transport走完隔离保存/查询/导出，提交一次资源定稿。真实响应若已缺失须明示，不能用fixture重造历史或宣称真实重放。原生数值、源先行与未读/未核状态保护不变；模拟结果不算真实核验或可用公司。

**本卡真实调用授权0次，不批准第5入口或完整/局部真实重跑。** 最多两个共性局部修复迭代；前置清无依赖垃圾，收尾清本人临时产物，权威证据只保留一套。卡末A根据非空完整调用链和资源方案统一裁决下一份真实合同，不再凭小样例/空payload加算放行，不等待六份渠道资料、不造平台。费用unknown新例外未延续，无购买/充值/生产/其他公司授权。质量与数量门槛、原四次结果均不变。

### 7.6 B1-E工程审核与B1-F短段真实证明裁决（2026-10-18）

本节保留上次发卡判断；当前执行及额度由§7.7显式接续，33998/240000不再作为本窗口现行额度。

A审核d12f6a56，独立同入口组合复验3 passed（135.87秒）：换源、超请求输出按有效usage入账、同owner保存/查询/导出及后续失败保留已核结果成立。接受第4次真实正文缺失、不能回放的如实说明；fixture不是歌华业务成绩。R16仅在上述已证范围接受，R17接受资源披露，不接受“79811是最低必要资源”或末端上界已证明。

当前两项直接阻塞：局部合成/核验全带第18页六条原生事实，而第12–13页未引用它们；运行计划器调用resource_probe的固定14条件/7主张，并据此设准入ceilings。该值既可能排除可做的小切片，也不能约束实际模型增长。79811/97408仍是该实现及模拟载荷的静态开销，不是实际token/费用、可信上界或涨预算依据。修复只限实际核验依赖和真实载荷准入；不重新建设预算平台。

本次A显式替代§7.5的“下一真实合同待裁决”：按[B1-F执行卡§16](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#16-b1-f修正局部核验范围与准入在原余量内交一条真实主张当前卡)，最多两个共性局部迭代，前置通过后B自主执行**一次短段真实证明0/1**。范围仅原歌华源第12页主营段的冻结字符区间，不重跑地图、不把它当全报告发现。至少一条实质主营主张经过真实发现、合成、核验、原writer及query/export；未读、未核和完整标志仍明示。原19核心/6负例及完整B1门槛不变；没有完整三视图不能增加可用公司数。

新增入口必须同时满足：本窗口≤600秒、≤6物理请求、≤33998账本，原四次累计加本次≤1800秒/32请求/240000账本；每请求payload≤65536字节、请求输出≤4000。正文、非空末端、一次共享恢复和实际超输出风险均纳入冻结计划，真实返回超限则如实入账并保留未核结果停止，不再发请求。不能以模拟回复当真实输出上限、释放unknown或借其他公司额度。前置/计划不成立即不发送，不用掉次数也不自动新增方案。费用unknown例外仅延续本次短段验证；有价仍查原上限，不能声称≤10元/阶段≤80元，无购买/充值授权。

本次是A新发的有条件第5入口，不追认此前有权运行；启动即1/1，不自动第6次或完整重跑。失败或额度用尽立即交A。卡末必须据真实结果及现有资源表作完整路线继续、收窄或终止裁决，不继续滚动新增小片段专项或扩展fake工程。数量仍为1→4、12、20（失败最多另20）、100；容错/补救按§3–6执行，非主要遗漏可限用，已知主体/期间/数字/方向及依赖错误必须处理。

### 7.7 B1-F未发送后的接续裁决（2026-10-18）

本节是已结束的第5次窗口合同，原成绩和停止决定不追改；当前行动只以§7.8为准。

A审核3bc3024f：独立4项直接测试通过，原冻结计划8264＋9382＋7593＋9382＝34621可重建，超过原余额623时未发送符合合同。移除固定模拟回复、局部records/核验targets筛选的已证部分接受。仍有一个范围内P1：`report_interpretation.py`的`cited_evidence`继续合入全量`structured_evidence`；实源离线捕获的合成请求records为0，`source_pages`却包含12、18—25页，物理请求预留17493。该捕获没有发送模型，不是业务成绩。详见[审核§29](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#29-a审核3bc3024f工程部分接受引文范围仍阻塞接续原未用授权)。34621是静态计划和可执行发送边界，不是实际模型输出的充分上界或成功保证。

**A显式接续原§7.6的未使用0/1，不新增专项或尝试。** 按[执行卡§16.4](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#164-审核3bc3024f后的同卡接续当前执行条款)，B一次性完成引文范围收尾、直接回归、冻结及该次真实验证，不再交一轮纯压缩方案。来源、407字符scope/hash、目标和唯一owner不变；全部发送载体及引用校验都须遵守实际已读片段，页外六条原生事实留在原存储且不标已核。

本窗口账本由33998调整为**40000**，≤600秒/6物理请求不变。原206002保留，本家累计上限由240000调整为**246002**（追加6002，约2.5%）；累计仍≤1800秒/32请求。L0/L1合并账本改为966002，其余3家各240000不变。调整依据是当前34621的真实载荷静态计划及5379执行余量，不采用旧749989—766497估计或实返输出比例扩额。B须以修复后实际执行身份、完整载荷及一次共享恢复重新冻结计划；计划不满足40000则停止，不缩源凑数或自行再加额。余量不能同时重复抵扣多个后续请求。

逐物理预留、有效usage结算、unknown占预留、每请求65536字节/请求输出4000不变。供应商实际超输出如实入账，可能使一次返回越过账本边界，不能声称绝对约束；超限即停后续，保留响应和未核状态。一次恢复由换源/repair共享，已用后不再扣第二次恢复。费用unknown例外只延续这次原未用窗口，有价仍核原费用上限，不能声称≤10元或阶段≤80元；不授权购买、充值或新账号。

启动即本次1/1及累计第5入口，没有自动第6次、完整重跑或其他公司授权。前置失败未发送仍是0/1；失败也交可定位材料，A据此作完整路线继续/收窄/终止裁决，不滚动派小片段专项。单条真实成功仅是局部可靠交付；完整B1仍按19核心至少18、三视图实质完整、已审准确≥98%、6负例实际评估通过和底线处理验收。数量、容错和补救按§3–6不变：次要遗漏可限用，有据歧义可unclear；主体/期间/关键数字/方向/否定或计划错误必须修正或隔离依赖，无法补救须说明原因、范围、影响及恢复条件。原未读/未核不得算未披露或负例通过。继续不归档、不扩批，生产not_authorized、规模声明false。

### 7.8 第5次失败后的完整路线裁决（2026-10-18）

本节为77c76156之前的已结束离线窗口合同；当前执行由§7.9显式接续，不据此重判旧五次失败。

A审核21df1ce0：页外引文已退出实际合成/核验载荷，五条发现条件均引自第12页冻结片段；第18页六条原生事实仍保留且未标已核，旧范围P1关闭。第5次真实入口151.782221秒、2请求、9029有效usage，费用unknown；核验未发送、七条保存候选均unclear、三个完整标志false。19核心无可审核交付、6负例未评估，不能报准确率达标或数字错误0。累计67184有效usage＋147847未知预留＝215031账本；五次失败、原合同及证据不变。

两项主要阻塞须合并处理。其一，实际核验完整请求的保守预留为14262，已用9029＋核验14262＋原共享恢复9382＝32673，仍在原40000窗口内；实际触发的是阶段cap 12972，不是总账耗尽。B按冻结卡停止正确，A上一卡以一份正文体积设阶段边界低估了条件/主张增长。本次修订后续契约：按完整实际payload、已用/unknown、剩余必要阶段和一次共享恢复判断准入，阶段估计用于规划与预警，不能单独拒绝同时满足已冻总账、payload、输出、请求数及deadline硬约束的必要核验；真正超限仍停，unknown不释放，恢复不重复计留。其二，七条真实合成候选全部将报告资产ID写入supporting_record_ids，本次records为空，均不符合引用契约。需明确可用condition/record/Evidence ID集合，无原生record的文本主张可按协议用条件证据并留空record引用；不猜映射、不静默删依赖、不手改原响应。探索/计划不得升级当前经营，未知引用继续隔离。

新计划中的恢复留额须随实际待恢复请求重算，原9382只用于旧计划比较，不能冒充增长后请求的充分上界；所有必要阶段及一次共享恢复须同时可执行，不重复使用同一余量。

**路线裁决：继续LLM主导的完整报告路线，结束反复短段试跑；本窗口新增真实调用0次。** 按[执行卡§17](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#17-b1-r完整报告路线的契约修复与真实响应回放当前卡)，B在一个连续窗口内完成上述共性修复、真实发现/合成响应的离线回放及完整208页首选执行方案；最多两次共性局部迭代，不另跑208页fake专项、不建平行owner/预算平台。回放不产生真实核验成绩，保留全部原条件/候选和失败语义，错误引用不能通过伪造核验洗白。分片仅生成有依据的主张，未核维度本地待核，不强迫七维占位；整报告七维/三视图及原19核心至少18、6负例要求不减。

完整方案须覆盖208页正文发现、必要上下文、源先行漏项与三视图核验；分别列无故障、一次unknown恢复及响应增长路径的完整payload、请求、保守字节预留、实测usage和最小差额。只提一个首选方案，不把旧749989—766497估计当实际token或直接大幅加额依据，也不以所有静态字节合计须≤120000作为一切真实观察的前提。下一次A审核直接裁决完整报告的可执行范围/预算/次数，或终止当前实现方案，不再滚动发短段试跑卡。当前不追加预算、不延续新费用unknown例外，不授权第6次、真实探针、付费调试、新公司、购买/充值或生产。

数量、门槛及补救仍按§2—6：4→12→20（失败最多另20）→100；S2首发18/20、补救19/20，S3首发90/100、补救95/100，首发宏召回≥95%、已审准确率≥99%及分层/底线条件同时满足。非主要遗漏可限用、有据歧义可unclear，已知错误及依赖必须修正或隔离，无法补救须说明原因、范围、影响和恢复条件。B1/A1未过，不归档、不扩批；生产not_authorized、规模声明false。

### 7.9 完整报告分层阅读与一次真实交付裁决（2026-10-18）

A审核77c76156：阶段估计不再单独拒绝满足总账的必要核验、文本主张可留空record引用、未知资产ID仍隔离，在已证范围接受。独立直接测试3 passed；原真实响应owner回放复用1 passed/126.98秒，只证明离线核验发送及持久化，不是歌华真实成绩。尚有P1：物理预算在HTTP 200时记success，随后schema repair再发仍记success，现恢复判定仅按status不能识别这次恢复；须在原物理预算/重试接点按真实重试关系统一消费唯一恢复，不能每请求重置或多扣一次。

原资源表仅算发现而未算合成/核验，不能据此批准完整闭环。608819−30971＝577848是**仅发现**的差额；662758−30971＝631787才是**发现＋一次恢复**的差额。原JSON首选reason把577848用于后者，须在交接中旁挂更正，原表与§32留存；二者均非实际token或费用。

**产品执行策略改为分层阅读。** 新身份采用产品契约`company_profile_product_contract.2026-10-18.llm-led.v3`：全部208个物理页可进入导航，真实LLM选择主业、收入构成、变现机制、重要投入及上下游的完整上下文/必要续页；至少一次候选答案不可见的独立上下文源先行查漏，有界补读潜在主要缺口，再合成并核验三视图。不得把A的19项条件、标准答案或公司固定页号送进选页器。结束“未选中附注全部逐字发现后才准交核心画像”的默认循环；导航覆盖、正文已读范围、核心可用分开版本化。未读补充附注保留未读和使用限制，不算未披露；已知主要板块或关键上下文未读/未核仍不能完整。导航可能漏识别的风险由独立源审和S2/S3实测评估，不许诺零遗漏。原合同和五次结果不追改。

按[执行卡§18](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#18-b1-g分层阅读完成一家真实三视图当前卡)，B在一个窗口连续完成实现、最多两个共性局部修复、直接回归、冻结、**一次完整报告真实运行0/1**及交接。条件是共享恢复P1修复、分层阅读的真实载荷/非空末端可准入、相关直接回归及新快照已冻结。沿原owner及本地模型池选源换源，不新增账号/充值/平台；旧响应仅作离线回归，新首发不复用旧语义输出，允许PDF解析缓存。

- 窗口固定900秒/120000账本/16物理请求，每请求完整payload≤65536字节、请求输出≤4000。入口启动即记累计第6次及本次1/1，没有第7次或额外模型探针。主路径含源先行查漏须≤15次，余1次为全窗共享恢复；换源、schema repair及额外补源共用，不逐阶段重置。正常已计划的核心续页计主路径，不另造免费调用。
- 每次发送用实际完整载荷、已用/unknown、必要后续阶段及一次按实际请求重算的恢复判准入；有效usage结算、unknown保留，已耗恢复不再留第二次。不能用全部未读附注的静态字节总和卡死启动，也不能以空末端或模拟答案放行。响应增长超硬约束时保存真实响应和可靠部分后停，不切掉主业后声称完整。
- 旧215031账本/1149.333103秒/11请求不清零，新旧累计按§7活动表。**费用unknown例外仅明确续开本次完整窗口**：有价照原上限核费，无价记unknown，不编价格、不声称≤10元或阶段≤80元；无购买/充值授权。本次业务与成本分列，不因unknown阻止这一窗口，也不据此放行规模运行。
- 原19核心至少18、六负例实际评估、三视图/七维实质完整、已审准确率≥98%、主要数字及主体/期间全查不变；A独立核原文及至少20个补充对象（不足全查）。非主要遗漏、有据歧义可以限用/unclear，不能豁免整个主业、核心数字或视图；已知错误与依赖须修正/隔离，无法补救交具体原因、影响及恢复条件。

前置仍不成立就不启动，交最小断点和资源差额；一次真实失败或硬上限到达即停止，无自动后继、其他公司或扩批。A下次根据完整真实结果决定B1/A1是否通过、支持范围是否收窄或此策略是否结束，不再派短段/纯预算压缩卡。继续不归档、不扩批，生产not_authorized、规模声明false。

### 7.10 第6次失败后的执行重整与有限接续（2026-10-18）

本节显式结束§7.9的已用1/1，旧六次合同、失败、unknown预留及原文均不改。A接受本次失败披露：4请求/141.034100秒，34975有效usage＋78082未知预留＝113057账本；只有导航，正文未读完，三视图为空。累计102159有效usage＋225929未知预留＝328088账本；19核心、6负例及准确率/数字错误不可评估。

**路线裁决：继续LLM主导分层阅读，重整当前不可续跑的大批次实现，停止从头盲目重跑和短段专项。** A对原单次恢复/末端留额假设不足负责。主要问题是：跨源发送重置attempt导致恢复漏计；实际末端留额只接在partial分支，layered没有同等保护；查漏只处理首批时，已请求而未读的必要页可被当作普通补充缺口。A分块边界反例中，请求补读2/3页、只读2页，仍得到draft_complete=true，不能接受。

唯一下一卡为[执行卡§19](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#19-b1-h可续跑的完整三视图交付当前卡)。B连续完成局部修复、直接验证、冻结和开发接续，不逐模块等A。复用现有checkpoint/owner，不建预算或重试平台。第6次两份成功地图可作为显式标识的开发导航输入复用，核报告hash、原始请求/响应/覆盖及模型/提示词/导航语义身份；输入或语义不兼容即重做，不猜兼容。正文发现、独立源先行查漏、合成与核验必须真实完成。该任务是开发接续而非新的未见首发；不改旧六次失败，不抵扣S1/S2/S3，不能把导航复用包装成新首发。后续正式首发禁语义复用规则仍有效。

- **固定资源：**一个开发任务、最多两个真实入口窗口0/2（累计第7/8次），每窗≤900秒/120000保守账本/16物理请求；整卡≤1800秒/240000账本/32请求。窗口之间累计计账，unknown不退、不冲销；旧余额不并入，第二窗用多少计多少、不要求用满。不是240000实测token或人民币。新本家累计上限568088/3090.367203秒/47请求，其余3家未授权。
- **发送与恢复：**本卡每次物理请求完整payload字节＋256＋请求最大输出预留≤24000；默认公共硬限不变。最多4次恢复发送在两窗共享，每个逻辑请求最多1次；换源/同源重发/schema repair统一按逻辑父请求计数，不能靠新request_id/attempt=1绕过。正常模型请求的有界补读计业务请求，不伪装免费重试；HTTP 200后repair仍计恢复。沿现有池选源、不可用换源，在本任务内回避已确认失败来源，不修改全局池或代理。
- **额度依据及限制：**第6次导航和正文两个不同逻辑阶段均发生unknown，一次恢复并不足以覆盖；旧unknown78082占窗65.1%。单次预留24000使两笔unknown最多占48000、仍留72000窗内账本给其余阶段；整卡恢复上限4次是有限故障容忍设计，不保证四次都能发送。两个窗口用于保存/恢复同一任务而非加大单次硬上限，不能把240000当实际所需量或成本实测。完整路径能否在该限制内成立仍须R24实载验证及R25真实交付，不能拿这些算术取代可行性证明。
- **先保可交付末端：**使用真实源和非空条件/主张的完整序列化载荷，离线验证正常路径、两笔不同阶段unknown及真实已见响应增长三种情形，覆盖读取→查漏→合成→核验→query/export。所有后续必要阶段有留额，阶段估计不能单独挡住总账内的必要核验；余量不足时停止补充细节，先完成已支持核心。不能切掉主要板块或用空壳/固定答案证明可行。实际响应超过请求输出数不等于已超总账；有效usage按实际结算并重估后续，超过真实资源硬限才停后续，保存原响应，不能截JSON/清unknown凑数。
- **保存与续跑：**每个成功响应和覆盖原子保存；每个核验完成的独立主张及时经原owner交付。后续失败不抹去可靠结果，未核候选保持待核/unclear。第二入口仅在同一冻结代码/源/处理政策/提示词/schema下续跑未完成阶段，不重跑有效地图/正文，不边改代码边拼最好成绩。须改冻结代码、引用/覆盖不可信、底线错误不能隔离或硬限耗尽则停止交A。
- **费用：**仅这两个开发窗口沿用现池费用unknown例外，无价格不编造，不声称≤10元/阶段≤80元；有价仍核每窗原货币上限，不授权账号、充值、购买、全局配置或生产变更。S1/S2/S3及全市场成本验收不豁免。

前置直接验证、完整载荷方案及新快照冻结后B自主执行，不另等A发“第7次确认”。第二窗须确有可恢复状态及剩余阶段准入证据，否则不启动；两窗耗尽仍无三视图，则结束本实现方案、提交能力/资源限制和替代建议，不自动第9次或同类压缩卡。保留原19核心至少18、6负例实际全查、七维/三视图实质完整、已审准确率≥98%和底线；有据歧义与非主要遗漏可限用，但不能借此增加可用公司数。通过A1才有B2，4→12→20（失败最多另20）→100数量及§3—6容错/补救不变。

### 7.11 第7次失败后的证据接续与最后窗口（2026-10-18）

接受475b728f的失败留存，B1/A1未通过。第7次133.203747秒/1物理请求/8394有效usage，费用unknown；13处引文中3处原本精确、其余10处均能仅按空白差异在所发页/片段唯一定位。B“每条引文均非精确子串”的归因不成立；原报告/首次分数不改，在审核§37旁挂纠正。定位后仍有行业表述冒充公司行动等语义风险，不判10条条件通过。当前没有已核主张，19/6及准确率/数字错误仍不可评估。

**A重整开发冻结，而非扩大试跑：**原B1-H两个入口已用1/2，仅显式改绑未用第8次到执行卡§20的新冻结快照。允许重验第6次导航和第7次原始正文响应，保留原版本/请求/账本及派生链；新版本重新定位和核验，不称同版首发，不将旧失败改判。B先离线修引用定位/上下文/局部隔离，并以非空真实对象验证完整最后窗口，条件成立自主执行，不再等待逐项批准。第8次冻结后不再改码拼结果。

- **资源不增加：**第8次≤900秒/120000账本/16物理请求，每发送完整payload字节＋256＋请求最大输出≤24000、请求输出≤4000。原B1-H两窗仍≤1800秒/240000账本/32请求，恢复共享≤4、每逻辑请求≤1（跨源/重发/schema及引用repair均计），第7次已用133.203747秒/8394账本/1请求/0恢复；不能将它的余额转入第8次。七次累计1423.570950秒/336482账本/16请求；第8次全额使用后最多2323.570950秒/456482账本/32请求，仍在原本家568088/3090.367203秒/47请求上限内，未用差额不构成授权。其余三家与L0总额不新增授权。
- **必须交完整闭环：**最后窗口从第7次重新验证的正文接续，覆盖剩余必要阅读、候选不可见的源先行查漏/有界补读、三视图合成/真实核验及原owner读写，末端不能再留到未来窗口。111890仅5批正文预留，不是完整可行性证明；以实际非空载荷、响应增长和一次unknown恢复重估，不用空壳/删除主业放行。正常路径可用实测usage校准，实际发送仍逐次保守预留/结算及留额；全部未来最大字节预留之和不是实测token，也不额外设成必须小于120000的静态门槛。预期低usage不能替代已结算额度。无完整可行计划则不启动，结束当前实现方案；不派另一轮资源压缩或短段。
- **不放宽底线：**产品§9.2规定排版差异的原文回填和语义独立核验；坏对象局部隔离、必要缺口挡完整，已核独立结果保留。原19核心至少18、六负例实际全查、七维/三视图实质完整、已审准确率≥98%和A补充对象审查不变。沿现池与unknown费用例外，不编单价，不声称货币成本达标，不购买/充值。第8次后仍失败终止当前实现方案，无第9次/探针/换公司/扩批；下一步必须作能力或资源取舍裁决，不能自动同类续额。

### 7.12 第8次失败后的实际入口验证与实施取舍（2026-10-19）

接受24e8cd2f的失败留存，B1/A1未通过。第8次104.525174秒、0物理请求、0新增账本；磁盘JSON中的数组被Python模式严格校验当作tuple类型错误。A对同一原始响应独立验证：Python校验5项tuple_type失败，JSON校验成功读入10条件/13引文。这是可离线发现的程序边界错误，不是模型语义错误或增加预算的依据。既有15页模拟回放没有进入真实磁盘续跑分支、全部模拟核验为unclear，不能证明完整入口已就绪。

**结束B1-H以真实入口反复探路的执行方案，不续第9次。** 保留真实LLM分层阅读路线及有效实现，但先完成一次有退出条件的整体验证再决定是否继续本实现。当前B1-I只授权执行卡§21/R28—R29：一个连续窗口，目标一个工作日、最多两次共性局部迭代，新增真实入口0、模型请求0、付费0、其他公司0。使用完整208页源和实际操作入口/绑定加载/owner，分别证明新建与磁盘JSON续跑可到非空三视图、保存/查询/导出/重读；外部传输明确模拟且禁止外网。严格校验和预算不绕过，模拟核验可证明程序保留合法主张，但不能计19/6或真实可用数。

B自主修直接阻塞及必要回归，同窗交完整结果、失败边界和最短实施取舍；不再仅交测试计数、压缩表或另一次准备申请。两次迭代仍失败即交具体不可实施原因与替代建议，停止该实现方案；离线通过也不自动恢复真实授权。A下一次须裁决完整可执行性、必要能力/资源取舍及是否值得重新授权，不能自动续同类修补卡。B1标准、4→12→20（失败最多另20）→100、容错/补救、生产not_authorized及规模声明false不变；旧响应/绑定/次数/分数不改。

### 7.13 B1-I局部接受与一次真实业务能力裁决（2026-10-19）

A审核97fb94a4：持久JSON解码修复、完整208页实际operator新建/续跑到query/export/新实例重读接受；模拟正向及坏引文/计划隔离只计工程证据，R28完整核验就绪仅部分接受。模拟把行业/战略句标observed不计业务通过；缺核验对象和单批/分批等价尚未由“没有报错”证明。A独立复现p13原文有“从技术环境来看”，但核验上下文仅48字符且无该限定，程序仍按PDF换行截段。这是当前应修的实质输入缺陷。

**取舍：保留LLM分层读报与已修owner；停止依赖全程120-token模拟回执的资源推断，不扩大公共账本或要求供应商保证usage。** 235316是14个模拟请求各自预留之和，只能说明这些请求若全部unknown便装不下，不能证明真实正常路径必超120000，也不是扩到更高上限的依据。接续旧真实地图/正文以减少重复成本，先形成并保存真实已核可靠结果，再完成主业必要阅读、独立源先行查漏和三视图；次要附注后置，已知核心缺口不豁免。不再发只补JSON/fixture的准备卡。

**B1-J显式授权一个裁决窗0/1（累计第9入口）：** 仅歌华、原208页源/19核心/6负例，先按执行卡§22连续修上下文和直接阻塞、最多两次共性局部迭代后冻结，再自主执行。入口≤900秒、总账≤120000、物理请求≤16，每请求完整payload＋256＋最大输出≤24000、请求输出≤4000；最多2次恢复发送全窗共享、每逻辑请求≤1，同源/跨源/schema repair均计且受16请求限制。不延长或拆第二入口；新窗不是旧余额，历史八入口/336482账本/unknown不动。新窗用满后本家累计至多2428.096124秒/456482账本/32请求，仍不提高原本家3090.367203秒/568088账本/47请求上限。只准现有池及本任务内失败来源避让，不改生产默认、购买/充值或模型探针。

沿用户既有现池裁决接续本窗费用unknown例外：有价按10元上限，无价记unknown、不称货币成本达标；有效usage如实结算，unknown占完整预留且不释放，不能将返回usage当预先保证。正常、一次unknown及尾部增长在实际请求接点验证，全部unknown下可有界失败，不新增“所有未来最大预留之和须小于120000”的启动门槛。必须有非空末端及硬限停下的路径，不能裁掉主业或伪造usage准入。

前置不成立、两次迭代用尽或真实窗口失败即停止本执行方案，交实际能力边界/可靠部分及最短替代建议，**无第10次、短段探针、换公司或额外预算**。本卡是A在B1-I证据后作的一次明确能力裁决，不恢复B1-H，也不自动产生后继。部分主张真实核过但核心未齐仍限用、B1/A1不通过；仅原19核心至少18、6负例实际全查、三视图/七维实质完整、已审准确率≥98%及无未处理底线才交A1通过。4→12→20（失败最多另20）→100及补救门槛不变，生产not_authorized、规模声明false。

### 7.14 第9次失败：终止整组合成方案，重整分批交付（2026-10-19）

A审核1bcfd517：必要上下文确已进入真实合成，未发送查漏页仍记不完整，以上修复接受；R30承诺的最早可独立主张先核验保存并未实现，不能因勾选视为完成。第9次582.067727秒/5请求/103510账本＝32049有效usage＋71461未知预留，费用unknown；18已定位条件、10条仅留在成功合成回执的草稿、发布主张/核验均0，19核心/6负例和准确率未评估。九入口累计2110.163851秒/21请求/439992账本＝142602有效usage＋297390unknown。

**B1-J按约结束，不批准第10次。** 用户已修正池配置，本地确认shared_semantic五成员且无luna、直连DeepSeek模型改为deepseek-flash；未做可用性探针，不追改第9次503/404或unknown账。这能减少特定无效请求，却不能解决所有合成结束前不核验/不持久交付，以及每个局部批次强求七维导致无上下文占位的问题；不能仅凭改池重跑原方案。

当前只按执行卡§23/R32—R33连续完成同owner的分批业务提交：本批源条件→仅本批支持的主张→真实运行时应有的独立核验→原writer保存/查询可见，再推进下一批；未核草稿显式待核，不冒充可靠主张。基于第9次真实原始回执和实际operator/磁盘恢复接点证明上述程序行为，外部核验传输明确模拟、禁止外网，不能计真实业务成绩。正常定性产品/客户类型/运营角色允许证据内归纳，不因无集中度或无行业术语拒绝已有内容；数字/主体/期间/计划等底线不减。

一个连续B开发窗口、最多两次共性修复迭代，不另建owner/调度/预算/审计平台，不重复完整208页fake专项。重点证明第一批核验/查询先于第二批合成，后批失败/进程重启/核验失败下正确保留与隔离、幂等恢复及必要缺口；回执中的草稿和模拟核验严格分开。只留必要证据，先清无用历史产物再开发、交接前收尾。达不到则交具体未实现边界并结束该重整窗口，不追加小卡或真实试跑。

重整完成后A一次审核实际业务提交边界、非空输出与源语义，再决定是否值得授权新方案真实业务验证；当前没有该授权，旧余额和池修正均不构成授权。公司可用标准及4→12→20（失败最多另20）→100不变；歌华仍须19核心至少18、6负例实际全查通过、七维/三视图实质完整、已审准确率≥98%及底线/A独立抽审。未读/待核、可靠部分、已审质量及成本分别报告，不归档、不扩批，生产not_authorized、规模声明false。

### 7.15 B1-K部分接受：退回原卡完成可靠交付边界（2026-10-19）

A审核7faec71b：分批合成→待核→本批核验→发布→下一批的代码顺序、局部提示词不强求七维及允许有据定性归纳接受；仅证明工程方向，没有新增真实业务交付。独立复核发现：分批路径绕过原claim/record硬约束，不存在的record ID仍可被标observed/verified；核验失败或缺结果时直接索引verdict造成未处理KeyError；所报第二批失败测试实际因超限跳过第二批，且没有走实际writer/query或磁盘operator。R32/R33撤销完成勾选，原B交接不改。详见审核§45。

不再根据测试名或回调宣称就绪，不放行第10次。按执行卡§23.1在原B1-K内集中完成硬约束、缺结果安全收尾及第9次真实回执驱动的原owner/query/磁盘重启验证；不同批次不能仅因同页就错复用回执。原最多两次共性修复迭代不重置，已用尽则交具体能力边界并结束；有余量一次交齐原卡欠交，不另开同类准备卡。新增真实入口/外呼/付费/探针0，不重复完整208页fake专项，不建平台。清理前置/收尾及既有工作区保护不变。

工程成立后A一次裁决新方案真实业务验证，当前没有该授权。九入口累计2110.163851秒/21请求/439992账本（142602有效usage＋297390unknown）和费用unknown不变；19核心/6负例、准确率、数字错误仍未评估。观察1/4、可用0/4；S1 0/12、S2 0/20、S3 0/100。4→12→20（失败最多另20）→100及原门槛/容错/补救不减：次要遗漏或有据歧义可限用，关键主体/数字/期间/计划错误不得确定外放，未读/未核不能当未披露；无法补救说明来源、影响及恢复条件。不归档、不扩批，生产not_authorized、规模声明false。

### 7.16 B1-K结束与能力收窄：停用语义续跑，交付核心三视图（2026-10-19）

A审核176e10d0：独立原三项直接回归3 passed，缺失record/引文检查、缺核验安全返回及受控第二批确实发送的修复在已证范围接受；实际operator与磁盘重启的模拟主张可查，query/export画像一致。但新增两个直接源挑战均失败：record核验为unclear且已隔离后，依赖claim仍observed/verified；同页条件已变时旧合成/核验仍被复用，旧condition的claim仍verified。B实际入口使用新造OFFLINE条件，未用原卡指定的第9次正文/10草稿，不能证明真实业务就绪。详见唯一审核入口§47。

**原B1-K按2/2结束，R32/R33未完成，不发第三轮返修或另一张纯准备卡。** A承认此前任务不断扩展续跑证明而未推进核心业务。现作明确能力取舍：暂不实现/宣称语义回执跨运行恢复；仅复用PDF解析缓存，新窗口禁止旧地图、正文条件、合成、核验及旧verified主张输入。本窗口中按批真实阅读→合成→独立核验→原owner持久查询继续有效；原生事实冲突必须同时隔离依赖主张，原文和独立可靠结果保留。不放宽主体、数值、期间、方向、计划/当前等底线，不以“停用恢复”掩盖冲突依赖错误。正常全市场恢复能力仍是目标，须在S3前明确补齐和验收，当前不宣称已实现。

**唯一下一业务卡：执行卡§24/T1。** 同一歌华完整208页来源、原19核心/6负例及产品契约v3不变；一个连续开发窗口，目标一个工作日，一次集中实现和必要直接验证后冻结，自主执行一份新语义快照，不再逐函数申请A或交新预算准备报告。前置含原owner的非空真实回执驱动验证、冲突依赖与非法引用隔离，以及绑定/持久JSON拒绝旧语义输入；仅缺失传输模拟，不能再用batch_commit_v3手工条件作为就绪证明。A评估的是完整三视图，非407字符或一条已核主张。必要源先行查漏和主要变现机制不可省略，普通附注未读可明确后置。

**A显式条件授权0/1新真实窗口（累计第10次），不是旧余额自动延续：** 前置成立且新代码/模型池/prompt/schema/源/命令/隔离存储冻结后B自主执行；每窗≤900秒、≤120000账本、≤16物理请求，单次完整payload字节＋256＋请求最大输出≤24000、请求最大输出≤4000；恢复发送全窗≤2、每逻辑请求≤1，跨源/同源/schema repair共计，不重置逻辑请求。后续核验及实际恢复留额依原总账动态判断，unknown不释放、实返超输出按有效usage结算并重估。超硬限停后续并保原响应，未核不晋升。沿现有本地池选源/换源，只允许任务内避让；不修改池/代理或默认公共预算，不购买/充值/新账号/模型探针。费用unknown沿既有开发例外，不能宣称≤10元或阶段货币成本通过；有价仍核原货币上限。

本卡不增加原本家568088账本/3090.367203秒/47请求累计上限。九入口439992/2110.163851秒/21请求不动；本窗全额使用最多559992/3010.163851秒/37请求，分别仍余8096/80.203352秒/10请求，余量不是第11次授权。静态字节预留不是token/人民币，不要求所有未来最大预留之和先小于窗口，也不以预期低usage代替已结算额度。

**结束条件：** 目标19核心≥18、6负例实际全查通过、七维/三视图实质完整、已审准确率≥98%、A原定补充抽审及全部底线；真实通过后才A1，其他3家仍待B2卡。次要遗漏/有据unclear按§3–6容错，核心无法成立仍限用/失败。前置在该连续开发窗口内不成则不外呼并结束；真实入口启动即1/1，冻结后不改代码重跑、不中断后拆新入口、无补救入口。无论失败还是剩余额度，都不自动第11次、换公司或短段专项；仍无可用三视图则停止此歌华实现方案，由A向用户报告能力/资源限制及替代方案，不再同类续卡。不归档、不扩批，生产not_authorized、规模声明false。

### 7.17 第10次失败：结束旧实现，替代策略待确认（2026-10-19）

A审核576df224：三视图主张0、源条件0、核验0，19核心/6负例及准确率未评估，B1/A1不通过。独立5项直接回归通过，仅接受停用语义续跑、冲突依赖隔离及真实旧回执工程提交的已证行为，不折算业务数量。T1按1/1结束，不归档、不扩批，生产not_authorized、规模声明false。

**主要矛盾是执行编排与资源准入失配，不是已证明LLM无法阅读。** 预检用不同打包接点给出导航2批，实际为7个地图逻辑请求、8次物理发送，账本49071；尚余70929、8个请求额度，未触时间硬限。按冻结代码与实际源重算，首正文12–15页预留21941，加合成/核验及一次恢复留额64902，总计135914>120000，在物理发送前被拒绝。8个正文批的同口径无原生事实下界均已超限；程序逐批跳过后查漏也拒绝，未在总账保存这一业务层停止原因。全部正文/查漏完成后才进入合成，仍把首个业务成果放在串行链尾。不能据此简单加预算、清unknown或放宽证据底线。

**报告口径更正（不改原件）：** 账本第8次请求`5a44b0472cae4fe3a0ad2999ca9e73c8`对应地图语义回执`:report:7`（190–208页），并未丢失。物理第4/5次共享逻辑请求，第4次响应解析失败后跨源成功，按现行恢复契约计1次恢复，不是0。详见审核入口§49及其小型诊断回执。

**停止裁决：** 旧歌华实现到此终止；不再修旧layered链重跑，不授权第11次、换公司、短段、探针或旧余额复活。不得将“新方案”改名后直接运行。A此前多次围绕局部恢复和预算发卡、未把实际业务链就绪作为整体判断，负有规划责任；工程全绿不再当成业务进展。

**建议替代策略，须用户确认后实施：** 同一owner内，用真实LLM导航选核心章节，正文直接生成有源三视图候选，删除强制“先条件清单、再另一次合成”的串行中间层；独立上下文的源先行查漏不带候选，随后核验候选/必要依赖，有界补读，原writer及时保留可靠部分。不是单prompt读全PDF、关闭核验或规则选公司页。先交一个章节业务包的已核结果，再扩报告范围；最终公司可用仍必须主要板块及三视图成立，不把局部成功当A1通过。实施与旧链退出、直接回归合为一张§25卡，不另建owner或平台。

本轮完成A方案设计和条件任务卡，**不授权替代开发或真实调用**。用户确认路线后A启用该卡；模型执行须另冻范围、版本、预算和停止条件，不能从历史余额推导。4→12→20（至多另20）→100、可用/限用/隔离、质量和补救成本门槛不变。若替代开发仍不能用实际入口交非空可核的业务包及可行首包计划，到卡限即结束，由A作能力收窄/停止结论，不再连续纯准备卡。

### 7.18 A选定D1路线：连续实施与一次条件真实验证（2026-10-19）

用户要求A回到开发原则、综合选择路线并发可转发任务卡，不再要求用户选择实现。A裁决采用“可靠结构化数值＋真实LLM核心章节直读＋独立源先行查漏/核验”，启用[执行卡§25/D1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#25-d1核心章节直读与独立核验已启用)。旧T1/逐公司规则/整轮清单后合成不恢复；同owner删除被替代分支，复用有效PDF、证据、原生事实、网关和读写。全报告导航不等于全文必发，核心正文直产候选，独立源审请求不带候选，再核验及及时查询。普通补充遗漏可限用，主要业务不能缺。

**开发和执行一并明确：** 一个连续窗口，目标一个工作日、至多两次共性修复；沿实际入口完成非空工程闭环和首包实载准入、直接回归/Review后，B自行冻结新代码/政策/prompt/schema/现有池hash/原源/命令/隔离存储，条件执行0/1新方案真实窗口，不必另交准备卡等A开始。旧语义回执不复用，仅PDF解析缓存可用。只读源先行清单、可靠候选、核验、原writer查询的必要链必须具备；就绪失败则不发送并结束，不拿fake usage放行。全窗不得改冻结代码拼成绩。

| D1新方案资源 | 显式上限及适用 |
| --- | --- |
| 范围/次数 | 仅歌华原208页资产、原19核心/6负例；一次窗口0/1，启动如实计累计第11次；不称新未见首发 |
| 总账/入口时限/物理请求 | ≤79000账本、≤530秒（入口启动至导出）、≤16请求，任一到限停后续 |
| 单次与恢复 | 完整payload字节＋256＋请求最大输出≤24000，请求最大输出≤4000；全窗恢复≤1且单逻辑请求≤1，跨源/同源/schema repair合计，不改公共默认 |
| 结算与准入 | 首包须包含导航/直接候选/独立源审/核验和一次恢复的同口径实载计划；有效usage实结，unknown不释放，超输出重估；发新批前保必要末端及未消费恢复余量 |
| 原总上限不增加 | 本家568088账本/3090.367203秒/47请求；十入口489063/2554.679851秒/29请求不动；D1全用后最多568063/3084.679851秒/45请求 |
| 费用与权限 | 沿用户准许的现有账号/池开发调用，无购买/充值/新增服务。无价来源费用unknown例外仅本窗显式重授；有价仍核原货币上限，无价不能声称≤10元/阶段80元或成本验收通过 |

**不降低完成标准，不以局部进展过关。** 首包真实已核主张且原query/export/新实例重读非空，只算业务进展；A1仍须原19核心≥18、6负例实际全查、七维/三视图及主要变现机制成立、已审准确率≥98%、全部高风险/疑点及原补充抽审，已知底线错误外放0。可靠独立部分保留；未读、冲突、未核和无法补救的来源/原因/影响/限制/恢复条件明确。4/12/20（至多另20）/100、S2/S3首发及补救/人工成本门槛不变。

到开发/修复限仍无工程闭环及首包可执行性则不发送；真实启动即耗1/1，结果为0已核则本卡业务失败，部分可靠但核心不成则限用/未通过。两者均保护结果交A，不自动第12次、换公司、短段或再生准备卡。A下次先核实际业务和整体可行性，不先沿细节清单续卡。本次A仅作路线/任务卡裁决，没有真实调用，不改变观察1/4、可用0/4和S1/S2/S3进度。不归档、不扩批，生产not_authorized，规模声明false。

### 7.19 第11次审核与整条核心产品链收口（2026-10-19）

**裁决：真实失败，D1真实窗口结束；方向保留，实现尚未就绪。** 查询`delivered=0/state=not_found`，已核主张0，19核心/6负例与准确率不可评估。第11次423.032秒为B外层口径，supervisor为419.516161秒，2物理请求、37186未知预留、费用unknown。原§7.18、B交接§51和首次制品不改；更正和独立证据见审核入口§52。

主要矛盾不是已证明LLM读不懂，而是执行契约及报告级闭环未完成：①本地预检/正文打包重复，固定逻辑30秒又按池候选均分成约7秒物理尝试；日志中换源`remaining_seconds=22.04`是逻辑请求余额，不能解释成全窗只余20秒。按runtime开始时剩361.866871秒及首请求时间推算，首请求时全窗约余133秒。zai已HTTP 200并开流，随后被客户端截断；②导航每页仅前4＋中4字符，没有足够结构上下文，源审要求的必要补读未执行，完整标志又恒false；③首包69011未包含非空核验目标，单函数“后包失败保前包”测试不足以证明整家公司可收束。A上轮就绪审查未覆盖这些问题，不能将责任归为B再申请一次运行。

**当前唯一新卡为执行卡§26/D2：** 沿同owner一次补齐可用导航/必要补读/逐条件查漏及报告级判定、非空实际入口读写、打包与请求时限一致性。目标一个工作日、至多两次共性修复，正常成功路径与局部失败路径合并验证，禁止再拆成逐函数准备卡。模拟只证明工程，不能推进公司可用数。当前新增真实入口、探针和模型调用均0，不改生产池、公共调用方或旧账；B可自主完成范围内P0—P3，不逐项等A。

十一入口累计**526249账本＝191673有效usage＋334576未知预留、2977.711851秒（B外层口径）、31物理请求**，费用unknown。原本家上限568088/3090.367203秒/47请求不增加，算术余额41839账本/112.655352秒/16请求不是可执行完整报告的授权。后续真实验证须在整条链已证明可完成后，由A另作完整范围/资源裁决；不得以换卡名或用余额恢复。D2到限仍无完整工程交付则结束实施，A作收窄/停止结论，不自动再派同类补丁卡。

公司可用及容错标准、4→12→20（至多另20）→100数量和补救/人工成本门槛均不改。允许非主要遗漏、有据unclear及明确未读补充附注；主要板块/变现机制缺失不能通过。仍须19核心≥18、6负例实际全查、七维/三视图实质成立、已审准确率≥98%、已知底线错误外放0及原补充抽审。无法补救列源、原因、尝试、影响、限制、恢复条件。不归档、不扩批，生产not_authorized，规模声明false。

### 7.20 D2部分接受与E1整家公司真实交付（2026-10-20）

**审核结论。** `52529b85`没有真实调用，B1/A1未通过。接受逻辑120秒/两次池尝试、补读、后包失败保留及原读写链在已证范围的工程进展；不接受“核心三视图已完成”。持久`success-query.json`仅公司画像4条模拟`principal_business`，产品暴露与供应链定位均为空，却`draft_complete=true`。A的两项离线挑战进一步复现：仅一条主营可完整；七个主要条件核验均`block`仍完整。引文定位/condition ID关联不等于语义覆盖，缺视图不允许完整；详见审核入口§54。原B报告、三份D2证据及十一入口不改，任务表改为部分接受。

**主线裁决。** 路线仍为可靠数值＋真实LLM核心正文直读＋独立无候选源审/核验＋原owner交付。长期停滞是完整产品验收被协议/模拟测试替代，加上A将准备、资源及运行切得过碎；不据此认定LLM不能读年报。当前只执行[§27/E1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#27-e1整家公司真实交付合并实施验证与运行)：一个连续B窗口，目标一个工作日、至多两次共性修复，修直接阻塞并在前置成立后自主执行一次真实完整验证，不再先交准备卡申请启动。30秒准备、≤2次导航降为优化目标；现有约100秒准备、3次导航若在下述整窗内，不单独阻塞业务交付。不得为此牺牲导航辨识度或主要业务覆盖。

**本次显式资源分配（仅隔离E1，不是公共默认或全市场预算）。**

| 项目 | 新窗口上限/规则 |
| --- | --- |
| 公司及次数 | 原歌华有线208页；条件真实完整入口0/1，启动记累计第12次；旧语义回执不拼成绩，仅可复用PDF解析缓存 |
| 全入口时间/账本/请求 | 1800秒 / 240000保守账本单位 / 24次物理请求，任一到限停止；含准备、失败、切换、核验及导出 |
| 每请求及恢复 | 完整请求预留≤24000、payload≤65536字节、请求输出≤4000；逻辑时限≤120秒、池尝试≤2；全窗恢复≤2、每逻辑请求≤1，含换源和schema repair |
| 计量/费用 | UTF-8完整payload＋封装＋最大输出继续作无法可信分词时的预留，usage有效才结算，unknown保留。费用unknown开发例外仅重授这一窗，已知费用仍按10元核；无新增服务/购买/充值，不能称成本达标或未知≤10元/阶段80元 |
| 实现边界 | 在现有绑定校验和发送预算接点承载本卡精确身份/授权例外；公共默认120000/16/900不改，不绕过账本、不用fake usage放行，不新建预算平台 |

这是从原L0/L1**未用额度重新分配**，显式替代首家旧568088/3090.367203秒/47请求累计限，不追认旧失败、不增加4家公司及全阶段1288088账本/8490.367203秒总额。十一入口原526249/2977.711851秒/31请求保留；本窗全用时首家新累计上限为**766249账本/4777.711851秒/55请求**，阶段尚余521839账本/3712.655352秒留给其余3家，尚未授权。后续按首家实测重估可实施性，不能把本开发例外当规模成本已通过。

前置是缺视图/主业遗漏/核验不通过不能完整、合法三视图及必要补读可合并成立、后包失败保留可靠部分，均在同一实际入口和原owner得到直接验证；非空首包及剩余核心/必要末端有可执行计划。117222仅证明旧79000不足以容纳该首包unknown路径，不是整公司上界；240000也不保证全部附注可读完。不要求把所有静态字节求和后才启动；发送时按实载、已用账/unknown、必要核验及剩余恢复留额，输出增长超预算则局部限用，不截坏JSON、不抹账。B冻来源/代码/prompt/schema/实际池/绑定与命令后自主执行，不需中间再等A。

**完成标准与停止。** 公司可用仍须原19核心至少18、6负例实查全过、三视图/七维实质成立、主要板块/变现机制不漏、已审准确率≥98%、已知底线错误外放0，补充对象按原种子至少20、不足全查。次要遗漏/有据unclear可容忍；核心缺维度仍限用，无法补救附源/原因/尝试/影响/限制/恢复条件。首个真实已核包只记进展，不算公司通过。前置在本卡两次修复后仍不成立则不启动，保护成果交A作停止/收窄裁决；真实运行失败或核心不成则保可靠部分，不自动第13次、换公司、短段或同类纯准备卡。4→12→20（最多再20）→100及阶段质量/补救门槛不变。不归档、不扩批，生产not_authorized、规模声明false。A本轮仅审核规划，真实调用0。

### 7.21 第12次审核：终止全导航成功前置，按产品v4渐进交付（2026-10-20）

**E1结束，业务失败；两项完整性P1关闭。** A独立定向3 passed/12.03秒，接受缺产品/供应链视图、主要条件核验不通过不能完整及已核部分保留。四份真实制品hash匹配，真实query三视图均空；19核心/6负例及准确率不可评估。第12次281.313秒/4请求/40322账本＝14541有效usage＋25781 unknown，费用unknown；原结果和§7.20不改。

**主要矛盾已实证为执行策略。** 原`direct_reading`在全部导航成功后才进入正文，任一导航异常直接return；前两批实际覆盖1—170页、选出30页，第三批失败使已选正文全部未发。停止时账本尚余199678、全窗尚余约1518.687秒，未到全局硬限。grok已HTTP 200并开流后被客户端约60秒截断；恢复给`scorpio:deepseek-flash`时，120秒逻辑窗余约59.6秒却再次除以2，仅约29.7秒。A纯函数挑战也复现总路由上限2、已用1、剩60时只分30。不能据此认定供应商不可达或模型读不懂。A前序只检查合成后失败保留，漏查导航前置的整轮中断，是本次规划纠正，不能再自动续一个catch-return补丁卡。

局部继续必须同时守住可信边界：A另一离线挑战在合成后源审失败时得到7条`observed`、核验调用/检查均0；虽整公司因未读保持不完整，原`research_views`仍会把这些无pending标记的草稿渲染为`verified`。这是本卡直接P1，不能用“允许部分交付”放行。失败草稿须待核；可靠状态由真实逐claim/依赖核验结果决定，不能只继承模型status。

**产品v4与当前卡。** 按[§28/E2](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#28-e2渐进导航读核与原owner交付)一个连续B窗口，目标一个工作日、最多两次共性修复：程序全页索引→一批LLM导航→本批核心正文/独立源审/核验/原owner查询→下一核心包/后续导航，必要补读穿插。失败只隔离其范围和依赖；有全局余额及独立核心包则继续，达到全局硬限必须停。按模型的主业/收入/投入/角色优先级跨页补读，不为读完自然页序的小附注延迟核心，复用原响应补读字段，不增规划平台。未完成导航仍是具体缺口，不得把未知范围算普通附注；消除主要风险前不标公司完整。质量门槛不降。

**一次显式开发接续，不恢复E1。** A条件授权第13次0/1，前置成立后B冻版本自主执行；不是旧余额自动授权。可兼容重验第12次两笔成功导航原始回执，报告hash/实际发送页/模型/prompt/schema/导航语义及版本链均须匹配；只作待读scope，不复用候选/核验/主张、不称同版首发或未见成绩。新窗首次物理请求应是这些已选核心正文的实质阅读，先核验/保存首个包，再处理剩余导航；不再次全量重做地图后才允许正文。若导航原件不合格，先如实判定接续前置未满足，不偷偷换旧轮回执/人工页码答案。

| E2资源（仅本卡隔离绑定） | 上限/规则 |
| --- | --- |
| 新窗口 | 1200秒、180000保守账本单位、20次物理请求；全入口含准备/失败/核验/导出，任一到限停 |
| 请求/恢复 | 完整请求预留≤24000、payload≤65536字节、请求输出≤4000；逻辑≤120秒、池实际尝试≤2；每逻辑恢复≤1、全窗恢复≤2，计换源/repair；最后允许尝试按剩余次数分时，不递归减半 |
| 账及费用 | 有效usage结算，否则unknown预留不释放。现有账号/现池可用，费用unknown开发例外仅本窗，有价仍核10元；不新增服务/购买/充值，不称费用/规模成本达标 |
| 授权接点 | 原绑定/发送预算显式识别E2及其新限，公共120000/16/900默认不变，E1授权不通用于E2；不得绕账、新预算平台或提交用户池配置 |

不增加§7.20已分配的首家766249账本/4777.711851秒/55请求累计上限，也不增加L0/L1总额1288088/8490.367203秒。第12次后实账566571/3259.024851秒/35请求不改；E2全用为746571/4459.024851秒/55请求，均在原首家上限内，未用部分不自动生成另一窗口。运行以原始计时分别记录，混合累计仅作资源扣减。其余3家仍未授权，后续按实测重估剩余阶段可实施性。

**验证及停止。** 同一实际入口先证明“前批导航成功、后批导航失败仍读核保存前批”“首个已核包先于下一导航”“一个包失败后独立包仍可交付”“最后换源不再无故减半、无第三次物理发送”，复用未变的三视图/负例/依赖回执，不再跑全报告fake准备专项。前置成立即同卡真实执行，不另交准备卡申请。新窗首个已核包只记进展，B1/A1仍须原19至少18、6负例实查、三视图/七维及主要板块/变现机制、已审准确率≥98%、底线外放0、原种子补充抽审。允许次要遗漏/有据unclear；缺主要业务仍限用，无法补救列源/原因/尝试/影响/限制/恢复条件。到两次修复限仍不成立则不发；真实入口用尽则停止，若仍零已核业务即结束该编排实现，不自动第14次/换公司/短段或同类准备卡。4→12→20（最多另20）→100不变，不归档/扩批，生产not_authorized、规模声明false。A本轮真实调用0。

### 7.22 第13次审核：结束E2，按证据单元核验与报告级查漏替代（2026-10-20）

E2工程部分接受、业务失败结束，不恢复旧卡：A独立6 passed/9.75秒，接受渐进首读、待核投影、最后换源分时和隔离授权。第13次12草稿全部待核、checks=0，19核心/6负例及准确率未评估。真实7请求/106800账本＝62889有效usage＋43911 unknown，supervisor436.4395272573456秒、外层440.207秒分列；13入口总计673371/3695.4643782573456秒/42请求，费用unknown。原结果不改。

A按真实源缓存重建6页/7主张/15条件的核验，**不带原生记录已经需49085预留**，超过24000；一条原主张带其完整源页为10465。这说明现有非空假目标预估不能代表实际结果，也未证明缩小上下文即可完成所有目标。整包独立源审前置又使第一包草稿因查漏超时无法接受任何主张核验。A此前未要求验证真实输出增长后的核验，是就绪审查遗漏；本卡替代粒度和依赖，不再次只加预算。

当前唯一[§29/F1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#29-f1证据单元核验与报告级查漏)启用产品v5：正文候选→真实证据单元独立核验/原owner即时交付；报告级无候选源查漏另行约束完整、必要补读及主要条件核查。先核可信部分不等于跳过查漏。沿原owner替代整包前置，不造框架；一工作日、最多两次共性修复，实际入口直接验证/Review/冻结后同卡执行，不另交准备卡。

**显式新方案条件接续0/1（第14次、未启动）**，不是E2恢复或余额自动授权。只可兼容重验第12次两笔导航及第13次两笔真实正文候选原件，保源hash/实际发送范围/模型/请求/prompt/schema和新旧政策链；旧候选仍待核，新窗首个物理请求必须核验这些真实候选及必要原文。不得把旧源清单或A审查当已核答案，不重写旧分数、不称首发；补读/报告级独立查漏仍实际执行。

| F1隔离资源 | 上限/规则 |
| --- | --- |
| 全入口 | 900秒/90000保守账本单位/13物理请求；含准备/重试/查漏/核验/导出，任一到限停 |
| 单请求与恢复 | 预留≤24000、payload≤65536字节、请求输出≤4000；逻辑≤120秒、池实际尝试≤2、每逻辑恢复≤1、全窗恢复≤2，计换源/repair |
| 账/费用/授权 | 有效usage结算，unknown不释放，超请求输出如实计；现有池/账号费用unknown例外仅本窗，有价仍核10元，不购买充值或声称成本通过；F1精确绑定，不借E1/E2身份，公共120000/16/900默认不变 |

本窗全用则首家763371账本/4595.4643782573456秒/55请求，仍在原766249/4777.711851秒/55请求内；阶段1288088/8490.367203秒不增。首家剩余2878账本等不再自动授权，也不继续转借其他3家额度。前置到修复限不成则不发；启动耗1/1，冻结后不改码拼成绩。**此卡后首家实验结束；无自动第15次/换公司/短段/同类准备或改名续卡。** 仍零已核则记录当前技术方案未成立；部分可靠但核心不成仍限用，交A作范围/替代技术的总体裁决，不循环延长。

原19至少18、6负例实查全过、三视图/七维及主要板块/变现机制、已审准确率≥98%、底线错误外放0及原抽审不减。主要源条件缺核/独立查漏未完成仍不完整；次要遗漏/有据unclear可容忍，不能补救则列源、原因、尝试、影响、限制和恢复条件。4→12→20（最多另20）→100、生产not_authorized/规模false不变。F1结果独立于13次旧失败，不归档/扩批；本轮A真实调用0。

### 7.23 第14次审核：首家实验结束，公司级覆盖闭环与离线收口（2026-10-20）

A接受F1证据单元先核先存、拒绝两条不受支持候选及按卡停止；不接受B1/A1。第14次3包核验形成10条verified、2条not_reliable，报告级源查漏产生30条件/18主要条件，主要条件检查为0；供应链核心仍不成立，171—208页未导航。19/6没有完整逐项评分，不能用10条或HTTP成功推导≥98%或公司可用。

资源原件保留：6物理/77032有效usage＝29920输入＋47112输出、unknown预留0、费用unknown；核验30341，源清单及其一次解析失败换源46691（约61%）。supervisor408.0487765856087秒、外层412秒分列。14入口总计750403/4103.5131548429543秒/48请求；首家原766249/4777.711851秒/55请求及阶段累计不增，余额不构成授权。

**主要矛盾是公司级交付闭环缺失。** 当前将源条件单独送verify、不带待对照主张，无法证明条件已交付；完整性却只看condition pass。A用同维度另一个主业未进入答案的最小反例复现完整性缺口列表为空，构成P1。另有P2：先投入正文片段的再查源/再核条件，未保证收入构成、变现和上游角色等核心范围的阅读与末端预算；追加一次同类窗口不能证明能闭环。原14次报告完整false不改判，也未发现本轮以该潜在缺陷对外宣称公司完整。

下一卡唯一[§30/G1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#30-g1公司级覆盖闭环与首家实验收口无外呼)：在原owner中修正“独立源发现→实际交付覆盖对照→缺项补读/公司判定”，保留证据单元核验，不新增框架或逐公司规则。连续完成实现、必要直接验证、现有真实证据回放及19/6处置收口，目标一工作日、最多两次共性修复；不另交准备卡，不因非阻塞细节延长。

**G1新增真实调用0、入口0、公司0，不设新账本或费用例外。** 无第15次，不恢复/改名续跑歌华，不换公司或短段，不发真实探路；沿现有入口的隔离离线验证只证明修复，不增加已核业务成绩。未读源可以供人工审查与离线打包，不能伪装模型已读或已核。G1结束后A依据具体交付缺口和整家公司资源路径作技术/范围裁决；未另行明确裁决前，所有真实运行保持暂停。

原19至少18、6负例实查、三视图/七维/全部主要板块与关键变现、已审准确≥98%、已知底线错误外放0不降。次要遗漏/有据unclear可限用；无法补救列来源、原因、尝试、影响、限制和恢复条件。4→12→20（最多另20）→100不变，当前观察1/4、可用0/4；S1/S2/S3仍0，生产not_authorized、规模false，不归档/扩批。

### 7.24 G1审核：部分接受，同卡合并返修，不增加真实运行（2026-10-20）

接受源发现不带候选、条件覆盖pass须引用交付对象、兼容正文已读范围记账，以及现有19/6未满足项的如实处置。G1整卡未完成，B1/A1未过：原10条模型已核/2拒绝和14次账不改；B对原query的合同对照为核心3/19、负例1/6 satisfied，partial不计通过，不能当成已审准确率。C07摘要的万元舍入与缺少原生精确金额分开，不将合法源精度说成数字错误，也不改原合同分母。

**P1仍阻塞：后续核验否定未撤回。** 覆盖请求携带已核主张后，返回的claim block/unclear仅被追加进checks，没有更新该主张及依赖覆盖。A沿当前入口离线复现：后续block已保存，主张仍observed且draft_complete=true。修复必须让合法当前核验的负面结论进入同一接受/隔离投影，并使相关覆盖失效；不由程序猜测开放语义，不误伤无关已核对象，也不改写第14次原query。

**P2未完成：核心范围/末端统筹仍缺实现与完整测量。** 旧模型选页顺序仍是运行顺序，未读20页含主要与补充范围；整页正文被单元核验及条件对照重复携带。83233正文预留＋23580最大恢复＝106813、余13187的算术成立，但该计划尚未计完整正文支持性核验、18条件覆盖、剩余导航及新候选增长，不能推出整家公司实际token必超120000或费用不可行。应按产品核心选择/排序必要上下文，去掉同一请求的重复正文与无关材料，保持必要限定及精确来源，不要求先穷尽全部相关页。

唯一下一步为[§31/G1-R](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#31-g1-r同卡合并返修不重置次数无外呼)：一个连续窗口完成上述P1、核心优先/最小充分上下文、末端资源闭合及原19/6处置收口。它是G1未完成条件的返修，不是新方案试跑、另发两次修复或同类准备卡；使用原G1最多两次共性修复的剩余次数，B若实际已用尽则直接交失败与技术/范围取舍，不再实现第三轮。

新增真实调用/入口/公司/费用授权均0，无第15次、换公司或短段，公共120000/16/900、原累计限与用户池不改。交接须分别给出正常成功、一次unknown失败和真实输出增长下的完整请求路径及发送前剩余额度；未知后续目标标明边界，不用空壳、经验除数或前窗usage代预算保证。保守单位超出只判该预留路径不成立，不能偷换成实测token/费用；已量化路径仍不可行时提交具体差额与限制，结束返修，A作整体路线裁决，不自动续派。

门槛与数量沿§4—6及原19/6；底线错误不得外放，次要遗漏和有据unclear可限用，补救失败列来源/原因/尝试/影响/限制/恢复条件。当前观察1/4、可用0/4，S1 0/12、S2 0/20、S3 0/100；不归档/扩批，生产not_authorized、规模false。

### 7.25 G1返修到限结束；G2源先行核心包与公司任务裁决（2026-10-20）

A审核`99dcea99`：直接回归11 passed/30.61秒，后续claim block撤回、无关主张保留成立；没有新的真实业务成绩。另以同页两段合法证据复现本次压缩回归：`group_pages`只按页号去重，核验收到两条主张却只含第一段，第二条被误判unclear。G1未完成，以2/2用尽结束，旧未完成任务不勾过，不追加G1第三轮。

274683/13请求及154683差额的算术成立，但核验只是每包一主张整页测算，未计实际多主张覆盖、剩余导航及新目标增长，不是整家公司充分上界或最小真实资源需求；不能据此直接加到274683或宣称实际token/费用不够。主要矛盾是候选→支持核验→同页源清单→覆盖核验的重复编排，加上把常规工作窗口当成公司任务的硬边界。A此前多轮围绕单窗局部准入发卡，未及时调整业务任务设计，承担规划责任。

**路线选择：** 结束G1，按[执行卡§32/G2](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#32-g2源先行核心包与公司任务一次交付)替换同一owner中的重复循环，采用无候选源条件→有据主张→支持性与覆盖分别结算的一次核验；全报告导航、可靠收入构成和必要补读仍约束主业完整。相同已审源范围不再重复生成整页源清单。公司任务可按显式授权跨资源窗口，同版接续，不增网关、writer、预算平台或公司特例。只抬上限而不改重复路径、继续G1小修、删掉主要业务以凑预算，均不采用。

**当前授权：** G2工程实施/直接验证/冻结可开始，最多两个共性修复迭代，一个连续开发窗口；不是要求再交一张纯准备卡。新增真实调用/入口授权仍为0，用户未确认前不得创建真实attempt。下面是具体待确认方案，不是已经获准的费用或运行：

| G2公司任务拟议额度 | 边界 |
| --- | --- |
| 输入与次数 | 仍仅歌华原208页/19核心/6负例；一个新冻结版本的公司任务，最多两个资源窗口；若执行，实际累计入口如实记第15、16次，不重置旧14次 |
| 累计与每窗 | 公司任务≤240000账本单位、1800秒、32物理请求；每窗≤120000、900秒、16物理请求；含准备、所有失败/切换、核验和导出；任一到限停 |
| 请求与恢复 | 单请求预留≤24000，payload≤65536字节，请求输出≤4000；逻辑≤120秒、最多两次物理尝试；每逻辑恢复≤1、全公司任务≤2，跨窗不重置，schema repair也计 |
| 费用 | 仅现有账号/配置池，不购买充值；有可靠单价时整个G2公司任务≤10元；无单价拟延续本任务费用unknown例外，不能声称货币成本达标，须随新增真实额度一并确认 |
| 同版接续 | 第一窗已核/失败/unknown及原checkpoint全部保留，第二窗只接未完成工作；不改码、不从头重跑、不借此取得第二个修复后正式机会；提前完成不开第二窗 |

拟议240000是两常规窗口的有界研发实验上限，不是实测必要token，不要求全链所有字节预留之和都小于该数，也不把返回usage作为预先保证。只有有效usage可结算，unknown保留；每次发送仍看实际非空载荷、已用、必要末端及剩余恢复。超请求输出照实入账并据实际目标重打包，硬限已超立即停止。

若用户确认，本条才对G2未来运行替代旧“无第15次”和首家766249/4777.711851秒/55请求的累计分配，不追溯恢复旧卡。原750403/4103.5131548429543秒/48请求不变；新任务全用则累计990403/5903.5131548429543秒/80请求。阶段总限1288088/8490.367203秒不增加，但这是显式重分配首家额度，不能称没有调整；余297685账本及2586.8540481570457秒不等于其余3家已获准或一定够用。未确认时这些拟议累计数不生效。公共默认和其他公司、S1/S2/S3授权不变。

G2按原19至少18、6负例实际全查、三视图/七维、全部主要业务与关键变现成立、已审准确≥98%、已知底线错误外放0审核；次要遗漏可容忍，有据歧义标unclear并说明影响，主要缺口仍限用。无法补救列来源/原因/已尝试/影响/限制/恢复条件。两个窗口是一个公司任务，不是把两套最好成绩拼成新首发；旧10模型已核、2拒绝及3/19、1/6对照原样留存，新任务不复用旧语义答案。

若公司质量成立但用了第二窗或超常规资源，只能说明扩大研发额度下业务可行，常规900/120000/16及成本验收仍未过，不自动放行B2。工程两次仍不成立则不外呼；新公司任务到限仍失败则结束G2，不自动第17次、换公司、短段或另一同类准备卡。B一次交实际三视图及完整实查，或明确可复现失败；A据业务质量和真实资源分别裁决。4→12→20（最多另20）→100不变，当前仍观察1/4、可用0/4；不归档、不扩批，生产not_authorized、规模false。

### 7.26 G2首轮工程审核：部分接受，同卡完成真实公司交付前置（2026-10-20）

A审核`764abcfc`：独立直接回归12 passed/30.86秒，同页不同段均进入核验、后包失败保前包已核成立。接受这部分工程成果；没有新增真实调用或公司可用成绩。G2按第一轮工程交接记1/2，剩余一次合并完成，不新增G3或重置修复次数。

**主要矛盾仍是整家公司尚不能交付，不是缺测试数量。** 两项A类P2阻塞G2就绪：一是联合核验的分包计量只含claims/records，实际发送又加入source_conditions，未按完整目标重分包；A以合法非空对象做合成尺寸反例，21条件时同一请求从6838增至24219，跨过24000上限。这只是打包反例，不是歌华成绩、实际token或整家公司需求测算。二是bounded_entry及direct_core仍拒绝旧语义接续，真实授权入口尚无G2专属绑定及公司累计接续路径；当前回归不能证明两窗不重发、不清unknown及恢复。不能认定“工程全部完成，只差用户同意”。

按[执行卡§32.5](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#325-a审核接续同卡剩余一次合并完成)连续完成上述主链：实际条件/主张/依赖/证据上下文用同一请求构造和计量；超限按真实目标拆包，单对象仍超限明确限用；沿原入口/checkpoint绑定同一个G2公司任务，持久接续只处理本任务未完工作，双层硬限和unknown/恢复跨窗累计。不同任务的旧14次答案仍不得拼入。必要入口反例通过后冻结；已获用户明确授权则同卡完成公司任务，未获授权只停在真实发送前，不再交一张准备卡申请额外迭代。

**本次授权状态：** §7.25仍是待确认方案，新增真实调用/attempt为0。A已向用户单独请求确认公司240000账本/1800秒/32请求、最多两窗及费用unknown例外；未收到明确答复不能视作同意。确认后按§7.25原边界执行，不需逐窗再问；未确认、工程到限未成或公司资源到限均按原停止条件收口，不自动加额、换公司或开短段。公共默认、原14次累计及阶段总额不变。

审核继续只看主要业务/变现/投入及角色是否真实成立，三视图七维、原19至少18、6负例实查、已审准确率≥98%及已知底线错误外放0不降；次要遗漏、有据unclear及补救说明按§3执行。当前观察1/4、可用0/4，S1/S2/S3仍0。资源研发可行与常规运行通过分开判，不归档、不扩批，生产not_authorized、规模false。

### 7.27 G2真实公司任务授权确认（2026-10-20）

用户已明确同意执行G2：仅歌华有线，最多两个同版接续窗口，公司累计上限240000账本单位、1800秒、32次物理请求，每窗仍为120000账本单位、900秒、16次请求；只使用现有LLM池，不购买充值；无可靠单价时费用记`unknown`，有可靠单价时仍按原合同核算。原14次记录不改，任一硬限到达即停，不自动第17次、换公司、短段或另一准备卡。

本确认使§7.25拟议额度生效，但不跳过§7.26已识别的联合载荷分包和G2跨窗接续前置。B必须先完成剩余一次工程迭代、冻结入口与绑定，确认通过后才创建G2 attempt；当前真实新增仍为0，尚未形成第15次。用户另表示费用可以进一步上调，但没有给出新的具体金额、账本、请求或充值授权；这只记录为后续提出具体变更的意向，当前上限和现有池边界不变。

质量底线仍为原19项至少18项、6项负例实际全查通过、三视图七维及主要业务/关键变现成立、已审准确率至少98%、已知底线错误外放0。次要遗漏和有据`unclear`可按补救机制限用并说明；主要缺口仍不能宣称完整。当前观察1/4、可用0/4，S1/S2/S3均未启动，生产`not_authorized`、规模声明`false`。

### 7.28 G2失败结束：公司交付链收敛与余额重分配（2026-10-21）

A审核`19533df6`，G2工程就绪不接受，两个同版窗失败结束，B1/A1不通过。第一窗4条模型核验通过主张、1待核，供应链空；第二窗严格Python解码拒绝合法JSON数组，未外呼，失败收尾将接续claims写空。公司状态只拷query主张/页码，未恢复conditions/checks/导航待办及冻结身份，不符合原实际磁盘接续要求。先解决成功阶段不能可靠积累的主因，不以增预算或再补一个JSON函数代替整家公司交付。

G2本任务已用**86305账本、485.74212265387177秒、9物理请求**；有效usage44594、unknown41711，费用unknown。按logical_request_id实际有2次恢复，原摘要recoveries=0按供应商attempt计数失真；旁挂更正，不追改原件。原14次不改，16入口合计**836708账本、4589.255277496826秒、57请求**，有效390729、unknown445979。次数耗尽不等于240000/1800/32公司总额耗尽，也未证明模型业务能力不成立。

**A本轮显式重分配授权：** 用户已明确同意执行且允许费用上调，本次不增加已批歌华公司总额、不购买充值；在原公司总额内，仅授权[执行卡§33](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#33-公司交付链集中修复及一次修复性收口)一次修复性入口（累计第17次），新增上限为**153695账本、1314秒、23物理请求**。扣除G2已用后守住240000/1800/32，0.25787734612823秒余量不作可花额度。原双窗失败不退次、不改同版分数；仅本修复入口替代原单窗大小限制，不改变常规公共默认，也不是原G2自动第三同版窗。

恢复原已用2次保留，本卡明确允许最多再2次、公司累计最多4次，全部计入上述预算/物理请求；每逻辑仍最多1次恢复。单请求预留≤24000、payload≤65536字节、请求输出≤4000、逻辑≤120秒/最多2物理尝试不变。unknown不清、超请求输出如实入账；有可靠单价时公司累计≤10元，无价沿已批unknown例外，不称货币成本达标。用户更高费用意向本轮不用于扩大总额。首家累计最大仍990403账本/5903.5131548429543秒/80请求，阶段累计不增；其他公司及S1/S2/S3不获授权。

一个连续B窗口集中完成：回归原checkpoint的阶段/核验/覆盖/身份接续，失败不空覆盖成功状态，逻辑恢复计数与末端留额同口径，实际非空联合目标可合法分包；按实际CLI/worker/磁盘双进程做必要验证，再冻结并同卡真实收口。只兼容复验G2第一窗真实回执，不拼旧14次或模拟结果，不重发已完工作；未完成正文、独立源查漏及主要条件仍须完成。工程直接证明不成不发送；本次入口结束或任一硬限即停止，无第18次、换公司、短段或另一纯准备续卡。下一次仍失败须作明确能力/路线终止或替代裁决。

质量按原19至少18、6负例实际全查、三视图七维/主要板块及关键变现、已审≥98%、底线外放0；不是放宽质量换进度。有据定性归纳/定位表述不因非逐字或非固定页码判错，但不能把定位口号当经营角色。次要遗漏、有据unclear及可靠部分限用继续允许；无法补救列源、原因、尝试、影响、限制、恢复条件。原§68的自检表不变，A不将其当全量独立准确率。A1质量和常规资源分别核验，未过不进B2，不归档/扩批，生产not_authorized、规模false。

### 7.29 第17次失败结束：整公司核心证据汇总交付

A审核`ecb0f79b`：第17次及§33以失败结束，B1/A1不通过，不接受工程就绪。B未执行原卡要求的实际CLI双进程磁盘验证即发送；原已核主张降为pending，引文页被当已完成工作而跳过，查询同一ID出现重复及不同可靠状态。主要收费、收入分项、投入未读，供应链空，不能算实质三视图交付。独立复验原10项通过，额外共享预算兼容检查1项失败：新增repair区间误拒原E2合法授权，属本次P1回归，不是无关旧失败。

第17次实查134862账本＝111324有效usage＋23538未知预留、660.1979508148506秒、11请求、2次逻辑恢复。G2及修复合计221167账本、1145.9400734687224秒、20请求、4恢复，费用unknown；剩余18833/654.0599265312776/12不再授权使用。17入口累计**971570账本、5249.453228311677秒、68请求**，有效502053与unknown469517分列。原分数、回执及19/6未评估不改，不拼各轮最好结果。

**路线裁决：** 结束当前按页包不断发现/合成/重复核验、再从query手工carry接续的实现；LLM主导方向、唯一owner及可信部分保留不变。下一卡在同一语义owner内替换为“全报告紧凑结构定位→无候选的核心源证据汇总→整公司三视图成稿→支持/覆盖联合核验及必要补读”。正文先覆盖主营、收入构成与收费/变现、重要投入、上下游与经营角色，不按页码顺序耗完预算后才找核心。源条件须独立于候选；同一条件无需在每个主张包重复全文核验。跨历史窗口语义接续退出B1关键路径，S3前再按实际需要验收；不另建框架、数据库、writer、网关或公司规则。

**明确执行授权：** 依据用户“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”，A在本卡具体分配一次新的歌华整公司开发实验，最多**300000账本单位、1800秒、32物理请求**，任何一个到限即停；不是旧G2余额或无限授权。标识`company_profile_company_core.2026-10-21`，最多1入口（累计第18次），最多4次恢复、每逻辑请求最多1次；单请求预留≤24000、payload≤65536字节、请求输出≤4000、逻辑≤120秒且最多2物理尝试。现有池随机分配/故障切换；不购买充值、不修改用户池。有可靠单价时本任务≤30元，无单价沿用户已批准的unknown例外，不能承诺货币成本达标；常规900秒/120000/16/10元目标不改。新增实验与原17次分账并列；最多累计1271570账本、7049.453228311677秒、100请求，未增加本阶段账本/时间总上限，其他三家尚未授权。300000是有限工程验证投入，不是已证明的正常处理成本。

一个连续B窗口完成实现、必要直接验证、Review、冻结及上述一次真实业务观察，最多两次局部共性修正，不再交逐函数准备卡。先在原CLI/worker/writer/read链证明：正常非空三视图及源条件覆盖能够收束；核验分组后无重复ID或冲突可靠状态；后一组失败仍保可靠部分；未核/否定/冲突与缺主业不能算完整；实际动态载荷及末端留额一致。可替换传输，不可替换owner/写入链或注入A答案。**未证明则不创建真实attempt、不发送，交确定失败并结束卡；无修后自动重开。** 本实验全新语义执行，仅复用PDF/布局缓存和合法原生结构化事实，不载入旧17次地图/条件/候选/checks/query；旧回执仅用于离线挑战。

验收仍是19核心至少18、6负例实查全过、三视图七维及全部主要业务/关键变现成立、已审唯一对象准确率≥98%、已知底线错误外放0。A按原文实质核，不要求Gold逐字/固定页；允许次要遗漏、有据unclear和可靠部分限用，不能容忍整维度空缺或已知错误作确定结论。无法补救写源/原因/尝试/影响/限制/恢复条件。一个入口结束即交结果；没有自动第19次、换公司、短段或新预算准备卡。失败则结束该实现实验并交剩余能力与最少未决问题，A不再沿相同故障追加入口。4→12→20（失败最多另20）→100、生产not_authorized/规模false、不归档/扩批不变。

### 7.30 第18次失败结束：修复真实故障，不再追加实验

A审核`34d09540`：三视图主张均0，三个完整标志false，19核心/6负例及已审准确率未评估，B1/A1不通过；第18次当前交付不可用。接受E2合法预算误拒和手工carry删除的修复，不接受工程就绪。历史可靠部分仍按各自原结果限用，不拼成第18次成绩。

本次139115账本＝59225有效usage＋79890未知预留，826.8285275865346秒、11物理请求、2恢复、费用unknown，停止原因null。300000/1800/32未用尽，剩余160885/973.1714724134654/21随本次结束，不构成第19次授权。18入口累计**1110685账本、6076.2817558982115秒、79请求**；有效usage561278、unknown预留549407分列，不把字节预留当实际token或费用。

**主要矛盾已定位到可复现实现缺陷。** 公共客户端从整任务账本提取失败来源，在每个新逻辑请求中继续排除；本轮4个来源因此被排除，其中3个在同账也曾成功，临时失败被错误扩大为全任务不可用。两个成稿逻辑请求均在路由时得到no eligible LLM pool member，未发生物理发送。编排仍先遍历导航和清点再成稿，局部成稿也有后包失败丢前包候选的路径。原“后续失败保已核”测试被改成“不存在已核也通过”，绿色回执不能证明该合同。A独立相关10 passed/23.97秒，但恢复原行为断言的内存挑战失败；本次不扩大到无关完整套件。

**当前唯一任务是[执行卡§35](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#35-真实故障复现与渐进交付修复)：新增真实调用0、attempt0。** 在同一owner修复临时故障隔离范围、移除全导航/全清点/全合成成功前置、恢复原合同的行为验证。已有有效核心源即可生成非空候选、独立核验并即时持久；公司级一致性是聚合结果要求，不是全部请求成功前不得交付的前提。不回到逐页重复整套流程，不建新平台、不改用户池、不清unknown或无限重试；原认证/配置硬错误及已有池健康策略继续有效。A上卡“先收齐再成稿”表述及就绪审核不足一并纠正，不再换路线名或以预算不足解释本次失败。

一个连续B工作窗口、最多两次局部共性修正，交实际入口正常收束、临时失败后跨逻辑再路由、后续导航/清点/合成失败前后query保留候选和已核结果的直接证据。可替换传输并只读使用本轮合法原响应；模拟不计业务分数，缺失响应不编造。到限仍不能证明就交最小可复现失败；A按该证据作下一步裁决，工程交接不自动授权第19次。

数量和质量仍按§2—6：4→12→20（失败最多另20）→100，原19至少18/6实查、三视图七维及全部主要板块/变现成立、已审≥98%、已知底线错误外放0不降。可靠部分允许限用，主要缺口/未核仍阻止完整；次要遗漏、有据unclear及不可补救说明沿原机制。观察1/4、可用0/4；S1 0/12、S2 0/20、S3 0/100。不归档、不扩批，生产not_authorized、规模false。按AGENTS§2.4先清相关历史无用产物，交接前收尾，必要证据仅留一套权威持久版。

### 7.31 首包即时交付与整公司真实验收（2026-10-21）

A审核`d44a1606`：§35工程部分接受，B1/A1仍未过。临时失败不再永久禁用后续逻辑请求的来源，原非空断言恢复，逐合成包核验/持久及后包失败保留接受；本轮新增真实调用/attempt 0，无新业务分数。A独立11 passed/7 warnings/26.83秒，复用B同快照实际CLI成功/失败路径回执。一个尚未关闭的P2是首批导航选中多个正文包时，`inventory_pages(fresh)`仍先清点全部包再成稿；A两包实载反例顺序为导航、清点1、清点2、合成1、核验1、合成2、核验2，清点2开始时持久回调0。不是LLM业务能力已证失败，也不能将本轮工程修复称为公司可用。

**当前唯一任务是[执行卡§36](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#36-首包即时交付与整公司真实验收)。** A纠正反复纯准备卡的切分：同一个B窗口收口上述顺序阻塞，直接验证后冻结，完成歌华真实三视图及19/6实查。首个有足够源的业务包须先成稿、核验、原owner持久查询，再推进后续独立包清点/导航；候选不晋升，主要缺口继续阻止完整。复用有效证明，只复验实际变化，不再整报告fake或通用平台。

**本卡新增具体运行授权：** 用户此前已明确同意执行并允许费用进一步上调，A现分配最多第19次及一次有证据的修复性后继第20次，整卡共同上限300000账本、1800秒、32物理请求、4次恢复，有可靠价格时整卡≤30元；仅现有池、不购买充值，无价格沿已批准unknown例外。不是两份预算，不是旧余额。后继须冻结新快照、原失败不改，所有上限扣首轮实际及unknown占用后取余额，余额不足首个非空业务包就停止。每逻辑≤120秒/2物理/1恢复，单请求预留≤24000、payload≤65536、请求输出≤4000。unknown不清、超请求输出如实计量，调试外呼也在本卡总账。仅在直接前置成立后B自主发送，工程阻塞与真实执行合卡，不再逐项申请权限。

18入口原累计1110685账本、6076.2817558982115秒、79请求不变；新增授权尚未使用。本卡全用最多累计1410685账本、7876.2817558982115秒、111请求。A显式将阶段账本总限1288088调整至1410685，增加122597；阶段时间8490.367203秒不变，其他3家未授权。该开发投入不等于常规900秒/120000/16/10元验收通过。第19及第20次各从源/解析缓存及可靠原生事实重新语义执行，不拼旧18次或跨版最好结果，不把跨入口语义续跑建成前置；完整运行身份及停止条件见§36。

目标仍为原19至少18、6负例实查全过、七维及主要业务/关键变现/经营角色成立、已审唯一对象准确率≥98%、已知底线错误外放0；对实际已交内容必须逐项实查，未交或未查写未评估，不以模型pass代替A独立源审。允许次要遗漏、有据unclear、补充未读及可靠部分限用；主要缺口不通过，不可补救列源/原因/尝试/影响/限制/恢复条件。一个连续开发窗口、最多两次局部共性修正（含真实后修复）；两个入口或任一硬限到达即止，不自动第21次、换公司、短段、改名续跑或新增准备卡。数量4→12→20（失败最多另20）→100不变，达量未过不加公司稀释。先清相关历史无用产物，交接前收尾；当前观察1/4、可用0/4，S1/S2/S3均0，生产not_authorized、规模false，不归档、不扩批。

### 7.32 第19次结束：消除重复核验后一次整公司验收（2026-10-21）

A审核`89e77d54`：首包清点后立即成稿/核验/持久的修复接受，独立直接测试3 passed。第19次画像3条，产品暴露/供应链各0，主要收费、收入分项及角色未交付。A核原PDF页15–19：已发布3条均有依据，已审主张3/3（只这3条，不是全报告准确率）；C07收入总额通过，严格核心1/19，C01–C03/E01–E03/S01–S04不满足，其余未评估；负例0项完成实查/6，不计通过。公司限用，B1/A1不通过。

本次280728账本＝111153有效usage＋169575未知预留，1001.1564057497308秒、19物理/15逻辑、4恢复、费用unknown。原19次累计1391413账本、7077.438161647942秒、98请求（有效672431、unknown718982）。§36剩余19272/798.8435942502692秒/13物理/0恢复未使用，现结束。24000是单请求上限，不能单凭19272<24000证明完整业务包必然装不下；停止与新授权分开，不篡改原报告。

**主要阻塞与下一卡：** 已生成7候选/15源条件，但分包反复把全条件配给逐条候选，最后12物理核验消耗171837、占61.2%，产品/角色候选尚未获处置。按[执行卡§37](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#37-消除重复核验完成整公司三视图)在原owner完成支持核验不重复、条件覆盖有限分组、必要紧凑载荷及核心范围优先。先用本次真实7/15离线证明全部目标处置、相同支持任务不重复、全核心包实载可准入；支持/覆盖争取≤6逻辑核验只是效率目标，必要跨包更多时B可按卡解释并自主继续，不为凑数漏核。前置未过不外呼；同卡冻结、真实交付，不另交准备卡、不建平台。报告查漏/业务质量不能由模拟证明。

**A明确重绑授权：** 用户已同意执行并允许费用上调，撤销旧§36第20次余额，重绑未用company20，最多一次全新语义整公司运行，不新增第21次。新卡400000账本、2400秒、40物理、6恢复，可靠单价时≤50元；现有池/账号、不购买充值，无价沿已批unknown例外。每逻辑120秒/2物理/1恢复，单物理预留24000、payload65536、请求输出4000不变。不是旧余额加新预算，旧unknown/失败不清；仅PDF/布局与合法原生事实可复用，旧语义仅离线诊断。最多两次局部共性修正均在发送前；前置仍失败或一次入口/任一限结束即停，无换公司/短段/另名重开。

阶段账本总限1410685→1791413（增380728），阶段时间8490.367203→9477.438161647942秒（增987.070958647942）；本卡全用最多累计1791413账本/9477.438161647942秒/138请求。开发额不证明常规120000/900秒/16请求/10元通过，其他3家未授权。A本轮未改业务代码、真实调用0，不预判B1会通过。

质量仍原19至少18、6负例实查全过、三视图七维/全部主要板块、关键变现、重要投入及角色成立，已审唯一对象准确率≥98%、已知底线外放0。次要遗漏/有据unclear/普通补充未读可明示，不能代替缺整维度或核心；不可补救列源、原因、尝试、影响、限制及恢复条件。4→12→20（失败最多另20）→100、到量失败停止、生产not_authorized/规模false、不归档/扩批不变。先清历史无用临时物、交接前收尾，保护权威证据和既有改动。

### 7.33 第20次结束：替换页包循环的公司级实验（2026-10-22）

A审核`5f910a27`：重复核验改善在直接验证范围接受，独立定向3 passed/25.17秒；第20次query/export一致，4条verified、3条pending，三个完整标志false。A核原PDF页12、14–19及实际发布对象，4条已核均有依据，已审主张4/4，仅代表这4个唯一对象，不是全报告准确率。C01按网络运营/北京市经营权的实质语义通过，不要求逐字复制“开发、经营管理和维护”；C07总收入通过，核心2/19，三个视图分别2/12、0/3、0/4。N04研发/推广不推设备制造或已完成转型、N05前五合计不编具名对手，在实际已核输出范围实查通过；N01–N03/N06未完成，不能以未发布算通过。其余主要收费/收入构成、投入和上下游缺失或待核，公司限用，B1/A1不通过。

**主线裁决：** 仅页1–85完成导航，86–208共123页未导航；首批页15–19经过5次成功核验后才清点下一包，关键后章始终没进入答案。主要问题是逐页包编排和冗长协议反复占用资源，不是缺一个公司规则，也不应继续靠增加重试。A前卡要求公司核心优先，却未用跨章节直接证明约束整个循环，A/B共同纠偏。结束旧实现，按产品v6/[执行卡§38](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#38-替换页包循环先取得公司核心证据再交付三视图)，在同一owner替换为全报告紧凑结构定位、跨章节核心原文/无候选源审、公司级三视图及有限支持/覆盖核验。保已核持久/局部隔离，删除被替代循环，不另造平台。

本入口370446账本＝131351有效usage＋239095未知预留、1254.6730473591015秒、27物理/21逻辑、6恢复，费用unknown。原20次累计1761859账本、8332.111209007044秒、125物理（有效803782、unknown958077）留存；不是实际token合计或人民币费用。§37剩余29554/1145.3269526408985秒/13物理/0恢复现撤销，不构成下一次授权。

**A依据用户已批执行/费用上调，明确授权替代路线一次新公司任务：** 仅原歌华208页、累计第21次，400000账本、2400秒、24物理、4恢复，有价整卡≤50元、无价沿已批unknown例外，使用现有池/账号、不购买充值。每逻辑≤180秒/最多2物理及1恢复，单物理≤90秒、payload≤60000 UTF-8字节、请求输出≤4000、完整保守预留≤65536。局部新授权`company_profile_company_evidence.2026-10-22`，不扩大旧卡/公共默认；提高单请求容积以减少无谓拆分，整卡账本不比第20次提高。真实超输出按实入账，未知预留不释放或记0；不能宣称货币成本通过。

一个B连续窗口完成替代、最多两次发送前共性修正、跨章节入口直接证明、真实208页载荷计量/Review/冻结和一次观察，不再交纯准备卡。核心实际对象动态重算、保必要末端及一次最大恢复，未知用量的正常路径也要计量，不能只证明空壳/第一笔可发。旧语义只离线诊断，新真实运行仅复用PDF/布局及可靠原生事实；运行中不改码拼成绩。到前置失败/一次入口/任一资源限即停止，无第22次、其他公司或短段授权；替代路线仍失败须形成整体可行性结论，不自动续同根因修补。

阶段总限1791413→2161859账本（撤旧余量后增加370446），9477.438161647942→10732.111209007044秒（增加1254.6730473591015），最多累计149物理。新授权尚未使用，其他3家未授权；常规120000/900秒/16请求/有价10元仍待校准，研发额不证明规模资源通过。

质量仍原19至少18、6负例实查全过、三视图七维及全部主要板块/关键变现/重要投入/角色成立、已审≥98%、已知底线错误外放0。次要遗漏/有据unclear/普通附注未读可说明；无法补救列源、原因、尝试、影响、限制及恢复条件。固定4→12→20（失败最多另20）→100及到量退出不变；先清历史无用临时物，结束清本人产物，必要证据一套，不动既有改动。不归档/扩批，生产not_authorized、规模false。

### 7.34 第21次审核与公司交付余额重分配（2026-10-22）

A审核`a3afc162`：先全报告定位/再读源的次序改善接受；第21次三视图为空，B1/A1未过。唯一物理请求为208页导航，有效usage16214，耗时187.39162191655487秒，0恢复、未知预留0、费用unknown。正文payload61120字节虽然总预留63876≤65536，但超过独立60000字节限制，未发送；账本随后全局停止。19核心阶段交付记0/19，原文业务/准确率和6负例未评估，不用空结果计正确。历史第20次4条已核、核心2/19、负例2/6仅属其原版本。

**整体判断：** 历史真实核验的部分有源成果说明继续解决有依据，本轮不能证明LLM读不懂；整公司/数千家可用仍未证明。当前业务集成未完成：打包只看总预留，合成仍逐源包独立，重复模型局部ID覆盖不同业务，共享超时改动另造成既有回归。A上卡的实载就绪/公司级约束未落实，和B一道纠正。保产品v6，在原owner补齐公司级闭环，不升新产品版本、放宽底线或再派每个局部故障一张卡。

依据用户已批执行及费用上调，A结束§38，按[执行卡§39](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#39-b1公司交付卡修复实载与统一合成完成一次可用公司)**显式重分配第21次未用额度**：仅原歌华，company22首发＋至多一次确定根因修复后的company23，共用383786账本、2212.608378083445秒、23物理请求、4恢复；提前达标停止，无其他公司、短段、探针或第24次。最多两次共性修正（含首发后），一个B连续窗口完成必要修复、原208页实载直接证明、Review/冻结和真实交付，目标一个工作日；不再只交准备申请。前置不成立不发送，剩余不足完整链/恢复不建后继attempt；到限失败给支持/不支持范围和明确结束结论。

单物理仍payload≤60000 UTF-8字节、请求输出≤4000、完整预留≤65536；逻辑≤180秒/2物理/1恢复、单物理≤90秒且不超过真实余时，均仅卡内启用。实际完整消息需同时满足这些限制，过大源包在发送前重包，不能清unknown或让局部载荷错误毒化整账本；总限/权限耗尽仍停。保非空成稿/核验末端及一次卡内恢复，有效usage按实结算。现有池随机/负载与换源不变，不购买充值；有可靠单价时本卡累计≤50元，无价unknown例外沿用，原unknown费用不改0，不宣称整体货币成本通过。

仅可兼容复用第21次真实page_map，须核源hash/208页范围/模型提示词/导航政策并保版本链、原费用；导航不是正文阅读或新鲜首发。旧21次业务条件、草稿、核验和已核答案不载入；company23重新真实读源/合成/核验，不拼company22最好成绩。解析/布局及可靠原生事实可复用。不为这项局部例外新建通用接续框架。

第21次已用16214/187.39162191655487秒/1物理不退；原21次累计1778073账本、8519.502830923599秒、126物理（有效819996、unknown958077）。新卡用尽仍最多2161859账本、10732.111209007044秒、149物理，**阶段总额不增加**。常规120000/900秒/16物理/有价10元仍待校准，研发结果不能冒充常规资源或规模达标。

业务仍原19至少18、三视图七维/全部主要板块/变现/投入/角色成立、6负例实际全查通过、已审准确率≥98%、已知底线外放0；次要遗漏、有源unclear、普通附注未读可说明。无法补救说明源、原因、尝试、影响、限制及恢复条件。固定4→12→20（失败最多另20）→100/到量退出不改；A1前不扩其他3家。开发前清无用历史临时物，交接前清本人产物，必要证据一套；既有改动及原失败保护。不归档/扩批，生产not_authorized、规模false。

### 7.35 第22/23次裁决及全文分片替代任务（2026-10-22）

A审核`7bc37ec2`，独立核query/export、调用/预算及原PDF。第22次程序发布9条verified，但角色对象含当前证据不支持的“连接上游节目内容与网络设备资源”，没有在查询中隔离；至少1/9错误使对象准确率上限为88.89%，不能过98%。可独立确认C01、C02、C07，计3/19；其余不因引文沾边或错误对象的局部正确句加分。N04—N06实查，N01—N03相关源未读，负例完成3/6而非全过。第23次7条均pending、核验0；收入表列次/续页仍缺，不能移用第22次核验或拼分。两个版本均非可用公司。

第22次173995账本/585.5874215047807秒/7物理（有效75267、unknown98728）；第23次115051/727.2062738873065秒/10物理（有效79225、unknown35826）。累计23次2067119账本、9832.296526315686秒、143物理，其中有效974488、unknown1092631，费用unknown。旧余额94740/899.8146826913578秒/6物理关闭，不转入新任务，不释放旧unknown，不更改原失败。

**整体裁决：** 实载打包、跨章引文、ID及共享时限修复在已证范围接受；导航选页漏掉收费/采购，后续只在选中范围清点无法发现这些缺项，错误语义也仍能被核验漏放。结束§39，不再派导航补页/额度局部卡。保留PDF、Evidence、可靠数值、网关、原writer/read及失败隔离；替换导航门控为全文分片源先行阅读，只收集核心业务证据，再公司级合成和有限核验。代码不编写公司/页码业务白名单，不逐行恢复全部附注。

A用现有208页缓存及当前协议/池封装，只序列化、不外呼：184544字符、404158 UTF-8字节，11个源发现包，实际payload最大59899字节；预留合计669036，最大单包64155。它是当前协议的源发现测量，不是新提示词最终计划，更不是实际token/费用；合成、实际核验与恢复另计。单是源发现就超过旧120000，旧常规资源假设必须校准，不能靠删掉主要来源装进去。

依据用户“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”，A明确授权**一个新v7研发公司任务**，仍仅原歌华，首发company24＋至多一次确定根因后的company25，提前达标停止；非旧方案第24次续跑。任务共用最多2000000账本、7200秒、64物理、12恢复；单入口最多1200000账本、3600秒、36物理、6恢复，两个层级任一限到即停，不是每次各取任务总额。每逻辑≤300秒、≤2物理/1恢复，每物理≤150秒且受真实余时约束，仅本卡显式启用。每请求实际payload≤60000字节、请求输出≤4000、预留≤65536。原池负载/换源不改，无价沿已批unknown例外；有价时新任务累计≤100元，不购买/充值，不能声称包含unknown的总费用已达标。

新任务上限是研发硬限，不是预计消耗或规模成本目标。首发前B用原208页及新提示词完整载荷验证：所有可读字符获得源发现机会，非空公司合成/核验尾部和至少两次最大请求恢复可放进单入口；若不够，在本卡自主精简重复封装/证据及重包，不削主要来源/必要语境，不再为不足重开准备卡或自动提高上限。不得使用空核验壳、模拟usage结算或未知模型输出的固定假答案证明资源足够；真实生成目标发送前动态测量。

首发不用旧导航/答案/语义回执；解析/布局和可靠原生事实可复用。后继改码重冻并重新读源/合成/核验，成绩分列，不拼版；同一入口内有限换源/恢复沿原checkpoint留痕。新身份`company_profile_fulltext_core.2026-10-22`只解锁本卡局部研发限额，不能由旧身份或共享默认自动获取。新任务全用尽阶段账本至多4067119、17032.296526315686秒、207物理；这是明确追加上限，旧23次原账不改。

质量仍原19至少18、三视图七维/主要业务/变现/投入/角色成立、6负例实际全过、已审唯一对象≥98%、已知底线外放0；源码中的页面覆盖不等于召回通过。次要遗漏、未披露补充项、有源unclear可容忍；无法补救交来源/原因/尝试/影响/限制/恢复条件。固定4→12→20（失败最多另20）→100不变，A1过后才开剩3家；仍失败或两个工作日无可用成果即结束本实现方案并给不可实现环节/受支持范围，不再增第26次、换公司或短段掩盖失败。生产not_authorized、规模false，不归档/扩批。

### 7.36 第24/25次裁决：结束整本重读与单包瓶颈，显式重绑末端开发接续

> 历史A方案；其中company26固定一次、524321/14等资源硬门槛和全核验链离线准入尚未执行，已被用户纠偏及§7.37撤销。原25次事实、费用记录和失败不变。

A审核`be3aaa96`，独立核对两轮query/export、14份成功源回执、总账、日志及持久hash。两轮208页均进入成功源发现；第25次45条原始条件中36条标major，收费、采购和收入分项已找到，但两轮均无成稿/核验回执，三视图主张0，19/6全部未评估。第24次在65536预留前停；第25次实际payload62718字节、预留65474，符合预留却超过60000字节，发送前被拒。直接原因是末端打包只检查一重限制；不能归因于模型不会成稿。

就绪方案只用首源片和一个模拟核验对象估末端，没验证全文累积条件；请求数`源片数+4`还少计一次（一次成稿、一次核验、一次补源、两恢复应为+5）。A的“一次公司合成”及改码后重新读源要求、B未用真实累积数据验证末端共同造成重复消耗。§40已按原卡停止；不以退出码0/测试数/全年报发送覆盖判业务通过，也不自动续旧余额。

第24次748651账本（有效327683、unknown420968）、2614.390667054802秒、25物理/6恢复；第25次727028（有效306060、unknown420968）、2541.7521064607427秒、25物理/6恢复。两次共1475679账本/5156.142773515545秒/50物理/12恢复。阶段累计**3542798账本、14988.439299831231秒、193物理**，其中有效1608231、unknown1934567，费用unknown。原25次及所有unknown保留，不退账。

**本次A明确裁决：** 保留已证明的全文源发现；取消单HTTP成稿与末端改码必须整本重读的实施约束，不改变产品v7及验收门槛。仅第25次同源真实源回执可作开发接续输入，从持久JSON重验源版本、实际发送范围、定位、上下文及身份链；不加载第24次或更早答案，不将旧条件直接当已核主张。按紧凑公司源索引＋有限跨章业务证据组生成，再按实际非空目标核验/覆盖并即时持久。所有主要条件均有语义处置，不能为字节限制静默丢弃或降为补充；有据合并、认定补充或保留unclear均须可追溯，未解决主要风险仍挡完整。

依据用户已批执行及费用上调，A**显式将原未用资源重绑为一个末端开发接续入口company26**，不靠余额自动放行，不是新首发或合并最好成绩。仅本卡新增至多4次恢复；原12次恢复不清零，若用满，24—26共16次。仅冻结身份`company_profile_fulltext_tail.2026-10-22`及核对的第25次源回执可启用，不扩大共享默认。

| 范围 | 当前唯一硬限 |
| --- | --- |
| 入口/输入 | 仅原歌华，一次company26；只接第25次源发现，禁止整本重读、其他公司/短段/探针及第27次 |
| 整个末端入口 | ≤524321账本、≤2043.857226484455秒、≤14物理、≤4次新增恢复；任一到限即停 |
| 请求/超时 | 完整实际payload≤60000字节、请求输出≤4000、预留≤65536；每逻辑≤300秒/2物理/1恢复，每物理≤150秒且受入口余时限制 |
| 阶段累计 | 仍≤4067119账本、≤17032.296526315686秒、≤207物理；重验/打包/导出计入口时间，旧账与unknown不释放 |
| 费用 | 仅现有池/账号，不购买充值；有可靠单价部分，连同24/25累计仍≤100元；无价沿用户已批unknown例外，不保证含unknown总费用≤100元 |

不是要求用完资源。B先在同一连续卡内完成最多两次离线共性修正，使用真实45条件和原始发送范围，通过实际CLI磁盘接续、全部生成组、非空核验、原writer、query/export/新实例的替换传输证明；同时按真实客户端封装核字节和预留，不用模拟usage冲减证明可行。离线预算计划须含全部生成组、非空核验目标、必要覆盖/补源及至少两次最大请求恢复，能放入上述总额/请求/时限；模型输出增长后的实际核验仍动态重包，真总限不足则止。不在A发卡前假定未知模型输出一定可装下。前置不成不建attempt，不交准备申请绕过它；在卡内局部修复就绪后自主冻结并真实生成/核验，不再等逐项许可。

第25次45条件的A离线测量可分3个当前合成载荷，最大52259字节、合计125688预留。该测量以缓存全文重新定位，只为说明分包空间，未证明原始分片范围、完整新索引/语境、实际非空核验及总资源，B不得直接当最终冻结计划。成功阶段复用和新增消耗分列，报告原第25次源成本＋新末端成本，不声称常规单窗达标。

仍须原19至少18、6负例实际全查通过、三视图/主要业务/变现/投入/经营角色实质成立、已审唯一对象≥98%、已知底线外放0。次要遗漏、有据unclear及未披露补充项允许；无法补救说明来源、原因、尝试、影响、限制和恢复条件。最多两个工作日交可用或明确失败，真实入口失败后无第二次真实返修或第27次；A结束本末端实现、按实际生成/核验给支持边界，不自动续派同链加额卡。观察1/4、可用0/4不变，A1通过后才开剩3家及后续12/20/100，不归档/扩批，生产not_authorized、规模false。

### 7.37 用户纠偏：先有真实答案，再核验与优化（2026-10-22）

用户明确指出“先要有内容有答案，然后再看答案对不对怎么优化”。A接受：上轮虽识别单包问题，却仍按预算余额、一次入口及完整核验前置发卡，继续把开发次序倒置。本节即为新增明确授权，不再请用户批准相同费用/运行。

1. **第一交付是答案。** 复用第25次有效源条件及正式原文，真实LLM生成公司画像、产品暴露和供应链定位草稿；每一份生成结果立即持久到原query/export，显示实际正文/引文/待核状态。允许先局部再补齐，但本卡必须推进到三视图均有实质回答或逐视图说明原文不足，不能只交源条件、空视图或预算差额。
2. **资源由B为交付调整。** 本研发调通继续使用现有池/账号，B可在任务隔离绑定中自主上调账本预留、请求数、输出量、耗时及必要调用/恢复次数，无需为超524321账本、14请求、60000字节、65536预留、原阶段总额或上轮一次company26限制重新等A。上述旧值改作历史比较口径，不再触发本任务禁止生成。可靠单价费用可以超上轮100元，unknown继续如实记录，不记零；沿用户已有费用上调授权，不购买充值、不改共享默认/生产权限。实际服务能力不足时拆包/换源，不能把自设限制误当模型能力极限。
3. **调整开发次序。** 发送前只完成必要源/身份检查、实际请求可发送和草稿写入最小验证；不等全部条件/全部核验链/所有反例离线完成才发第一份成稿。B在同一卡内连续修复阻塞、真实生成、保存、核验及修正，不受“最多两次离线修正/一次真实入口结束即停止”的人为切分。仍分列代码快照、真实调用、失败与结果，不改旧25次或拼正式首发分数。可重建历史垃圾先清本人可确认部分，无法确认的清理不演变成阻塞首份答案的新专项。
4. **先审内容，后审成本。** 草稿交付后，核对主营、主要收入/变现、重要投入/经营角色、关键数字及引用，修复主要错误再看次要遗漏和吞吐/成本。未经核验保持pending；已知错误退出可靠消费，核验失败保留草稿并标原因，不把草稿变成空查询。三视图草稿不是B1通过，正式公司可用仍执行§3—6原门槛；费用/性能达标在有可用结果后另行校准。
5. **停止看真实障碍。** 用户要求停止、现有服务不可用/账号额度不足、来源无法读取、既有改动无法隔离或明确业务无法成立时交实际内容与具体原因；相同失败不无限重试，先局部修复或换源/分包。不得再仅因A自设预留/轮次数用尽交空结果。未完成质量审核仍不归档/扩批，生产not_authorized、规模false。

### 7.38 第26/27次审核：草稿交付接受，接续收口主要内容（2026-10-23）

A审核`d522dccb`：第27次公司画像20、产品暴露7、供应链1条正文已进入原query/export，两个profiles一致；第25次45条源条件复用成立，不再是“模型没有生成答案”。接受§7.37的首份三视图草稿交付，B1/A1仍未通过。独立内容审核、对象清单及原19/6逐项裁决见[审核§88](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#88-a审核d522dccb已有三视图答案接续收口首家公司)。

程序标14条verified不等于正确。A核正式PDF及28个正文对象的57处引文，发现两条verified含未支持断言：主营把一般增值税政策中的农村收视费当成公司实际收费；5G终端合作把“为中广电移动销售”改成“向其销售”。程序已核对象的已审准确率为12/14（85.71%，仅此14个对象）；14条待核另列，不混入可信准确率。待核节目费用103,811,962.05为应付账款期末余额，补口径或继续待核，不作为本期采购/费用流量使用。主营“建设”有第94页支持，不能因第12页未出现该词就拒绝；两种租赁数分属租赁总收入和经营租赁，不能互相覆盖或重复相加。

按当前可信交付严格确认C01、C03—C06，计5/19（公司画像5/12、产品暴露0/3、供应链0/4）；C02的正确信息已生成，但所在复合主张有上述未隔离错误，暂不加分。C07/C12数值在引文中、正文未给金额且accepted_facts为空，不能将未解释的表格自动当成已交付数值；C08—C11四个金额缺失。E01—E03、S01—S04尚未形成相应视图的可信完整答案，不因别的视图含有关引文或有一条集中度就通过。N04/N05在实际输出范围实查通过，N01—N03/N06未完成全部所需业务对象的验证，计完成2/6，不能算6/6或据同表多列直接判N01失败。该计分是当前交付状态，不否认草稿已有可保留内容。

**下一步继续原执行卡§41，交首家可用答案。** 显式允许同源接续第25次源与第27次正文/回执，保留独立正确的已核部分；针对主要收入构成、投入和经营角色补写/核验，错误对象及依赖先退出可靠消费。补主要缺项与修错合在同一B开发窗口，不重读208页、不重生成所有正确正文，不要求先核完存货、应收/预付或未来计划等次要明细。模型原major标记须按产品重要性复核，不能把全部附注明细当公司可用前提；保原判及更正依据，不改原19分母或藏掉主要板块。

§7.37连续开发/真实调用及任务隔离资源自主调整授权继续有效，不新增固定入口次数、字节、账本或费用审批。旧第26/27次分别保留：248234/9物理/882.3212321028113秒、374198/17物理/1394.9104948053136秒，费用均unknown；累计账本4165230、物理219，不宣称常规成本合格。旧样本、首发失败、质量底线、4→12→20→100和生产/规模边界均不变。

### 7.39 第28/29次审核：纠错与角色有进展，主要收入和成果接续尚未收口（2026-10-23）

A审核`15bc6624`，详见[审核§90](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#90-a审核15bc6624纠错和角色接受主要收入与可信接续未完成)。接受农村收费复合主张退出可靠消费、5G“为其销售”纠正、节目费用期末余额限定、投入成本及网络运营角色的真实进展；不再说三视图为空。第28次21/14/2条、22已核/13待核/2不可靠；第29次21/18/2条、16已核/23待核/2不可靠。两次query/export各自一致，但第29次不是第28次可信成果的超集，不能拼最好成绩。

最新第29次严格确认E03、S01、S03，共3/19（画像0/12、暴露1/3、供应链2/4）。C01/C02的复合主业仍待纠正，单独经营权不足以覆盖开发、经营维护及具体服务；C03—C06和S02原正文存在但可信凭据在接续中丢失；C07—C12、E01缺可读/原生金额答案；E02缺维护服务；S04已有终端合作及净额方向，但尚未交付5G代理费及相应角色，不能用合作发生额替代。N03/N04/N05在实际输出范围核过，完成3/6；N01/N02/N06仍未完成。3/19是本版可可靠消费范围，不否认旧版正确正文或本轮新增内容，也不回改第27次5/19与2/6。

两个直接障碍已经查明：接续加载只取当前query的核验回执，沿用的旧checks没有传入下一query，导致正确正文降回待核；补写以大额数字串是否出现在正文筛条件，将补充余额/排名与主要收入混排，主要收入所在成稿请求两轮均超时，随后却继续增加补充排名。不是缺原文或缺调用授权，不能再原样重试大包或单交一张协议修复卡。

按[执行卡§41.7](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#417-第2829次后的连续收口卡主要收入先落盘已有正确成果不退化)在同一连续窗口保住真实核验链、优先补齐主要收入及主营纠正，再补核心投影/角色并真实核验，末端交一份完整核心答案。§7.37的任务隔离资源/必要真实运行自主授权原样延续；相同超时改分组/载荷或池内路由后继续，不因“两次同样失败未发第三次”自动停卡；不要求重读全年报，不新增次数/费用审批。存货、预付/欠款排名和未来计划等补充内容后置。首家仍须原19至少18、主要业务/变现/投入/角色与三视图成立、6负例全查、已审唯一对象≥98%、已知底线外放0；可容忍次要遗漏和有据待核，不能以所有附注核完为前提。

第28/29次分别319017/129384账本、16/7物理请求、1258.928660677746/570.362404378131秒，费用unknown；累计账本4613631、242物理请求，有效usage与unknown不混称实际token。当前16条程序已核正文及引用已查，但同义/重复主张ID不作为独立准确率分母，不据此宣称公司准确率达标。观察1/4、可用0/4；S1/S2/S3仍0/12、0/20、0/100。原结果、生产not_authorized与规模false不变。

### 7.40 第30/31次审核：主要收入成立，集中完成首家验收（2026-10-23）

A审核`15fe35fb`：接受第31次七项关键收入金额进入真实已核正文，以及原正确经营机制/下游服务的核验恢复。两版query/export各自一致，第31次三视图32/18/3条，53次视图呈现对应52个主张ID，其中36已核、15待核、1不可靠；政企/家庭主张跨视图共享，不重复计数。第30次为中间版本，原件不改、不拼最好分。独立源核和阻塞依据见[审核§92](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#92-a审核15fe35fb主要收入接受首家还差主业与收入端投影)。

第31次严格确认**15/19**：C03—C12、E03、S01—S04（画像10/12、暴露1/3、供应链4/4）。C07的221,975.46万元是第73页正式披露的四舍五入数，与精确总额差42.05元，按原单位/精度等价接受，不再要求为这点重生成。七项关键收入对象独立核对7/7正确，不等于公司全部对象准确率已达标。N01—N05实际范围核过，完成5/6；N06因产品暴露缺服务收入端仍未通过。C01/C02复合主营未可靠交付，E01的五项主要服务收入未进入产品暴露，E02系统维护为部分遗漏。B1/A1仍未过，观察1/4、可用0/4；S1/S2/S3仍0/12、0/20、0/100。

**抓主线只收口三项：C01、C02及E01。** 跨第12/94页、同一主体/期间的有源归纳本身允许；不要求任一单条引文逐字覆盖全部摘要。第28页“打造直播电视服务商”属于目标，应与当前业务分开，主营不再夹一般税收政策。已有正确收入通过原owner共享到产品暴露，不另造金额、不重复付费核相同事实。E02软件系统维护479,888.40元为局部小额遗漏，仍记未通过；核心投入及方向已成立时，可作为18/19允许的唯一剩余项，写明限制，不为凑19/19单开修复链。若同包自然补齐可交，不把“单独成句”当必要格式。

本轮另查明两项直接影响闭环的程序缺陷，合并在同一业务窗口处理：同名主张虽然改名保留，核验目标没有同步，原直接测试能留下两个金额却只核到旧ID；接续仍用补写子集替换原条件基线，导致主营不可靠、收入端缺失时`core_complete`及三个语义完整标志均为true。不得以此标志宣称可用，也不得改成所有次要待核都挡完整。按[执行卡§41.8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#418-第31次后的首家验收收口当前主业与收入端投影)保第31次有效答案，只补当前主营/具体服务及收入端投影，修对应ID和主要条件覆盖，真实复验交A1。§7.37连续开发/资源/必要真实运行授权不变，无新次数/预算审批，不重读全年报、不提前扩批。

第30次154039账本（108814有效＋45225未知）/17物理/901.2478343350813秒；第31次52074有效usage/10物理/395.1233111638576秒，费用均unknown。累计**4819744账本/269物理**，不称实际token总额或成本达标。原质量门槛仍19至少18、三视图及主要业务成立、六负例全查、已审唯一对象≥98%、已知底线外放0；补充计划/排名/存货待核不强求全部完成。生产not_authorized、规模false不变。

### 7.41 第32次裁决：首家内容有限通过，转入跨行业验证（2026-10-23）

A审核`a6fa4320`，详见[审核§94](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#94-a审核a6fa4320首家内容通过转向三家跨行业验证)。第32次当前主营与具体服务有第12/94页共同支持，已核收入已共享到产品暴露；确认C01—C12、E01、E03、S01—S04共**18/19（94.74%）**，三视图分别12/12、2/3、4/4，六项负例实际检查通过。E02的小额系统维护未形成答案，按§7.40作为唯一允许遗漏保留，不改分母、不称未披露。40个已核ID的正文/引文已审，跨视图和同义对象去重为28个业务对象组（核心14、补充14，不足20补充组已全查），各组全部子项正确才计通过，已审28/28；不以75次呈现或待核对象凑准确率。15条待核与1条不可靠另列，未默认准确。

**B1业务交付及A1对第32次补救样本有限通过，补救后可用1/4。** 首次失败、旧32次及成本unknown不改，不称同版首发通过、通用链已验收或全市场可用。下一主矛盾是同一实现能否自动处理不同披露，不再为歌华计划、排名、存货或小额维护追加真实收口轮。

同时保留一项阻塞后续通用运行的A/P1：`_completeness_gaps`新加词语/维度过滤和引文包含兜底，会跳过未覆盖的主要收费、无“收入”字样的主要服务、关键投入，也能把“引文相同”当成“答案覆盖”。A直接四反例均漏报，现有5项测试仍绿；这不是非阻塞美化。样本内容通过基于A独立源核，不基于程序true。此项转入[B2卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md)前段，局部修复及必要正反/持久读回证明成立后，B在同一卡自行继续其余3家，不新增逐项等A；未修不得发送这3家的真实语义请求。不放宽产品§9—11的语义覆盖要求，不建覆盖平台，不再真实重跑歌华证明工程改动。

B2冻结制造上汽集团600104.SH、金融浦发银行600000.SH、综合同方股份600100.SH，均为历史样本、非S2留出；非金融服务席位沿用歌华。来源/12项逐家语义合同/负例及运行范围见B2卡。此为A依据既定4家开发路径和用户开发/费用授权发出的新卡内条件运行许可，不把§7.37原公司无限接续权限默默转给其他公司。三家各1次新链首发及最多1次正式后继，最多2次共性修复；不增第5家，不提前进S1。已可用歌华不必重复付费生成；若修复影响其结果，先用原真实证据作只读同版复核，无法证明兼容如实交A。

B2每家首发/后继共用累计上限：2400000保守账本单位、7200秒、128物理请求、12次恢复；3家整卡共7200000/21600秒/384物理/36恢复。任务绑定可在每家累计上限内分配工作窗口，不按单窗余额另发卡；失败、换源、修复及unknown均不清零。不是必须用完或已证明资源足够；接近累计上限时保已交正文和具体限制，到限停该公司、不反复原样重试，无关公司可继续。费用沿既有池/账号，无购买充值/新服务；有可靠单价的部分单家≤200元、整卡≤600元，无价明确允许记unknown，因此不能承诺整卡总货币成本≤600元。此预算是研发边界，不是常规900秒/10元或数千家成本达标。B2结束先交4家真实质量与冷/热运行成本，再由A2校准S1资源，不以当前研发预算直接启动12/20/100。

第32次45034账本＝34920有效usage＋10114未知预留，8物理/7逻辑/1恢复，457.1855048080906秒，费用unknown；新增后累计**4864778账本/277物理**。B2用量另起任务累计并与历史分列。生产not_authorized、规模false，不归档整个change。

### 7.42 B2在途审核与连续收口（2026-10-23）

A审核`04de33eb`/`cbe89d24`进度，见[审核§96](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#96-a审核b2在途成果已有答案先交付再按业务组收口)。覆盖词语/维度/引文兜底的根因修复接受：4项直接测试通过，上汽实际持久版本经原read owner查询、临时导出、新实例读回一致，缺口未误报完整。B未完成的208页模拟/官方读回不算证明，由A本次最小只读验证补证，不要求重跑整本mock。

上汽首发0主张，后继原124停止及checkpoint保留；后继runtime与持久checkpoint SHA-256一致，已有50个唯一候选，程序标33已核，原query三视图呈现40/29/4条，供应链4条均待核，三完整标志false。A确认有实际限用正文，未打12/6、未认定33条全正确。已发现页203母公司收入确认限定被省略，须退出歧义可信消费后纠正；主要角色和投入仍待核。不能把模型pass、待核正文或一次本地导出计为可用公司；当前可用仍1/4，非A2交卷。

主线判断：LLM已能读源和产出，阻塞集中在源发现成功结果未及时持久、一条件一请求/先全生成后核验、核心角色后置及超时交付收尾。浦发于本轮审核期间首发7200.059529秒后124停止，72物理/1568065账本（537672有效usage＋1030393未知预留）、6恢复；checkpoint的源条件/主张/语义回执均为0，不能把请求成功等同可复用源结果。下一张[B2接续卡§7](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#7-b2接续先兑现已有正文按业务组收口三家公司)先离线导出上汽，再用B2剩余一次合并共性修复窗口完成成功源片立即持久、业务分组/逐组核验发布及主体上下文。已有源累积可答核心时先交草稿，不等全部源发现结束；未读仍挡完整，不取消全文阅读机会。小型实际入口成功/超时反例成立后同卡连续交三家，不另交准备卡、不逐家公司请批，不新建框架。原12条件/6负例、主要业务/三视图、≥98%已审准确率及已知底线外放0不变。

依据用户既有“同意执行，费用可以进一步上调，目标尽快完成开发”及当前规划授权，A显式接续B2研发资源；全部包含已经花掉的首发/后继，不重置、不挪用另一公司余额：

| 累计范围 | 保守账本单位 | 总秒数（含准备/导出） | 物理请求 | 恢复 |
| --- | ---: | ---: | ---: | ---: |
| 上汽 | 2400000 | 10800 | 128 | 16 |
| 浦发 | 3600000 | 14400 | 160 | 16 |
| 同方 | 2400000 | 10800 | 128 | 16 |
| 整卡 | 8400000 | 36000 | 416 | 48 |

相比§7.41，浦发454页且首发响应未持久不能按可复用成功处理，给一次修复后的必要读源/收口余量；上汽/同方只增时间和恢复。不是沿旧链重跑或必须花完，首个核心业务组须先交付。此为研发边界，不是常规性能或全市场经济性通过；有价部分仍单家≤200元/整卡≤600元，无价允许unknown，不能承诺含unknown总成本≤600元。仅现有池/账号，不购买充值、新服务或更改共享默认/生产；到累计总限即停止相应范围。

上汽原两次已用，首次/正式后继失败不改。A仅额外授权**一次同源定向开发收口窗口**，复用上汽已成功全文源、候选和有效检查，只做核心缺项/纠正及必要核验，不重读205页或全量重生成；新增入口、版本和用量标“追加开发收口”，不冒充原合同的首发/正式后继。上汽已用1726662账本（890133有效usage＋836529未知预留）、104物理、12恢复、7106.820508秒；新累计额内余673338账本、24物理、4恢复、约3693秒。原尚在reserved状态的物理请求仍保留预留，不能按超时退出退成0。

浦发首发按原绑定停止，不热换或改写；先在已有持久响应/缓存核可恢复性，有实际正文/身份的成功源才复用，无正文不能拿usage重建条件。后继在新累计余额中一次执行，确需重读未持久范围如实计费，成功结果立即落盘。同方未启动的首发改绑上述合并修复后快照，保原一次首发及至多一次后继；各自累计额涵盖已用首次。公司型差异沿同一链表达，不新建行业循环或逐轮证券枚举。上汽追加窗口及其他公司后继/剩余共性修复用尽仍未达标，带具体结果交A2，不能据余额自行加轮、加第5家或扩S1。

歌华第32次18/19、6/6有限内容通过保持，不再付费重生成；已变逻辑按原真实证据只读同版复核。首次/正式后继/追加开发收口分列，不拼不同版最好成绩。A2须收到四类正式正文及独立源核材料后才评分；当前S1/S2/S3仍0/12、0/20、0/100，生产not_authorized、规模false，不归档change。

### 7.43 B2交付审核与剩余任务纠偏（2026-10-24）

A审核`d108f996`，见[审核§98](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#98-a审核d108f996交付接受纠正主体误拦和凭据丢失后完成b2)。上汽原owner离线query/export及新实例一致接受；追加24物理/246639账本后仍无已核供应链，母公司时点确认仍有集团化可信句，不能计公司可用。原后继33个已核对象在追加结果中均退出已核，除撤回项外32个正文/引文未变；核验历史绑定只留下中断片，不能据此称32个均被真实否定，也不能无条件恢复旧pass。上汽本卡累计1973301账本、128物理已到限，后续新增真实调用0，不追加上汽运行。最终程序标11个唯一已核不当A准确率，原公司级12/6未评估。

同方首发已真实发送，审核时checkpoint已有成功源条件及草稿，不再沿“尚未发送”口径。其多条正常公司经营候选被“风险提示含本公司”触发的`subject_scope_omitted`拒绝；按B2§7.6在保存边界停止受影响推进，保首发原状态/版本和消耗，不热改。浦发后继尚未启动，不带此错误首发。当前完成首发观察3/4、同方1家在途，四家公司均已有真实外呼；可用仍1/4，不是A2通过。

原两次共性修复已用且未充分解决业务阻塞；A显式增加**一次合并纠偏窗口**，只服务于已获准而尚未使用的同方/浦发正式后继，及上汽离线安全交付。不是原迭代未用完，不新增上汽外呼、正式后继次数、样本或累计额度。范围为主体上下文/语义核验、完整有效pass继承/核心三视图优先，以及同一分包重复准备；最小直接证明后连续交业务，不再独立准备卡。沿[A/B流程v3](ab_role_development_workflow.md)，未用后继显式改绑冻结修复快照，保原首发失败和兼容复核链；不得拼最好成绩、伪造pass或手填公司答案。

累计限额和有价/unknown授权完全沿§7.42，既有准备耗时和所有失败计入；此处不加预算或货币权限。B2除同方在途外已结算3541366账本/200物理（上汽全部＋浦发首发）；同方持续用量在原账累加，不将阶段预留称实际token或人民币。上汽仅恢复真实有效凭据和退出已知歧义后限用导出；同方/浦发各剩至多一次正式后继，额满/纠偏用尽仍不满足则带真实三视图和具体限制交A2。不能因上汽仍限用就无限重跑另两家，不能降低4家均可用才进S1的条件。生产not_authorized、规模false及S1/S2/S3未启动不变。

补充交接审核见[§99](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#99-a补充审核浦发发送前取消同方首发终态更新)：浦发后继曾作本地准备，首次模型发送前已取消；原checkpoint无语义结果/模型尝试，未产生物理账本，进程已退出。A确认正式后继未消耗，保取消回执及原绑定，不删除历史来重置次数；本地准备时间仍须在原累计额内扣除，不因0调用记0秒。仍执行原§7.6，不增加纠偏窗口、后继次数或预算。

同方首发已结束，监督0退出/5835.109751760028秒，91物理/1151536账本（770139有效usage＋381397未知预留），费用unknown。query/export的profiles一致，三视图呈现38/22/0；45个唯一候选的程序状态为16已核、28不可靠、1待核，三个完整标志false，不能按16条计准确率或公司可用。checkpoint有54条源条件及70份回执，后继只读/复用身份兼容的成功源和有效检查。四家首发均已结束，完成首发观察4/4；可用仍1/4，另外3家未达可用。B2现已结算4692902账本/291物理；时间另含浦发取消准备且须补账，不把本段当最终A2评分。

### 7.44 B2正式后继结束，转同源核心开发收口（2026-10-25）

A审核`bcb765a7`/`6fd0f9d2`，见[审核§102](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#102-a审核三家已有正文单加时间不足以完成核心交付)。三家已有原owner可查正文、导出及新实例一致性证据，是真实进展；原B2正式首发/后继及上汽追加均已用尽，**A2当前不通过，可用1/4**，不进S1。歌华18/19、6/6有限通过保持；其余三家有明确核心缺项，无须用未完成的全量计分证明不通过，不报12/6或已审准确率。

上汽安全稿40/28/4，32个唯一已核对象保留，母公司歧义`claim-1`撤出可信，4条供应链仍待核；不新增模型调用。同方后继54/30/1，程序标25个唯一已核，但唯一供应链句是合同负债余额，经营角色仍未成立；知网订阅/按需付费和技术授权/软件服务仍有旧`subject_scope_omitted`。它在2001.77秒、37次物理后到公司累计128次上限，**不是超时**。浦发后继15/10/4，程序标15个唯一已核，已有真实金融角色；190/454页读源、264页未读，主要收入构成金额等未完成。在6600.06秒被监督停止，且10次恢复已用尽、此前有`card_recovery_exhausted`。因此浦发确需更多运行余量，单加总时间仍不能解决两家的请求/恢复与核心交付问题。

本轮确认三个直接阻塞，合并到下一业务窗口：接续分支强制每主张一笔核验；删掉现场词语门禁后未处理磁盘旧误拦；历史加载只并入pass、未正确失效后置否定与主体/依赖变化。第三项是可复现P1，修时不得为“保核验”无条件复活旧pass。源条件缺角色也不能靠余额或维度存在冒充覆盖。局部直接证明后以真实核心交付验证，不再分发准备卡、搭平台或重做整本mock。

上汽累计1973301账本/128物理、同方1481181/128、浦发3048669/148，原B2合计**6503151账本/404物理**，费用unknown；旧额度和原失败冻结保留，剩余不构成旧后继授权。本节依据用户持续开发/可上调费用授权，A显式启动**同三份报告的追加开发收口**，不改首发或正式后继次数、不新增样本。目标为三家按B2卡§3至少11/12且全部主要业务/变现/核心视图成立、6负例实查、已审唯一对象≥98%、已知底线外放0；不能以一个余额句充当供应链，不能要求所有次要附注全核。

新增整任务累计硬上限为**5400000保守账本单位、27000秒、208物理、40恢复**，与旧B2分列，旧余额不迁入。初始建议上汽1000000/5400秒/32物理/8恢复，同方1200000/7200秒/48物理/12恢复，浦发3200000/14400秒/128物理/20恢复；这是已有全报告源两家与尚缺264页一家的工作分配，B可在新增整任务总额内按实际缺项重分并冻结窗口，不要求逐公司请批。全部准备/导出、失败、换源/schema修复及unknown计入新增总额；原账不清零，达标即停、不以用完为目标。此为研发保障，尚未证明效率或常规经济性。

新增有可靠价格部分合计≤600元，无价明确允许unknown，不能保证含unknown总人民币成本≤600元；仅现有池/账号、不购买充值/新服务、不改共享默认。B可在任务隔离配置内据实际provider时延调整单次时限，不能仅加总时间却留下逐条核验/恢复拒绝，也不能平均切碎物理等待。A本节已给连续必要真实运行授权，不逐次申请；同一业务链的P0—P3/实际P4合并完成，旧正式方案失败不被后续成功追改。

执行唯一[B2§7.7](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#77-当前任务卡复用已有成果连续交付三家可靠核心答案)：先清可确认无用产物，修实际磁盘接续与分组，复用上汽/同方成功全文源，浦发只续未成功范围，核心组随成随核随交付。到新增总额、服务/账号实际不可用、既有改动不可隔离或用户停止即保最后正文/具体限制结束，不自行扩预算、样本或S1。B提供原owner正式交付、版本/请求/核验与12/6源映射，A独立裁决，不用模型pass数作质量分数。生产not_authorized、规模false及S1/S2/S3未启动不变。

### 7.45 追加收口终态与剩余额度内的核心交付（2026-10-25）

A审核`0e2aa1df`、`45376f63`及交接§103，见[审核§104](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#104-a审核追加收口终态从条件扩写转向核心缺口交付)。三家原owner查询、正式导出及A新实例读取的profiles一致；上汽44/32/6、同方74/55/1、浦发86/64/11是视图呈现数，不是得分。三完整标志均false，A2当前不通过、可用1/4，未完成12/6及去重源审不报准确率。歌华有限通过及原B2首发/正式后继失败保持。

本轮有实质进展：同方订阅/按需付费、技术授权/软件开发及主要分部收入恢复，上汽有已核关联购销/投入，浦发金融服务、资金端、营业收入与利息净收入增加。但同方源清单未发现经营角色，供应链仍只有预收余额；浦发缺两项主要净收入金额，275—454页180页未读。浦发在128物理上限停止，并非总时间耗尽：本窗成功新回执为4读源、46成稿、51核验，另有1份非物理检查汇总。核心未齐前大量条件扩写/核验，与当前任务主次不符。A此前仅要求分组而未充分约束业务缺口优先，也须纠偏。

程序修复部分接受，仍有真实接续P1：实际核验回执通常`claims=[]`，没有本次请求目标；loader从响应推漏检，原直接测试却让响应回传了目标。条件覆盖仍汇总历史pass、未消除后置unclear。A内存调用真实loader可复现旧主张pass和旧覆盖仍被保留；这不是已发生全量业务误放的结论，也不以修复名义清空全部有效检查。

§7.44新增任务三窗已用**2119653账本＝1661727有效usage＋457926未知预留、180物理、28恢复**，费用unknown；监督时间合计9899.644687秒，未完整含准备/交付。原总限5400000/27000秒/208物理/40恢复不增加，最多余**3280347账本、28物理、12恢复、17100.355313秒**；时间还须扣实际额外准备/交付，恢复发送包含于28物理。原B2旧账6503151/404不转移、不清零。

执行[B2§7.8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#78-当前接续卡先补核心缺口再完成必要读源)：同一任务内先修实际磁盘回执/有效覆盖及核心业务选择，最小直接验证后连续交付；优先同方角色、上汽经营与口径，再补浦发主要净收入及未成功读源。B可在余额内重分配冻结窗口，不按已停的初始分公司配额再申请；没有新增正式次数/预算。未读不降级、无关正确成果保留，不重读成功全文、不追全部附注、不新增平台。到整任务任一总限或实际源/服务/账号不可用等边界交可靠结果及具体限制；不承诺28次足够全部通过，不自动扩预算/公司/S1。原有价≤600元部分、unknown例外、现有账号池及生产not_authorized/规模false不变。清理前置及交接收尾仍强制。

### 7.46 核心缺口交接裁决与角色交付（2026-10-25）

A审核`2007fcae`、`61cb6814`及§105，见[审核§106](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#106-a审核净收入已补角色失败是空载荷接续仍丢检查)。浦发非利息净收入534.81亿元、手续费及佣金净收入227.25亿元及其他非利息收益307.56亿元已进入已核正文，A独立原文确认；必要未读180→158页。上汽新增分产品收入，同方首gap新增研发投入，均不能替代未成的集团经营/服务角色。A2当前不通过、可用1/4，不报未经全审的12/6或准确率。

接续修复部分接受。A捕获当前实际请求封装，角色补源拿的是页码/阅读状态元数据，`source_pages`没有text，空返回不能归因模型读不懂。真实两代接续又因绑定仅指上一query、loader跳过carried汇总而丢掉原核验来源：同方首gap加载38条claim pass，continue仅带回1条新检查，最终query已核0。新按`余额`/金额正则/维度标签挑首组也非核心语义优先。后置否定不复活的底线保留，只修真实原文和合法检查链；不自动恢复缺凭据对象、不为程序丢链付费全量重核。

§7.44同一任务本段已用430990账本/22物理/4恢复，五入口监督1905.896036秒（含一次0外呼入口）；累计**2550643账本＝1905232有效usage＋645411未知预留、202物理、32恢复、11805.540723秒监督**。原总限不变，最多余**2849357账本、6物理、8恢复名额、15194.459277秒**；恢复发送包含在6物理，额外准备/导出继续扣。账本不是人民币，费用unknown不记0；任务有价部分≤600元及原unknown例外不变。

A显式执行[B2§7.9](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#79-当前任务卡用现存业务证据交付角色保住原核验链)，停止§7.8空补源/标签驱动实现，将剩余6物理改绑到修复后的同方、上汽角色交付。已有无候选读源和实际业务证据足够时直接真实成稿并核验，不以必须再抽到同名role条件作前置；证据不足才补源，有源解释不冒充直接披露。小型发送封装/两代磁盘直接证明后连续交业务结果，不新准备卡、预算或正式后继，不逐项请批。浦发可靠新金额保留，158页未读仍限用，本卡不分余量给重复旧核验/逐附注恢复。

同方、上汽交完整核心三视图及原12/6证据映射，由A按至少11/12、全部主要业务/变现/核心视图、6负例、去重已审≥98%及已知底线外放0独立裁决；不保证6物理足够两家通过，不以角色有一条就放行。任一整任务硬限、实际源/服务/账号不可用、既有改动无法隔离或用户停止即保可靠结果和精确缺项结束，不自动再扩预算/公司/S1。正式旧成绩、来源与生产权限不改。开发前清可确认无用产物，必要证据先持久；交接清本人垃圾并简记清理量/保留项。

### 7.47 角色交付接受，转最终核心验收（2026-10-25）

A审核`d56b5066`、`9fd20c42`及§107，见[审核§108](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#108-a审核角色业务交付接受转公司验收收口)。同方公共安全/数智产业/智慧能源当前服务与经营角色，上汽集团整车及零部件生产销售/金融服务角色，均有真实成稿、核验及A独立原文支持；query/export/新实例一致。两家呈现74/55/2、44/32/7及程序verified数均不是准确率。角色补写任务结束，不重复补源/扩写；浦发净收入与158页未读保持。

公司仍未完成验收：上汽`claim-principal-business`把母公司第203页整车收入57126986013.91元、成本54770228270.45元作为无主体限定的公司主营且verified，同句另一ID已隔离。须退出有关对象/依赖或形成正确限定，保独立集团核心。完整12/6及已审唯一对象统计尚未提交，同方现存已核采购/投入等也须在相连视图清楚呈现；A2当前不通过、可用1/4，不以模型pass或false标志代替业务裁决。

本段58189账本均有效usage、4物理、0恢复、548.766470秒；§7.44累计**2608832账本＝1963421有效usage＋645411未知预留、206物理、32恢复、12354.307193秒监督**。原总限不变，最多余**2791168账本、2物理、8恢复名额、14645.692807秒**；恢复包含于2物理，额外准备/导出须扣，有价任务≤600元/unknown例外不变。

执行[B2§7.10](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#710-当前任务卡交同方上汽最终核心验收包)：默认离线保有效检查/投影、撤歧义，直接交两家最终核心正文及12/6源映射，不新准备卡。A显式将余2物理改绑为两家按需补核心支持/覆盖的共用余额，各至多1次、含恢复；不得重生成角色/全文读源或为修丢链全量重核。B在原owner连续完成P0—P3和实际P4、必要直接证明、冻结及已授权发送，不逐项请批；无新预算/正式后继/样本。

A按原至少11/12且全部主要业务/变现/核心视图、6负例实查、已审去重≥98%及底线外放0分别审公司；可以先判已具条件的公司，不等待浦发全部完成，但4家均可用前不进S1。到原任务任一硬限、实际源/服务/账号不可用、既有改动不可隔离或用户停止就交可靠结果及具体缺项；不自动续同链补丁或扩大总额。正式首次/后继结果及生产边界不改，清理前置及收尾仍强制。

### 7.48 同方验收通过，上汽安全收尾与浦发最终核心窗口（2026-10-25）

A审核`1f23ab05`及§109，详见[审核§110](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#110-a审核同方可用上汽安全撤句后收口主线转浦发)。按原B2§3的12核心/6负例验收，不采用B对照表重命名后的条件。同方12/12（画像6/6、暴露3/3、供应链3/3）、6/6，62个已核claim ID按等义业务去重35组，核心/高风险17/17、补充18/18全查，合并35/35（100%已审准确率），补救后内容有限通过。上汽集团主要内容已齐，母公司两错句已退出；但`claim-products-services__2`将27—28页发展战略中的燃料电池投放/V2G探索作当前经营，仍verified。现稿11/12、5/6、已审31/32组（96.875%），暂限用，不能以底线错误为容忍遗漏。query/export/新实例profiles相同，源及结果hash核对通过，程序三个完整标志均未改。

歌华原有限通过保留，补救后可用**2/4**，原首发/正式后继失败不改，A2未通过。上汽默认离线安全撤句即可保正确核心，下次只复核差异；同方结束生成/全量重核。当前主开发是浦发：保已有三项净收入、真实服务/资金角色和有效检查，处理主要条件的证据定位/覆盖及第1—2、297—454共160页未成功读源。未读不能算未披露，也不要求逐行恢复所有附注明细；同类条件有限合组，核心随成随核随保存，不再让源清单扩写耗尽公司资源。

执行[B2§7.11](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#711-当前任务卡上汽安全收尾浦发交可验收核心)，按A/B流程v3连续完成卡内P0—P3/现实P4、必要直接证明、冻结、真实接续与交接，不逐项审批。依据用户“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的持续授权，A显式将§7.44同任务**物理总限208改为270**：已用206，本卡最多64物理，含原未用2及新增62；不改首发/正式后继次数。账本总限5400000、总绝对时间27000秒、恢复40、有价部分≤600元及unknown例外均不增加。原累计2608832账本＝1963421有效＋645411未知预留、206物理、32恢复保留，最多余2791168账本/64物理/8恢复；恢复发送包含于64物理，不能当额外免费请求。旧B2/歌华账均不迁移。

本卡实际额外时间≤10800秒且不越整任务27000秒，准备/等待/导出均扣；12354.307193秒是已知监督累计，额外本地时间须补核，14645.692807秒不称精确可用余额。现池/账号，不购买充值/新服务、不改共享默认；无价继续unknown，不保证含unknown人民币总成本≤600元。上汽默认0外呼、若核心实缺检查至多1物理，其余集中浦发，不为修程序丢链付费全量核验。

沿原owner最多两次共性局部迭代后连续交核心，不重读成功正文、不扩第5家公司、不重跑整本mock或造新平台。到本卡/整任务任一限、源/服务/账号不可用、既有改动不可隔离或用户停止即导出可靠部分及限制，仍未过由A裁决路线/适用边界，不自动加余额卡。原至少11/12、全部主要业务/变现/核心视图、6负例、已审去重≥98%和底线外放0不变；4家可用前不进S1。清理前置/收尾强制；首次失败、生产not_authorized、规模false不变。

### 7.49 上汽安全撤句验收通过，浦发沿在途窗口交卷（2026-10-25）

A审核`74e744d1`、`29578335`及其实际制品，见[审核§111](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#111-a审核上汽可用浦发沿当前窗口完成最后一家)。上汽新query SHA-256为`480e64fe08c98659fde3178488ef48146a8d889b6992fd23ce230685cc53c24d`，原final未改；query/export/新实例profiles一致。相对§110，只把`claim-products-services__2`退出可信并移出产品暴露；另一战略改写仍不可靠，44个仍已核claim ID的正文、证据与状态逐项未变，正确板块、当前新能源产销及集团角色均保留。错误条件的覆盖缺口未被旧pass消除。A复用上轮已完成原文审查并独立复读27—28页及变化，不重核所有旧对象。

上汽原C06/N04错误已隔离，原合同12/12（6/6、3/3、3/3）、6/6；现可靠对象去重31组，核心/高风险16/16、补充15/15，合并31/31（100%已审准确率）。§110原31/32和战略误放记录保留；本次少一组是错误退出可信范围，不是抹掉首发错误或把被隔离项算正确。三个程序完整标志仍false。上汽补救后内容有限通过，故首发观察4/4、补救可用**3/4**；歌华、同方原结论不动，A2仍未通过。

浦发首次§7.11接续因局部变量未初始化，在外呼前退出，258.167998秒/0物理/0账本，不是业务完成。修复后`b2-spdb-final-retry-20261025`已退出0，第297—454页成功读源，新增10份成功源回执及32条已定位条件，累计179条；主张仍109个唯一ID，没有新增已核正文。现有三视图呈现87/60/18，73个唯一ID被程序标已核，未据此评分。源条件已存在而成稿响应截断、同一逻辑请求恢复被拒后又反复选中，说明主阻塞在成稿调度与输出承载，不是继续全文读源或单纯加时间。query/export/新实例一致，query hash为`1a9a7affedafe993a21845d401345a4418478f159e68d9bb001665136523cebb`，已持久在`b2-spdb-unread-result`。

第1—2页状态仍未读，解析文本均为空；A直接渲染正式PDF确认第1页为年报封面、第2页为无业务正文的装饰页，不是缺失收费、收入或资金披露。本次显式裁决：保留其未读/无正文状态及审查依据，不伪称模型已读；这两页不再作为公司核心验收阻塞，不为此另开OCR/补读任务。第3—454页输入读源成功仍不等于语义全部覆盖。新增重要条件应按主营/产品服务、净收入与变现、资金投入和经营角色少数业务组合，与已有正确答案作语义对照；已答内容合法复用，只补真正缺项。

截至上述重试结束，本窗新增403809账本＝209917有效usage＋193892未知预留、18物理、5恢复、1473.088550秒监督；加0外呼失败后本窗已知监督1731.256549秒。§7.44同任务累计3012641账本＝2173338有效＋839303未知预留、224物理、37恢复、14085.563742秒监督，额外准备/等待/交付仍须另扣。进入成稿接续前最多余2387359账本、46物理、3恢复；这不是新发46次额度，后续实际用量继续扣。费用unknown，不称货币成本达标。

执行[B2§7.12](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md#712-接续任务卡浦发完成当前窗口并交验收)。B已在`b2-spdb-draft-20261025`用上述持久源启动成稿接续，A不另起竞争入口或热改其代码。仍是§7.11同一连续开发窗口，不新增预算/正式次数/第5家公司。原额外10800秒及整任务5400000账本/27000秒/270物理/40恢复继续累计，失败、准备、等待与导出都扣，初始化修复计入原共性局部迭代。新绑定的9000秒及8恢复不能解释为净剩余授权：恢复总额在成稿开始前仅余3，时间须从原整卡绝对截止扣算。B应沿现有监督/预算接点执行累计边界，不另建资源系统；A不把动态预留写成最终消耗。

沿A/B流程v3原owner连续完成P0—P3、必要现实P4、直接验证和已授权真实交付，达公司标准即停；卡/整任务任一限或实际源、服务、账号、既有改动隔离边界到达就交最后可靠版本与限制，由A裁决，不自动加轮。最终按原12/6、至少11/12且全部主要业务/变现/三视图成立、已审去重≥98%、已知底线外放0审浦发。4家可用前不进S1；生产not_authorized、规模false，清理前置与交接收尾继续有效。

### 7.50 浦发核心验收与S1连续开发授权（2026-10-25）

A对`64ff52d7`及b2-spdb-draft-result（../../openspec/changes/restore-company-profile-llm-led-generalization/b2-spdb-draft-result/query.json，仓库未收录）完成独立核源，见[审核§113](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#113-a审核浦发核心成立结束逐公司收口转入s1)。query SHA-256 `355eea5ac71ca509eb7add62d057333286a5404492d1120089df8d8ac420f8dd`，query/export/新读实例profiles相同，呈现106/73/21。主营、产品、净收入/变现、资金投入和经营角色均成立，原12条件12/12（画像6/6、暴露3/3、供应链3/3）、原6类核心负例6/6。旧资金条件未定位、104条major缺口及三个程序false不等同于缺少公司核心；封面/装饰页不挡核心的原裁决保留。

准确性核对93个程序已核唯一ID，归并63个业务对象组：核心/高风险38/38有源，补充24/25可确认，合并62/63（98.41%已审准确率，1组源冲突未计正确）；补充25组全查，不以重复改写增分母。第69页托管规模/收入增速11.45%/7.23%，第89页11.47%/7.22%；现`claim-products-services-1`未说明此歧义。这是须退出确定结论的次要冲突，不能用忠实摘录或达到98%豁免，也不需要整家公司重读或调用模型裁唯一值。第89页另一已核主张`claim-1`保规模20.21万亿元/托管费24.81亿元，原主要收入、资金与角色均不受影响。

**A2条件放行。** 按[B3/S1卡§1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#1-目标与启动条件)沿原owner离线撤回冲突句/覆盖、保独立正确对象和真实凭据，另存安全query/export/新实例一致后，浦发补救可用与总可用4/4生效；B登记确定差异，无需再次等待A或付费核整家公司。安全稿尚未落盘时计数仍3/4；原首发/正式后继失败不改，不能把本结论称未经修复4/4或程序完整性通过。若出现其他实质变化则按P1处理，不自行裁新事实。B2新增任务结束：3196338账本＝2337389有效＋858949未知预留、245物理、37恢复，费用unknown；余额不迁给S1，也不为耗完再发。

主线转为固定12家历史报告的同版真实LLM回归，S1目前0/12，S2/S3仍0/20、0/100。4家多轮研发已证明核心内容能产出，尚未证明首次自动可用率、正常公司语义收束、常规900秒/120000/16请求/10元目标、未见泛化及全市场经济性。S1须以有源语义归并主要清单及有效对象覆盖，验证核心齐全而补充有缺口能正常收束、同维度漏一项主业仍不完整；不把所有原始major逐条扩写，也不批量降级或手填true。程序/独立内容结论仍不一致记自动收束未过，不能只靠A事后数句子冒充自动交付。新浦发后段39物理/587506账本/3281.122305秒仅覆盖158页读源及成稿，原S1整阶段2880000账本/21600秒不能未经校准直接当新链全报告可行依据；该后段含历史失败/接续，也不能线性视为单家公司必需成本。

依据用户持续“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的授权，A为本卡S1显式单列下表研发硬限，替代§7原S1初始资源假设，旧结果不追改；费用unknown例外继续有效。额度用于真实业务和必要恢复，不要求花完，不通过增加次数追附注明细。

| S1范围 | 保守账本单位 | 含准备/等待/导出时间 | 物理请求（含恢复） | 恢复 |
| --- | ---: | ---: | ---: | ---: |
| 每家首发 | 1200000 | 7200秒 | 96 | 12 |
| 每家至多一次正式后继 | 400000 | 2400秒 | 32 | 4 |
| 每家公司累计 | 1600000 | 9600秒 | 128 | 16 |
| 12家累计 | 19200000 | 115200秒 | 1536 | 192 |

S1有可靠单价部分整卡≤600元；无可靠单价允许unknown，不保证含unknown人民币总价≤600元。仅现有池/账号、不购买充值/新服务，不修改共享默认。每逻辑至多一次恢复，失败及unknown预留不清；绝对deadline和所有物理尝试累计。B按实际12份源/载荷校准后冻结；扩大研发额度不代表常规性能/成本通过，二者分别报告。

按A/B流程v3一个连续开发窗口完成离线安全收尾、必要P0—P3/现实P4、直接验证、12家同版首发、至多两次共性迭代和每家至多一次最终后继。已有正确验证复用，不每公司返审、不新增准备审批点；源合同/范围权限冲突、预算不足或既有改动不可隔离才交裁决。达到12家即结论，最终同版12/12公司可用方可由A3判业务回归通过；首发/补救及常规效率未过如实分列。连续两家同一程序根因无三视图时暂停诊断，不能把同样失败烧完余10家；超限或两次共性修复仍不成立则交失败/支持范围，不加第13家或自动余额卡。S2仅可在A3后另做准备，真实S2/S3、生产、全市场质量声明及change归档仍未授权。开发前清无依赖历史垃圾，交接清本人产物，正式源、旧失败和并行改动保护。

### 7.51 安全稿条件成就，S1直接执行（2026-10-26）

A审核`32d68afd`，见[审核§115](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#115-a审核安全稿成立直接执行s1)。安全query SHA-256 `239da26f8fc579fb640d839c8c4f03858cbd0c7253a3d9f34a066949dee30bfb`，query/export/新读取实例profiles一致；只撤回冲突句`claim-products-services-1`及可信投影、增冲突说明，其他92个已核ID和原真实回执不变，原稿未改。因此§7.50的条件已经成就：浦发补救可用、总可用4/4，A2对进入S1的放行生效。原12/12核心、6/6负例、62/63已审分数及首次失败不追改；原三个false不手填true、不为改标志重跑浦发。

本轮新增真实调用0，S1仍0/12。新增`supplementary`检查及直接路径离线正反验证只证明补充缺口可保留、漏另一主业仍不完整，不算真实S1成绩。B按原[B3/S1卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md)自主完成固定12家正式源/风险条件冻结、同版真实首发及原限内统一补救，不另交准备卡等批、不载B2旧语义、不再追加四家收口。

§7.50的样本、质量、每家/整卡账本、时间、物理与恢复上限、有价部分≤600元及unknown例外全部不变。沿A/B流程v3连续完成，最多两次共性修复及每家一次最终后继；连续两家同程序根因空输出先定位，任一限到即交最后可靠结果，到12家即结论、不加第13家。开发前与交接清理继续适用，B2余25物理不用；S2真实运行、S3、生产和归档未授权。

### 7.52 S1未通过，改为两家公司执行策略验证（2026-10-27）

A审核`273f847c`/`fac11cdf`及24份回执，见[审核§118](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#118-a审核s1未通过先纠正公司执行策略)。原12家首发和唯一后继均完成非空交付，但自动核心收束0/12，原B3正式方案未通过并结束；余量/未用第二次修复不能追加第三次正式后继。原4家补救可用及原分数不改。S1完整独立准确率/召回/负例仍未评完，不能从程序false推断所有事实错误，也不能以非空计可用。

首发753物理/13,186,673账本/48,803.447119秒，后继318物理/4,485,186账本/17,633.425835秒；累计1,071物理/17,671,859账本/66,436.872954秒监督，含有效usage7,114,657、未知预留10,557,202，费用unknown。监督时间不等于A/B活跃工时或日历等待。共2,752页，成功读源1,018页，后继新增读源0；核心仍未齐。原恢复定义下首发144、后继98次额外物理发送；后继每家6—10次，超过原4次。`fac11cdf`排除跨源恢复是政策变化而非重复扣账修复，不认可据此宣称恢复额度合规；实际事件/旧账保留，后续计数恢复原义。

主要矛盾是每源片后反复写核导致跨章阅读与核心交付争资源、后继只扩写旧条件，以及高失败路由持续入选；不是单纯时间不够。另禁止仅凭已读维度有pass就把未知未读全部降为补充。A独立核浦发正式PDF物理71页的三项净收入构成，当前仍not_read；这不是可容忍附注遗漏。S1合同为12核心＋6类负例＋原风险条件，19/6只属歌华B1，不移植。

依据用户持续“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的授权，A显式批准[B3-D2§6](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#6-b3-d2先完成整家公司再决定回归方案)的新开发验证，非原正式成绩延长：仅600103与600000两份已知报告，先600103完整收束才启动同版600000。允许接续本S1实际成功源/候选和有效检查，补未成功范围，保版本兼容链；不引入B2答案或A Gold，不重写旧结果。原owner局部改阶段安排、实际打包/正常完成与恢复计数；本任务隔离冻结优先两条现有DeepSeek路由、Grok备用，不再循环高失败Gemini，不修改共享配置或购买服务。全部可读范围仍须成功独立读源，补充事实不要求逐条写核。

| 新开发范围 | 保守账本上限 | 含准备/等待/导出时间 | 物理请求（含恢复） | 恢复 |
| --- | ---: | ---: | ---: | ---: |
| 每家，至多一个真实开发入口 | 1,200,000 | 7,200秒 | 96 | 12 |
| 两家累计 | 2,400,000 | 14,400秒 | 192 | 24 |

新额单列，不从旧S1余额续用，也不冲销已超原定义的恢复。整卡有可靠单价部分≤100元，unknown例外继续，不保证含unknown货币总价≤100元；仅现有账号/路由、不购买充值，不改共享默认。每逻辑至多一次恢复，同逻辑第二次发送包括换源/repair均计恢复与物理，所有失败及未知预留照扣。该研发上限不证明常规900秒/120000/16请求/10元达标。

沿A/B流程v3一次连续开发窗口完成最多两次离线共性修复、直接验证、Review、冻结及上述真实验证，不逐函数/请求等待批准。先证明后段另有主业/主要收入不会被漏读后假完整、正常公司完成、草稿即时保存、否定与未读诚实、跨源恢复累计、query/export/新实例一致；不要求重跑整本mock或建通用平台。第一家公司未成立即停第二家，任一限/服务或账号不可用/既有改动不可隔离/用户停止即交可靠部分及限制，不热改代码拼成绩、不加第三入口或第三家。开发前清确认无依赖垃圾，保正式源、原失败/回执和并行改动，结束清本人无用产物。

两家新结果按原§4可用标准、12核心合同的至少11/12且全部主要业务/变现/三视图成立、实际适用负例全查、已审去重≥98%和底线外放0独立审。只有程序自动终态及独立核心内容都成立才算开发策略验证成功；不将2家折算原S1通过，不自动授权新的整组复验/S2/S3/生产/归档，后续由A按实际结果明确回归方案。

### 7.53 造纸核心接续与原开发资源重分配（2026-10-27）

A审核`03421309`、`73becd74`及§119实际回执，见[审核§120](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#120-a审核造纸有实质读源进展尚未完成公司核心)。造纸49/42/27条呈现、51个程序已核唯一ID，query/export一致；新实例读回未提供。成功读源102→212/220页，第124—131页仍未读，33项主要条件未核，故原开发入口未通过、银行正确停止。7次源发现先于成稿，阶段纠偏有实质进展；本次不是空答案，也不能以页数或模型pass宣称公司可用。原S1仍0/12，不补写准确率/召回或负例分数。

65物理/830054账本（664779有效＋165275未知）/3164.071138秒监督，12恢复已用。独立按请求ID核日志，有20次响应校验失败（11解析、6schema、3截断）；两条DeepSeek分别4/38、16/19，不应再同等优先。另复现补读成功仍被旧失败阻挡完成，以及最终不可靠投影与条件覆盖口径不一致；现有真实未读/未核不能靠修标志消除。主要矛盾是可靠返回、核心闭合和正常终态，不是单加时长或继续扩样。

依据用户持续“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的授权，A显式将§7.52尚未使用的任务资源重分配到[本卡§7](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#7-b3-d3复用已读成果交付一家完整核心)，**只授权600103一个新接续入口，银行不再自动启动，新增总额0**。替代原每家1200000/7200秒/96物理/12恢复及每家一个入口的未执行安排；累计仍≤2400000账本/14400秒/192物理/24恢复。§119照扣后最多余1569946账本、11235.928862秒、127物理、12恢复；尚未计入监督的准备/等待/导出须继续扣。单逻辑至多一次恢复、所有失败和unknown预留保留，有价部分整任务≤100元/unknown例外、现有账号不购买充值、不改共享配置均不变。

B沿原owner连续完成最多两次离线共性修复、实际JSON接续/正常与失败路径的直接验证、Review和冻结，然后自主执行，不逐项等待。优先`deepseek:deepseek-flash`、`scorpio:grok-4.7`备用，移出本任务`scorpio:deepseek-flash`；只续8页及必要续文，复用有效源/检查。按跨章业务组补主要收入构成和确认机制、主营/投入/角色，不逐条扩写全部33条件、不重读全年报。补读后已消解的故障保历史但不挡当前核心，未读/不可靠对象仍不能算覆盖；不新增平台或逐公司规则。

达到原核心至少11/12且全部主要业务/变现/三视图成立、程序两个完成标志正常推导、query/export/新实例一致即交A，A仍独立核核心/高风险、实际适用负例及补充唯一对象，已审≥98%及底线外放0不变。到任一累计限或服务/账号/源/既有改动隔离边界即保存可靠部分交失败与限制，不自动新入口/银行/全组复验/S2。旧结果、原分母和费用unknown不改；程序自动收束与常规效率分开评估。开发前清确认无依赖垃圾，保接续根和正式证据，交接清本人无用产物。

### 7.54 常规章节路线替代逐公司全文前提（2026-10-27）

用户明确：少量年报可全文读以归纳章节经验，后续大部分公司应只读关键章节，不能用个别报告完美代替全市场可运行性。A据此修订产品v8及[审核§121](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#121-a纠偏全文用于校准常规按章节交付)。§7.53/B3-D3尚未执行的“补齐全文后一家公司收口”安排由[B3-D4§8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#8-b3-d4章节选读交付可靠核心并验证资源)替代；不是再派同链局部补丁。原L0/L1补救4/4、S1自动可用0/12、D2结果、失败、费用与所有已冻结分母不改。本次新增真实调用0，不新增可用公司。

本地全页解析/章节索引与LLM正文阅读分开。用既有全文/大范围读源及独立审核归纳有限章节族、信息贡献和漏选原因，不再为总结经验重读全年报。常规路径为章节定位→所选核心正文无候选读源→跨章业务组成稿/及时保存→支持性及条件覆盖核验→缺项定向扩读。未选页保持真实not_read，但不因未选读本身否决核心；已知主要来源、必要续文或另一主业未读/未答仍不完整。标题异名、目录不全要有通用定位和扩读通路，不能硬编码公司页码或以LLM自己选中的条件缩独立验收分母。全文仅研发校准/抽查或有理由的复杂例外，例外不算常规吞吐达标。

本卡改为两份已知报告的**章节策略开发验证**：先600103，核心及程序正常收束成立后自主启动同版600000，各至多一个开发入口，不新增其他公司，不算原S1第三次正式后继。PDF/布局缓存可以复用，旧语义成果仅作章节经验和离线对照，两个验证入口不载入旧源条件/候选/核验当本次答案；实际只从所选正文重新生成并核验。原12核心至少11/12且全部主要业务/变现/三视图成立、实际适用负例、已审去重≥98%和底线外放0不变；A独立对照原源合同，选择遗漏如实计缺。两个完成标志须程序正常推导、query/export/新实例一致，不能靠改标志或将全部未知页改补充获得通过。

资源仍从§7.52原任务累计≤2400000账本/14400秒/192物理/24恢复中扣除，新增总额0；§119已扣后至多余1569946账本/11235.928862秒/127物理/12恢复，准备/等待/导出及任何后续已耗继续扣。A显式把§7.53的未用单家接续改绑为上述两个章节验证；每逻辑至多一次恢复、有价部分整任务≤100元/unknown例外、现池不购买充值、不改共享默认均不变，不从旧S1/B2借额。先核原D3是否已启动：在途不得热改冻结版本，其消耗/结果照存后再核本卡余量，不并行另发。

同一B连续窗口完成原owner局部实现、两项直接P1修复、最多两次离线共性修正、针对性验证/Review/冻结及条件满足后的两家实际验证，不逐函数/窗口请批。沿用本任务DeepSeek首选、Grok备用，排除高响应失败的scorpio DeepSeek，不改共享池。清理前置和交接收尾按项目AGENTS§2.3—2.4，保护校准来源、原失败和并行改动，不为新路线复制整套运行库。

同时报告质量与规模证据：各章节贡献、初选/扩读页数及占比、实际输入/输出量、首份/最终时延、调用/失败/恢复、有效usage与unknown。沿用常规900秒/120000账本/16物理/10元目标单列是否达到，研发硬限不是性能合格线；旧不完整研发结果不是公平的质量等价基准，不能仅以省页数宣布提效。若质量成立但请求/耗时仍高，只接受业务结果，不宣称规模可行。达核心目标立即交付；任一累计限、服务/账号/源异常、不可隔离既有改动、同根因无新依据反复失败或用户停止即保存部分与限制，不自动增加入口/全文重跑/全组复验/S2/S3/生产。两家公司结果交A后再决定正式S1重验和吞吐方案。

### 7.55 D4审核后核心业务收敛及一次银行新验证（2026-10-28）

本节为D5冻结合同；实际结果见审核§124，未执行安排已由§7.56替代，不叠加入口或额度。

A审核`4e52f1ea`/`2228f65b`/`50762fb7`及两家原PDF，见[审核§123](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#123-a审核章节路线有进展改为核心业务收敛而非条件穷举)。造纸30页/17物理/979.516796秒、两完成标志true，银行125页/96物理/4650.126749秒、两标志false。接受章节策略进展和工程终态，不报两家独立业务/常规效率通过。造纸C04漏营业收入总额，源清单自漏仍被判完成；银行原79次成功成稿/核验主要受机械条件尾桶驱动，托管源冲突又入已核。原12核心至少11项且全部主要业务/变现/三视图成立、适用负例、已审≥98%及底线外放0不改，不将一项漏项另变新一票否决。原S1自动可用0/12和原结果不追改。

当前唯一卡为[B3-D5§9](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#9-b3-d5核心业务收敛及同版银行验证)。B同一窗口沿原owner将源审/生成/核验改为主要业务驱动，修必要follow未读仍假完成、可信检查与当前覆盖不一致、补救消解旧失败及导航异常静默全文回退；保正文即时可查与独立有效检查。先从两家D4真实持久响应各做至多一个同版纠错接续，旧正文/源/检查允许兼容复用，变化对象重验，原快照不改。归并不能按预算/词表删除主业或用同维度冒充语义覆盖，不再全文重读。

原§7.52任务D2+D4累计已用2254844账本/178物理/20恢复/至少8793.714683秒监督。A将旧余额显式改绑上述两家纠错，新增旧任务总额0；另依据用户持续“同意执行，费用可以进一步上调，目标尽快完成”的授权，单列一个条件执行的银行新验证：

| 用途与入口 | 账本上限 | 含准备等待导出时间 | 物理请求（含失败/恢复） | 恢复 |
| --- | ---: | ---: | ---: | ---: |
| 两家D4同源纠错，各至多一接续，共用旧余额 | 至多145156 | 至多5606.285317秒，另扣旧未入账准备等 | 14 | 4 |
| 银行同版新章节验证，至多一个新入口 | 新增300000 | 新增1800秒 | 24 | 4 |

旧累计硬限仍2400000/14400秒/192物理/24恢复，新额独立分账，不从旧S1/B2借额；不挪新入口额度追加纠错、不重置失败unknown/恢复。新入口仅当两家纠错自检核心齐全、无已知底线错误、程序两完成标志和三种读回成立，且离线证明有大量补充条件也能收敛时自主执行，无需逐步返A。仅正式PDF/解析缓存，禁加载旧语义或A答案，重新选章读源；同一冻结版不热改，不称未见或正式S1第三次后继。若原余额不能完成，交部分和限制，不用新入口冒充接续。

仍用现池DeepSeek首选/Grok备用，不改共享默认、不购买充值；每逻辑最多两次物理发送，第二次无论换源/repair均计恢复。原有价部分整任务≤100元继续；新增有价部分≤30元，unknown例外延续，不保证含unknown货币总价。新增研发额度不是常规900秒/120000账本/16物理/10元门槛上调；质量、冷语义新运行资源与增量纠错成本分列。

B最多两次离线共性修正、直接回归/Review/冻结后连续执行，不另交纯准备卡。达到核心立即停；任一限、源/服务/账号异常、既有改动不能隔离、无法隔离底线错误、同根因无新依据重复或用户停止即交可靠部分。无自动第四入口、其他公司、新12家复验、S2/S3/生产/归档。保原首次/后继失败，按项目清理前置和收尾，仅留一套必要权威证据及明确依赖，不清正式源/并行内容。A独立核心与质量审核后再定正式S1回归和吞吐方案。

### 7.56 D5审核后重整为两家公司连续收口（2026-10-28）

本节D6方案已按§126交接，未收束；后续执行仅按§7.57，不叠加未用窗口。

A审核`0d7e37be`及D5持久交付，见[审核§125](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#125-a审核d5接续短路未解决改为连续业务交付)。两份query hash及profiles/export一致，造纸只新增第16页一次源发现，银行零模型调用并正确隔离托管冲突；两家仍false/false，未新增核心答案。不是本轮超时或资源用尽：源审要求续页在纠错分支被丢弃、隔离动作清空其他补写目标、停止判断传空主要条件；新总额词语判断仍代替语义覆盖。接受最后检查/冲突隔离等有效修复，不接受核心收敛已完成。8项直接测试通过不覆盖上述组合，原S1仍0/12，独立分数不追改。

当前唯一[B3-D6§10](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#10-b3-d6连续交付两家核心)交两家可靠完整核心，保D4/D5真实源、正文及有效检查，只补缺失业务和必要上下文；普通未选页不阻挡、不退全文。去掉词语/维度短路，用真实主要条件及有效对象覆盖决定继续/结束。A以本卡替代旧的“每家至多一次纠错＋两家成立后才做银行新验证”后续安排，银行接续不再等待造纸完成；原银行无旧语义验证暂停，其全部未用资源改配两家收口，不再让一次请求/入口结束切断业务。**新增授权总额0**，原D2至D5消耗照扣，不借其他任务余额。

| 资源 | 原开发额＋原未用银行新验证额的合并累计限 | D2至D5已用 | 本卡两家共享至多余量 |
| --- | ---: | ---: | ---: |
| 保守账本 | 2,700,000 | 2,268,914 | 431,086 |
| 含准备等待导出时间 | 16,200秒 | 至少9,150.782579秒监督 | 至多7,049.217421秒，另扣未入账准备等 |
| 物理请求（含失败/恢复） | 216 | 179 | 37 |
| 恢复 | 28 | 20 | 8 |

本卡每家公司最多两个新真实执行窗口，最多两次共性修正迭代，正常同版checkpoint接续不逐窗返A；真实后发现直接缺陷可在剩余迭代内离线修正、直接复验、冻结后改绑未用窗口，不热改或追改旧结果。启动前零物理校验失败保记录、扣时间，不占本卡真实发送窗口，不退还D5入口。先造纸再银行；共同缺陷先修，银行接续无需等造纸两个true作额外审批。达到核心即停；次数/任一总限、不可用源/服务/账号、底线错误无法隔离、既有改动无法隔离或无新依据同根因反复则交实际答案/限制，不自动第三窗或其他公司。

原12核心至少11项且全部主要业务/变现/三视图成立、适用负例、A独立已审≥98%及底线外放0不变，不把营业收入漏项升级为全行业强制金额门禁。程序两完成标志及三种读回须正常成立，次要遗漏明示；接续成本、独立质量和常规900秒/120000账本/16物理/10元各自核，不以低增量宣称新公司吞吐。有可靠单价部分原两额合计≤130元、已耗照扣，unknown例外延续；现池DeepSeek优先/Grok备用，不改共享、不购买充值，每逻辑至多一次恢复，失败/unknown不清。B沿A/B流程v3连续实现/验证/运行，一个入口交接并遵守清理前置及收尾。无旧语义新验证、正式S1重验与吞吐方案待A在内容成立后另定，S2/S3/生产/归档仍未授权。

### 7.57 D6审核后改为公司核心问题驱动（2026-10-28）

A审核`f4a05c3f`，见[审核§127](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#127-a审核d6有正文进展但核心任务单位与当前状态仍错误)。两家有新增正文，但造纸总额仍漏；银行90个存量major缺口中31个已被最终有效检查消解却仍阻挡，余59个机器缺口也含核验未携带已有相关对象的假缺失。造纸两条条件只因毛利率未写而unclear，不代表两项主业没答。局部修正接受，不接受核心完成；不是本轮再加时限即可解决。原S1自动可用0/12、L0/L1补救4/4及独立分母/分数保持。

当前唯一[B3-D7§11](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#11-b3-d7按公司核心问题收口不再扩写条件尾桶)明确替代D6细项扩写：在原owner恢复当前真实缺口、用相关有效交付对象核验覆盖，从无候选公司核心问题归并有源条件、拆清核心与补充属性，补真正缺失的答案并按少数跨章组保存/核验/正常结束。不从局部条件自漏缩独立分母、不以维度/词语/引文重叠代替语义、不为true批量降主要条件；不再全年报重读或逐尾项扩写。复用本家D6及兼容源/正文/有效检查链，改动对象真实重验，保所有原件和不利回执。

依据用户持续执行与费用可上调授权，A**显式结束D6原安排，以新策略每家至多一个新连续真实入口替代未用银行窗口**，两家共享原余额、新增授权总额0；不是旧余额自动第三窗，不退还原次数。不热改在途，同版冻结后先造纸再银行，银行无需等造纸两个true作审批。B连续完成本卡P0—P3、直接回归/Review/冻结及交付，不逐函数请批；必须从实际D6磁盘证明新策略而非只测fixture函数。原无旧语义银行验证仍暂停。

| 资源 | 原合并累计硬限 | D2至D6已用 | 本卡共享至多余量 |
| --- | ---: | ---: | ---: |
| 保守账本 | 2,700,000 | 2,547,356 | 152,644 |
| 含准备等待导出时间 | 16,200秒 | 至少10,488.598961秒监督 | 至多5,711.401039秒，另扣未入账准备等 |
| 物理请求（含失败/恢复） | 216 | 203 | 13 |
| 恢复 | 28 | 20 | 8 |

旧失败/unknown照扣，不借其他任务余额、不购买充值、不改共享池；DeepSeek优先/Grok备用，每逻辑至多一次恢复，第二次物理发送均计恢复；有价部分原合计≤130元及unknown例外保持，含unknown总价不能保证。常规900秒/120000账本/16物理/10元门槛不改，接续低增量不当新公司吞吐。

原12核心至少11项且全部主要业务/变现/三视图成立、适用负例、A独立已审≥98%与底线外放0不变。程序两个完成标志、正常终态、query/export/新实例一致须由当前有效状态得出，非核心毛利率/排名未齐不单独否决；另一主要业务、变现或必要源未解决仍限用。单项漏总额不升级全行业一票否决，当前造纸这项明确漏答须先补，不再追无关毛利率。达到核心即停；累计任一限/入口用尽、服务或源不可用、不可隔离既有改动/底线错误、同根因无新依据重复或用户停止即交真实答案/限制，不自动再加入口/额。

清理前置及交接收尾按项目AGENTS§2.3—2.4，保D6依赖及一套必要权威证据，不复制全量库、不删未知归属或并行内容。一个审核入口先交正文与真实缺项，再交检查/版本/资源/清理。两家内容成立后A另定无旧语义验证、正式12家回归和吞吐；S1不改分，其他10家、S2/S3、生产/归档未授权。

### 7.58 D7审核后恢复真实覆盖并连续补齐核心（2026-10-28）

A审核`3dfc83da`，见[审核§129](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#129-a审核d7补答有进展但错源与弱覆盖仍未解决)。银行新增集团营业收入正文接受；造纸仍未发送总额所在原文。新完成逻辑以同维度有主张隐藏未覆盖主要条件，同一银行checkpoint按原保守算法58项、新算法13项，45项没有新的语义检查就消失；造纸明确block的总额条件也被隐藏。58并非58项真实业务或成稿次数，13也不是可信剩余。两家未可靠收束，不改原S1自动可用0/12、L0/L1补救4/4、独立分母及评分。

当前唯一[B3-D8§12](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#12-b3-d8补齐真实核心不以维度代替覆盖)。A显式结束D7每维度取一条及每家单入口安排；恢复有对象的保守有效覆盖，核心找源不受旧claim引页限制，从无候选真实原文归并公司核心问题、拆清补充属性，以少数跨章组补答/核验/保存。复用本家D7及兼容源/正文/有效检查，保原件和不利回执，不重读全文、不按58条逐个生成、不批量降主要条件、不以同维度或ID匹配充当语义pass。

依据用户持续执行、费用可进一步上调且尽快完成的明确授权，A给同两家开发任务增加200000账本/1800秒/16物理/4恢复，与原剩余额合并，**不再让原余8次请求成为另一个无法完成两家闭环的切分前提**。每家公司至多两个新真实接续窗口、整卡至多两次共性修正；直接缺陷离线修复/复验后可冻结改绑未用窗口，不在途热改、不逐入口请批、不自动第三窗。不退还旧失败/unknown，不借别任务余额，不称新的S1正式后继。

| 资源 | 新累计硬限（原限＋本卡新增） | D2至D7已用 | 本卡共享至多余量 |
| --- | ---: | ---: | ---: |
| 保守账本 | 2,900,000（＋200,000） | 2,614,765 | 285,235 |
| 含准备等待导出时间 | 18,000秒（＋1,800） | 至少11,018.066644秒监督 | 至多6,981.933356秒，另扣未入账准备等 |
| 物理请求（含失败/恢复） | 232（＋16） | 208 | 24 |
| 恢复 | 32（＋4） | 20 | 12 |

现池DeepSeek优先/Grok备用，每逻辑至多两次物理、第二次均计恢复；不购买充值、不改共享配置。有价部分原合计≤130元及unknown例外保持，含unknown货币总价不保证。首个真实业务包连必要核验使用同一实际发送口径留额，避免读完却无法成稿。常规900秒/120000账本/16物理/10元目标不变；接续补救不当新公司吞吐达标。

原12核心至少11项且全部主要业务/变现/三视图成立、适用六类负例、A独立已审≥98%、底线外放0不变。普通补充属性可留缺项，另一主要业务或必要源未解仍false。达到核心即结束；任一累计限、窗口/修正用尽、源/账号/服务不可用、既有改动或底线错误无法隔离、同根因无新依据重复或用户停止，即交可靠正文和具体业务阻塞，不自动加额/入口。B先清已核无依赖垃圾、保接续源/正式证据及并行改动，交接后收尾；一个审核入口。两家内容成立后A再定无旧语义验证、正式12家回归及吞吐；其余10家、S2/S3、生产/归档未授权。

### 7.59 D8审核后同卡返修：先兑现已有核心答案（2026-10-29）

A审核`59b1a8f8`，见[§131](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#131-a审核d8主要阻塞是答案与覆盖队列脱节)。造纸总额2418990221.17元已核，旧混口径句仍不可靠；剩两项旧检查只因缺毛利率为unclear，行业/产品收入成本已有已核正文。银行58项中55项在接续加载时已有有效主张引用，但代码先以“已引用/金额已答”排除，故本轮只重写重核已存在的总额，没有兑现覆盖。引用不等于语义通过；不能自动给55项pass，也不应逐58条重写。资源未停发，不是本轮超时/额度不足。两家仍未可靠收束，S1原分不改。

当前执行[B3-D8-R§12.5](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#125-d8-r先核已有答案的核心覆盖再补真缺项当前执行)，沿原owner先将未解决核心与相关可靠正文/原文合包核覆盖，语义拆清补充属性，只补真缺项，保存后推进至正常终态；不得按维度降major或在机械首批后返回。原§7.58预算不增加；A显式替代原D8窗口/修正安排，银行未用第二窗改绑修复版、造纸授权一次替代接续，两家各一个连续入口，整卡最多再一次有新缺陷依据的失败后接续，合计最多三个新入口/两个冻结快照。旧三入口/失败/unknown照扣，不热改、不自动加窗；同卡P0—P3及必要返修无需逐函数审批。

| 资源 | 原累计硬限（不增） | D2至D8已用 | 本次共享至多余量 |
| --- | ---: | ---: | ---: |
| 保守账本 | 2,900,000 | 2,669,418 | 230,582 |
| 含准备等待导出时间 | 18,000秒 | 至少11,611.416527秒监督 | 至多6,388.583473秒，另扣未入账准备等 |
| 物理请求 | 232 | 214 | 18 |
| 恢复 | 32 | 20 | 12 |

D8三入口合计54653账本/6物理/0恢复/593.349884秒监督，均无账本拒绝。费用/路由沿§7.58：有价部分原合计≤130元、unknown例外且不保证含unknown货币总价；现池DeepSeek优先/Grok备用，每逻辑至多两物理，第二次计恢复，不充值或改共享配置。累计任一限/入口/快照用尽、同根因无新依据重复、源/权限不可用或既有改动无法隔离即保存停止；无需耗尽余额。质量、12核心至少11项且全部主业/变现/三视图、适用负例、A独立已审≥98%及底线外放0均不变。清理前置/收尾见执行卡；原正式0/12、常规900秒/120000/16/10元未过、无旧语义复验/其他十家/S2/S3/生产/归档未授权。

### 7.60 D8-R审核后银行核心交付闭环（2026-10-29）

A审核`3068a2cb`及§132，见[审核§133](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#133-a审核d8-r造纸研发收束银行转入真实缺答闭环)。造纸新两条检查实际绑定现有收入成本主张，毛利率明确后置；总额与主营分项不混，三视图/程序终态的本轮研发增量有限通过，不折算原S1成绩或全份独立准确率。银行已有答案覆盖大幅推进，但剩10个机器条件混有漏排的输出暴露、未转补答的unclear、补充属性和依赖冲突；不是10项新主业，也不是再给请求时间即可解决。§7.59三个入口已用完，停止条款有效，余额不自动授权第四入口。

当前仅执行[银行核心交付闭环§12.6](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#126-银行核心交付闭环当前执行)：复用本家有效成果，按真实业务补缺答并立即核验，核心与补充语义分开，不逐条扩写、不重读全文、不重核造纸。A依据用户持续“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”授权，显式另批准仅银行一个连续研发任务、最多两个新入口/两个冻结快照（初次及一次有新实现缺陷依据的接续），不热改、不改旧失败。不是旧卡自动续跑，不是S1正式第三次。为避免只够成稿、无额核验/恢复，新增150000保守账本；不新增物理/时间/累计恢复总限。本卡恢复另限4次。

| 资源 | 修订后累计硬限 | D2至D8-R已用 | 本卡至多可用 |
| --- | ---: | ---: | ---: |
| 保守账本 | 3,050,000（本次新增150000） | 2,842,497 | 207,503 |
| 含准备等待导出时间 | 18,000秒（不增） | 至少12,653.719741秒监督 | 至多5,346.280259秒，另扣未入账准备等 |
| 物理请求 | 232（不增） | 222 | 10 |
| 恢复 | 32（不增） | 20 | 本卡最多4，累计不能超32 |

新增账本是保守准入额度，不是实际token或费用预测，不要求耗尽。A用现有打包口径估算10条件引文合成29461预留，按贷款/服务拆两组为20085/19965，尚不含必要语义上下文扩展、真实生成对象核验和一次恢复；原57503余额不能据此保证完整闭环。B须按实际业务包和真实末端核验冻结，不能把该静态估算当可发送/已验收证明。费用有价部分原累计≤130元另增≤15元，即总≤145元；unknown例外继续，无法保证含unknown人民币总价。现池DeepSeek优先/Grok备用，每逻辑至多两物理、第二次计恢复，不购买充值或改共享配置。

按A/B流程v3在本卡连续完成P0—P3、直接回归/Review、冻结与真实交付；不为函数或窗口逐项请批。主要齐全即停；任一限、无新依据重复同包、源/权限不可用或既有改动无法隔离即交最后可靠版，不自动加轮或借别卡余额。质量、12核心至少11项且全部主要业务/变现/三视图、适用负例、A独立已审≥98%及底线外放0不降。原正式S1自动可用0/12、L0/L1补救4/4和历史分数不改，无旧语义验证/其他十家/S2/S3/生产/归档未授权。清理前置与交接收尾见当前卡。

### 7.61 D9审核后同卡末次接续（2026-10-29）

A审核`14b169dd`及§134，见[审核§135](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#135-a审核d9正文有进展主要阻塞仍是业务证据与交付对象错配)：银行新增信贷投向、跨境清算和无争议增速托管正文；本轮8物理全成功，无超时/恢复/载荷拒绝。实际绑定限8，原卡总限10，B停止合规；未完成主要不是时间不足。第63页投资/交易银行被错归科技金融；制造业已有跨页答案漏送，基金与交易条件同尾`sc-003`串用；金融市场条件原误页及非精确引文未定位风险不能忽略。基金战略口号及全量行业枚举不作为新增主业必答，已知错业务归属必须修。

当前[§12.6.1](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#1261-d9审核后同卡末次接续当前执行)是§7.60同一公司任务的末次接续，不是新增额度或第三入口。因已查实实现缺陷，A显式改绑尚未用的第二入口/第二快照；保D9原件、有效源/正文/真实检查。优先一个核心更正/真缺答包与一个合并核验包，跨页已有对象附核、口号后置，原owner正常保存和判断终态。不能为给true删除未解决的金融市场业务或不核更正句。无新真实首发/其他公司授权。

| 资源 | 原累计硬限（不增） | D2至D9已用 | 末次接续共享至多余量 |
| --- | ---: | ---: | ---: |
| 保守账本 | 3,050,000 | 2,900,981 | 149,019 |
| 含准备等待导出时间 | 18,000秒 | 至少13,118.068404秒监督 | 至多4,881.931596秒，另扣未入账准备等 |
| 物理请求 | 232 | 230 | 2 |
| 恢复 | 32；§7.60任务另限4 | 累计20；本任务0 | 仍至多4，实际受余2物理共同约束 |

D9本轮58484全部有效usage、unknown预留0，费用仍unknown；不能由有usage推导已知货币成本。原有价部分累计≤145元及unknown例外、DeepSeek优先/Grok备用、每逻辑至多两物理且第二次计恢复、不充值/改共享配置均不变。按实际首包与必要末端预留，60000字节等原硬限不变；发前无足够完整业务包则保护限用稿停止，不加请求、不清旧账。开发前清无依赖重复临时物、保一套必要缓存/证据及并行内容，交接收尾见卡。

按A/B流程v3同窗完成P0—P3、直接验证/Review/冻结及末次交付；不逐函数等待，不热改，不重复旧整链。核心齐全即停；任一限、无新依据重复、源/权限不可用或既有改动不能隔离即交可靠限用稿。第二入口后本条银行接续结束，无第三入口或余额自动续卡。下一业务阶段回无旧语义章节路径与常规900秒/120000/16/10元能力，可在本卡做直接离线验证及资源可行性；新真实首发和整组回归另定，不用接续低耗冒充新公司吞吐。12核心至少11项且全主业/变现/三视图、适用6负例、A独立已审≥98%及底线外放0不降；原正式成绩和未评估范围不改，S2/S3/生产/归档不授权。

### 7.62 章节核心整份交付与常规资源验证（2026-10-29）

A审核`bf8f5db3`/§136，见[审核§137](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#137-a审核d9b结束旧接续转向章节核心整份交付)。新增金融市场自营/代客与制造业投向两句有源成立，五条错归属及旧托管冲突句已隔离；仍未交出正确交易/投资银行服务正文，银行限用、程序标志false。两物理均成功，18034账本全有效usage、监督228.333007秒，无超时/恢复/载荷拒绝；不能归因为时限不足。D2至D9b累计2919015账本/232物理/20恢复/至少13346.401411秒监督。§7.60—7.61银行任务两个入口已用完并结束，账本余130985不是新运行授权，旧失败/unknown照保留。

下一步从旧条件尾桶接续转为**章节选读后整份核心摘要及合并核验**，执行[§13](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#13-章节核心整份交付与常规资源验证当前执行)。沿原owner改实际分组/源审和输出密度，不再按维度每六条反复写核；保持全部主要业务/收入和源先行覆盖，不用少输出改变独立召回分母。固定造纸600103、银行600000原正式2025年PDF及知识截止2026-09-17，允许解析/布局缓存；不载B2/S1/D4—D9b导航、源条件、答案或核验。它们是已知开发校准，不是未见样本或原S1第三次正式后继。

依据用户持续“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的授权，A显式批准本独立新方案的有界真实开发运行，**新增总额如下，不借旧余额**。每家首轮均按常规资源观察；一次后继只作补救，不能合并称首次达标。预算均含准备、解析、等待、失败/换源、核验、持久查询/导出；离线活跃开发和A审核时间另记，不藏进模型监督时间。

| 资源 | 每家新处理 | 每家累计（含至多一次后继） | 两家整卡硬限 |
| --- | ---: | ---: | ---: |
| 保守账本（有效usage结算，未知保留预留） | 120000 | 240000 | 480000 |
| 入口至最终导出绝对时间 | 900秒 | 1800秒 | 3600秒 |
| 物理请求，含失败/切换/repair | 16 | 32 | 64 |
| 恢复，同逻辑第二次发送均计 | 2 | 4 | 8 |
| 有单价部分费用 | ≤10元 | ≤20元 | ≤40元 |

这是上限而非必须花完或可用性预测。只用现池`deepseek:deepseek-flash`优先、`scorpio:grok-4.7`备用；任务隔离，不改共享池/充值。unknown例外继续，故不能保证含unknown货币成本≤10元或≤40元，常规货币效率在无价格时仍未评估。每逻辑至多两物理，第二次不论换源/attempt重置均计恢复；超时不清旧账或排除后续独立请求。原60000字节准入按真实发送口径重包，不截掉主业；静态全流程上界不等于实际usage，不新建全流程准入平台。

B在同一任务内完成实现、完整入口最小验证、直接Review/冻结、两家顺序新处理和必要有界补救，无需逐函数/窗口请批。首轮使用同版，首家未true不自动阻止另一行业校准；若已知共性入口故障则先修，不明知故障继续付费。整卡最多两次共性局部修正，正式后继各最多一次且同最终修复版，未发入口可显式按§13改绑；运行中不热改、不跨版拼首次成绩。质量仍是原独立合同、全部主要板块/变现/三视图、适用六负例、已审准确率≥98%及底线外放0，不追口号/排名。主要齐全即停，任一限、次数用尽、无新依据重复、源/权限不可用或既有改动不可隔离即保存停止，不开第三次；不满足则给出方案能力边界，不能另派同链尾项卡。

运行前/交接后清理无依赖历史临时库/导出/测试日志，核持久hash及活跃引用，保正式PDF、一份必要解析缓存、原失败及并行改动；具体见§13。两家常规路径成立后A才定原12家同版回归，不能由两家开发复验自动宣称S1通过；其余十家、S2/S3、生产/归档仍未授权。本节为原合同；C1结果及当前接续裁决见§7.63，不改旧成绩。

### 7.63 C1失败裁决与唯一银行后继改绑（2026-10-30）

A审核`31835411`/§138，见[审核§139](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#139-a审核c1停止预留补丁改为精简整链交付)。章节新方案两家已观察2/2，造纸首轮/后继及银行首轮三视图主张均0；核心交付0/2，质量未评，不是900秒/120000/16已通过。造纸两次为程序预留拒绝；银行前三次成功usage合计60828，成稿Grok首次150.370秒超时、unknown预留45359，随后换源在发前因剩13813小于所需45365被拒，累计106187。既非整窗900秒用尽，也非成稿超过60000字节。源发现输出声明4000而usage为22416、导航两请求25697及源条件/引文往返膨胀，说明实际输出和整链资源不匹配；不能据此断言LLM不会写答案或总额必然不够。

原两次共性修正已用完；A不自动续该限制内的第三修正。显式停止§13活动安排，发[§14精简整链交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#14-精简章节读写核链并交付银行核心当前执行)：允许一次综合离线纠偏/最终冻结，**仅改绑银行尚未使用的唯一后继**。这是对未用入口的版本/实现范围裁决，不新增付费次数、公司或累计额度；造纸不再外呼，旧银行接续不重开。B连续完成章节定位、紧凑独立源证据、少数跨章成稿/合并核验、输出参数/路由的任务局部对齐和直接验证，不能只交预算补丁。真实后继从银行正式PDF/解析缓存新处理，不加载C1或卡前语义；历史源响应仅作离线故障回放，不冒充新首发或原S1正式轮。

§7.62原每公司240000/1800秒/32物理/4恢复、有价≤20元及整卡480000/3600秒/64物理/8恢复、有价≤40元上限全部保留。C1整卡已用118097账本、5记账物理、报告恢复1、868.681068秒监督；有效72738、unknown预留45359、费用unknown。造纸两入口已用，银行首轮已用。仅剩的可执行入口仍单次最多120000/900秒/16物理/2恢复、有价≤10元；还须扣准备/等待/导出并受原公司及整卡总限约束，余额不能跨家或变成第三入口。后继按本次增量与含首轮累计分别报，不清旧账/unknown，不拼同版成绩。unknown例外和不充值不改；优先确定使用已有DeepSeek，允许本入口仅该路由，Grok若用仅任务内恢复备用，不改共享配置。每逻辑至多两物理，第二次均计恢复，真实usage含输出超声明部分照记。

真实前用实际输入及代表性有源响应在原入口替换外传输，核首个可交付核心包到持久化/正常终态及实际载荷；不建预测全链上界的门禁。该链已有确定故障则不发送；成立后B在同一窗口直接执行一次冻结后继，不另等准备卡。入口结束后无追加/第三入口/本家尾项续卡；不足则交可靠部分和具体能力边界。完整核心与质量要求不变，独立12核心至少11项且全主要业务/变现、适用6负例、已审≥98%、底线外放0；已知两家开发不证明未见泛化或数千家吞吐。造纸仅离线回归，其他十家、正式S1重测、S2/S3/生产/归档未授权。先清后做及交接清理、保护正式源/首次失败/既有和并行内容见§14。

### 7.64 银行后继结束：以实载闭环纠偏停止付费试错（2026-10-30）

A审核`0c6bc4bd`/§140，见[审核§141](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#141-a审核银行后继有草稿但末端未通停止付费试错)。银行三视图9/2/1、12条pending正文已保存，checks=0，两个完成标志false；接受草稿增量，不接受§14整体完成。核心收入总额及三项净收入金额在已读页32/71却漏出源条件/正文；页62对公业务片段不能单独证明集团主营完整，托管页69/89增速冲突仍须隔离。还原核验前状态后，重建12主张+2条件预留62,021，高于剩58,785；分组未按余额重包而阅读层整体拒绝，不是LLM核验失败或实际账本已耗尽。预留/字节不是实际token或费用。

§13—§14两家入口全部结束，原“不追加本家窗口”生效，不借原余额或改名复活。后继重包前0请求启动123.498928秒亦计：两启动合678.653085秒/61,215账本/3物理/0恢复；加C1原整卡后，共179,312账本/8物理/报告1恢复/1,547.334153秒监督，有效133,953、unknown预留45,359，费用unknown。银行公司累计167,402账本/7物理/1,338.792878秒；未精确统计的额外准备等仍须保真，余额不产生新授权。原首次失败、unknown预留、正式S1成绩不改，不能合并称常规效率通过。

当前仅[§15实载闭环纠偏](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#15-实载闭环纠偏停止付费试错当前执行)：B在原owner连续修核心源/摘要与真实Evidence去重、按实际目标/余额的核验拆包及任务输出约束，直接加载原12目标/真实3响应和消费轨迹验证持久读回、正常结束及主要漏项/冲突反例。不能再拿3页同一句fixture证明整家公司就绪，不建新预检/审核/预算平台。旧语义仅供隔离故障回放，替换传输不作真实核验。**本卡新增真实请求、付费入口及预算均0；禁止新真实attempt和两家公司重跑，其他十家/S1重测/S2/S3/生产/归档未授权。** A对一次完整工程交付及最短运行可行性裁决后，才决定是否批准新有界真实方案，不预授权银行尾项续卡。产品v8、全主要业务/变现/三视图、独立核心及负例、已审≥98%与底线0不降；清理前置/收尾、既有并行保护见卡。离线工程进展与实际业务成绩分列。

### 7.65 实载纠偏部分接受：合并修正与有界业务验证（2026-10-30）

A审核`70e1c686`/§142，见[审核§143](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#143-a审核实载拆包部分成立合并修正与有界业务验证)。余额参与核验打包、同引文不同主业保留等工程增量接受，新增实际模型请求0、业务成绩未变；不认定§15整体完成或真实就绪。A直接复验4 passed，并复现空白匹配清掉主体/单位/否定上下文、长引文含金额导致答案漏答不被发现两组P1。C1b离线节点仍是固定61215已用、无实际usage消费的测试provider，且另造含p89的source receipt；JSON同类型往返不是原owner查询/导出/新实例。不得以这些局部证明声称银行核验已通或全部目标已核。

显式结束§15，§13—§15旧入口及余额均不复活。当前唯一[§16核心交付验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#16-核心交付验证修正与真实运行合在一个窗口)：把直接修正、真实入口替换外传输证明、冻结和有界业务新处理合在同一B窗口，不再逐项准备/报批。源条件及引文不等于答案覆盖，保完整语境、动态余额重包、每个实际目标去向和持久三读；查漏/冲突由有源语义判断，不以银行固定词表/数字匹配代替。成立后B自主运行，未成立则不得外呼、一次交能力边界；这是新方案授权，不是对当前代码的就绪通过。

依据用户此前“同意执行，且费用可以进一步上调，目标是尽快完成开发任务”的持续授权，明确新增：**造纸160000账本/1200秒/16物理/2恢复；银行240000/1800秒/24物理/3恢复；整卡400000/3000秒/40物理/5恢复。** 有价部分每家≤20元、整卡≤40元，仅现有账号池、不购买充值；无单价允许费用unknown，含unknown总费用不保证≤40元。各家与整卡上限同时有效，失败unknown/超声明actual output/第二次物理恢复均照扣，准备/零请求失败启动/等待/导出计时，不换名重置。较简单样本额度较小、银行为必要补读和真实末端留空间；非保证够用，不改变常规900秒/120000/16目标或原成绩。

固定已知开发样本`600103.SH`、`600000.SH`正式PDF及解析缓存，来源身份沿原官方合同；新处理不加载任何旧导航/源条件/答案/检查，不用A答案或页码白名单。各至多一个冻结真实入口，无正式后继，入口内不热改。造纸核心、程序终态及三读成立且B对照原文无主要错漏后，同版直接银行，不需A再发第二张卡；否则停银行。已核核心成立即停止扩写，达到任一上限/新程序阻塞则保护最后正文一次交接，不追加本家尾项。全主要业务/变现及三视图、独立12核心至少11、适用6负例、已审≥98%、底线外放0不降。新方案尚未运行，不折算S1的0/12，不扩其他十家/S1重测/S2/S3/生产/归档。先清后做/收尾及自主范围见§16，A末端再定原12家回归方案。

### 7.66 §16同卡接续：修入口期限与重复计账，不增加方案（2026-10-30）

A审核`f5ad6a06`/§144，见[审核§145](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#145-a审核入口期限与账本接线仍未闭环)。空白限定/引文金额查漏及writer三读的4项直接复验通过；实际TaskService＋公共网关入口证明未完成。A零外呼反例：一次替换发送usage120，预算却增加2物理、4329消费，额外offline记录4209；真实模式不得重复补账。约120秒超时目前只证实业务绝对期限耗尽，不能判定LLM慢/时间不足；需确切命令、阶段/阻塞栈及入口/逻辑/物理期限关系，再局部修接点或owner。

当前仅[§16.5连续接续](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#165-入口期限与单一账本接续当前执行)：B在原owner连续修账本、入口、必要任务绑定并完成实际gateway的usage/三读/正常终态及后包失败证明，不新建平台，不逐项等待A。成立后直接冻结并执行原§16未用两家入口，先造纸成立再银行。**新增真实调用/额度/入口均0，沿§7.65逐家及累计硬限、费用unknown、质量与停止条件；不另批准新方案。** 两次未冻结离线测试不算正式公司入口，人工/测试时间另列；正式启动后所有准备/零请求失败/等待/导出连续计时，不能换名归零。核绑定的1200/1800秒、2/3恢复和新attempt与本卡一致，不借历史授权绕行。

本轮无新增可用业务；S1自动可用0/12、原首次/后继、C1失败及L0/L1补救4/4不改。未就绪不得真实外呼；就绪后无需再请批。原两家开发结果不折算S1，不放其他十家/S1重测/S2/S3/生产/归档；常规效率和独立源质量待真实结果分别验。清理前置/收尾和自主范围见§16.5，既有/并行改动保护。

### 7.67 §16章节交付接续：不以旧全文夹具阻挡，不取消必要未读（2026-10-30）

A审核`d6ebd018`/§146，见[审核§147](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#147-a审核单一账本成立纠正旧全文夹具阻挡章节交付)。A定向5 passed：一次gateway usage不补offline账、§16绑定边界、准入等待耗尽业务期限、章节选读及必要续页未读仍阻塞。单一记账与替换传输入口/持久读取增量接受；120秒含本地准备与准入，不是一次模型等待。新增真实模型0、真实业务无新增。旧D2加载600037.SH的208页全文绑定、chapter_select=false，并要求成稿早于最后导航；该失败不能推出当前章节造纸必然同因失败。A纠正前置：不要求修好旧全文夹具，也不批准已核首包后将已选必要未读降级。

当前仅[§16.6章节交付接续](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#166-对齐章节入口直接兑现原授权当前执行)，仍属原§16连续任务，不另立方案。用当前章节绑定/正式解析输入在原TaskService＋gateway替换外传输核所选多片及续页→成稿pending→非空支持性/有对象覆盖→正常终态及三读；有效C1b/单一记账/失败保留回执复用。允许将旧边读边成稿断言依v8显式改为章节阅读顺序，非空、完整性、主要覆盖与失败保留不删弱。只在当前路径确实阻塞时，按剩余账本/未完成实际载荷修局部预留/重包；不清unknown、不低估末端、不降主要来源、不扩修历史全文。证明成立后B自主冻结并直接造纸，成立才同版银行，不再交纯准备卡等待A。

**新增预算/真实入口/正式后继均0。** 原§7.65未用上限逐家及累计继续有效：造纸160000/1200秒/16物理/2恢复，银行240000/1800秒/24物理/3恢复，整卡400000/3000秒/40物理/5恢复；有价≤20/20/40元及unknown限制不改。真实入口准备/零请求失败/等待/导出连续计时，各至多一个冻结入口、内不热改、无正式后继。首家失败停银行，任一上限/新程序阻塞保护最后稿；主要已核齐全即停，不花余额补细节。清理前置/收尾、v3自主范围及质量底线见卡。S1自动可用0/12、历史首次/后继及L0/L1补救4/4不改，开发结果不折算S1；其他十家/S1重测/S2/S3/生产/归档未授权，常规900秒/120000/16仍独立实测。

### 7.68 章节核心业务验收与显式兼容接续（2026-10-31）

A审核`e0733e88`/§148，见[审核§149](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#149-a审核章节路线已有真实产出主要阻塞转为业务充分性与核验输入膨胀)。§16两家公司新处理真实结束，均有三视图且query/export的profiles相等；造纸5/6/3、去重8条、读10页、程序true，银行13/9/4、去重17条中12可信、读14页、程序false。造纸p85总额241,899.02万元有明确主体/期间，与p16元值舍入相符，接受为总额答案，不因不是利润表原行而重写。但成本/集中度替代不了经营角色，程序true不通过A核心验收。银行p71已读集团收入及三项净收入金额却只答占比；四条待核被无关冲突页撑到单目标约88.8–99.6KB，不是总时间/总账耗尽。真实冲突继续隔离，合法换算与伪作逐字引文区分；必要核验不能靠取消冲突或提高限额完成。

本次S16实际：造纸143938账本（95679有效/48259unknown）、596.841696秒、6物理/1恢复；银行140180（120034/20146）、1067.481801秒、7物理/1恢复。合计284118（215713/68405）、1664.323497秒、13物理/2恢复，费用unknown。两家均未同时满足常规900秒/120000/16目标；12核心/6负例及全量准确率未完成独立计分，不能以8/17条或局部测试当业务分数。

原§16入口结束、无自动后继；A本次**显式**将其未用累计115882账本/1335.676503秒/27物理/3恢复中的以下部分改绑为[§17](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#17-章节核心业务验收保已有答案修共同阻塞后一次交两家)兼容修复性接续，不增加400000/3000秒/40物理/5恢复原总额，不追改原逐家结果或借其他旧卡余额：

| 新兼容任务 | 账本 | 累计监督秒 | 物理 | 恢复 |
| --- | ---: | ---: | ---: | ---: |
| 造纸S16接续 | 35000 | 400 | 6 | 1 |
| 银行S16接续 | 80000 | 900 | 14 | 2 |
| §17合计 | 115000 | 1300 | 20 | 3 |

这是本次新冻结的接续子额，不冒称造纸仍在原单公司160000之内；原S16与本卡合计≤399118账本/2964.323497秒/33物理/5恢复，准备/零请求失败/等待/导出连续扣。旧有价逐家≤20元、总≤40元先扣实际有价消费后适用，unknown照扣但不保证人民币总费用；仅现有账号、不充值/探针。每个公司业务任务至多两个同版技术工作窗，共用该公司及整卡累计限，不新增第三窗/热改；先离线共同修正与实载持久接续证明后冻结，造纸核心/B源自查及三读成立再同版银行，失败不烧第二家。语义复用只限本家S16真实成功源/草稿/仍有效检查，变更句重新核验，主要缺口才扩读；不是新报告/正式S1后继或常规吞吐成绩。新增无旧语义新处理、其他十家/12家重测、S2/S3/生产/归档均0授权。

卡内连续P0—P3、最多两次共性修正、直接验证/Review/冻结及有界业务接续，不逐项等A或单交准备卡。保主要业务/变现、实质三视图、12核心至少11、适用6负例、已审≥98%和底线可靠外放0；已解决等价总额/补充不挡核心，真正缺角色/主业仍false。先清无依赖重复产物，保护S16接续输入/正式源/原结果/既有并行内容，收尾持久最小证据后清临时库。成功后A独立核业务再定同版新处理回归，失败作路线/适用边界裁决，不自动续同链尾项卡。

### 7.69 停止付费尾项接续，重整章节缺口闭环（2026-10-31）

A审核`d82fc744`/§150，见[审核§151](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#151-a审核停止付费尾项接续重整章节缺口闭环)。§17造纸两窗合计183.165秒/1物理/7741有效账本/0恢复，保原8条、无新角色答案；银行未启动。S16加§17合计291859账本/约1847.49秒/14物理/2恢复，费用unknown。两窗query/export的profiles相等不等于核心成立，新增公司可用0；原S16结果和常规效率未过不改。

主要矛盾是缺口未可靠驱动新正文与答案，且程序仍用标签/词语代语义覆盖。A独立反例：同一集中度由“前五名客户”改“前五大客户”，或仅合同负债余额，角色缺口会消失；直销营业收入亦被总额快捷判断接受。当前实际8条未因此改判错误；这是可复现的完成判断缺陷，不是LLM能力或时间不足的证据。A同时纠正先造纸成立才允许银行工程验证的串行前置，不再让一处定位失败卡住另一条独立验证。

**§16/§17付费兼容接续结束。** 未用107259账本/约1117秒/19物理不是新入口授权；不启动银行旧绑定、不发造纸第三窗、不新建真实binding，不借任何旧卡余额。当前[§18](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#18-章节缺口闭环重整停止17真实接续)仅一次连续工程窗口：原owner删除语义捷径，打通缺口→定位/必要补读→pending答案→有对象最新核验→正常终态/持久三读。用真实失败磁盘状态和实际剩余额度口径，只替换外部传输，不以小型helper或人工预塞正确选页交卷；银行工程验证独立进行。至多两次共性修正，仍不通即停止该兼容实现继续修补，提交最小失败及现有链内替代/收窄建议，不自动第三轮。

新增真实模型调用/预算均0；离线成功只证明工程，不宣称新公司成绩、真实语义通过或常规900秒/120000/16达标。A末端核实后另裁是否批准新有界真实方案，本卡无条件外呼放行0。先清无依赖重复临时物、护正式源/失败与接续输入/既有并行改动，收尾保一套必要证据。全主要业务/变现、实质三视图、12核心至少11、适用6负例、已审≥98%及底线0不降；原S1 0/12、其余十家/S1重测/S2/S3/生产/规模声明及归档未授权。

### 7.70 停止旧余额兼容，改回公司核心交付（2026-10-31）

A审核`d6b99292`/§152，见[审核§153](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#153-a审核18局部接受停止旧余额兼容改回公司核心交付)。§18受控传输读到p11、保原8条，未发成稿/核验、未增可靠答案，真实调用0；网关120与直接链25281的离线已用口径不一致，四页单目标成稿也确实超过报告所称27139余额，故不接受“只差额度授权”的归因。角色语义捷径修正有限接受，期间总额无对象pass仍能抑制补答，不能认定两类判断全部修完。A复验4 passed，另零外呼反例成立；不是新增质量评分。S16加§17真实累计291859账本/约1847.49秒/14物理/2恢复不变，§18受控120不混入真实账。

**结束§18及旧余额兼容交付路线，不追加第三次修补或恢复旧live绑定。** 当前[§19](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#19-公司核心包替代旧余额兼容方案)在同一owner回到章节新处理，只复用正式PDF/解析；旧响应/身份/语义仅作隔离回归。输入按业务必要上下文而非全部引页整包重发；同一网关账本只计一次、总额和角色都须最新有效对象覆盖。一次连续窗口包含必要P0—P3/最多两次共性修正、真实入口替换传输的整份核心成功/失败持久证明；不交逐函数准备卡，不建平台。独立开发模拟上限120000/900秒/16物理取代旧27259成功门槛，模拟不产生业务成绩。

**2026-10-31用户明确回复“批准该有界验证”，该授权现已执行结束，结果见§7.71。** 原授权仅造纸1次冻结新处理：120000保守账本/900监督秒/16物理（含恢复）/2次恢复，有价≤20元、unknown保留；现有账号和任务隔离DeepSeek优先/Grok备用，不改共享池、不付费探针。离线整份闭环成立后B同卡直接冻结执行，无需再次请批；不成立不外呼。真实后无后继、热改或第二窗，任何限到即交最后答案；不是原S1第三后继，不启动银行/其余十家/S1重测/S2/S3/生产。质量及12核心/6负例/≥98%/底线0不降，常规效率与独立质量分别核实。清理前置/收尾及14份既有修改、9项未跟踪保护见卡，不删除尚有复现用途的源和失败证据。

### 7.71 真实源到核心答案的交付验证（2026-10-31）

A审核`3f0446a2`/§154，详见[审核§155](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#155-a审核19源已读但零答案修正路由与首包失败策略)。§19单造纸新处理已用1/1：340.531919监督秒、4物理、89198账本（有效40513/unknown48685）、0次实际恢复，费用unknown；6页正文产生14条源条件，三视图主张0、核验0、两完成标志false。原query/export profiles一致不等于业务可用；12核心/6负例/准确率未评估，旧公司数/成绩不改。900秒未耗尽，不能归因为单纯时间不足。

两项直接阻塞：冻结绑定将DeepSeek/Grok赋5:1轮询而非真正备用，第四笔无失败就主动选Grok；以及真实首个成稿48685预留，一次超时unknown后余30802，无法再发48691原包，更未计核验。正常离线仅6短条件/18580成稿预留/全成功，不能证明真实14长条件及失败恢复。账本保守拒绝正确，不清unknown、不提高硬限制造成功；A上轮就绪判断亦不足。权威记账/最新有效对象覆盖的已证工程范围接受，独立3项复验通过，真实新答案仍0。

**§19授权结束；不借余30802/旧时间或次数。** 当前[§20](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#20-真实源到核心答案修正首包失败策略)工程连续推进：显式兼容复用本次两笔正文源回执/14条件及输入链，不加载S16等旧答案，不重复导航或已成功读源；已有任务隔离单DeepSeek、少数跨章业务包、pending即时保存、有效核验和三读。用真实长输入及一次成稿unknown直接回放到非空业务结果，不再只交helper或无失败小包；至多两次共性修正，不建平台、不逐函数等待，补充明细后置。

**2026-10-31用户明确回复“批准这一次成稿核验验证”，该一次授权现已执行结束，结果见§7.72。** 原仅1次造纸成稿/核验：新增120000保守账本/900监督秒/16物理（含失败与恢复）/2次整卡恢复/单逻辑最多2物理，有价≤20元、unknown保留；现有账号、任务局部仅`deepseek:deepseek-flash`，不改共享池/配置、不充值/探针。工程成立后B同卡冻结执行一次，无需再请批；无后继、热改、重绑或第二真实窗。旧89198/4/340.531919及unknown永久分列，兼容成稿不称新报告首发或常规吞吐达标。原两轮累计账本上限209198/物理20/监督1240.531919秒不据余额继续执行。直接确认依据见审核§155.5，不挪用§19的旧批准。

保全部主要业务、三视图、12核心至少11、适用6负例、已审≥98%及底线可靠外放0；核心未解仍false，先由A独立审真实正文再定无旧语义泛化验证。银行/其他十家/原12家重测/S2/S3/生产/规模/归档0授权。开发前清无依赖历史临时物，保护§19源及失败，先将必要最小回执持久化到change后清重复库；14份既有修改/9项未跟踪及并行内容不纳入。

### 7.72 保住已有答案，一次核心收口（2026-10-31）

**本节一次真实授权已执行结束，结果及当前裁决见§7.73；余56119及时间/次数不授权新窗。以下保留原合同。**

A审核`824c4bd6`/§156，见[审核§157](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#157-a审核20已交部分可靠正文合并收口投入总额与角色覆盖)：§20三视图8/7/1条、去重12主张中6条已核/6条第三组待核，15条检查保留，三读profiles相等。前两组没有丢核验；已有主营/产品/收入构成及经营角色正文，投入核验schema失败仍不可信，程序false、核心未过。已读p16总额未答且被表头百分号误排，角色原生有对象pass却未闭合固定core-question，属于直接链收口缺陷，不是加时或扩读能解决。A定向4 passed及实际磁盘/原文反例，未代B修代码、未发模型调用；独立12核心/6负例/准确率完整计分未完。

§20实际376.750238秒/6物理/74966有效账本/0未知预留/0恢复，费用unknown；旧一次授权结束，余45034/未用时间次数不续窗。§19+§20累计164164账本（有效115479/unknown48685）/10物理/717.282157秒；不称常规120000/900秒/16达标，原失败及S1成绩保留。

当前唯一[§21](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#21-保住已核答案一次收口投入总额与角色覆盖)：原owner复用§19真实正文源及§20草稿/有效检查，合并投入核验协议与有界恢复、已读总额查漏、已有角色的实质覆盖及正常终态。只补真缺答、不再生成前两组/重复源清单，不按条件名或维度自动给pass/降major；正常与失败持久三读、主要未答仍false必须由实际磁盘入口直接证明。B同卡连续P0—P3/至多两次共性修正/必要Review与清理，不逐函数返A；排名/地区/同比后置，不建平台。

**用户本轮明确回复“批准这一次核心收口验证”。** 离线成立后B直接冻结并执行仅1次造纸兼容收口：新增≤80000保守账本/900监督秒/8物理（含失败与恢复）/2整卡恢复/单逻辑最多2物理；现有单DeepSeek、不改共享池/配置，有价≤20元、unknown照扣，不保证含unknown人民币总额。无购买充值/探针、不重读已成功章节、不启动银行，无热改/后继/第二窗/重绑，不借旧余额。三轮合计至多244164账本/18物理/1617.282157秒，纯开发累计非新公司效率。工程不成立不外呼；核心可靠齐全即停，硬限/同因再失败/实际不可用即保护最后稿一次交边界，不自动再补尾项。

保全部主要业务/变现、实质三视图、12核心至少11、适用6负例、已审≥98%及底线可靠外放0。先清无依赖临时物，持久化一套最小必要真源/检查/失败/三读再清重复运行库；正式源/原失败及14份既有修改/9未跟踪保护。A末端独立审核后再定无旧语义新处理/12家回归；L0/L1补救4/4、S1 0/12不变，其他十家/S1重测/S2/S3/生产/规模/归档均未授权。

### 7.73 可靠核心交付与一次最小验证（2026-10-31）

**一次真实授权已结束，撤错及总额结果见审核§161/下节§7.74；余34261账本/2物理不授权新窗。以下保留原合同。**

A审核`278776b2`/§158，见[审核§159](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#159-a审核21有新增正文但可靠核心未过)：§21三视图9/9/4、13唯一主张，其中12条程序已核、总额1条待核；原6条与两条投入保住，三读profiles相等。但本次实际晋升第三组6条，不仅是2投入，其中“性纸袋纸”是p9/10截断“伸性纸袋纸”，须整句安全退出可信。总额`2,418,990,221.17`没带单位/本期表头进入真实证据；HEAD拼接的单位＋金额又非连续原文，不能以离线true追认原核验。A另实证角色同尾跨完整ID串用、相关后置否定绕过，以及同目标两个不同覆盖pass归并任取末条的风险。完整独立12核心/6负例/准确率未计分，可靠核心未过。

本窗170.172184监督秒、3物理、23881有效账本、unknown预留0、恢复0，全DeepSeek，费用unknown；第三笔HTTP成功但领域重复目标拒绝，非时间/总限不足。§19—§21累计188045账本（有效139360/unknown48685）/13物理/887.454341秒。旧失败及账本不改，兼容开发不称新公司常规效率。旧一次授权结束，余额不迁移。

当前唯一[§22](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#22-可靠核心交付修正证据语境与核验闭合)：保独立正确正文及真实检查，先离线撤错句，再以真实表头/列头上下文补正总额；完整条件身份/当前对象/最新有效覆盖与安全归并同卡闭合。沿原TaskService/公共网关/唯一writer，从S21磁盘状态证明非空核验、正常核心终态、主要漏答/后置否定等直接反例及三读。B按v3自主连续P0—P3、至多两次共性修正/必要Review和清理，不拆逐项等批；排名/地区/同比后置，不建平台。离线不成立不外呼。

**用户明确回复“批准这一次最小核心收口”。** 新增仅造纸1次兼容入口：≤40000保守账本、≤600监督秒、≤4物理（含失败与恢复）、整卡≤1恢复、单逻辑最多2物理；仅现有DeepSeek，有价≤10元，unknown照记且不保证含unknown总价。工程成立后B同卡冻结执行，无需再请批；无热改/后继/第二窗/重绑/旧余额，不重读成功章节、不启动银行，不改共享配置、不充值/新增账号/探针。四轮合计最多228045账本/17物理/1487.454341秒，纯开发累计不算常规效率。

核心可靠齐全即停，硬限/同因再失败/实际不可用/用户停止/既有改动不可隔离即保最后稿一次交接；仍失败不自动再开局部续窗，由A裁决路线/支持边界。全部主要业务、实质三视图、12核心至少11、适用6负例、已审≥98%及底线外放0不降。先持久一套必要源/请求/有效检查/原失败/hash/三读再清无依赖重复运行库，保护正式PDF/解析和既有/并行改动。S1仍0/12、L0/L1补救4/4不改；成功后仍由A独立核源，再定无旧语义新处理/12家回归，其他公司/S2/S3/生产/规模/归档未授权。

### 7.74 终态一致与两家章节新处理验证（2026-11-01）

**造纸已执行结束且核心未齐，银行按条件停止；结果见审核§163/下节§7.75。造纸余32067账本/11物理及银行未用额度不自动授权续窗或迁到修后版本。以下保留原合同。**

A审核`fdfd9576`/§160，见[审核§161](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#161-a审核总额修正接受转入章节新处理验证)：截词产品句与旧无单位总额均保持不可信；新总额2,418,990,221.17元（人民币）按p16连续单位/币种、本期列和金额行实际核验通过，既有正确产品、投入、角色保留。三读profiles相等，呈现10/9/4、14不同主张中12程序已核、2撤回。原12核心/适用6负例及≥98%独立计分未完成，不能用主张数量代成绩。整体完成全true但供应链`extraction_failed`，4条已核也不能自动补维度pass；须按当前有效语义覆盖一致投影，不追改原件或删历史制造完整。

§22实际2物理/5739有效账本/0unknown预留/0恢复，全DeepSeek，费用unknown。supervisor为133.819875秒；B约137.9秒保原估计、累计用supervisor。§19—§22同源兼容开发累计193784账本（有效145099/unknown48685）、15物理、1021.274216监督秒，不是新公司常规效率。旧一次授权结束，不续旧余额或总额微卡。

当前唯一[§23](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#23-终态一致与两家章节新处理验证)：先0外呼修本地终态并复用有效直接回归；再以实际章节新处理入口、完整业务输入和动态账本，仅替换外传输，证明整份核心正常成功/非空核验/持久三读以及主要漏答仍限用。B按A/B v3同卡自主P0—P3、至多两次共性修正/必要Review/清理，不逐函数等批，不建平台。正常新处理不加载旧导航/条件/答案/检查/语义缓存，仅正式PDF/本地解析；旧源与答案只作隔离回放及A独立对照，不称未见成绩。

**用户明确回复“批准这两家有界新处理”。** 工程成立后B同卡冻结同一代码/提示词/任务配置及正式源，依次做造纸600103.SH、银行600000.SH各仅一次：每家≤120000保守账本/900监督秒（含准备/等待/导出）/16物理含失败恢复/2恢复/单逻辑最多2物理，有价≤10元；整卡≤240000/1800秒/32物理/4恢复，有价≤20元。仅现有`deepseek:deepseek-flash`，unknown照扣且不保证含unknown总价，不改共享池/配置，不充值/新增账号/探针。第一家核心正文、程序终态、三读及原文自检不成立即停银行，不等A中途重审；无热改/后继/第二窗/改名重绑，不挪跨家或旧窗余额。离线不成立不外呼，任一硬限/同因再失败/实际不可用/用户停止/既有改动不可隔离即保最后稿一次交支持边界，不自动追加同类付费收口。

全部主要业务与变现、实质三视图、12核心至少11、适用6类负例、已审≥98%、底线错误可信外放0不变；原S1附加风险不删、不因模型未提而缩分母。排名、地区、非主要附注/行业增强后置，商品未评估不等于零暴露。开发前先持久一套必要权威证据，再清无依赖重复库/测试临时物；正式源/解析、原合同首次失败、既有/并行改动保护，收尾记释放量及保留用途。

这不是原S1第三正式后继。S1仍0/12、L0/L1补救4/4不改；两家新处理完成后A再决定同版固定12家回归，其他十家/S2/S3/生产/规模/归档未授权。失败作处理策略/支持范围裁决，不再只为同一总额派付费微卡。

### 7.75 必要续页与核心问题闭环：零外呼修复（2026-11-01）

**已交局部结果，整份核心未通过；见审核§165/下节§7.76。后续只按§25整合取舍，不据本节续旧造纸或挪银行授权。以下保留原合同。**

A审核`b3443450`/§162见[审核§163](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#163-a审核章节新处理限用必要续页未闭环)：S22重读三视图assessed、整体完成true、原件未改，局部矛盾修复接受。造纸无旧语义新处理三读一致、呈现7/8/4，11不同主张程序已核、完成全false；主营/产品/收入/投入/用途有实质正文但角色缺失，主要条件`main_business_products`未定位，仍限用。S1仍0/12，原独立12核心/6类负例/≥98%未完成，不按已核主张数改分。

源回执实际为预览选[9,16,18,22]→正文要求[10,17]→续页又要求[11]，章节路径只扩一层，忽略最后requested_pages并直接成稿核验；p11未读且未纳necessary_unread。正式p11有采购/自主生产/直销模式，不是无可用来源。A另实证有角色＋仅下游`upstream_downstream`对象、无上游时新函数仍认供应链完整，方向标签不能代语义覆盖。两个阻塞合并修正，不再逐页/逐句付费收口，不取消必要未读或降低质量底线。

本轮5物理全DeepSeek成功，87933有效账本、unknown预留0、恢复0、411.022778监督秒、费用unknown；准确阶段1定位＋2正文源清单＋1成稿＋1核验。实际正文6页、214未读；账本无停止/拒绝，余32067/约488.98秒/11物理，属于自然结束未齐，不是硬限用尽。旧§19—§22的193784/15/1021.274216秒与本轮新处理分列，纯开发资源合计281717/20/1432.296994秒不得拼为一次公司成绩或常规吞吐通过。

当前唯一[§24](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#24-必要续页与核心问题闭环零外呼修复)：沿原owner合并必要续页有界闭包、已有正文的核心覆盖/真缺答补答、单侧上下游不得冒两侧及当前终态一致。用S23实际磁盘绑定/完整源回执/预算轨迹，经原入口仅替换外传输证明修前失败、修后整份核心正常结束/非空核验/三读及直接负例；页码只作测试锚点，不硬编码生产分支。不是扩全文、逐条写附注或新建平台。B依v3自主连续P0—P3/至多两次共性修正/必要Review清理，复用有效验证；仍不成立一次交支持边界，不分拆新准备卡。

**新增真实调用、预算、探针及正式尝试0授权。** 不续旧造纸、改名重绑或借银行/旧余额；原未启动银行不得自动跨版启动。工程和报告补充可立即继续，A核实载后再裁新方案，真实验证另需明确授权，不预设再批一轮。当前报告只补五类决策证据：实际三视图及核心缺口、预览/正文/各次续页、按用途资源及时间、停止/核验目标/主要未定位、验证/Git/实际清理。未知与未评估如实写，不新造报告体系；先核依赖、持久一套必要权威证据再清重复库，正式源/解析/原失败/既有并行内容保护。原S1/质量/首次失败与unknown保留；其余公司/S2/S3/生产/规模/归档未授权。

### 7.76 整公司最小交付与资源可执行性（2026-11-01）

**§25实现方案已结束，未完成整份核心；A裁决及当前替代方案见§7.77/审核§167。以下保留原合同。**

A审核`a9daff40`/§164见[审核§165](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#165-a审核续页局部成立回放失真不能裁真实资源)：必要续页p11已在离线发送，局部修复接受；回放checkpoint为23条件、0主张/0核验，三视图0/0/0、完成false，整份核心未交。S23真实限用7/8/4、11不同程序已核主张和原hash不变，银行未启动、S1仍0/12，不改原评分。

离线8笔全为读源，两次整组源响应因把持久领域对象直接发成wire触发additionalProperties而拆读，后续以模板样例回退。112016账本中43696为复制的原usage、68320为5笔模拟响应无usage而占unknown预留，剩7984；stopped_reason/denied_request为空，本地necessary_fragment未发成稿。176.844982秒是离线入口，不是模型时延，模拟价不是实际费用；本轮真实外呼0，不计入真实累计。不能据此认定120000实际必然不够、申请增额或反推§23剩余可用。

方向修复只对原下游例子成立，当前按条件短尾upstream/downstream及volume/balance名字判断，A复现同一正文改ID会改变方向。身份不是语义，既有有对象覆盖及正确投入/产出可复用，不新建词表/关系体系。

当前唯一[§25](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#25-整公司最小交付校正回放与末端可执行性)：原owner一次整合可信wire回放、首个非空业务包成稿/实际核验/持久化与整份核心正常终态、方向ID不变性及完整payload资源表。真实响应与受控新样例、常态与schema/unknown故障分开；仍以120000/900秒/16物理作离线对照，不以每笔120、历史比例或模拟速度宣称可用。两次共性修正后仍不成立，一次交最小结果/实载差额/支持边界，结束该实现方案，由A作策略裁决，不自动滚动纯准备卡。

**新增真实调用、预算、付费探针、可发送绑定和正式尝试均0授权。** 不续旧窗/改名重绑、借银行/历史余额或自动跨版启动。工程后A再裁有无新真实方案，不预设再批；报告只补本次失真链及分账、复用流程v3，不造模板。开发前清无依赖重复物、权威最小证据持久一套，正式PDF/解析/失败历史及并行内容保护。原三视图/主要业务、独立质量、S1/首次失败/unknown及S2/S3/生产/规模边界不变。

### 7.77 问题导向核心交付与实现方案重整（2026-11-01）

**已交局部修复，整份核心未过。§26混合回放已结束，后续只按§7.78/审核§169，不续原余额。以下合同保留。**

A审核`f2775920`/§166见[审核§167](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#167-a审核协议修复接受结束条件清单驱动的回放方案)：协议重建后无schema失败或拆页重读，ID重命名不改变方向，局部接受。离线三读一致、7/8/4、11条程序已核，完成false，供应链extraction_failed；不是新增真实业务成绩。S23真实限用稿/原hash、S1 0/12、原首发/唯一后继和L0/L1评分不变，银行未启动。

主要阻塞是已读正文未接到核心问题：新增角色分支从无text的coverage对象取正文，不能建立角色证据；p11适配又返回空条件，成稿9/10/16/17/18和核验16/10均没有p11。正式p11已有采购/自主生产/直销模式，不能说只因最后余50未能补角色。当前另有9条主要未核记录和1条主要证据未定位，B按最后有效检查/覆盖对象对账，不以历史列表计数冒充新业务分母，也不删缺口凑完整。

119950/6＝43696复制历史usage＋76254受控unknown预留，106.234156秒仅离线入口；模拟价非真实费用，新增真实调用0，不计入真实累计或作为涨额/实际120000必不足依据。A定向两项2 passed/7 warnings/6.07秒；入口测试允许完成或失败两种结果，未证明整份核心正向成功。S24原字节被测试覆盖，不视为合格清理，保留失败因果/丢失说明，后续固定证据只读。

按原卡停止约定，结束§25实现方案；当前唯一[§26](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#26-问题导向的整公司核心交付替代25实现方案零外呼)。在原owner内按公司核心问题组织本次已读相关证据，源条件继续独立查漏而不独占成稿准入；保全部主要业务、必要续页/限定、支持性与有对象覆盖、最新否定/局部失败隔离和三视图质量。用少数跨章组贯通整份核心及正常终态/三读，正向有据角色样例与空条件漏项挑战分开。B同窗口连续P0—P3、至多两次共性修正/直接验证/Review；交完整业务结果及实际请求资源方案，或全核心最小请求组的准确缺额/支持范围，不再逐页/标签准备卡。

**新增真实调用、预算、探针、可发送绑定及正式尝试均0授权。** 120000/900秒/16物理仅离线对照，不续旧窗/借银行余额、不改共享池或生产，不预设后续收费批准。源条件/模型判断缺失不得硬编码公司页码、编答案或降主要为补充；排名/地区/非主要附注后置。先核依赖并持久一套必要证据再清无用副本，正式PDF/解析、首次失败、既有并行内容保护。工程后A再裁有无新真实方案；独立核心/负例/质量门槛及S2/S3/全市场/生产不放行。

### 7.78 完整成功与常规资源分开验证（2026-11-01）

**已结束：审核§171接受§27正常受控整链及常规限额保部分结果的工程证明；下一步仅§7.79/§28，不延续离线余额或重复模拟压缩。以下原合同保留。**

A审核`9f918d24`/§168见[审核§169](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#169-a审核局部前进但业务停滞拆开成功链与成本验证)。正文取值及进入成稿局部修复接受，空响应不假完成；有据样例5/5/3、三视图extraction_failed、8条主张支持性pass但仅2条件有对象覆盖，角色/期间总额覆盖和主要未定位仍未完、产品组未发，整公司未通过。S23真实限用/原hash、S1 0/12、原首发/唯一后继和L0/L1评分不变，银行未启动。

有据例119880/6＝43696复制历史usage＋76184模拟预留；127.694319秒仅离线入口，新增真实0。20809只为下一产品单元11992＋8937－120，非整公司总缺额，不支持真实涨额。A认可近期没有新增真实可用公司；此前将正常成功与120000混合usage/unknown前置绑在一起，使反复准备卡不能裁实现还是成本，现显式纠正，不放宽质量或常规吞吐标准。

当前唯一[§27](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#27-先交完整核心再裁资源零外呼替代混合回放前置)。先在强制替换外传输/禁止网络的**纯离线正常成功诊断**中使用至多480000模拟账本/900秒/32模拟物理/2模拟恢复，跑完公司核心正文、支持性/有对象覆盖、完整终态及原owner三读；unknown仍按预留，不缩usage、不删主要条件。该诊断必须与旧真实authorization隔离，切real/移除替换不可外呼，不创建可发送binding。随后同版同样例以原120000/900秒/16/2作独立资源对照，保正确限用与最后成果，交全核心实际请求组及总差额。正常成功与预算不足用不同断言；模拟成功不是质量/成本实测，离线480000不改变真实常规标准或费用权限。

B按流程v3在原owner连续核心实现、至多两次共性修正、直接正反验证/Review清理及一次交接；优先共享核心摘要和有关证据、完成已有主张覆盖，不逐条件重抄整表/重写。无新平台/全文/公司特例。达到诊断/修正界限仍不完整，交不支持范围停止方案，不再滚动同根因准备或付费微卡。排名地区/非主要明细后置，独立源审、另一主业、必要未读、主体/单位/否定、单侧不足与失败保成果不变。

**真实模型调用、费用、探针、可发送绑定和正式尝试0授权。** 不续旧窗、不挪银行额度，不放S1重测/S2/S3/全市场/生产；工程后有无新真实质量/成本实测另裁，不预设增额。先在既有入口持久一套必要证据再清无依赖副本，正式源/解析/首次失败及并行内容保护。现有交接先完整正文、后当前条件有效检查/覆盖、最后完整请求资源和精确命令，无新报告平台。

### 7.79 整链工程证明后的一次真实观察方案（2026-11-01）

**本节一次真实授权已执行结束，结果及现行约束见§7.80；余账本/时间/次数不授权新入口。以下保留原合同与授权来源。**

**授权更新：2026-11-01用户明确批准“这一次完整真实验证”，见[§172](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#172-用户授权28一次完整真实验证)。本节待批准条件已满足，范围/预算/停止不变；必要检查及独立冻结后B直接执行一次，A未启动运行。**

A审核`7f9ed7ae`/§170见[审核§171](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#171-a审核整链协议证明接受转向一次真实质量与成本观察)：诊断8/8/6、三视图assessed，14不同verified主张、14支持pass及14指向存在对象的条件pass，semantic/draft_complete true、real_semantic_complete false，三读一致。原正式解析可核主营/产品、经营方式/上下游、收入及单位/期间；受控echo/pass不作真实语义或独立评分。常规对照6/3/2、完成false、三读一致且有效部分保留。定位部分失败保完整条件，不得靠剩一引文或同ID冒充覆盖另一主业；下卡真实核验且仅补直接边界证明。

187873/8＝43696复制历史usage＋144177模拟unknown；144.020676秒仅离线。120000对照119588/6，余412，67873仅整条模拟轨迹超出常规账本的数，不是真实增费/加时依据；未知预留/合成价格不充真实消耗。S23/S25/S26原件及原S1/L0L1结果不改。§27工程用途有限通过，结束模拟预算压缩与单缺口准备。

当前唯一[§28](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#28-一次整公司真实质量与资源观察方案待用户授权)。用户已明确批准仅600103.SH正式2025年报一次完整章节新处理，不载旧导航/条件/答案/检查或受控响应；沿原owner/公共网关/持久三读。上限**240000账本、1200秒、16次物理含最多2次恢复，仅现有DeepSeek**；有价仍10元，无价本次按已批准unknown例外、不购买/充值、不改共享配置。此为开发质量/资源观察，不是模拟187873推出的真实必需额；**常规120000/900秒/16标准不改**，同次运行以已有日志记录跨常规边界时的真实正文/覆盖和实耗，不另发请求或拼接成绩。

**本卡用户批准已取得，真实完整新处理授权仅一次，独立探针0授权。** B按流程v3在直接链连续完成必要P0—P3及至多两次共性修正，复用§27完整就绪而不再跑多轮大mock；批准记录和实际代码/model/prompt/解析/预算冻结成立后同窗口执行，无逐项返A。单次真实冻结后不热改、无后继/追加窗，不续旧窗、不借银行余额，任一限/实际不可用/无法隔离改动即保最后持久结果并停。真实启动即计一次，包括0请求失败，不能换名重开；授权不计已用次数。

先核心正文，再当前条件支持/覆盖，最后完整真实请求、首份草稿/已核/终态耗时和usage/unknown；A独立核全部核心/高风险数字主体时态及适用负例、补充不足20全查。完成但超常规时质量与效率分别判；仍失败交支持边界，不自动局部接续。银行、其他十家、S1重测、S2/S3/全市场/生产均不放行，原S1 0/12不改。清理前置/收尾、必要证据先持久一套、正式源/首次失败/并行保护不变，固定待审根不得被测试覆盖。

### 7.80 保全模型所选正文范围：零外呼整合修复（2026-11-02）

**本节已审核结束：两项局部修复成立，实质核心证明及清理未完成；仅按§7.81接续必要工作，不重置旧真实授权或预算。**

A审核`e497a9f2`/§173见[§174](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#174-a审核真实部分交付接受修复所选章节范围丢失)。§28真实三视图10/10/2、12不同主张及三读一致，期间总额含本期/元/人民币，部分正文接受；供应链extraction_failed，两完成标志false。7次DeepSeek均有usage，108723账本、0恢复、509.355432秒，费用unknown。无预算拒绝，低于常规上限不等于核心/吞吐通过；原一次授权1/1结束，余131277开发账本不用，银行未启动。

主要阻塞为导航已选9–22页却与预览候选求交，仅保9/16/18/22；后续另读10/17/19仍漏p11等，未保必要未读。另有本次新增短引文长度冒充冗余，A用“造纸长引文＋无源医药短引文”复现主要定位缺口被消除。不能归因时间不足、重派p11付费微卡或用另一主业的长反例免责。

当前唯一[§29](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#29-所选章节到完整核心零外呼整合修复)：沿原owner连续修两项直接阻塞，以真实导航/正式解析及受控协议回放证明所选正文→完整核心成稿→非空支持/有对象覆盖→正常终态/三读。候选不是正文白名单，合法选择/必要续页未读仍挡核心；未选普通页不自动必读，不硬编码公司页码。真实覆盖而非长度决定冗余，另一主业/限定不丢；不补本地pass或删主要条件凑true。

新增真实调用、费用、探针、可发送binding及银行均0。只复用§27既有纯离线诊断上限480000模拟账本/900秒/32模拟发送/2恢复，强制替换传输并禁网络；不新增预算平台，也不以120000混合模拟整链通过作前置。B依流程v3同一连续窗口完成P0—P3、至多两次共性修正、直接验证/Review和一次交接，复用有效末端证明；仍失败交明确支持边界停止，不自动第三轮/付费续窗。先清可确认无依赖重复物，S28待审原根/正式源/在用解析/首次失败/并行保护，报告四个选读集合及精确命令即可，不另建报告体系。

工程通过不计真实质量或S1可用；下一次真实观察须另获明确授权。本卡不预先请求付费，不放固定12家重测/S2/S3/生产；常规120000账本/900秒/16标准、独立质量与原首次/补救分母不变。

### 7.81 兑现清理与公司级实质复验（2026-11-02）

A审核`f26c00f3`/§175见[§176](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#176-a审核两项修复成立整份核心样例与清理未交齐)：选页/短引文两修及四项直接复验通过，S29三读4/5/4、8不同主张，draft/semantic true、real false。6模拟/130810/151.449646秒＝3655历史usage＋127155模拟预留，不计费用或效率。但样例把全国行业收入作公司收入、截断营业成本作投入，实质核心证明不接受；测试重跑先删固定S29根，A未执行该破坏性测试。未发现新的真实LLM业务错误，亦不以受控pass给S1加分。

清理释放0，上一卡清理未兑现；S23—S29八根约31MB，旧S23—S27约23.3MB，不全是垃圾。当前[§30](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#30-兑现清理与公司级实质复验已获真实授权)先在现有证据约定瘦留必要源/响应/结果/账本，再实际清五个S25—S27结束离线根的无依赖库/checkpoint/重复导出与解析；迁最小测试输入、唯一隔离输出/收尾，不再用固定临时目录冻结断言维持整库。S23/S28真实原件、S29待审结果、正式源/首次失败/并行保护。补实际清前后字节和具体保留依赖，不能笼统“未确认”继续释放0。

B在同卡连续P0—P3/最多两次共性修正/局部Review和最小内容smoke，复用已过证明、不重建模拟平台或压12万假账。**用户已明确批准，见[授权§177](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#177-用户授权30一次有界真实复验)；当前入口0/1，尚未执行。** 仅600103一次真实章节新处理，禁旧语义，上限240000账本/1200秒/16物理含2恢复，仅现有DeepSeek，有价≤10元、无价如实记unknown，不购买充值，无银行/后继/追加窗。实际清理、测试隔离与最小自检成立后同卡冻结直接执行，不再逐项等A；前置未成立不发送。原常规120000/900秒/16/费用标准不改，失败保部分结束，不自动局部付费续窗。S1仍0/12，不放固定12家重测/S2/S3/生产。

### 7.82 章节核心末端收敛与现有答案覆盖复验（2026-11-03）

A审核`4a721d1b`/§178见[§179](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#179-a审核真实核心已有实质进展合并解决末端有效覆盖)：§30三视图12/14/6、18不同主张中17个程序已核，已有真实主营、产品用途、公司收入构成/总额、投入和采购/生产/直销角色。三读相等、关键原文抽查支持，但核心仍false，不把程序计数作A准确率或给S1加分。8真实DeepSeek/136546有效账本/unknown预留0/恢复0/613.793727秒，费用unknown；未触240000/1200/16开发限，超常规12万16546，不称吞吐达标。必要未读无，实际7/220页；不是缺读所有其余页。

主要矛盾是末端有效覆盖：p10两句下游短引文各重复两次，已有`claim-002`完整用途答案却未能恢复条件；分行业收入coverage引用源Evidence ID而非当前交付对象，正确拒收后“已发送”标记使其不再纠正。当前[§31](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#31-章节核心末端收敛与现有答案覆盖复验)在同一原owner合并修可追溯定位/完整条件复核/有效交付对象及末端未完队列；不任取第一处、不本地改pass、不删另一主业，也不重读/成稿。B依流程v3连续P0—P3、至多两次共性修正、少量实载正反例及一套磁盘入口读回，不反复大mock或另建平台。五旧根清后2495830字节已核，报告释放17141904；继续先清后做、唯一测试输出和交接收尾，保护原源/结果/并行，必要证据持久且不复制整库。

**用户本轮明确批准“这一次覆盖复验”，授权见§179.4。** 仅复用S30真实源、正文及有效核验，离线修通后冻结一次新修复身份，新增最多**40000账本、600秒、4次物理请求（含最多1次恢复）**，仅现有DeepSeek；有价仍≤10元、无价记unknown，不购买/充值。当前未启动0/1。B就绪后同卡执行，不逐项等A；不重读成功章节、不重新成稿、不启银行/其他公司，无追加窗/借旧额。全部物理发送和unknown统一计账；入口启动即1/1含0请求失败，触任一限或发现必须补写/扩读的实质缺失即保可靠部分并停，不自动再开局部续窗。

成功须程序从真实有效检查推导本公司核心/三视图终态一致、query/export/新实例相等，原有效正文保留；真正缺答另一主业、歧义/后置否定或无效覆盖仍false。只证明已知样本的修复后质量，不替代无旧语义新处理、常规效率和跨行业/固定12家同版验证。§30原失败与136546/8/613.793727秒不改，新实耗单列；常规120000/900秒/16、S1 0/12及12→20→100/生产边界不变，质量闭合后A再裁下一阶段，不直接扩批。

### 7.83 单公司核心闭合与同版S1整组止损（2026-11-03）

[A审核§181](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#181-a审核单公司真实核心闭合转同版回归并承担规划责任)接受`314d642d`/§180：600103三视图12/14/6均assessed，core/draft/real-semantic true，17程序已核主张保留；收入和下游用途的真实覆盖指向当前交付claim，不可靠重复概述仍隔离。A核正文及主要原文支持当前修复样本核心，query/export/新实例相等；不是固定12家全合同评分、未见泛化或常规首发通过。§31只核验2次DeepSeek/13016有效账本/104.067188秒/0恢复/费用unknown，1/1结束。S30+S31为149562/10/717.860915秒，S30原136546/8/613.793727秒及false不改。缺少实际检验的p201风险等不凭“没输出”报全过。

**当前唯一[§32](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#32-同版s1回归与整组止损)，用户明确批准“上述整组止损方案”。** 固定原12家、正式来源/独立正反合同不变；仅将600103、600000提前作检查点，余十家保持原相对顺序。每家一次无旧语义章节新处理，整组同版，不载S30/S31/B2/旧S1语义，不热改拼成绩，不换易样本或碰S2。程序完成不是独立公司可用；仍按§3—4/§7.50核三视图实质、全部主要业务、核心召回≥90%、已审准确≥98%、适用风险及底线0，最终12/12公司可用才达到S1业务回归门槛。核心质量/资源/费用分判，补充明细后置。

| 授权范围 | 账本 | 入口累计监督秒 | 物理请求（含失败/纠正） | 恢复 | 次数 |
| --- | ---: | ---: | ---: | ---: | --- |
| 每家公司 | 120000 | 900 | 16 | 2 | 一次入口，无后继 |
| 新组总计 | 1440000 | 10800 | 192 | 24 | 最多固定12家，当前0/12 |

仅现有DeepSeek、不充值/购买/付费探针；有价每家≤10元、整组≤120元，无价明确unknown，用户已被告知不能承诺含unknown的人民币上限，费用达标保持未评估。不借旧卡/公司余额、不重置失败/unknown；准备、池等待、正文、成稿、核验、读回都扣该家公司。10800秒为12入口串行监督上界，不含A/B开发审核，不是用户交付日期承诺。

造纸和银行各自独立观察一次，非“造纸完美才准跑银行”；安全/来源合同/权限等需立即停的情形除外。任一家核心未成（含到限/核验失败/有效主要条件未覆盖）或发现可信核心错误，不启动其余十家，结束本次真实方案；两家核心、有效非空检查、三读及原文自检成立才由B自动继续，不逐家公司等A。后十家同根因连续两家核心未成/可信核心错误则止损，任一已知底线错误隔离并停组。单公司/整组到限或用户停止/服务账号不可用/既有改动不可隔离即停；无付费补救、第二轮或第13家。全部12家或提前停止后A一次裁实际公司数/剩余数/独立质量/常规资源，不以程序true替代评分，不再自动开旧纸局部微窗。

B按流程v3连续完成原owner必要P0—P3、至多两次共性修正、匹配回归/Review及冻结，复用有效回执，不另造大mock/预算/审核平台。先将S30/S31最小必要证据依既有result约定持久后清无依赖整库/重复副本，测试唯一QuoteBak并收尾；保护正式源、首次失败、在用缓存和并行。一个交接先报新组执行/12、未执行、程序核心数、独立待审、常规资源数，再正文/两项主要根因及证据链接；旧正式0/12、已知单样本核心接受与新组不混算。S2/S3/全市场/生产不开放。

### 7.84 结束S32转章节核心优先交付重整（2026-11-03）

[A审核§183](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#183-a审核32止损正确核心优先与资源准入仍未实现)确认§32两家均在常规硬限内但核心成立0/2：造纸109773/6/435.891秒，银行113898/7/679.048秒，合计223671账本/13请求/1114.939秒/恢复0/费用unknown；造纸产品与供应链失败，银行供应链失败且必要页未读。query/export/新实例三读相等。停余10家和不追加付费符合卡；原S1正式0/12与§31开发样本不混算。

§32的P0不是再加额：章节入口仍把`chapter_select=true`与`discovery_scope=full_text`合用，提示分支走全文核心条件，造纸23条、银行13条条件含补充明细挤入核心路径；必要源没有读完就进入多组成稿/核验。两家13次日志均出现output usage超过声明，须核实际字段/预算口径，不猜thinking或供应商计费。下一张唯一[§33](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#33-章节公司核心优先交付重整零外呼)仅零外呼工程与直接回归：核心首包先覆盖主营、主要产品/收入、期间总额、投入、角色/有据双侧；补充地区/产销/集中度后置但不删真正主要业务；必要源/成稿/核验共同准入，未读必要页仍false；输出参数和实际回执分开。B按流程v3同窗P0—P3、至多两次共性修正及最小参数化实际入口证明，不造整公司全pass/大mock，不把历史usage套新payload。离线每入口≤900秒/32次替换传输/480000模拟账本，仅协议边界、不作费用成绩。先持久S30/S31/S32必要证据再清无依赖库，真实调用/费用/探针/binding均0，不启动余十家或两家付费微窗。§33成功不改§32成绩，真实方案另裁。

2026-11-03[审核§185](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#185-a审核33局部接受不批准真实验证退回原卡完整交付)：`bd7f2d05`章节提示与身份局部接受，3短测A复跑通过，但原§33未交实际公司入口。七维共存首组受六条break影响缺output；6倍4000源输出已占24000，尾额切源上限仍24000导致两份正式解析均回退首张页，非完整核心准入。六倍未覆盖已知导航10122/1000，且局部估算不等于网关unknown结算。保持原卡§33.4一次合并返修：完整业务目标分组/必要源与真实非空核验共同准入、最小禁网实际入口正常/缺答路径及持久证据；不新增真实费用/调用，不以12万混合模拟必过作前置，不要求零外呼证明供应商行为。一次返修仍未成则交不支持边界并结束当前实现方案，不自动滚动准备卡。S32瘦身清后618043/777582字节已核，报告释放8514484；manifest只有hash，必要回执仍须按既有result约定持久一套。公司数/质量/常规门槛不改。

### 7.85 结束旧准入方案，替换公司核心证据包（2026-11-04）

[审核§187](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#187-a审核关闭局部缺陷结束旧准入方案不放行真实运行)接受`eeb7b234`的六条截断/24k切源回退修复，以及`s30-s32-receipts`16个原字节hash/长度一致的持久回执。3短测A独立复跑通过；350.99秒整链仅证明协议，源样例按关键词截独立行、引文直接当答案、非空quote自动pass，违反§33禁止echo的正向验收，不能算完整核心。当前真实公司成绩未变。

当前配置/正式解析/章节identity与65536请求限下，S32造纸首源65481＋尾额114234＝179715、银行64698＋113197＝177895，均在导航前超过120000。此为保守UTF-8准入量、非实际token或费用；不能用480000模拟通过放行120000真实入口，也不据此认定必须涨额。按§33.4约定结束该实现方案，保有效局部成果；唯一[§34](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#34-替换整片尾额准入交付可执行公司核心包零外呼)在原owner替换“第一大源片＋整片虚拟尾额”策略，以实际相关引用/上下文和核心目标组成少数跨章包，源审仍独立无候选。正常受控固定内容用已独立核过的真实正文/检查校准，逐核心对象验收，不再截句/非空pass；未读/缺另一主业仍false。一次整体替换及匹配验证后交支持边界，不追加同根因准备卡。

§34沿AB流程v3连续P0—P3/Review/最小实际入口，诊断每样本≤900秒/32替换/480000模拟账本，常规120000/900/16不改；不要求全部unknown静态相加在12万成功，但确定首笔必拒须解决或明确不支持。真实请求/费用/探针/可发送binding0，不续两家/十家或旧额。必要权威证据已持久，不另复制整库/PDF；开发前/交接清本人无用测试及确认无依赖副本。S1/S32及S2/S3/全市场/生产边界不变。

### 7.86 工程有限通过，转一次常规真实观察（2026-11-04）

[审核§189](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#189-a审核34工程有限通过结束模拟转一次常规真实观察待授权)对`b42897c8`工程有限通过：原互锁解除、固定S31八对象逐答案/原引文/当前claim覆盖的协议路径成立，非新模型语义/召回/全公司资源成绩。A独立4短测14.29秒通过，复用88.42秒入口回执，不重跑未变大模拟。持久16文件hash再核一致，测试唯一输出已清。静态八计量槽不限制真实核心数量/证据长度。

B的117107/119509是未计导航的源片+估计尾额；A真实report/v8身份复算117401/119803，另导航11004/12539。不能据此报全公司≤12万；实际入口按已用余额重包，导航unknown后源片可缩为造纸9–11/40036、银行32–34/39444，首笔源读不再必拒。真正后续必要范围、生成和核验仍待实测。六倍非供应商硬限，未知gateway按声明预留，实际超额照账，不归零；未知费用不作达标。

唯一[§35](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#35-一次常规额度造纸全新真实交付观察)拟600103.SH一次正式PDF/解析缓存之外无旧语义的真实开发观察，新增≤120000账本/900秒/16物理含2恢复，仅现有DeepSeek，不启银行/十家/付费探针，无后继/追加窗/充值。已单独向用户说明输出/费用风险并询问新授权，当前待批准；批准前真实调用/可发送binding0，只工程必要收尾与清理。不是原S32第三后继或新12家正式首发，不改旧组失败；本卡0/1，成功后A再独立裁核心质量、常规资源和跨公司方案，不自评S1加分。源审/生成/核验/保存所有阶段同账同deadline，不按请求重置；有价≤10元，无价unknown且不能承诺含unknown人民币总上限。失败交完整支持/限制后停，不自动局部付费续窗；再同类策略失败做路线/模型/范围裁决，不盲跑其余十家。S2/S3/全市场/生产均未授权。

2026-11-04授权接续：[用户授权§190](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#190-用户授权35一次常规额度造纸新处理)记录“批准这一次常规额度新处理”。上文待批准前置已满足，原120000/900秒/16含2恢复、仅一次/DeepSeek/无旧语义及其他限制不变；登记时0/1，B必要冻结后直接执行，不再逐项等A。A未外呼，费用unknown风险已告知，不改变原成绩或生产权限。

### 7.87 S35失败归因与路线裁决（2026-11-04）

[审核§192](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#192-a审核35失败终结先分清程序与模型责任并逐轮清理)确认§35真实观察1/1失败、核心0：三视图assessed仍有期间总额和下游缺口，必要13–23页未读；63232有效账本/5物理/393.144秒/0恢复/费用unknown，5/5输出usage超声明。错误14,186.7亿元已退出可信，护栏有效但不算公司总额回答正确。原S32仍2/12/0核心，旧成绩不改，原授权余额不续。

本地已证：源审未把全国行业收入列为公司总额，程序正则却提为operating_revenue_total并造公司总额问题；首源后固定尾额使继续读源受阻，模型并未读过13–23页，不能凭此宣判模型无能力。输出字段/usage组成及接口适配仍需证据。唯一[§36](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#36-零外呼执行链归因与路线裁决)合并责任核定、必要本地P0—P3修正/局部正反验证及唯一下一方案；不发模型/探针/binding、不自行换路由/加额，不再整公司模拟true或预算倍数调参。后续真实观察/模型资源变更须另裁另授权，S2/生产未开放。

每轮清理强制纳前置/收尾：B已删库/解析等报告3316848字节，A核目标不存在，并核7份临时文件与持久权威逐字节相同、无活跃进程后删除连同空传输记录及空S35运行根，新增478250常规字节；不重复计算。七份权威回执hash/长度通过，正式PDF/共享解析、冻结binding/授权合同、首次失败及并行内容保护。下轮先盘点确认无依赖本人测试/副本再清，交确切路径/字节及保留依据，不恢复整库或新建清理台账。

### 7.88 实际载荷审核及一次合并返修（2026-11-04）

[审核§194](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#194-a审核36归因接受实际输入返修不放行付费观察)对`7e705831`/§193的责任划分、局部修复及4短测有限接受，§36未整体通过。A4短测6.28秒通过；独立反例仍会把同句别家公司收入、母公司利润表提名为集团总额，换行集团正例漏提名。真实S35的11源条件在当前准入重建下尾额66306，24434已用后余29260，p13整页34040、切片器报无安全边界，短条件样例不代表实际必要源可发。均非真实新增usage或涨预算依据。

官方DeepSeek文档字段`max_tokens`已只读核对，`length`也可能是上下文上限，不猜原thinking或认定模型无能力。唯一[§36.4](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#364-a审核后的合并返修当前任务卡)沿原owner一次合并收连续主体上下文、真实下一源发送/末端与任务进程内字段适配/截断处理；不改脏共享配置、不重做全公司mock。先核S19/S20/S21旧离线库/重复产物必要证据和依赖再清，测试唯一目录收尾，正式源/首次/并行保护。

模型调用/探针/可发送binding继续0，真实新处理、银行/余十家及生产未授权。返修仍不可执行则交不支持范围结束当前策略，不自动§37或付费微窗；工程通过后A一次裁决是否值得请求新真实合同。§35仍1/1失败，S32仍2/12执行/0核心，原S1分数不改。A本人临时短测文件1057字节交接前清，不重报旧释放；历史未清不虚报已清。

### 7.89 旧尾额策略结束，按实际请求交付核心（2026-11-04）

[审核§196](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#196-a审核364局部成果接受旧尾额策略结束)接受`c4924cbf`主体已挑战反例、进程内字段及截断处理、三根清理，§36结束，不计公司通过。A7项定向9.50秒通过；三根清后文件字节339718/401445/503572已核，B报告释放11412841，不重复计旧释放或称A实测清前。A本人隔离测试1422字节交接前清。

66306尾额等仅证明旧算法阻断；计量仍读共享全池/乘6，发送已是任务筛选/适配后配置，不能据此认定真实模型必需涨额。A显式替代全量未来尾额硬门槛，唯一[§37](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#37-按实际请求交付公司核心替代全量尾额策略)：原owner按实际生效请求阶段执行必要源→少数跨章核心成稿即时保存→实际生成对象支持/覆盖核验，保主要条件/必要未读/unknown/硬预算。经验倍率不冒充供应商上限或另一结算，接口适配不按model名影响第三方。

本卡新增真实模型/探针/可发送binding/费用0，不启造纸真实新处理、银行/十家，不借旧额。离线沿既有480000模拟账本/每次≤900秒及32替换上限，协议结果不是业务/吞吐；一次整体替代及至多两次共性修正仍无核心协议交付则结束该实现方向交边界，不滚动准备卡。工程成立A再裁是否请求新真实合同；常规120000/900秒/16、旧失败/质量/S1分数及S2/生产权限不改。每轮清理前置/收尾继续，保护正式/首次/并行，不新建台账。

### 7.90 §37工程有限通过，活动旧门槛同卡收口（2026-11-05）

[审核§198](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#198-a审核37计量协议有限通过旧尾额仍有活动入口)接受`f9665d39`单路由meter/wire及固定S31核心协议，不是公司/常规资源通过。A6短测13.78秒通过，复用94.93秒固定入口，不重跑大mock。新meter路径`elif candidate_pages`和导航仍调用未来尾额；正式解析9–23选择下只读截获later37263/39604，该输入本次可发送，不声称被拒，但旧门槛未退出。下一页测试虚拟p9使11条件全定位失败、保留0/缺口21，24434未进入该入口账本。

唯一[§37.5](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#375-a审核后的同卡收口当前)合并收活动接点和正确原页/非空11条件/累计已用的直接回归，复用未变核心三读，不重做全公司模拟。B同窗P0—P3/Review/清理一次交接；仍不成按原§37止损交边界，不自动§38。新增真实调用/探针/binding/费用0，不启银行/十家/S2/生产；S32仍2/12/0核心、§35仍1/1失败，常规120000/900秒/16及unknown/质量不变。

无新增持久运行根及三份瘦回执大小不变已核，旧释放不重计；A本人唯一短测根1287字节交接前清。每轮继续先核证据/归属清本人无用物、交接收尾，保护正式/首次/并行；Git按本人hunk隔离，统一交接文件不授权纳入既有段。

### 7.91 §37工程收口，提出一次常规真实合同（2026-11-05）

[审核§200](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#200-a审核375直接阻塞关闭结束工程收口)接受`505994ea`及§199，§37/37.5工程有限通过并结束，不计公司成绩。A5项定向11.81秒通过；正式解析/选择9–23的只读截获导航与正文later均0。回归实际绑定11条件、采用prior24434、先草稿后p13，必要p30未读保留，当前请求能发/加旧尾额误拒边界成立；原固定核心三读复用，不重跑94秒整链。受控成稿/检查不作模型语义/常规吞吐。

唯一下一[§38](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#38-一次常规额度造纸真实验证待用户授权)为**待用户批准**的新合同：仅600103.SH正式PDF/解析缓存外无旧语义的一次新处理，≤120000账本/900秒/16物理含2恢复，仅现有官方DeepSeek，无银行/十家/后继/追加窗/探针/充值，不改共享配置。批准前真实调用/可发送binding0；批准后B同卡必要窄接入/冻结直接执行，不再大模拟准备或逐项等待。无价费用unknown、不保证人民币总上限，有价部分仍核10元；供应商超输出风险、unknown占账及原质量不变。失败保部分即停，成功后A独立审源/资源再裁跨公司验证，不自评S1加分。

本轮无新增持久根/瘦回执未变已核，旧释放不重报；A本人唯一短测根1166字节交接前清。每轮开工先核证据/归属清无依赖垃圾、交接持久必要一套再清本人库/重复物，正式/首次/并行保护。S32仍2/12/0核心、§35仍1/1失败，S2/生产不放行。

2026-11-05授权接续：[用户授权§201](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#201-用户授权38仅一次常规造纸真实新处理)明确“批准这一次，并且只批§38写明的这一次”，上述待批准前置已满足，原合同不加码。B同卡先清理/必要窄接入/冻结后直接执行一次，不再逐项等A。登记0/1，A不代B建可发送binding或启动；启动即使用一次，余额不续，原失败/unknown费用/输出风险/独立审核和生产边界不变。

### 7.92 §38一次真实观察失败，流式响应零外呼诊断（2026-11-05）

[审核§203](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#203-a审核38失败流式响应解析结束付费试跑)确认§38 1/1失败：导航HTTP200、流打开、usage输入1137/输出1000/合计2137，客户端因空正文报`response_parse_error`，finish_reason未保存，正文/草稿/核验未发送。S32仍2/12/0核心、§35失败不改，费用unknown；不计S1。运行根2693702字节已清、权威回执262886字节保留，不重复历史释放。

主要矛盾是客户端流式响应诊断/解析契约，不能归因模型不会读年报。唯一[§39](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#39-零外呼流式响应诊断与直接回归)补空正文前finish/usage/流摘要，区分length截断、stop空正文、reasoning-only和SSE聚合问题，零模型外呼；仍不清楚则交A/用户裁决，不自动付费微窗。每轮清理测试根并保原件。

### 7.93 §39诊断结束，显式非思考模式工程接入（2026-11-05）

[审核§205](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#205-a审核39诊断工程通过转显式非思考调用模式)接受`7bebae27`诊断范围，A8测试6.61秒通过，S38 query/budget hash未变。缺finish分类仅指已测试空正文场景，不追改非空兼容行为或S38根因。无新公司/模型成绩，S1仍0/12、S32仍2/12核心0。

A只读官方DeepSeek文档确认：省略thinking/reasoning_effort默认思考，`thinking.type=disabled`明确非思考；当前请求未发此模式字段。S38输出1000不足以证明根因，但默认思考＋短JSON额度是具体调用风险。裁决停止原组合付费，不淘汰模型整体；唯一[§40](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#40-官方deepseek显式非思考模式的任务局部接入)沿原owner窄接显式非思考、任务身份/计量/wire一致，其他任务/第三方/共享配置不变。零模型/探针/可发送binding，不自动§41，工程成立后再裁是否值得请求新真实合同；不承诺新模式成功或增加预算。

一次连续工程窗口、至多两次必要共性修正及直接回归/Review后交卷，复用§39和固定三读不重跑94秒mock。每轮先核归属/证据清本人无用物、测试唯一根/finally、交接再清；A本轮1454字节测试文件收尾清，旧释放不重计，正式/首次/并行保护。常规120000/900秒/16、原失败及生产边界不改。

### 7.94 §41失败归因及公司核心缺口闭环（2026-11-06）

[审核§208](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#208-a审核41真实部分成立单遍章节交付策略停止)接受`75db7252`真实部分，§41一次1/1失败、核心0，16370有效账本/4物理/0恢复/89.714监督秒/86.036工作秒/unknown。四次stop、非空、无reasoning、无拒发，相对§38接口有进展，非吞吐/质量通过。A核三条主营/产品/子公司正文成立；公司期间总额/角色未交付，不计算整公司准确率。

源审已正确返回c10总额2418990221.17但major=false；A用四份真实响应/正式解析及保存usage内存重建，复现创建总额问题后第二次compose因p16已composed而跳过。角色缺口也没触发新处理的章节扩读，不能归因模型不会或总预算不足。预览页4/9/85/16/18/22/92不是模型选择，实际选择/全文源读9/16/18/22/92，无模型追加页；p11未读。七份权威hash通过，目录357294字节；原根不存在、B报告清前3182638，正式/首次保护，旧释放不重计。

裁决停止单遍章节交付实现用于付费，唯一[§42](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#42-公司核心缺口闭环替代单遍章节交付)公司问题级闭环：已有答案先覆盖、已读未答补问题、缺源才定向无候选读源，保主要板块/有效对象/必要未读/硬预算。零真实/探针/binding、不续§41或单句补窗，不立刻换模型/加额。一次连续窗口至多两次共性修正/直接验证/Review仍不成则交支持边界停止方向；不再94秒大mock、另一张准备卡。常规120000/900秒/16、S1 0/12、S32 2/12核心0、§38失败及S2/生产不变。

### 7.95 §42局部接受、闭环未交，停止当前实现方向（2026-11-06）

[审核§210](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#210-a审核42局部修复接受闭环未交按卡停止)接受`ad3d9b57`新增同页总额请求/未读角色源审局部，A1项14.90秒通过；测试队列耗尽后返回empty并断言false，没有正常合法完整补答/有效覆盖/收束路径。因此不是“模型有效补答仍失败”，不把发出请求当闭环，也不把480000模拟预留当真实涨额依据。

原§42要求正常路径与失败/无进展终态，本次未交，按约止损结束当前实现方向，不自动第三轮/§43准备卡/付费。保局部代码和原有效事实，不reset、不追改S41。A承认局部就绪/任务拆分反复的规划责任，不能再用新编号维持无业务进展。

A给出[§43候选替代路线](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#43-候选替代路线公司整稿有限阶段未生效)：保原owner/source-first/正式源/网关/对象/writer，改有限的公司源审→整稿→支持/覆盖查漏→至多一次必要扩读/补稿→终态；不是已授权实施。当前需用户选择继续替代路线还是停止公司画像开发，B仅收尾清理，不另交方案准备轮。即使将来同意零调用工程，也不授权真实调用/新预算；常规120000/900秒/16及质量不变。

本轮真实模型/探针/binding0，S1 0/12、S32 2/12核心0、§38/41失败不改，S2/生产不放行。S41 query hash未变，无S42运行根；A本人5文件670字节测试根交接前清，不重报旧释放。每轮核归属/证据清本人无用物、持久必要一套后收尾，正式/首次/并行保护。

### 7.96 B43有限阶段公司整稿工程合同（2026-11-06）

[发卡§211](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#211-落实复盘b43公司整稿工程卡生效)接续用户要求落实复盘和发新B卡；A选择候选有限阶段路线，唯一[B43执行卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b43-company-core-delivery-card.md)工程生效。正常完整三视图/支持与覆盖/原入口及持久三读、正确限用、S41现实回归为同卡验收；不能再以发出请求、empty负例或测试数替代成功路径。受控工程结果不作S1/真实模型成绩。

只在原owner替换页/条件已尝试控制，保source-first、章节选读、正式源/事实对象/公共网关/单writer及硬预算，至多一次公司级必要补充，不全报告循环/建平台。B同窗实现正常闭环→直接边界/回归→Review/清理，最多两次必要共性修正/一次完整交接，不逐函数审批。A只核主交付和直接风险；连续两次无可审端到端交付停止自动续卡，无实质变化不得改号恢复。

模型/付费探针/可发送binding/生产写入/新公司运行均0，诊断沿既有900秒/32替换/480000模拟上限，常规120000/900秒/16及unknown/质量目标不改。工程通过后真实合同另批，原S1 0/12、S32 2/12核心0、§38/41失败和S2/生产保持。逐轮先清后做/finally清测试/持久必要一套后收尾，正式/首次/并行保护，不扩建清理平台。

2026-11-06审核§213：`f67ddaef`的阶段运行器正常核心/缺下游限用有限接受，A三测42.73秒通过；原TaskService/公共网关未贯通，S41未证明合法补充后的完整收束，B43未通过，不作真实业务进展。仅按[B43§8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b43-company-core-delivery-card.md#8-213审核后的同卡合并收尾2026-11-06)合并收尾，40秒未返回不直接判死锁/另设门槛；原迭代、资源和止损不重置，下一交接仍无原入口完整核心即结束，不自动改号续卡或付费。先清后做和交接收尾继续执行。

2026-11-07审核§215：`4aa683cf`原TaskService/网关/持久三读的工程接通有限接受，受控成功不作新真实成绩；同维度任意已核主张豁免未定位主要条件的完成逻辑不接受。A同入口67.099秒/18替换反例保留主要未定位缺口、无针对性处置检查而判true，B43完整性未通过。B已报第二次共性修正，业务方案到限停止；唯一卡§9只撤销错误完整性豁免、保独立合法结果/直接验证/清理，不继续逼S41 true、换号自动续卡或付费。原质量、常规预算、S1/S32/历史失败及生产不变。

### 7.97 源条件有据纠错后交完整公司核心（2026-11-07）

[审核§217](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#217-a审核安全收尾接受b43结束显式重整源审纠错交付)接受`de8e6926`撤销维度/restate后缀豁免、主要未定位条件阻塞及保独立结果。B两项反例70.73/69.45秒复用；A补唯一缺失干净正向1 passed/1 warning/77.14秒（call73.62），原入口正常仍可完成。B43主验收不改通过，§9安全收尾完成后整卡结束，不再第三轮。

A依本轮用户要求选定[新工程合同](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-source-recovery-card.md)：源审错误候选保原身份和证据范围，一次公司级有据修复/重定位，再交整份三视图正文及当前对象支持/覆盖；无法有据纠正的主要条件继续false。实质变化是修复源条件而非末端改完整规则，不是只为c3/同一页补一句或重启B43。首个仍为已知600103隔离协议输入，原TaskService/公共网关/单writer不变，修复与独立无候选源发现分开，不建平台。

本卡公司总额2418990221.17元与有据主营小计2332376693.65元分口径；合法小计可以具名展示，不能代替公司总额，不把数字当禁词。常规资源/质量不变。新工程模型/探针/可发送binding/生产写入/新公司运行0，离线单次≤900秒/32替换/480000模拟；最多两次共性实现修正后一次交接，不成即报边界停止，不自动新卡/付费。每轮先清后做、唯一QuoteBak根/finally、必要证据一套后收尾，旧源/失败/并行保护。

2026-11-08审核§219：`6d39631c`一次有编号修复及原入口持久化部分接受，但A同入口60.226秒/19替换反例复现：未给原失败条件任何修复/覆盖，只在另一已核claim挂其ID，主要缺口消失且核心true；完整性P1未过。新正向把S41多子句c3简化为一行合计，实发修复仅p17，引用其后分产品标题而无p16分行业统领表头，原义保全/完整覆盖尚未证明。只按原卡§6合并修依赖门槛、连续必要上下文及真实多子句正反证明，原两次上限不重置；零真实调用、不新卡/付费，逐轮清理。

2026-11-08审核§221：`ec9452c2`关闭原条件ID豁免，补原S41多子句、p16—18统领表头/单位/续页及错误语义限用，工程范围有限通过后结束，实用修正1/2，不要求用尽余次。后续HEAD`8612a7d3`等无本业务差异。A组合复验前两项通过、第三因A的180秒串行保护过短中断；单独错表头1 passed/84.73秒、记录覆盖6项直接函数检查通过。A不将自身超时或最初误读前轮代码归因B，不把受控pass作真实公司质量/资源成绩。不再派记录夹具/建表优化或大模拟卡。

### 7.98 工程审结后的一次常规真实观察（2026-11-08，已获用户批准）

用户明确答复“批准这一次常规额度真实观察”，授权记录见审核§222，唯一[执行卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-routine-observation-card.md)。只600103.SH现有正式2025年报一次全新章节处理，正式PDF/解析缓存可用，旧语义/受控响应不可加载；官方DeepSeek单路由、120000账本/900秒/16物理含最多2恢复，无银行/十家/后继/追加窗/充值。启动即占用，剩余额度不转新入口；未知费用照原规则记录，不能承诺人民币总额，有价部分沿10元限制。A当前未外呼/未建可发送绑定，初始0/1；B同卡清理/必要窄接入和冻结后执行，不再请批/交模拟准备轮。失败保部分及首断点停，成功由A独立核原文/核心/真实资源，不自计S1或启S2/生产。

### 7.99 常规真实观察失败，收口核心协议与有限恢复（2026-11-08）

[A审核§224](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#224-a审核真实核心仍失败合并收口成稿核验与恢复)核§223及10份回执hash：本次执行1/1，13物理/67272账本/199.205监督秒/费用unknown，核心0，三视图均未成立、有效覆盖0。实际4次schema失败、1次核验length截断；第2/8次相同成功源审被重复发送，形成第二次恢复。卡级恢复拒发后尚有两次真实发送，拒发不等于即时全入口停止。原失败/账本不改，不把剩余资源当新授权，不给S1加分。

唯一[新工程卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-protocol-closeout-card.md)在原owner同窗完成成稿线协议/直接消费者、核验输出容量与业务分组、成功源响应复用和恢复停止，再交原入口完整三视图/有效覆盖/三读及故障限用。真实失败正文或精确缺字段路径未存时明示，不用构造样例冒充原始字节；工程序列仍按常规资源核对，受控成功不作模型或吞吐成绩。最多两次必要共性修正，仍不成停止该组合用于付费，不自动滚动工程或付费微窗。新增真实模型/探针/binding/生产/新公司0；共享配置及历史成绩不动。清理前置/退出finally/交接最小持久证据一套，正式源/首次失败/已用标记和并行保护。

2026-11-09审核§226：`cb58fc58`局部工程接受，整卡未通过。原整链480000/32及每次40合成usage、recovery_policy未接，不能证明120000/16/2合同。A同入口接该限制并叠加缺claims/核验length，8替换/320合成账本/两次恢复后false；直接同页不同成稿条件组逻辑ID相同。只按[原卡§7](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-protocol-closeout-card.md#7-226审核后的同卡末次收尾2026-11-09当前)用剩第2次合并修业务目标身份/父请求、完整§223源规模及常规预算/恢复整链，正常与现实故障均完整交付；仍不成停止，不自动新卡/付费。真实新增0，旧失败/分数不动；清理前置/收尾继续。

2026-11-09审核§228：`68e55ce9`同页目标身份/父恢复及常规限制接通局部接受，A复现11次/88398合成账本/三读true。但测试先过滤c3原未定位合计引文，答案仍带该合计而唯一所引p16片段无该数，受控核验自动pass，证据修复0次，未证明原主要义务和失败状态保全；整卡2/2已用、未通过并结束。15次/96227及149.40秒沿B报告，仅原夹具结果，不作正确保全输入的常规就绪/真实质量成绩。唯一[安全结案卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-evidence-correction-closeout-card.md)限测试/文档纠证和一次必要重验，不改生产追true，不自动第三轮/付费；真实调用/探针/binding0，清理前置/收尾，原失败/分数不变。

2026-11-09审核§230：`66f95815`仅纠测试输入/期望，原c3失败保留、空修复仍false，符合安全收尾，接受结束。B原入口13替换/99506模拟字符账本/75.05秒及三读false复用，A补1短测3.85秒通过。旧业务2/2未过不变，本轮预期false不作新业务失败；旧11/88398和15/96227无完整核心/常规就绪证明效力。

### 7.100 原文锚点到公司三视图的新工程切片（2026-11-09）

A按[审核§230](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#230-a审核纠证结案接受规划责任与原文锚点交付重整)承担长期碎片任务/局部就绪误判的主要责任，结束手抄引文反向匹配/逐错修补旧方案，不继续c3或某页专项。唯一[新工程卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-source-reference-delivery-card.md)在原owner复用Evidence/字符偏移/compact目录，模型从本次已发送原文中选择确定锚点、程序还原精确引用；语义支持/主要条件覆盖仍须上下文核验，不新建来源/重试平台，不重置旧2/2/历史结果。

正常原入口完整三视图/有效对象覆盖/三读及重复表格、错主体表头、主要缺项限用同窗交；正常入口工程验证最多2次、首失败可一次合并返修，仍不成交界停、不自动准备轮。每入口≤120000模拟账本/900秒/16替换含2恢复，实际载荷/usage/未知预留分列，受控不计S1/真实质量/吞吐。真实/探针/binding/新公司/生产0，不启银行/十家/充值/共享配置修改。每轮先清后做/退出finally/必要证据一套后收尾，正式源/首次/并行保护。

2026-11-10审核§232：§231两次正常受控75.16/69.64秒未交完整核心，锚点卡2/2结束未过；请求/账本数未保存，未评估不倒填。自动替身互斥分类把p9主营归产品，不是模型失败；A直接复现未列目录ID仍接受、片段非零offset被归0导致原页回绑失败。仅协议局部保留，不批真实。A单项局部锚点测4.64秒通过不覆盖这些问题，不重跑第三整链。

### 7.101 正确业务输入到完整三视图的独立接入验收（2026-11-10）

唯一[新合同](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-explicit-input-acceptance-card.md)在当前用户要求下明确合并修来源集合/物理坐标硬错，取消自动关键词语义替身，用逐项人工核源的有限完整响应交原TaskService/网关/单writer三视图及有效支持覆盖/三读。不扩锚点/编排/平台，不把测试答案带入生产；原2/2不恢复、原结果不改。先无需建库的直接检查后，本卡仅1次正常原入口；仍不交完整业务即交具体断点停止，不自动第二次或下一卡/付费。

入口120000模拟账本/900秒/16替换含2恢复、65536请求预留/60000字节载荷沿实际绑定，wire计量一致，模拟/unknown与真实usage分列。新增真实/探针/binding/新公司/生产0，不启银行/十家、不充值/改共享配置，S1仍0/12。断言前保实际资源/首断点，失败也先保一套最小证据再清本人库/重复物；每轮先清后做/finally/收尾，正式源/原失败/标记及并行保护。

2026-11-10审核§234：`f87803d6`目录/offset及同段主营产品直接修复局部接受，§233原正常1/1未过结束，13替换/100939模拟字符账本/75.32秒/三读false沿B回执/实现复用。A短检查证明正确角色/采购主张仅因不带源条件就unclear，带同一条件才pass；主张支持/条件覆盖阶段合法分离而测试未适配。人工投入无对象、展望句当current也不齐。现卡§5显式纠合同/业务输入，组件后新增最多1次完整原入口，旧失败不改，不新架构/模型比较；真实0，旧S1/生产不变。失败首断点证据先持久再清库，每轮清理继续。

2026-11-10审核§236：`e6f79f6a`支持/覆盖及投入/当前关系输入局部接受，§235原正常1/1仍未过，13替换/99485模拟字符账本/95.95秒保留。A一次隔离原入口76.201秒复现同13/99485，捕获第9笔角色已pass，第10/11笔只以采购核角色补问，第三次同逻辑拒绝；恢复硬限正确。实际补问将678字经营段裁为前180，自主生产在207，问题证据不支持所问角色。现卡§6显式合并修必要上下文/真实已核候选/有效检查复用及无进展重核，再新增最多1次完整复验，原1/1不退，真实/探针/binding0；不删问题/改pass/加额度，清理和证据保护继续。

### 7.102 受控核心收束后的一次常规真实交付观察（2026-11-10）

2026-11-10授权更新：用户针对下述唯一候选卡明确答复“批准”，[§239](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#239-用户授权工程收束后的一次常规真实交付观察)已登记，本卡生效、初始0/1；B同卡清理/必要窄接入/冻结后直接执行一次，不再等A确认。120000账本/900秒/16含2恢复、官方DeepSeek/无旧语义/无其他公司或后继/unknown费用风险等原边界不变。下文“待批准”只记录授权前时点，不再作为暂停理由；A本轮未外呼或占用B入口。

审核§238：`3577831b`保完整经营段/不无进展第三次核验接受；复用B的61.31秒正常原入口、正文/有效覆盖及三读true证明，A直接短测1项3.99秒通过。工程范围有限通过，结束§7.101，不再局部修补或模拟。精确模拟计数未留存，只有≤16/≤120000断言通过，不补造、不作真实资源成绩；真实语义/泛化仍未评估。

下一[候选卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-post-closure-observation-card.md)拟仅600103.SH正式2025年报一次新真实处理，常规≤120000账本/900秒/16物理含2恢复，现有官方DeepSeek/任务局部非思考及max_tokens、anchor_v1/实际payload身份一致；仅正式PDF/解析复用，禁旧语义/受控响应/银行十家/后继/追加窗/充值/共享配置变更。可靠有价部分10元，价格未知如实unknown，不能承诺人民币总额。**当前未获新批准，入口0/1，禁止探针、模型请求和可发送binding；旧授权全部维持已结束。**批准后同卡必要窄接入/冻结/执行/交接，不另交准备轮；核心成或首断点/任一硬限即止，真实成功也须A独立核源/资源后另裁后续，不自加S1。先清后做、必要证据精确计数/hash一套持久后收尾，正式/旧失败/并行保护。

### 7.103 正式锚点请求契约收口（零外呼，2026-11-10）

审核§241确认§7.102真实观察1/1失败结束：32881账本/5物理/0恢复/99.600监督秒/96.064工作秒/unknown，三视图0主张；不是常规资源或吞吐通过。候选预览4/9/85/16/18/22/92，模型选9/16/18/22/92；这些及续页10—15/26未形成被接受的正文语义。3次Schema失败后源熔断，不以剩余额度续跑。query hash及旧授权不动。

A对冻结同hash的wire代码最小复现：anchor_v1的指令同时许page/quote和只选ID，正式JSON Schema也允许对象，expand_response却报source anchor id required；目录ID可展开。故当前组合不具备自洽契约，不能将失败简单归因模型能力。下一[唯一卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-wire-contract-closeout-card.md)只在原owner合并对齐正式指令/Schema/合法引用与实际消费，源审/修复、成稿、核验直接网关验证后一次交接；复用§237已证完整核心，只有确改消费者才新增最多1次完整替换入口，仍≤120000模拟/900秒/16含2恢复、65536预留/60000字节，不为本地测试放大480000。纯协议说明/Schema改动不机械重跑整公司；模拟不作真实分数。

真实/探针/可发送binding/新公司/生产新增0，不改共享配置、换路由/模型、续§239或提新付费窗。失败回执只补足当前必要诊断，历史缺原文如实未知、不联网补造；不建新平台。B按A/B v3同窗自主P0—P3/直接Review/清理，范围改变或仍无闭环交实证首断点停止，不自动下一局部卡。每轮先核归属清无用物，必要一套结果/资源/hash持久后清本人库/重复物，正式/原失败/标记/并行保护。

### 7.104 契约一致后的一次常规真实核心交付观察（2026-11-10）

2026-11-10授权更新：用户针对下述唯一任务卡明确答复“批准”，[§244](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#244-用户授权契约一致后的一次常规真实核心交付观察)已登记，本卡生效、初始0/1；B同卡清理/必要窄接入/冻结后直接执行，不再等A确认。原120000账本/900秒/16含2恢复、官方DeepSeek/禁旧语义/无其他公司、后继、追加窗或充值及unknown费用风险不变。下文待批准内容为授权前历史；A本轮未外呼/建binding或占用入口。

审核§243：4d823d6e正式指令/Schema/目录消费工程范围有限通过，§7.103结束。A7项直接测试8.61秒通过，并以真实LlmClient替换外传输补源审/修复/成稿/核验4阶段，实际wire与meter 4/4相等；坏对象/未知ID由真实网关Schema拒绝。纯发送合同/诊断变化复用§237完整公司及三读，不再重跑。原选9/16/18/22/92经当前打包器仅本地干计量49264字节、53520预留，枚举未漏计；这不是整公司真实资源证明。

下一[唯一候选卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-anchor-aligned-observation-card.md)待用户新授权，仅600103.SH正式2025年报一次全新真实章节处理，≤120000账本/900秒/16物理含2恢复、现有官方deepseek:deepseek-flash/非思考/max_tokens/anchor_v1，只复用PDF/解析，禁旧导航/条件/答案/检查/受控响应；无银行/十家/后继/追加窗/充值/共享配置变更。可靠有价部分10元，未知费用如实unknown，不能承诺人民币总额。当前0/1未批准，真实/探针/可发送binding0；批准后B同卡先清理/窄接入/冻结直接执行，无第二准备轮，任一硬限/卡级恢复拒发或明确终止断点即止，成功也须独立审核后再裁同版12家。S1及S32/原失败/生产不改，每轮先清后做、一套必要证据后收尾。

### 7.105 可读来源到公司核心的零外呼业务协议重整（2026-11-10）

审核§246：§245一次真实观察1/1失败，11物理/91627账本/1恢复/173.383监督秒/169.245工作秒/unknown，S1与S32不加分。5笔Schema失败占60587账本（66.12%），均缺requested_pages；已接受条件又把主营/产品/公司总额绑到无关表/标题，核验正确unclear/block。故不是只补空数组或加额度可保证成功；A对裸坐标引用的可用性和附加字段硬门槛就绪判断不足，停止同组合付费试跑。

唯一[新卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-readable-source-delivery-card.md)合并交：本请求ID紧邻确切连续原文、保原坐标/上下文且原文不重复全文发送；普通full_context源审requested_pages可省但只代表无新增建议，page_map选页仍必填，既有必要未读/语义载荷/有效支持覆盖不放宽。正式网关/实际wire/计量同版，原TaskService/单writer完整三视图/三读及错误绑定/主要未读限用同窗交。先直接检查，正常受控最多2次，仅首失败可一次合并返修；每次≤120000模拟/900秒/16替换含2恢复、65536/60000，仍不成交实证边界止，不自动续卡。

本卡新增真实/探针/可发送binding/新公司/生产0，无共享配置/模型路由切换/充值/后继付费；原§244用尽/失败不改。B按A/B v3同窗自主P0—P3/直接Review/清理，成功仍工程不计S1。每轮先核归属清无用物、一套最小必要证据含精确资源/hash持久后finally清库/重复物，正式源/旧回执/标记/并行保护。

### 7.106 可读原文后的真实核心交付（待新授权，2026-11-11）

[A审核§248](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#248-a审核受控核心收束转有止损的真实交付)：§7.105第一次11替换/109636模拟账本失败，第二次完整核心/三读通过（61.83/64.46秒），仅有≤16/≤120000断言，无精确成功账本；正常入口2/2审结。A短测8项通过，真实客户端仅替外传输接受缺requested_pages的有据正文且wire与计量一致；上次所选五页35715字节/39971预留仅为单包干计量。修复提示仍指向已删除目录，纳同一交付卡发送前短检，不另派补丁卡。

[唯一候选卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-readable-source-real-delivery-card.md)拟只在同卡就绪且用户另行批准后，600103.SH全新真实章节处理一次：≤120000账本/900秒/16物理含2恢复，官方DeepSeek，禁旧语义/其他公司/追加窗/充值。费用unknown风险及可靠有价部分10元原边界不变。当前0/1，零外呼/探针/可发送绑定；真失败交实际结果及路线止损裁决，不自动返修或再申付费。真实成功仍独立核源/资源，S1/S32不自动改分。每轮先清后做，权威证据和精确计数持久后收尾。

### 7.107 核心义务优先的零外呼公司交付重整（2026-11-11）

[A审核§251](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#251-a审核停止末尾补角色策略以完整核心义务重整交付)：§250真实1/1失败结束，16物理/109878账本/0恢复/263.994监督秒/260.328工作秒/unknown，次数先用满；17,641账本的一笔成稿length，不是供应商超上限。第7笔已用50,381、余69,619及9次，源中采购/自主生产/直销已存在但均major=false，被现有成稿major过滤排除；后续产品细项展开，角色/输出补问落到最后。已有主营/产品/公司总额是实际增量，但不等于三视图可用，S1/S32不加分。

唯一[新卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-obligation-first-delivery-card.md)在原owner替换末尾补问/逐组展开策略：以三视图未答核心义务决定下一包，major不作免答开关；已有可信部分和覆盖复用，同义细项合并但主要条件不删，有限输出/截断恢复和实际请求槽统一围绕核心。不得重建全量虚拟尾额锁正文、扩大预算、按公司/页码写分支或强行提升角色。§250 12+24真实源条件原分布（包括major=false）及截断故障从实际选择接点贯通到原TaskService三读，不能再用角色全标major=true的理想夹具代就绪。正常/首次成稿length两条常规受控链完整，最多2次合并共性修正仍不成交边界止，不自动下一局部卡/付费。

新增真实/探针/可发送binding/新公司/生产0；每验证仍≤120000模拟/900秒/16替换含2恢复、65536/60000，未知及实际来源分列，不折算真实吞吐。B按A/B v3同窗P0—P3/Review/清理一次交接；正式源/旧失败/hash/标记/并行保护，每轮先清后做、必要结果与精确计数先持久再finally清本人产物。

### 7.108 先展示三家公司：最多三轮效果样稿（用户改向，2026-11-11）

用户明确要求先跑几家看内容，再决定必须/可选，3轮内见效果。故[新卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-three-round-preview-card.md)立即替代§7.107工程收口：固定青山纸业、浦发、上汽现有2025年报，展示门槛不再等完整三视图/覆盖/S1通过，原可信/未核状态和缺项照留。历史真实内容预览已附，不能冒充本轮新跑；第一轮交第一份本轮真实样稿，第二轮交齐三家，第三轮只按用户反馈定栏目并结束，可提前交齐，不得第四轮。

本次“先跑几家”按3家有界样稿试跑执行：每家1次、60000账本/600秒/6物理含1恢复，整卡180000/1800运行秒/18物理含3恢复，现有官方DeepSeek，不充值/改共享配置/扩第四家；有价部分每家10元/整卡30元，未知费用如实unknown、不承诺人民币总额。B同卡沿原owner样稿模式短验证/冻结/生成/保存/展示/清理连续执行，无须逐家请批；服务失败保实际部分，不自动补窗。S1/S32原成绩与生产/交易权限不改，效果展示分母3与正式验收分开。每轮先清后做，用户样稿/引用/计数先持久可读再清本人垃圾。

### 7.109 v9人工有源底稿与章节集中阅读（2026-11-11规范对齐）

本条取代§7.108作为当前工作顺序，不是旧三轮卡的第4个付费窗口。原三份尝试均已占用；原预算、首次结果、S1/S32和生产边界保持历史，不迁移未用余额。A下一业务交付是从上汽正式2025年报直接整理的一份八要素人工JSON底稿及人读版，章/节/页与所选来源包均可追溯；正文信息主次和来源集中取舍先由用户可见底稿检验，不让B的接入工程拖住这份交付。

开发通过条件为：参考JSON/人读版同源；选择的是目录/正文标题界定的有效章节而非固定页数；输入仅所选章节及必要表格续页；数字有主体/期间/单位/表头；缺项与未读范围具体；同结构抽取和渲染能沿原owner消费。八项中前六项主动求实质内容，后两项按重要披露补充；非主要缺项不要求补满，已知错误不得可靠发布。所选章节内的参考对照不等于全报告召回，人工/受控结果不加S1分数；§4—6正式可用、抽审和扩样门槛不追改、不拿来挡基础底稿展示。

本条新增真实模型调用、探针、物理请求、恢复、可发送绑定及费用额度均为0；人工读源/离线准备与将来的真实模型试验分开。异公司对照拟用浦发既有正式报告（已知样本，不称未见）；必须在人工参考和输入/结构就绪后再取得新的来源/版本/路由/请求数/usage/时间及费用授权，不能套用旧60000或120000余额。现阶段仅文档对齐，不启动代码实施或调用；详细下一阶段职责、范围和停止条件见[章节底稿卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md)。

## 8. 唯一验收进度表

2026-11-12用户另明确批准6.BH仅同方既有真实候选最终再核，1/1完成：新调用1物理/27631实际usage/0恢复/unknown、169.537业务秒/33.960准备秒；4候选获接受，3替换/1新增/34独立事实原样保留，原TaskService三读一致。原初核/修订44780+13802 usage为继承历史，不计本次新调用；证据hash/所选原页坐标与主要修改独立核实。属于真实跨窗口接续完成的一份底稿闭环，不是新三阶段端到端首发、全37条准确率/S1/生产放行。6.BF原0/3、6.BG原1/1失败均不改，后继不自动授权，见[交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-closure-result-20261112.md)。

2026-11-12用户最新继续指令授权6.BG仅同方原底稿一次新真实校准（不是新公司/盲测/S1）：已有公开材料对Scorpio/Grok与官方DeepSeek的限定外传许可；准备/网络/初始化完成后开始1800秒业务计时，至多初核/修订/再核3逻辑、6物理含整卡3恢复且每逻辑1、3000000保守账本、620秒逻辑/300秒物理/16384输出/1000000字节，有价1000元、unknown如实。到限无后继；真实修订须经再核并原入口三读，独立核主要修改，不要求次要字段补全。实际已用1/1失败：准备30.360秒单列、业务618.939秒、2物理/180564未知预留，初核两次client_attempt_timeout，无语义响应，三读failed一致；不复活总余额或清逻辑恢复记录。仅旧真实候选再核方案待新批准，原6.BF/S1不改。具体结果由审核§264接续，先清后做/证据持久后清库，不启生产。

2026-11-12用户批准6.BF：在原workpaper owner实施一次高阶/高思考读原文复核、错误事实局部隔离、一次定向修订及一次再核。以已有中视/美尔雅/同方底稿显式existing_draft校准，每家最多3逻辑、24物理含4恢复/每逻辑2、3000000保守账本、1800秒，单请求620秒/16384输出/1000000字节，有价部分1000元、无价unknown，并发≤3。原始结果不改，不算新抽取/盲测或S1，模型reviewed不代正式可信。当前先验证发现/修订/拒绝/保独立正文与原入口三读，错误保限用，不扩样或无限付费修补；精确结果见本轮交接§263及权威新run回执。

6.BF实际：3/3运行、完整真实纠正0/3；11物理/830355保守账本，其中已报告usage58582、未知预留771773，unknown费用。中视/美尔雅初核超时，原入口三读限用；同方初核4问题/修订4候选但再核deadline失败，真实query未留，诊断重建单列不冒充真实三读。工程31项直接正反验证通过，仍非模型闭环成功，6.BF4未完、不追加本轮窗口，详见[实测](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-review-observation-20261112.md)。

2026-11-12有限接续（§262）：6.BE新增林海/大名城2/2真实workpaper，5物理/127202实际usage账本，费用unknown，林海一次schema恢复计入；二者目录/正文都由官方DeepSeek完成。两个原入口三读与43页来源坐标/51份Evidence、模型回执一致，主营/产品/经营/收入均有实质内容；大名城保净额结转与实际收支口径。其已发主营表无明确内部抵销行，不能称抵销漏项已真实解决。6.BC—6.BE合计6份开发底稿/16物理/349453实际usage，仍pending，S1/S32及生产不变，不再扩样；下步只复用适用已读表小验证，不为同方重开整公司窗。

2026-11-12模型归因及内容接续（§261）：6.BC/6.BD新增开发4/4真实非空底稿（中视传媒、美尔雅、开创国际、同方股份），11物理/222251实际usage账本、费用unknown；无同源后继。选章/正文按实际成功网关响应分开绑定model/source/hash/scope/版本，已覆盖DeepSeek选章→Gemini正文的真实池换源，旧缺项未知不改原件。四份均原入口三读一致、50页所存源坐标重提及JSON/Markdown同源，原始事实不等于正确数。模板阈值、列/分母、采购推断、事件时点、板块抵销遗漏的已知问题在[观察核对](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-model-attribution-observation-20261112.md)限用，仍pending，S1仍0/12、无正式规模或生产放行；供应链缺项不失败。下一优先收敛主要板块/口径与实质可读内容，不建模型评分平台或追加本次四家补句窗口。

2026-11-12实施更新（§258）：v9参考1/1、两种行业真实底稿2/2已交，当前6.BA开发范围结束。主交付上汽49事实/31数字、浦发26事实/15数字，均由相同JSON渲染且三读一致；全报告召回/全量逐事实准确率未评估，不加S1。开发累计八个已持久入口23物理/1,837,166保守账本，其中供应商已报告usage合计452,182、9笔用量未知按预留保留，费用unknown；不是常规成本达标。两份早期零结果、两次模型/路由故障、一份金额带单位格式故障均保留，成功结果不被后续失败覆盖。下列§257“人工0/1/异公司未授权”为其冻结历史时点，不是当前待办。

2026-11-12供应链接续（§260）：新增开发3/3真实非空画像，基础事实51/58/35，可选供应链原始事实8/11/5；7物理/174596实际usage账本/费用unknown、一次JSON恢复已计。全部三读及源坐标一致；已知青山行业/计划/主体误归在阅读说明限用，不计全面正确或S1分数。供应链缺项非失败新政策生效，旧合同分数不重算；6.BB完成，未开正式S1/S2或生产。

此表由A负责阶段裁决、B补实际回执，每次阶段交接更新；S2每5家、S3每20家形成一次检查点，不增加逐家公司审批。阶段结束或预算/底线阻塞立即报告。样本变更、失败原因和首次/补救成绩只链接原证据，不复制巨量制品。不能用任务勾选百分比冒充产品完成率。

当前裁决（2026-11-11，规范对齐§257）：原三家样稿尝试3/3已用，模型成稿1/3；青山4物理/31996账本，浦发0模型（绑定页数缺失），上汽2物理/13694账本仅源审未成稿，合计6物理/45690账本、费用unknown，三份尝试与原结果不追改。本次新阶段人工底稿0/1、异公司同结构真实观察0/1（仅计划，未授权），唯一顺序按§7.109/章节底稿卡；文档同步不证明交付，不新增模型/探针/可发送绑定/旧窗口/生产权限。S1仍0/12、S32原值不改；每轮保必要来源/结果/精确计数后清本人过程物。

下表是**新路线唯一活动进度表**。历史样本约70家只供开发和回归；S2准备完成数不是执行完成数。

| 阶段 | 冻结/目标 | 首发观察 | 首发/补救后可用 | 质量及成本 | 下一步 |
| --- | --- | --- | --- | --- | --- |
| L0/L1真实LLM开发 | 四类4家核心成立；浦发次要冲突已安全退出 | 首发4/4；正式后继均已结束 | 首次失败保留；补救4/4可用，A2对进入S1的放行已生效 | 歌华4864778/277、旧B2的6503151/404保留；新增任务结束3196338账本/245物理/37恢复，费用unknown；不称常规成本达标 | [审核§115](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#115-a审核安全稿成立直接执行s1)：不再追加四家收口，B2余25物理不用 |
| S1原正式组及后续开发（已结束） | 固定原12家；首发f07caac2、后继fac11cdf | 首发12/12，唯一后继12/12 | 原自动可用0/12，完整独立评分未完成；600103已知修复样本核心接受，不折算正式1/12 | 原正式累计17,671,859账本/1,071物理/18.45监督小时；D2至D9b另2919015/232物理/20恢复/至少13346.401411秒；C1含后继另179312/8物理/1547.334153秒；S16加§17另291859/14物理/2恢复/约1847.49秒；§19—§22另193784/15物理/0恢复/1021.274216秒；§23另87933/5/411.022778秒；§28另108723/7/509.355432秒；§30+§31另149562/10/717.860915秒，恢复0；费用unknown，模拟不混入，常规效率未过 | [审核§181](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#181-a审核单公司真实核心闭合转同版回归并承担规划责任)：停止旧造纸/银行局部续窗，原失败保留，转下行同版新组 |
| S1章节同版新组（§32已止损） | 固定同12家，实际先600103/600000；代码/源/合同已冻结 | 2/12，余10未执行 | 程序核心0/2；独立可用0/2；无补救 | 实际223671账本/13物理/0恢复/1114.939秒，费用unknown；两家未超120000/900/16，但核心交付0/2 | [审核§183](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#183-a审核32止损正确核心优先与资源准入仍未实现)：按止损停组，原S1/§31不混算 |
| S1章节核心优先重整（§33方案结束） | 原局部缺陷关闭，正向核心/准入不成立 | 新真实调用0 | 新核心0；独立待审0；不形成公司成绩 | A复跑3短测8.67秒；16份持久文件hash成立；480000受控true不作成绩 | [审核§187](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#187-a审核关闭局部缺陷结束旧准入方案不放行真实运行)：停止同根因返修，保局部成果 |
| S1核心证据包与准入替换（§34结束） | 工程有限通过：首源可按剩余额度重包，固定8对象协议链成立 | 新真实调用0 | 不计S1公司数；真实语义/效率未知 | A4短测14.29秒通过，复用88.42秒受控入口，非吞吐成绩 | [审核§189](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#189-a审核34工程有限通过结束模拟转一次常规真实观察待授权)：停止模拟，转新真实方案授权 |
| 常规额度新方案开发观察（§35已结束失败） | 600103正式PDF一次全新真实处理 | 1/1，核心0 | 独立可用0/1；不折算S1/S32 | 63232账本/5物理/393.144秒/0恢复/unknown，5次输出超声明；必要源未齐、总额错误已隔离 | [审核§192](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#192-a审核35失败终结先分清程序与模型责任并逐轮清理)：停止该组合付费试跑，不续窗 |
| 执行链归因与实际输入返修（§36结束） | 已挑战主体/字段/截断及清理接受；旧全量尾额不可执行 | 新真实调用0 | 不计公司数；无新业务交付 | A7短测9.50秒；三根清后字节已核，释放为B报告11412841 | [审核§196](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#196-a审核364局部成果接受旧尾额策略结束)：结束策略，不再p13差额返修 |
| 按实际请求交付公司核心（§37结束） | meter/wire及固定核心协议、活动尾额退出/11条件已用轨迹工程有限接受 | 新真实调用0 | 不计公司分数；不作真实质量/资源通过 | A5短测11.81秒；导航/正文later0；94秒固定三读复用 | [审核§200](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#200-a审核375直接阻塞关闭结束工程收口)：结束工程收口，不再离线修补 |
| §38常规额度真实观察（已结束） | 仅造纸独立新处理一次，官方DeepSeek/禁旧语义 | 执行1/1，核心0/1 | 独立待审0；不评S1 | 2137账本/1物理/0恢复/69.264秒监督/65.804秒工作/unknown；导航空正文 | [审核§203](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#203-a审核38失败流式响应解析结束付费试跑)：结束真实观察，不续同路由 |
| §39流式响应诊断（已结束） | finish/usage/流摘要及已测失败分类有限接受 | 0调用 | 不评公司；S38不改判 | A8测试6.61秒；query/budget hash未变 | [审核§205](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#205-a审核39诊断工程通过转显式非思考调用模式)：结束日志方向，转调用模式 |
| §40显式非思考模式（工程已结束） | `449bdb67`任务局部参数接通，§41四响应非空/stop/无reasoning可见 | 本节0调用 | 不计公司分数，不追改§38根因 | 已核工程回执与S41分开 | [§206交接](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#206-b交接40本任务官方deepseek显式关闭思考)，不再模式准备 |
| §41非思考真实观察（已结束失败） | 一次新处理，三条部分正文成立，核心未齐 | 执行1/1、核心0/1 | 不计S1，独立待审0 | 16370账本/4物理/0恢复/89.714秒/unknown，未用满也未收束 | [审核§208](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#208-a审核41真实部分成立单遍章节交付策略停止)：停止单遍策略，不付费补句 |
| §42公司核心缺口闭环（未通过、已结束） | 新同页问题/未读角色源局部接受，正常公司收束未交 | 新真实调用0 | 不计公司分数 | A1项14.90秒；原响应后empty负例不代表正向闭环 | [审核§210](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#210-a审核42局部修复接受闭环未交按卡停止)：按约结束方向，不滚动准备卡 |
| B43公司整稿有限阶段（未通过、已结束） | 原入口/公共网关/单writer/三读接通；原假完整风险已撤销 | 模型/探针/binding0 | 主验收未通过，安全收尾接受，不计S1 | B两项反例复用；A唯一干净正向77.14秒通过；真实核心/资源非本卡成绩 | 原条件未决仍false、保合法部分；停止B43，不重置次数或付费 |
| 源审纠错后的公司核心（工程有限通过，已结束） | 原条件最新有效覆盖、统领表头/多页修复及正确限用成立 | 新真实调用0，共性修正已用1/2 | 工程通过，不计S1/真实语义 | A前两项通过后组合超时、错表头单项84.73秒通过；6项记录分支直接检查通过，非真实资源成绩 | 停止模拟/局部准备，转下行已批准一次真实观察 |
| 源纠错后常规真实观察（§223已结束失败） | 仅600103.SH正式2025年报全新章节处理 | 已用1/1；无后继 | 核心0/1；有效覆盖0，不计S1 | 67272账本/13物理/199.205监督秒/2恢复/unknown；4次schema失败及1次截断，拒发后仍有两次发送 | [零外呼收口卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-core-protocol-closeout-card.md)：整公司成稿/核验/恢复同窗修通，不启银行/十家或追加付费，每轮清理 |
| 正确输入的公司收束（§237工程结束） | 原TaskService/公共网关替换传输/原writer | §6新增正常1/1，受控完整三视图 | 工程范围有限通过；不计S1/真实语义 | B调用61.31秒/整段65.04秒，≤16/≤120000断言通过，确切模拟计数未保留；A短测3.99秒 | 结束模拟/局部修补；真实资源未评估 |
| 工程收束后真实交付观察（§7.102结束失败） | 仅600103.SH，禁旧语义 | 已用1/1，核心0 | 三视图无主张，不改S1/S32 | 32881账本/5物理/0恢复/99.600监督秒/96.064工作秒/unknown，未达资源硬限 | 原结果保护，不追加；按审核§241修正式请求契约，不据此判模型能力 |
| 正式锚点合同（§242工程结束） | 指令/Schema/合法ID与消费一致 | 本轮真实0；§237整链复用 | 工程有限通过，不计S1 | A7项8.61秒，实际传输替换6次含4阶段，meter=wire；选页源请求49264字节/53520预留仅干计量 | 结束工程；不作模型/真实吞吐成绩 |
| 契约一致后真实观察（§7.104结束失败） | 仅600103.SH新章节处理，禁旧语义 | 已用1/1，核心0 | 2条unclear、产品/供应链0，不计S1 | 91627账本/11物理/1恢复/173.383监督秒/169.245工作秒/unknown | 停同组合付费；保失败，转§7.105零外呼业务协议重整 |
| 可读原文真实观察（§7.106结束失败） | 仅600103.SH正式2025新处理 | 已用1/1，核心0 | 主营/产品/期间总额已有部分；产品暴露/供应链未齐，不计S1 | 109878账本/16物理/0恢复/263.994监督秒/260.328工作秒/unknown；第8笔2500输出length | 不续窗；只转§7.107核心义务优先零外呼重整 |
| S2第一组（6.DS已结束，未通过） | 固定20家/60基础问，代码/源/提示/接线冻结 | 20/20名额已用，未启动0 | 16有内容；完整候选至多14/20，非已通过14家；无补救新入口 | 基础宏召回最有利上限75%<95%；99%未评/未通过；227对象有限独核，88物理/2532366账本含273814未知预留/unknown费用 | [唯一结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-first-result-20261118/result.md)：先离线修共性入口/章节转录/JSON恢复，不自动确认组、S3或生产 |
| S2失败确认组（6.EA已结束，未通过） | 固定20家/60基础问；唯一确认机会已使用 | 15/20实际启动，5因连续高阶空响应停派未启动 | 15非空；14有限基础描述有源支持，不等于正式可用数；无补救新入口 | 核心宏召回最有利上限75%<95%；正式99%/400补充未评完；254有限独核、48修订全核 | [唯一结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-confirmation-result-20261119/result.md)：本S2方案结束，不补五家/第41家/S3/生产；停止适配器漏计偏差与原失败保留 |
| S3研究试运行 | 0/100 | 0/100 | 未评估/未评估 | 未评估 | 仅S2通过后准备 |
| S4全市场 | N按启动时点冻结 | 未启动 | 未评估/未评估 | 未评估 | S3通过后按§9授权，状态/技术交付/抽审质量分别核 |
| 行业增强 | 未选择行业包 | 0/6未见验证 | 未评估/未评估 | 未评估 | S3后有实际需求再立卡，不阻塞通用发布 |

<details>
<summary>旧规则路线历史记录（保留既有在途更新，不是新路线执行授权或当前进度）</summary>

以下文字是切换前的记录，其“下一动作/冻结/授权”只描述旧时点；后续由上方活动表和任务卡接续，不据此运行。原始失败及修复回执仍作为历史证据。

基线：2026-10-16；原始/补救结果并列。A已对v61 S0及S1冻结核心范围有限通过；当前仅授权S2执行前冻结，正式运行0次。

| 阶段 | 已冻结/目标 | 首发已观察 | 首发可用 | 补救后可用 | 已审准确率/宏召回 | 未处理底线外放 | 状态与下一动作 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 历史开发材料 | 68家历史＋当前2家 | 历版累计约70家 | 不跨版本汇总 | 不跨版本汇总 | 不作为盲测成绩 | 不作全市场声明 | 仅供开发和选12家回归 |
| S0 当前两家 | 2/2 | 2/2，原失败保留 | 原始失败不改写 | v61在声明范围A有限通过 | 350/350；729/729唯一对象；4/4歧义；44/44负例；数字0 | 范围内0；四条服务分类已屏蔽 | [v61交接](../../openspec/changes/archive/2026-12-28-deliver-company-profile-m4-v59-unseen-small-batch/review-submission.md)；后继2/2已用尽，不归档、不扩大授权 |
| S1 历史回归 | 12/12核心合同 | 原始12/12已运行 | 原始10/12核心通过、2失败 | 修复后同版12/12核心通过 | A独立16 passed＝12家公司＋4直接边界；不代表完整画像验收 | 原两失败已局部修复；范围内无新增P0/P1 | [原始10/12](../../openspec/changes/archive/2026-12-28-prepare-company-profile-s1-s2-bounded-acceptance/s1-core-regression-results.json)、[修复后12/12与A回执](../../openspec/changes/archive/2026-12-28-prepare-company-profile-s1-s2-bounded-acceptance/s1-repaired-core-regression-results.json)并列；A核心范围有限通过，仅可S2冻结 |
| S2 第一组 | 20/20执行前材料冻结，待A审核 | 0/20 | 未评估 | 未评估 | 未评估；221正向＋45负例是源合同，不是成绩 | 未评估 | [唯一审核入口](../../openspec/changes/archive/2026-12-28-prepare-company-profile-s1-s2-bounded-acceptance/review-submission.md)；名单/候补、20份PDF hash、178核心及续页布局、合同/种子/代码/10切片预算冻结；业务运行授权0次 |
| S2 失败确认组 | 0/20，上限一次 | 未授权启动 | 未评估 | 未评估 | 未评估 | 未评估 | 仅第一组失败、根因修复及回归后使用 |
| S3 研究试运行 | 0/100 | 0/100 | 未评估 | 未评估 | 未评估 | 未评估 | 仅S2通过后准备；非生产授权 |

</details>

每个执行卡的单一交接入口至少提供：名单及分层、实际版本、原始/补救两列成绩、分公司分级、底线错误及处理、限用/隔离原因、已核范围与样本量、运行/人工成本、已用尝试、下一检查点。A给出通过/未通过和剩余数量，禁止不带分母的“全部通过”。

## 9. S4全市场落地与日常容错

S3达标是样本内受控研究能力，不是几千家公司已达标；固定分层20/100也不是统计随机样本，不宣称全市场99%准确率。S4是必要产品终点，另行明确研究发布/生产任务授权，仍不启用DCF、交易和无依据价格敏感性。

1. 冻结时点全A股名单N及可得正式报告。所有N家公司100%有版本/处理状态；缺资产仍留N分母，走既有获取链，不能无限等待。相同版本已处理成果可复用但不算新的盲测。
2. 经批准按首波100、次波500、其余每波≤500运行；不要求全市场逐家人工冻结条件或验收。并发受现有provider配额、队列/机器容量约束，先实测再设置，不造新调度平台。单公司失败不终止其他公司，续跑不重复已完成相同工作。
3. 首次全量目标在启动后14个自然日内使N家公司全部具有终态或具体待资产说明；不是全部资料齐全。技术交付率＝得到持久化可查询分析结果（可用或限用）的公司/可读有效报告公司，须≥98%；仅任务报错/隔离状态不计交付。对全部N同时报告资产可得率、真实分析覆盖率及未交付数，禁止用可读分母隐藏缺资产。
4. 每波在观察前冻结随机种子，分层抽至少20家公司（不足20则全查），其中包含未复用新分析；每家核三视图核心与至少20个补充对象/不足全查。人工独立判断、同类错误扩查和分级定义沿§3–5。该波抽审首发可用率≥90%、补救后≥95%、核心宏召回≥95%、已审准确率≥99%、无已知底线错误外放；完整报告样本量/各层偏差，不把机器自评可用率替代人工实测。
5. 自动标记的可用/限用/隔离数量与人工抽审等级分开。失败或有冲突的核心项默认限用/隔离；对可单独屏蔽的次要错误只屏蔽事实与依赖答案。机器无法识别的错误仍可能存在，抽审只是有界检出，用户可反馈具体来源，由既有问题记录触发同类型追查和受影响scope后继更新。
6. 每家公司正式补救最多一次，人工活跃补救≤30分钟；每波需人工补救公司≤10%，超限视为共性能力缺口，停止扩大。已知底线错误立即停止受影响结论消费并扩查；样本质量不达标先停下一波、最多两次共性修复，最终一次同版复验仍失败则保留可靠部分、明确不支持的范围，不继续全市场发布。
7. 每波运行前按实测均值/P90、N/剩余量、并发及供应商价格计算日期/费用；累计费用上限必须明确授权，单公司仍沿§7。14日目标或预算不可达时先出资源/范围裁决，不自动加机器/费用。日常增量只处理新/更正的有效报告及受影响scope，目标为资产可用后P90≤24小时完成分析，单公司硬上限及失败补救不变。
8. 达到状态覆盖、技术交付、抽审质量、成本/时效和恢复验证，才可对具体N、版本及抽审范围声明全市场研究服务已交付；留下所有限用/隔离说明。不得将未解决的报告写成完整可信画像。

## 10. 行业增强验收

通用S3通过后才按[任务卡6](company_profile_delivery_plan.md)选一个实际有需求的行业包，不成为全市场基础前置。每包最多3项新增指标，4家开发＋另6家未见验证；增量已审准确率≥98%、核心增量宏召回≥90%、至少5/6可用、已知底线错误零外放。未披露/不适用可正确表达，不造数据；最多两次修复仍不达标停用增强，保留通用基础。该6家不能再充当S2/S3未见样本。
