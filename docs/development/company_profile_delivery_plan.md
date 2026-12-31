# 公司画像交付路径与开发任务卡

2026-12-28 **[Phase 1 结项：S4 全市场 5,275/5,275（100.00%）交付、OpenSpec 归档与临时产物清理完成](company_profile_phase1_summary.md)**：Phase 1 全市场 2025 年报自动化公司画像交付全部收口——最终覆盖 **5,275 / 5,275（100.00%，0 缺漏）**有效 A 股年报，研究库 `/home/python/Quote/data/research/company_profile_research_v1_20261123` 含 **5,278 家**已审公司、**12,070 份** V3 JSON、**206,560 条**主事实与 **234,453 项**指标（非空率 **98.26%**），衍生只读索引 `company_profile_read_index.sqlite3` 实时同步。全量完成态 OpenSpec（含公司画像 7 项及其他子系统 75 项，共 82 项）已归档至 `openspec/changes/archive/2026-12-28-*/`，公司画像 delta specs 已合入 `openspec/specs/`；历史实验目录、旧批次 `runs/`、`QuoteBak` 临时文件与 `.orig` 残留已按安全清单清理（严格保留主生产语料库、生产 DB、活跃缓存/日志及单测引用基线）。历史任务卡与成绩保留不改写；Phase 2（跨年度增量更新）另立新 change 启动。

2026-12-10 **[6.HM S4 全市场前置收口与 Telegram 批量任务集成收口（PASS 6.HM）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s4-preflight-telegram-batch-20261210/result.md)**：完成纯零原生文本扫描 PDF 识别（`300773.SZ` 0/209 页实测标为 `ocr_required`/`document_ocr_required`）、`v5` 银行合并/母公司与销售模式提示微调、单一权威全市场批量应用服务 `research/company_profile/batch_service.py`（并发 16、PDF workers=4、轻量幂等跳过、单家成功自动清理临时 checkpoint、原子 `batch_progress.json`、结构化进度日志、每 30 分钟/50 家 Telegram 推送、熔断与 `/stop` 断点续跑）及 Telegram `/run company_profile_annual_batch_sync`（`manual_only=true`，绝不自动定时调度）薄接入。Ruff 0 错、`64 passed`；现网离线 `dry_run=true` `8.90s` 实测有效候选 5,277 家 / 跳过已有 139 家 / 待处理 5,138 家（0 LLM 调用）；`QuoteBak` 0 残留，主 139/649、`13_llm.json`、旧成绩及既有 dirty 完好。下一步由用户在 Telegram `/restart_system confirm` 后按需手动执行 `/run company_profile_annual_batch_sync dry_run=true` 或全市场触发。

2026-12-10 **[6.HL S3 固定 100 家全新未见新股同版本自动化验收正式通过（PASS S3）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s3-prospective100-20261209/result.md)**：固定 100 家严格未见 2025 年报（30/30/20/20；沪 44 / 深 42 / 北 14；30 申万一级行业；0 重叠）以同版 `540b63a5`（`v5`）完成 Wave 1（8 家并发 8）→ Wave 2（92 家并发 10，稳态 **21.91 家/小时**，总活跃墙钟 5.10 小时，100/100 `qef=True`、0 recoveries、`v5` 非 null 率 97.89%）与离线/实跑断点续跑及同版幂等验证。A 角独立对照原 PDF 全核 4,395 条事实：**首遍完全自动可用 93/100（≥90%，四层 93.3%/93.3%/85.0%/100.0%）、核心召回 293/300（97.67% ≥95%）、准确率 4,387/4,395（99.82% ≥99%）**；4 家有界自动重试（0 手写）后 **补救后可用 97/100（≥95%）、其余 3 家限用并屏蔽全部 6 条底线错、已知底线错误外放 0 条**。总账（含外部调度器 `annual_report_correction` 1 行守卫误判中断 9 次与 4 家补救）1,355 物理请求 / 5,142 万保守 token / 费用 `unknown`；445 份原件归档（8.98 MB）并清 `QuoteBak` 837.12 MB，主 139/649/`13_llm.json`/dirty/生产 `not_authorized` 未触碰。**S3 正式收口**，下一步向用户汇报并请示 S4 全市场（5,400+ 家）授权与前置轻量收口方案。

2026-12-09 **[6.HK S3 前置定向优化与并发寻优收口（PASS 6.HK）](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/result.md)**：完成显式 `v5` 指标保真策略、6 列比较期摘要表跨行折行修复（178 源核/单测 + 60 `6h*` 回归 0 失败）、本地 PDF `workers=4` 最优并行基线（151.07 页/秒，100 份约 2.4 分钟）及 S3 托管批量执行器 `hosted_batch_runner.py`（并发 1–12 + 错峰启动）。4 家诊断样本 `v5` 联网实测 **4/4 成功、0 失败、0 recoveries，可计算非 null 指标由 0/121（0.0%）跃升至 248/248（100.0%），`000425.SZ` 86/86 完整落盘、`000400.SZ` 地区指标误标归零、0 基准错**；原始证据已唯一归档并清 `QuoteBak` 临时运行物，S2 旧分/主 139/649/dirty/生产 `not_authorized` 保持未触碰。下一步直接转入 **`6.HL`（S3 100 家全新未见新股盲测验收）**。

2026-12-09 **[6.HJ 固定 20 家同版未见盲测（S2）正式通过并收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-prospective20-20261209/result.md)**：固定 20 家全新未见 2025 年报（制造 6 / 服务 6 / 金融 4 [2 银 + 2 券] / 多业务 4；沪 9 / 深 9 / 北 2；16 行业；0 重叠）以同版 `seal_sha256=4b5916d2...`（v11/v19/`semantic_boundary.v2`/`owner-binding v2`）并发 4 连续完成：**20/20 成功、0 失败、0 recoveries、20/20 `query=fresh`**，耗时 10,167.09 秒（2.82 小时，7.08 家/小时），247 物理请求、9,174,291 保守 token（费用 `unknown`），本地 PDF 解析仅 85.10 秒（4.25 秒/家，<1% 耗时）。A 角独立对照原 PDF 全核 904/904 可见事实：**首遍完全自动可用 19/20（0 补救）、核心宏观召回 59/60（98.33%）、审核准确率 903/904（99.89%，最严保守 899/904=99.45%）、基准错误放行 0 条**，全部 S2 门槛一次通过。371 项原始执行证据已唯一归档（8.29 MB）并清本轮 `QuoteBak` 临时运行物，主 139/649、旧成绩、既有 dirty 与生产 `not_authorized` 均保持未触碰。**下一步**：进入 S3 前置定向优化（修 `000425.SZ` `raw_value` 带单位拼接误隔离、提升 `value` 非 null 覆盖率与地区指标 `unclear` 约束、评估并发 8–12 + 本地解析有界进程池与 reasoning token 提速），验证无回归后推进 **S3（100 家全新未见新股）**。

2026-12-08 [6.HI实效执行/独审及冷修收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-semantic-policy-four-validation-20261208/result.md)：第一创业两全文否定真实收窄并终核，保隆两行业scope/9指标真实限用；12正确对照全保留。江苏分部原文/天健收入政策补出21条有源解释，余缺/单位限制保留。3链完整/保隆编号消费1失败不改，终态后新V2只离线修新增ID命名并8直接兼容通过，无追加调用或主139649写。4稿/15读次/187当前内容隔离交，23物理613050账/unknown、99原件＋316继承核hash后清约39.3MB；本卡不再追尾窗。下一正式20/100需明确新方案与授权，既有研究API继续可用，不回算旧分或自动生产。

2026-12-08 [6.HH合并卡已交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-semantic-boundary-api-delivery-20261208/result.md)：A冻口径/独审，B1原owner显式semantic_boundary.v2及互补补读/15定向验证，B2原writer-reader预演和幂等/10边界；A已精确追加48至主研究139家649文件，并核实际LAN20详情/批量/目录全等，原119投影/601字节保护。0新LLM/重启/配置或自动生产，普通缺项及原限制随API可读；旧HG98.89%/31/33不改，离线接线不称模型理解已提升。下一仅针对具体研究需求或有可检验改进的有界语义验证，不重跑整组/自动新20或100；必要证据一套后清本人副本。

2026-12-08 当前[6.HG原十一份补交收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-original-eleven-research-delivery-20261208/result.md)：11/11实际全链完成、无未派/停因，旧HE安全9不重抽；沿原Writer/ReadService合20份854当前对象/48读次，JSON/人读/API加载准备及query/export/fresh一致。11份独核428/450对象、359唯一束355支持（98.89%，2未确证/2主体标签），原核心31/33仅研究诊断；江苏/天健缺项保留不拒稿，第一创业/保隆局部UseReview保护，原自动成绩不追改。126新物理/4恢复/4605482账/8848.141秒、费用unknown；十二host正常终态，345新原件＋301hash父档引用一套归档。后续以实际研究使用与具体问题补读为主，任何主API发布/新正式20/100须另行冻结和明确批准；不借本卡余额、不因补交当旧HE/S2通过，主119601/shared13/并行改动保持。

2026-12-08 [6.HE已正常终止，执行/独审完成而固定20未达标](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-conditional-cohort-execution-20261208/result.md)：9完整＋江苏待核1稿、中储无稿1、原9未派，必要核心最好90%低95%按原停止，不借余量续派。实际当前405对象404有源、去重333/334＝99.70%，1处置子公司扩义在研究副本局部保护，原自动错保持；两程序消费断点合并为[6.HF零模型修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-saved-input-consumption-fix-card.md)，A核源/结论、B1/B2原owner并行，不扩公司规则。113物理/4072481账/unknown费用，原件一套后清本人运行根，交JSON/人读/API缺项及加载准备但不写主119601/启生产。下一若运行，应另批一次原保存失败阶段＋未派9研究交付的合并限定方案，不重抽已完整9、不换新20或追补充，不追认HE/HC/S2及不自动100。

2026-12-08 [6.HD真实登记入口确认与条件交付准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-real-leaf-confirmation-20261208/result.md)：A冻范围、B1最低捕获/B2原薄派发并行，皇马/泰凯英真实asset登记/封存leaf/原owner及guard回执预算已到最低delegate；0模型HTTP/响应/画像。测试checkpoint/线程观察误判独核纠正，原结果一套保留，不为日志再跑。下一只提同名单修复后研究交付：先原两股完整链及A实际原文/当前稿/读取预算核验，再同次授权内放余18；组时钟不重置，失败或漂移停未派，在途原限收尾。不是新未见S2、HC重判或借旧余额；95/99/18/19与金融无保险限制保持，不自动100/主库/生产。有限Review/strict/601保护及本人测试根清理同卡；具体新资源批准前不可发送。

2026-12-08 [6.HC原ID误绑定首发失败收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/execution-result.md)：2已用入口/18未派/0稿，原thin leaf预期report_id回退公告号与实际登记资产ID不一致，全部在发送前guard处拒绝，HTTP模型0；277901原未知预留保留、失败不退回。A已零网络复现并承认原fixture/人工匹配guard测试没覆盖真实登记链；仅工作区前瞻用source.asset_id精确身份和无稿原失败终态保真3直接case/12边界通过，原frozen302不动/不续run。368原件一套归档、原20查询notfound/主119601/shared13/旧分保护及本人清理/Git同卡；后续须针对ID真实入口有界验证再决定运行，不自动续18、凑新20/扩100或主API/生产，非模型问题不交LLM组乱改。

2026-12-08 [6.HC固定20一次整包准备收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/result.md)：按用户同意合并原17未启动＋3未见制造（保隆603197/思源002028/精创920035），不先17再20、不重跑原3。A20/60独立源参考和95页/核心风险先冻；B1源/cache资格、B2原普通run有限托管/资源/加载准备同卡落实，12mock完整链+11/1直接边界及实际sealed helper/host/env装载通过。302文件/20planned/3新native唯一待批seal，真实0/20/0可发送授权。下一只需一次明确固定名单/银行证券限制/首发300M700物理180600秒两在途预算批准后整组冻结执行，不再拆准备小卡；旧失败/额度不复活、后继付费不暗增、100/主API发布/生产不自动放行。本人过程物一套后清，唯一seal取消或实跑归档后清，主119601/shared13及既有并行改动保护、有限Review/strict/隔离Git同卡收口。

2026-12-07 [6.HB真实交付两画像收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/execution-result.md)：按具体确认沿封存300文件串行1＋5实际调用，保京新8/新坐标4成功阶段，25唯一修订采纳全独核、3拒绝、缺项/局部限制及实际模型归属随JSON/人读版交。6物理/238247账/0恢复/约17分30秒，host均normal、原seed及原生两投影读取一致；A混比投影/已有导出拒绝首失败保留并只改验证。336必要原件一套后清本人全部运行副本，主119601/shared13/旧GZ失败未知账保持；本卡不追补尾项，下一仅考虑原17未派一次合并有限提案，不自动发送/新20/100或生产。

2026-12-07 [6.HB工程/托管已可审，真实后段待批](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/result.md)：同卡A冻/B1原owner保存wire接续/B2有限托管连续落实。京新8阶段保留只余final、新坐标4分片保留余5，26专项/50兼容及原TaskService实际host受控→writer/三读成立；host首config相对cwd故障已查明最小修正，历史143发送者不强猜。300代码/config/host封存和未授权两计划已备，0新供应商；下一仅一次具体批准的两股原后段，串行/5M/12物理/18000绝对组秒，有价各10元/无价unknown，原失败/未知预留不改。审批及结束清唯一待批根，其他本人测试物一套证据后清、隔离Git同卡；不自动17未派/新20/100/主119601发布或生产。

2026-12-07 [6.HA零模型生命周期诊断已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-execution-lifecycle-validation-20261207/result.md)：正常/受控TERM/1875秒三例通过，长例退出0未复现，原GZ143发送者仍未知；不把同线程4475秒成功反例忽略而断言固定30分钟。下一P2由执行工具/托管维护方补原终止、有效timeout和回收证据，A负责使用可明确支持长预算的入口；暂无交LLM组改网关的依据。毛利率既有三指标限用保持，可选现金流绑定损失登记画像owner后置，不扩语义规则/逐股付费。0新业务模型/主119601/共享13改动，旧失败不改；本卡不自动重发两在途或重开17未派/新20/100/生产。有限Review、strict、保护/本人清理及隔离Git同卡收口。

2026-12-07 [6.GZ固定20一次执行已止损结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/result.md)：授权后403app/config/20计划/源私有冻结及同进程联网预检，3入口实用，航天1完整、京新/新坐标2在途因发送进程SIGTERM143中断，17未派。27物理/1261526账本/0恢复/费用unknown，原95%核心最优上限已90%而止损；不重开/重发。航天核心3/3、4实际修订有据，全核35经济束34支持1未确证；3毛利率变动精确限用，三稿读取及479原件归档通过。明确未通过而非把环境中断当模型能力失败；A须先证长任务托管覆盖长预算，再另裁保存两稿后段/未派名额，不循环重抽20、堆语义规则或自动新组/100/主119601发布/生产。主601/shared13/旧分/dirty保护，末审及本人临时清理/Git沿同卡结果。

2026-12-07 接续[6.GZ未见20家整包准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-v19-prospective20-card.md)：GY达到原有限实效门槛后转普通v11首读/v19源核完整链，不重跑旧六家。A独立20PDF/89页及60三问已冻，B固定20资格/正式源、planned/资源/旧fixture非空组合与真实解析准备；一处仅可选建议触发补读按显式v19最小修正，不新增公司规则。沪8深10北2、14行业，金融2银行2证券，保险均已见导致原细型覆盖不满足，须用户前瞻明确范围。0新模型/探针或主119601写入，具体新整组预算/联网授权与最终冻结前不发送；同卡末审/清理/隔离Git后交可直接执行提案。

2026-12-07 [6.GY六原稿v19有限实效通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v19-source-review-validation-20261207/result.md)：批准后原TaskService一次六完整链，4/4明确错和4/4未确证有据处置，24/24核心含义保留；45采纳修订独核，6拒绝及1初核隔离保信息损失/过限区别。56物理/1917038已报告及保守账/11恢复/4470.947业务秒、unknown费用；原27分片覆盖、后段稳定前缀与实际缓存/推理分列，不推断节费或多模型投票。B验真实三读，A独核全部实际改写和争议限制，原始运行一套归档及本人临时清理见结果；主119/601/共享13/旧GX与98.05%保持。该已见诊断收口后可另行规划有明确未见范围/参考/资源的正式20家，不能继续付费追这六家可选细项；本卡不授权新20/100/主库发布或生产。

2026-12-06 [6.GX有限执行/独审已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-effect-and-stage-decision-20261206/result.md)：六原稿各一次源核完整，2/4错误处理、0/4未确证收窄、24/24核心含义保留，18真实采纳独核但组合实效未过，结束此方向。24物理/2632631保守账/6恢复/2153.763业务秒、unknown；薄operator误停原件保留，仅续原四未用名额、不重跑/改app或重置clock。主119/601保持、六真实query/export/fresh一致，归档/清理及本人Git同卡收口。后续按现有研究用途和具体重要问题有界补读，不继续围八项堆规则/第三审，不自动新20/100或生产；正式95/99和旧成绩保持。

2026-12-06 当前接续[6.GX审核修复实效与阶段裁决](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-review-effect-and-stage-decision-card.md)：用户同意整卡推进，A冻实际六原初核输入/八目标及24正确对照，B准备原review_batch隔离计划和非空纵向证明；具体真实资源上限随可执行计划另明确，不借旧窗口。先验证GW接线修复的真实效果，不能用API一致或保存回放称准确率提高；主119/601、原98.05%和所有旧失败/限制保持。源审结果有据再裁决是否值得重新规划新未见20，未改善结束本方向，不自动扩样/100或生产。

2026-12-06 [6.GW研究API与模型边界收口完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-api-and-model-limits-20261206/result.md)：用户重启quote-system后，actual20详情/批量全部200且完整等于权威交付，芒果原3补读恢复，目录119家，601文件哈希与批准清单一致。原17完整/3待核、四未确证限用、旧核修及源审限制保持；0模型/重写/新任务，原98.0488%不变。GW3b已完成，保旧重载前差异及权限失败，不再重抽或重复追加。后续以现有研究使用和明确问题的有界补读为主；新自动质量验证须有据处理变化、固定合同及预算授权，不自动新20/100或生产。

2026-12-06 [6.GV合并研究交付完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/result.md)：两保存后段2/2、13新处理10完整/3待核，连前五共20画像及API缺项已交；两实现批次分列，不称20未见达标。独审10完整链402/410=98.05%，4错/4未确证，来源/期间/近似局部问题按原UseReview保护；重大收入解释缺项继续显示，普通供应链不追齐。已修唯一ID消费并真实闭环；本轮v10恢复遗漏/停止归因有据修正后，只续原窗口未用5名额，原8首次/3失败与原时钟/总额不变，旧app不热修。75物理/4108077账/5恢复/unknown、约3小时41分；读取/导出/fresh/API一致、主99/555和LAN不改，必要一套后清本人临时物并隔离Git收口。当前转研究使用/具体缺项；正式新验收须针对剩余根因说明实际变化，不复活本窗/重跑三失败或自动20/100/生产。

2026-12-05 [6.GU执行及收口已完成，正式未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution-result.md)：7启动/5完整/2初核意见消费失败，13按预设止损未派且不减分母；固定核心15/60=25%、理论上限90%不足95%。五完成链229记录去重/去非断言后196对象，194源支持、1错、1不确定，保守98.98%，不是全20准确率；75实际补充总体全核，停止后其余范围未评。七份隔离研究稿及缺项已交，国网F-REV-002持股路径错误按原UseReview仅源参考，北部湾mc-6披露状态不确定随独审说明、不强收口。48物理/2305757保守账/0恢复/unknown费用；唯一ID归属优先的显式新消费策略离线修复及41相关验证、永久fixture11复验成立，0新增真实调用，不回算原失败或宣称模型质量改善。主99/555保持；本卡结束，不复活13家或自动新20/100/生产，后续先使用研究稿，若另作正式验证须说明本次实际改进与仍未证的语义风险。

2026-12-05 [6.GU固定20准备已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/result.md)：全20资格/正式PDF/cache和A独立60核心先冻，原HTTP高输出/一次问题补读/双池及逐股18k秒/5M账/32物理/2700逻辑接线已验证，受控原完整链、实际约900审核物理和读回一致。当前真实0/20、模型0调用，未评新组质量；下一只按[已冻结任务卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-high-output-fixed20-card.md)一次确认整组发送后连续执行/独审裁决，不再拆名单/参考准备卡或追GS/GT两股尾项。95/99/18/19、供应链可选及原99/555/dirty保护，未知费用如实；必要证据一套后清本人非依赖过程物，仅保封存runtime及其显式来源/cache到运行结束，不自动100/生产。

2026-12-05 [6.GT已交两份研究画像及明确差距](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-high-output-two-report-20261204/result.md)：两完整JSON/0截断，初轮厦门完整、银行在合法百分点别名/null绑定误拒；一处通用修复及显式accepted保存响应消费0重抽恢复银行，原剩余额度/截止内三请求完成源审。基础6/6；自动层102去重对象100绑定完整=98.04%低于99%，两银行引用漏绑定经原UseReview仅源参考，其余111可见/100去重研究对象有源支持，不抬自动分。总15物理/752335账/0恢复/unknown，high/xhigh及协议思维正文丢弃保持。53相关+A5正反检查、两稿query/export/fresh/原HTTP200一致；主99/555/GS/dirty不改。结束旧两股付费细项循环，下一同版固定未见20的前瞻准备仍沿95/99/18/19，记录引用风险，不自动100/生产；必要一套后清本人根及隔离Git同卡收口。

2026-12-04 [6.GS真实固定验收及共因修复已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed20-live-source-follow-up-20261203/result.md)：20独立原源/60核心和原生缓存、代码/双池均发送前冻结；原HTTP实际5启动/3已审画像/2截断无稿，15按止损未派发，固定分母保留。确认两无稿后核心理论上限90%低于95%，本组明确未通过，不再笼统待评；当前3股9/9核心、132可见/去重117有源支持，仅限已交且保null/主体等限制。26物理/978643账/1恢复/3126.144串行秒/unknown费用；主99/555及旧成绩保持。6.GS4沿原owner以新处理身份接回最小JSON对象与网关已有截断恢复，0新真实调用，14直接及A2当前v24独立挑战通过、旧/新reader三读和原API相等。下一仅考虑两失败样本的有据真实开发复验，不重开本窗/重抽20或先启100/生产；必要证据一套后清本人根及隔离Git同卡收口。

2026-12-03 [6.GR普通批量接线已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-http-run-and-fixed-acceptance-20261203/result.md)：原HTTP显式授权v2单股run使用同一完整链与公司预算，原队列逐股提交，状态不丢源审/补读归属；真实owner只替换传输的新4/旧3验证通过。Postman集合和runbook已备，旧policy/hash/串行锁及已安装窗口不变。20正式PDF/hash及所查资格已核，4复杂分组A源确认，金融仅银行/证券；固定前瞻合同保95%/99%/18/19和raw审核。尚有20核心参考、解析/最终冻结及新批运行授权前置，0真实新模型，不把本轮当正式验收或主服务已启run。下一次应连续补齐这些前置并按固定合同整组执行，不再拆国海细项。主555/GQ/dirty保护、清理/隔离Git同卡收口。

2026-12-03 [6.GQ通用闭环本例通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-draft-review-follow-up-20261203/result.md)：原保存响应0调用按原writer入待核，再真实源审自主提3问题/一次原enrich/终核后2解决1部分，主要赚钱方式实补；63可见内容/125原文指标与原三读/隔离API200一致。10修订采纳、1候选撤回、2局部限用；0发送策略接线错误保留并在原绝对截止内修正，11实际物理/804740账/后段1846秒/unknown费用，3不完整流按池换源成功。A13新增/9首批修订独核和剩余可计算/标签限制分列，主99/555与旧分保持。本卡不再补国海尾项；后续转普通批量接线及按既定标准的固定验收规划，不自动发送新20/100/生产。必要证据一套后清及隔离Git同卡收尾。

2026-12-03 [6.GP开发及唯一观察已结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-gap-follow-up-20261203/result.md)：模型问题→一次原enrich→内容绑定结果、首稿先交/整公司预算及标准缺项已由84整合用例验证。G真实2物理/94645账/319.893秒、费用unknown，完整抽取被省略默认facts的标准化缺陷误拒，0源审/补源；同卡2行修复及41针对性复验通过，保存响应0新调用恢复待核51内容/67指标，原失败及rejected不改。主99/555/API不写，赚钱机制仍部分，真实新闭环实效尚未测到。下一只复用保存响应接源审/必要补源，不再重选章重抽同股；无追加本卡窗口或自动新20/100/生产，必要证据一套后清及隔离Git同卡收口。

2026-12-03 [6.GO源码/实测/研究交付收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-reading-and-review-20261203/result.md)：新版审核三次初核均得正文，华泰完成源审65内容/71可见指标、国海初核后限用52/62，电影仅新初核意见未完成修订。主99/555与旧分保持。原并发跨loop及零发送接线失败保留；原owner已加v9/成员时限包络/指定股票v2完整run与HTTP释放hook，不改共享配置。11物理/899961保守账、费用unknown，供源未稳定补足两项主要收益角色，正式未过。下一须让源审缺项接回已有enrich，并按整公司累计资源规划，不再只改提示重抽这两家、追供应链或扩接口；新20/100不自动发送。原writer/query/export/fresh/API及标准缺项一致，有限Review/strict、必要证据一套后清本人根及隔离Git同卡。

2026-12-03 用户已授权[6.GO核心阅读供源与新版审核池实效收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-core-reading-and-review-card.md)：先核Grok900/2700及官源600/2700新配置，原owner修未读条件式选章与混合成员时间包络，旧身份/窗口保持。A冻结并独审，B同窗窄实现/验证，随后仅H/G新首读及源审、M保存稿一次源审共5阶段实测，不逐字段请批，不追加公司/窗或新20/100；真实主干、审核作用、缺项和资源/研究交付同卡裁决，原99/555及正式失败保护。

2026-12-02 [6.GN开发及部署核验已全部收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-live-research-status-20261202/result.md)：用户重启后新GET实际200，旧status/result及画像目录/详情/批量/计划均200；99/555、完整画像投影、原配置/策略/账本保护成立，旧v1窗口余0。16同版直接回执复用，0新模型/任务/策略，临时核验工具用后清、本人隔离Git。接口主线结束，下一应聚焦主要赚钱方式的章节供源和源审稳定性，有因果优化后才规划正式前瞻；普通缺项/供应链不追满，不原样再跑GM三家或自动新20/100。

2026-12-02 当前接续[6.GN普通研究服务状态与主入口交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-live-research-status-card.md)：原任务owner新增有鉴权只读窗口查询，区分代码支持的v8和已安装旧策略/耗尽额度；核无在途后尝试既有授权服务加载并做实际API核验。0新任务/模型/策略或生产启用，原99/555、旧窗口和正式质量失败保持；B窄实现/验证，A有限审核/加载/清理/隔离Git同卡闭环。

2026-12-02 [6.GM开发及普通HTTP实跑收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/result.md)：显式策略经原CLI/HTTP同owner，主体定义/绑定引文/gap输入最小修复及37直接验证成立；三首读两源审完整、M审核失败留首稿，3稿及版本/模型/缺项/使用限制已交。主99/555保护、临时服务已关闭，API/查询/导出/fresh一致；当前主服务策略未切，代码能力不冒称生产。到数不给三股再续窗，研究使用/具体问题补读优先，正式新20/100仍按原标准及新明确合同，不靠同版改名重复试跑。收尾清本人根及隔离Git。

2026-12-02 当前实施[6.GM统一研究入口与源审质量收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-unified-research-entry-card.md)，用户已授权。A冻结当前样本/判据及资源、独审；B1版本选择经原HTTP/CLI同owner、B2原阅读/审核最小修复、B3隔离普通HTTP薄接线并行，先离线非空与旧兼容再一次三股六任务真实观察。旧99/555保护，主服务配置不改；交普通使用方式/真实模型与策略/缺项和质量结论，必要证据一套后清/Git同卡收口，失败不再给本卡续窗或自动放行新20/100。

2026-12-02 [6.GL整卡评估结束](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/result.md)，不再续窗：六普通双池首次及一次三类共性修复后继已完，T机制/H成稿/M源审有实效，H其他收益/统计主体、G信用利息/次数耗尽、M续引仍限用。首发与后继质量分列未过正式要求，不自动新20/100；已交六开发稿、原三读/实际六API200及40物理/2228618账资源，主99/555为0写保护。下一围绕研究使用和明确问题补读；任何正式验收先形成有实测根因与退出边界的新合同，不能原样换样或追供应链/尾项。有限Review/strict/清理及本人隔离Git同卡收口。

2026-12-01 当前实施[6.GL双池常规画像实效收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-dual-pool-real-effect-card.md)，用户已批准。A先冻六报告/18参考及资源，B隔离应用/配置并沿原v2普通首读/磁盘计划源核连续落实，0旧答案送模型；A独核内容/数字及主干差距，有用安全增量原owner交API，无增量则保旧稿0写。旧99/555及正式分保持，必要证据一套后清/有限Review/Git同卡收口；20/100按结果再冻具体合同，不自动放行。

2026-12-01 [6.GK实现与离线闭环已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dual-pool-alignment-20261201/implementation/result.md)：8原owner局部修复、60新格式/路由用例及A独立挑战证明v4保真、新v2双池原入口/预算和持久三读；旧v1/既有555研究文件与API投影兼容，公共配置/网关不改。开发垃圾先清后做及必要证据一套后收尾，本人增量隔离Git完成。下一只准备稳定隔离版本的有界真实双池观察（尚无新发送窗口），看实际合法留存和源审质量，不重抽99或先启新20/100/生产。

当前接续[6.GK双池与指标局部保真对齐](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-dual-pool-alignment-card.md)：本轮只评估并更新规范，后续把格式局部保真、原TaskService逻辑双池接入和真实payload/时限预算对齐合并实施，先保存响应/原两阶段纵向闭环，再按实际瓶颈处理并发。公共网关变更保持边界不改，旧具体源合同不清改，实际模型/route成员如实记录。真实运行先隔离稳定代码/配置并另冻候选数据/预算，不能继续旧GJ或先跑新批；供应链/小字段不追完美，每轮先清后做、必要证据一套后清，原99/555和既有dirty保护。

2026-12-01 [6.GJ已交结果及未通过裁决](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-core-closeout-20261201/result.md)：普通6首次全完成但主要机制仍漏；唯一R1修通用供源截断/机制表达优先级，电影实际源恢复、S出租final及T租金有改善。并行共享网关源码变化导致四后继未完成，不把A核对当自动终核或继续补窗口。原99/555与actualAPI保持、0主写，必要证据/清理/本人Git同卡交。下一先隔离执行快照并明确网关版本，再以保存稿/候选定向核清剩余主干，不重抽整组/追尾项或先启新20/100/生产。

当前执行[6.GJ常规自动画像质量收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automatic-core-closeout-card.md)：用户同意上一建议并授权实施。六份已有问题报告经普通first_read→review_batch、不带人工逐家问题/答案，检验v24/v18及有据共性修复是否自主保主干；A原源18条件/资源先冻，B原owner连续开发/直接验证，获准联网真实运行及有限独审、可靠API交付/清理/Git同卡收口。原99/555/旧失败保护，本卡不是新20/100或正式放行；每股累计6000秒/100万/10物理含3恢复，组12600秒/600万/60物理/并发4，无额外窗口或第七家。

2026-12-01 6.GI已全部收口：用户重启quote-system后，实际三详情及批量200、完整投影等于安全JSON、精确3缺项已解决、目录99；在线回执（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/a-http-result.json，仓库未收录）已保存，0新模型/任务/重复写入。后续以现有研究画像使用和具体问题有界补读为主，不重跑本卡三家公司或为普通缺项追加批次；正式质量结论及权限保持。

当前[6.GI三家缺项定向精读](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/result.md)已完成三次原enrich真实调用及A原文核查：华泰其他、国海信用/研究、深赛格电站4子问题均补足，新增展示22内容/9指标实例，3安全增量原writer追加，精确3gap关闭而其他缺项/父内容保留。本地query/export/fresh通过，11物理/298732账本/0恢复/555.225业务秒unknown，旧99/552及504历史不改。下一只需quote-system加载新增元数据后核actual三详情/批量与权威JSON一致；当前旧进程仍返原父稿，权限不足已请用户重启，不追加模型/公司或窗口。必要证据一套后清本人临时物与普通Git同卡收尾；按问题成功不算正式未见验收通过。

2026-12-01 [6.GH最后API加载核验完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-http-result.json)：用户重启quote-system后，四家详情/批量均200、完整内容等于四份安全JSON，目录99、缺项/建议获取可读；0模型/新任务/配置改动，旧权限失败及原质量未达结论保留。6.GH五项全部收口，不再重跑四家或以本次部署核验宣称新语义效果；下一实效验证必须针对已实现的章节/阶段职责变化另行有限规划。本人临时备份/过程物必要证据一套后清理及隔离Git。

6.GH四真实入口及独立原文评估已结束，当前同卡收尾原writer安全研究交付/actualAPI、必要离线修复和清理Git。三赚钱缺口未改善，隧道责任边界新首读正确，国海越界修订incomplete；主线转为已证来源入口与阶段职责问题，不原样重跑四家。新v24/v18阶段合同/完整层级标题、保真写法及API缺项直接检查已通过，真实新效果未测；旧99原件/GF分保持，完整结果见[6.GH结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/result.md)。仅在本次研究API所需时沿用户既有重启授权做一次加载，不改共享配置/调度权限、不启生产；必要证据一套后清本人运行根/测试/备份，不逐细节请批。

当前[6.GH四家紧凑合同真实实效卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-compact-real-effect-card.md)已获用户整卡实施授权：华泰/国海/深赛格/隧道各一次当前同版原TaskService完整两阶段处理，验证三赚钱角色及两责任/主体风险，不追供应链/尾项。A源参考/版本/预算先冻与末端独核，B原入口连续准备/执行接线，0旧答案或A参考送模型；每家6000秒/100万/10物理含3恢复，组并发4/7200秒/400万/40物理。仅获准联网环境，冻结不热修，无额外窗/公司/新正式组或生产；旧99原件/GF分保护，可靠稿/API及前后清理/普通Git同卡交付。

[6.GG约束评估与共性减负已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-constraint-simplification-20261130/result.md)：A核97实际wire，归并6硬/8语义/4指导共18组；B原owner新v23/v17已将正文四阶段指令减49.1%、Schema不改，两份保存响应可按已知上下文/未决scope消费，旧身份仍原行为。18直接、1原TaskService两阶段/新实例接续、117兼容通过，A2接点精确独验/99股544文件保护成立。0新真实模型/业务外传；GF失败及现API不改，新语义实效未测，下一应只验证主次和责任/主体是否真的改善，不原样重跑或新增字段门槛。必要证据一套后清本人垃圾及隔离普通Git，不自动20/100/生产。

[6.GF整卡执行与研究交付已结束，正式失败保持](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/execution-result.md)：准确率完成链99.48%达到，正式核心85%/自动可用14未过；两局部源核合同拒绝影响全链、三主要变现缺口、两唯一源审漏检是下一共性优化依据。原20安全稿已交原API，目录99、批量20及四详情完整一致，旧79/504与首次原404实物保护；0额外调用/热修/服务重启。当前按研究等级使用，不再派同20/同股补金额或供应链卡；下一仅可对已测根因做最小离线改进与有据验证，不自动新20/100/生产。必要证据一套后清本人20运行库/脚本副本/临时数据及隔离Git同卡收口。

当前执行6.GF：用户明确批准[6.GE固定20方案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-v3-prospective-acceptance-card.md)，A原文全20独立源参考/末端独审，B仅原链新运行根/机械就绪，主线程获准联网环境统一真实发送。沿原预算四并发、首四类完成后余16，不热修/换样/加窗，实际输出和质量/资源给明确裁决，可靠研究稿与API同卡交付及清理，不逐字段请批。GE私有根已清，原79/504/旧分与既有dirty保护，100/生产未授权。

[6.GE准备包已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/result.md)：固定20/来源资格、原95%/99%/18/19及一次预算/停止、原两阶段薄适配器和5新离线接点已就绪，GD36同hash复用，0模型。全20独立源参考与实际执行freeze未作，下一只有收到新整组明确批准后A先连续全20读源冻结→同版一次运行→独审裁决/可靠API交付与清理；不逐公司/字段请批，不再磨宁沪或补供应链。旧GA/S2及原79/504保持，不自动100/生产，前后临时垃圾必要一套后清及隔离Git沿同卡。

[6.GD合并卡已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-20261129/result.md)：B v3独立叙述wire/原owner消费及36定向验证后，A一次宁沪原enrich真用8独立叙述，18事实/13指标全核、有用增量已交API，12修订/2主体unclear保留；actual详情/批量与原读取投影相等。旧79/503不退化，无服务重启、追加窗或整批重抽；必要证据一套后清理及隔离Git收尾。当前可继续研究使用，不再围宁沪金额或同股提示续卡。下一若需规模结论，须基于该结构实效另行前瞻冻结正式范围/版本/预算，不把本例当未见或旧分回算，不自动20/100/生产。

[6.GC真实验证与两份增量交付完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-gap-effect-20261129/result.md)：光大金融市场/东财证券变现共26事实有源接API，原内容和模型局部限制保持；actual两详情/批量完整相等，0重启/新任务。宁沪v2目标未改善，旧稿不替、窗口结束；不再重抽三家或整批，不追可选数字/供应链。下一优化只针对必要业务说明与可选数字仍被模型捆绑这一根因，先保存响应验证，不自动新增真实范围。原79/501和GA401/旧分保护，临时库/重复副本必要一套后清、隔离Git同卡收尾，不自动启20/100/生产。

6.GB零调用修复已完成：显式`source_business_roles.v2.qualitative-core`及仅程序源拒绝的不可信反馈到原四阶段，31直接/兼容验证通过；旧默认/v1不切、原79数据/API及旧分保持。真实语义效果未测，不为此再派离线准备轮或新20；后续有界真实验证须独立冻结具体问题/预算授权，按“有源主干是否实际恢复、主要角色是否少漏”评价。结果/清理与隔离Git见[同卡结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-qualitative-core-policy-20261129/result.md)，不追可选数字/供应链全齐，不放松硬约束。

当前执行[6.GB有源主干优先/数字不确定性零调用修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-qualitative-core-policy-card.md)，接续用户“已经重启、继续”。6.GA完整API已实际核验且整卡结束，正式失败保留；不重开20/100。A冻结原4股原因及新显式模型策略，B沿四阶段原owner实施/小型直接验证，默认旧身份不切；程序不自动删数字/重写正文，无法可靠取数时由模型产有源定性业务、修订仍需自己的终核。0新真实模型/外传，旧79/501文件及成绩保护，前后清本人临时物、必要证据一套及隔离Git同卡收口。

6.GA固定20真实运行和独立评估已结束，[结果正式未通过](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/result.md)：自动准确率99.32%达到，但核心93.33%/17基础完整未过，不再增加公司或启动100。原writer交20安全研究稿，当前79股1966/2957，API事实/主要缺项可读，原59保持；组后只修原投影21行缺项透明度P1，13+35相关验证通过，不当召回提高。完整逐finding结构化gap尚需服务重载验证，保原失败/未完成边界；必要证据一套后清临时库/重复导出/脚本并隔离Git，下一只处理有据候选消费和主业漏项共性原因，不逐字段付费补齐。

当前执行[6.GA完整自动流程二十家前瞻验收](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-complete-auto-prospective20-card.md)，用户已合并授权名单/源参考/代码预算冻结、原入口一次整组运行及独审裁决。A源先行与独审，B连续原TaskService两阶段同累计预算；三方并行读源，先就绪首四可开、未读源不派发。整组冻结后不热修/换股/追加窗，到20给明确通过或失败，只有达到原§5.1标准才准备100，不启生产。原59/459文件、20既有dirty和旧分保护，前序无用垃圾已核清、本卡末端必要一套后清本人产物，普通Git只本人增量。

6.FZ已全部收口：用户重启后actual8000两份新稿/东航贸易角色、目录及批量与持久JSON一致，目录59股1528/2371，0模型/新任务，见重启后核验（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-automatic-delivery-check-20261129/a-post-restart-verification.json，仓库未收录）。旧服务权限阻塞已解除，前序失败保历史；不再对四股追加局部验证。下一按[新20前瞻方案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-complete-auto-prospective-plan.md)一次冻结名单/资格、独立源参考、完整自动交付质量和预算；本次只完成旧卡，未发送新20/100或启生产。本轮临时脚本/快照及确认空的前序B目录在收尾后清理，不动原459文件/20既有dirty。

6.FZ四股自动流程已交4/4基础、74/74有源对象及136指标，首读/审后/旧风险未输出分列，不推全市场质量。当前同卡完成两份有用审后稿到原研究API的明确版本接续、直接验证/清理/Git；下一[完整自动流程新20方案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-complete-auto-prospective-plan.md)已备为planned，不是本卡新调用授权。旧FY失败和其余57保留，不继续磨四家/补齐可选供应链，完整证据见[本卡结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-delivery-check-20261129/result.md)。

当前执行[6.FZ完整自动流程口径与四份已见材料策略验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automatic-delivery-check-card.md)。用户已授权本卡三项合并实施：前瞻按完整自动稿验收、四份公开年报各一次原两阶段有界验证已实现策略、按效果准备前瞻合同。A冻标准/12基础问/六旧错与一角色遗漏及正控，B原owner连续准备/运行；首读/自动审后/A保护分列，旧失败不重算，不把四股结果当正式未见或直接启20/100。原59/453文件与20既有dirty保护，先清后做/必要一套后清/隔离Git沿本卡。

6.FY固定20家运行与独立评分已经完成，当前转[同卡交付收尾](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prospective20-closeout-20261128/result.md)：两层基础19/20、召回98.33%，首读98.5%未达99%，自动审后417项及631指标有源支持。明确正式未通过，不再以“尚未充分评估”续开同类测试。两类组后最小修正已实现并离线验证，新源语义策略效果不冒称已测；原writer/API交安全研究稿和东航缺项，保原39/原成绩。A有限审核、B沿同owner连续交付/清库，必要证据一套后隔离本人Git；没有新模型窗口、第二组或S3/生产授权，后续优先具体研究使用。

当前执行[6.FY新版20家前瞻验收与交付收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-prospective20-closeout-card.md)。用户合并授权标准对齐、固定20一次原入口/合同内源核修订和明确结论；不再把旧四类每一标签全对作为前置。A源先行/独立计分，B原TaskService两阶段同预算并发≤4；单个局部问题不阻无关样本，按冻结95%/99%和公司可用率判定，到数量/硬停止即给通过或失败与安全研究交付，不追100%细节。代码/旧分/原39及既有20脏改保护，前后清本人垃圾，普通Git只本人可隔离增量。

当前[6.FX合并卡已按停止条件收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-uncertainty-20261128/result.md)。模型新主体限用真实生效，四类原入口/必要别名与计划开关修复及零调用直接验证通过；四类一次10物理411019账本/0恢复/882.212组秒，A原PDF核11项新增修订有据。仍漏sm-12指标范围、依赖原A保护，故自动gate未过，新20仅候选/部分参考未启动；不为单股标签继续付费试跑或换20碰运气。已审有用后继原writer交39股1102/1699，其余35完整保持、actual39/四详情及导出新实例一致。旧正式失败/95%/99%/S3/生产不改；先清后做、必要一套后清/隔离本人Git，当前继续研究使用及具体问题有界补读，下一自动方案须有针对剩余根因的实质变化和明确范围裁决。

当前[6.FW主体口径分级消费已交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-subject-consumption-20261128/result.md)：A原PDF独核、B原typed决定/投影/reader实现事实主体unclear限用，元数据不确定时保有据正文；原指标及整事实缺陷隔离不松，改稿接续不自动解除限制。新31直测纳入69项定向回归全过，合并回归113过/1既有冲突已基线复现；新代码读旧39完整保持。0新模型，原writer一安全后继恢复山东1描述/0指标，当前39=1098/1687、其他38完整不变；原402文件保护，实际API/导出/新实例同源核对。旧分/S3/生产边界不变，必要证据一套后清本人产物，普通Git只本人可隔离块；不续同股提示或新的付费卡。

当前[6.FV v15单股策略观察已收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-v15-subject-observation-20261127/result.md)：用户确认后一次原初/修/终3物理/107381/0恢复/723.105秒unknown费用，索引/原25facts/3正控保持但两目标仍漏，0/2未达标；结束该同股索引/优先级策略，不自动v16/再加同义提示或续额。模型自主补的收入下降原因/建造服务同期比较有源，经A原PDF与自己的真实final后交研究；另1里程metadata保守限用不当错数收益，原两限制保持。主39=1097/1687、其余38完整不变，当前数据仍研究使用；真实失败、旧分/原件保持，有限Review/必要一套后清/Git同卡，不自动新正式组或生产。

当前[6.FU分类维度/主体口径卡已收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-classification-scope-closeout-20261127/result.md)：用户确认后真实三股10物理/272622/1恢复/767.607秒unknown费用，v14实际修正中诚/物产2个目标、山东2目标仍漏，额外cm-01修订有源。A独核3final/6正控，安全3后继主root39现1096/1683、其他36不变、actual39及三详情200相等；两未解安全限制继续。按验收§4.3原run封存后零调用实现v15主体审查索引/优先级，工程101有效并集+A9直接通过，不算2→4模型提升。当前不因一组已见观察宣称前瞻正式验收就绪；下一真实验证需针对这次新增策略及未解问题另有明确版本/预算，不追加旧窗/重抽三家/自动新20或生产。必要证据一套后清本人产物、保护旧分并隔离Git同卡。

每轮必读的优化方针（2026-11-27用户确认）：发卡和审核先执行[验收计划§4.3](company_profile_acceptance_program.md#43-评估完成与达标及失败驱动的优化方针2026-11-27起生效)及[A/B流程§3.1](ab_role_development_workflow.md#31-未达标后的有据优化与复验强制)。未达标接续卡必须绑定上轮具体差距、原因证据、代码/策略变化、预期改善和验证结果；有界复验前冻结版本，未改善则解释/纠偏或止损。达到固定标准后结束该阶段；没有有效变化不自动续派同类试跑，不把文档或重复测试数量当业务进展。前后清本人垃圾、原结果/旧分及付费/生产边界保持。

2026-11-27[6.FS当前39股质量与交付收口完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-quality-closure-20261127/result.md)：A冻原103record/39股及178对象181指标抽样，162精确旧独判复用+16新读源后当前样本均有据；原作者169支持1错6未评2缺，模型审后对应178有据。全部25人工安全限制另核，涵11股14整条/11局部20指标均不外放，不能以样本支持推全稿100%或免人工。原reader/export/fresh及actual8000完整39相等、批量2.584秒；当前1094/1677、320活动缺项/61建议/44指标缺口保留，0新模型/应用修复或重启。结论为当前研究交付继续使用，后续由具体研究问题驱动补读，不追本卡尾项或开新正式组；旧质量/生产边界和清理/Git沿[卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-current-quality-closure-card.md)收口。

2026-11-27[6.FR三类真实源核完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-three-source-review-observation-20261126/result.md)：晟楠/雅戈尔/中集新初核独立指出4风险，6真final修订A独核有源，额外1服装范围实质纠正、1品牌措辞不计经济收益；9物理/283804/0恢复/751.569组秒/unknown。原组封存后零调用修旧模型metric意见重套已终核新hash的P1，独立A限制不自动解除，16直接用例通过；A据新hash放行4旧限制，原writer3安全后继+1必要父链，当前39股1094/1677、其余36完整保持，actual39/三详情200一致。两财务候选未进final留缺，不追字段100%或新正式验收；原run/旧分和live余0保持，先清后做/必要一套后清/Git沿[原卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-three-source-review-observation-card.md)。

2026-11-26[6.FQ正规窗口接续完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-successor-window-20261126/result.md)：原owner/operator在耗尽终态前窗后可激活另获授权的有限后继，原账/任务/失败保持；新服务可读旧状态/结果并按所属窗口报额度，跨窗旧ID复用/异内容409，激活/幂等不发模型。B21接续+6旧HTTP回归及A原router/reader两窗非空独核通过；一次普通重启后旧真实任务200/完成/余0、39完整profile及403文件/.env保持。0供应商/新公司/新live窗口激活，不重跑同店项或改变V1；必要证据一套后清本人测试库/脚本与隔离Git见[原卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-successor-window-card.md)。

2026-11-26[6.FP三项合并交付完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fast-read-live-enrich-20261126/result.md)：实际8000端口热单股0.589–0.982秒、10股0.908秒、39股2.174秒/4并发2.917秒，冷23.604秒保留；B1内容hash严格验证复用，B2事实/metric独立scope/period源核v14。一次王府井真实HTTP enrich补回合并营收/上年收入/同比，9对象21指标中8对象重复，实质主要1项规模说明；同店收入段落未选仍缺，不追额外调用。现王府井46/101、39股1091/1669，原37/80和其余38完整保持。3物理/90243/0恢复/unknown，220.976秒已受理任务墙钟，专用有限窗用尽后429/原结果可读；B1的29及B2的108相关用例、A独核/实际服务通过，清理/Git沿[原卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-fast-read-live-enrich-card.md)收口，不重算V1或扩量。

2026-11-26[6.FO统一研究使用已完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-39-research-20261126/result.md)：B原writer追加36安全记录，原唯一研究root现39股1082条/1648指标；A实际HTTP依赖8次200及完整39预期/API/export/fresh相等，原21/新18全部内容和限制保持，297旧文件不变、1导航获准更新。光大/国信无稿仍missing，两股具体缺项计划仅planned；0新模型/共享配置/生产，无新质量分或重开6.FN。当前以统一研究数据实际消费和按问题有界补读为主，先清后做/必要一套后清及隔离正常Git收口，具体边界见[原卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-unified-39-research-card.md)。

2026-11-26当前[6.FN整体验收结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-version-acceptance-20261125/result.md)已交，正式V1不通过、不进S3：首17/20、终18/20、核心90%，自动已明确判定383/391=97.954%另7未评、实际补充331不足400。18股研究稿400条/533指标可读，8对象A局部保护不改自动成绩；原21股继续保护。两模型前同文档别名误拒和raw/null格式连带丢失按同卡合并零调用修复，已保存响应只作源绑定候选，不冒领终核或重算首发。后续以这批真实画像/API研究消费和用户具体问题补读为主，不再派逐公司凑100%卡或滚动付费确认组，不自动扩100家/全市场/生产。本人临时库、重复导出和脚本核必要证据后清，首次失败/源/wire/原件和49既有脏改保护。

2026-11-25 [6.FM真实研究与准确率审计完成](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-http-research-use-20261125/result.md)：海尔原HTTP首读/源核、王府井enrich均正常，10物理/321442供应商total与账本/0恢复/1141.497业务秒/unknown。A原文独核后统一21股682/1115，19其余完整profile保持，王府井净增8/17且新4尾项仅源参考。512/523原v12分数无跨轮累计，不能当当前准确率；当前整体未充分评估，原已知错指标15位置不外放。A/B同窗交原owner实物、完整21匹配/只读HTTP、Review/strict及49既有隔离；必要证据归一并清本人垃圾，不再重跑20或补齐尾项，不自动扩量/生产。

2026-11-25 [6.FL显式研究任务HTTP交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-http-task-delivery-20261125/result.md)：已沿原task_entry/TaskService提供提交ID、后台进度/结果、首读/显式源核/按股补读。服务端一次有限策略及凭据、重复不重发、失败保稿和关停join；普通查询/计划不改变数据集或调用模型。6新直接用例及A实际依赖HTTP闭环通过，当前20股650/1059与365保护文件保持。0新真实模型/付费、不装实际策略或启生产；旧质量/规模边界不改。A规划独审/B实施，前后清本人开发物、必要证据一套并隔离普通Git；用法见docs/research/company_profile_http_tasks.md。

2026-11-25 [6.FK四项同卡收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-review-release-20261125/result.md)：原20统一API现650/1059，既有三稿和3真实观察后继已发布、17其余保持，原router批量/详情/缺项/只读补读计划可用。v13共性源核仅本轮三份7物理/188244/493.822秒、0恢复/费用unknown；新抓此前1指标方向+1整事实矛盾，仍余华阳4指标靠原保护，非新99%或免人工。A原PDF/正控/完整profile审通过，阶段转研究使用与具体问题精读，不再自动派这三家/20整批校准或扩100/生产；旧分/源/限制保留。必要证据归一后清本轮重复probe、测试DB及临时脚本，有限Review/strict和正常Git同卡完成，详情见唯一result。

2026-11-25当前执行[6.FK统一研究版与复核改进](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-unified-review-release-card.md)：用户已授权前轮四项合并建议，A冻553e374a/49旧脏/310文件；B1先将华阳/金租/学大已审新稿汇入原20股读取根、实际消费和统一导出，B2并行三类共性提示改进及同三稿一次真实观察，A末端裁决后可同卡发布安全有用后继。补充可缺、保原限制和旧分；新任务预算/联网/停止及自主范围见卡，不重抽20或开100/生产，不再拆字段返修卡。前轮本人临时根已清，必要证据一套后清本轮产物/普通Git同卡。

2026-11-25 [6.FJ两主要金额实际采纳](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-restored-amounts-final-20261125/result.md)：学大R4/R5取得自己的真实Grok final，收入/成本及业务权重得到补充；原4仅一致性通过，原30对象/5回执/304文件与20及三稿API保持。新研究根31可读（29已核/2限用）/1隔离，原F12及未决遗漏继续公开，不以completed宣称全稿准确。1物理/0恢复/22551供应商total、103.542秒请求、unknown费用；A原PDF期望和实发/新实例/导出独核通过。此链收口，现研究使用和具体问题补读优先，不续付费追其他尾项；必要一套后清本人根、有限Review/strict及普通Git同卡完成，旧质量分/规模生产权限不改。

2026-11-25当前[6.FJ定向终核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-restored-amounts-final-card.md)接用户继续：先让完成但本地恢复的真实候选在原owner安全计划verify_only，再原6候选同批一次Grok final，不重抽/初核/修订；新2恢复项实际接受才交研究后继，原4内容仅一致性检查不重复计成果。A冻4ac28ff0/304文件/49旧脏及新有限资源/模型数据范围，B准备/直接回归/冻结/真实交付/清理一窗完成，原20与三稿/API不改，不借旧额或再开公司/生产。前两已交接根已清，前B早期空根仅rmdir，末端必要一套后清和普通Git同卡。

2026-11-25 [6.FI两金额就绪](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-wrapped-source-amounts-20261125/result.md)：原typed/source binding已接住保存R4/R5两个完整有据金额，原数/quote/旧拒绝不变；半截数的strict误放已修、legacy读取保持，source-binding身份v8。175相关回归、A19挑战及20+3完整API快照相等，304文件保护成立，0新增模型/实际final或采纳。本轮不继续扩全部PDF版式、重跑公司或补供应链；两金额若后续采用只需自己的有界源核，现研究API继续使用已有已核内容。必要证据一套后清临时物和正常Git本卡收口，不改旧分/扩量/生产。

2026-11-25当前[6.FI最小通用修复卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-wrapped-source-amounts-card.md)承接用户继续：先修两真实主要金额的单元格折行误拒，原numeric cell/source check→必要review/writer/read/export验证合在B连续窗口，A独核原PDF/关键反例。0新增模型/外传/公司，保存2候选只到source-ready、无自己的真实终核不采纳；现20根及6.FH三稿/API/raw/旧拒绝不变。冻结2a8a3083/304文件/49旧脏，原3临时根已清，所有新临时物仅QuoteBak，必要一套后清/Git同卡完成；不重抽、追尾项或造新PDF/校验owner。

2026-11-24 [6.FH实际三稿交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-draft-source-probe-20261124/result.md)：隔离probe根交三股88可读/169指标，学大实际3修正+1经营网络新增、华阳5指标限用；已知8指标仅检出3，5位置和明确零仍漏，原A保护继续。两有据教育收入/成本候选被原v7跨行金额源检查拒绝、未送终核，不再付费盲重跑。下一主线优先用保存候选处理通用表格金额消费，非供应链/逐公司补齐或自动扩量；原20/API/原成绩不改。首operator0发送失败和A同原deadline唯一接续分列，5真实物理/158954已知total/418.605秒/unknown费用，原业务源码不改；A独审和原wire绑定成立，必要一套后清及普通Git本卡收尾。

2026-11-24当前6.FH获用户具体授权：直接执行已备华阳/江苏金租/学大三份current-draft源核计划及原有限预算，入口/准确reading/模型/停止与清理沿[6.FG卡授权执行接续](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automation-readiness-card.md)。冻结c33bf2f4，B原TaskService.review_batch连续交独立probe后继、真实请求/结果/API与资源；A同时核原文期望并末端独审新检出/漏检和继承边界。原20研究版及全部人工保护不改，不重抽/加窗/扩样或生产；开工4旧根已清，临时物只在QuoteBak、必要一套后清。此轮必须交实际模型结果及限制，不以又一份准备方案替代业务效果。

2026-11-24 [6.FG自动化边界核清](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automation-readiness-20261124/result.md)：B沿原投影核清7整事实及另6事实12指标位置仍只靠A保护，A独立挑战全部17决定/fresh20/277旧文件相等；无新增消费逻辑P1/P2、无源码改动或新模型成绩。HTTP受限环境本地IPC造成最小asyncio阻塞，获准本地IPC的原router单股5.797308秒正常退出，旧失败范围不追改。当前20股647/1050继续研究使用，保人工限制；暂不扩100/生产。下一实际需要是三份保存稿的current-draft真实源核，已备华阳/江苏金租/学大精确计划及有限预算，0发送/待具体新调用授权；不是重跑20、追尾项或新正式99%样本。必要证据仅本轮结果/JSON及最小HTTP复现，临时父稿副本待授权裁决后清；原脏改保护、普通Git沿本卡。

2026-11-24当前[6.FG自动化能力与扩量裁决卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-automation-readiness-card.md)获用户实施授权：A冻结/独审，B1核当前20股人工正向核查与实际安全限制依赖，B2并行HTTP退出短诊断；精确fact/hash/metric身份及原投影，反事实不写真实API、不让算法代语义真值。只修实际P0/P1/P2、不重抽20/旧四股或追供应链细项，0新增模型/外传，卡末交自动化/人工介入与扩量结论；旧分及S3/生产边界不改，具体新前瞻须合同/预算/授权。原277文件/6471050/49旧脏保护，先清后做/必要一套后清/Git沿同卡，不拆成逐字段准备轮。

2026-11-24 [6.FF同root当前研究版](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-research-delivery-20261124/result.md)已交20股647记录/1050指标；最新入口为原V1根research-current.md/current-api-20261124.json/exports-current-20261124，旧快照保留。B原字节追加两record、A独核20完整profile及227旧文件；卡内P2消除每公司重校目录，12新/5既有回归及原HTTP离线路由20批量/两详情/两只读planned计划的响应断言通过，ASGI关闭到限不计全程通过，本机20读取约2.3–2.7秒、导出约6.4秒。初90/40到限及HTTP后继分段实际范围保留，0新模型/语义生成/共享配置修改/生产；未获取收入/章节标签等仍限用，不扩尾项或回算正式质量，清理/Git收口后结束。

2026-11-24当前[6.FF统一研究交付卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-current-research-delivery-card.md)：用户继续，A冻结/独核，B沿原owner只追加6.FE两份已核record到现20研究root，再由原API/read/export交current快照/人读/CSV及研究使用导航；旧104/6.FE/102文件不覆盖、不复制20股writer或重跑两股。完整profile预期先冻结，缺项/真实审核与原限制保持；0新模型/联网/共享默认配置/生产，不回算97.8967%。先清后做/末端本人临时物清理同卡，有限Review与普通Git收口，达到20股统一可读即结束。

2026-11-24 [6.FE两收入问题已交研究增量](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-enrichment-20261124/result.md)：A独立原PDF/B原enrich真实两股，14个目标API新增/47可用指标；兴证五业务表行已获取，模型自动限制另5个错scope指标不丢正文；海直结算及收入成本口径已获，跨行收入修订拒绝保缺项不追加调用。0业务源码变更、7物理/143802供应商total/293.958业务秒，原20根104与旧102不动，两股必要后继和导出在research_enrichment_20261124。实际收益/重复上下文/未获信息和原自动章节标签限制分列，额外离线/ASGI未完成不计通过；必要证据一套后清本人临时根，普通Git同卡收尾。本卡达到研究增量即结束，不再扩规则/平台或为全齐重跑，不自动授权100/生产。

2026-11-24当前[6.FE真实研究增量卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-research-enrichment-card.md)获用户同意与实施授权。A冻结/独立源审，B原TaskService enrich连续跑兴业证券/中信海直两收入问题、源复核/必要一次修订/终核、API导出前后对照；原20研究版继续使用，不重抽整批/旧四家、不追121缺项或供应链细节。模型/累计资源按卡，仅获准联网环境且冻结不热修；新两股后继放research_enrichment_20261124，原104与旧102保持。先核6.FC/FD本人根已清，必要证据一套后清本轮库/脚本/重复物；卡末交研究收益及边界，不以工程回归替代真实增量或自动扩100/生产。

2026-11-24 [6.FD工程收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-stable-review-closure-20261124/result.md)：新current-draft政策保当前修订和隔离、实际送审内容与原source hash绑定，旧原seed/default身份保兼容；新窄metric flag保方向原文/null及原因，5旧候选可备终核但0采纳。原正常任务/writer/新实例API/export/失败接续及最后72去重直接用例通过，4个基线旧版本断言分列；A独审源与保护，原20股633/1003不变。达到本卡行为即结束，不再做平台/字段扩展或追可选尾项；两收入问题仍planned，真实模型收益、正式99%和扩量/生产均未放行。本人QuoteBak先清后做/末端必要一套后清，详细限用与原失败不改。

2026-11-24用户已授权[6.FD稳定研究版整卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-stable-review-closure-card.md)：A规划/独立审核，B沿原owner合并处理重核丢旧修订/隔离和数值格式连带拒绝正文，直接回归及保存真实响应回放同窗完成；不新建接口/平台或逐公司规则。原20股633/1003及104业务文件、两份planned问题保护，0新模型/联网/付费窗口/扩样或生产，旧质量不改；先核6.FC本人根已清、必要证据一套后清本轮QuoteBak，末端交实际行为及阶段使用边界，不再交纯准备卡。

2026-11-23用户标注“以研究使用和具体问题补读为主，不再反复重跑四家”后继续，6.FC已交[20股研究使用检视](../../data/research/company_profile_research_v1_20261123/research-use.md)：A读主营/产品/赚钱方式及特色，B核API分级/缺项，20行事实ID/原页/链接及原101文件保护成立。只交该页及兴业证券/中信海直两份收入问题计划，均planned/未启动且无调用预算；API仍633/1003，121active缺项不等于121个必补任务。0新模型/联网/运行writer，不新建接口/平台、不追供应链/可选细项，不把资料整理当新质量分数。A/B沿v3、原源和旧稿保护，先核6.FB根已清、必要一套后清本轮QuoteBak；回到具体研究问题的使用选择，不扩量/生产或重开四家。

2026-11-23当前6.FB四类真实观察收口：[实际内容/资源/限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-local-limits-20261123/result.md)。4/4执行结束，模型局部限用实际触发6对象12指标，5终核修订有源；20股当前633/1003、其他16不变。A新增3项source_only且华夏4旧指标限制仍必要，不能宣称全自动或人工总投入减少；旧原稿/失败/代码与原97.8967%不改。本卡结束后用现研究API/人读稿及按需补读，不续本四股、不扩字段/供应链/新20或100/生产；源码未改、有效123工程用例复用，真实入口/有限Review/保护与本人垃圾清理一起交，不再发纯准备卡。

2026-11-23用户已授权执行既定6.FB3/4四类真实观察，当前不再等待预算答复：潍柴/王府井/华夏/中建保存稿沿原review_batch一次新版复核，Grok初核/必要终核、DeepSeek仅必要一次合并修订；每股6000秒/1m/6物理含3恢复，组12600秒/4m/24物理、并发4，其他限制以原卡为准。A规划独审、B连续运行，冻结de3168dc/原源不热修，不重抽、不扩样；交模型实际检错与误判、旧人工依赖、画像/API缺项及耗时资源，未证明自动收益前不声称全自动。先清后做、必要一套后清本人临时产物；原writer/原102及并行保护，研究使用/正式99%和生产分开裁决。

2026-11-23 [6.FB工程/V1当前交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-local-limits-20261123/result.md)：新metric policy沿原quality_review→统一投影自动局部限用，不造人工UseReview或修写业务值；原日常计划显式source_recheck重建原抽取/源、不带旧意见。当前research_v1根20股628/993及API/JSON/人读/CSV可用，原102文件/限制保护。120不同直接用例最新通过，0新真实模型；潍柴/王府井/华夏/中建4类原源计划仍planned，具体新预算未答复不发送，不把工程和旧内容当真实自动纠错收益。后续只执行获批的这4份改变环节，无重抽20/追尾项/新平台/自动100或生产；必要证据一套后清本人临时产物。
2026-11-23当前唯一下一卡[6.FB正常复核局部限用→研究版V1→四类有界观察](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-review-local-limits-card.md)已获用户实施授权。A规划/独立核原文、B连续实现原review模型合同/严格hash和指标位置/统一投影/直接回归，避免正确描述仍需逐条人工救回；旧A限制优先，正文/引用错不能救。原20股作为研究交付，最多潍柴/王府井/华夏/中建只复核保存真实内容、原选章不重选重抽，具体新真实预算另有待批单问。实际人工介入、内容/缺项/耗时资源分列，不自动进入未见20或100/生产；先核6FA本人临时根已清，必要一套后清本人临时库/脚本/重复物，不新增接口/平台。
2026-11-23 [6.FA实际交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-targeted-gap-closure-20261123/result.md)：原三股入口均失败后保护raw/源/账本，A明确原窗开发接续、B最窄修消费并复用真实源，仅补未用源核，交29条补读记录/61指标，当前20股628/993。华夏零售/私人客户数量、华阳煤炭业务归属、兴证排名完整证据有改善；其他17及旧限制不改，未解决客户/贷款/其他排名继续API可见。A29对象核源/4错误metric局部限用、56不同直接用例最终通过、10物理/218324已知total/费用unknown；不算新未见/99%或自动100/生产。后续优先实际研究使用和明确股票问题，不再整池重抽、反复追这三家尾项或新增接口；先清后做及必要一套后清本人产物，末端Git/清理随本卡收口。

2026-11-23当前唯一新卡[6.FA API缺项→按股精读→源复核→当前画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-targeted-gap-closure-card.md)已获用户实施及三股真实调用有限授权。A规划/独立核原文，B子代理合并离线完整链/必要修复/冻结/华夏600015、华阳600348、兴证601377各一次原enrich及交付；不重抽20、不追可选供应链/细目全齐。保原20研究根与限制、新副本其他17股投影，原97.8967%和正式失败不改；真实改善/未解决缺项/资源分列，不计未见质量或自动100/生产。每股6000秒/1m/10物理含3恢复，组12600秒/3m/30物理、并发3；先清已结束本人垃圾、必要证据一套后清本轮临时库/脚本/重复物。范围、owner、停止及成本边界以本卡为准，结果沿workpaper-targeted-gap-closure-20261123单入口。

2026-11-22 [6.EZ合并交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-metric-safe-consumption-20261122/result.md)已结束：A规划源核/B子代理沿原UseReview/read/writer恢复8有源描述/12原指标，15受限指标及4粗粒度对象保持，新20根599/932记录可由API/JSON/人读版/CSV读取。v8选定layout三脚注保真分开、旧v7实际源包不变；A指出的续审coarse后继回读旧base问题已修，72不同用例最终通过。0新增业务模型/usage、旧97.8967%和S2失败不改，不自动100/生产；原成果保护及本人临时26108804字节清理完成，未扩指标/解析平台。下一优先实际使用本研究根与API缺项、按股票/问题有界补读；新的真实验证另裁范围和预算，不整批重抽或追可选供应链细节。

2026-11-22当前6.EY新20家整卡（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-automatic-path-validation-20261122/a-group-verdict.json，仓库未收录）已完成真实运行与研究交付：20/20基础画像及60基础问成立，固定400补充/523去重对象独审，97.8967%低于99%，因此不扩100或另开20确认、不追可选供应链/细项。保原40 writer/成绩，现有UseReview只在单一新研究副本处置12对象并追加缺项提示，保其他内容、API缺项/原文/模型和资源；A主审及独立助手核源，B复用原owner交JSON/人读版/新实例一致性与清理，沿A/B v3，不新增业务代码/平台。下一业务工作面向已交研究API的实际使用，以及保存响应中影响数值使用的口径/方向和脚注供源问题合并处理，不为单家公司反复付费追齐。原源/失败/账本、旧20交付/138保护及并行内容不动；正式未通过与研究可用分列，未授权新调用/生产。

2026-11-22 [6.EX自动首读收口已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-automatic-recovery-20261122/result.md)：A规划独审/B连续实施，既有严格归一化已接新版普通入口，原raw/rejected/作者/usage与typed/source约束不变，旧身份重试兼容。保存响应原供源精确重放、混合批量/inline/deferred/暂停新实例接续成立，37不同用例最终通过，0新真实调用，不新增平台或现20股版本。138旧文件及当前6文件hash保护、185临时文件10705939字节清理完成；原S2/6.EU失败及正式质量/生产不改，后续真实前瞻方案须独立限定批准并冻结参考后才发。

2026-11-22 [6.EW日常研究版本已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-daily-research-delivery-20261122/result.md)：A规划独审/B连续实施，原20股当前根company_profile_daily_release_20261122提供API/JSON/人读版、620可读记录/834指标及来源/模型/缺项。圆通旧稿仅接续源核，3物理/0恢复/76047已知total/294.660业务秒/unknown；唯一修订F23经A重读正式PDF新hash限用接受，其余27事实不改。农行已知服务遗漏进入API提示，按股补读计划不执行；正确解释器/唯一当前根用法已交，历史示例改链接，不重复重抽/长测。95旧文件/冻结代码/旧根保护、原18投影不改；研究交付有限通过，旧S2/6.EU失败及95%/99%未评保持，未扩大20/100或生产。必要证据一套后清本人临时库/脚本/重复输出，沿A/B v3；后续按实际股票/问题使用已有链路。

2026-11-22 [6.EV本地整卡交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-draft-job-20261122/result.md)：已有严格local_format_only经原日常job/run实际恢复圆通待核稿，无重选章/重抽或新模型请求；28原约束保留对象中F23独立隔离，27可读并进入新20股研究根，原19投影/原首次失败不改。API定位限制、原作者/rejected/旧usage、缺项与审核分别可见，619记录不是准确率；54和66两组相关验证及末端6项正反通过，重叠分列。源码Review/strict/本人隔离Git、267文件23612990字节临时清理同卡完成；源核计划planned，收到限定新批准后才能沿原review_batch执行，不续旧额、不扩大样本/生产或追供应链。

2026-11-22当前[6.EV保存底稿日常恢复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-saved-draft-job-card.md)：A规划独审/B连续实施，优先复用已存在严格local_format_only，将圆通原选章/真实拒绝响应/正式PDF经原job/run交待核稿，原19和6.EU成绩不改。新增本地执行文件不构造模型、凭据或新费用，不造JSON修补框架/行业规则；只有新限定授权后才对这1稿源核，不重抽20或追供应链。API/JSON/人读版/新实例、幂等/错绑定/停写、Review/strict/本人Git及临时清理同卡交；旧源/失败/账本/并行保护，未批部分清楚标待批。

2026-11-22 [6.EU整卡已执行并裁决](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prospective20-20261122/result.md)：首发20入口交17稿、3失败，正式扩量不通过。原全组首发保护后只修并发初始化与截止源选择两处阻塞，两个原窗口必要后继交稿，统一19家研究根/API/JSON/人读版可消费，圆通JSON重试仍失败保留，不再付费重抽。A有限核8家/26修订及1源单位限用，不开展已无意义的400抽审，不以592记录/775指标或模型completed冒充95%/99%。累计95物理/1恢复/2377610已知total、3664.423业务秒/unknown费用，旧原件/52既有writer及并行保护；卡内Review/strict/本人Git和A/B垃圾清理收尾，不增平台/细目门槛、不自动20/100或生产。下一优先使用现有研究API和显式定向补读，不循环整池付费；新的正式规模范围仍须另定。

2026-11-22用户明确同意并授权新验收整卡，当前[6.EU两阶段20家前瞻验证](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-prospective20-card.md)：A冻结未见资格/独立源参考并行独审，B子代理沿原日常CLI同版first_read→review_batch、必要修订/终核；20家制造6/服务6/金融4/其他4，候补/来源/固定分母首发前冻结，不载旧语义。每股累计6000秒/1m/10物理含3恢复、并发4，组30600秒/20m/200物理/有价200元无价unknown，获准联网、无实际通知/生产。95%/99%及18/20、19/20、400实际补充对象沿正式门槛，旧S2两组及原15家研究版/29writer不改。元数据资格/独立源参考前不调用，卡内P0—P3/验证/有限后继不逐项停等，最终一次交业务/独审/资源/扩量结论；先清前轮结束本人根、A/B QuoteBak、必要一套后清重复库/导出/日志脚本，原源/有效缓存/失败/attempt及并行保护，沿A/B v3。

2026-11-21 [6.ET整卡已交](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-integrated-delivery-20261121/result.md)：按用户要求A规划/独审、B子代理连续实施，一次窗口完成研究版、两份真实日常首读/复核、京东方一次精读、新验收合同及扩量裁决。首读36.013/35.623秒可见，三链15物理/332655全已知total/0恢复/631.198业务墙钟/unknown费用；六修订独核，银河1行业背景局部只源参考。单一15家release交434可读/667指标、API/导出/新实例/HTTP一致，29原writer不变，36直接用例通过；研究版可交，正式20/100及生产不扩大，不改旧S2/95%与99%。先核前轮已清，A/B各自QuoteBak及无依赖一次性脚本在必要一套后清理，原源/缓存/失败/attempt与并行保护；不再将交付拆成逐字段小卡，沿A/B v3。

2026-11-21 6.ES已交[当前完整研究画像人读版](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-readable-annual-20261121/result.md)：原export从同一安全年度投影新增annual_profiles.md，保八要素/可选特色供应链、缺项/实际模型/来源，不复活已替代或隔离正文，不改旧单轮文件。原15家433/694及两阶段两稿54/75实际可读实物/API一致（唯一15家公司）、24writer不变；25不同用例最终通过，含1测试显示断言修正后复验。0新模型/外传/共享配置或生产，不重开S2；回到现有能力按需使用，不追齐尾项。开工核6.ER根已清，本轮company-profile-6es-jJGOtz3l在必要一套后清测试库/完整重复导出/脚本日志，两组各一对业务交付及正式源/缓存/旧失败/并行保护，沿A/B v3。

2026-11-21 6.ER已交[日常单股精读入口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-enrichment-job-20261121/result.md)：显式文件enrich消费原API同报告/hash绑定问题，转原TaskService选章/抽取/源复核及writer，原稿保留、API/export逐轮读回及缺项成立，不自动补满。42不同直接/相关用例最终通过（含1测试请求ID修正后的定向复验），旧v1执行指纹兼容；17保存稿计划/15公司本地消费、24真实writer不变。0新真实调用/共享配置或生产，不重开S2；后续按需使用原入口。开工核6.EQ根已清，本轮company-profile-6er-hxHwFJOX在必要一套后清库/生成PDF/重复输出/脚本日志，正式源/有效缓存/旧失败/attempt及并行保护，流程沿A/B v3。

2026-11-21 6.EQ已交[日常job两阶段入口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-configured-job-20261121/result.md)：execution-plan-file明确股票/版本/模型/有限预算和研究根，任务内构造依赖后转原应用/网关/队列/writer，不再需Python操作脚本。相同run_id复用结果不重置预算，控制/只读不建模型，CLI拒绝缺文件及混用范围/额度，旧默认/位置参数兼容；26受控直接/相关回归通过、24真实writer hash不变。用法及未授权模板见docs/development/company_profile_task_usage.md；0新真实调用/共享配置或生产，不重开S2。开工核6.EP两根已清，本轮company-profile-6eq-ytUFFXQw必要一套后清库/生成PDF缓存/重复测试输出/脚本日志，真实源/有效缓存/原稿/失败/attempt和并行保护。

2026-11-21 6.EP已按用户明确批准交[两份真实两阶段画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-two-phase-observation-20261121/result.md)：原first_read在102.432秒交宁波/万达待核稿，再以保存计划/新实例review_batch收尾，全程861.363秒，9物理/1格式恢复/273436供应商total、unknown费用。首读51→最终54对象/75指标，宁波3新增4修订另核支持、非息收入候选仍缺，万达无新意见；原4writer/HTTP/导出/新实例及首读hash成立，旧20writer不变。窗口结束不追尾项或续额，不改旧S2/共享配置/生产；后续回日常批量使用与按需补读。准备根已清21文件，实际根company-profile-6ep-run-2WNv68pV在必要证据后清库/重复导出/捕获副本/脚本日志；真实研究根、正式源/有效缓存/失败/attempt和并行保护。

2026-11-21 6.EO已交[统一应用入口的两阶段动作](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-task-entry-20261121/result.md)：first_read只处理显式股票并交待核稿，review_batch只消费保存计划，复用原队列/writer/暂停/幂等，不新增执行器或共享CLI模型配置。受控首读→计划落盘→新实例复核、重复不重发和默认内联兼容成立，23新＋12相关旧通过；扩展旧集2项既有失败及中断限制分列，不称全套绿。20writer hash不变，0新真实调用/公司/生产，不重开S2或追尾项。开工核前轮已清，必要摘要/JUnit后清本轮company-profile-6eo-Bj17yAfG的库/重复输出/脚本日志，源/有效缓存/旧失败/attempt和并行保护；后续以这两个动作组织有限首读与保存计划复核，新真实窗口另给合并授权。

2026-11-21 6.EN已交[按股票清单批量读取完整画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-batch-query-20261121/result.md)：原read owner/HTTP新增有界只读query，1—100股去重保顺序，画像/未找到分列，保分级内容、缺项及后继；单股/目录/旧导出兼容。41直接及相关回归/0跳过，保存15画像＋5未找到经实际HTTP200与原合并导出一致，433可读/694指标、20writer hash不变。0新模型/外传/写研究根或生产，不为分众/国航尾项付费；先核前轮已清，必要摘要/JUnit后清本人QuoteBak/库/重复导出/脚本日志，正式源/缓存/旧失败/attempt及并行保护。

2026-11-21 6.EM已按用户新限定批准完成[两份已存稿真实复核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-review-batch-20261121/result.md)：原execute_review_batch串行初核/必要修订/终核，6物理/0恢复、原前段未重跑；分众3修订有限独核支持，当前24/61，国航新增候选有结构错整条源参考，当前17/36。后继company_profile_batch_reviewed_20261121保父18writer、15公司433可读对象694指标（含跨轮重复），API/三读/HTTP一致。窗口结束、不追国航成本或“其他”尾项、不自动重开S2/新样本或生产；必要一套后清本人QuoteBak/库/捕获副本/重复导出/脚本日志，正式源/缓存/旧失败/attempt/并行保护。下段待批保原准备时点。

2026-11-21当前6.EM仅[两份保存稿的合并源复核卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-saved-review-batch-card.md)：分众002027／国航601111原稿、成功抽取回执、PDF/cache及源包本地绑定成立，24／19原对象，不重选章/抽取；前轮12新＋132旧证明按相同hash复用，当前18writer未变。新的公开材料/既有Grok high及必要DeepSeek修订、整组12600秒/2000000账本/12物理含6恢复有限授权已一次询问，明确回复前0真实发送，不借旧额。批准后冻结一次原execute_review_batch串行收尾，旧独立限制/失败及S2保护，不重跑顺丰/通威或整池；[准备/限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-review-batch-20261121/result.md)。必要一套后清待批脚本，批准后正式根也按卡收尾，源/有效缓存/并行不动。

2026-11-21 6.EL已完成[批量先交画像、复核独立接续](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-deferred-batch-20261121/result.md)：显式defer_review保原首读/待核API，execute_review_batch复用原逐股接续；两次同因新失败只停复核、旧request不重发，跳过不伪造通道恢复。受控三首读→两复核失败停→第四首读仍交→新实例只接余项与原稿/隔离/导出成立；12不同新用例及132旧回归通过，保存15稿18writer/431对象692指标只读不变。本轮0真实调用/新公司/共享配置或生产；下一仅必要已存稿复核的整卡有界真实授权，不重抽、追供应链或重开S2。必要一套后清本人QuoteBak/测试库/重复输出/脚本，正式源/缓存/旧失败/attempt及并行保护。

2026-11-20 6.EK已交[顺丰真实五候选终核及画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-sf-final-recovery-20261120/result.md)：原TaskService只补终核，1物理/0恢复、五接受/五项有限独核，新增5可读对象8指标、当前28/68；原九独核决定继承。后继研究根company_profile_sf_reviewed_20261120保父17writer，API/导出历史superseded不双计，KLN补充未采纳/缺项仍见；不重抽前段或整池。复用相同hash的6.EJ验证、不扩规则，必要一套后清本人QuoteBak/库/重复输出，正式源/缓存/旧失败/attempt和既有并行保护。窗口结束，下一回到已有画像的消费与失败接续主线，不为剩余细项加窗，旧S2/生产不改。

2026-11-20 6.EJ已完成[原TaskService保存复核计划执行](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-execution-20261120/result.md)：不重抽/不换业务循环，精确还原原稿及成功回执，单请求幂等、失败可用新有界计划接续；恢复原错稿不提前公开。原writer写独立后继，API/合并导出标superseded和历史缺项active=false，不重复计普通事实，独立限制不被模型解除。16新增原入口用例及77相关回归通过（两旧长用例明确排除）；当前真实研究根未写。顺丰5候选原稿/PDF/14页/16片段已零调用到最终发送接点，下一[6.EK有限卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-sf-final-recovery-card.md)已合并询问新授权，未批前不发/排队或借旧额，批准后冻结一次执行。原S2/正式阈值/生产及既有并行不改；必要一套后清本人QuoteBak/测试库/重复输出和中断残留，原源/缓存/失败/attempt保护。

2026-11-20 6.EI已完成[复核失败接续计划API](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-recovery-20261120/result.md)：原review/read owner区分补初核/修订/终核、执行完成与需检查，成功回执核原JSON/hash/类型/模型身份；指定reading/report/当前hash绑定，GET/POST计划不发模型或排队、不回传未采纳候选正文。当前十五稿内容/19受保护文件hash不改，末端11执行完成、分众/国航待初核、顺丰5候选待终核、通威历史问题先查，不拒整稿或洗旧S2。受控只补终核与API/导出回归77通过/2长用例明确排除；扩大运行曾到120秒，未称全套绿。无新真实调用/外传/公司写入/生产，下一实际补核须新有限授权，不重抽整池；必要证据一套后清本人QuoteBak及中断用例残留，原源/缓存/attempt和既有并行保护。

2026-11-20 6.EH已完成[十五份真实选章供源回归](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-regression-20261120/result.md)：沿原run_workpaper到正文发送前停止，v7在选中范围未发现同类实质正文丢失，银河9段真实正文恢复成立，国航/万达轴承仅页码差异不修。19相关回归/0跳过，原源/缓存/旧runtime及binding hash不改；0新模型/外传/画像写入，不改生产代码或S2历史。章节方向收口，下一主要矛盾为批量运行/复核可用性，不追字段齐全或再加公司规则；新正式方案的名单/有限资源与停止须另明确批准，不能补旧五家/第41家/S3或生产。开工核前轮临时根已清，必要一套后清本轮QuoteBak，正式源/缓存/attempt及既有并行保护。


2026-11-20 6.EG已按用户新授权完成一次中国银河v7定向补读：[实际收入内容与闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-galaxy-v7-20261120/result.md)。集团营业收入、六主业务构成和三类主要收入科目已取得，两项真实修订终核接受；18本轮对象有限独核后17可读28指标/1仅源参考，原25条保留，当前三轮API42对象55指标（含跨轮重复）。5物理/0恢复/118005全已知total/423.411业务秒，费用unknown；原16writer/旧失败/S2/共享配置/生产不改，不扩批或追细费率。源/测试hash复用原有效证明，API/导出/新实例一致，必要一套后清本人QuoteBak及重复物，正式源/缓存/并行保护。

2026-11-20 6.EF已按用户批准结束唯一真实精读：[结果与根因](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-galaxy-enrichment-20261120/result.md)。3物理/0恢复/52444供应商total、122.326业务秒，9条服务/承销补充不等于取得收入，目标仍缺。原v6布局重排把结束锚点算到开始前，选中的收入章静默空切；真实结束后v7离线恢复同选章2→10段，收入/构成原文与坐标成立，但未再发模型或改旧结果。117相关回归及末次59复验有重叠，原15稿/共享配置/S2与生产边界不变；原writer新根和API/导出明确缺项，必要一套后清本轮临时物，不借剩余额度续发。

2026-11-20下一步收敛到[6.EF中国银河收入定向精读](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-galaxy-enrichment-card.md)，不继续增加展示层或重抽公司。原主营/服务线成立但收入机制/构成仍缺，当前API已生成同报告/base/hash绑定的两问题计划，原PDF/380页缓存及15writer零调用核对成立；真实调用与公开材料外传已合并询问，明确批准前不发送/排队/借旧额。见[计划与边界](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-galaxy-enrichment-20261120/result.md)。批准后整卡原TaskService.enrich并交实际新增/剩余缺项，旧S2/生产不改；必要一套后清本人QuoteBak，不留临时库等待，源/缓存/并行保护。

2026-11-20 6.EE修复实际消费缺口：[补读导出卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-enrichment-export-card.md)。原export新增annual_profiles.json，复用API同报告多轮投影，旧文件不改；保存上汽首读＋精读39条/新增6条及十五家400条648指标零调用核对，缺项/局部隔离/原审核状态不丢，不新增公司或改S2。见[实物与边界](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-enrichment-export-20261120/result.md)。开工前轮临时根已清，必要一套后清本轮QuoteBak/完整重复导出，源/有效缓存/旧根/并行保护，不切共享配置或生产。

2026-11-20 6.ED依[已有意见消费卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-reviewed-snapshot-card.md)零调用推进：原writer/read owner交十五份后继研究快照，分众两条重大变化对象分别仅源参考/隔离，其他内容继承；API显示具体缺项原因及按需补读章节，不自动补读或拒整稿。京东方旧限制和全部原模型状态保持，旧根/API/S2失败不改，不切共享配置/生产；结果见[实物与使用](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-reviewed-snapshot-20261120/result.md)。必要一套后清本轮QuoteBak，正式源/缓存/旧失败/并行保护，不再为补充项或证明通道整池重抽。

2026-11-20 6.EC按用户限定批准已执行结束，[2份源复核及资源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-channel-check-20261120/result.md)：正常对照京东方与历史失败分众各1物理有效回复，36/24ID，0/2意见；239.183/347.570业务秒、合2物理/0恢复/92162供应商total、费用unknown，组监督589.146秒。分众2意见只读对照原文，披露项目“不适用”范围过强及媒体数量基期列错配，保pending/不生成修订，原API/15writer/254证据hash不改；京东方无意见也不洗旧限制。冻结版无热修，必要一套后清本人执行日志/脚本，正式源/缓存/attempt/旧根/并行保护。下一建议复用已有稿作局部限制与研究/API验收，不为证明通道或补充项再拉新20家；本卡已用尽，不自动补五家/第41家或启S3/生产，新真实补救/验收方案另裁决。

2026-11-20下一步收敛为[6.EC两份保存稿源复核通道诊断](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-review-channel-card.md)：京东方正常对照→分众历史空返回，不重选章/抽取/修订或新增公司。原源坐标、原provider实际请求与2450/1200边界零调用就绪；分众241052字节/257664静态预留，在30万上限未知失败后不会有第二次发送，预算拒发与模型失败分开，不偷偷加窗/缩源。新的限定Grok调用已整卡询问、明确回复前0真实/外传，无可发送授权；结果/限制见workpaper-review-channel-check-20261120/result.md。获批才同联网核DNS/TLS/冻结并串行执行，首份无有效回复即停后者，不启旧并发operator，不把两份诊断计正式S2/扩样；一套准备证据后清本人QuoteBak，源/缓存/旧API/attempt/并行保护。

2026-11-20接6.EA只做[6.EB复核失败处理卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-review-failure-card.md)：原review/workpaper/runtime/TaskService以显式策略处理初核和终核相同执行失败，API按读取批次保失败阶段/网关原因及请求配置与实际模型身份差别；缺项/限用不混作执行失败。保存响应离线重放与受控原入口证明第二失败稿先持久、再停后续发送，原15稿/API不变；无新真实调用、不重开S2/补五家/第41家/S3或生产，外部供应商空返回根因仍未知。必要测试/Review/strict和本人块Git后清本轮QuoteBak，正式源/旧证据/有效缓存及并行保护，结果见workpaper-review-failure-recovery-20261120/result.md。

2026-11-20 6.EA整卡已结束，[15份实际画像/API缺项及资源对照](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-confirmation-result-20261119/result.md)。核心价值是15份非空有源研究稿、402可读对象/650指标，254有限独核、48真实采纳修订全核、6项仅源参考；14基础描述成立但不冒称正式可用或全稿99%。顺丰终核/分众初核连续高阶空正文用尽恢复，适配器漏计incomplete导致未自动停派，独立只停派发父进程、在途原限收尾，未热修；实际15/20、余5未启动，不重开。77物理/6恢复/2687292保守账本/unknown费用、业务跨度2362.612秒，三读及API15个200/5个404一致。唯一S2确认未通过且方案结束，不补五家/第41家、不进S3/生产，不把执行可靠性问题转成供应链/可选要素门槛；后续方案需明确裁决，当前只交研究内容/限制。必要证据一套后清本人QuoteBak/重复导出，正式源/有效缓存/旧API/attempt及并行保护，A/B v3/Review/strict/本人Git收尾。

2026-11-19 6.DZ已交[通用收口及唯一确认组准备](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-general-closure-20261119/result.md)：原抽取v21/复核v12分别组织独立收入/调整断言及补缺目标，同主体多指标/特色/不确定继续允许；writer重复写事件不改，归档按唯一路径消费。131有效旧验证＋2新增全新原TaskService受控全链最终通过，旧12只读397/603、源坐标和三读不变。下一6.EA固定20源/候补/分层及资源卡已备，当前新外传/模型/入口授权0，不重抽旧12/20或续平安；批准后先冻独立参考、实际代码/接线与同联网，再一次同版确认。旧S2失败保留、通过才进100家准备，不追加第41家/生产；必要一套后清本人库/测试/日志和重复导出，正式源/有效缓存/旧API/attempt及并行保护，A/B v3/Review/本人Git收尾。

2026-11-19 6.DY原六候选一次final已结束：[画像与实际缺项](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pingan-candidate-recheck-20261119/result.md)。五通过含两旧、三新增，23可读/44指标与2源参考；原20保留，合并抵销主体错误使收入构成候选拒绝，不在本卡再修/重跑。实际采纳5项另核、其余hash继承，原始/审后两组三读及API200一致；1物理/34399已知total/0恢复、207.657业务秒、费用unknown。只修明确接续时保原seed hash的直接阻塞，逐条源检查仍在，60通过/strict/编译。归档错误原记录保留、0模型恢复，必要一套后清本人库/日志/重复导出，正式源/缓存/attempt/旧36文件和并行保护；旧失败/成绩/生产不改。后续优先通用独立事实与合并调整分开表达，不为一项追完美或自动开新付费组。

2026-11-19 6.DX已交[通用数字消费修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-number-consumption-20261119/result.md)：同一行标点后填充空格、明确财务表/多列科目行独立括号负数由原owner消费，原文/坐标/raw/value不变、不猜主体/单位或跨列拼数。4真实候选旧拒绝复现、新本地4/4通过，259直接通过/0跳过（3长入口未重跑）和448旧文件hash/原20条API不变；0新模型/采纳，必要一套后清本人QuoteBak/库/日志，正式源/缓存/attempt与并行保护。下一DY原6候选批次（4恢复+2已采纳）仅一次真实final已有具体卡，需新明确外传/预算批准，不重抽/新修订或借DW余额；只实际通过才采纳，剩余缺项/供应链可选、不启生产，A/B v3/Review/strict及本人块Git收尾。

2026-11-19 6.DW已交[中国平安画像/缺项/API](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pingan-source-validation-20261119/result.md)：1/1用完，原入口供源不再卡页脚，22原对象有限独核后20可读/31指标、2源参考；初核识别4数字补充但本地消费拒绝，赚钱方式仍不充分，不用字段非空改完整。6物理/1恢复/376666账本含239558未知预留、unknown费用，1546.113业务秒；原writer/API/三读及实际2修订另核，旧失败/assessment/根不改。下一只先离线修原数值消费的PDF内空格/括号负数，复用这四个候选及错列/单位/主体反例，不重抽公司或扩确认组；候选要获匹配真实final才能采纳，不套旧final。必要一套后清本人运行/准备/脚本日志/重复导出，正式源/缓存/attempt及并行保护，A/B v3/Review/strict/隔离Git，生产不启。

2026-11-19当前6.DW已获用户明确批准，直接执行仅中国平安一次新真实入口：复用v6/993c7447离线证明，核实际2450/1200/600与获准联网后冻结，不载旧导航/旧稿或人工答案。交实际基础业务/产品服务/赚钱方式、规模与特色及缺项，供应链可选、局部错隔离；不为补满字段追加发送。每家6000秒/1000000/10物理含3恢复每逻辑1，无价unknown/有价10元，唯一名额启动即用掉，不追加窗/第二公司/确认组/S3/生产；旧S2/DU及既有研究根不改。本人上轮残留已清，本轮唯一QuoteBak根，原TaskService/单writer/read owner、有限核源/API三读/Review/隔离Git同窗收尾，必要证据一套后清库/日志/脚本和重复导出，正式源/缓存/attempt及并行保护，A/B v3。

2026-11-19 6.DV已完成[离线供源修复](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-section-isolation-20261119/result.md)：原章节owner排年报页码行后的伪标签，新v6单候选边界失败明确未读/保其他源，坏祖先不吞可读子节；旧v5/更早编号及严格行为保留。131直接通过/0跳过，原中国平安导航仅校准可保8节13有源页，412受保护文件hash不变；没有新模型画像或改旧失败。下一6.DW仅中国平安一次新真实入口具体外传/预算已询问，明确批准前不发模型/借旧额/扩确认组或生产。基础画像先交、重要缺项可见、供应链可选，局部数值错保隔离不付费追全绿。必要一套证据后清本人QuoteBak/测试库/日志和已核归属的中断API受控测试根，原源/缓存/API/attempt及并行保护，A/B v3、Review/strict和本人块隔离Git收尾。

2026-11-19 6.DU已收尾：[实物/缺项/API与资源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-six-issue-regression-20261119/result.md)。六家各一次，五稿完成真实复核链，161可读对象/272指标；中国平安页脚伪标题的单候选边界失败保失败，无重开。106有限独核、17实际修订对象另核、5错局部隔离/1源参考，普通重要缺项不拒整稿；原assessment/模型状态与旧S2不改，不算确认组。26物理/0恢复/622504供应商total及账本、unknown费用、1355.304监督秒，三读与五详情200/一404一致；必要一套后清本人运行/准备/重复导出，正式源/缓存/attempt/旧根及并行保护。下一业务优先只离线通用修页脚伪标题与坏候选不拖全包，复用保存导航验证，不加股票白名单、新平台或付费重抽；确认组/S3/生产另裁。

2026-11-19 6.DU已获用户六家整卡明确批准，直接复用原12源/消费兼容与六源就绪，不再逐公司请批。核唯一准备输入hash、provider2450/高阶1200/Flash600实际边界及获准联网DNS/TLS后冻结，固定六家各一次原TaskService新处理；原回答/导航/复核及18人工源参考不入模型。整组不热修，同主链连续两败停未启动，在途原限收尾；旧S2/现有API不改，不扩确认20/S3或生产。每家与全组预算、unknown及清理沿已批准执行卡，交实际画像/缺项/复核/资源，不以字段或请求数量作完成分。下方待批准备记录不再约束本次新明确授权。

2026-11-19当前6.DU：[六家问题样本定向回归卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-six-issue-regression-card.md)。按用户继续方向，先原12审后稿零调用直接回归及六家来源/入口就绪，再在新具体预算明确获批后冻结原TaskService六家同版新处理；真实前不发请求/可发送授权，不借旧20余额。仅浙江东日/申万/特力/平安银行/中信/中国平安，不重抽12/20或启动确认组；只交基础业务实物/缺项和实际资源，供应链可选。A/B v3、同主链连续两败停未启动，冻结不热修，无追加窗/第七家/生产；开工/结束清本人过程物，旧源/结果/API/attempt及并行保护。

2026-11-19 6.DT已按离线卡交付：[具体行为、回归及下一步](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-recovery-20261119/result.md)。真实源仅复用6.DS，修全文后缀/无编号业务标题、局部layout及丢标题降级、具体JSON恢复反馈；新v5与旧编号策略分离，原writer及复核seed保布局限制，旧广州入口/三读通过。146定向/另1缺项边界通过，40ms排队测试在原函数基线亦失败明确另列，不为此扩大队列改造；旧16稿/API和S2失败不变。下一只宜小范围真实检验主链，不追供应链细目或再全池付费；本卡0新模型/外传/业务入口，新的窗口/确认组/生产须另明确批准。原证据/来源/缓存/attempt与并行保护，本卡准备/测试/过程物一套证据后清，具体量见cleanup.json。

2026-11-18 6.DS整卡已结束：[20家对照、实际画像及API](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s2-first-result-20261118/result.md)。20/20名额用完、16有内容/4无稿，2份有内容仍不足基础描述；完整候选上限14，S2本批未通过，不把输出数或字段存在算完成。9家227对象有限独核后普通研究读取473条672指标，真实模型/缺项与未独核限制保留，原writer/read owner/ASGI验证成立。88物理/5恢复、2532366保守账本（273814未知usage预留）、费用unknown，组监督2962.918秒，不含全部准备/人工核查。下一只沿原owner合并处理来源全文标题/章节恢复、局部转录不拖垮整包、JSON恢复可靠性，用保存失败离线验证；供应链和细尾项后置。冻结组没有热修或重启，浙江预检未收口的准备遗漏不隐瞒；无自动本20重跑/确认20/第21家/S3/生产。正式源/缓存/attempt/旧研究根与并行保护，本轮准备/脚本/日志/重复导出核齐后清，详cleanup.json。

2026-11-18 6.DS已获用户明确批准，连续执行原20家，不再逐公司请批。先复用官方PDF与源索引、核未见资格并冻结独立主干参考（不给模型），再同版原TaskService按最多4并发选章/抽取/复核/必要一次修订再核、原writer/API交付。仅批准的新长等待资源档与停止规则见本change/workpaper-s2-first-result-20261118/approval.json；旧12家/S1失败/原211准备条件不追改，新基础参考与可选细目分列，95%/99%和已知底线不降。当前先准备/冻结，尚未正式发送；20PDF hash均在地，浙江东日仅旧业务frontier未登记，官方资产公告有同版本记录，可在隔离入口由原owner登记，不换公司。先核清本人DR残留0，QuoteBak单工作根；一套必要来源/失败/结果后finally清本人运行库/日志/副本，不动源/缓存/旧根和并行。冻结后不热修、不重开额度/加第21家或生产，A/B v3/Review/隔离Git收尾。

2026-11-18 6.DR已交[反例消费/资源收口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-risk-resource-closure-20261118/result.md)：六类12例/21消费路径，9真实保存意见与3受控方向明确分列；118直接通过，不改现有397/603或冒充新模型/正式S1。逐62物理核原账本，双模型资源与旧120000的冲突已明确，不再自动跑12家。下一6.DS仅待一次新阶段退出/双模型资源/20份公开材料外传授权；旧S1失败不改，批准前不读待测正文/发模型或启动入口。20个既有PDF hash只读确认，原v61绑定不接续；获批后未见资格/独立主干参考/同版冻结与整卡执行连续进行，质量95%/99%不降、不追加第21家/窗口或生产。本人用例15908281文件字节及过程脚本/回执清理，唯一必要实物后收尾；A/B v3/Review/strict/本人Git隔离，旧源/配置/研究根与并行保护。

2026-11-18 6.DQ已交[审后十二家研究快照](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-sampled-source-audit-20261118/result.md)：236固定样本全查（64复用/172新核），另核52后，原399可读对象为344有源支持/53保真限用/2错误；海泰F13/F14毛利率增减正号错误沿原use-review局部隔离。原writer独立audited_20261118根交397记录603指标，12详情/目录HTTP及三读一致，原值/来源/模型/旧根不改；海泰incomplete/银行2源参考仍保留。35直接与48坏绑定控制通过，0新模型/外传/生产；这卡质量收口完成，后续只处理阶段/资源合同及尚缺适用实源正反，不再默认重复抽审/整池重抽或补供应链。过程物核必要证据后清，旧来源/失败/并行保护，S1/S2不因当前稿审后使用自动放行。

2026-11-18当前6.DQ只补保存画像的独立抽审和局部隔离验证：在current_20261118原12稿/DP hash上先冻补充样本，用DL原种子按三层各先1再补至每公司20（不足全取），基础支持/疑点另列；复用有效独核，只新读尚缺范围。对明确错误沿原use-review/writer局部退出确定正文，其他事实不丢；必要交独立后继研究根，不覆盖旧稿、改业务值或生成模型答案。真实旧错误/受控工程反例与模型语义能力分开，0新模型/外传/生产、不追供应链细目/扩大样本。先核清本人前序残留0，QuoteBak单工作根，必要证据一份后清本人脚本/临时导出，按A/B v3同窗核源、直接验证、Review及隔离Git收尾，不自动计S1/S2。

2026-11-18 6.DP已完成[十二家有限验收与裁决](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-current-finite-acceptance-20261118/result.md)：原12家399/609不变，172既有独立核绑定/227仅模型核分列，九家17页风险定向另核3条有据；69基础支持/1细项缺口不作全稿准确率。原共同63路径hash相同，不以代码变化自动重跑；62物理/2032714账本含377832未知预留及两资源版/浦发后段保留。当前分级基础研究可用，正式S1仍未通过/S2不放行；只补独立质量抽审、完整适用正反和前瞻资源/阶段合同，不再加展示层或可选细目卡，未来资源建议非授权。0新模型/外传/业务写入，未改原API/共享配置/生产；本人相关临时根始末0、无新脚本/整库/源副本，原源/缓存/成绩/并行保护，A/B v3/Review/strict及隔离Git收口。

2026-11-18当前6.DO只推进实际消费：沿原read owner新增只读研究画像目录，列当前公司/报告、可见内容数、每轮审核状态及待补要素，继续由逐股API交具体内容/原因并生成精读计划。不新抽、不开付费或生产，显式研究根不自动切换；多轮和局部隔离不得被目录摘要抹掉。先盘点本人相关残留0、直接验证和现有12家零外呼读取后清本人用例/核验物，源/研究根/历史及既有脏改保护；按A/B v3同窗实现/必要修复/Review/隔离Git收口，范围或权限变化另裁决，不循环重抽。

2026-11-18 6.DN余四及原八名额均已收尾：[实际内容/API](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-dn-remaining-result-20261118/result.md)。provider2450/高阶1200/Flash600已在真实发送核实，八家累计40物理/1061508账本/0恢复，不重开原deadline/总额；首四620及原成败保护，两资源版分列。当前12家统一研究根company_profile_current_20261118交399记录609指标、12 API与三读均一致；缺项、海泰incomplete、开放意见和原模型可见，未切共享配置/生产或拼S1。余四13采纳/19基础支持和1细项缺口另核，本人本段11311157文件字节收尾。下一优先用统一研究API验证实际用途，具体股票按需精读，不再为可选缺项循环重抽十二家；任何扩批另按阶段授权。

2026-11-18 6.DN余四已获明确重绑定批准并执行：只改operator provider构造620→2450，经实际adapter请求边界零调用正反检查与联网冻结后启动上汽/中视/海泰/开创。原八家绝对截止不重置，保首四20/554569已用与成败，最多四并发，未另加窗或名额；业务代码/提示/共享配置不动。入口前目录适配断言曾拒绝，0模型/0正式尝试、旧预检回执已精确恢复，不隐去；下方待批文字保原时点。本轮结束交余四实际内容/缺项/API及八家累计资源、两接线版本和清理，不重抽已交公司。

2026-11-18 6.DN首四已收尾、余四未启动：[实物](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-eight-long-wait-result-20261118/result.md)。四家新原入口和真实纠错交129记录207指标、API及缺项；24基础/19采纳另核、20物理/554569usage/0恢复，不称全八或S1。本人operator provider残留620是执行接线遗漏，发现后仅停新派发，在途原样结束，原冻结/实际时限和结果保留；未按计划长等待的资源合同不判通过。余四仅operator纠正再冻结、沿原批准名额/总额继续的确认已合并询问，尚不发送。四家当前研究根独立不覆旧根，16117680文件字节本人垃圾已清；后续只解未启动入口的这一阻塞，不重抽已完成公司或追可选细目。

2026-11-18当前6.DN已明确批准，回到批量主线：大名城/青山/美尔雅/广州/上汽/中视/海泰/开创各一次新入口，复用正式PDF/有效缓存，原TaskService统一八要素与自主特色、初核/必要一次修订/再核/原writer/API交付。44独立源条件只供审核，缺项和粗供应链不阻塞；高阶物理1200/逻辑2450，每家6000秒/1000000/10物理含3恢复每逻辑1，并发4，整组12600秒/8000000/80。整组冻结不热修，按同核心根因两家及不可隔离污染停止；前四与旧结果保护，不续旧额或拼S1/启生产。先核清本人无依赖残留，一套必要回执后清本人运行/准备/脚本/日志；具体授权及实物在workpaper-eight-long-wait-result-20261118。

2026-11-18 6.DM已结案：浦发53真实候选后段源核完成、7业务范围修订另核，API交51/89、44研究已核7限用2源参考及8类缺项；[实物与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pudong-long-review-20261118/result.md)。3物理/0恢复/152824供应商total及账本、772.295业务秒，初核674.174秒说明本例延长物理等待有效；原TaskService/单writer/read owner不变，新独立研究根未覆盖旧四家/十二家。本人2373588文件字节收尾，S1/旧失败/费用/生产不回算；本卡用尽，无自动加窗或余八调用。下一应按新合并授权推进未启动批量，不再重抽浦发或追可选细目。

2026-11-18 6.DM已明确批准并直接连续执行：仅浦发保存53候选源复核闭环，任务局部高阶物理1200/逻辑2450、总6000秒/1000000/6物理含3恢复每逻辑1。真实authorization/网络/绑定与后继结果在workpaper-pudong-long-review-20261118，不重抽/启余八或改共享配置，原失败和源参考限制保留；完结后有限独立核源/API三读及清本人运行物，不自动追加窗口或启生产。下方待批文字保原准备时点。

2026-11-18当前6.DM只做任务局部延长等待：复用浦发53条真实候选及原文，原TaskService已有review seed和先保存待核稿能力，不新增分包/业务循环。零调用原hash/源/第一review边界2450秒检查通过；下一只待本次有界真实源复核的合并批准（拟6000秒/1000000/6物理含3恢复，高阶物理1200/逻辑2450），不重抽四家/十二家或启余八，不用旧额。批准后同网络环境冻结并一次连续交付真实结果/有限核源/API三读/清理；未批准仅保计划与检查（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-pudong-long-review-20261118/readiness.md，仓库未收录），不为时间参数另改框架、提示或共享配置，旧结果与并行保护。

2026-11-18当前6.DL已止损收尾：[四家真实内容/质量/耗时对照](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-s1-current-result-20261118/result.md)。新模型入口4/12，3家纠错闭环完成、浦发高阶初核超时，余八未启；这不是可选细项拒稿，四家都有基础内容。原owner研究交付142记录/222指标、77有限独立支持及12真实采纳另核，银行2项仅源参考，其余待核/未核继续显示；旧十二家API根未覆盖。正式S1未通过，全部真实窗口结束，不续旧额或逐字段付费。下一只应先零调用验证按内容量拆分长稿源复核、有效恢复时间及失败局部保留，复用浦发保存候选/原文，不新抽十二家或追供应链；新真实后段须另有界批准。源码/配置整组未改，19物理/818382保守账本/unknown与17次已知usage分列，20357236文件字节本人垃圾收尾，正式源/缓存/attempt/当前及旧研究根和既有并行保护。

2026-11-18当前6.DL已获整卡及仅本批双模型资源档批准：原12家各一次全新当前TaskService，不载旧语义/人工答案；70基础条件先冻结，按目录选章，先四类4家后余八，原90%/98%及底线不降。真实准备/运行/审核/交付/清理连续执行，不逐公司请批；到数或止损即结论，不为补充细目续窗。授权及实际证据在当前change/workpaper-s1-current-result-20261118/，旧合同/成绩/API根和并行保护；先核本人前轮无依赖残留再开工，必要一套后finally清本人库/副本/日志。下方6.DK待批准记录保原时点。

2026-11-18当前6.DK已交[十二家验收实物与6.DL下一卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-batch-acceptance-20261118/result.md)：原read owner复算371可见记录/524指标，三项基础回答逐家有原对象引用；旧133/准确率未知/历史失败不改，不新抽或补单家尾项。下一只拟一次当前12家全链同版验收，先制造/服务/银行/多板块4家，无基础链/底线阻塞则同合同继续余八；完整源条件/适用正反、内容质量和精确全流程资源同窗收尾，不逐字段等批。6.DL新外传/预算及仅本批双模型资源档尚待明确批准，批准前0/12；旧窗口不复活、正式S1/S2/生产未放行。按A/B v3自主必要P0—P3，冻结后不热修、到数或止损即结论，非必要细节后置；先核依赖清本人垃圾、一套权威证据后finally清库/副本/日志，保护现有API根/正式PDF/有效缓存/attempt及并行。

2026-11-17 6.DJ上汽一次真实补读已交：原TaskService enrich、五阶段真实闭环，汽车电子/柴油机主体补回，API保33条原稿加6条记录成39条，六条独立核源、两条内容重叠不冒称6新发现，细用途/完整清单仍缺。5物理/91608供应商usage/0恢复/unknown、330.07业务秒；同一补读问题已贯穿初核/修订/最终再核，不为非目标空栏目补写整稿。实际原稿hash/三读/API/源与资源见当前change/workpaper-saic-enrichment-result-20261117/result.md。此卡1/1用完，下一回整体内容/质量和批量首读验收，不自动续上汽/华域/新公司或启生产；先核证据、保实际API读取记录、清本人临时库/日志/副本，既有并行保护。

2026-11-17当前6.DI：十二份保存真实稿已由原writer接独立持久研究读取根，实际API逐家200/read owner一致，365事实524指标；显式QUOTE_COMPANY_PROFILE_RESEARCH_ROOT接线、已知五缺项使用说明及源/模型可见，不重抽/启生产。30直接20.03秒及最短旧基线判断成立，不重跑旧慢全套；实物见当前change/workpaper-api-delivery-result-20261117/result.md。下一仅6.DJ上汽一次产品精读验证真实增量，原公开报告/现有DeepSeek+Grok high/原enrich入口，1800秒500000账本10物理含3恢复，不扩公司/追加窗或改共享配置；尚待具体预算批准，不借旧额。每轮先清后做/必要证据一套后收尾，持久研究读取根保留供API，临时副本清理。

2026-11-17当前6.DH：新增年报画像只读API和指定股票补读计划，原TaskService enrich动作按同报告hash/具体问题/独立请求执行，只drain本轮单股，原writer逐轮追加。API汇总首读及同报告补读，缺项/未读范围/建议和每轮模型可见，不自动消缺或覆盖原稿；批量首读不等待补读。HTTP计划不直接调用模型，真实发送/生产仍须既有授权。离线两轮精读、幂等、坏绑定和API直接验证后交接；先核清本人旧临时物、收尾清本人产物，其他脏文件/正式源不动。正式S1及旧分数不改，使用合同见REST API文档与产品§3.2.5。

2026-11-17当前6.DG：落实用户“重要要素缺项可交付”。沿原workpaper抽取/复核及read owner，以现有status/limitations和遗漏意见显示未获取范围、建议补充；不新增必填字段或公司规则，不因未获取补充项拒绝整稿，不为上述五项另开模型窗口。先核清本人无依赖临时物，保护并行和正式源；规范先同步，再做原入口的离线查询/导出验证，交接清本人产物。基础内容成立、剩余缺项、事实可靠性、正式批次验收分开说明；旧133/首发/S1及生产权限不追改。详当前change 6.DG任务。

2026-11-17 6.DF交付可直接读取的十二份研究JSON（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-research-export-result-20261117/research_profiles.json，仓库未收录）及[有限验收](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-research-export-result-20261117/result.md)：原ReadService.export同链新增合并数据，不复制审计原稿/撤回候选；365可见事实/524指标，349独立源核/12模型源核/4限用待核、七项无事实载荷，原值/源/归因及DC/DE hash不改，12三读一致。26直接和1旧入口兼容通过，0新真实模型/付费；清临时读回/兼容根13914192字节，脚本核齐后清。正式S1/S2/生产不放行，剩余集中在当前同版完整验证、适用正反/准确率范围及正常资源/价格；不再逐句补三家、默认整批重抽或扩平台。

2026-11-17 6.DE完成[三份原批次真实最终再核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-three-final-source-review-result-20261117/result.md)，[当前十二份入口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-three-final-source-review-result-20261117/profiles.md)已更新：海泰两项主业构成、上汽分行业收入、黄山利润下降背景进入使用版，重复分产品收入去重，金融范围缺证仅源参考。新3物理/68237供应商usage/0恢复/unknown、160.669业务秒，原入口/分级三读3/3一致；当前321普通已核/44限用/4源参考/2隔离/1重复，123支持/9部分/1缺失只作后继对照，S1/S2/生产不变。此卡3/3全部用完，下一回整体画像验收与研究交付，不围三家再补句或重付前段；运行/监督/读回根清8918168字节、脚本核齐后清，源/缓存/attempt及既有并行保护。

2026-11-17 6.DD完成[保存候选共性消费修正](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-aligned-source-consumption-result-20261117/result.md)：上汽2/海泰2/黄山1恢复到原final边界，source-binding v6，212相关通过，三组原writer三读一致；0新模型/绑定/候选采纳，旧12稿/DC结果/hash不改。已清三个最终读回根1627847字节，过程脚本核齐后清，原源/attempt/并行保护。下一仅候选6.DE三份原修订批次12目标（含恢复5项）补最终再核，复用旧初核/修订/公开章节、不重付前段；新的有界授权未获批前不发送，不重抽十二家、追供应链尾项或扩大平台，正式S1/S2/生产不变。

2026-11-17 6.DC已交[十二份同版源复核使用版](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-final-source-review-result-20261117/result.md)：原十二份全部后段执行、分级后三读一致；47真实采纳修订独立45有据/1源参考/1仍错隔离。366对象中318普通已核/43保真限用，另3源参考/2隔离不作普通结论；当前133核心后继121支持/9部分/3缺失，不改旧首发或计S1。34物理/1097696供应商usage/0恢复/unknown，1865.800业务墙钟秒，源码同版未热修；本卡次数用完。下一优先复用保存候选，合并解决合法混合主体及跨行表格的消费误拒，不重抽十二家、追供应链尾项或开新平台；新真实范围须另有界授权，S2/生产未放行。工作/监督/分级读回根清35081509字节，过程物核快照后清，正式源/缓存/attempt及既有并行保护。

2026-11-17 6.DB已交四阶段统一主体合同及12稿准备（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-final-quality-readiness-20261117/readiness.md，仓库未收录）：修订/最终核验与抽取/初核共用集团/母公司/分项语义，metric不继承整条fact主体；167直接通过、64兼容及4版本断言复验通过，12稿371对象旧序列化/原值/hash不变，201原页重新绑定到首个review边界。0新模型/探针/外传/生产，清准备脚本6868字节，旧源/attempt/并行保护。下一唯一候选6.DC仅复用原十二稿做同版源复核，不重付选章/抽取，具体输入与预算已冻，真实0/12待新整卡批准，不再加准备功能/单家尾项或自动扩S2。

2026-11-17 6.DA已交十二家研究使用范围及正式不通过结论（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-graded-delivery-result-20261117/acceptance.md，仓库未收录）：原CT质量/完整资源与CV/CX改善分列，不拼同版；新增核源仅将上汽F14分行业metric误标集团整条source_only，已核R1及其他11家分级保留，原writer十二家三读一致。当前327已核/33限用含5待核/5源参考/5隔离/1重复，0新模型/探针/外传/TaskService语义/生产，清本人5978325字节，旧源/缓存/回执/attempt及既有并行保护。本轮有限验收完成，正式S1不通过/S2不放行；下一只推进最终同版质量与适用风险的连续验收，不再加展示层、单家尾项或自动整批付费重抽，新增真实范围须另冻有界授权。

2026-11-17 6.CZ已接通[原查询/导出分级](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-graded-delivery-result-20261117/profiles.md)：use_review和有效模型内容绑定沿原owner，12保存稿三读一致；327普通已核、34限用含6待核、4源参考/5隔离/1重复，原值/raw保留不进正式接受。180相关及末端兼容验证分列、strict/diff/原件hash收尾，0新模型/探针/外传/数据库/TaskService语义，清三个读回根17883216字节及核齐后的脚本/计数副本，旧源/缓存/attempt和既有并行保护。当前不再开发展示层/单家尾项；下一有限裁定研究消费范围及正式同版质量/资源，S1/生产仍未放行。

2026-11-16 6.CY已更新唯一十二家预览（company_profile_research_preview.md，仓库未收录）：CT九家/CV两家/CX广州的266原对象摘录及轻量JSON源索引，5坏项/4源参考/1重复单列，原稿/作者/章页/复核状态不变，不拼同版或质量分。发布条件（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-delivery-readiness-result-20261116/release-readiness.md，仓库未收录）明确pending corefalse占位、正式质量与完整资源三差距；下一做原owner分级交付/正式接受，不再广州/供应链细项或立即重抽十二家。本轮0新模型/探针/外传/数据库/pytest，12源/266对象/6反例/链接及strict/diff通过，清本人14701字节脚本，无源副本/运行库，原件/attempt及既有并行保护。S1/生产不变，后续真实及生产仍须相应有界授权。

2026-11-16 6.CX广州限定后段已结束：[30条画像及收入结构](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-guangzhou-review-result-20261116/result.md)。没有重付选章/抽取，真实Grok初核/DeepSeek一次修订/Grok最终再核，3物理109319实际usage/0恢复/unknown、500.396工作秒；4模型采纳项独立3支持/1限定，26原对象不变、F30/F33纠错、主要收入及利润背景2新增。多列原6隔离ID仍incomplete、收益持续性仅模型解释，不靠改状态报全准。三读/冻结/源与旧hash成立，87直接/strict/diff通过、本人2557874字节清及其余finally未量，既有并行保护。此卡1/1用尽，不再广州细项/供应链追加窗或整组重抽；下一回现有十二家公司整体交付、有限质量与发布条件，正式S1/生产另按原门槛，不因这份后段通过自动放行。

2026-11-16 6.CW完成[广州28条待核候选及有限核源](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-format-consumption-result-20261116/result.md)：0新模型，以保存正文作有限格式标准化而非付费原样重发；34原对象保28/隔离6，原入口三读、原页坐标与失败保护成立。原抽取仍rejected、质量未复核、F30不作结论、主要收入构成仍限用，不计S1/生产或全稿准确。本卡结束，下一只可在此候选和原章节上有界源复核/必要合并修订，真实范围另明确授权；不重跑选章/全十二家、不为供应链/可选尾项单开窗。53直接/1入口/234兼容分别通过且不加总，strict/diff通过；本人已量2190520字节清理、其余finally未量，正式源/缓存/CT-CV/attempt及既有并行保护。

2026-11-16当前6.CV真实3/3结束：[结果与两份限用画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-continuation-result-20261116/result.md)。新6请求/159361供应商usage/1恢复/121.601并发业务秒/unknown；上汽/海泰修订最终再核已发生，但3模型采纳项独立只有1普通支持、2限用，广州两次坏JSON仍无稿。本卡次数用尽、不追加窗或重抽十二家，S1/生产不变。下一重点不是产能/母公司标签或供应链细度100%收口，而是广州整份JSON交付：先零调用评估可审计、不会添加业务值的有限结构标准化，保旧失败与未核状态，再决定是否需要新的真实范围。本人7606657字节已清，正式源/有效缓存/CT-CU原件/attempt及既有并行保护。下列工程0/3为前轮时点，不作当前真实结果。

2026-11-16当前6.CV已完成仅后段接续工程（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-continuation-result-20261116/readiness.md，仓库未收录）：上汽/海泰只从原初核接修订/再核，广州只复用原选章/源及格式错误接成稿；显示说明幂等、磁盘恢复/篡改拒发、原writer三读和直接回归通过。0新模型/探针/可发送绑定，真实0/3；三家限定后段的新合并有界授权已询，批准后获准联网环境冻结整卡执行，不再重复成功前段或逐字段等待。CV2/CV3及真实质量仍未完成、S1/生产不变。测试根finally已清、体积未量，正式源/有效缓存/旧原件/attempt与既有并行保护；不将工程就绪冒充新增画像或纠错。

2026-11-16当前6.CU完成[原响应上的可读改进](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-local-consumption-result-20261116/profiles.md)：上汽主要分产品/分行业收入得以保留，复核有效错误可以撤回；海泰的补充遗漏不再撤正确原文，两家原入口三读一致、均明确incomplete。广州恢复加具体反馈但原坏JSON仍失败，程序不代模型补内容。0新外呼/新公司/可发送绑定，S1与生产不变；有效直接回归通过、扩展短时序套件既有失败另列，不为它扩成日志/调度改造。测试运行根已量清4280216字节、其他finally根不虚记体积，正式源/有效缓存/旧回执/attempt及既有并行保护。当前不要再开十二家全量重抽或单家公司补尾项；下一最短业务交付是保存初核后的必要修订/再核，须新的合并有界调用授权，不借CT余额。供应链粗粒度可选、基础与自主特色方向继续保持。

2026-11-16当前6.CT结束：[十二家真实结果与十一份可读画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-twelve-explanatory-core-result-20261116/result.md)。12新入口/11有稿、9家模型复核流程完成（其中2有开放意见），广州格式失败、上汽及海泰复核未闭环；不以有稿或模型状态当正式通过。133核心112支持/8部分/13缺失，333输出对象独立核源后7缺陷在派生页局部处置，原件不改；浦发主要净收入、海泰业务主干已有实际改善。50物理/1238665实际usage/1恢复/1372.653业务墙钟秒/unknown，S1仍0/12/生产未启，未追加窗或重跑。本人34261553字节清理、正式源/有效缓存/旧回执/attempt及既有并行保护。下一只建议一张合并零调用消费修正卡：复用广州格式失败、上汽/海泰复核意见及金额源表达，保合法独立内容、坏/未核项仍限用；不以提示词叠加、整批重抽、供应链微调或新增平台代替进展。新的真实接续另冻有界授权，不借本卡余额；后续正式S1、二十盲测和百家试运行顺序不变。

2026-11-16当前6.CS完成[主次与特色指引校准](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-explanatory-core-result-20261116/result.md)：183直接/四份原raw经实际网关离线消费、原owner三读及原件hash通过，0新模型，未伪造语义提升；主干优先、特色自主、不适用不扩大，schema/guide/source-binding不变。先清后做、已量清本人4291271字节，旧源/缓存/结果和既有并行保护。下一唯一6.CT原十二家v18一次同版完整回归及末端内容/质量/资源核对，合并有界授权已询；批准前0模型/探针/绑定，不重开单家补句或自动计S1/启生产。范围、停止与清理见当前change章节卡；后续仍按十二家→正式S1→二十盲测→百家试运行。

2026-11-16当前6.CR已交[四类同版真实画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-features-result-20261116/profiles.md)：四家原TaskService全新五阶段与三读均完成，20物理/515480实际usage/0恢复/647.714业务墙钟秒/unknown。13实际纠正或补充，1模型隔离；独立核源另禁黄山F-MC-02，原件不改。基础画像已有业务内容，自主特色仍偏明细/口号/荣誉，不以缺特色判失败；浦发主要收入明细漏项保留。先有限质量收口和通用主次校准，再按原十二家同版→正式S1→二十盲测顺序，不追单家完美/供应链细度或自动新调用。开发硬限不代替常规资源通过、S1仍0/12/生产未启；每轮先清后做，必要一套后清本人库/准备副本/日志/operator，源/有效缓存/旧结果/attempt与既有并行保护。详见当前change章节卡与本轮result.md；下列是历史轮次接续记录。

当前6.CQ已交[基础＋特色同链工程](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-company-features-result/result.md)和三条有源旧内容示意（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-company-features-result/examples.md，仓库未收录）。框架保证下限，不锁死模型表达；company_features可自主选择、同链复核、局部容错，不设清单/数量强制，不另建平台。181直接/原owner三读与11旧hash兼容通过，零新模型，尚未证明真实特色效果。下一6.CR拟四类已有报告各一次同版新入口，合并有界授权后直接整卡观察基础/特色/复核和资源，不逐字段补卡；确认前0绑定/探针/模型，不复活旧窗口或启生产。每轮先清后做、必要一套后清本人脚本/库，源/缓存/回执/尝试及既有并行保护。

2026-11-15当前6.CP已完成[通用主干与章节供源工程改进](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-generic-core-result-20261115/result.md)：现有八要素按主干/优先/重要/可选取舍，不新增字段平台或公司分支。12保存选章+正式PDF校准全部形成源包，364独立对象保持；新版提示真实效果未测，非新增公司或S1。当前不再追加单公司纠错/数字规则，下一只围绕通用主干真实内容整体观察，新调用另冻有界授权，不复活CO窗口。原writer/配置/生产边界不变，每轮先核清本人垃圾，必要证据一套后清脚本/库，既有及并行不纳。

2026-11-15当前6.CO已按新整组批准完成12个同版全新入口，交[十一份新画像/海泰失败与整体结论](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-twelve-current-version-result-20261115/result.md)。不再只是跨版本旧稿：真实初核/修订/再核有42项纠正或补充获接受；9稿仍有开放意见，2稿模型问题处置完成，非全稿准确或生产许可。美尔雅sm-02独立禁用，原件不改；133核心内容对照及正式质量/常规资源分别报告。当前卡外呼已结束，不追加十二家重抽或单家补句。下一主线是一个零新模型的合并共性修正：章节边界导致无稿、正确核心因复合事实连带丢失、空栏被肯定化；复用本组真实响应及直接验证，不为可选供应链/同比/子公司尾项建规则平台。修正后整体裁定正式验收范围，新的真实调用另需明确限定授权。每轮先清本人无依赖垃圾，必要一套后收尾本人运行库/副本/日志/operator，旧源/有效缓存/结果/尝试及既有并行保护，S1/生产不改。

2026-11-15 6.CN已交12家集中研究预览（company_profile_research_preview.md，仓库未收录）和发布差距（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-research-preview-20261115/release-readiness.md，仓库未收录），不再重复建立6.CE参考或增加画像栏目。当前有内容不等于当前同版稳定，已知上汽误述不作结论；7真实稿/5受控读回、225摘录与原502对象/719指标只是内容量，0新模型/S1/生产变化。唯一下一候选为章节卡6.CO：原12份已有公开年报各一次当前同版新入口，原133参考不送模型，现有DeepSeek/Grok、有界并发4，整批执行/末端源核/资源/清理；新的明确合并批准前不绑定不发送。不再开创/浦发逐句补窗或立即跑20家，供应链精度/次要明细后置，先清本人垃圾及必要证据一套后收尾，保护既有/并行。

2026-11-15 6.CM仅1次开创final完成：[真实补充后的画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-kaichuang-candidate-final-20261115/profiles.md)。32事实54指标、原31不改，量价与主要收入变动13指标实际采纳，原TaskService三读一致；仅新1物理23054实际usage/0恢复/unknown，业务153.440秒，未重付前段或扩公司。原CK拒绝/89133用量、S1与生产不改，有限新增源核不作全稿准确率/同版质量证明。业务代码/共享配置未动、有效回归复用，本人运行根/日志/脚本一套证据后清，正式源/缓存/旧结果/attempt及并行保护。本卡结束，停止开创补句/供应链细化；下一回到已有画像主要业务、产品服务、收入规模和错误隔离的集中内容验收及发布边界，不再自动派逐公司微调或立即重抽12家，新真实批次另需明确合同。

2026-11-15 6.CL已交[正确主干保留后的两份稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-preserve-core-result-20261115/profiles.md)：浦发31条/正确公司营收及利润保住，开创31独立事实不改/1保存候选能到final；均零调用受控读回，不改CK真实失败/S1或生产。共性遗漏/纠错分离、typed候选局部隔离和有源金额/同币单位消费已收口，当前不再追银行两个局部补充或供应链。下一最短业务交付只拟[6.CM开创单候选最终再核](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#下一6cm开创原1候选限定最终再核待新明确批准)，只补final不重跑成功前段，当前0绑定/探针/模型。仍须新的有界外传/调用明确批准；本轮原入口/108+6直接证明复用，库/脚本必要一套后清，源/有效缓存/旧结果/attempt及并行保护。

2026-11-15 6.CK四家一次观察结束：[三家真实画像与黄山失败](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-concentrated-source-result-20261115/profiles.md)。当前不是再扩选章提示或画像要素，而是把复核发现可靠转为局部处置：海泰重复目标吞14意见、黄山数字伪标题已组末零调用窄修，海泰25独立事实限用投影及黄山供源验证不改原真实失败。开创/浦发修订合同仍拒绝，浦发正确总收入因纯补充遗漏被整体撤回；下一只先复用保存响应收口这条消费链，不重抽12家/追可选供应链/逐项付费补句。原三稿97事实/148指标及44内容对照非质量分，13物理365532用量1恢复unknown/680.710业务墙钟，完整真实闭环0/4，S1/生产不变。本卡用尽，新的真实验证另裁；本人过程物一套证据后清，正式源/有效缓存/旧失败/attempt及既有并行保护。

2026-11-15 6.CJ已交[真实上汽画像及5候选采纳](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-compact-core-result-20261115/profiles.md)：一次完整JSON和自动纠错链有实际进展，不再为上汽追加窗口。35事实/64指标是内容量、10核心仍4支持/6部分，独立mc-02不采用，原稿仅审查；S1/生产不变。下一主矛盾转为来源集中与内容覆盖：经营讨论/经营总述的公司总收入和产品信息未集中带入，不能只增加数值规则。仅拟[6.CK余四家观察](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#下一6ck余四家集中来源与内容观察待新合并授权)，一处通用选章主次纠正/必要直测后冻结同版，再直接交海泰/开创/黄山/浦发四份实际内容和限制；新合并授权前不调用，不重抽上汽/追供应链/拼正式分数。已在途按原硬限收尾，避免因别家失败打断正常纠错；范围失控仍封发送。本人3051730字节清，源/有效缓存/旧结果/attempt/并行保护。

2026-11-15用户继续后，仅[6.CJ上汽紧凑核心真实观察](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#当前6cj上汽一次紧凑核心真实观察待新明确授权)作为下一主线，先证明单份复杂报告能完整交可读核心，再定余四家；不继续扩数值细则或整组盲跑。v14代码/5项有效回执、正式PDF/原10核心参考已就绪，不重复长验证。新有界外传/调用已合并询问，批准前0新模型/探针/绑定/占用；旧6.CI/林海/上汽失败及原额度不改。每轮先清后做，当前未见本人无依赖临时残留、释放0，批准后必要证据一套即清本人库/脚本/重复物，正式源/缓存及既有并行保护，S1/生产不变。

2026-11-15 6.CI已按卡止损结案：[本轮画像/失败与限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-remaining-eight-result-20261115/profiles.md)。余八家实际首4启动、林海1限用稿/3无稿、后4未启；当前矛盾转为单次完整JSON交付，不能再继续数值细节或盲目扩批。两家12000输出截断、一家stop坏JSON及相同正文恢复无效已留原文，网络正常。林海31事实/74指标及初核隔离3条有实际内容，2遗漏不补费；12窄核心支持不当全稿评分。冻结v13真实运行不改；全部退出后只作零调用v14核心优先/次要数字后置，5网关测试通过但真实效果未测。清本人15966705字节，源/缓存/旧结果/attempt及并行保护，S1/生产不变。本卡结束无自动补跑；下一先用一份复杂报告验证紧凑核心输出，再决定未启动四家，新真实范围须新的有界授权。

2026-11-15当前6.CH已交[4份安全读回画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prose-binding-result-20261115/result.md)：原171保170条，仅美尔雅无据医疗零值事实隔离，其余业务/产品/总额/亏损不改，原TaskService三读一致。正文漏metrics不再跳数值源核，source-only保真不冒称语义全核；本轮零新模型/绑定，受控复用最终快照不改旧真稿/成绩。主要P1至此收口，不继续扩数字平台或付费重抽四家；下一按[章节卡6.CI](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#下一6ci仅余八家同版真实画像待新的合并授权)合并询新授权后直接处理余八家，交实际画像/遗漏/核心原文核查与资源，不逐公司等待、不拼正式同版12/12/S1。可控局部错误隔离、供应链可选；范围失控或同核心根因连续两家失败才停派。先清后做/必要一套后清本人3449035字节，源/有效缓存/旧失败及既有并行保护，生产不启。

2026-11-14当前6.CG已交[4份真实画像与独立限制](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-networked-result-20261114/profiles.md)，按美尔雅空医疗收入被写为0的未隔离底线错误停止后8家；不是网络失败，原CF失败保留。实际联网DNS/TLS/namespace及20响应已验证，联网测试规则入AGENTS§2.5。4家公司内容保留，美尔雅确定零禁用，不清空独立主业/总额/亏损。未完成补充审查/六类全组/正式资源/S1，生产不启；本外呼授权结束。下一主矛盾是正文确定金额断言没有进入结构化核查、模型复核未找全，不是继续补细句/换模型或重抽4家；需要真实接续另裁范围，先做共性局部隔离/保存响应验证。每轮先清后做，本人20095120字节已收尾清，源/缓存/首次/既有并行保护。

2026-11-14当前6.CF已按失败结束：[首4家operator环境错误/余8未启动](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-same-version-result-20261114/result.md)。用户已批但本会话误用受限联网环境，4物理尝试没有模型响应/新稿，不是模型能力结论；未热修/重开/借余额，旧S1/源/结果/生产不改。本人运行库/准备副本/临时脚本19239400字节已清。下一必须先纠正实际启动权限并经新明确运行裁决，不再围此失败修语义或单公司细句；下面6.CF待授权/执行措辞仅保原规划时点，不自动恢复已结束授权。

2026-11-14当前6.CE已交[12稿核心对照与133源条件](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-readiness-20261114/result.md)。停止上汽细项补卡；美尔雅核心误隔离最小修正已本地证实，浦发收入构成选章缺口待真实验证。下一唯一候选为[章节卡6.CF](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#下一6cf133核心条件下的12家同版内容与安全回归待新授权)原12家一次同版整组内容/安全开发回归，先新明确整组授权再冻结执行，不自动续旧额度/运行、启S2或生产。现有跨版本稿不计正式S1；完整核源、补充抽审/六风险实测与常规效率仍未就绪，开发放宽额度不冒充正式资源达标。每轮先清后做、持久必要一套后收尾，源/原件/既有并行保护。

> 类型：requirements / execution plan；版本：3；更新：2026-11-10。
> 业务定义见[产品总需求](company_profile_product_and_industry_semantic_requirements.md)，全部数值门槛/预算/进度只以[验收计划v2](company_profile_acceptance_program.md)为准；本文件不复制成绩台账。
> 唯一实施change：[restore-company-profile-llm-led-generalization](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/proposal.md)。当前[直接实施交接§258](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#258-直接实施v9章节底稿与两家公司真实交付)：本会话按用户新授权已完成人工参考、标题树选章、章节/表格包、同结构真实抽取与原owner读回。上汽、浦发各有可读pending底稿，6.BA结束；正式S1/生产仍未评估。下一步直接以这两份内容检查遗漏、推进更多报告消费，非阻塞细节后置，不恢复旧卡或逐字段等待B。以下历次“当前”均为历史上下文；每轮先清后做、必要交付一套后清本人过程物。

## 1. 开发者必须先理解的纠偏

2026-11-14 6.CD已交[上汽六修订真实采纳后的39事实稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-candidate-final-20261114/profiles.md)：只1次final/25234/0恢复/117.447业务秒，6候选全部接受、33独立事实不变，F09及其他旧隔离不追补。原writer三读、实际6变化有限核源与新旧hash/资源成立，业务代码/共享配置未改，旧失败/用量/正式S1及生产不动；清本人2117125字节。上汽有限纠正闭环至此结束，不围绕四个未决项再派补句/表格卡；下一主线为现有12稿核心质量结论和正式同版验收准备。真实新批次/扩样另有合同及授权，不能以跨窗口可读稿拼同版分数。

2026-11-14 6.CC已关闭“一条源定位失败挡整组候选”的实际消费阻塞，交[原TaskService六候选到final边界证明](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-repair-isolation-result-20261114/profiles.md)，没有为子公司利润修表格或重跑公司。源/未知目标/重复ID与无final不采纳底线不变；33独立正文及原作者/旧hash保留，新模型/绑定0，68定向通过、三读一致，原S1/生产不改。下一只拟6.CD六项原文final，新的合并有界批准后直接执行，之前不调用、不借旧余额；不滚动补格式/供应链或追10意见全绿。本人2057290字节收尾清，正式源/原失败/既有并行保护。

2026-11-14 6.CB上汽一次已用并交[33事实/66数字有源稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saic-current-result-20261114/profiles.md)：补上原12家唯一无稿，不重跑另11家；4请求/130666/0恢复、645.103业务秒、unknown。初核10意见和7事实隔离有实际质量作用，但一次合并修订被非核心子公司利润的黏连数字定位挡住，7候选未final/未采纳，现有限用而非完整纠正。当前12份稿跨版可读，不是正式S1或同版12/12；原评分/生产不改。下一主线只用保存响应核局部失败隔离，不追子公司利润/供应链明细，不造通用表格平台或重复前段付费；新外呼另裁，本次权限结束。真实原入口、当前hash/原raw/三读及有限核心源核有效复用；本人3166036字节收尾清，正式源/有效缓存/旧失败和既有并行保护。

2026-11-14 6.CA已经转向实际画像阅读，而非续派局部修补：[11家公司业务内容与剩余缺口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-content-acceptance-20261114/profiles.md)。53组主要问题有回答/2组限用、上汽5组无稿只是粗内容初审，不是原复合条件全通过或正式评分。主要缺口是第12家上汽无新稿；浦发/美尔雅的有限内容先交，不为次要修订/可选供应链付费补全。银行利润表/收入构成子节的源核经验已进入公司无关选章指引，9直接测试通过但真实效果未测；旧稿/模型归因不改。下一6.CB只拟上汽一次全新原TaskService完整处理，待新的明确有界批准，不载旧语义/不追加窗口；失败先留content字符串便于归因，不另造网关或业务循环。本轮0模型/探针/可发送绑定，先核本人垃圾0、探针868字节finally清，正式源/有效缓存/原失败及既有并行保护，S1/生产不改。

2026-11-14 6.BZ两份真实修订闭环已交：[海泰/浦发最新画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-candidate-final-20261114/profiles.md)。10候选全部实际采纳、101原对象不变；海泰主要构成不再缺失，银行近似/下限保原文/null、旧机制争议仍限用。只补final、未重跑成功前段，2物理/60058新usage/0恢复/unknown，167.769并发业务秒，三读/来源/有限10修改核过。当前11份稿形成多行业可读内容，仍跨版本/窗口、不冒充S1/规模或生产；下一以实际内容可用性与剩余主要缺口决策，不为这两家继续追可选细度或重跑。原62有效证明复用、源码共享配置未变，必要一套后清本人4107465字节，旧结果/既有并行保护，本卡权限结束。

2026-11-14 6.BY已把海泰主业金额的断行误挡及海泰/浦发有源修订的消费断点一次合并收口：[10个待核候选及限用稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-candidate-readiness-20261114/profiles.md)。原TaskService到final前离线停止，101事实/三读/原hash保留，62回归通过，新模型0、候选未采纳，不把工程就绪算真实补救通过。下一6.BZ仅这10候选各家公司一次最终原文再核，新的合并有界批准已询；不重复已成功前段、不补供应链/更多标准化或扩公司，不借旧余额。原成绩/生产不改，清本人7085974可测字节，保护正式源/缓存/既有并行。后续看实际采用后的主要业务权重与剩余限用，不追求复核意见全清。

2026-11-14 6.BX四份当前同版真实画像已交：[海泰/开创/黄山/浦发](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-remaining-pool-result-20261114/profiles.md)。4可读/4初核，2完成复核流程、2修订消费失败限用；16请求/449500实际usage/0恢复/unknown，581.050并发业务秒，原writer三读一致。主线已有多行业实质内容，固定12家11家有稿只是跨版本内容索引、不是同版成绩/S1；上汽仍无新稿。有限20项对照暴露海泰主要构成表格数字断行及银行变现构成缺项，不再为供应链/非主要明细补跑或追全绿。已知问题隔离、无final候选不采纳，源码/共享配置未改，旧失败/评分/生产不改。本次授权用尽；后续只按实际业务缺口收口，不恢复旧余额或自动扩样。本人工作库/重复源页/operator与验证脚本持久一套必要证据后清，既有及并行内容保护。

2026-11-14 6.BW已交[现有七稿阅读入口](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-local-consumption-result-20261114/profiles.md)：其中大名城45、同方29、美尔雅33事实为保存真实响应的本地限用投影，另四份链接原稿，不拼新模型成绩。原writer三读/保留对象/旧hash核过；44直接回归通过，单位冲突隔离、合法后缀和已知ID对应消费修正，同方减少额源核残余明确限用，不为单句继续扩修。本轮新增模型/账本0，旧8/7/5/S1/生产不改，清本人1157190可测字节。下一6.BX只拟上轮未启动海泰、开创、黄山、浦发四份当前同版完整流程，原20项核心参考不送模型，一卡连续交画像/问题处置/资源；新明确批准前不绑定不外呼，不借旧余额、不重跑已有七稿、不追可选供应链。完整边界见章节底稿卡6.BX，保护正式源/有效缓存/旧失败和既有并行改动。

2026-11-14 6.BV已交[7份可读画像/8入口真实结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed-pool-corrected-result-20261114/profiles.md)：5家模型闭环但非全面准确；同方/美尔雅消费未收口、上汽无稿。独立核出大名城单位不确定被静默确定化、未隔离，按卡止损不启动第三批4家；源码/提示/配置同版，未补跑，旧4失败不改。主线已有实质业务内容，下一不立即重跑12家或补供应链，建议只对保存真实响应一次合并零调用处理literal指标、错要素目标的局部消费、冲突单位限用；当前不越权新增业务改动/模型/生产。34请求/1000441实际usage/2恢复和40窄检查有明确范围，不当准确率或S1；权威结果一套后清本人27651046可测字节，正式源/有效缓存/旧失败/既有并行不动。

2026-11-14 6.BU已按卡止损：原12份解析全命中缓存、60项源参考和六类风险实源冻结，但首批4家因本会话operator没有把provider通过构造参数交给正文实际owner而发送前失败，实际模型/账本0，4入口占用、余8未启动，不能把准备或空三读作新画像进展。根因是本会话接线和入口自检失误，不是LLM；零调用实际TaskService构造已复现原错并验证正确接法，不改业务代码、不重开入口。见[结果/责任/收尾](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-fixed-pool-result-20261114/result.md)。后续如另获授权，仅最小改正operator公开构造接线并复用源参考/原有效回归，不再扩平台/供应链或滚动细节。整组当前结束，新运行另裁；本轮库/重复源包/脚本清，正式源/旧失败/开工并行不动。

2026-11-13 6.BT已交[四类有限质量结论和原12源就绪](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-and-regression-readiness-20261113/result.md)：主营/产品/核心收入已有实质支持，48检查的5限用/3隔离不包装成全稿准确率，40支持只限所述范围。现在主要矛盾是当前同版完整入口稳定性，不再为四家供应链或可选句子补卡。12份原PDF/hash就绪，但当前源先行参考/风险实源与全量评分尚缺；下一6.BU将源参考→冻结→原入口12家一次开发回归→末端质量/耗时对照合成连续卡，不逐公司等待、不热修拼成绩。当前只是草案，新的公开材料外传/调用尚未批准，0绑定/0运行，不改S1/原2/4或生产；清本人临时脚本、原结果仅链接，正式源/有效缓存/开工并行保护。

2026-11-13 6.BS已交[浦发78／同方49条真实复核后画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-retained-review-result-20261113/profiles.md)。复用原真实raw本地隔离、不重付选章/抽取，原rejected/usage保留；两家原TaskService初核/必要修订再核成立，均限用非可信发布。用户接受当前供应链粒度，不为细物料/量化补源。新6物理/214754/0恢复/unknown，不改原四类同版2/4或S1，卡结束无自动后继。下一围绕最终版本有限质量验收和12家回归就绪，不滚动两家公司补句；有效回归复用、有限源核/三读/清理已交，旧源/结果/并行保护。

2026-11-13 6.BQ四类同版一次观察已结束：林海/黄山各在一个新入口内自动完成初核修订再核，跨窗补卡不再是这两家的必要前提；浦发/同方仍因局部指标格式整稿拒绝，故整组2/4不放行规模。主线取舍见[全组结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-four-type-result-20261113/result.md)。不再逐词修raw或补满供应链；组末只做6.BR共性局部事实隔离、37直接测试和两份保存响应零网络恢复，不能拼成4/4。后续只围绕银行/综合的实际复核消费决策，不重跑制造/服务或新增第5家，本卡真实权限用尽。原三家供应链的内容/缺口另有原事实对照；每轮清理本人库/脚本、保护正式源/旧结果/既有改动不变。

2026-11-13 6.BP已交[三家现有画像总览](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-read-overview-20261113/profiles.md)：原query/export新增底稿摘要、CSV可见内容及可点读索引，研究者不再只能看到旧可信计数0；旧可信计数/门槛仍不改。实际内容直接来自原结构化事实，不另写LLM摘要，不复制全文、导入生产或重新处理公司。37相关验证及5定向复验、三读/旧hash成立，无新增模型调用；第一份旧JSON可空默认值检查失败有记录。本人两次临时根/测试输出/脚本已核归属清理，见同目录result.md；下一围绕可见业务与当前同版连续验证取舍，不补可选细节/扩平台，任何真实调用仍需新范围授权。

2026-11-13 6.BO已交[黄山59条真实纠正后画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-recheck-600054-20261113/result.md)：仅补一笔final，5候选全部接受、54独立不变；原范围意见仍未决，不为了全绿继续补细节。本次1物理/20585/85.700秒，未重付成功前段，旧拒绝/用量与新接受分列。真实候选纠正跨窗口完成，仍非同版连续首发质量或S1/生产；现停止本卡外呼，不自动扩公司。无业务代码变化、有效回归复用，有限源核/三读/Review成立，本人库/脚本清后交接，保护旧源和既有改动。

2026-11-13当前下一交付6.BO仅补黄山已保存5候选final，以实际改进画像收口，不再重跑抽取/初核、补满可选供应链或扩平台。原服务接续与原稿/raw/source hash、5候选目标/定位已零调用核过，54独立正文不变、范围意见不洗白；新限定再核已询问，确认前不发模型/建绑定。具体见[章节底稿卡6.BO](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#当前6bo黄山已有5候选仅补最终再核用户已明确批准)。复用66回归/原TaskService有效证明，无业务代码改动，不重跑长测；开工无本人前轮垃圾，本轮释放0，批准后的库/脚本一套结果后finally清，旧源/成绩/既有改动保护。

2026-11-13 6.BN两份同版真实入口已结束，交[黄山54条真实限用画像及浦发原响应恢复稿](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-continuity-result-20261113.md)。主要阻塞仍是程序消费合法原文的规则过严，不是网络或金额用尽；已在全部停止后局部修正并原响应零网络核验，不能拼成同版真实通过。黄山真实初核确实纠出4项方向等6问题，5候选未获final不采纳；浦发恢复63条但未真实复核。当前授权用尽，不自动重跑两份、扩样或生产；下次只考虑既有修订最短接续，不重复成功前段。66相关回归及有限核源成立，必要结果一套后清本人3运行根/3脚本，旧源/原失败/既有改动保护。

2026-11-13下一交付6.BN转向浦发/黄山两类报告的同版连续业务效果，不为林海47条稿再派字段修补或扩审核平台。已核两份正式PDF hash与当前启用DeepSeek/Grok profile；仅方案0/2，新的限定外呼已询问，批准前不建可发送绑定/发模型探针。范围见[章节底稿卡6.BN](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#当前6bn银行旅游同版连续真实交付用户已明确批准)，批准后原TaskService各一次、同版并发2、精确资源与可读画像/问题处置一起交付；有源不确定和可选供应链不补满，已知错误仍隔离。复用已有直接回归，开工未见本人相关垃圾，本轮不重复旧释放；权威结果一套后finally清本人库/脚本，旧源/失败/并行保护。未变S1/生产，不自动新增公司或窗口。

2026-11-13 6.BM已交[47条林海真实纠正后画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-recheck-600099-20261113/result.md)：只补1次final，6候选实际接受、4改正/2新增/41独立不变，错行业用途仍隔离。候选抽取/初核/修订/再核链跨授权窗口真实完成，非S1或全量质量证明。没有重付成功前段/新增代码，本次1物理/26876/101.629秒；原拒绝及继承用量分开，6变更有限源核和三读已成立。当前不再补林海细节，下一应围绕不同类型报告的稳定性及既定规模验收另裁范围，不自动追加付费/公司/生产。运行库/operator清后交接，旧源/失败/既有改动保护。

2026-11-13当前6.BM：下一交付只针对林海已保存6候选补最终再核，不再支付成功选章/抽取/初核/修订。旧修订因格式rejected，现仅在显式resume且raw/payload/原稿/源hash匹配、当前typed目标/源校验通过时本地重校验；旧拒绝/模型/用量保留，标记与新模型核验分开。零调用原TaskService/直接正反已通过，实际外呼仍待新明确批准，确认前0模型/绑定。测试根finally与operator收尾清、必要就绪摘要一套，正式源/原失败/既有脏改保护，不新增续跑平台。

2026-11-13 6.BL已交[一份真实抽取+初核后的41条限用画像](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-runs/v9-current-600099-20261113/result.md)，不再为空入口。7项有源问题隔离5条，剩余对象不动；约7分26秒，4请求/116794账本。完整再核未成，原因是修订保“增加/减少X个百分点”原文仍被纯数字校验挡住；仅结束后零调用小修保原文/null，保存6候选可消费但未采用。当前主线已有真实初核效果；如后续获新授权，应只定向核现有候选，不重跑成功抽取/初核，不为单位/原文不确定性扩平台。当前卡用尽，旧源/成绩/共享配置/生产保护，持久一套后清本人库/脚本。

2026-11-13当前下一步6.BL：不再延伸离线容错或重复6.BK长测试，收敛为仅林海600099一次当前修正版全新真实流程，重点是可读画像/复核处置而非完成标志、字段齐全或新平台。当前已只读核正式源hash和指定profile启用，已询问新的明确外呼批准；方案见章节底稿卡6.BL，批准前0新模型/探针/可发送绑定，不以旧次数或泛化继续指令绕过。批准后按单卡限额一次执行、失败保部分即停、持久一套后finally清本人临时物；旧源/失败/脏改保护。

2026-11-13当前6.BK已交[原TaskService限用稿/复核处置零网络闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-entry-result-20261113/result.md)：56事实保留可进入受控复核、真实8意见在受控修订失败后保35独立正文，三读一致。代码只补程序隔离编号/原因跨复核保留；未追加LLM/字段标准化/审核平台。当前工程主线已由阶段回放推进到应用owner，不把它计真实模型通过；后续真实稳定性仍须独立明确授权，不复活原三家。测试根finally清、必要新输出一套、旧源和既有改动保护。

2026-11-13 6.BJ2实测结束，原三家各一次新入口全用，画像/复核0/3；根因仍是严格Schema与应用整稿拒绝，不能归结为网络、超时或模型不会读。必要后继仅零调用：异常补充容器留原回执/不采纳，数字定位失败只隔离所属事实，林海实际返回内容保56条待核，不把回放当模型通过。[实际交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-uncertainty-result-20261113/result.md)。不自动再申请同三家付费重跑或新平台，现有材料先稳定局部限用与内容消费；仍未达真实闭环验收。本人根/脚本收尾清理，旧源/失败/并行保护。

2026-11-13 6.BJ2的新的限定外呼已获用户明确批准，按同卡原三家各一次边界执行，不再逐项请批；仅复用上轮已核实现和直接测试，重点交真实画像及复核处置，不为原文不确定性补满字段。准备/计时/资源如实分列、失败留有用部分，退出清本人运行库/脚本，不触碰既有改动。结果见本次后续交接，旧待确认、旧失败与S1/生产边界保历史。

2026-11-13当前6.BJ：按用户要求保原文和不确定性打通可读画像及真实复核处置，不追求单位/范围100%统一，不因近/约/超追加付费澄清。原TaskService/writer扩可空标准化数值/不确定原因，已知错数或错引文仍隔离；40项15.19秒直接验证通过。原三份报告各一次新修正版观察仍待明确外呼确认（权限检查未接受泛化继续指令），确认前不发请求/创建可发送绑定，不以换身份绕过原卡上限。临时物统一QuoteBak，先核归属再做、结果持久后清本人库/脚本，旧资产与脏改保护。

2026-11-12当前6.BI已结束，交付[独立质量标尺和三家限用内容](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-benchmark-20261112/result.md)。同方逐对象核查与人工参考完成；三家真实3/3、完整连续闭环0/3，不以零调用恢复冒充通过。实际主矛盾是数值限定/非fact复核意见的生产消费合同，已做局部修正和保存响应重放；不是新增字段、全报告扩读或新平台。现有内容先供有限核查，任何下一次真实运行均需新明确授权，不自动扩第四家/补窗。每轮先核本人垃圾归属再开发，必要证据一套后清库/临时脚本，旧源、首次结果与并行内容不动。

2026-11-12当前6.BH已完成[一份接续真实闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-closure-result-20261112.md)：只补用户明确批准的最终再核，4候选获接受，3替换/1新增/34未改，原入口三读一致，模型/证据/历史继承可读。仅本次1物理/27631实际usage，不冒充同一新运行三阶段或正式S1；原6.BG两次初核超时不改，不再扩公司/追加窗口。下阶段按已有画像消费与有限人工抽查决定规模，不堆审核平台或追求全字段100%。本人运行库/脚本收尾清理、旧源与并行保护。

2026-11-12用户复盘后当前为[6.BG单份真实闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#当前6bg正常联网下完成一份真实复核闭环2026-11-12)：不扩公司，先把网络/profile/源/库准备完再开始业务计时，以同方原稿经一次初核/局部修订/再核交可读改进。优先证实真实效果，不继续建规则/平台；旧6.BF失败不改，每轮先清后做和finally清本人过程物。

6.BG本次已用1/1失败：准备与业务时间已分开，但Grok初核两次300秒物理超时，未获语义响应；三读与清理成立，不代表闭环。不得以总预算余量换身份/清恢复继续。最短后续为[旧真实候选定向再核方案](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-review-recheck-plan-20261112.md)，须用户新批准再发，仅补最后核验，不再初核/扩公司。

2026-11-12当前6.BF：按用户批准实施[有界源对照闭环](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md#当前6bf高阶读源复核一次局部修订再核原入口交付)。Flash等现有模型保主抽取，高能力/高思考profile复核同一原文包；只隔离具体问题，至多一次合并修订与再核，不丢整份有用画像，不扩成全报告审计。先以中视/美尔雅/同方已有问题稿校准、不扩样；仍待正式核验，不改S1/S32或生产。Luna当前禁用不自动启用，本轮采用已启用Grok high；任务内选择，不改共享配置。每轮先清后做、权威结果持久后清运行库和脚本。

6.BF本轮结束：[实际观察](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-quality-review-observation-20261112.md)为工程完成、真实3/3执行而完整纠正0/3。同方初核找出抵销/主体等4问题并收到4候选，再核到限未采纳；另两家初核超时。保失败与有用正文，6.BF4不勾完成，不自动补窗/扩样。下一主要矛盾是复核路由的完整响应及实际耗时，不是继续细化画像字段/通用审核体系。

2026-11-12收尾（§262）：[6.BE](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md)林海/大名城2/2工作底稿已交，实际模型归因同链保存。当前不是再派公司核心尝试，S1/S32仍保原计数。大名城净额法/实收实支已分开；本次无适用内部抵销行，不能以新公司成稿宣称该缺口已解决。停止本轮扩样，后续复用适用已读表做最小内容验证，保持有用业务正文可读、具体缺项/错句明确限用。每轮先清后做/结束清本人临时物不变。

2026-11-12当前交付（§261）：[6.BC/6.BD](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md)已完成四份不同业务的真实画像与实际模型归因，见[内容、来源与限用对照](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-model-attribution-observation-20261112.md)。模型身份来自成功回执而非首选配置/LLM自报；选章与正文分开。继续主路径应围绕主要板块/数字口径与可读内容取舍收敛，非必要原料明细和百分百填满后置；不以新增日志、门禁或模型排行榜冒充业务进展。当前四个入口均已结束，不为同源补句追加窗口；旧S1/S32和生产权限不变。每轮依旧先清后做/原结果持久后finally清本人过程物。

2026-11-12当前接续为[章节底稿卡6.BB](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/company-profile-chapter-workpaper-card.md)：已跑通主链继续增加可选供应链和通用章节指引，优先板块收入/规模；制造、能源、服务三份开发报告验证后直接交画像/缺项，不为供应链缺失判失败或扩读全文。用[初步阅读指引](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-reading-guide.md)指导LLM，后续以更多报告收敛，非页码规则。旧日期化“当前”均属历史，生产与成绩不变。

**当前v9执行顺序（审核§257）：** 用户已重新明确“人工有源底稿→来源集中→结构化标准→精选章节文本→LLM读其他公司”。原三家窗口均已用，B第2轮材料不等于两份完整画像；现在不续派尾额/补页小卡，也不直接再次付费跑上汽或浦发。A先完成可读参考业务交付，B再按同一JSON投影接目录章节文本、表格和原query/export；章节策略按本报告目录/标题边界，不按样本页码。缺项和成本取舍写进规范，基础底稿与正式全报告质量验收分开。本文余下日期化裁决仅留历史，不是并行当前卡。

**2026-11-11审核§251（当前）：** 可读源已让主营/产品/公司总额形成真实部分，§250仍未交完整核心且16次用尽。第7笔已读采购/自主生产/直销，major=false却被实际pending筛掉；产品细项/重复结构表述先展开，角色末尾才补，第8次length也未走已有可用恢复。A先前只核理想核心包而未核真实条件分布，承担就绪/路线判断不足。下一不是加2500上限或16次数，也不是再做一个分组工具；只按§7.107从实际源条件选择点替换末尾补问策略，以未答核心义务推进、保持LLM语义/对象覆盖，原入口真实规模的受控完整核心和length边界同窗交。零真实/探针/binding/扩样/生产，最多两次合并共性修正仍不成交边界止，不自动局部卡/付费；每轮清理并保原结果。

**2026-11-10审核§246（当前）：** §245没有可信核心进展，11/91627/173.383秒/unknown及1/1结束不改；5次Schema失败60587账本均缺requested_pages，格式自洽仍未证明业务可消费。已接受c1主营引金融资产表、c2产品引标题、c4总额引分行业表头，核验拦截正确。A承担上轮就绪只看合法形态/未审引用呈现适用性的规划责任，B范围内执行及清理合规但报告需交代错绑，不只首Schema码。下一明确停止裸偏移目录+无编号正文组合用于付费，原owner合并ID紧邻真实原文/原坐标不变、full_context补页建议可省而page_map仍必填、原任务服务完整核心与错绑定/主要未读限用；不派单字段小卡，不加预算/换模型/建平台。本卡正常受控最多2次/仅一次合并返修，B同窗自主P0—P3/Review/清理；真实/探针/binding0，旧结果/正式源/标记/并行保护。

**2026-11-10审核§243（当前）：** 4d823d6e对齐正式指令/Schema与目录消费，不改完成门槛。B的_Gateway.complete替身只能证明provider边界，A本轮已用真实LlmClient/仅替外传输补齐4阶段消费、meter/wire同份及坏形态拒绝；7项直接测试通过，原选正文干计量未越单次上限。工程范围有限通过结束，复用§237三读，不再为模拟计数/更多边界返修。下一唯一业务交付是待新授权的一次真实公司核心及实测资源；尚不能加S1或判模型能力。B本轮范围和复用节奏合规；枚举整公司资源未知要由真实结果回答，不新增性能/预算算法卡。每轮清理、旧失败/正式源/并行保护；下文历史“当前”不授新权。

**2026-11-10审核§241（当前）：** §240没有公司核心进展，1/1授权结束、5物理/32881/99.600秒/unknown；页图成功不等于正文语义已接受。A直接复现同一个page/quote响应过正式Schema却被anchor解析拒绝，说明先前理想ID替身未证明真实请求自洽；A承担就绪判断漏检，B承担生产者/消费者及自检漏检，不能仅判模型不遵守。仅同卡合并修正式指令/可达Schema/合法ID与解析一致，沿公共网关证明源审→成稿→有效核验消费，复用§237整链；未改消费者不机械重跑公司，确改则至多1次原入口。无新模型/路由/公司/预算/付费、无新增平台；恢复/质量硬限不动，失败交首断点停止，不自动逐阶段续卡。每轮先清后做/一套必要证据/finally收尾；以下历史“当前”不授新权。

**2026-11-10审核§238（当前）：** `3577831b`保整段经营语境并阻止无新候选的第三次核验，未放宽完成门槛；复用B同快照正常原入口三读true/实质正文断言，A新增直接短测通过，受控工程范围有限通过并结束。精确模拟计数缺失列限制，不补跑或造账；真实模型仍未验证，不能改S1或据此归因模型。下一唯一交付是待新授权的一次600103全新真实观察，批准后同卡窄接入/冻结/执行/清理，不另交准备轮；不启银行/十家、无后继/充值，不继续工程微卡。B本轮已从局部函数推进到受控公司交付，节奏有实质改善，真实交付尚不能宣称。以下历史条目的“当前”不构成现行授权。

**2026-11-10审核§236（当前）：** 支持/覆盖与真实投入关系输入修正局部接受，§235单次未交核心按卡结束。A一次隔离诊断复现13/99485：第9笔自主生产claim及原角色条件已pass，第10/11笔却只用采购核角色补问，之后第三次相同逻辑被拦。根因补问生成`passage[:180]`，实际角色从207字起，问题证据只剩采购；预算拦截正确。下一卡不加恢复/换ID/删角色问题，沿现卡§6合并保必要原文→真实相关已核对象→覆盖与终态、复用有效检查及停止无新证据重复；先实际生成/消费直测，再显式新增1次完整原入口，旧失败不改。B同窗自主P0—P3/Review/清理一次交完整业务，真实/探针/binding0；每轮先清后做/必要证据一套后finally收尾，正式/首次/并行保护。

**2026-11-10审核§234（当前）：** §233的13次全为受控替换，无真实LLM，不能据此淘汰模型。目录/坐标硬错局部接受，但核验替身无source_conditions即把正确角色/采购claim判unclear，加入条件才pass；原链允许支持和覆盖分步，测试合同不符。采购摘要无投入对象、产业链短句源于展望，人工输入语义也未齐。A/B分别承担就绪审核和实现/自检责任，不再新开路线。只同卡§5纠正支持/覆盖及有据业务语境，先组件实际请求→消费，再显式新增1次最终原入口完整三视图/有效覆盖/三读；旧1/1不改，仍不成保首断点停止，不自动续卡。真实/探针/binding0，原成绩/生产不变；每轮先清后做、失败保最小证据后finally清本人库/重复物，正式/首次/并行保护。

**2026-11-10审核§232（当前）：** §231两次受控整链未交核心，旧正常2/2结束；自动关键词替身将含主营和产品的p9段互斥归产品，不能当模型两次失败。A直接复现未列目录的任意同页范围仍被接受、带offset片段从0造锚点致原页回绑失败。下一合同不扩锚点/分类器/平台，合并修来源硬错，用人工核过原文的完整有限响应检验程序能否接住正确答案；组件直测后仅1次正常原入口，交三视图/有效对象覆盖/三读或具体首断点，不把负例false或目录当完成。B同窗自主P0—P3/Review/清理，不逐函数等A；真实/探针/binding0，旧失败/次数/分数不改。每轮先清后做/失败保最小证据再finally收尾，正式/首次/并行保护。以下为历史依据。

**2026-11-09审核§230（当前）：** §229保原失败证据、空修复后false符合安全收尾，接受结束，不再当新业务失败。A承担长期碎片发卡/就绪误判的主要责任，B承担具体实现/失真自检责任；最近零外呼卡本不增加S1，不以活动替交付。新卡显式改变当前证据选择协议：本次发送原文给确定锚点、模型选择、程序还原，语义/覆盖仍须核；复用Evidence/offset/compact目录及原TaskService/网关/单writer，不建平台或修c3特例。同窗交完整三视图及正确限用，正常入口最多2次/一次合并返修，不另交准备卡。真实/探针/binding/银行十家/生产0，旧2/2不恢复，工程不作模型/吞吐分数；每轮先清后做/finally/收尾、正式/首次/并行保护。以下为历史依据。

**2026-11-09审核§228（当前）：** `68e55ce9`同页目标身份/父恢复与常规限制接通局部接受。A复现11次/88398模拟账本及三读true，但c3的原未定位合计引文被测试预先删，合计句只引p16行业行而无该数，受控核验仍pass，证据修复0次。编号保全不等于原语义/失败状态保全；不以此批付费或宣称整公司核心。原业务2/2到限结束，不滚动第三轮。仅测试/文档安全收尾，纠正源回放和受控期望，按原入口一次必要重验照实结案，不改生产、不追true、不建框架；真实/探针/binding0，旧失败/S1/生产不改。每轮先清后做/唯一QuoteBak/finally收尾、必要证据一套，保护正式/首次/并行。以下为历史依据。

**2026-11-09审核§226（当前）：** `cb58fc58`的本地身份绑定/正文必填、总额入稿、成功源复用与卡级封口局部接受。整链测试仍480000/32、每次40合成usage且未接recovery_policy，不满足原卡；A在120000/16/两次恢复下叠加缺claims和核验length，8次替换/320合成账本即核心false。直接检查同页不同成稿条件集合仍同逻辑ID，业务拆组与恢复身份未闭合。只用原卡剩第2次合并修身份/父请求及实际合同下完整§223源规模验证，正常和叠加故障一起交完整三视图/有效覆盖/三读，不另起方向/准备轮/付费。仍失败到此结束，不重置次数；B卡内自主P0—P3/直接Review/清理。每轮先清后做/finally/交接收尾、必要证据一套，正式源/历史失败/标记及并行保护。以下为历史依据。

**2026-11-08审核§224（当前）：** §223读源及待核正文保留，但三视图均未成立、覆盖0，常规观察结束。4次schema失败和1次2000输出截断、成功源审重复消耗恢复及拒发后继续发送，显示主要矛盾是核心成稿/核验协议与执行控制，不能归为额度不足或模型不会读。A此前就绪证据偏重合法受控响应，未充分挑战真实响应形态及整链恢复，也承担规划责任。唯一新卡将请求协议/核验输出容量、成功读源复用、主要核心共同入稿及有限恢复停止合并为同窗交付；不再逐句c3/预留/建表细分卡。工程正常与故障后均须原入口完整三视图，未决/耗尽正确限用；常规资源不靠大模拟放宽，至多两次必要修正后仍失败停止，不自动新付费。先核归属清无用物/唯一QuoteBak/finally收尾，保护正式源、首次回执及并行改动。以下为历史依据。

**2026-11-08审核§221及授权§222（当前）：** `ec9452c2`关闭原编号豁免、多页上下文及正确限用的工程阻塞，有限通过后结束，不要求用完余一次修正。当前主要矛盾转为真实LLM是否能在常规额度交出核心，不再用离线模拟、记录夹具或建表性能延后。用户已新批准仅造纸一次全新观察；B同卡先清理/冻结必要身份后直接执行，无需重复请批，无旧语义/银行/十家/后继/充值。失败保独立有效部分及首断点停，成功仍A独立核源及资源、不自加S1；原分数/失败/生产不变。每轮开工先清和结束收尾、必要证据一套，正式/首次/并行保护。以下为历史依据。

**2026-11-08审核§219（当前）：** `6d39631c`修复请求/编号保留/原入口三读有实质进展，但claim仅挂原失败ID即可移除主要缺口，A同入口60.226秒/19替换已复现无修复/无覆盖却true。新正向仅造单句c3，且p17后置分产品标题不代p16统领分行业表头，未证明原多子句业务条件被完整恢复。不将局部true作付费就绪。只按原源审纠错卡§6合并修P1依赖及足够连续上下文/真实条件正反证明，复用已证部分，不再逐函数发卡/重跑无关套件。B原最多两次修正不重置，到限仍不成止损；模型/探针/binding0，不启银行/十家。每轮先清后做、finally收尾/一套必要证据，正式/首次/并行保护；原成绩/质量/生产不变。以下为历史发卡和审核。

**2026-11-07审核§217（当前）：** `de8e6926`安全收尾接受，A补缺失正常正向1项77.14秒通过，B反例及S41限用复用；B43业务主验收不改通过、整卡结束。当前缺少的是对源审错误条件的有据纠正，而非再加完整性例外。A按本次用户发卡请求明确采用新能力：原失败源候选保身份→一次公司级证据修复/精确定位→整份核心正文/有效支持覆盖/持久三读；修不好的主要条件仍阻塞。不是只修c3，也不复活B43或新增平台。生产仍只用正式PDF/解析，真实回执和已核对象仅在测试层作输入/预期；源发现不带候选，修复另计。B同窗自主必要P0—P3/两次共性修正/一次交接，不逐函数请批；新真实/探针/binding0，必要小协议及消费者可卡内同步，失败交边界停止不自动续卡。每轮先核依赖清无用物/唯一QuoteBak/finally，保必要一套后收尾，正式/首次/并行保护。历史数字与S1/S32/S2/生产不变。以下为原合同与历史审核。

**2026-11-07审核§215（当前）：** `4aa683cf`在原TaskService/公共网关接通、建表等待归因和清理上有实质进展；不能因此接受完整性。A67.099秒同入口独立反例：源审新增一条未定位主要业务、无任何针对该条件的处置/覆盖，18次替换后仍`draft_complete=true`且三读一致，命中“同维度有另一已核主张就豁免”新逻辑。这是P1核心质量错误，不是细节；既非预算不足也非模型失败。B已报第二次修正，按原止损结束B43业务方案，只执行卡§9撤销错误豁免、保合法部分及直接验证/清理，不再自动第三轮/新号/付费。安全收尾不追求S41 true，不增语义协议或平台；原入口等未变证据复用，每轮先清后做/交接收尾，旧源/失败/并行保护。后续恢复业务须有实质重整裁决。以下为原合同和历史审核。

**2026-11-06审核§213（当前，接续B43）：** `f67ddaef`受控阶段运行器正常核心/缺下游限用有限接受，A三测42.73秒通过；成功例未走TaskService/公共网关，S41尚无正常补充后的完整收束，B43不通过。B开始补正常成功、如实报入口和清理，节奏部分改善，但还未做到原入口完整交付后再交接。只按[B43§8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b43-company-core-delivery-card.md#8-213审核后的同卡合并收尾2026-11-06)同卡合并收尾，不新B44、不加权限/预算：先核40秒等待的实际阶段，在原边界修确切阻塞，交权威入口完整核心、有限阶段实际路径、S41合法补充收束与正确限用。原两次共性修正/连续两次无端到端交付止损不重置，下一交接仍无主交付即结束，不自动续卡。每轮先清后做、进程退出后finally清理、一套必要证据，正式/首次/并行保护；原成绩及S2/生产不变。以下发卡与审核为历史依据。

**2026-11-06发卡§211（当前）：** 用户要求据复盘新生成B卡，A采用已讨论的有限阶段路线，B43工程直接生效，无新增付费。唯一结果是正常合法输入的完整三视图/有效支持覆盖/原入口三读，以及同一实现的正确限用；不再以局部发送或empty负例交卷。B一个连续窗口内自主P0—P3/Review/清理，不逐页函数等A；新增费用/权限/样本或产品变化才请示。A末端不追加非阻塞事项，连续两次交接无可审端到端交付停止自动续卡，无实质策略变化不改号恢复。旧§42已结束，§43候选由B43唯一卡接续；不再要求B另交方案准备轮。每轮先核归属清无用物、finally清测试、持久必要一套后收尾，正式/首次/并行保护。以下旧活动说明为历史。

**2026-11-06审核§210（当前）：** §42一测证明缺口补发，原响应后返回empty/断言false，未证明正常合法补答后的有效覆盖和公司收束。局部修复保留、整卡未通过，按原止损结束当前实现方向，不换编号续派修补/准备卡或付费。A同时检讨局部协议就绪/反复拆卡导致长期无公司交付。当前B只保必要证据和清理；A已给§43有限阶段公司整稿的首选候选，不要求B另写方案轮，须用户选择继续或停止后方可明确新实施授权。候选保source-first/三视图/质量/常规预算/原owner，不新增平台、共享配置或生产权限；原分数/失败不改。每轮仍先核依赖清本人垃圾、测试finally、交接再清，正式/首次/并行保护。

**2026-11-06审核§208（当前）：** §41已用1/1、16370账本/4物理/0恢复/unknown，未达任何资源限就结束。真实源审已读正确期间总额但major=false，程序补核心问题后被已composed页跳过；角色缺口只查已读页不定位扩读。停止单遍交付用于付费，不以换模型/加额处理程序未推进。§42同owner合并问题级进度、已有答案覆盖/已读补答/缺源定向读源、有效检查和真实终态；零模型/探针/binding，最多两次共性修正/直接验证/Review一次交接，复用已核接口/三读，不造94秒大mock/平台或逐句返修卡。仍不成保结果交边界停止方向，原S1/§38/41失败及质量/生产不改。每轮先核归属/必要证据清垃圾，结束持久必要一套后清本人临时物，正式/首次/并行保护。

**2026-11-05审核§205（当前）：** §39诊断有限通过，不再补日志准备卡。官方文档确认当前省略模式字段默认思考，A选择仅官方DeepSeek本任务显式`thinking.type=disabled`的窄接入；不将S38追改为思考耗尽，不承诺新模式必过。§40同窗P0—P3/少量直接wire正反例/必要Review/清理一次交接，不建任意参数平台、改共享配置或重复94秒大mock。零真实调用/探针/binding，工程后一次裁是否值得新有界合同，旧失败/质量/常规预算/生产不变；每轮先清后做、收尾清本人无用物。

**2026-11-05审核§203（当前）：** §38一次真实观察已用尽，导航HTTP200但空正文，usage2137、1物理/0恢复，核心0；不是模型读年报语义失败。原运行根已清，权威回执保留。当前只执行§39：原owner零外呼修流式finish/usage/事件诊断与直接回归，区分截断/空正文/reasoning-only/SSE收集；失败仍交路由/模型裁决，不自动微窗。逐轮清理开工前/交接后，旧成绩/生产边界不变。

**2026-11-05用户授权§201（当前）：** 用户已明确批准且仅批准§38这一次，先前“待授权”由本条接续。B同卡先清理/必要窄接入/冻结后直接运行，不再重复向A请确认、不继续改预留算法或大模拟。原120000/900秒/16含2恢复及官方DeepSeek/禁旧语义/无银行十家后继充值不变，登记0/1，A未建绑定/外呼；失败保部分/首断点停，成功仍独立审核不自记分。每轮清理开工前/交接后落实，正式/首次/并行保护。

**2026-11-05审核§200（当前）：** 上次活动旧尾额与真实11条件/已用轨迹阻塞关闭，§37工程有限通过结束，不再离线修补。真实模型是否能在常规资源交完整核心是下一问题；拟§38仅造纸一次新处理，待用户新批准，当前0/1且真实调用/探针/binding0。批准后B只必要窄接入/清理/冻结即同卡执行，无逐项审批/新模拟，官方DeepSeek单路由、禁旧语义，无银行十家/后继/充值。失败保部分停、成功后A独立核源/资源再裁跨公司；unknown费用/输出风险如实报，不保证成功或人民币总上限。逐轮清理已列前置/收尾，保护首次/正式/并行，旧成绩与S2/生产不改。以下均为历史安排。

**2026-11-05审核§198（当前）：** meter与wire同源是实际工程增量，固定核心协议非新语义；新路径仍经`elif candidate_pages`及导航扣未来尾额，下一页测试虚拟p9使11条件全未绑定，24434未进实际账本。只按§37.5同卡收活动门槛/正确原页非空条件及已用状态，复用未变94秒核心协议，不从差额另派方案。B自主P0—P3/直接验证/Review/清理一次交接，新真实调用/绑定0，不启银行/十家，仍不成按原卡止损。清理已核、旧释放不重报；Git按本人hunk隔离，统一交接入口不授权纳入既有文字。以下均为历史安排。

**2026-11-04审核§196（当前）：** §36/36.4按“局部成果接受、旧策略结束”交卷，不再补p13差额。当前主要矛盾是核心交付策略及实际配置/计量不一致，不追加主体词表或模型能力结论。唯一§37在原owner替代未来全量尾额硬门槛，必要无候选读源→少数跨章草稿即时保存→实际生成对象支持/覆盖核验；当前完整请求同账准入，unknown/恢复/必要未读不丢。B同窗P0—P3、最小实际入口、Review及清理一次交接，不做平台/大mock/纯差额报告；新真实调用/探针/binding0，无银行/十家或旧额。工程成立再裁新真实授权，仍失败交支持边界停；三根清后已核，旧释放不重计。以下均为历史安排。

**2026-11-04审核§194（当前，替代下述活动安排）：** §35及原S32失败不改，真实业务增量0。§36的四短测接受但不足以证明真实后续载荷；只执行§36.4一次合并返修：收入连续上下文/主体边界、真实11条件后的实际必要源发送点、进程内DeepSeek `max_tokens`适配及截断状态。B同窗自主P0—P3/直接验证/Review，一次交接，不重跑大mock、不改脏共享配置、不新增真实授权。先核S19/S20/S21等旧离线根的必要证据和依赖，清可重建库/重复缓存及本人测试，保护正式/首次/并行。返修仍不能形成可执行策略则交不支持边界结束，不自动微窗或§37；A再一次裁决真实方案，不能以改字段承诺成功。

**2026-11-04审核§192（当前）：** §35一次已结束失败，不再有本卡真实授权；§36只在原owner归因并必要修正本地错误提问/补源阻断，再分清模型与接口证据。新模型请求/探针/binding0，不自行换模型/加额或启动银行/十家。B按流程v3同窗P0—P3、匹配的局部验证/Review和一次因果/下一方案交接，不按总额/续页分小卡，不大模拟造true。每轮先核归属/持久证据清本人无用物、交接再收尾；A已实际清S35重复根478250字节，保冻结合同/权威回执/正式源。以下为历史安排。

**2026-11-04最新授权（替代下述待批准状态）：** 用户已在[§190](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#190-用户授权35一次常规额度造纸新处理)批准§35“这一次常规额度新处理”，原120000/900秒/16含2恢复和一次/DeepSeek/禁旧语义/无银行十家后继充值边界不变。B必要清理/检查及冻结后直接执行一次，无需再逐项请批；登记0/1，A未外呼，不改旧成绩/S2/生产权限。

**当前授权状态（2026-11-04）：** §34工程有限通过后不再模拟准备。§35拟造纸一次常规额度全新真实观察，已询问用户、待明确批准；批准前真实调用/探针/可发送binding0，仅必要收尾/清理。批准后B沿原owner冻结并直接执行一次，不逐项等A；失败保结果即停，不自动局部付费续窗或启动银行/十家。输出实控与无价费用风险如实记，不能将阶段预留当整公司保证。原S1/S32/S2及生产边界不变。

交付是“读懂年报后给研究者公司画像、产品暴露、供应链定位”，不是“恢复尽可能多附注行”。程序整理PDF和有把握的结构化数值、约束身份/单位/证据和写入；LLM负责开放语言理解、主次判断、语义覆盖和证据内摘要。原始事实与摘要分开，推断与披露分开。

现有公告、PDF/布局缓存、Evidence、事实模型、队列、公共LLM网关和查询/导出继续使用。修正`provider=None`可成功冒充语义完成、同field短路、正则决定全文可见性/正文完整性的路径。不要新建agent平台、网关、审计系统或并行writer。

产品不变量：正式源、真实LLM、独立源查漏/核验及原owner三视图。常规路径本地全页索引→关键章节无候选读源→跨章核心草稿及时可见→核验及必要定向扩读；不以全文完读为前置，不以未选中证明不存在。核心质量和吞吐分别验证；待核不是可靠结论，已知错误隔离。当前§29保全模型合法选择及必要续页，预览候选不充正文白名单，未发保具体必要缺口；未选普通页仍可not_read。短引文不按长度消主要缺口，源条件独立查漏但不独占成稿准入，部分引文失败仍对完整主要条件核验。方向不靠ID拼写，角色可共享实质正文；单位/主体/本期、精确引文、完整身份/最新覆盖复用已有证明。新真实处理禁旧语义，历史仅作隔离回放/独立对照，受控工程成功不称真实质量/效率通过。不逐条件抄表/扩写，不建新平台，旧成果/失败/消耗保留。§7.37无限调通仅属已结束歌华任务。

## 2. A/B分工、交接和审核顺序

### 2.1 A角职责

A负责产品目标、当前阶段、合同、样本选择、验收分母、资源上限、任务卡和阶段授权。A在B开始前冻结本卡的输入、输出、停止条件和交接材料；B实施期间不逐提交干预实现方式。A在卡末独立核源、真实语义路径、三视图和阻塞性回归，再决定通过、补救或暂停。

A不得替B编写逐公司规则、指定未经验证的代码方案或用测试计数代替业务验收。A可以在发现P0/P1时追加卡内修复条件；涉及样本、分母、模型/费用、权限或产品口径的变化，必须形成裁决并保留原结果。

### 2.2 B角职责

B负责在唯一业务owner内完成本卡的连续实现：实现 → 局部闭环 → 卡内P0/P1修复 → 直接回归 → 正式复验 → 一个证据入口交接。B自行决定满足合同所需的局部代码方案，但不得新增平行owner、逐公司生产分支、通用平台或未经授权的模型调用。

B可以在卡内自主处理真实触发的P0/P1和P2/P3验证问题，不因每个小问题重新等待A；预算、样本、验收口径、模型权限和停止条件不能自行扩大。B发现合同冲突、预算不足、既有改动无法隔离或根因无法跨样本解释时，保护原结果并提交A裁决。

### 2.3 固定交接节奏

每张卡只有一个B开发窗口和一个A审核窗口。A0冻结后，B连续完成B1；A1只在B1提交后介入。A1通过才开启B2；B2完成后A2裁决是否进入12家S1。中间不要求B逐模块等待A审核，B也不以局部测试通过申请提前扩大样本。卡内失败可以修复，卡外扩批必须经过下一张卡授权。

## 3. 管理方法与审核顺序

每次开发/审核必须按此顺序，不得直接从上轮修复卡继续扩大：

1. 读取产品总需求、验收计划唯一进度表、本文件当前卡、A/B流程v3，再看change及本次证据。
2. B明确当前阶段、三类产品还缺什么、真实路径是LLM/解析/语义缓存哪一种，剩余公司数/预算/重试数，并在交接材料中报告。
3. B在同一owner内连续完成实现、直接回归、限额内P0/P1修复；来源合同变更单独裁决并保存原分母/分数。纯风格和无关旧失败后置。
4. A先核真实调用和源覆盖，再独立核三视图及高风险事实，最后看统计/运行/工程检查。不能用同一个匹配器、字段存在或`accurate=true`代替语义审查。
5. A分别给出首次/补救、自动/人工、样本实测/全市场估计、通过/限用/失败；同步唯一进度表，只推进到下一张有依赖和预算的卡。

工作在途上限：一个B核心开发窗口、一张A待审核卡；源材料可并行准备，未见样本不得预演调参。每张卡最多两个共性修复迭代，若仍不满足目标就提交原因与取舍，不自动生第三轮。L0/L1每个开发窗口结束记录“已完成业务、阻塞、下一步”；连续两个工作日没有新业务可用证据时A重新审查路径，不派生平台建设。S2每5家、S3每20家、S4每波出检查点；无需逐家公司等待批准。

只用现有`review-submission.md`交接：B提供输入/版本、三视图样例及证据、模型调用/usage、首次与补救统计、分级与限制、测试、预算、下一步；A补充独立核验结论、阻塞分类、审核耗时和下一张卡。常规审核成本、人工补救成本、机器运行成本分列。A必须说明当前离终点还差哪个门槛，不能仅回复“有限通过，再换两家”。

## 4. 顺序开发任务卡

### A0：冻结B1执行合同（A负责，旧选页方案已结束）

- 目标：选定1家历史报告作为B1输入，确认其具备主营、收入表、投入/角色披露；核对不在S2留出20家内，冻结来源hash、知识截止日、合同、模型/提示词/预处理版本、费用和调用预算。
- A交付：一张可执行的B1卡，写明唯一owner、允许修改目录、输入输出、验证命令、一个证据入口和停止条件。A不要求B按指定函数实现。
- 当前：[执行卡§41](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b1-execution-card.md#41-b1末端收口保留有效读源按跨章业务证据组生成与核验)保有效全文读源，替换单包成稿瓶颈；原19/6及旧成绩保持，A不预填生产答案。
- B开始条件：护基线、清可确认无依赖临时物，加载第25次有效源及原文，做当前成稿必需的来源/身份及发送/写入最小验证后直接真实成稿。不等全核验链预检；按验收§7.37自主调整本任务资源，连续生成/保存/核验，不另交准备卡。

### B1：一家公司真实解读闭环（第32次样本内容有限通过；旧卡结束）

以下条目保留首家合同背景，不再授权继续真实重跑歌华；当前B2条件运行及停止边界见下方新卡。

- 目标：从已有历史报告选1家同时含主营描述、收入表及投入/角色的公司，真实LLM生成三视图，并从query/export读回；选择不得触碰S2留出20家。
- 方向：保留独立源发现、证据核验和原owner即时交付；核心包源条件先于候选生成，支持性与覆盖可共享一次核验但分别判断；报告主要风险及必要补读仍须消除。不得用条件自身pass、同维度存在或客户集中度替代主要业务/角色成立。
- 入口/owner：`company_profile_common_core` → `research/company_profile/operations.py` → runtime/workflow及`CommonGatewaySemanticProvider` → 原repository/read service；统一走`utils/llm`公共网关。
- 本卡实现：复用第25次源条件及原文→直接真实成稿并以pending保存正文/引用到query/export→核验主要内容和修正错误→公司可用性评定→成本/吞吐优化。实际服务无法承载才按业务跨章分包，不能为新建索引/框架推迟成稿；不重新读208页、不删除主要条件、不以查询“流程未完成”盖掉草稿。A Gold不进生产答案。
- 输出：三视图、原文引用、缺项/冲突说明、真实模型/请求/usage、页覆盖、query/export一致；provider未配置或不可用明确失败/限用。
- 验证：先做输入、真实发送接点和待核草稿持久最小检查；成稿可见后核主营/变现/投入/角色、数字/引文及失败隔离，再补与实际错误匹配的测试，不先要求全链离线证明。待核与已核分开，真实19/6由A独立核源，不用mock成绩替代。
- B自主范围：同卡连续P0—P3修复、真实成稿、保存、核验和主要错误修正；可自主提高任务隔离资源及必要运行/恢复次数，不再按旧余额或一次company26停开发。版本/失败/费用分列，不拼正式首发，不改池/共享默认、不建平台。
- B交接条件：提交一个`review-submission.md`，同时给出首次/后继、三视图逐项证据、真实provider/model/request/usage、query/export、测试和未解决项；代码、提示词、输入和制品版本可重建。
- 停止：用户要求停止、来源/服务实际不可用、账号额度不足或既有改动无法隔离；相同失败先定位/拆包/换源，不无限重复。不因A自设预算/次数用尽交空结果，第一交付必须有实际答案及限制。原公司调通后A审内容，A1未过不进B2，生产/规模不变。

2026-10-23 A审核`a6fa4320`：第32次当前主营/服务及收入端投影接受，18/19、6/6、已审28/28唯一业务对象组；A1对补救样本内容有限通过，可用1/4。另有通用完整性P1转入[B2连续开发卡](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b2-execution-card.md)前段，修复和直接证明后B自行执行固定3家，不另开歌华收口卡、不等逐项审批。此为显式条件放行，不是认可现有程序完整性标志，也不意味着通用链或成本通过。系统维护为唯一允许遗漏，15条次要待核不追全；首次失败、旧结果和4→12→20→100不变。

### A1：B1独立审核与放行（A负责）

- A先核真实调用记录和源覆盖，再核公司画像、产品暴露、供应链定位、主体/期间/关键数字、查询/导出一致性，最后看测试和静态检查。
- A只派范围内阻塞性修复；B的入口/续跑及修复次数只以当前执行卡为准，本条不追加运行授权。A1通过才更新L0进度并放行B2；A1失败保留首次结果，按卡裁决补救或结束，不自动派同类小修卡。

### B2：四类通用性验证与修复（B连续实施）

- 阶段已交卷，独立裁决见[审核§113](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/review-submission.md#113-a审核浦发核心成立结束逐公司收口转入s1)。浦发新条件已成稿核验，原12核心12/12、6负例6/6；不是在途成稿或还缺整段资金答案。其1组次要托管增速源冲突由B3启动前离线安全退出，其余公司不再收口。B2余额不继续发送，不再为旧资金条件编号付费。
- 输入：历史公司中制造、非金融服务、金融、综合各1家，共4家，包含L0那1家；沿同一实现，不加公司/代码/页码生产分支。
- 交付：4家三视图及源审查；新句式/续页/未披露/冲突均可表达；有歧义的可正确限用，但不能把主营缺失包装为通过。4家最终均达到公司可用标准才进入S1。
- 验证：保留首发失败，4家真实语义结果和源核验全部可追溯；报告冷/热解析、请求/token/费用、总时长。用4家实测决定是否放行S1，超预算先裁决，不偷偷改阈值。
- B自主范围：沿验收§7.48—7.49同一追加任务，原owner内P0—P3/必要P4、最小直接验证与已授权真实交付连续完成，不逐项请批。§7.11整卡最多64物理含恢复，全部失败与重试累计；首次0外呼失败258.167998秒照扣，不能为重试重置10800秒或返修次数。保持正在运行的冻结代码，卡内必要局部修复在入口结束后按原兼容范围冻结；浦发按少数业务组补核心，合法检查直接复用。无新增预算、第5家/正式后继/平台，不为已可用三家开新收口卡。
- 停止：本卡实际额外时间≤10800秒且不越整任务27000秒、账本5400000、物理270、恢复40；任一限、源/账号/服务不可用、既有改动不可隔离或用户停止即导出最后正文及限制。达公司合同就停，仍失败由A作路线/适用边界裁决，不自行再加预算、公司或S1。清理前置及收尾不变。

### A2：四类通用性审核与S1放行（A负责）

- A独立复核4家三视图和真实调用，比较制造/服务/金融/综合差异及同类缺陷复发；通过条件见验收计划，不以测试数替代。
- A2通过后，A另发S1卡；S1不是B2的默认延伸。S1卡继续由B连续执行12家，A按计划节点审核。

2026-10-25审核§113已完成四类核心与实际答案审查。浦发补充源冲突须离线撤句，安全稿query/export/新实例一致且独立正确正文/真实检查不丢后，4/4及A2进入S1的条件放行生效；B按下一卡核确定差异、登记证据后自主继续，不另等A返审。常规资源、首次自动表现及未见泛化未通过。

### B3 / S1：12家新链回归（A2通过后）

- **2026-11-04审核§192（当前）：** §35真实观察1/1、核心0，63232/5/393.144秒/0恢复/unknown；当前组合失败，不再DeepSeek微窗。应用正则错误定向行业收入、必要页未发送与真实模型生成/核验行为分开，不预设换模型即可解决。唯一§36/验收§7.87一次归因/必要本地修正/接口核查、清理并交唯一下一方案，模型外呼0，不自切路由/加额。B每轮清本人垃圾，现有权威/正式源/并行保护，原S1/S32/S2/生产边界不变。以下为历史裁决。

- **2026-11-04审核§189（当前）：** §34工程有限通过，4短测及固定S31八对象的原入口/三读证明接受，非新语义/效率。导航计入余额后可重包首源，不保证完整公司；关闭继续模拟方向。唯一§35/验收§7.86拟仅造纸一次120000/900秒/16含2恢复、现有DeepSeek、禁旧语义/银行/十家/后继/充值，待用户新授权、当前0/1；批准前不发请求/binding，批准后同卡冻结执行。B按流程v3只做必要窄接入/清理/Review，不造平台或纯准备交接；真实再失败按路线/模型/边界裁决，不付费补句，S1原成绩/S2/生产不改。以下为历史安排。

- **2026-11-04审核§187（当前）：** §33局部缺陷及16份持久回执接受，截句/非空pass正向证明无效，常规首源+尾额准入179715/177895未计导航即必拒。按原约定结束旧实现，保成果不回滚。唯一§34/验收§7.85在原owner替换大源片/整片虚拟尾额策略，用实际相关证据和核心目标少数跨章交付及真实对应载荷准入；受控固定内容复用已核S30/S31，不再截句/统一pass，不把旧usage套新请求。新真实请求/探针/binding0；一次整体替换及直接验证仍失败交边界结束，不续同根因准备卡。清本人无用物、保持久原证据/正式源/并行，原S32/S1/S2/生产不改。以下为此前历史安排。

- **2026-11-03审核§185（当前）：** §33只局部接受提示/身份和清理，3短测非实际入口；七维被六条break挤下游，6倍源输出与24k切源冲突回退单页，完整核心准入仍未成。按原§33.4一次合并补核心分组/必要源与真实核验准入、最小禁网TaskService/网关/原writer三读及必要持久证据；不重做已过部分，不按症状换§34，不批准真实验证/旧两家微窗/余十家。输出实控未知可如实保风险，不要求零外呼证明供应商；返修仍不成则交支持边界结束当前实现方案，不滚动准备卡。流程v3/原owner/常规门槛/原成绩不变。下列为此前裁决。

- **2026-11-03审核§183（当前）：** §32如约2家止损，核心0/2，223671/13/1114.939秒/0恢复/费用unknown；未超常规但不算效率通过。唯一§33/验收§7.84只沿原owner修章节提示/当前身份、主要性与跨业务核心优先分组、必要读源/成稿/核验共同准入和输出usage不确定性，禁网回归真实失败路径。先持久S30/S31/S32最小必要证据再清整库/重复副本，保正式源/首次/并行；真实调用/探针/binding0，不借余十家余额。B同窗自主P0—P3/至多两次必要共性修正、直接回归及一次交接，不新建平台/全pass大mock、不计S1分数；之后真实方案另裁。以下均为已结束安排。

- **2026-11-03审核§181及用户整组授权（当前）：** §31完成1/1，造纸真实核心及三读接受，旧正式失败不追改；不再派旧造纸微窗。唯一§32/验收§7.83，以固定12家同版新处理验证泛化与常规资源，先600103/600000各独立一次，任一家失败停十家、均成立B自动继续。每家120000/900秒/16含2恢复，总1440000/10800监督秒/192/24恢复，仅现有DeepSeek，无后继/充值，当前0/12。B按流程v3同窗P0—P3/至多两次必要共性修正、最小回归/Review、先清后做与一次冻结，原owner执行，不载旧语义或热改拼成绩。持久最小S30/S31必要证据后清工作库/重复副本，保护正式源/首次/缓存/并行；一个交接先公司级结果/剩余/质量与资源，S2/生产仍不放行。以下为已结束安排。

- **2026-11-03审核§179及用户授权（已结束）：** §31仅复用S30真实正文做一次覆盖复验，已以13016账本/2物理/104.067188秒完成，见§180—181；原40000/600秒/4物理余额不续。

- **2026-11-02审核§176/授权§177（已结束）：** §29两项修复/协议链接受，但受控核心样例/清理未过。当时§30/验收§7.81同窗先清五根、修测试隔离和最小内容smoke，再按用户授权作一次造纸真实新处理；现已1/1执行结束，见§178—179，不据旧额续跑。

- **2026-11-02审核§174（当前）：** §28真实部分正文10/10/2及三读接受，核心未齐，108723/7/509.355432秒无预算拒绝；模型选择9–22被本地候选过滤才漏p11等。另有短引文长度冒充冗余的直接P1。仅[§29](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#29-所选章节到完整核心零外呼整合修复)/验收§7.80，在原owner同窗修两个阻塞并一次证明整公司链，新增真实调用0、不借旧额/启动银行，不做只补角色的付费续窗。B按流程v3自主P0—P3、至多两次共性修正/直接回归/Review及一次交接；复用§27末端，不以12万混合模拟通过为前置。先清无依赖副本、S28待审原根只读及正式源/首次失败/并行保护。S1 0/12及扩批/生产不变；再真实观察须另裁另授权。下条为已结束安排。

- **2026-11-01审核§171（已结束）：** §27正常受控整链工程有限通过：14主张/14条件有对象覆盖、三读8/8/6/assessed及draft_complete true，real_semantic_complete false；常规对照仍false。187873/8为历史usage加模拟预留，不作真实增费/吞吐依据。当时仅[§28](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#28-一次整公司真实质量与资源观察方案待用户授权)/验收§7.79一次造纸完整新处理获准，现已执行结束，不再据此外呼。原开发上限240000/1200秒/16含2恢复不改常规120000/900秒标准；质量和效率分别裁。原结果/首次失败/unknown与正式源/并行保护不变。

- **2026-10-31审核§151（已结束）：** §17新增可靠答案0，付费兼容接续结束，不开第三窗/银行旧绑定。曾执行[§18](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#18-章节缺口闭环重整停止17真实接续)/验收§7.69的直接链工程整合，真实调用/预算0，旧余额不用；结果见§152—153。清理前置/收尾及原质量/分数/生产边界不变。

- **2026-10-31审核§149（已结束）：** §16两家真实入口结束，三视图均非空但可靠核心未过。曾执行§17/验收§7.68，结果及停止见§150—151，不据此续用余额。

- **2026-10-30审核§141：** 当前唯一§15/验收§7.64。§13—§14真实入口已结束，银行新增12条pending但checks=0，核心交付仍0/2。下一窗口沿原owner一次修通实际目标/余额下的章节核心链，真实请求/预算0，不恢复银行/造纸或借余额；完整工程交付后再裁决是否有新真实方案。以下均为历史活动安排，不再授权外呼。

- **2026-10-29审核§137：** 当前仅[§13](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#13-章节核心整份交付与常规资源验证当前执行)/验收§7.62，替代以下历史活动安排。D9b新增正文和撤错成立，仍限用；旧银行接续真正结束，不再改名补同一答案。新方案从同两份正式PDF及解析缓存开始、不载旧语义；在原owner内合并章节读源→整份核心成稿/核验→缺项扩读及正常终态，验证新处理常规900秒/120000账本/16物理，不以已有答案接续低耗替代。B同卡连续实现、至多两次共性修正、直接验证/Review/冻结及两家顺序新处理，每家至多一次同卡后继，无逐函数审批；预算/次数唯一见§7.62，不借旧余额或拼首次成绩。清理前置/收尾、质量及既有/并行保护不变；新方案尚未运行，原S1分数/其余十家/S2/生产不放行。
- **2026-10-28审核§129：** 当前唯一[B3-D8§12](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#12-b3-d8补齐真实核心不以维度代替覆盖)，资源见验收§7.58。D7银行新增总额正文接受，两家未收束；同一银行结果保守58项、新逻辑13项，45项无新检查消失，造纸总额block也被隐藏。恢复有对象的最新有效覆盖，按问题定位原文，不锁旧引页；无候选归并公司核心与补充，再以少数跨章组补答核验保存，不逐13/58条派活。结束D7单入口安排，B按v3同卡连续P0—P3、直接回归/冻结及每家至多两窗接续，整卡至多两次共性修正；明确新增200000账本/1800秒/16物理/4恢复，不热改、不逐函数返A、不重置旧账。质量不降、不全文重读，清理前置/收尾及既有/并行保护继续。无旧语义验证、其余公司/新12家/S2/生产仍未授权。
- **2026-10-28审核§123（历史）：** D4已结束，曾执行B3-D5§9旧余额各一次纠错及条件银行新验证；D5实际见§124，未执行部分现由上条替代。原结果/额度消耗不追改，不再据§7.55启动入口。
- **2026-10-27用户纠偏/审核§121：** 当前仅[B3-D4§8](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#8-b3-d4章节选读交付可靠核心并验证资源)，资源/费用/停止唯一见验收§7.54。用已有全文经验归纳章节贡献，常规章节选读与缺项扩读；本地全页索引不等于全文送LLM，正常未选页不自动阻挡核心，已知主要来源未读仍阻挡。原开发未用总额改绑先造纸成立再同版银行的两个章节验证，不加载旧语义当答案、不增全文样本或总额。B连续实现、直接回归/Review/冻结及真实验证，修两项直接完成判断P1、沿用隔离可靠路由；清理前置/收尾、旧失败/正式源/并行保护不变。此条替代§120/§7.53及下方更早的未执行安排，不改变原S1失败。
- **2026-10-27审核§118：原首发及唯一后继都已结束，自动可用0/12，原正式方案未通过。** 原段以下执行条款保留，不据此开启第三次。当前仅B3-D2：沿原owner完成公司阶段安排、未知未读不假完整、恢复计数纠正及本任务可靠路由冻结，先600103实际核心/自动终态成立再同版600000；一次连续窗口包含最多两次共性局部修复、直接验证和各一真实开发入口。新开发预算/费用/停止唯一见验收§7.52与[B3卡§6](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md#6-b3-d2先完成整家公司再决定回归方案)，旧余额不迁移；不改共享默认/生产，不触碰S2，不以两家开发成绩替代12家正式回归。第一家未成立即停第二家。开发前/交接后清无依赖垃圾，保正式源/原失败/并行改动。
- 2026-10-26审核§115：安全稿确定差异已验，A2前置已满足；本卡进入执行，不再等待另一张启动卡。S1仍0/12，旧62/63评分、首次失败及研发/常规资源区分保留。
- 当前完整执行卡：[b3-s1-execution-card.md](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/b3-s1-execution-card.md)。先离线安全收尾，再在同一开发窗口完成冻结、直接验证、真实首发及有界统一补救；不逐公司请批，不交另一张纯准备卡。
- 输入：原12家公司来源和风险合同，代码/模型/提示词/三视图条件重新冻结；旧规则12/12只作历史。
- B连续完成12家首发、卡内P0/P1修复和一次最终后继，保留首次/补救双列；A只在冻结交接后审核，不在中间逐家改口径。
- 到数量后按验收计划给出结论；未达标停止扩批，A决定是否进入B4。
- 资源唯一按验收§7.50的S1新研发额度，不迁移B2余额；有价部分≤600元/unknown例外、现池不充值，准备及导出照扣。同一程序根因连续两家无三视图先暂停诊断，卡内最多两次共性迭代、每家至多一次后继；到任一限交实际结果，不追加第13家。开发前/交接后清理无依赖垃圾，保护正式源、旧失败与并行改动。业务通过和常规效率分列，S2真实运行仍需后续明确卡。

### A3：S1审核与S2放行（A负责）

- A审核12家新链的实源语义、三视图、首发/补救、成本和底线错误；通过后才冻结S2，不通过则形成范围收窄或新方案结论。
- 2026-11-03当前§32是同一固定12家的新章节方案，不是原正式第三后继；无真实补救授权。到12家或止损时A按独立源核裁同版公司可用/剩余与常规资源，不能只转述程序true或继续旧纸微窗；原失败组和已知样本核心接受另列。
- 2026-10-29延续原S1未通过裁决，见审核§137。当前§13只验证两家已知样本的无旧语义章节主路径及常规效率；成立后A再定12家同版回归，不直接A3放行或授权S2。

### A4：S2首发材料审核与授权（A3通过后）

- A核对20家名单、分层、源版本、三视图核心条件、抽样种子、代码/模型/提示词/预处理版本和资源预算；确认没有业务预演污染。
- A确认材料完整后，单独授权B4执行20家首发。该授权不包含自动补救、第二组20家或生产发布；这些事项按验收结果另行进入流程。

### B4 / S2：20家公司未见首发验证（A4通过后）

- 前置：B3/A3及A4通过；复核原20家仅来源准备、未业务预演。保留旧221正向/45负例合同，新增三视图条件采用新版本；若证实有污染，按预冻候补换入并报告原因，不称污染样本未见。
- 冻结：名单/分层/官方源/时间、独立核心条件及抽样种子、代码/模型/提示词/预处理、预算/权限；不沿用v61执行身份及300秒双公司授权。
- 执行：20家公司同版首发全部留存，中途不能看输出调参；每5家进度检查；失败后按验收§6有界补救并同版整组核验。
- 验收：严格引用验收§4–7的三视图、公司可用率、宏召回、已审准确率、底线和补救成本；未达首发指标不能用修复后成绩改判。
- 停止/下一步：首次20失败最多修三类主要根因，回归后仅一次新20确认；第二组失败结束本方案，不追加第41家。达标后只推进B5准备。

### A5：S2结论与S3放行（B4完成后）

- A独立核验S2首发/补救分数、三视图、底线错误、成本和人工补救；达到验收计划才放行B5。
- S2失败时，A按验收计划决定是否授权唯一确认组；未通过或预算不足时停止扩样，不能由B自行进入B5。

### B5 / S3：100家公司受控研究试运行（A5通过后）

- 输入：另100家未见报告，按验收计划分层；同版首次，禁止挑样/混版最好成绩。
- 交付：三视图、失败可查、单公司失败不中断他人、停止/恢复/幂等、更新时只处理变化报告、审计与补救成本。每20家检查点。
- 验收：首发≥90家可用、补救后≥95家，其他门槛仍按验收计划；到100家即结论，失败不加第101家。
- 通过后：A给出有限研究适用范围与S4具体上线/资源方案；不自动开启生产、DCF、交易或宣称全市场99%。

### A6：S3结论与全市场授权（B5完成后）

- A核验100家终止结论、样本分层、首发/补救、自动终态、人工抽审、成本、续跑和限制；达到计划才提交S4范围、并发和费用裁决。
- A不因S3通过自动授权生产、DCF、交易或行业增强；全市场运行必须另有明确范围和发布授权。

### B6 / S4：数千家公司自动覆盖与持续更新（A6通过后）

- 输入：冻结时点全部SSE/SZSE/BSE A股名单N，缺年报也留分母；S3同报告同语义版本的合格成果可复用并标明。
- 交付：按验收§9的100→500→其余每波≤500处理；现有队列限并发/续跑，每家公司有三视图或具体缺失状态；聚类追查同类错误，不逐公司写规则。
- 验收：全名单状态覆盖100%、可读资产技术交付≥98%、抽审质量/可用率符合验收§9，保留未披露与未处理区别；14天完成目标以实测吞吐与获批预算为前提，成本/延迟超限明确未过。
- 权限：必须单独冻结N、并发、费用总额、时间、发布消费者及停止条件并获授权；按波推进，可研究发布，不自动授权投资决策。

### B7 / 行业增强：通用链稳定后才开展（A6通过后）

- 从S3/S4反复出现且影响研究的问题中选择一个行业家族、最多3个关键指标（如银行息差/资产质量、制造产能/产销、资源储量/产量）。
- 每包4家开发＋另6家未见验证；增量字段已审准确率≥98%、核心增量召回宏平均≥90%、6家中≥5家可用且无未隔离底线错误；最多两次修复仍失败则停用该增强，通用画像继续。
- 指标、单位、报告期、适用范围和未披露状态明确。行业规则是解释框架和字段语义，不是逐公司枚举；不预建全行业包。

## 5. 迁移与清理清单

| 对象 | 本轮处理/替代路径 | 最晚退出条件与恢复方式 |
| --- | --- | --- |
| 导航正文门控、单包公司成稿及超限裁主要条件路径 | §41保有效全文读源，按实际双限组织有限跨章业务证据组；原owner汇总核验结果 | 直接验证后删除被替代无调用路径/一次性runner；旧真实证据/协议读取保留，Git可恢复，不搬legacy目录 |
| 旧整轮前置、重复同页源清单及条件不带交付对象的核验 | F1可信交付/G1对象绑定保留；§32/G2替换重复编排并交公司任务 | 同owner替代错误分支，不增平行循环；保留14次源/失败/必要回执，不将旧结果改判完整 |
| 总需求旧状态长段、旧closure执行指令、索引里的“下一对” | 本轮删除有效指令，改为本路径；原文在Git历史 | 已完成文档迁移；不改原正式证据 |
| 旧S0/v61、S1/S2准备和staged-acceptance计划 | 添加接续声明，未执行项不勾完成；原源/首发/补救回执保留 | 新change验收后按superseded收口，不伪装业务全通过 |
| 旧owned-page无LLM、bounded fallback、制造合同/逐样本spec | 明确只适用于历史身份，目标由新delta与总需求接续 | 主规范按已实现切片同步，历史样例留作回归；不再发新轮规则卡 |
| `runtime.py`同field跳过语义；`workflow.py`确定性verify替代开放语义 | B1切断新政策绕行，仅保留真实结构化硬校验/可证明缓存 | B2同链验证后删除已无人调用分支；Git恢复，仅离线重现旧结果 |
| `core_evidence_selection.py`样本枚举与`core_assessment_projection.py`正则完整性 | 保留有依据的表格/布局工具；以通用发现及证据语义投影替代 | B2清点调用后删被替代代码/开关，禁止仅搬去legacy目录；不得顺手删除仍被使用的数值解析 |
| 一次性旧正式runner/格式补丁/重复状态汇总 | B2用引用与调用搜索判定；当前索引仅留唯一执行入口 | 依赖迁完后删除无调用的工具和重复说明；Git可恢复；冻结合同/首发制品不动 |
| 原始PDF、正式证据、原失败、受保护历史输出、既有工作区改动 | 保留；不是本轮可删除垃圾 | 不做数据库reset、不删除有保留义务的资产 |
| 本轮临时文件/备份 | 全部位于`data/QuoteBak/<任务目录>`，不提交 | 本轮隔离提交与核验完成后删除确切无依赖临时副本；证据先持久化 |

本轮不虚报代码已删除或新链已运行。删除旧运行路径必须与替代业务验证在同一卡完成，并记录确切文件/调用方/恢复位置；仅历史可追溯材料不继续作为执行规则。迁移失败停用新发布并保留正确记录，不启用旧错误链作为生产降级。
