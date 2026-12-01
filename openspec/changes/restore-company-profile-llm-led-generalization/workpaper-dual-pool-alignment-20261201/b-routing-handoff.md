# 6.GK B2 任务接线交接

当前：B2已完成，待A集成独审。两处范围外依赖均获A明确授权后最窄落地，见[b-routing-dependency.md](b-routing-dependency.md)。不修改B1四owner、公共网关、配置、主研究库或服务；无Git操作、网络或真实模型调用。

## 已完成行为

- `CompanyProfileTaskPlan`新增显式`company_profile_task_plan.v2`，extract/review分别携带`logical_route_snapshot(config,name)`事先生成的完整候选resource/model/host、网关route fingerprint和包含pool/profile/resource/orchestration的config fingerprint。执行不会自己现冻现比；变动、新增、禁用成员在构造client前拒绝，逻辑请求及实际transport发送前再次核快照。
- v2保存并复用原config的routes/pools/member retry/queue/thinking/output-floor，共享资源与原`LlmRunBudget`物理/恢复/账本/费用/总截止不增额、不重置。原provider按purpose取选章/抽取/修订semantic_extraction，初审/终核workpaper_review；逻辑时限取该role所有候选配置的最小逻辑时限、plan.logical上限及本任务剩时的min，当前典型1500/1800，物理420/540由网关公平分窗决定。准备计入v2总窗，旧v1时钟/JSON/hash/固定源清池行为保持。
- v2显式接续已交`BUSINESS_ROLE_INDEPENDENT_CORE_POLICY`、v24/v18主体局部限用、机制优先v6、章节层级v9，叠加B1 v4 metric policy。v2默认主体限用启用，显式false拒绝；不改变旧v1工厂默认或LLM字段。
- 经A明确授权只改`stage5_provider.py`原override guard：保具体enabled profile检查，额外接受`configured.is_logical_profile_enabled`认可的现有route；unknown/disabled/empty拒绝。没有另建payload、normalizer或业务循环。
- `reading_budget`旧report实际builder对齐每候选effective floor、思考、输出字段、stream、schema；识别max_output_tokens字段。task-bound meter只消费本任务传入的配置，不按同名model从另一配置猜参数。A第二次窄授权后，原`bounded_entry._meter_profile`仅增加实际成员name、min_output_tokens、reasoning_effort及输出策略（mode/supported modes/allow_prompt_only）；因为构造meter时未来请求尚未形成，实际输出模式由`_meter_payload`在拿到真实`response_schema(request)`后调用网关`_select_output_mode`解析，auto不会被假定为json_object。旧缺字段meter继续旧解释，不回改历史binding或业务循环。

## 当前公共配置只读快照

补充交接时（2026-12-01约19:04+08:00）配置文件sha256=`58513fecba7aac05d10b0a35f8373473c5324d39d81ef856d7f97d7cff2c34cf`。抽取route fingerprint=`b8f6fd1d9f1c92e97bb01df9a0e18e09d190aff7ca006cc626b0bcdc681cc7c6`，源审=`109f06bca7ae7ff746cc42a4b3f61631bef285c257dbd08fa9e5c48c91b5b9bd`。

当前ZAI是`glm-5.3-flash`、逻辑2700秒/物理900秒/high；Scorpio DeepSeek抽取1500/420/high、32768输出floor，官方DeepSeek抽取1500/360/high；源审Grok1800/540/high，两Flash均1800/420/high，Scorpio Flash有32768 floor。因此新计划实际冻结提取role最小逻辑1500、源审1800，再受plan.logical及总窗约束；不会把ZAI2700/900单独扩大为业务总额度。早期assessment的420/medium保留其原观察时点，不能拿来描述本轮最新配置。公共配置只读未改。

## 有效验证

基线HEAD `6ae32995`；所有命令先`source scripts/quote_dev_env.sh`，Python为Quote环境，测试库/导出只在QuoteBak。

1. `python -m pytest tests/unit/test_research/test_company_profile_6gk_dual_pool_plan.py -q`：最终23通过，68.53秒。原`_PlanProvider→super→LlmClient`未mock；原TaskService首读三问4个非空事实→磁盘保存计划review_batch→修订→自己的终核→原writer、query/export/fresh；实际v6 instructions和v9/v24/v18持久身份均核。初审Grok/终核Flash按实际selected/source/model/effort/fingerprint记录，Flash不虚标高阶。两池分别有真实网关有界切源/同逻辑账本用例；冻结成员、配置漂移、发送间漂移、unknown/disabled/empty、32K输出预算不足均有负例。2500/12000对两role各候选的预检payload与实际gateway发送字典及物理预留逐项相等，不一律32K。
2. 原`test_company_profile_configured_task.py`短兼容选择：15通过，11.08秒；v1旧shape/hash/started幂等、只读控制及无授权/错范围拒绝等保持。原v1 CLI全链较宽选择曾11用例后在后续enrich准备等待过长而中断（exit130），不计整组通过；其中首个v1两阶段分支已实际结束，仍不以局部输出宣称全组选项通过。
3. 旧anchor/report gateway直接受影响选择4通过，4.07秒；第二次授权后只复验三项旧anchor网关和`test_deepseek_process_uses_documented_max_tokens_only`，4通过，4.98秒，不改旧测试预期。新增1项bound meter字段/auto→json_schema/32K floor/高思考/stream/输出字段实际发送与预算等值，1通过，3.69秒；另1项v4百分号装饰的原`_PlanProvider→super→LlmClient→schema消费→源校验→原writer→fresh`通过，事实中合法金额未变、问题指标原位置raw保留/value=null，仍not_reviewed。该项在首次补充选择中通过，0.87秒call/组总5.39秒；同组另一项用例的非实际配置输出字段被公共预算拒绝，调整为受支持字段后单项复验通过，没有修改网关。本次仅新增并验证这2项，不重复23/15全量；原23项所测旧函数体未变，复用其有效证明。
4. 新测试ruff通过，`git diff --check`通过。两owner剩SIM102/C408及reading_budget旧import顺序均在6ae32995存在，属C类，不扩大整理。有限代码Review无新主路径阻塞；两处最窄跨文件接点均按A裁决完成。

本卡无语义准确率测量、无真实多源实效或规模成绩；23+2个受控用例不是公司数。未启生产或新供应商窗口。具体源码hash、测试命令及清理状态见[b-routing-handoff.json](b-routing-handoff.json)。

## 清理与保护

开工发现的`company-profile-6gk-impl-a-*`属于A在用，不动；本人无前序待清根。首轮14个B2根已清335文件，补充验证2根再清2文件；累计16根337文件（文件逻辑13,073,478字节，含目录14,406,889字节），全部在进程结束、lsof无活跃句柄后删除，包含所有测试库、PDF、导出和重复过程日志，必要结果仅本交接一套。原99/555、GF/GH/GI/GJ材料及既有dirty/暂存区不触碰。A独占规范/Git/集成裁决；B2不提交、不推送。
