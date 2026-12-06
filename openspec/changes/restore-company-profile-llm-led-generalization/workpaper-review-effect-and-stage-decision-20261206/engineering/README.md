# 6.GX B工程交接（未授权真实发送）

本页以下内容为运行前工程准备的历史记录。此后用户已具体批准，六份真实源核及独审均结束，实效门槛未过；最终状态见本卡result.md和quality.json。所有已用运行根在归档核验后清理，不能把下方准备路径当仍可执行的新窗口或重发原run_id；原记录、代码和回执保在execution/original-execution.tar.gz及索引，主119/601未写。

六份 `plans/*.planned.json` 均为原 `CompanyProfileTaskPlan.v2`，仍是 `planned`，审批引用为空。权威输入与文件hash见 `input-manifest.json`；六股每股6000秒/100万保守账本/12物理/最多6恢复、每逻辑1恢复/逻辑2700秒，有价部分10元、无价unknown。组上限18600秒/600万/72物理/在途2由A统一派发器控制，不能借用原6.GV专用104400秒共享时钟。

当前准备根：`/home/python/Quote/data/QuoteBak/company-profile-6gx-b-r6dytevy`。根内只保六份待核输入及远大所必需的原有读取血统依赖；受控业务库、执行checkpoint与重复导出已清。A审核/实际冻结后按同一任务卡收尾清理。正式PDF/native cache只引用原地址并核hash，没有复制PDF或全量解包311个原件。

## 原输入与入口

`review_operator.prepare()` 由GW `model-residuals.json.records`精确绑定六个作者record，从原GV归档逐成员读取，沿现有 `prepare_review_recovery(..., source_recheck_policy=METRIC_LIMIT_POLICY)`还原原抽取首稿，确认没有resume/旧审核意见；与各自原初核wire的draft及完整 `source_text` 比较，再经 `seed_material(real=True)`核PDF、原native页和全部实际引用。没有重选章、抽取或补读。

远大使用5ca原自动补读首稿，保其revenue_model原范围，非ba973首读根。为原reader的hash链保留3ac及ba973两个既有父record，仅作为不可变读取依赖，不送模型。新seed无旧quality/use review；只带原生成作者回执。恢复的原作者事实、引用、报告、生成归属和全部原作者limitations均保留；只剥旧审核执行关系、旧审核回执及由旧意见产生的source_request_context。其余五份也只导入各自原初核之前的实际原抽取稿，不使用后续修订。

旧v10因GW已修复的接线遗漏未发原作者limitations；`draft_matches_original_initial_wire`检查旧真实wire表示，恢复seed本身仍保原作者notes。当前正确v10请求会带这些原作者notes，不是把旧审核结论或人工答案加回模型。原稿完整hash、原wire draft hash及全source hash分别记录。

`review_operator.execute_one()` 只转发原 `execute_configured_task(action='review_batch')`；现有TaskService负责原选章/首稿恢复、初核、至多一次合并修订、自身终核和原writer。A提供现有私有storage/source依赖并负责整组绝对时钟、最多2在途、停止条件与总账；本模块没有平行审核/持久化循环。不能自动授权planned计划。当前route snapshots、已有v10、显式unique_existing_fact_id.v1及high_output_compact均已入计划；source_gap_follow_up为模型默认false且序列化省略。

真实依赖直接用 `dependencies_for_one(code, config_dir=实际冻结配置目录)`：原ResearchStorageManager在该股QuoteBak根初始化独立DB，原register_business_profile_shared_annual_report_asset注册manifest里的真实原官方asset；page_source只读原native缓存并提供精确原ReportIdentity、页及PDF路径，原runtime再执行seed_material；llm_config由UnifiedConfigManager读取既有配置。模型client/provider/meter/transport均由execute_configured_task原样构造，不导入controlled_slice、不patch transport、不改凭据或共享config。

授权/网络/冻结完成后，A的已有派发器每股仅需调用下式，不能在准备阶段执行最后一行：

```python
deps = dependencies_for_one(code, config_dir=frozen_config_directory)
result = await execute_one(authorized_plan_path, **deps)
```

六份planned文件本身不改；获明确授权后在A冻结运行目录生成对应authorized副本并保留同一原review_plans/输入hash。原execute_configured_task拒绝planned和重复重开预算；dependencies_for_one不提供任何发送授权。

## 有限验证

`verify.py`仅在离线验证环境替换协议传输；任务计划、配置/模型池（仅测试凭据变量名不同）、原provider/meter/TaskService/runtime/review/writer/reader均使用现有实现。杭州非空真实首稿完成初核→一次修订→自身终核，共3个受控物理请求。候选为原事实原样保留，仅证明实际分支消费，不声称识别了真实错误或改善语义。原作者和源材料未变，query/export/fresh一致，详见 `controlled-result.json`。

准备中发现并修正的均为本目录验证脚本问题：远大读取血统须递归接至原根；隔离验证须避开无关package重导出的Telegram启动；预算Decimal比较应取JSON表示；export返回的legacy query投影须同query比较，annual_profiles另与research_profile比较。完整owner链实际只执行一次，后续只是复用保存的同一次结果/传输回执完成断言，没有追加受控模型链或真实请求。

`reference-presence.json`保留首次32对象检查诊断，其中远大RM-N5及芒果RM-N2已被旧修订改变；A随后仅将正确对照替换为RM-N7及CM-F1。`reference-presence-final.json`是新版32对象（8目标+24对照）的存在和原作者内容hash核对：全部存在、与原已审record对应对象一致。这不是独立语义评分；参考文件/ID清单没有进入计划或model请求。六计划、seed、route及原受控证明未为此重跑或改写。

## 发送前尚缺

需要A独立审核输入/修订对照与本工程回执，取得本卡具体外呼资源明确授权，再冻结独占实际执行代码、当前双池配置、六份授权计划和整组派发/停止时钟。在获准联网进程内做DNS/TLS/接线/剩余预算预检；此时才可发送。当前工程冻结是离线候选版本，不能冒充已在获准联网环境最终冻结或已批准发送。

B没有修改生产代码、docs/tasks、主119/601或共享配置，没有联网/真实模型调用、主服务操作、commit或push。既有dirty与A并行工作保留。原6.GW的23项直接验证保持原证据含义，本次没有重复整套验证或把它当新质量成绩。
